"""Schema ownership and admission gates: provider schema refusal, N/N-1 window, missing
diagnostics, the review record and projection routing."""

from dataclasses import dataclass, replace
from datetime import date
from pathlib import Path
from types import ModuleType

import pytest

from joseph_dal.batch import _BatchSource, discover_batch_providers
from joseph_dal.coverage import CoverageCell
from joseph_dal.exceptions import ProviderDiscoveryError
from joseph_dal.protocols import CapabilityDeclaration
from joseph_dal.row_provider import (
    CapabilityReview,
    CapabilitySchema,
    RowProviderError,
    RowProviderSpec,
    SchemaBump,
    SchemaReaderMissing,
    SchemaRegistry,
    SchemaVersionRefused,
    ViewRoutedToProjection,
)
from joseph_dal.row_registration import register_row_provider
from joseph_dal.row_store import iter_rows
from joseph_dal.verify import admit_receipt_file

CAP = "future-bar"
CELL = CoverageCell(CAP, date(2024, 1, 2), "IF2401")

V1 = CapabilitySchema(
    capability_id=CAP, schema_version="1", fields=("close",), pit_fields=("close",)
)
V2 = CapabilitySchema(
    capability_id=CAP,
    schema_version="2",
    fields=("close", "margin_rate"),
    pit_fields=("close",),
    bump=SchemaBump(previous_version="1", changed_fields=("margin_rate",)),
)
V3 = CapabilitySchema(
    capability_id=CAP,
    schema_version="3",
    fields=("close", "margin_rate", "amount"),
    pit_fields=("close", "amount"),
    bump=SchemaBump(previous_version="2", changed_fields=("amount",)),
)

PIT = {
    "close": "known_at: the session settlement publication",
    "margin_rate": "availability: the exchange notice before the session",
    "amount": "known_at: the session settlement publication",
}


def review(schema, **overrides):
    base = {
        "capability_id": schema.capability_id,
        "projected_from": (),
        "kind": "fact",
        "field_pit": {name: PIT[name] for name in schema.fields},
    }
    base.update(overrides)
    return CapabilityReview(**base)


def registry(*schemas):
    reg = SchemaRegistry()
    first, *bumps = schemas or (V1, V2)
    reg.register(first, review=review(first))
    for schema in bumps:
        reg.bump(schema, review=review(schema))
    return reg


def spec(**overrides):
    base = {
        "provider_id": "fixture",
        "capability_id": CAP,
        "fields": ("close", "margin_rate"),
        "pit_fields": ("close",),
        "cell_key": lambda row: CoverageCell(CAP, date.fromisoformat(row["day"]), row["symbol"]),
        "fetch": lambda cells: [],
    }
    base.update(overrides)
    return RowProviderSpec(**base)


def module_with(entries):
    module = ModuleType("schema_gate_fixture")
    vars(module)["DAL_PROVIDERS"] = entries
    return module


# 4.6 — a provider may not declare its own schema version


@dataclass(frozen=True)
class SpecDeclaringVersion(RowProviderSpec):
    schema_version: str = "vendor-7"


def test_row_spec_declaring_schema_version_is_refused_naming_provider_and_capability():
    base = spec()
    planted = SpecDeclaringVersion(
        provider_id=base.provider_id,
        capability_id=base.capability_id,
        fields=base.fields,
        pit_fields=base.pit_fields,
        cell_key=base.cell_key,
        fetch=base.fetch,
    )
    with pytest.raises(ProviderDiscoveryError, match=r"'fixture'.*schema_version.*'future-bar'"):
        discover_batch_providers([module_with({"fixture": planted})], schemas=registry())


def test_row_class_declaring_schema_version_is_refused_naming_provider_and_capability():
    class Planted:
        provider_id = "planted"
        transports = ("live",)
        capability_id = CAP
        schema_version = "vendor-7"

        def fetch(self, cells):
            return ()

    with pytest.raises(ProviderDiscoveryError, match=r"'planted'.*schema_version.*'future-bar'"):
        discover_batch_providers([module_with({"planted": Planted})], schemas=registry())


def test_row_spec_without_a_version_takes_the_registry_version():
    registration = discover_batch_providers(
        [module_with({"fixture": spec()})], schemas=registry(), controlled=True
    )["fixture"]
    assert registration.capabilities[CAP].schema_version == "2"


# 4.7 — N / N-1 acceptance window with a bump record


def test_current_and_previous_versions_are_admitted_with_provenance():
    reg = registry(V1, V2, V3)
    current = reg.admit_version(CAP, "3")
    previous = reg.admit_version(CAP, "2")
    assert (current.schema_version, current.current) == ("3", True)
    assert (previous.schema_version, previous.current) == ("2", False)
    assert previous.changed_fields == ("amount",)


def test_older_version_is_refused_naming_capability_and_version():
    reg = registry(V1, V2, V3)
    with pytest.raises(SchemaVersionRefused, match=r"'future-bar'.*'1'"):
        reg.admit_version(CAP, "1")
    with pytest.raises(SchemaVersionRefused, match=r"'future-bar'.*'vendor-7'"):
        reg.admit_version(CAP, "vendor-7")


def test_bump_records_changed_fields_and_must_follow_the_current_version():
    reg = registry(V1, V2)
    assert reg.for_capability(CAP).bump == SchemaBump("1", ("margin_rate",))
    with pytest.raises(RowProviderError, match="previous version"):
        reg.bump(replace(V3, bump=SchemaBump("1", ("amount",))), review=review(V3))
    with pytest.raises(RowProviderError, match="changed fields"):
        replace(V3, bump=SchemaBump("2", ()))
    with pytest.raises(RowProviderError, match="changed fields.*'volume'"):
        reg.bump(replace(V3, bump=SchemaBump("2", ("volume",))), review=review(V3))
    with pytest.raises(RowProviderError, match="does not record.*'amount'"):
        reg.bump(replace(V3, bump=SchemaBump("2", ("margin_rate",))), review=review(V3))


def test_bump_with_a_field_without_point_in_time_semantics_leaves_schema_unchanged():
    reg = registry(V1, V2)
    no_rule = review(V3, field_pit={"close": PIT["close"], "margin_rate": PIT["margin_rate"]})
    with pytest.raises(RowProviderError, match="'amount'.*known_at or availability"):
        reg.bump(V3, review=no_rule)
    assert reg.for_capability(CAP) is V2


def test_pinned_revision_window_uses_registered_previous_reader(tmp_path: Path):
    from joseph_dal.preflight import SourceSpec, preflight

    row = {"day": "2024-01-02", "symbol": "IF2401", "close": 1.0, "margin_rate": 0.2}
    old_spec = spec(fetch=lambda cells: [row])
    old = register_row_provider(old_spec, registry=registry(V1, V2))
    old_source = _BatchSource(
        old, old.capabilities[CAP], "local_first", tmp_path / "w", tmp_path / "t"
    )
    (root,) = old_source.acquire(frozenset({CELL}))
    current = preflight({CELL}, SourceSpec(old_source, revisions=(root,)))
    assert current.revisions[0].revision.record.schema_version == "2"
    new_spec = spec(fields=("close", "margin_rate", "amount"))
    new = register_row_provider(new_spec, registry=registry(V1, V2, V3), previous_reader=old)
    source = _BatchSource(
        new, new.capabilities[CAP], "strict_local", tmp_path / "w2", tmp_path / "t2"
    )
    no_reader = register_row_provider(new_spec, registry=registry(V1, V2, V3))
    without = _BatchSource(
        no_reader, no_reader.capabilities[CAP], "strict_local", tmp_path / "w0", tmp_path / "t0"
    )
    with pytest.raises(SchemaReaderMissing, match=r"'future-bar'.*'2'.*reader"):
        preflight({CELL}, SourceSpec(without, revisions=(root,)))
    result = preflight({CELL}, SourceSpec(source, revisions=(root,)))
    assert result.revisions[0].revision.record.schema_version == "2"
    assert next(source.iter_events(result.revisions[0].revision, CAP))[2]["margin_rate"] == 0.2
    assert result.manifest["revisions"][0]["record"]["schema_version"] == "2"
    v4 = replace(V3, schema_version="4", bump=SchemaBump("3", ("amount",)))
    refused = register_row_provider(new_spec, registry=registry(V1, V2, V3, v4))
    source = _BatchSource(
        refused, refused.capabilities[CAP], "strict_local", tmp_path / "w3", tmp_path / "t3"
    )
    with pytest.raises(SchemaVersionRefused, match=r"'future-bar'.*'2'"):
        preflight({CELL}, SourceSpec(source, revisions=(root,)))


def test_conditional_none_is_explicit_and_required_missing_is_still_refused(tmp_path: Path):
    schema = replace(V2, conditional_fields=("margin_rate",))
    reg = registry(V1, schema)
    row = {"day": "2024-01-02", "symbol": "IF2401", "close": 1.0, "margin_rate": None}
    registration = register_row_provider(spec(fetch=lambda cells: [row]), registry=reg)
    source = _BatchSource(
        registration, registration.capabilities[CAP], "local_first", tmp_path / "w", tmp_path / "t"
    )
    from joseph_dal.exceptions import DalHostError

    with pytest.raises(DalHostError, match="acquisition"):
        list(source.acquire(frozenset({CELL})))
    from joseph_dal.row_provider import check_missing

    del row["margin_rate"]
    with pytest.raises(RowProviderError, match="margin_rate"):
        check_missing(spec(), CELL, row, conditional_fields=schema.conditional_fields)
    row["margin_rate"] = None
    row["close"] = None
    with pytest.raises(RowProviderError, match="close"):
        check_missing(spec(), CELL, row, conditional_fields=schema.conditional_fields)


# 4.8 — absent fields are recorded as missing


def acquire(tmp_path: Path, rows):
    registration = register_row_provider(spec(fetch=lambda cells: rows), registry=registry())
    source = _BatchSource(
        registration, registration.capabilities[CAP], "local_first", tmp_path / "w", tmp_path / "t"
    )
    return registration, list(source.acquire(frozenset({CELL})))


def test_named_missing_diagnostic_is_admitted_and_visible(tmp_path: Path):
    row = {"day": "2024-01-02", "symbol": "IF2401", "close": 1.0, "missing": ["margin_rate"]}
    _, (root,) = acquire(tmp_path, [row])
    ((cell, _, payload),) = iter_rows(admit_receipt_file(root, "receipt.json"), spec=spec())
    assert cell == CELL
    assert payload["margin_rate"] is None
    assert payload["missing"] == ["margin_rate"]


@pytest.mark.parametrize(
    "row",
    [
        {"day": "2024-01-02", "symbol": "IF2401", "close": 1.0},
        {"day": "2024-01-02", "symbol": "IF2401", "close": 1.0, "margin_rate": None},
    ],
)
def test_silent_absence_is_refused_naming_the_field(tmp_path: Path, row):
    with pytest.raises(Exception, match="margin_rate"):
        acquire_raw(tmp_path, [row])


def acquire_raw(tmp_path, rows):
    from joseph_dal.row_store import write_rows

    return write_rows(
        [(CELL, row) for row in rows], spec=spec(), schema_version="2", out_dir=tmp_path
    )


@pytest.mark.parametrize(
    ("missing", "message"),
    [
        (["volume"], "undeclared field.*'volume'"),
        (["close"], "carries a value.*'close'"),
        ("margin_rate", "list of field names"),
    ],
)
def test_invalid_missing_diagnostics_are_refused(tmp_path: Path, missing, message):
    row = {"day": "2024-01-02", "symbol": "IF2401", "close": 1.0, "missing": missing}
    with pytest.raises(RowProviderError, match=message):
        acquire_raw(tmp_path, [row])


def test_rows_without_diagnostics_use_partitioned_format(tmp_path: Path):
    row = {"day": "2024-01-02", "symbol": "IF2401", "close": 1.0, "margin_rate": 0.1}
    record = acquire_raw(tmp_path, [row])
    assert [f.path for f in record.files] == [
        "partitions.json",
        "partitions/2024-01.parquet",
        "row-fields.json",
        "row-format.json",
    ]


# 4.9 — the review record and projection routing


def test_new_data_capability_requires_a_review():
    with pytest.raises(RowProviderError, match="'future-bar'.*review"):
        SchemaRegistry().register(V1)


def test_review_must_cover_every_field_with_point_in_time_semantics():
    with pytest.raises(RowProviderError, match="'close'.*known_at or availability"):
        SchemaRegistry().register(V1, review=review(V1, field_pit={"close": " "}))
    with pytest.raises(RowProviderError, match="outside the schema.*'amount'"):
        SchemaRegistry().register(V1, review=review(V1, field_pit={**PIT}))


def test_view_only_need_is_refused_and_routed_to_a_projection():
    view = CapabilitySchema(
        capability_id="contract-day-by-product", schema_version="1", fields=("close",)
    )
    reg = SchemaRegistry()
    for kind, upstream in (("view", (CAP,)), ("fact", (CAP,)), ("view", ())):
        with pytest.raises(ViewRoutedToProjection, match="projection") as caught:
            reg.register(view, review=review(view, kind=kind, projected_from=upstream))
        assert caught.value.capability_id == "contract-day-by-product"
        assert caught.value.projected_from == upstream
    assert "contract-day-by-product" not in reg
    route = reg.admit_projection("contract-day-by-product", (CAP,))
    assert route.projected_from == (CAP,)
    assert route.schema_version is None


def test_projection_without_projected_from_is_refused():
    with pytest.raises(RowProviderError, match="projected_from"):
        registry().admit_projection("contract-day-by-product", ())


def test_projection_row_provider_carrying_projected_from_is_admitted():
    projection = spec(provider_id="derived_rows", projected_from=("etf_daily_inputs",))
    registration = discover_batch_providers(
        [module_with({"derived_rows": projection})], schemas=registry(), controlled=True
    )["derived_rows"]
    declaration = registration.capabilities[CAP]
    assert declaration.projected_from == ("etf_daily_inputs",)
    assert declaration.schema_version == "2"


def test_derived_daily_bars_style_projection_provider_is_admitted():
    class DerivedDailyBars:
        provider_id = "derived_daily_bars"
        transports = ("file",)
        published_only = True
        capabilities = (
            CapabilityDeclaration(
                capability_id="spot-bar",
                schema_version="1",
                source="derived-file",
                history_mode="by_date",
                projected_from=("etf_daily_inputs",),
            ),
        )

    registration = discover_batch_providers(
        [module_with({"derived_daily_bars": DerivedDailyBars})]
    )["derived_daily_bars"]
    assert registration.capabilities["spot-bar"].projected_from == ("etf_daily_inputs",)


def test_bridged_revision_at_the_previous_version_is_admitted_as_a_projection():
    reg = registry(V1, V2, V3)
    route = reg.admit_projection(CAP, ("contract-day-vendor",), schema_version="2")
    assert (route.capability_id, route.schema_version, route.current) == (CAP, "2", False)
    assert route.projected_from == ("contract-day-vendor",)
    with pytest.raises(SchemaVersionRefused, match="'1'"):
        reg.admit_projection(CAP, ("contract-day-vendor",), schema_version="1")


def test_blank_projected_from_on_a_class_declaration_is_refused():
    class Blank:
        provider_id = "blank"
        transports = ("file",)
        capabilities = (
            CapabilityDeclaration(
                capability_id="spot-bar",
                schema_version="1",
                source="s",
                history_mode="by_date",
                projected_from=(" ",),
            ),
        )

    with pytest.raises(ProviderDiscoveryError, match="'blank'.*projected_from"):
        discover_batch_providers([module_with({"blank": Blank})])


def test_previous_revision_is_acquired_and_reused_from_cache(tmp_path: Path):
    from joseph_dal.preflight import GapError, preflight
    from joseph_dal.preflight_cache import cached_preflight

    row = {"day": "2024-01-02", "symbol": "IF2401", "close": 1.0, "margin_rate": 0.2}
    from hashlib import sha256

    cache = tmp_path / "cache" / ("provider-" + sha256(b"fixture").hexdigest())
    old = register_row_provider(
        spec(fetch=lambda cells: [row]), registry=registry(V1, V2), week=lambda: date(2024, 1, 8)
    )
    old_source = _BatchSource(old, old.capabilities[CAP], "local_first", tmp_path / "w", cache)
    first = cached_preflight({CELL}, old_source, cache)
    root = first.revisions[0].revision._root
    new = register_row_provider(
        spec(fields=("close", "margin_rate", "amount")),
        registry=registry(V1, V2, V3),
        previous_reader=old,
        week=lambda: date(2024, 1, 8),
    )

    class AcquiredSource(_BatchSource):
        def acquire(self, demand):
            return iter((root,))

    acquired = AcquiredSource(new, new.capabilities[CAP], "live", tmp_path / "w2", cache)
    result = preflight({CELL}, acquired)
    assert result.revisions[0].revision.record.schema_version == "2"
    source = _BatchSource(
        new, new.capabilities[CAP], "local_first", tmp_path / "w3", cache, on_gap="reject"
    )
    reused = cached_preflight({CELL}, source, cache)
    assert reused.revisions[0].revision.record.schema_version == "2"
    assert reused.manifest["host_counters"]["dispatch_attempts"] == 0
    assert next(source.iter_events(reused.revisions[0].revision, CAP))[2]["margin_rate"] == 0.2
    v4 = replace(V3, schema_version="4", bump=SchemaBump("3", ("amount",)))
    newer = register_row_provider(
        spec(fields=("close", "margin_rate", "amount")),
        registry=registry(V1, V2, V3, v4),
        week=lambda: date(2024, 1, 8),
    )
    latest = _BatchSource(
        newer, newer.capabilities[CAP], "local_first", tmp_path / "w4", cache, on_gap="reject"
    )
    with pytest.raises(GapError):
        cached_preflight({CELL}, latest, cache)
    rejected = AcquiredSource(newer, newer.capabilities[CAP], "live", tmp_path / "w5", cache)
    with pytest.raises(SchemaVersionRefused, match=r"'future-bar'.*'2'"):
        preflight({CELL}, rejected)
    assert root.exists()


@pytest.mark.parametrize("compatible", [True, 1])
def test_configured_previous_reader_preflight(tmp_path: Path, compatible):
    from joseph_api.env import Declaration

    from joseph_dal.exceptions import DalHostError
    from joseph_dal.preflight import SourceSpec, preflight

    row = {"day": "2024-01-02", "symbol": "IF2401", "close": 1.0, "margin_rate": 0.2}
    static = register_row_provider(spec(fetch=lambda cells: [row]), registry=registry(V1, V2))
    producer = _BatchSource(
        static, static.capabilities[CAP], "local_first", tmp_path / "w", tmp_path / "t"
    )
    (root,) = producer.acquire(frozenset({CELL}))
    calls = []

    @dataclass(frozen=True)
    class Session:
        setting: str

        def compatible(self, revision):
            calls.append(("compatible", self.setting))
            return compatible

        def coverage(self, revision):
            calls.append(("coverage", self.setting))
            return static.provider.coverage(revision)

        def iter_events(self, revision, capability):
            calls.append(("decode", self.setting))
            return static.provider.iter_events(revision, capability)

    class Configured:
        provider_id = "fixture"
        transports = ("file",)
        capabilities = (static.capabilities[CAP],)
        offline_declarations = (Declaration(owner="test", name="VALUE", required=True),)

        @staticmethod
        def offline_session(values):
            return Session(values["VALUE"])

    old = discover_batch_providers(
        [module_with({"fixture": Configured})], offline_config={"VALUE": "old-config"}
    )["fixture"]
    new = register_row_provider(
        spec(fields=("close", "margin_rate", "amount")),
        registry=registry(V1, V2, V3),
        previous_reader=old,
    )
    source = _BatchSource(
        new, new.capabilities[CAP], "strict_local", tmp_path / "w2", tmp_path / "t2"
    )
    if type(compatible) is not bool:
        with pytest.raises(DalHostError, match="invalid compatibility"):
            preflight({CELL}, SourceSpec(source, revisions=(root,)))
        return
    result = preflight({CELL}, SourceSpec(source, revisions=(root,)))
    assert next(source.iter_events(result.revisions[0].revision, CAP))[2]["margin_rate"] == 0.2
    assert (
        next(source.iter_events_scoped(result.revisions[0].revision, CAP, cells=frozenset({CELL})))[
            2
        ]["margin_rate"]
        == 0.2
    )
    assert calls == [
        ("compatible", "old-config"),
        ("coverage", "old-config"),
        ("decode", "old-config"),
        ("decode", "old-config"),
        ("decode", "old-config"),
    ]


@pytest.mark.parametrize("boundary_mode", ["valid", "not_closed", "invalid"])
def test_published_cache_uses_configured_previous_revision_boundary(tmp_path: Path, boundary_mode):
    import hashlib
    import json
    from datetime import UTC, datetime

    from joseph_api import RevisionFile, RevisionRecord
    from joseph_api.env import Declaration

    from joseph_dal.coverage import Coverage
    from joseph_dal.preflight import GapError
    from joseph_dal.preflight_cache import cached_preflight
    from joseph_dal.publish import publish_revision

    cache = tmp_path / "cache"
    cache.mkdir()
    payload = json.dumps({"closed_before": "2024-01-08", "margin_rate": 0.2}).encode()

    class Exporter:
        def export(self, capability, window, out_dir):
            (out_dir / "legacy.json").write_bytes(payload)
            files = (
                RevisionFile(
                    path="legacy.json",
                    size=len(payload),
                    digest=hashlib.sha256(payload).hexdigest(),
                ),
            )
            digest = RevisionRecord.compute_content_digest(CAP, "2", "fixture", files)
            return RevisionRecord(
                capability_id=CAP,
                schema_version="2",
                source="fixture",
                revision_id=digest,
                content_digest=digest,
                files=files,
            )

    root = cache / "legacy"
    publish_revision(Exporter(), CAP, None, root, receipt_name="receipt.json")
    calls = []

    @dataclass(frozen=True)
    class Session:
        mode: str

        def compatible(self, revision):
            return True

        def coverage(self, revision):
            return Coverage("fixture", "2", frozenset({CELL}), True)

        def iter_events(self, revision, capability):
            doc = json.loads(revision.read_bytes("legacy.json"))
            yield CELL, datetime(2024, 1, 2, tzinfo=UTC), {"margin_rate": doc["margin_rate"]}

        def closed_week_before_for_revision(self, revision):
            calls.append(self.mode)
            if self.mode == "invalid":
                return "2024-01-08"
            if self.mode == "not_closed":
                return date(2024, 1, 2)
            return date.fromisoformat(
                json.loads(revision.read_bytes("legacy.json"))["closed_before"]
            )

    class Legacy:
        provider_id = "fixture"
        transports = ("file",)
        published_only = True
        capabilities = (
            CapabilityDeclaration(
                capability_id=CAP, schema_version="2", source="fixture", history_mode="by_date"
            ),
        )
        offline_declarations = (Declaration(owner="test", name="MODE", required=True),)

        @staticmethod
        def offline_session(values):
            return Session(values["MODE"])

    old = discover_batch_providers(
        [module_with({"fixture": Legacy})], offline_config={"MODE": boundary_mode}
    )["fixture"]
    new = register_row_provider(
        spec(fields=("close", "margin_rate", "amount")),
        registry=registry(V1, V2, V3),
        previous_reader=old,
        transports=("file",),
        published_only=True,
        week=lambda: date(2024, 1, 8),
    )
    source = _BatchSource(
        new, new.capabilities[CAP], "local_first", tmp_path / "work", cache, on_gap="reject"
    )
    if boundary_mode == "invalid":
        with pytest.raises(ValueError, match="reliable closed week boundary"):
            cached_preflight({CELL}, source, cache)
    elif boundary_mode == "not_closed":
        with pytest.raises(GapError):
            cached_preflight({CELL}, source, cache)
    else:
        result = cached_preflight({CELL}, source, cache)
        assert result.revisions[0].revision.record.schema_version == "2"
        assert result.manifest["host_counters"]["dispatch_attempts"] == 0
        revision = result.revisions[0].revision
        assert next(source.iter_events(revision, CAP))[2]["margin_rate"] == 0.2
        v4 = replace(V3, schema_version="4", bump=SchemaBump("3", ("amount",)))
        latest = register_row_provider(
            spec(fields=("close", "margin_rate", "amount")), registry=registry(V1, V2, V3, v4)
        )
        with pytest.raises(SchemaVersionRefused, match=r"'future-bar'.*'2'"):
            latest.provider.closed_week_before_for_revision(revision)
        current = register_row_provider(
            spec(), registry=registry(V1, V2), week=lambda: date(2024, 1, 8)
        )
        assert current.provider.closed_week_before_for_revision(revision) == date.min
        row = {"day": "2024-01-02", "symbol": "IF2401", "close": 1.0, "margin_rate": 0.2}
        stamped = register_row_provider(
            spec(fetch=lambda cells: [row]),
            registry=registry(V1, V2),
            week=lambda: date(2024, 1, 15),
        )
        producer = _BatchSource(
            stamped, stamped.capabilities[CAP], "local_first", tmp_path / "w", tmp_path / "t"
        )
        (stamped_root,) = producer.acquire(frozenset({CELL}))
        assert current.provider.closed_week_before_for_revision(
            admit_receipt_file(stamped_root, "receipt.json")
        ) == date(2024, 1, 8)
    assert calls == [boundary_mode]
