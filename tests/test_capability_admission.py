"""Capability descriptor registry and generic admission contract tests."""

from __future__ import annotations

import json
import os
from datetime import UTC, date, datetime
from hashlib import sha256
from pathlib import Path
from types import ModuleType, SimpleNamespace
from typing import Any

import pytest
from joseph_api import RevisionFile, RevisionRecord

from joseph_dal import (
    CORPORATE_ACTION,
    CUSTOMIZED_DATA,
    EXECUTION_COSTS,
    FUTURE_BAR,
    FUTURE_BAR_MINUTE,
    FUTURE_CONTRACT_AUTHORITY,
    FUTURE_CONTRACT_CATALOG,
    FUTURE_MEMBER_POSITIONS,
    FUTURES_OPEN,
    INDEX_CONSTITUENTS,
    SECURITY_STATUS,
    SPOT_BAR,
    SPOT_BAR_MINUTE,
    TRADING_CALENDAR,
    AdmissionContext,
    AdmissionError,
    AdmissionRequest,
    AuthorityContext,
    CapabilityDeclaration,
    CoverageCell,
    admit_capabilities,
    capability_descriptor,
    capability_descriptor_for_receipt,
    capability_descriptors,
    collect_capability_declarations,
    default_capability_registry,
    resolve_authority,
    resolve_capability_id,
    resolve_expected_record,
    validate_admission_config,
    validate_capability_id,
    validate_capability_keys,
)
from joseph_dal._cache_store import mark_managed
from joseph_dal.batch import _BatchSource, discover_batch_providers, select_preflight
from joseph_dal.capability_ids import CRYPTO_HISTORY_IDS
from joseph_dal.coverage import Coverage
from joseph_dal.exceptions import RevisionVerificationError
from joseph_dal.legacy_adapter import LegacyAdapter, register_legacy_adapter
from joseph_dal.preflight import GapError, LegacyIntervalError, SourceSpec, preflight
from joseph_dal.republication import authority_lineage
from joseph_dal.row_provider import RowProviderSpec
from joseph_dal.row_registration import register_row_provider
from joseph_dal.schemas import default_registry
from joseph_dal.verify import (
    admit_receipt_file,
    count_admissions,
    count_hash_bytes,
)

DAY = date(2024, 1, 2)
NEXT = date(2024, 1, 3)
STAMP = datetime(2024, 1, 2, 7, tzinfo=UTC)


def _events(
    rows: list[dict[str, Any]], capability: str
) -> list[tuple[CoverageCell, datetime, dict]]:
    events = []
    for row in rows:
        cell = CoverageCell(
            capability,
            date.fromisoformat(row["day"]),
            row.get("symbol"),
            row.get("interval"),
        )
        stamp = datetime.fromisoformat(row.get("timestamp", "2024-01-02T07:00:00+00:00"))
        events.append((cell, stamp, row))
    return events


def _event_revision(
    root: Path,
    record_capability: str,
    events: list[tuple[CoverageCell, datetime, dict]],
    *,
    source: str = "fixture",
    schema_version: str | None = None,
    revision_id: str = "r1",
    extra_files: dict[str, bytes] | None = None,
) -> RevisionRecord:
    if schema_version is None:
        schema_version = (
            "2" if record_capability in ("future-bar", "future-contract-catalog") else "1"
        )
    root.mkdir(parents=True, exist_ok=True)
    payload = json.dumps(
        [
            {
                "cell": {
                    "capability_id": cell.capability_id,
                    "day": cell.day.isoformat() if cell.day else None,
                    "symbol": cell.symbol,
                    **({"interval": cell.interval} if cell.interval is not None else {}),
                },
                "timestamp": stamp.isoformat(),
                "row": row,
            }
            for cell, stamp, row in events
        ]
    ).encode()
    (root / "data").write_bytes(payload)
    files = [RevisionFile(path="data", size=len(payload), digest=sha256(payload).hexdigest())]
    for name, content in (extra_files or {}).items():
        (root / name).write_bytes(content)
        files.append(RevisionFile(path=name, size=len(content), digest=sha256(content).hexdigest()))
    record = RevisionRecord(
        capability_id=record_capability,
        schema_version=schema_version,
        source=source,
        revision_id=revision_id,
        content_digest=RevisionRecord.compute_content_digest(
            record_capability, schema_version, source, tuple(files)
        ),
        files=tuple(files),
    )
    (root / "receipt.json").write_text(record.to_json())
    return record


def _authority_revision(
    root: Path,
    records: list[RevisionRecord],
    *,
    capability: str = "future-contract-authority",
    source: str = "authority",
    revision_id: str = "authority",
) -> RevisionRecord:
    lineage = authority_lineage(records)
    return _event_revision(
        root,
        capability,
        [],
        source=source,
        revision_id=revision_id,
        extra_files={"lineage.json": lineage},
    )


def _file_provider(
    provider_id: str,
    capability: str,
    events: list[tuple[CoverageCell, datetime, dict]],
    *,
    source: str = "fixture",
    schema_version: str | None = None,
    requires_expected_record: bool = False,
    published_only: bool = False,
    legacy_id: str | None = None,
    marker: dict[str, str] | None = None,
    provider_policy_flags: Any = None,
    cache_default: bool | None = None,
    calls: list[str] | None = None,
) -> Any:
    _provider_id = provider_id
    _capability = capability
    _source = source
    _schema_version = schema_version or (
        "2" if capability in ("future-bar", "future-contract-catalog") else "1"
    )
    _requires_expected_record = requires_expected_record
    _published_only = published_only
    _legacy_id = legacy_id
    _marker = marker
    _calls = calls
    cells = frozenset(cell for cell, _, _ in events)

    class Provider:
        provider_id = _provider_id
        source = _source
        transports = ("file",)
        published_only = _published_only
        requires_expected_record = _requires_expected_record
        receipt_name = "receipt.json"
        legacy_capability_id = _legacy_id
        legacy_adapter = _marker
        supported_intervals = (1, 5)

        capabilities = (
            CapabilityDeclaration(
                capability_id=_capability,
                schema_version=_schema_version,
                source=_source,
                history_mode="by_date",
            ),
        )

        @staticmethod
        def compatible(revision: Any) -> bool:
            return (revision.record.source, revision.record.capability_id) == (
                _source,
                _legacy_id or _capability,
            )

        @staticmethod
        def coverage(revision: Any) -> Coverage:
            return Coverage(_source, revision.record.schema_version, cells, True)

        @staticmethod
        def closed_week_before() -> date:
            return date(2100, 1, 1)

        @staticmethod
        def closed_week_before_for_revision(revision: Any) -> date:
            return date(2100, 1, 1)

        @staticmethod
        def iter_events(revision: Any, requested: str) -> Any:
            if _calls is not None:
                _calls.append(requested)
            for entry in json.loads(revision.read_bytes("data")):
                raw = entry["cell"]
                cell = CoverageCell(
                    raw["capability_id"],
                    date.fromisoformat(raw["day"]) if raw.get("day") else None,
                    raw.get("symbol"),
                    raw.get("interval"),
                )
                yield (
                    cell,
                    datetime.fromisoformat(entry["timestamp"]),
                    entry["row"],
                )

        @staticmethod
        def admit_schema_version(version: str) -> None:
            if version != _schema_version:
                raise ValueError("unsupported schema version")

        def acquire(self, demand: frozenset[CoverageCell], *, target_dir: Path) -> Any:
            if _calls is not None:
                _calls.append("acquire")
            raise ValueError("fixture cannot acquire")

    if provider_policy_flags is not None:
        Provider.provider_policy_flags = provider_policy_flags  # type: ignore[attr-defined]
    if cache_default is not None:
        Provider.cache_default = cache_default  # type: ignore[attr-defined]
    module = ModuleType(f"capability_admission_fixture_{_provider_id}")
    vars(module)["DAL_PROVIDERS"] = {_provider_id: Provider}
    return discover_batch_providers([module])[_provider_id]


def _spot_event(day: date = DAY, symbol: str = "X") -> tuple[CoverageCell, datetime, dict]:
    return (
        CoverageCell("spot-bar", day, symbol),
        datetime.combine(day, datetime.min.time(), UTC),
        {
            "day": day.isoformat(),
            "symbol": symbol,
            "close": 1.0,
            "known_at": "2024-01-02T00:00:00+00:00",
        },
    )


def _request(
    tmp_path: Path,
    demands: dict[str, Any],
    sources: dict[str, Any],
    providers: dict[str, Any],
    **kwargs: Any,
) -> AdmissionRequest:
    return AdmissionRequest(
        demands=demands,
        sources=sources,
        providers=providers,
        work_dir=kwargs.pop("work_dir", tmp_path / "work"),
        base_dir=kwargs.pop("base_dir", tmp_path),
        **kwargs,
    )


def _legacy_adapter(
    old_id: str,
    target: str,
    cells: list[CoverageCell],
    events: list[tuple[CoverageCell, datetime, dict]],
    *,
    source: str = "fixture",
    adapter_id: str = "legacy",
    provider_id: str = "fixture",
    pinned_events: list[tuple[CoverageCell, datetime, dict]] | None = None,
) -> Any:
    def coverage(revision: Any) -> Coverage:
        return Coverage(source, "1", frozenset(cells), True)

    def decode(revision: Any, requested: frozenset[CoverageCell]) -> Any:
        if pinned_events is not None:
            for event in pinned_events:
                cell, stamp, row = event
                if cell in requested:
                    yield cell, stamp, row
            return
        for cell, stamp, row in events:
            if cell in requested:
                yield cell, stamp, row

    adapter = LegacyAdapter(
        adapter_id,
        provider_id,
        source,
        "1",
        old_id,
        coverage,
        decode,
    )
    return register_legacy_adapter(adapter)


# ---------------------------------------------------------------------------
# Capability descriptor registry


def test_every_canonical_capability_has_descriptor() -> None:
    schemas = {schema.capability_id: schema for schema in default_registry().schemas()}
    descriptors = capability_descriptors()
    assert {item.capability_id for item in descriptors} == set(schemas)
    assert len(descriptors) == 21
    for descriptor in descriptors:
        assert descriptor.schema is not None
        assert descriptor.schema.capability_id == descriptor.capability_id
        assert descriptor.schema_version == schemas[descriptor.capability_id].schema_version
        assert descriptor.fields == schemas[descriptor.capability_id].fields
        assert descriptor.pit_fields == schemas[descriptor.capability_id].pit_fields
        assert descriptor.demand_shape.dimensions
        assert descriptor.policy.minute == descriptor.minute
        assert capability_descriptor(descriptor.capability_id) is descriptor


def test_canonical_constant_exports_match_descriptor_registry() -> None:
    constants = {
        SPOT_BAR: "spot-bar",
        SPOT_BAR_MINUTE: "spot-bar-minute",
        FUTURE_BAR: "future-bar",
        FUTURE_BAR_MINUTE: "future-bar-minute",
        FUTURE_CONTRACT_CATALOG: "future-contract-catalog",
        "execution-terms": "execution-terms",
        EXECUTION_COSTS: "execution-costs",
        TRADING_CALENDAR: "trading-calendar",
        CORPORATE_ACTION: "corporate-action",
        SECURITY_STATUS: "security-status",
        FUTURE_CONTRACT_AUTHORITY: "future-contract-authority",
        INDEX_CONSTITUENTS: "index-constituents",
        FUTURE_MEMBER_POSITIONS: "future-member-positions",
        CUSTOMIZED_DATA: "customized-data",
        FUTURES_OPEN: "futures_open",
    }
    registry_ids = {descriptor.capability_id for descriptor in capability_descriptors()}
    assert set(constants) == registry_ids - CRYPTO_HISTORY_IDS
    assert all(name == value for name, value in constants.items())
    assert validate_capability_keys({name: None for name in constants}, declared=[]) == tuple(
        constants
    )
    with pytest.raises(ValueError, match="future-bar"):
        validate_capability_keys({"contract-observation": None}, declared=[])
    assert validate_capability_keys({"futures_open": None, "future-bar": None}) == (
        "futures_open",
        "future-bar",
    )


def test_futures_open_descriptor_and_provider_admission(tmp_path: Path) -> None:
    descriptor = capability_descriptor(FUTURES_OPEN)
    assert descriptor.capability_id == "futures_open"
    assert descriptor.schema_version == "1"
    assert descriptor.fields == (
        "day",
        "subject",
        "symbol",
        "timestamp",
        "known_at",
        "session_open",
        "tradable",
        "capacity",
        "price",
    )
    assert descriptor.pit_fields == (
        "session_open",
        "known_at",
        "price",
        "tradable",
        "capacity",
        "timestamp",
    )
    assert not descriptor.minute
    assert not descriptor.authority_governed
    assert descriptor.policy.derived_demands == ()
    assert descriptor.demand_shape.dimensions == ("day", "symbol")
    assert descriptor.demand_shape.dated
    assert descriptor.demand_shape.symbol_scoped
    assert not descriptor.demand_shape.interval_scoped
    cell = CoverageCell(FUTURES_OPEN, DAY, "CFFEX.IF2502")
    event = (
        cell,
        STAMP,
        {
            "day": DAY.isoformat(),
            "subject": "CFFEX.IF",
            "symbol": "CFFEX.IF2502",
            "timestamp": STAMP.isoformat(),
            "known_at": STAMP.isoformat(),
            "session_open": STAMP.isoformat(),
            "tradable": True,
            "capacity": 10,
            "price": 3.0,
        },
    )
    provider = _file_provider("opening", FUTURES_OPEN, [event])
    root = tmp_path / "opening"
    record = _event_revision(root, FUTURES_OPEN, [event])
    result = admit_capabilities(
        _request(
            tmp_path,
            {FUTURES_OPEN: {cell}},
            {FUTURES_OPEN: ["opening"]},
            {"opening": provider},
            revisions={FUTURES_OPEN: [root]},
        )
    )
    admitted = result.capability(FUTURES_OPEN)
    assert admitted.scope == frozenset({cell})
    assert admitted.result.revisions[0].revision.record == record
    assert result.provenance[FUTURES_OPEN]["revisions"][0]["revision_id"] == record.revision_id
    stream = result.stream(FUTURES_OPEN)
    try:
        row = stream.next()
    finally:
        stream.close()
    assert row["symbol"] == "CFFEX.IF2502" and row["price"] == 3.0


def test_descriptors_expose_minute_interval_and_legacy_implications() -> None:
    futures = capability_descriptor("future-bar-minute")
    spot = capability_descriptor("spot-bar-minute")
    for descriptor in (futures, spot):
        assert descriptor.minute
        assert descriptor.interval_rule.minute
        assert descriptor.interval_rule.requires_explicit_positive
        assert descriptor.interval_rule.minute_interval == 5
        assert descriptor.demand_shape.dimensions == ("day", "symbol", "interval")
        assert descriptor.demand_shape.interval_scoped
        assert descriptor.policy.derived_demands == ()
        assert descriptor.validate_interval(descriptor.capability_id, 5) == 5
        with pytest.raises(ValueError, match="explicit positive minute interval"):
            descriptor.validate_interval(descriptor.capability_id, None)
        with pytest.raises(ValueError, match="explicit positive minute interval"):
            descriptor.validate_interval(descriptor.capability_id, 0)
    assert futures.interval_rule.legacy_implied_intervals == {"contract-bars-5m": 5}
    assert spot.interval_rule.legacy_implied_intervals == {"index-bars-5m": 5}
    assert spot.interval_rule.legacy_explicit_interval_ids == ("index-bar-minute",)
    assert futures.declared_interval("contract-bars-5m") == 5
    assert spot.declared_interval("index-bars-5m") == 5
    with pytest.raises(ValueError, match="legacy capability 'contract-bars-5m'.*interval 5.*3"):
        futures.validate_interval("contract-bars-5m", 3)
    with pytest.raises(ValueError, match="legacy capability 'contract-bars-5m'.*missing interval"):
        futures.validate_interval("contract-bars-5m", None)
    with pytest.raises(ValueError, match="positive minute interval"):
        spot.validate_interval("index-bar-minute", None)
    assert spot.validate_interval("index-bar-minute", 5) == 5
    assert not capability_descriptor("spot-bar").minute


def test_descriptor_policy_roles_and_predicates_are_declarative() -> None:
    spot = capability_descriptor("spot-bar")
    assert not spot.policy.authority_governed
    assert spot.policy.provider_flags.enabled("corporate_action_verification")
    assert spot.policy.resolve(instrument_kind="index").roles == ("index_identity",)

    future = capability_descriptor("future-bar")
    assert future.policy.authority_governed
    assert future.policy.resolve().requires_authority_lineage

    minute = capability_descriptor("spot-bar-minute")
    index_policy = minute.policy.resolve(instrument_kind="index", authority_binding="futures")
    assert index_policy.authority_governed
    assert index_policy.requires_authority_lineage
    assert index_policy.published_only_requires_pin
    assert index_policy.expected_record_capability_ids == ("index-bars-5m", "index-bar-minute")
    standalone = minute.policy.resolve(
        instrument_kind="tradable_spot", authority_binding="standalone"
    )
    assert not standalone.authority_governed
    assert not standalone.requires_authority_lineage
    assert not standalone.published_only_requires_pin
    legacy_index = minute.policy.resolve(legacy_capability_id="index-bars-5m")
    assert legacy_index.requires_authority_lineage
    assert "legacy_index_authority" in legacy_index.roles

    catalog = capability_descriptor("future-contract-catalog")
    rules = {rule.relation: rule.target_capability_id for rule in catalog.policy.derived_demands}
    assert rules == {"catalog_to_future_bar": "future-bar"}
    with pytest.raises(ValueError, match="future-bar"):
        capability_descriptor("contract-observation")

    costs = capability_descriptor("execution-costs")
    assert costs.policy.provider_flags.enabled("requires_published_revision")
    authority = capability_descriptor("future-contract-authority")
    assert authority.policy.provider_flags.enabled("authority_receipt")
    canonical = authority.policy.resolve(legacy_capability_id="future-contract-authority")
    historical = authority.policy.resolve(legacy_capability_id="contract-authority")
    assert not canonical.exact_expected_record
    assert historical.exact_expected_record
    assert historical.requires_expected_record
    assert capability_descriptor_for_receipt("contract-authority").capability_id == (
        "future-contract-authority"
    )


def test_canonical_validation_rejects_retired_and_unknown_ids() -> None:
    assert validate_capability_id("future-bar") == "future-bar"
    assert resolve_capability_id("corporate-action") == "corporate-action"
    with pytest.raises(
        ValueError, match="retired capability 'contract-catalog'; use 'future-contract-catalog'"
    ):
        validate_capability_id("contract-catalog")
    with pytest.raises(ValueError, match="unknown capability 'not-a-capability'") as unknown:
        validate_capability_id("not-a-capability")
    assert "use " not in str(unknown.value)
    with pytest.raises(
        ValueError, match="retired capability 'contract-catalog'.*future-contract-catalog"
    ):
        validate_capability_id("contract-catalog", declared={"contract-catalog": object()})
    with pytest.raises(ValueError, match="unknown capability 'missing-one'"):
        validate_capability_keys({"future-bar": None, "missing-one": None})
    with pytest.raises(
        ValueError,
        match="retired capability 'contract-catalog'.*future-contract-catalog.*dal.sources",
    ):
        validate_capability_keys({"contract-catalog": None}, label="dal.sources")
    declaration = CapabilityDeclaration(
        capability_id="custom-5m",
        schema_version="1",
        source="fixture",
        history_mode="by_date",
    )
    assert validate_capability_id("custom-5m", declared=[declaration]) == "custom-5m"
    assert validate_capability_keys(
        {"custom-5m": None, "future-bar": None}, declared=[declaration]
    ) == ("custom-5m", "future-bar")
    custom = capability_descriptor("custom-5m", declared=[declaration])
    assert custom.declared
    assert not custom.minute
    assert custom.schema is None
    assert custom.schema_version == "1"
    assert custom.fields == ()
    assert "custom-5m" not in default_capability_registry()
    with pytest.raises(ValueError, match="unknown capability 'custom-5m'"):
        validate_capability_id("custom-5m")


def test_declared_capability_admission_works_without_builtin_schema(tmp_path: Path) -> None:
    capability = "example-bars"
    cell = CoverageCell(capability, DAY, "CFFEX.IF")
    event = (cell, STAMP, {"day": DAY.isoformat(), "symbol": "CFFEX.IF", "close": 2.0})
    provider = _file_provider("example", capability, [event])
    root = tmp_path / "revision"
    record = _event_revision(root, capability, [event])
    result = admit_capabilities(
        _request(
            tmp_path,
            {capability: {cell}},
            {capability: ["example"]},
            {"example": provider},
            revisions={capability: [root]},
        )
    )
    admitted = result.capability(capability)
    assert admitted.scope == frozenset({cell})
    assert admitted.result.revisions[0].revision.record == record
    assert result.provenance[capability]["provider"] == "example"
    assert result.provenance[capability]["revisions"][0]["revision_id"] == record.revision_id
    assert result.derived_demands == {}


# ---------------------------------------------------------------------------
# Independent expected records and minute paths


def _minute_setup(
    tmp_path: Path, *, interval: int = 5
) -> tuple[Any, Path, RevisionRecord, CoverageCell]:
    capability = "spot-bar-minute"
    cell = CoverageCell(capability, DAY, "X", interval)
    event = (cell, STAMP, {"day": DAY.isoformat(), "symbol": "X", "close": 3.0})
    provider = _file_provider("minute", capability, [event])
    root = tmp_path / "revision"
    record = _event_revision(root, capability, [event])
    return provider, root, record, cell


@pytest.mark.parametrize(
    ("kind", "message"),
    [
        ("inside", "outside its revision"),
        ("symlink", "outside its revision|independent of the receipt"),
        ("hardlink", "independent of the receipt"),
        ("missing", "missing or unreadable expected record"),
        ("malformed", "malformed expected record"),
        ("wrong_source", "source mismatch"),
        ("wrong_capability", "capability mismatch"),
        ("wrong_digest", "content_digest|revision pin mismatch"),
    ],
)
def test_expected_record_validation_matrix(tmp_path: Path, kind: str, message: str) -> None:
    provider, root, record, cell = _minute_setup(tmp_path)
    expected = tmp_path / "expected.json"
    if kind == "inside":
        (root / "expected.json").write_text(record.to_json())
        expected = root / "expected.json"
    elif kind == "symlink":
        expected.symlink_to(root / "receipt.json")
    elif kind == "hardlink":
        os.link(root / "receipt.json", expected)
    elif kind == "malformed":
        expected.write_text("{not json")
    elif kind == "wrong_source":
        expected.write_text(record.model_copy(update={"source": "other"}).to_json())
    elif kind == "wrong_capability":
        expected.write_text(
            record.model_copy(update={"capability_id": "future-bar-minute"}).to_json()
        )
    elif kind == "wrong_digest":
        expected.write_text(record.model_copy(update={"content_digest": "0" * 64}).to_json())
    calls: list[str] = []
    provider = _file_provider(
        "minute", "spot-bar-minute", [(cell, STAMP, {"close": 3.0})], calls=calls
    )
    request = _request(
        tmp_path,
        {"spot-bar-minute": {cell}},
        {"spot-bar-minute": ["minute"]},
        {"minute": provider},
        revisions={"spot-bar-minute": [root]},
        expected_records={"spot-bar-minute": expected.relative_to(tmp_path)},
    )
    with pytest.raises(AdmissionError, match=message) as caught:
        admit_capabilities(request)
    assert "spot-bar-minute" in str(caught.value)
    assert calls == []


def test_expected_record_success_and_boundaries(tmp_path: Path) -> None:
    provider, root, record, cell = _minute_setup(tmp_path)
    expected = tmp_path / "expected.json"
    expected.write_text(record.to_json())
    result = admit_capabilities(
        _request(
            tmp_path,
            {"spot-bar-minute": {cell}},
            {"spot-bar-minute": ["minute"]},
            {"minute": provider},
            revisions={"spot-bar-minute": [root]},
            expected_records={"spot-bar-minute": expected},
        )
    )
    admitted = result.capability("spot-bar-minute")
    assert admitted.scope == frozenset({cell})
    assert admitted.expected_record == record
    provenance = result.provenance["spot-bar-minute"]
    assert provenance["provider"] == "minute"
    assert provenance["source"] == "fixture"
    assert provenance["expected_record"]["revision_id"] == record.revision_id
    assert provenance["revisions"][0]["content_digest"] == record.content_digest
    stream = result.stream("spot-bar-minute")
    try:
        assert stream.next()["close"] == 3.0
    finally:
        stream.close()

    absent = _request(
        tmp_path,
        {"spot-bar-minute": {cell}},
        {"spot-bar-minute": ["minute"]},
        {"minute": provider},
        expected_records={"spot-bar-minute": expected},
    )
    with pytest.raises(
        AdmissionError,
        match="expected record for capability 'spot-bar-minute' requires exactly one pinned revision",
    ):
        admit_capabilities(absent)
    multiple = _request(
        tmp_path,
        {"spot-bar-minute": {cell}},
        {"spot-bar-minute": ["minute"]},
        {"minute": provider},
        revisions={"spot-bar-minute": [root, tmp_path / "second"]},
        expected_records={"spot-bar-minute": expected},
    )
    with pytest.raises(
        AdmissionError,
        match="expected record for capability 'spot-bar-minute' requires exactly one pinned revision",
    ):
        admit_capabilities(multiple)
    # Absolute revisions avoid requiring base_dir until the relative expected record resolves.
    absolute = _request(
        tmp_path,
        {"spot-bar-minute": {cell}},
        {"spot-bar-minute": ["minute"]},
        {"minute": provider},
        revisions={"spot-bar-minute": [root]},
        expected_records={"spot-bar-minute": "expected.json"},
        base_dir=None,
    )
    # Revisions above are absolute; the expected record still requires a base directory.
    with pytest.raises(AdmissionError, match="expected record.*capability 'spot-bar-minute'"):
        admit_capabilities(absolute)


def test_required_expected_record_missing_is_named(tmp_path: Path) -> None:
    _provider, root, _record, cell = _minute_setup(tmp_path)
    provider = _file_provider(
        "minute", "spot-bar-minute", [(cell, STAMP, {"close": 3.0})], requires_expected_record=True
    )
    request = _request(
        tmp_path,
        {"spot-bar-minute": {cell}},
        {"spot-bar-minute": ["minute"]},
        {"minute": provider},
        revisions={"spot-bar-minute": [root]},
    )
    with pytest.raises(
        AdmissionError, match="capability 'spot-bar-minute'.*missing required expected record"
    ):
        admit_capabilities(request)
    missing_path = _request(
        tmp_path,
        {"spot-bar-minute": {cell}},
        {"spot-bar-minute": ["minute"]},
        {"minute": provider},
        revisions={"spot-bar-minute": [root]},
        expected_records={"spot-bar-minute": "absent.json"},
    )
    with pytest.raises(
        AdmissionError, match="capability 'spot-bar-minute'.*missing or unreadable expected record"
    ):
        admit_capabilities(missing_path)


def test_wrong_minute_granularity_rejected_before_decode(tmp_path: Path) -> None:
    capability = "spot-bar-minute"
    five = CoverageCell(capability, DAY, "X", 5)
    one = CoverageCell(capability, DAY, "X", 1)
    calls: list[str] = []
    provider = _file_provider("minute", capability, [(five, STAMP, {"close": 3.0})], calls=calls)
    root = tmp_path / "revision"
    _event_revision(root, capability, [(five, STAMP, {"close": 3.0})])
    with pytest.raises(
        AdmissionError,
        match="unsupported minute interval.*spot-bar-minute|spot-bar-minute.*unsupported minute interval",
    ):
        admit_capabilities(
            _request(
                tmp_path,
                {capability: {CoverageCell(capability, DAY, "X", 15)}},
                {capability: ["minute"]},
                {"minute": provider},
                revisions={capability: [root]},
            )
        )
    assert calls == []
    with pytest.raises(GapError) as mismatch:
        admit_capabilities(
            _request(
                tmp_path,
                {capability: {one}},
                {capability: ["minute"]},
                {"minute": provider},
                revisions={capability: [root]},
            )
        )
    assert capability in str(mismatch.value) and "interval=1" in str(mismatch.value)
    assert calls == []


@pytest.mark.parametrize(
    ("old", "target", "other"),
    [
        ("contract-bars-5m", "future-bar-minute", "spot-bar-minute"),
        ("index-bars-5m", "spot-bar-minute", "future-bar-minute"),
    ],
)
def test_legacy_implied_interval_validated_before_decode(
    tmp_path: Path, old: str, target: str, other: str
) -> None:
    cell = CoverageCell(target, DAY, "X", 5)
    old_cell = CoverageCell(old, DAY, "X")
    old_event = (old_cell, STAMP, {"close": 3.0})
    provider = _legacy_adapter(old, target, [old_cell], [old_event])
    root = tmp_path / "revision"
    record = _event_revision(root, old, [(cell, STAMP, {"close": 3.0})])
    expected = tmp_path / "expected.json"
    expected.write_text(record.to_json())
    authority_root = tmp_path / f"authority-{old}"
    authority_record = _authority_revision(authority_root, [record])
    authority = AuthorityContext(
        admit_receipt_file(authority_root, "receipt.json", authority_record),
        pinned=True,
    )
    # Decode paths are only reached after admission; the fixture decoder yields the requested cell.
    request_args = {
        "demands": {target: {cell}},
        "sources": {target: ["fixture"]},
        "providers": {"fixture": provider},
        "revisions": {target: [root]},
        "expected_records": {target: expected},
        "authority": authority,
    }
    result = admit_capabilities(_request(tmp_path, **request_args))
    assert result.capability(target).scope == frozenset({cell})
    assert result.provenance[target]["revisions"][0]["receipt"]["capability_id"] == old
    assert result.capability(target).expected_record == record
    stream = result.stream(target)
    try:
        assert stream.next() == {"close": 3.0}
    finally:
        stream.close()

    for bad in (3, 1):
        bad_cell = CoverageCell(target, DAY, "X", bad)
        with pytest.raises(AdmissionError, match=f"legacy capability '{old}'.*interval 5.*{bad}"):
            admit_capabilities(
                _request(
                    tmp_path,
                    demands={target: {bad_cell}},
                    sources={target: ["fixture"]},
                    providers={"fixture": provider},
                    revisions={target: [root]},
                    expected_records={target: expected},
                    authority=authority,
                )
            )
    with pytest.raises(ValueError, match=f"legacy capability '{old}'.*missing interval"):
        admit_capabilities(
            _request(
                tmp_path,
                demands={old: {CoverageCell(old, DAY, "X")}},
                sources={target: ["fixture"]},
                providers={"fixture": provider},
                revisions={target: [root]},
                expected_records={target: expected},
                authority=authority,
            )
        )
    with pytest.raises(ValueError, match=f"legacy capability '{old}'.*interval 5.*3"):
        admit_capabilities(
            _request(
                tmp_path,
                demands={old: {CoverageCell(old, DAY, "X", 3)}},
                sources={target: ["fixture"]},
                providers={"fixture": provider},
                revisions={target: [root]},
                expected_records={target: expected},
                authority=authority,
            )
        )
    # A legacy alias demand with explicit 5 is admitted and keeps its original receipt identity.
    alias_result = admit_capabilities(
        _request(
            tmp_path,
            demands={old: {CoverageCell(old, DAY, "X", 5)}},
            sources={target: ["fixture"]},
            providers={"fixture": provider},
            revisions={target: [root]},
            expected_records={target: expected},
            authority=authority,
        )
    )
    assert alias_result.capability(target).scope == frozenset({cell})
    assert alias_result.provenance[target]["revisions"][0]["receipt"]["capability_id"] == old


def test_pinned_and_cached_minute_windows_agree(tmp_path: Path) -> None:
    capability = "spot-bar-minute"
    cell = CoverageCell(capability, DAY, "X", 5)
    event = (cell, STAMP, {"day": DAY.isoformat(), "symbol": "X", "close": 4.0})
    provider = _file_provider("minute", capability, [event])
    cache = tmp_path / "cache"
    namespace = cache / ("provider-" + sha256(b"minute").hexdigest())
    root = namespace / "revision"
    record = _event_revision(root, capability, [event])
    pinned = admit_capabilities(
        _request(
            tmp_path,
            {capability: {cell}},
            {capability: ["minute"]},
            {"minute": provider},
            revisions={capability: [root]},
        )
    )
    cached = admit_capabilities(
        _request(
            tmp_path,
            {capability: {cell}},
            {capability: ["minute"]},
            {"minute": provider},
            cache_dir=cache,
        )
    )
    pinned_cap = pinned.capability(capability)
    cached_cap = cached.capability(capability)
    assert pinned_cap.result.revisions[0].revision.record == record
    assert cached_cap.result.revisions[0].revision.record == record
    assert pinned_cap.scope == cached_cap.scope == frozenset({cell})
    assert pinned.provenance[capability] == cached.provenance[capability]
    assert (
        pinned_cap.result.manifest["revisions"][0]["scope"]
        == cached_cap.result.manifest["revisions"][0]["scope"]
    )


def test_legacy_explicit_minute_alias_keeps_requested_interval(tmp_path: Path) -> None:
    old, target = "index-bar-minute", "spot-bar-minute"
    cell = CoverageCell(target, DAY, "X", 5)
    old_cell = CoverageCell(old, DAY, "X", 5)
    old_event = (old_cell, STAMP, {"close": 2.0})
    provider = _legacy_adapter(old, target, [old_cell], [old_event])
    root = tmp_path / "revision"
    record = _event_revision(root, old, [(cell, STAMP, {"close": 2.0})])
    expected = tmp_path / "expected.json"
    expected.write_text(record.to_json())
    authority_root = tmp_path / "authority"
    authority_record = _authority_revision(authority_root, [record])
    authority = AuthorityContext(
        admit_receipt_file(authority_root, "receipt.json", authority_record),
        pinned=True,
    )
    result = admit_capabilities(
        _request(
            tmp_path,
            demands={old: {CoverageCell(old, DAY, "X", 5)}},
            sources={target: ["fixture"]},
            providers={"fixture": provider},
            revisions={target: [root]},
            expected_records={target: expected},
            authority=authority,
        )
    )
    assert result.capability(target).scope == frozenset({cell})
    stream = result.stream(target)
    try:
        assert stream.next() == {"close": 2.0}
    finally:
        stream.close()


def test_configuration_boundaries_fail_before_data_access(tmp_path: Path) -> None:
    provider, root, record, cell = _minute_setup(tmp_path)
    sources = {"spot-bar-minute": ["minute"]}
    providers = {"minute": provider}
    both = _request(
        tmp_path,
        {"spot-bar-minute": {cell}},
        sources,
        providers,
        revisions={"spot-bar-minute": [root]},
        replay_manifests={"spot-bar-minute": tmp_path / "missing-manifest.json"},
    )
    with pytest.raises(
        AdmissionError, match="capability 'spot-bar-minute'.*revisions and replay manifests"
    ):
        admit_capabilities(both)
    explicit_cache = _request(
        tmp_path,
        {"spot-bar-minute": {cell}},
        sources,
        providers,
        revisions={"spot-bar-minute": [root]},
        cache_dir=tmp_path / "cache",
    )
    with pytest.raises(AdmissionError, match="capability 'spot-bar-minute'.*cache_dir"):
        admit_capabilities(explicit_cache)
    manifest = {
        "status": "success",
        "source": "fixture",
        "schema_version": "1",
        "capability_id": "spot-bar-minute",
        "demand": [
            {
                "capability_id": "spot-bar-minute",
                "day": DAY.isoformat(),
                "symbol": "X",
                "interval": 5,
            }
        ],
        "revisions": [
            {
                "root": str(root),
                "record": json.loads(record.to_json()),
                "scope": [
                    {
                        "capability_id": "spot-bar-minute",
                        "day": DAY.isoformat(),
                        "symbol": "X",
                        "interval": 5,
                    }
                ],
            }
        ],
    }
    manifest_path = tmp_path / "manifest.json"
    manifest_path.write_text(json.dumps(manifest))
    replay = admit_capabilities(
        _request(
            tmp_path,
            {"spot-bar-minute": {cell}},
            sources,
            providers,
            replay_manifests={"spot-bar-minute": manifest_path.name},
        )
    )
    assert replay.capability("spot-bar-minute").scope == frozenset({cell})
    assert replay.capability("spot-bar-minute").expected_record is None
    assert replay.provenance["spot-bar-minute"]["revisions"][0]["revision_id"] == record.revision_id


def test_allow_partial_windows_and_pinned_scoped_reads(tmp_path: Path) -> None:
    capability = "spot-bar"
    first, second = _spot_event(DAY, "X"), _spot_event(NEXT, "X")
    provider = _file_provider("spot", capability, [first, second])
    root = tmp_path / "revision"
    _event_revision(root, capability, [first, second])
    result = admit_capabilities(
        _request(
            tmp_path,
            {capability: {first[0], second[0]}},
            {capability: ["spot"]},
            {"spot": provider},
            revisions={capability: [root]},
        )
    )
    window = result.window(capability)
    with count_admissions() as admissions, count_hash_bytes() as hashed:
        selected = window.select({first[0]})
        stream = window.open_stream({first[0]})
        try:
            assert stream.next() == first[2]
        finally:
            stream.close()
    assert admissions[0] == 0
    assert hashed[0] == 0
    assert selected.revisions[0].scope == frozenset({first[0]})
    assert selected.manifest["revisions"][0]["scope"] == [
        {"capability_id": capability, "day": DAY.isoformat(), "symbol": "X"}
    ]
    assert selected.manifest["demand"] == [
        {"capability_id": capability, "day": DAY.isoformat(), "symbol": "X"}
    ]
    assert selected.manifest["capability_id"] == capability
    assert selected.manifest["source"] == "fixture"
    assert selected.manifest["schema_version"] == "1"
    assert selected.manifest["status"] == result.capability(capability).result.manifest["status"]
    assert "host_counters" in selected.manifest
    assert selected.manifest["gaps"] == []
    assert selected.manifest["status"] == "success"

    partial_provider = _file_provider("partial", capability, [first])
    partial_root = tmp_path / "partial-root"
    _event_revision(partial_root, capability, [first])
    partial = admit_capabilities(
        _request(
            tmp_path,
            {capability: {first[0], second[0]}},
            {capability: ["partial"]},
            {"partial": partial_provider},
            revisions={capability: [partial_root]},
            allow_partial=True,
        )
    )
    partial_window = partial.window(capability)
    assert partial_window.gaps == frozenset({second[0]})
    partial_selected = partial_window.select({first[0]})
    assert partial_selected.revisions[0].scope == frozenset({first[0]})
    assert partial_selected.manifest["gaps"] == []
    assert partial_selected.manifest["status"] == "success"
    with pytest.raises(AdmissionError, match="insufficient coverage for capability 'spot-bar'"):
        partial_window.select({second[0]})
    with pytest.raises(AdmissionError, match="insufficient coverage for capability 'spot-bar'"):
        admit_capabilities(
            _request(
                tmp_path,
                {capability: {first[0], second[0]}},
                {capability: ["partial"]},
                {"partial": partial_provider},
                revisions={capability: [partial_root]},
                allow_partial=True,
                required_demands={capability: {second[0]}},
            )
        )


def test_partial_cached_window_selects_across_provider_candidates(tmp_path: Path) -> None:
    capability = "spot-bar"
    first, second = _spot_event(DAY, "X"), _spot_event(NEXT, "X")
    cache = tmp_path / "cache"
    for name, event in (("one", first), ("two", second)):
        namespace = cache / ("provider-" + sha256(name.encode()).hexdigest())
        _event_revision(namespace / "revision", capability, [event], revision_id=name)
    provider_one = _file_provider("one", capability, [first])
    provider_two = _file_provider("two", capability, [second])
    result = admit_capabilities(
        _request(
            tmp_path,
            {capability: {first[0], second[0]}},
            {capability: ["one", "two"]},
            {"one": provider_one, "two": provider_two},
            cache_dir=cache,
            allow_partial=True,
        )
    )
    window = result.window(capability)
    assert len(window.candidates) == 2
    assert window.scope == frozenset({first[0], second[0]})
    assert window.gaps == frozenset()
    assert window.scoped({first[0]})[0] == "one"
    assert window.scoped({second[0]})[0] == "two"
    combined = window.select({first[0], second[0]})
    assert len(combined.revisions) == 2
    combined_by_scope = window.scoped({first[0], second[0]})
    assert combined_by_scope[0] == "one"
    assert combined_by_scope[1].manifest["demand"] == [
        {"capability_id": capability, "day": DAY.isoformat(), "symbol": "X"},
        {"capability_id": capability, "day": NEXT.isoformat(), "symbol": "X"},
    ]
    assert combined_by_scope[1].manifest["gaps"] == []
    assert combined_by_scope[1].manifest["status"] == "success"
    assert window.result.manifest["gaps"] == []
    assert window.result.manifest["status"] == "success"
    assert len(window.result.revisions) == 2
    events = list(window.events())
    assert [event["day"] for event in events] == [DAY.isoformat(), NEXT.isoformat()]
    stream = window.open_stream()
    try:
        rows = []
        while stream.peek() is not None:
            rows.append(stream.next())
    finally:
        stream.close()
    assert [row["day"] for row in rows] == [DAY.isoformat(), NEXT.isoformat()]
    provenance = window.provenance_for()
    assert provenance["providers"] == ["one", "two"]
    assert {revision["revision_id"] for revision in provenance["revisions"]} == {
        "one",
        "two",
    }
    scoped_provenance = window.provenance_for({first[0], second[0]})
    assert combined_by_scope[0] == scoped_provenance["provider"] == "one"
    assert scoped_provenance["providers"] == ["one", "two"]
    admitted = result.capability(capability)
    assert admitted.provider_id == admitted.provenance["provider"] == "one"
    assert admitted.providers == window.providers == ("one", "two")
    assert dict(admitted.provenance) == window.provenance_for()
    required = admit_capabilities(
        _request(
            tmp_path,
            {capability: {first[0], second[0]}},
            {capability: ["one", "two"]},
            {"one": provider_one, "two": provider_two},
            cache_dir=cache,
            allow_partial=True,
            required_demands={capability: {second[0]}},
        )
    )
    assert required.capability(capability).scope == frozenset({first[0], second[0]})


# ---------------------------------------------------------------------------
# Authority lineage and declarative policy


def test_authority_lineage_validation_and_provenance(tmp_path: Path) -> None:
    capability = "future-bar"
    cell = CoverageCell(capability, DAY, "IF2401")
    event = (cell, STAMP, {"day": DAY.isoformat(), "symbol": "IF2401", "close": 3.0})
    provider = _file_provider("futures", capability, [event])
    source_root = tmp_path / "source"
    source_record = _event_revision(source_root, capability, [event])
    authority_root = tmp_path / "authority"
    authority_record = _authority_revision(authority_root, [source_record])
    authority_provider = _file_provider(
        "authority", "future-contract-authority", [], source="authority"
    )
    request = _request(
        tmp_path,
        {capability: {cell}},
        {capability: ["futures"], "future-contract-authority": ["authority"]},
        {"futures": provider, "authority": authority_provider},
        revisions={
            capability: [source_root],
            "future-contract-authority": [authority_root],
        },
    )
    result = admit_capabilities(request)
    assert result.authority is not None
    assert result.authority.revision.record == authority_record
    marker = result.authority_provenance
    assert marker == {
        "capability": "future-contract-authority",
        "pinned": True,
        "receipt": authority_record.model_dump(mode="json"),
    }
    assert result.provenance[capability]["revisions"][0]["revision_id"] == source_record.revision_id

    other_root = tmp_path / "other"
    other_record = _event_revision(other_root, capability, [event], revision_id="other")
    unlisted_root = tmp_path / "unlisted"
    _authority_revision(unlisted_root, [other_record])
    unlisted = _request(
        tmp_path,
        {capability: {cell}},
        {capability: ["futures"], "future-contract-authority": ["authority"]},
        {"futures": provider, "authority": authority_provider},
        revisions={
            capability: [source_root],
            "future-contract-authority": [unlisted_root],
        },
    )
    with pytest.raises(AdmissionError, match="invalid contract authority:.*not listed"):
        admit_capabilities(unlisted)


def test_missing_authority_for_published_only_governed_data(tmp_path: Path) -> None:
    capability = "future-bar"
    cell = CoverageCell(capability, DAY, "IF2401")
    event = (cell, STAMP, {"day": DAY.isoformat(), "symbol": "IF2401", "close": 3.0})
    provider = _file_provider("futures", capability, [event], published_only=True)
    root = tmp_path / "revision"
    _event_revision(root, capability, [event])
    request = _request(
        tmp_path,
        {capability: {cell}},
        {capability: ["futures"]},
        {"futures": provider},
        revisions={capability: [root]},
    )
    with pytest.raises(AdmissionError, match="configure dal.sources.future-contract-authority"):
        admit_capabilities(request)


def test_standalone_spot_and_etf_admissible_without_authority(tmp_path: Path) -> None:
    for capability in ("spot-bar",):
        event = (
            CoverageCell(capability, DAY, "ETF.A"),
            STAMP,
            {"day": DAY.isoformat(), "symbol": "ETF.A", "close": 1.0},
        )
        provider = _file_provider("spot", capability, [event])
        root = tmp_path / capability
        _event_revision(root, capability, [event])
        result = admit_capabilities(
            _request(
                tmp_path,
                {capability: {event[0]}},
                {capability: ["spot"]},
                {"spot": provider},
                revisions={capability: [root]},
            )
        )
        assert result.authority is None
        assert result.capability(capability).scope == frozenset({event[0]})


def test_shared_spot_minute_policy_distinguishes_instrument_and_authority(
    tmp_path: Path,
) -> None:
    capability = "spot-bar-minute"
    cell = CoverageCell(capability, DAY, "X", 5)
    event = (cell, STAMP, {"day": DAY.isoformat(), "symbol": "X", "close": 2.0})
    # A standalone tradable/ETF spot minute source needs no authority.
    tradable_provider = _file_provider("tradable", capability, [event])
    tradable_root = tmp_path / "tradable"
    _event_revision(tradable_root, capability, [event])
    standalone = admit_capabilities(
        _request(
            tmp_path,
            {capability: {cell}},
            {capability: ["tradable"]},
            {"tradable": tradable_provider},
            revisions={capability: [tradable_root]},
            context=AdmissionContext(
                instrument_kind="tradable_spot", authority_binding="standalone"
            ),
        )
    )
    assert standalone.authority is None
    assert standalone.capability(capability).scope == frozenset({cell})

    # A trusted legacy index source requires an authority even by itself.
    index_provider = _file_provider(
        "index",
        capability,
        [event],
        legacy_id="index-bars-5m",
        marker={"id": "trusted-index"},
        requires_expected_record=True,
    )
    index_root = tmp_path / "index"
    index_record = _event_revision(index_root, "index-bars-5m", [event])
    expected = tmp_path / "index.expected.json"
    expected.write_text(index_record.to_json())
    with pytest.raises(AdmissionError, match="index source requires future-contract-authority"):
        admit_capabilities(
            _request(
                tmp_path,
                {capability: {cell}},
                {capability: ["index"]},
                {"index": index_provider},
                revisions={capability: [index_root]},
                expected_records={capability: expected},
            )
        )

    authority_root = tmp_path / "authority"
    authority_record = _authority_revision(authority_root, [index_record])
    authority_provider = _file_provider(
        "authority", "future-contract-authority", [], source="authority"
    )
    indexed = admit_capabilities(
        _request(
            tmp_path,
            {capability: {cell}},
            {capability: ["index"], "future-contract-authority": ["authority"]},
            {"index": index_provider, "authority": authority_provider},
            revisions={
                capability: [index_root],
                "future-contract-authority": [authority_root],
            },
            expected_records={capability: expected},
        )
    )
    assert indexed.authority is not None
    assert indexed.provenance[capability]["revisions"][0]["receipt"]["capability_id"] == (
        "index-bars-5m"
    )
    assert indexed.authority_provenance["receipt"] == authority_record.model_dump(mode="json")

    # An ambiguous published index source in a futures window is rejected.
    untrusted_provider = _file_provider("published", capability, [event], published_only=True)
    published_root = tmp_path / "published"
    _event_revision(published_root, capability, [event])
    authority = AuthorityContext(
        admit_receipt_file(authority_root, "receipt.json", authority_record),
        pinned=True,
    )
    with pytest.raises(AdmissionError, match="ambiguous published spot-bar-minute source"):
        admit_capabilities(
            _request(
                tmp_path,
                {capability: {cell}},
                {capability: ["published"]},
                {"published": untrusted_provider},
                revisions={capability: [published_root]},
                authority=authority,
                context=AdmissionContext(instrument_kind="index", authority_binding="futures"),
            )
        )


def test_legacy_authority_receipt_keeps_exact_expected_record_identity(
    tmp_path: Path,
) -> None:
    capability = "future-bar"
    cell = CoverageCell(capability, DAY, "IF2401")
    event = (cell, STAMP, {"day": DAY.isoformat(), "symbol": "IF2401", "close": 3.0})
    provider = _file_provider("futures", capability, [event])
    source_root = tmp_path / "source"
    source_record = _event_revision(source_root, capability, [event])
    authority_root = tmp_path / "historical"
    historical_record = _authority_revision(
        authority_root,
        [source_record],
        capability="contract-authority",
        source="authority",
    )
    historical_cell = CoverageCell("contract-authority", DAY, None)
    legacy_authority = _legacy_adapter(
        "contract-authority",
        "future-contract-authority",
        [historical_cell],
        [],
        source="authority",
    )
    expected = tmp_path / "authority.expected.json"
    expected.write_text(historical_record.to_json())

    def authority_request(expected_records: dict[str, Any]) -> AdmissionRequest:
        return _request(
            tmp_path,
            {capability: {cell}},
            {capability: ["futures"], "future-contract-authority": ["authority"]},
            {"futures": provider, "authority": legacy_authority},
            revisions={
                capability: [source_root],
                "future-contract-authority": [authority_root],
            },
            expected_records=expected_records,
        )

    with pytest.raises(
        AdmissionError, match="historical contract-authority requires its exact expected record"
    ):
        admit_capabilities(authority_request({}))
    result = admit_capabilities(authority_request({"future-contract-authority": expected}))
    assert result.authority is not None
    assert result.authority.revision.record == historical_record
    assert result.authority_provenance == {
        "capability": "future-contract-authority",
        "pinned": True,
        "receipt": historical_record.model_dump(mode="json"),
    }


# ---------------------------------------------------------------------------
# Declared projections and provider policy flags


def test_catalog_projection_targets_are_v2_daily_inputs(tmp_path: Path) -> None:
    catalog_cap = "future-contract-catalog"
    observation_cap = "contract-observation"
    future_cap = "future-bar"
    catalog_cell = CoverageCell(catalog_cap, DAY, "CFFEX.IF")
    catalog_event = (
        catalog_cell,
        STAMP,
        {
            "day": DAY.isoformat(),
            "symbol": "CFFEX.IF2502",
            "product": "CFFEX.IF",
            "listing_date": "2024-01-01",
            "maturity_date": "2025-02-21",
            "multiplier": 300.0,
            "tick_size": 0.2,
        },
    )
    catalog_provider = _file_provider("catalog", catalog_cap, [catalog_event])
    catalog_root = tmp_path / "catalog"
    _event_revision(catalog_root, catalog_cap, [catalog_event])

    catalog_only = admit_capabilities(
        _request(
            tmp_path,
            {catalog_cap: {catalog_cell}},
            {catalog_cap: ["catalog"]},
            {"catalog": catalog_provider},
            revisions={catalog_cap: [catalog_root]},
        )
    )
    assert catalog_only.derived_demands == {}
    obs_opt = admit_capabilities(
        _request(
            tmp_path,
            {catalog_cap: {catalog_cell}},
            {catalog_cap: ["catalog"]},
            {"catalog": catalog_provider},
            revisions={catalog_cap: [catalog_root]},
            context=AdmissionContext(
                project_catalog_to_observation=True, session_days=frozenset({DAY})
            ),
        )
    )
    assert "contract-observation" not in obs_opt.derived_demands and obs_opt.derived_demands == {}

    future_cell = CoverageCell(future_cap, DAY, "CFFEX.IF2502")
    future_event = (
        future_cell,
        STAMP,
        {"day": DAY.isoformat(), "symbol": "CFFEX.IF2502", "close": 3.0},
    )
    future_provider = _file_provider("future", future_cap, [future_event])
    future_root = tmp_path / "future"
    _event_revision(future_root, future_cap, [future_event])
    projected = admit_capabilities(
        _request(
            tmp_path,
            {catalog_cap: {catalog_cell}},
            {catalog_cap: ["catalog"], future_cap: ["future"]},
            {"catalog": catalog_provider, "future": future_provider},
            revisions={catalog_cap: [catalog_root], future_cap: [future_root]},
            context=AdmissionContext(
                project_catalog_to_future_bar=True, session_days=frozenset({DAY})
            ),
        )
    )
    assert observation_cap not in projected.derived_demands
    assert projected.derived_demands[future_cap] == frozenset({future_cell})
    assert all(
        isinstance(c, CoverageCell) for cells in projected.derived_demands.values() for c in cells
    )


def test_provider_policy_flags_come_from_descriptor_and_registration(tmp_path: Path) -> None:
    # Corporate-action verification is a descriptor flag on spot-bar.
    spot_cell = _spot_event()[0]
    # A provider-declared uncached policy plus the descriptor flag is refused before activation.
    spec = RowProviderSpec(
        "uncached",
        "spot-bar",
        ("close",),
        ("close",),
        lambda row: spot_cell,
        lambda cells: [
            {
                "day": DAY.isoformat(),
                "symbol": "X",
                "close": 1.0,
                "known_at": "2024-01-02T00:00:00+00:00",
            }
        ],
        cache_default=False,
    )
    uncached = register_row_provider(spec, registry=default_registry())
    with pytest.raises(AdmissionError, match="corporate-actions verification"):
        admit_capabilities(
            _request(
                tmp_path,
                {"spot-bar": {spot_cell}},
                {"spot-bar": ["uncached"]},
                {"uncached": uncached},
                context=AdmissionContext(corporate_actions=True),
            )
        )
    # Execution-costs declares it requires a published revision.
    cost_cell = CoverageCell("execution-costs", DAY, None)
    cost_spec = RowProviderSpec(
        "costs-uncached",
        "execution-costs",
        ("rate",),
        ("rate",),
        lambda row: cost_cell,
        lambda cells: [{"rate": 0.1, "known_at": "2024-01-01T00:00:00+00:00"}],
        cache_default=False,
    )
    costs = register_row_provider(cost_spec, registry=default_registry())
    with pytest.raises(AdmissionError, match="capability 'execution-costs'.*requires a published"):
        admit_capabilities(
            _request(
                tmp_path,
                {"execution-costs": {cost_cell}},
                {"execution-costs": ["costs-uncached"]},
                {"costs-uncached": costs},
                context=AdmissionContext(instrument_kind="etf"),
            )
        )
    # Provider-declared flags extend a capability's descriptor policy.
    custom_cap = "custom-policy"
    custom_cell = CoverageCell(custom_cap, DAY, "X")
    custom_event = (custom_cell, STAMP, {"day": DAY.isoformat(), "symbol": "X", "close": 1.0})
    custom_provider = _file_provider(
        "custom",
        custom_cap,
        [custom_event],
        provider_policy_flags={"requires_published_revision": True},
        cache_default=False,
    )
    with pytest.raises(AdmissionError, match="capability 'custom-policy'.*requires a published"):
        admit_capabilities(
            _request(
                tmp_path,
                {custom_cap: {custom_cell}},
                {custom_cap: ["custom"]},
                {"custom": custom_provider},
            )
        )


# ---------------------------------------------------------------------------
# Expected-record resolver and parity counters


def test_standalone_expected_record_resolver_fails_closed(tmp_path: Path) -> None:
    provider, root, record, _cell = _minute_setup(tmp_path)
    expected = tmp_path / "expected.json"
    expected.write_text(record.to_json())
    assert (
        resolve_expected_record(
            "spot-bar-minute",
            "expected.json",
            ["revision"],
            ["minute"],
            {"minute": provider},
            base_dir=tmp_path,
        )
        == record
    )
    with pytest.raises(AdmissionError, match="exactly one pinned revision"):
        resolve_expected_record(
            "spot-bar-minute",
            expected,
            [root, tmp_path / "other"],
            ["minute"],
            {"minute": provider},
        )
    with pytest.raises(AdmissionError, match="base directory"):
        resolve_expected_record(
            "spot-bar-minute",
            "expected.json",
            [root],
            ["minute"],
            {"minute": provider},
        )
    with pytest.raises(AdmissionError, match="outside its revision"):
        inside = root / "inside.json"
        inside.write_text(record.to_json())
        resolve_expected_record(
            "spot-bar-minute",
            inside,
            [root],
            ["minute"],
            {"minute": provider},
        )


def _parity_fixture(tmp_path: Path, name: str) -> tuple[Any, Path, RevisionRecord, CoverageCell]:
    capability = "spot-bar"
    cell = _spot_event()[0]
    provider = _file_provider(name, capability, [_spot_event()])
    root = tmp_path / f"{name}-revision"
    record = _event_revision(root, capability, [_spot_event()])
    return provider, root, record, cell


def test_admission_work_parity_for_pinned_manifest_and_uncached(tmp_path: Path) -> None:
    capability = "spot-bar"
    cell = _spot_event()[0]
    _, root, record, _ = _parity_fixture(tmp_path, "pinned")
    old_provider = _file_provider("pinned", capability, [_spot_event()])
    with count_admissions() as old_admissions, count_hash_bytes() as old_bytes:
        _, old_result = select_preflight(
            {cell},
            ["pinned"],
            {"pinned": old_provider},
            work_dir=tmp_path / "old-work",
            revisions=(root,),
            persist_manifest=False,
        )
    with count_admissions() as new_admissions, count_hash_bytes() as new_bytes:
        new_provider = _file_provider("pinned", capability, [_spot_event()])
        new_result = admit_capabilities(
            _request(
                tmp_path,
                {capability: {cell}},
                {capability: ["pinned"]},
                {"pinned": new_provider},
                revisions={capability: [root]},
                work_dir=tmp_path / "new-work",
            )
        )
    assert old_admissions[0] == new_admissions[0]
    assert old_bytes[0] == new_bytes[0]
    assert old_result.revisions[0].revision.record == record
    assert new_result.capability(capability).result.revisions[0].revision.record == record
    assert (
        old_result.manifest["revisions"][0]["scope"]
        == (new_result.capability(capability).result.manifest["revisions"][0]["scope"])
    )

    manifest = {
        "status": "success",
        "source": "fixture",
        "schema_version": "1",
        "capability_id": capability,
        "demand": old_result.manifest["demand"],
        "revisions": old_result.manifest["revisions"],
    }
    with count_admissions() as old_manifest_admissions, count_hash_bytes() as old_manifest_bytes:
        old_manifest_provider = _file_provider("pinned", capability, [_spot_event()])
        _, old_manifest = select_preflight(
            {cell},
            ["pinned"],
            {"pinned": old_manifest_provider},
            work_dir=tmp_path / "old-manifest",
            manifest=manifest,
            persist_manifest=False,
        )
    with count_admissions() as new_manifest_admissions, count_hash_bytes() as new_manifest_bytes:
        new_manifest_provider = _file_provider("pinned", capability, [_spot_event()])
        new_manifest = admit_capabilities(
            _request(
                tmp_path,
                {capability: {cell}},
                {capability: ["pinned"]},
                {"pinned": new_manifest_provider},
                replay_manifests={capability: manifest},
                work_dir=tmp_path / "new-manifest",
            )
        )
    assert old_manifest_admissions[0] == new_manifest_admissions[0]
    assert old_manifest_bytes[0] == new_manifest_bytes[0]
    assert (
        old_manifest.manifest["revisions"][0]["scope"]
        == (new_manifest.capability(capability).result.manifest["revisions"][0]["scope"])
    )

    # Uncached row-provider admission reaches no receipt files and keeps memory provenance.
    memory_cell = cell
    memory_spec = RowProviderSpec(
        "memory",
        capability,
        ("close",),
        ("close",),
        lambda row: memory_cell,
        lambda cells: [
            {
                "day": DAY.isoformat(),
                "symbol": "X",
                "close": 1.0,
                "known_at": "2024-01-02T00:00:00+00:00",
            }
        ],
        cache_default=False,
    )
    with count_admissions() as old_memory_admissions, count_hash_bytes() as old_memory_bytes:
        old_memory_provider = register_row_provider(memory_spec, registry=default_registry())
        _, old_memory = select_preflight(
            {memory_cell},
            ["memory"],
            {"memory": old_memory_provider},
            work_dir=tmp_path / "old-memory",
            persist_manifest=False,
        )
    with count_admissions() as new_memory_admissions, count_hash_bytes() as new_memory_bytes:
        new_memory_provider = register_row_provider(memory_spec, registry=default_registry())
        new_memory = admit_capabilities(
            _request(
                tmp_path,
                {capability: {memory_cell}},
                {capability: ["memory"]},
                {"memory": new_memory_provider},
                work_dir=tmp_path / "new-memory",
            )
        )
    assert old_memory_admissions[0] == new_memory_admissions[0] == 0
    assert old_memory_bytes[0] == new_memory_bytes[0] == 0
    assert old_memory.manifest["mode"] == "memory"
    memory_provenance = new_memory.provenance[capability]
    assert memory_provenance["mode"] == "memory"
    assert memory_provenance["provider"] == "memory"
    assert memory_provenance["source"] == "memory"
    assert "cache" in memory_provenance
    assert "availability" in memory_provenance
    assert "revisions" not in memory_provenance
    assert "expected_record" not in memory_provenance


def test_warm_cache_admission_work_parity(tmp_path: Path) -> None:
    capability = "spot-bar-minute"
    cell = CoverageCell(capability, DAY, "X", 5)
    event = (cell, STAMP, {"day": DAY.isoformat(), "symbol": "X", "close": 5.0})
    old_cache = tmp_path / "old-cache"
    new_cache = tmp_path / "new-cache"
    for cache, name in ((old_cache, "old"), (new_cache, "new")):
        namespace = cache / ("provider-" + sha256(name.encode()).hexdigest())
        _event_revision(namespace / "revision", capability, [event])
    old_provider = _file_provider("old", capability, [event])
    new_provider = _file_provider("new", capability, [event])
    # Warm each cache once, then compare a warm lookup.
    for cache, provider, name in (
        (old_cache, old_provider, "old"),
        (new_cache, new_provider, "new"),
    ):
        admit_capabilities(
            _request(
                tmp_path,
                {capability: {cell}},
                {capability: [name]},
                {name: provider},
                cache_dir=cache,
                work_dir=tmp_path / f"{name}-warm",
            )
        )
    with count_admissions() as old_admissions, count_hash_bytes() as old_bytes:
        _, old_result = select_preflight(
            {cell},
            ["old"],
            {"old": old_provider},
            work_dir=tmp_path / "old-work",
            cache_dir=old_cache,
            persist_manifest=False,
        )
    with count_admissions() as new_admissions, count_hash_bytes() as new_bytes:
        new_result = admit_capabilities(
            _request(
                tmp_path,
                {capability: {cell}},
                {capability: ["new"]},
                {"new": new_provider},
                cache_dir=new_cache,
                work_dir=tmp_path / "new-work",
            )
        )
    assert old_admissions[0] == new_admissions[0]
    assert old_bytes[0] == new_bytes[0]
    assert (
        old_result.revisions[0].scope
        == new_result.capability(capability).result.revisions[0].scope
        == frozenset({cell})
    )


def test_authority_resolution_preserves_existing_rejection_conditions(tmp_path: Path) -> None:
    capability = "future-bar"
    cell = CoverageCell(capability, DAY, "IF2401")
    event = (cell, STAMP, {"day": DAY.isoformat(), "symbol": "IF2401", "close": 3.0})
    provider = _file_provider("futures", capability, [event], published_only=True)
    sources = {capability: ["futures"]}
    providers = {"futures": provider}
    with pytest.raises(AdmissionError, match="configure dal.sources.future-contract-authority"):
        resolve_authority(sources=sources, providers=providers)
    with pytest.raises(AdmissionError, match="future-contract-authority requires one provider"):
        resolve_authority(
            sources={"future-contract-authority": ["a", "b"]},
            providers=providers,
        )
    with pytest.raises(
        AdmissionError, match="set dal.revisions.future-contract-authority|JOSEPH_DAL_AUTHORITY"
    ):
        resolve_authority(
            sources={"future-contract-authority": ["authority"]},
            providers={
                "authority": _file_provider(
                    "authority", "future-contract-authority", [], source="authority"
                )
            },
            cache_dir=tmp_path / "cache",
        )


def test_request_boundaries_reject_retired_unknown_and_nonlegacy_declared_ids(
    tmp_path: Path,
) -> None:
    capability = "future-bar-minute"
    cell = CoverageCell(capability, DAY, "IF", 5)
    event = (cell, STAMP, {"day": DAY.isoformat(), "symbol": "IF", "close": 1.0})
    calls: list[str] = []
    provider = _file_provider("minute", capability, [event], calls=calls)
    root = tmp_path / "revision"
    _event_revision(root, capability, [event])
    retired = _request(
        tmp_path,
        {"contract-catalog": {CoverageCell("contract-catalog", DAY, "IF")}},
        {capability: ["minute"]},
        {"minute": provider},
    )
    with pytest.raises(
        ValueError, match="retired capability 'contract-catalog'; use 'future-contract-catalog'"
    ):
        admit_capabilities(retired)
    unknown = _request(
        tmp_path,
        {"mystery-bars": {CoverageCell("mystery-bars", DAY, "IF")}},
        {capability: ["minute"]},
        {"minute": provider},
    )
    with pytest.raises(ValueError, match="unknown capability 'mystery-bars'") as caught:
        admit_capabilities(unknown)
    assert "use " not in str(caught.value)
    retired_source = _request(
        tmp_path,
        {capability: {cell}},
        {"daily_bars": ["minute"]},
        {"minute": provider},
    )
    with pytest.raises(ValueError, match="retired capability 'daily_bars'; use 'spot-bar'"):
        admit_capabilities(retired_source)
    retired_expected = _request(
        tmp_path,
        {capability: {cell}},
        {capability: ["minute"]},
        {"minute": provider},
        revisions={capability: [root]},
        expected_records={"contract-authority": tmp_path / "expected.json"},
    )
    with pytest.raises(
        ValueError, match="retired capability 'contract-authority'; use 'future-contract-authority'"
    ):
        admit_capabilities(retired_expected)
    assert calls == []
    # A non-legacy provider declaration of a retired alias is rejected even when declared.
    declaration = CapabilityDeclaration(
        capability_id="contract-catalog",
        schema_version="1",
        source="fixture",
        history_mode="by_date",
    )
    fake_registration = SimpleNamespace(
        provider_id="fake",
        provider=SimpleNamespace(),
        transports=("file",),
        capabilities={"contract-catalog": declaration},
    )
    with pytest.raises(
        ValueError, match="retired capability 'contract-catalog'; use 'future-contract-catalog'"
    ):
        admit_capabilities(
            _request(
                tmp_path,
                {"future-contract-catalog": {CoverageCell("future-contract-catalog", DAY, "IF")}},
                {"future-contract-catalog": ["fake"]},
                {"fake": fake_registration},
            )
        )


def test_uncached_source_mixing_and_cache_dir_boundaries(tmp_path: Path) -> None:
    cached_capability = "spot-bar"
    uncached_capability = "example-bars"
    cached_cell = _spot_event()[0]
    cached_event = _spot_event()
    cached_provider = _file_provider("cached", cached_capability, [cached_event])
    uncached_cell = CoverageCell(uncached_capability, DAY, "X")
    uncached_provider = _file_provider(
        "uncached",
        uncached_capability,
        [(uncached_cell, STAMP, {"close": 1.0})],
        cache_default=False,
    )
    mixed = _request(
        tmp_path,
        {cached_capability: {cached_cell}, uncached_capability: {uncached_cell}},
        {
            cached_capability: ["cached"],
            uncached_capability: ["uncached"],
        },
        {"cached": cached_provider, "uncached": uncached_provider},
    )
    with pytest.raises(AdmissionError, match="cannot mix cached and uncached"):
        admit_capabilities(mixed)
    uncached_with_cache = _request(
        tmp_path,
        {uncached_capability: {uncached_cell}},
        {uncached_capability: ["uncached"]},
        {"uncached": uncached_provider},
        cache_dir=tmp_path / "cache",
    )
    with pytest.raises(AdmissionError, match="uncached sources cannot use cache_dir"):
        admit_capabilities(uncached_with_cache)


def test_uncached_provider_keeps_pin_dependent_cache_policy(tmp_path: Path) -> None:
    capability = "spot-bar"
    cell = _spot_event()[0]
    event = _spot_event()
    provider = _file_provider("uncached", capability, [event], cache_default=False)
    root = tmp_path / "revision"
    _event_revision(root, capability, [event])
    with pytest.raises(
        AdmissionError,
        match="capability 'spot-bar'.*pinned revisions or replay manifest",
    ):
        admit_capabilities(
            _request(
                tmp_path,
                {capability: {cell}},
                {capability: ["uncached"]},
                {"uncached": provider},
                revisions={capability: [root]},
            )
        )


def test_canonical_authority_expected_record_mismatch_and_env_boundary(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    capability = "future-bar"
    cell = CoverageCell(capability, DAY, "IF2401")
    event = (cell, STAMP, {"day": DAY.isoformat(), "symbol": "IF2401", "close": 3.0})
    provider = _file_provider("futures", capability, [event])
    source_root = tmp_path / "source"
    source_record = _event_revision(source_root, capability, [event])
    authority_root = tmp_path / "authority"
    authority_record = _authority_revision(authority_root, [source_record])
    authority_provider = _file_provider(
        "authority", "future-contract-authority", [], source="authority"
    )
    wrong = tmp_path / "authority.expected.json"
    wrong.write_text(authority_record.model_copy(update={"revision_id": "wrong"}).to_json())
    request = _request(
        tmp_path,
        {capability: {cell}},
        {capability: ["futures"], "future-contract-authority": ["authority"]},
        {"futures": provider, "authority": authority_provider},
        revisions={
            capability: [source_root],
            "future-contract-authority": [authority_root],
        },
        expected_records={"future-contract-authority": wrong},
    )
    with pytest.raises(AdmissionError, match="invalid contract authority"):
        admit_capabilities(request)
    monkeypatch.setenv("JOSEPH_DAL_AUTHORITY", "../escape")
    with pytest.raises(AdmissionError, match="must be under the DAL cache root"):
        resolve_authority(
            sources={"future-contract-authority": ["authority"]},
            providers={"authority": authority_provider},
            cache_dir=tmp_path / "cache",
        )


def test_selector_context_passes_through_caller_demands_and_scope(tmp_path: Path) -> None:
    capability = "spot-bar"
    first, second = _spot_event(DAY, "X"), _spot_event(NEXT, "X")
    provider = _file_provider("spot", capability, [first, second])
    root = tmp_path / "revision"
    _event_revision(root, capability, [first, second])
    context = AdmissionContext(
        selector="CFFEX.IF%1",
        previous_session=NEXT,
        cutoff=datetime(2024, 1, 4, 8, tzinfo=UTC),
        scope=frozenset({first[0]}),
    )
    result = admit_capabilities(
        _request(
            tmp_path,
            {capability: {first[0], second[0]}},
            {capability: ["spot"]},
            {"spot": provider},
            revisions={capability: [root]},
            context=context,
        )
    )
    admitted = result.capability(capability)
    assert admitted.scope == frozenset({first[0], second[0]})
    assert admitted.context == context
    selector = result.provenance[capability]["selector"]
    assert selector["selector"] == "CFFEX.IF%1"
    assert selector["previous_session"] == NEXT.isoformat()
    assert selector["cutoff"] == "2024-01-04T08:00:00+00:00"
    assert selector["scope"] == [
        {"capability_id": capability, "day": DAY.isoformat(), "symbol": "X"}
    ]


def test_expected_record_resolver_checks_provider_identity(tmp_path: Path) -> None:
    provider, root, record, _cell = _minute_setup(tmp_path)
    expected = tmp_path / "expected.json"
    expected.write_text(record.model_copy(update={"source": "other"}).to_json())
    with pytest.raises(AdmissionError, match="capability 'spot-bar-minute'.*source mismatch"):
        resolve_expected_record(
            "spot-bar-minute",
            expected,
            [root],
            ["minute"],
            {"minute": provider},
        )
    expected.write_text(record.model_copy(update={"capability_id": "future-bar-minute"}).to_json())
    with pytest.raises(AdmissionError, match="capability 'spot-bar-minute'.*capability mismatch"):
        resolve_expected_record(
            "spot-bar-minute",
            expected,
            [root],
            ["minute"],
            {"minute": provider},
        )


def test_partial_manifest_is_validated_not_dropped(tmp_path: Path) -> None:
    capability = "spot-bar"
    event = _spot_event()
    provider = _file_provider("spot", capability, [event])
    root = tmp_path / "revision"
    _event_revision(root, capability, [event])
    _, old_result = select_preflight(
        {event[0]},
        ["spot"],
        {"spot": provider},
        work_dir=tmp_path / "old",
        revisions=(root,),
        persist_manifest=False,
    )
    manifest = {
        "status": "success",
        "source": old_result.manifest["source"],
        "schema_version": old_result.manifest["schema_version"],
        "capability_id": capability,
        "demand": old_result.manifest["demand"],
        "revisions": old_result.manifest["revisions"],
    }
    valid = admit_capabilities(
        _request(
            tmp_path,
            {capability: {event[0]}},
            {capability: ["spot"]},
            {"spot": provider},
            replay_manifests={capability: manifest},
            allow_partial=True,
        )
    )
    assert valid.capability(capability).scope == frozenset({event[0]})
    wrong = {**manifest, "source": "wrong-source"}
    with pytest.raises(
        AdmissionError, match="capability 'spot-bar'.*manifest identity or demand mismatch"
    ):
        admit_capabilities(
            _request(
                tmp_path,
                {capability: {event[0]}},
                {capability: ["spot"]},
                {"spot": provider},
                replay_manifests={capability: wrong},
                allow_partial=True,
            )
        )


def test_partial_window_policy_checks_every_candidate(tmp_path: Path) -> None:
    capability = "spot-bar-minute"
    first = CoverageCell(capability, DAY, "X", 5)
    second = CoverageCell(capability, NEXT, "X", 5)
    first_event = (
        first,
        STAMP,
        {"day": DAY.isoformat(), "symbol": "X", "close": 1.0},
    )
    second_event = (
        second,
        datetime(2024, 1, 3, 7, tzinfo=UTC),
        {"day": NEXT.isoformat(), "symbol": "X", "close": 2.0},
    )
    cache = tmp_path / "cache"
    records = []
    for name, event in (("one", first_event), ("two", second_event)):
        namespace = cache / ("provider-" + sha256(name.encode()).hexdigest())
        records.append(_event_revision(namespace / "revision", capability, [event]))
    provider_one = _file_provider("one", capability, [first_event])
    provider_two = _file_provider("two", capability, [second_event], published_only=True)
    authority_root = tmp_path / "authority"
    authority_record = _authority_revision(authority_root, records)
    authority = AuthorityContext(
        admit_receipt_file(authority_root, "receipt.json", authority_record),
        pinned=True,
    )
    with pytest.raises(
        AdmissionError,
        match="ambiguous published spot-bar-minute source in futures authority window",
    ):
        admit_capabilities(
            _request(
                tmp_path,
                {capability: {first, second}},
                {capability: ["one", "two"]},
                {"one": provider_one, "two": provider_two},
                cache_dir=cache,
                allow_partial=True,
                authority=authority,
                context=AdmissionContext(
                    instrument_kind="tradable_spot", authority_binding="futures"
                ),
            )
        )


def test_legacy_index_context_cannot_bypass_authority(tmp_path: Path) -> None:
    capability = "spot-bar-minute"
    cell = CoverageCell(capability, DAY, "X", 5)
    event = (cell, STAMP, {"close": 2.0})
    provider = _file_provider(
        "index",
        capability,
        [event],
        legacy_id="index-bars-5m",
        marker={"id": "trusted-index"},
        requires_expected_record=True,
    )
    root = tmp_path / "revision"
    record = _event_revision(root, "index-bars-5m", [event])
    expected = tmp_path / "expected.json"
    expected.write_text(record.to_json())
    for instrument_kind in ("tradable_spot", "etf"):
        with pytest.raises(AdmissionError, match="index source requires future-contract-authority"):
            admit_capabilities(
                _request(
                    tmp_path,
                    {capability: {cell}},
                    {capability: ["index"]},
                    {"index": provider},
                    revisions={capability: [root]},
                    expected_records={capability: expected},
                    context=AdmissionContext(
                        instrument_kind=instrument_kind,
                        authority_binding="standalone",
                    ),
                )
            )


def test_etf_spot_context_standalone_admissible_without_authority(tmp_path: Path) -> None:
    capability = "spot-bar-minute"
    cell = CoverageCell(capability, DAY, "X", 5)
    event = (
        cell,
        STAMP,
        {"day": DAY.isoformat(), "symbol": "X", "close": 2.0},
    )
    provider = _file_provider("etf", capability, [event])
    root = tmp_path / "revision"
    _event_revision(root, capability, [event])
    result = admit_capabilities(
        _request(
            tmp_path,
            {capability: {cell}},
            {capability: ["etf"]},
            {"etf": provider},
            revisions={capability: [root]},
            context=AdmissionContext(instrument_kind="etf", authority_binding="standalone"),
        )
    )
    assert result.authority is None
    assert result.capability(capability).scope == frozenset({cell})


def test_supplied_authority_enforces_expected_record_and_legacy_rule(
    tmp_path: Path,
) -> None:
    capability = "future-bar"
    cell = CoverageCell(capability, DAY, "IF2401")
    event = (cell, STAMP, {"day": DAY.isoformat(), "symbol": "IF2401", "close": 3.0})
    provider = _file_provider("futures", capability, [event])
    source_root = tmp_path / "source"
    source_record = _event_revision(source_root, capability, [event])
    authority_root = tmp_path / "authority"
    authority_record = _authority_revision(authority_root, [source_record])
    authority_provider = _file_provider(
        "authority", "future-contract-authority", [], source="authority"
    )
    good = AuthorityContext(
        admit_receipt_file(authority_root, "receipt.json", authority_record),
        pinned=True,
    )
    wrong = tmp_path / "wrong.json"
    wrong.write_text(authority_record.model_copy(update={"revision_id": "wrong"}).to_json())

    def request(
        expected_records: dict[str, Any],
        supplied: AuthorityContext,
    ) -> AdmissionRequest:
        return _request(
            tmp_path,
            {capability: {cell}},
            {capability: ["futures"], "future-contract-authority": ["authority"]},
            {"futures": provider, "authority": authority_provider},
            revisions={
                capability: [source_root],
                "future-contract-authority": [authority_root],
            },
            expected_records=expected_records,
            authority=supplied,
        )

    with pytest.raises(
        AdmissionError, match="invalid contract authority: authority expected record mismatch"
    ):
        admit_capabilities(request({"future-contract-authority": wrong}, good))
    valid = tmp_path / "valid.json"
    valid.write_text(authority_record.to_json())
    admitted = admit_capabilities(request({"future-contract-authority": valid}, good))
    assert admitted.authority is not None
    assert admitted.authority.expected_record == authority_record

    historical_root = tmp_path / "historical"
    historical = _authority_revision(
        historical_root,
        [source_record],
        capability="contract-authority",
        source="authority",
    )
    historical_context = AuthorityContext(
        admit_receipt_file(historical_root, "receipt.json", historical),
        pinned=True,
    )
    with pytest.raises(
        AdmissionError, match="historical contract-authority requires its exact expected record"
    ):
        admit_capabilities(
            _request(
                tmp_path,
                {capability: {cell}},
                {capability: ["futures"]},
                {"futures": provider},
                revisions={capability: [source_root]},
                authority=historical_context,
            )
        )


def test_validate_admission_config_and_declaration_collection(tmp_path: Path) -> None:
    provider = _file_provider("spot", "spot-bar", [_spot_event()])
    regs = {"spot": provider}
    assert collect_capability_declarations(regs).keys() == {"spot-bar"}
    assert collect_capability_declarations(provider).keys() == {"spot-bar"}
    assert validate_capability_keys({"spot-bar": None}, declared=regs) == ("spot-bar",)
    assert validate_capability_keys({"spot-bar": None}, declared=provider) == ("spot-bar",)
    spec = RowProviderSpec(
        "spec",
        "spot-bar",
        ("close",),
        ("close",),
        lambda row: _spot_event()[0],
        lambda cells: (),
    )
    assert collect_capability_declarations(spec).keys() == {"spot-bar"}
    validate_admission_config(
        sources={"spot-bar": ["spot"]},
        revisions={"spot-bar": [tmp_path / "revision"]},
        expected_records={"spot-bar": tmp_path / "expected.json"},
        cache_dir=None,
    )
    with pytest.raises(
        ValueError, match="retired capability 'contract-catalog'; use 'future-contract-catalog'"
    ):
        validate_admission_config(sources={"contract-catalog": ["spot"]})
    with pytest.raises(ValueError, match="unknown capability 'mystery'"):
        validate_admission_config(revisions={"mystery": [tmp_path / "revision"]})
    with pytest.raises(
        ValueError,
        match="expected record for capability 'spot-bar' requires exactly one pinned revision",
    ):
        validate_admission_config(
            sources={"spot-bar": ["spot"]},
            expected_records={"spot-bar": tmp_path / "expected.json"},
        )
    with pytest.raises(
        ValueError,
        match="expected record for capability 'spot-bar' requires exactly one pinned revision",
    ):
        validate_admission_config(
            sources={"spot-bar": ["spot"]},
            revisions={"spot-bar": [tmp_path / "a", tmp_path / "b"]},
            expected_records={"spot-bar": tmp_path / "expected.json"},
        )
    with pytest.raises(ValueError, match="capability 'spot-bar'.*revisions and replay manifests"):
        validate_admission_config(
            sources={"spot-bar": ["spot"]},
            revisions={"spot-bar": [tmp_path / "a"]},
            replay_manifests={"spot-bar": tmp_path / "manifest.json"},
        )
    with pytest.raises(ValueError, match="capability 'spot-bar'.*cache_dir"):
        validate_admission_config(
            sources={"spot-bar": ["spot"]},
            revisions={"spot-bar": [tmp_path / "a"]},
            cache_dir=tmp_path / "cache",
        )
    with pytest.raises(
        ValueError, match="use revisions to pin capability 'future-contract-authority'"
    ):
        validate_admission_config(
            sources={"future-contract-authority": ["authority"]},
            replay_manifests={"future-contract-authority": tmp_path / "manifest.json"},
        )
    with pytest.raises(
        ValueError,
        match="capability 'future-contract-authority'.*requires one source and one revision directory",
    ):
        validate_admission_config(
            sources={"future-contract-authority": ["a", "b"]},
            revisions={"future-contract-authority": [tmp_path / "revision"]},
        )
    with pytest.raises(ValueError, match="future-contract-authority requires one provider"):
        validate_admission_config(sources={"future-contract-authority": ["a", "b"]})
    with pytest.raises(
        ValueError,
        match="corporate actions require one pinned spot-bar revision and expected record",
    ):
        validate_admission_config(
            sources={"spot-bar": ["spot"]},
            corporate_actions=True,
        )
    validate_admission_config(
        sources={"spot-bar": ["spot"]},
        revisions={"spot-bar": [tmp_path / "revision"]},
        expected_records={"spot-bar": tmp_path / "expected.json"},
        corporate_actions=True,
    )


def test_resolve_authority_env_retirement_and_key_validation(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    capability = "future-bar"
    event = (
        CoverageCell(capability, DAY, "IF2401"),
        STAMP,
        {"day": DAY.isoformat(), "symbol": "IF2401", "close": 3.0},
    )
    source_root = tmp_path / "source"
    source_record = _event_revision(source_root, capability, [event])
    cache = tmp_path / "cache"
    namespace = cache / ("provider-" + sha256(b"authority").hexdigest())
    authority_root = namespace / "authority"
    authority_record = _authority_revision(authority_root, [source_record])
    mark_managed(
        authority_root,
        "receipt.json",
        authority_record,
        (authority_root.stat().st_dev, authority_root.stat().st_ino),
    )
    authority_provider = _file_provider(
        "authority", "future-contract-authority", [], source="authority"
    )
    monkeypatch.setenv("JOSEPH_DAL_AUTHORITY", f"{namespace.name}/authority")
    authority = resolve_authority(
        sources={"future-contract-authority": ["authority"]},
        providers={"authority": authority_provider},
        cache_dir=cache,
    )
    assert authority is not None
    assert not authority.pinned
    assert authority.revision.record == authority_record
    assert authority.provenance() == {
        "capability": "future-contract-authority",
        "pinned": False,
        "receipt": authority_record.model_dump(mode="json"),
    }
    # Corrupt managed authority is retired on re-verification.
    (authority_root / "receipt.json").write_text("{}")
    with pytest.raises(RevisionVerificationError):
        resolve_authority(
            sources={"future-contract-authority": ["authority"]},
            providers={"authority": authority_provider},
            cache_dir=cache,
        )
    assert not authority_root.exists()
    with pytest.raises(
        ValueError, match="retired capability 'contract-authority'; use 'future-contract-authority'"
    ):
        resolve_authority(
            sources={"future-contract-authority": ["authority"]},
            providers={"authority": authority_provider},
            revisions={"contract-authority": [tmp_path / "revision"]},
            cache_dir=cache,
        )
    with pytest.raises(ValueError, match="unknown capability 'mystery'"):
        resolve_authority(
            sources={"future-contract-authority": ["authority"]},
            providers={"authority": authority_provider},
            expected_records={"mystery": "expected.json"},
            cache_dir=cache,
        )
    with pytest.raises(AdmissionError, match="missing or unreadable pinned authority"):
        resolve_authority(
            sources={"future-contract-authority": ["authority"]},
            providers={"authority": authority_provider},
            revisions={"future-contract-authority": [tmp_path / "missing"]},
            cache_dir=cache,
        )
    custom = _file_provider("custom", "custom-cap", [])
    assert (
        resolve_authority(sources={"custom-cap": ["custom"]}, providers={"custom": custom}) is None
    )


def test_low_level_legacy_interval_error_and_declaration_exemption(
    tmp_path: Path,
) -> None:
    old, target = "contract-bars-5m", "future-bar-minute"
    old_cell = CoverageCell(old, DAY, "X")
    old_event = (old_cell, STAMP, {"close": 1.0})
    registration = _legacy_adapter(old, target, [old_cell], [old_event])
    root = tmp_path / "revision"
    record = _event_revision(
        root, old, [(CoverageCell(target, DAY, "X", 5), STAMP, {"close": 1.0})]
    )
    source = _BatchSource(
        registration,
        registration.capabilities[target],
        "strict_local",
        tmp_path,
        tmp_path,
    )
    bad = CoverageCell(target, DAY, "X", 3)
    with pytest.raises(LegacyIntervalError, match="interval 5.*3"):
        preflight(
            {bad},
            SourceSpec(source, revisions=(root,)),
            expected_record=record,
            persist_manifest=False,
        )

    legacy_declaration = _file_provider(
        "legacy_decl",
        "contract-catalog",
        [],
        legacy_id="contract-catalog",
        marker={"id": "legacy-decl"},
    )
    assert set(legacy_declaration.capabilities) == {"contract-catalog"}
    assert collect_capability_declarations(legacy_declaration) == {}
    assert validate_capability_keys(
        {"future-contract-catalog": None}, declared=[legacy_declaration]
    ) == ("future-contract-catalog",)
    with pytest.raises(
        ValueError, match="retired capability 'contract-catalog'; use 'future-contract-catalog'"
    ):
        validate_capability_keys({"contract-catalog": None}, declared=[legacy_declaration])
    declaration = CapabilityDeclaration(
        capability_id="contract-catalog",
        schema_version="1",
        source="fixture",
        history_mode="by_date",
    )
    nonlegacy = SimpleNamespace(
        provider=SimpleNamespace(legacy_adapter=None),
        capabilities={"contract-catalog": declaration},
        provider_id="nonlegacy",
        transports=("file",),
    )
    assert collect_capability_declarations(nonlegacy).keys() == {"contract-catalog"}
    with pytest.raises(
        ValueError, match="retired capability 'contract-catalog'; use 'future-contract-catalog'"
    ):
        validate_capability_keys({"future-contract-catalog": None}, declared=[nonlegacy])


def test_legacy_interval_precheck_follows_provider_priority(tmp_path: Path) -> None:
    capability = "future-bar-minute"
    cell = CoverageCell(capability, DAY, "X", 1)
    event = (
        cell,
        STAMP,
        {"day": DAY.isoformat(), "symbol": "X", "close": 1.0},
    )
    cache = tmp_path / "cache"
    namespace = cache / ("provider-" + sha256(b"modern").hexdigest())
    _event_revision(namespace / "revision", capability, [event])
    modern = _file_provider("modern", capability, [event])
    old_cell = CoverageCell("contract-bars-5m", DAY, "X")
    old_event = (old_cell, STAMP, {"close": 1.0})
    legacy = _legacy_adapter(
        "contract-bars-5m",
        capability,
        [old_cell],
        [old_event],
        provider_id="legacy",
    )
    result = admit_capabilities(
        _request(
            tmp_path,
            {capability: {cell}},
            {capability: ["modern", "legacy"]},
            {"modern": modern, "legacy": legacy},
            cache_dir=cache,
        )
    )
    admitted = result.capability(capability)
    assert admitted.provider_id == "modern"
    assert admitted.scope == frozenset({cell})


def test_memory_admission_has_uniform_event_iteration(tmp_path: Path) -> None:
    capability = "spot-bar"
    cell = _spot_event()[0]
    spec = RowProviderSpec(
        "memory",
        capability,
        ("close",),
        ("close",),
        lambda row: cell,
        lambda cells: [
            {
                "day": DAY.isoformat(),
                "symbol": "X",
                "close": 1.0,
                "known_at": "2024-01-02T00:00:00+00:00",
            }
        ],
        cache_default=False,
    )
    provider = register_row_provider(spec, registry=default_registry())
    result = admit_capabilities(
        _request(
            tmp_path,
            {capability: {cell}},
            {capability: ["memory"]},
            {"memory": provider},
        )
    )
    admitted = result.capability(capability)
    assert admitted.mode == "memory"
    rows = list(result.events(capability))
    assert len(rows) == 1 and rows[0]["close"] == 1.0
    pairs = list(result.iter_events(capability))
    assert len(pairs) == 1 and pairs[0][1]["close"] == 1.0
    stream = result.stream(capability)
    try:
        assert stream.peek() is not None
        assert stream.next()["close"] == 1.0
    finally:
        stream.close()
    with pytest.raises(ValueError, match="stream is closed"):
        stream.peek()


def test_required_demand_validation_precedes_data_access(tmp_path: Path) -> None:
    capability = "spot-bar"
    cell = _spot_event()[0]
    provider = _file_provider("spot", capability, [_spot_event()])
    outside = CoverageCell(capability, DAY, "OTHER")
    with pytest.raises(
        AdmissionError, match="required demand for capability 'spot-bar' is outside its demand"
    ):
        admit_capabilities(
            _request(
                tmp_path,
                {capability: {cell}},
                {capability: ["spot"]},
                {"spot": provider},
                revisions={capability: [tmp_path / "missing-revision"]},
                required_demands={capability: {outside}},
            )
        )
    with pytest.raises(ValueError, match="unknown capability 'mystery'"):
        admit_capabilities(
            _request(
                tmp_path,
                {capability: {cell}},
                {capability: ["spot"]},
                {"spot": provider},
                required_demands={"mystery": {outside}},
            )
        )


def test_empty_partial_candidates_report_gaps_not_full_coverage(tmp_path: Path) -> None:
    capability = "spot-bar"
    event = _spot_event()
    cell = event[0]
    provider = _file_provider("empty", capability, [event])
    empty_cache = tmp_path / "empty-cache"
    partial = admit_capabilities(
        _request(
            tmp_path,
            {capability: {cell}},
            {capability: ["empty"]},
            {"empty": provider},
            cache_dir=empty_cache,
            allow_partial=True,
        )
    )
    window = partial.window(capability)
    assert window.scope == frozenset()
    assert window.gaps == frozenset({cell})
    assert list(window.events()) == []
    with pytest.raises(AdmissionError, match="insufficient coverage for capability 'spot-bar'"):
        window.select({cell})
    with pytest.raises(AdmissionError, match="insufficient coverage for capability 'spot-bar'"):
        admit_capabilities(
            _request(
                tmp_path,
                {capability: {cell}},
                {capability: ["empty"]},
                {"empty": provider},
                cache_dir=empty_cache,
                allow_partial=True,
                required_demands={capability: {cell}},
            )
        )

    empty_provider = _file_provider("empty-pin", capability, [])
    root = tmp_path / "empty-root"
    _event_revision(root, capability, [])
    pinned_partial = admit_capabilities(
        _request(
            tmp_path,
            {capability: {cell}},
            {capability: ["empty-pin"]},
            {"empty-pin": empty_provider},
            revisions={capability: [root]},
            allow_partial=True,
        )
    )
    pinned_window = pinned_partial.window(capability)
    assert pinned_window.scope == frozenset()
    assert pinned_window.gaps == frozenset({cell})
    assert list(pinned_window.events()) == []
    with pytest.raises(AdmissionError, match="insufficient coverage for capability 'spot-bar'"):
        pinned_window.select({cell})
    with pytest.raises(AdmissionError, match="insufficient coverage for capability 'spot-bar'"):
        admit_capabilities(
            _request(
                tmp_path,
                {capability: {cell}},
                {capability: ["empty-pin"]},
                {"empty-pin": empty_provider},
                revisions={capability: [root]},
                allow_partial=True,
                required_demands={capability: {cell}},
            )
        )


def test_empty_partial_candidate_does_not_shadow_later_provider(
    tmp_path: Path,
) -> None:
    capability = "spot-bar"
    event = _spot_event()
    cell = event[0]
    cache = tmp_path / "cache"
    namespace = cache / ("provider-" + sha256(b"two").hexdigest())
    _event_revision(namespace / "revision", capability, [event], revision_id="two")
    empty_provider = _file_provider("empty", capability, [event])
    provider_two = _file_provider("two", capability, [event])
    result = admit_capabilities(
        _request(
            tmp_path,
            {capability: {cell}},
            {capability: ["empty", "two"]},
            {"empty": empty_provider, "two": provider_two},
            cache_dir=cache,
            allow_partial=True,
            required_demands={capability: {cell}},
        )
    )
    admitted = result.capability(capability)
    assert admitted.provider_id == "two"
    assert admitted.scope == frozenset({cell})
    assert admitted.gaps == frozenset()
    assert [row["day"] for row in admitted.events()] == [DAY.isoformat()]


def test_config_boundary_requires_pins_for_all_sources(tmp_path: Path) -> None:
    sources = {"spot-bar": ["spot"], "future-bar": ["fut"]}
    with pytest.raises(
        ValueError,
        match="explicit replay requires pins for all sources and no cache_dir.*future-bar",
    ):
        validate_admission_config(
            sources=sources,
            revisions={"spot-bar": [tmp_path / "spot-revision"]},
        )
    validate_admission_config(
        sources=sources,
        revisions={
            "spot-bar": [tmp_path / "spot-revision"],
            "future-bar": [tmp_path / "future-revision"],
        },
    )
    with pytest.raises(ValueError, match="explicit pinned replay for capability .*cache_dir"):
        validate_admission_config(
            sources=sources,
            revisions={
                "spot-bar": [tmp_path / "spot-revision"],
                "future-bar": [tmp_path / "future-revision"],
            },
            cache_dir=tmp_path / "cache",
        )
    spot_provider = _file_provider("spot", "spot-bar", [_spot_event()])
    future_cell = CoverageCell("future-bar", DAY, "IF2401")
    future_provider = _file_provider("fut", "future-bar", [(future_cell, STAMP, {"close": 1.0})])
    with pytest.raises(
        AdmissionError,
        match="explicit replay requires pins for all sources and no cache_dir.*future-bar",
    ):
        admit_capabilities(
            _request(
                tmp_path,
                {"spot-bar": {_spot_event()[0]}},
                sources,
                {"spot": spot_provider, "fut": future_provider},
                revisions={"spot-bar": [tmp_path / "spot-revision"]},
            )
        )


def test_required_demands_accept_derived_projection_targets(tmp_path: Path) -> None:
    catalog_cap = "future-contract-catalog"
    future_cap = "future-bar"
    catalog_cell = CoverageCell(catalog_cap, DAY, "CFFEX.IF")
    catalog_event = (
        catalog_cell,
        STAMP,
        {
            "day": DAY.isoformat(),
            "symbol": "CFFEX.IF2502",
            "product": "CFFEX.IF",
            "listing_date": "2024-01-01",
            "maturity_date": "2025-02-21",
            "multiplier": 300.0,
            "tick_size": 0.2,
        },
    )
    catalog_provider = _file_provider("catalog", catalog_cap, [catalog_event])
    catalog_root = tmp_path / "catalog"
    _event_revision(catalog_root, catalog_cap, [catalog_event])
    future_cell = CoverageCell(future_cap, DAY, "CFFEX.IF2502")
    future_event = (
        future_cell,
        STAMP,
        {"day": DAY.isoformat(), "symbol": "CFFEX.IF2502", "close": 3.0},
    )
    future_provider = _file_provider("future", future_cap, [future_event])
    future_root = tmp_path / "future"
    _event_revision(future_root, future_cap, [future_event])

    def request(required: CoverageCell) -> AdmissionRequest:
        return _request(
            tmp_path,
            {catalog_cap: {catalog_cell}},
            {catalog_cap: ["catalog"], future_cap: ["future"]},
            {"catalog": catalog_provider, "future": future_provider},
            revisions={catalog_cap: [catalog_root], future_cap: [future_root]},
            context=AdmissionContext(
                project_catalog_to_future_bar=True, session_days=frozenset({DAY})
            ),
            required_demands={future_cap: {required}},
        )

    result = admit_capabilities(request(future_cell))
    assert future_cell in result.derived_demands[future_cap] or result.capability(future_cap).scope
    missing = CoverageCell(future_cap, NEXT, "CFFEX.IF2599")
    with pytest.raises(AdmissionError):
        admit_capabilities(request(missing))


def test_resolve_authority_managed_missing_receipt_and_env_wording(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    capability = "future-bar"
    event = (
        CoverageCell(capability, DAY, "IF2401"),
        STAMP,
        {"day": DAY.isoformat(), "symbol": "IF2401", "close": 3.0},
    )
    source_root = tmp_path / "source"
    source_record = _event_revision(source_root, capability, [event])
    cache = tmp_path / "cache"
    namespace = cache / ("provider-" + sha256(b"authority").hexdigest())
    managed_root = namespace / "authority-managed"
    managed_record = _authority_revision(managed_root, [source_record])
    mark_managed(
        managed_root,
        "receipt.json",
        managed_record,
        (managed_root.stat().st_dev, managed_root.stat().st_ino),
    )
    (managed_root / "receipt.json").unlink()
    authority_provider = _file_provider(
        "authority", "future-contract-authority", [], source="authority"
    )
    monkeypatch.setenv("JOSEPH_DAL_AUTHORITY", f"{namespace.name}/authority-managed")
    with pytest.raises(RevisionVerificationError):
        resolve_authority(
            sources={"future-contract-authority": ["authority"]},
            providers={"authority": authority_provider},
            cache_dir=cache,
        )
    assert not managed_root.exists()
    env_root = cache / "env-no-receipt"
    env_root.mkdir()
    monkeypatch.setenv("JOSEPH_DAL_AUTHORITY", "env-no-receipt")
    with pytest.raises(AdmissionError, match="missing or unreadable authority receipt") as exc:
        resolve_authority(
            sources={"future-contract-authority": ["authority"]},
            providers={"authority": authority_provider},
            cache_dir=cache,
        )
    assert "pinned" not in str(exc.value)
    monkeypatch.setenv("JOSEPH_DAL_AUTHORITY", "missing-env-root")
    with pytest.raises(AdmissionError, match="missing or unreadable authority at") as missing:
        resolve_authority(
            sources={"future-contract-authority": ["authority"]},
            providers={"authority": authority_provider},
            cache_dir=cache,
        )
    assert "pinned" not in str(missing.value)
    empty_pinned = tmp_path / "empty-pinned"
    empty_pinned.mkdir()
    with pytest.raises(AdmissionError, match="missing or unreadable pinned authority receipt"):
        resolve_authority(
            sources={"future-contract-authority": ["authority"]},
            providers={"authority": authority_provider},
            revisions={"future-contract-authority": [empty_pinned]},
            base_dir=tmp_path,
        )
    symlink_root = tmp_path / "symlink-authority"
    target = tmp_path / "external"
    target.mkdir()
    symlink_root.symlink_to(target, target_is_directory=True)
    with pytest.raises(RevisionVerificationError):
        resolve_authority(
            sources={"future-contract-authority": ["authority"]},
            providers={"authority": authority_provider},
            revisions={"future-contract-authority": [symlink_root]},
            base_dir=tmp_path,
        )


def test_memory_scoped_reads_and_cutoff_share_stream_rules(tmp_path: Path) -> None:
    capability = "spot-bar"
    declaration = CapabilityDeclaration(
        capability_id=capability,
        schema_version="1",
        source="fixture",
        history_mode="by_date",
    )
    _declaration = declaration
    first, second = _spot_event(DAY), _spot_event(NEXT)
    cells = {first[0], second[0]}

    class AssumedSource:
        provider_id = "assumed"
        declaration = _declaration
        availability = "assumed_session_close"

        def rows(self, demand: frozenset[CoverageCell]) -> Any:
            for requested in demand:
                stamp = datetime.combine(requested.day, datetime.min.time(), UTC)
                yield requested, stamp, {"close": 1.0}

    class AssumedProvider:
        provider_id = "assumed"
        transports = ("live",)
        cache_default = False
        memory_batch = True
        capabilities = (_declaration,)

        def memory_sources(self, capability: str, settings: dict[str, Any]) -> Any:
            return AssumedSource()

    module = ModuleType("assumed_memory_fixture")
    module.DAL_PROVIDERS = {"assumed": AssumedProvider}
    provider = discover_batch_providers([module])["assumed"]
    result = admit_capabilities(
        _request(
            tmp_path,
            {capability: cells},
            {capability: ["assumed"]},
            {"assumed": provider},
        )
    )
    admitted = result.capability(capability)
    assert [row["close"] for row in admitted.events()] == [1.0, 1.0]
    with pytest.raises(AdmissionError, match="cannot be narrowed"):
        list(result.events(capability, {first[0]}))
    with pytest.raises(AdmissionError, match="cannot be narrowed"):
        result.window(capability).select({first[0]})
    with pytest.raises(ValueError, match="cutoff must be timezone-aware"):
        result.window(capability).open_stream(cutoff=datetime(2024, 1, 2, 7))
    with pytest.raises(
        ValueError, match="assumed replay times cannot establish cutoff availability"
    ):
        result.window(capability).open_stream(cutoff=datetime(2024, 1, 2, 8, tzinfo=UTC))
    for opened in (
        result.stream(capability, (cell for cell in cells)),
        result.window(capability).open_stream(cells=iter(cells)),
    ):
        try:
            assert opened.peek() is not None
            assert opened.next()["close"] == 1.0
        finally:
            opened.close()


def test_profile_scope_does_not_fill_from_alternative(tmp_path: Path) -> None:
    from joseph_dal.preparation import resolve_profile

    capability = "spot-bar"
    first, second = _spot_event(DAY, "X"), _spot_event(NEXT, "X")
    cache = tmp_path / "cache"
    providers = {}
    for name, event in (("one", first), ("two", second)):
        namespace = cache / ("provider-" + sha256(name.encode()).hexdigest())
        _event_revision(namespace / "revision", capability, [event], revision_id=name)
        providers[name] = _file_provider(name, capability, [event])
    request = _request(
        tmp_path,
        {capability: {first[0], second[0]}},
        {capability: ["one", "two"]},
        providers,
        cache_dir=cache,
        allow_partial=True,
        read_policy="local_first",
    )
    primary = resolve_profile(request)
    assert primary.sources == {capability: ("one",)}
    assert admit_capabilities(primary).window(capability).gaps == {second[0]}
    with pytest.raises(AdmissionError, match="not authorized"):
        resolve_profile(request, selections={capability: "two"})
    alternate = resolve_profile(
        request, selections={capability: "two"}, allowed={capability: ["two"]}
    )
    assert alternate.demands == primary.demands
    assert alternate.sources != primary.sources
    assert admit_capabilities(alternate).window(capability).gaps == {first[0]}
