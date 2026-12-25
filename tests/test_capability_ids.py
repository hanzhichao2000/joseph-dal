import pytest

from joseph_dal.capability_ids import CANONICAL_CAPABILITY_IDS
from joseph_dal.schemas import default_registry


def test_cutover_table_covers_each_baseline_registration():
    registry = default_registry()
    for target_id in CANONICAL_CAPABILITY_IDS.values():
        if target_id == "contract-observation":
            with pytest.raises(Exception, match="contract-observation"):
                registry.for_capability(target_id)
        else:
            assert registry.for_capability(target_id).capability_id == target_id
    baseline = {
        key: value
        for key, value in CANONICAL_CAPABILITY_IDS.items()
        if key not in {"index-bar", "index-bar-minute"}
    }
    assert len(baseline) == 13
    assert len(set(baseline.values())) == 12
    assert CANONICAL_CAPABILITY_IDS["index-bar-minute"] == "spot-bar-minute"
    assert CANONICAL_CAPABILITY_IDS["contract-observation"] == "contract-observation"
    assert CANONICAL_CAPABILITY_IDS["index-bars-5m"] == "spot-bar-minute"
    assert "index-bar-minute" not in registry


def test_customized_data_real_publication_and_warm_read(tmp_path):
    from datetime import date

    from joseph_dal.function_source import local
    from joseph_dal.verify import admit_receipt_file

    calls = []

    def fetch(symbols, days):
        calls.append((symbols, days))
        return [{"symbol": symbols[0], "day": days[0].isoformat(), "value": {"x": 3}}]

    source = local(fetch, source="test", version="1")
    day = date(2024, 1, 2)
    first = source.prepare([("A", day)], cache_dir=tmp_path, allow_acquire=True)
    receipt = admit_receipt_file(first.manifest["revisions"][0]["root"], "receipt.json").record
    assert receipt.capability_id == "customized-data"
    assert first.rows[0]["value"] == {"x": 3}
    second = source.prepare([("A", day)], cache_dir=tmp_path, allow_acquire=True)
    assert second.rows == first.rows
    assert len(calls) == 1


def test_retired_publication_refused_before_export(tmp_path):
    import pytest

    from joseph_dal.publish import publish_revision

    class Provider:
        def export(self, *args):
            raise AssertionError("must not export")

    with pytest.raises(ValueError, match="spot-bar"):
        publish_revision(
            Provider(), "daily_bars", None, tmp_path / "revision", receipt_name="receipt.json"
        )


@pytest.mark.parametrize("cap", ["future-bar-minute", "spot-bar-minute"])
def test_minute_revisions_separate_intervals(tmp_path, cap):
    from datetime import date

    import pytest

    from joseph_dal.coverage import CoverageCell
    from joseph_dal.preflight import GapError, SourceSpec, preflight
    from joseph_dal.row_provider import RowProviderSpec
    from joseph_dal.row_registration import register_row_provider
    from joseph_dal.streaming import open_stream

    day = date(2024, 1, 2)
    calls = []

    def fetch(cells):
        calls.append(cells)
        return [
            {
                "day": day.isoformat(),
                "symbol": "X",
                "interval": c.interval,
                "close": 10.0,
                "known_at": "2024-01-02T07:00:00+00:00",
            }
            for c in cells
        ]

    spec = RowProviderSpec(
        provider_id="fixture",
        capability_id=cap,
        fields=("close",),
        pit_fields=("close",),
        cell_key=lambda row: CoverageCell(
            cap, date.fromisoformat(row["day"]), row["symbol"], row["interval"]
        ),
        fetch=fetch,
        supported_intervals=(1, 5),
    )
    provider = register_row_provider(spec, registry=default_registry()).provider
    provider.on_gap = "reject"
    five, one = CoverageCell(cap, day, "X", 5), CoverageCell(cap, day, "X", 1)
    tmp_path.joinpath("data").mkdir()
    (root,) = provider().acquire(frozenset({five}), target_dir=tmp_path / "data")
    result = preflight({five}, SourceSpec(provider, revisions=(root,)), persist_manifest=False)
    stream = open_stream(result.revisions, cap, provider)
    assert stream.next()["close"] == 10.0
    with pytest.raises(GapError):
        preflight({one}, SourceSpec(provider, revisions=(root,)), persist_manifest=False)
    with pytest.raises(ValueError, match="unsupported minute interval"):
        list(
            provider().acquire(
                frozenset({CoverageCell(cap, day, "X", 15)}), target_dir=tmp_path / "data"
            )
        )
    with pytest.raises(ValueError, match="unsupported minute interval"):
        preflight(
            {CoverageCell(cap, day, "X", 15)},
            SourceSpec(provider, revisions=(root,)),
            persist_manifest=False,
        )
    assert len(calls) == 1


@pytest.mark.parametrize(
    ("old", "target", "other"),
    [
        ("contract-bars-5m", "future-bar-minute", "spot-bar-minute"),
        ("index-bars-5m", "spot-bar-minute", "future-bar-minute"),
    ],
)
def test_legacy_minute_pin_preserves_receipt_and_interval(tmp_path, old, target, other):
    import hashlib
    from datetime import UTC, date, datetime

    import pytest
    from joseph_api import RevisionFile, RevisionRecord

    from joseph_dal.batch import _BatchSource
    from joseph_dal.coverage import Coverage, CoverageCell
    from joseph_dal.legacy_adapter import LegacyAdapter, register_legacy_adapter
    from joseph_dal.preflight import GapError, SourceSpec, preflight
    from joseph_dal.streaming import open_stream

    day = date(2024, 1, 2)
    root = tmp_path / "pin"
    root.mkdir()
    (root / "data").write_bytes(b"original")
    files = (RevisionFile(path="data", size=8, digest=hashlib.sha256(b"original").hexdigest()),)
    record = RevisionRecord(
        capability_id=old,
        schema_version="1",
        source="source",
        revision_id="old",
        content_digest=RevisionRecord.compute_content_digest(old, "1", "source", files),
        files=files,
    )
    (root / "receipt.json").write_text(record.to_json())
    legacy_cell = CoverageCell(old, day, "X")
    adapter = LegacyAdapter(
        "legacy",
        "fixture",
        "source",
        "1",
        old,
        lambda rev: Coverage("source", "1", frozenset({legacy_cell}), True),
        lambda rev, cells: [(legacy_cell, datetime(2024, 1, 2, tzinfo=UTC), {"close": 3})],
    )
    reg = register_legacy_adapter(adapter)
    source = _BatchSource(reg, reg.capabilities[target], "strict_local", tmp_path, tmp_path)
    five = CoverageCell(target, day, "X", 5)
    result = preflight(
        {five},
        SourceSpec(source, revisions=(root,)),
        expected_record=record,
        persist_manifest=False,
    )
    assert result.revisions[0].revision.record == record
    assert result.revisions[0].revision.record.capability_id == old
    assert result.revisions[0].scope == frozenset({five})
    assert open_stream(result.revisions, target).next() == {"close": 3}
    with pytest.raises(ValueError, match="read-only"):
        list(reg.provider().acquire(frozenset({five}), target_dir=tmp_path))
    with pytest.raises(GapError):
        preflight(
            {CoverageCell(target, day, "X", 1)},
            SourceSpec(source, revisions=(root,)),
            expected_record=record,
            persist_manifest=False,
        )
    with pytest.raises(ValueError, match="expected record"):
        preflight({five}, SourceSpec(source, revisions=(root,)), persist_manifest=False)
    with pytest.raises(ValueError):
        preflight(
            {CoverageCell(other, day, "X", 5)},
            SourceSpec(source, revisions=(root,)),
            expected_record=record,
            persist_manifest=False,
        )


def test_published_directory_matches_registry():
    from pathlib import Path

    from joseph_dal.schemas import render_directory

    text = (Path(__file__).parents[1] / "docs/provider-contracts/capability-schemas.md").read_text()
    actual = text.split("<!-- registry-directory:start -->\n", 1)[1].split(
        "\n<!-- registry-directory:end -->", 1
    )[0]
    assert actual == render_directory()
    assert len(default_registry().schemas()) == 14


@pytest.mark.parametrize("cap", ["future-bar-minute", "spot-bar-minute"])
def test_minute_warm_cache_does_not_cover_another_interval(tmp_path, cap):
    from datetime import date

    from joseph_dal.batch import _BatchSource
    from joseph_dal.coverage import CoverageCell
    from joseph_dal.preflight import SourceSpec, _preflight, preflight
    from joseph_dal.row_provider import RowProviderSpec
    from joseph_dal.row_registration import register_row_provider

    day = date(2024, 1, 2)
    calls = []

    def fetch(cells):
        calls.append(next(iter(cells)).interval)
        return [
            {
                "day": day.isoformat(),
                "symbol": "X",
                "interval": calls[-1],
                "close": 5.0,
                "known_at": "2024-01-02T07:00:00+00:00",
            }
        ]

    spec = RowProviderSpec(
        provider_id="fixture",
        capability_id=cap,
        fields=("close",),
        pit_fields=("close",),
        cell_key=lambda row: CoverageCell(
            cap, date.fromisoformat(row["day"]), row["symbol"], row["interval"]
        ),
        fetch=fetch,
        supported_intervals=(1, 5),
    )
    registration = register_row_provider(spec, registry=default_registry())
    from hashlib import sha256

    cache = tmp_path / ("provider-" + sha256(b"fixture").hexdigest())
    cache.mkdir()
    source = _BatchSource(
        registration, registration.capabilities[cap], "local_first", tmp_path, cache
    )
    for interval in (5, 5, 1, 1):
        result = _preflight(
            {CoverageCell(cap, day, "X", interval)}, source, cache_dir=cache, persist_manifest=False
        )
        assert not result.gaps
    assert calls == [5, 1]
    replay = preflight(
        {CoverageCell(cap, day, "X", 1)},
        SourceSpec(source, manifest=result.manifest),
        persist_manifest=False,
    )
    assert not replay.gaps
    assert replay.manifest["demand"][0]["interval"] == 1


def test_daily_and_minute_capabilities_do_not_cross_hit_cache_or_read(tmp_path):
    from datetime import date
    from hashlib import sha256

    from joseph_dal.batch import _BatchSource
    from joseph_dal.coverage import CoverageCell
    from joseph_dal.preflight import _preflight
    from joseph_dal.row_provider import RowProviderSpec
    from joseph_dal.row_registration import register_row_provider
    from joseph_dal.streaming import open_stream

    day = date(2024, 1, 2)
    daily_calls: list[str] = []
    minute_calls: list[int | None] = []

    def daily_fetch(cells):
        daily_calls.append("fetch")
        return [
            {
                "day": day.isoformat(),
                "symbol": "EX.A",
                "close": 1.0,
                "known_at": "2024-01-02T00:00:00Z",
            }
        ]

    def minute_fetch(cells):
        interval = next(iter(cells)).interval
        minute_calls.append(interval)
        return [
            {
                "day": day.isoformat(),
                "symbol": "EX.A",
                "interval": interval,
                "close": 10.0 + interval,
                "known_at": "2024-01-02T07:00:00+00:00",
            }
        ]

    daily_spec = RowProviderSpec(
        provider_id="fixture",
        capability_id="spot-bar",
        fields=("close",),
        pit_fields=("close",),
        cell_key=lambda row: CoverageCell(
            "spot-bar", date.fromisoformat(row["day"]), row["symbol"]
        ),
        fetch=daily_fetch,
    )
    minute_spec = RowProviderSpec(
        provider_id="fixture",
        capability_id="spot-bar-minute",
        fields=("close",),
        pit_fields=("close",),
        cell_key=lambda row: CoverageCell(
            "spot-bar-minute",
            date.fromisoformat(row["day"]),
            row["symbol"],
            row["interval"],
        ),
        fetch=minute_fetch,
        supported_intervals=(1, 5),
    )
    daily_reg = register_row_provider(daily_spec, registry=default_registry())
    minute_reg = register_row_provider(minute_spec, registry=default_registry())
    cache = tmp_path / ("provider-" + sha256(b"fixture").hexdigest())
    cache.mkdir()
    daily_source = _BatchSource(
        daily_reg, daily_reg.capabilities["spot-bar"], "local_first", tmp_path, cache
    )
    minute_source = _BatchSource(
        minute_reg,
        minute_reg.capabilities["spot-bar-minute"],
        "local_first",
        tmp_path,
        cache,
    )
    daily_cell = CoverageCell("spot-bar", day, "EX.A")
    minute_five = CoverageCell("spot-bar-minute", day, "EX.A", 5)
    minute_one = CoverageCell("spot-bar-minute", day, "EX.A", 1)

    daily_result = _preflight({daily_cell}, daily_source, cache_dir=cache, persist_manifest=False)
    assert not daily_result.gaps
    assert daily_calls == ["fetch"]
    assert open_stream(daily_result.revisions, "spot-bar").next()["close"] == 1.0

    minute_result = _preflight(
        {minute_five}, minute_source, cache_dir=cache, persist_manifest=False
    )
    assert not minute_result.gaps
    assert minute_calls == [5]
    assert open_stream(minute_result.revisions, "spot-bar-minute").next()["close"] == 15.0

    daily_cached = _preflight({daily_cell}, daily_source, cache_dir=cache, persist_manifest=False)
    assert not daily_cached.gaps
    assert daily_calls == ["fetch"]
    assert minute_calls == [5]

    one_result = _preflight({minute_one}, minute_source, cache_dir=cache, persist_manifest=False)
    assert not one_result.gaps
    assert minute_calls == [5, 1]
    assert open_stream(one_result.revisions, "spot-bar-minute").next()["close"] == 11.0
    assert daily_calls == ["fetch"]


def test_minute_provider_declaration_requires_supported_intervals():
    from datetime import date

    import pytest

    from joseph_dal.coverage import CoverageCell
    from joseph_dal.row_provider import RowProviderError, RowProviderSpec
    from joseph_dal.row_registration import register_row_provider

    for cap in ("future-bar-minute", "spot-bar-minute"):
        spec = RowProviderSpec(
            provider_id="fixture",
            capability_id=cap,
            fields=("close",),
            pit_fields=("close",),
            cell_key=lambda row, cap=cap: CoverageCell(
                cap, date.fromisoformat(row["day"]), row["symbol"], row["interval"]
            ),
            fetch=lambda cells: [],
        )
        with pytest.raises(RowProviderError, match="requires supported intervals"):
            register_row_provider(spec, registry=default_registry())
    with pytest.raises(RowProviderError, match="non-minute capability"):
        register_row_provider(
            RowProviderSpec(
                provider_id="fixture",
                capability_id="spot-bar",
                fields=("close",),
                pit_fields=("close",),
                cell_key=lambda row: CoverageCell(
                    "spot-bar", date.fromisoformat(row["day"]), row["symbol"]
                ),
                fetch=lambda cells: [],
                supported_intervals=(1,),
            ),
            registry=default_registry(),
        )


@pytest.mark.parametrize(
    ("old", "target"),
    [("contract-bars-5m", "future-bar-minute"), ("index-bars-5m", "spot-bar-minute")],
)
def test_retired_minute_ids_cannot_register_new_providers(old, target):
    from datetime import date

    import pytest

    from joseph_dal.coverage import CoverageCell
    from joseph_dal.row_provider import RowProviderError, RowProviderSpec
    from joseph_dal.row_registration import register_row_provider

    spec = RowProviderSpec(
        provider_id="fixture",
        capability_id=old,
        fields=("close",),
        pit_fields=("close",),
        cell_key=lambda row: CoverageCell("spot-bar-minute", date(2024, 1, 2), "X", 5),
        fetch=lambda cells: [],
        supported_intervals=(5,),
    )
    with pytest.raises(RowProviderError, match=f"retired capability.*{target}"):
        register_row_provider(spec, registry=default_registry())


def test_interval_validation():
    from datetime import date

    import pytest

    from joseph_dal.coverage import CoverageCell
    from joseph_dal.ingest import parse_cells

    day = date(2024, 1, 2)
    for cap in ("future-bar-minute", "spot-bar-minute"):
        for invalid in (None, True, 0, -1, 1.5):
            with pytest.raises(ValueError, match="interval"):
                CoverageCell(cap, day, "X", invalid)
    with pytest.raises(ValueError, match="interval"):
        CoverageCell("spot-bar", day, "X", 5)
    assert CoverageCell("index-bar-minute", day, "X", 5).interval == 5
    with pytest.raises(ValueError, match="interval"):
        CoverageCell("index-bar-minute", day, "X")
    for cap in ("future-bar-minute", "spot-bar-minute"):
        assert (
            next(
                iter(parse_cells(cap, '[{"day":"2024-01-02","symbol":"X","interval":5}]'))
            ).interval
            == 5
        )
    with pytest.raises(ValueError, match="interval"):
        parse_cells("spot-bar", '[{"day":"2024-01-02","symbol":"X","interval":5}]')
    with pytest.raises(ValueError, match="interval"):
        parse_cells("spot-bar-minute", '[{"day":"2024-01-02","symbol":"X"}]')


def test_historical_custom_data_replay_preserves_receipt(tmp_path):
    import hashlib
    import json

    from joseph_api import RevisionFile, RevisionRecord

    from joseph_dal.function_source import replay_local

    identity = "local-" + "0" * 64
    data = json.dumps([{"symbol": "X", "day": "2024-01-02", "value": {"x": 1}}]).encode()
    root = tmp_path / "old"
    root.mkdir()
    (root / "rows.json").write_bytes(data)
    files = (
        RevisionFile(path="rows.json", size=len(data), digest=hashlib.sha256(data).hexdigest()),
    )
    record = RevisionRecord(
        capability_id="local-daily",
        schema_version="local-daily-v1",
        source=identity,
        revision_id="old",
        content_digest=RevisionRecord.compute_content_digest(
            "local-daily", "local-daily-v1", identity, files
        ),
        files=files,
    )
    (root / "receipt.json").write_text(record.to_json())
    cell = {"capability_id": "local-daily", "day": "2024-01-02", "symbol": "X"}
    manifest = {
        "status": "success",
        "source": identity,
        "capability_id": "local-daily",
        "schema_version": "local-daily-v1",
        "demand": [cell],
        "revisions": [{"root": str(root), "record": json.loads(record.to_json()), "scope": [cell]}],
    }
    result = replay_local(manifest)
    assert result.rows == ({"symbol": "X", "day": "2024-01-02", "value": {"x": 1}},)
    assert result.manifest["revisions"][0]["record"] == json.loads(record.to_json())


def test_installed_support_only_lists_discovered_declarations():
    from datetime import date

    from joseph_dal.coverage import CoverageCell
    from joseph_dal.row_provider import RowProviderSpec
    from joseph_dal.row_registration import register_row_provider
    from joseph_dal.schemas import installed_support

    def spec(provider_id, capability_id, intervals):
        return RowProviderSpec(
            provider_id=provider_id,
            capability_id=capability_id,
            fields=("close",),
            pit_fields=("close",),
            cell_key=lambda row: CoverageCell(
                capability_id, date(2024, 1, 2), "X", row["interval"]
            ),
            fetch=lambda cells: [],
            supported_intervals=intervals,
        )

    future = register_row_provider(
        spec("fixture", "future-bar-minute", (1, 5)), registry=default_registry()
    )
    spot = register_row_provider(
        spec("spot-fixture", "spot-bar-minute", (1,)), registry=default_registry()
    )
    directory = installed_support({"fixture": future, "spot-fixture": spot})
    assert directory["future-bar-minute"] == [{"provider": "fixture", "intervals": [1, 5]}]
    assert directory["spot-bar-minute"] == [{"provider": "spot-fixture", "intervals": [1]}]
    assert "index-bar-minute" not in directory


def test_minute_memory_identity_and_demand_include_interval():
    from datetime import UTC, date, datetime

    from joseph_dal.coverage import CoverageCell
    from joseph_dal.memory_batch import admit_memory
    from joseph_dal.protocols import CapabilityDeclaration

    day = date(2024, 1, 2)
    declaration = CapabilityDeclaration(
        capability_id="spot-bar-minute",
        schema_version="1",
        source="fixture",
        history_mode="by_date",
    )

    class Source:
        provider_id = "fixture"
        availability = "assumed_session_close"

        def __init__(self):
            self.declaration = declaration

        def rows(self, demand):
            for cell in demand:
                yield cell, datetime(2024, 1, 2, tzinfo=UTC), {"close": 1.0}

    five = admit_memory(frozenset({CoverageCell("spot-bar-minute", day, "EX.A", 5)}), Source())
    one = admit_memory(frozenset({CoverageCell("spot-bar-minute", day, "EX.A", 1)}), Source())
    assert five.manifest["demand"][0]["interval"] == 5
    assert one.manifest["demand"][0]["interval"] == 1
    assert five.revisions[0].record.revision_id != one.revisions[0].record.revision_id


def test_historical_catalog_pin_is_usable_by_universe(tmp_path):
    import hashlib
    from datetime import UTC, date, datetime

    from joseph_api import RevisionFile, RevisionRecord

    from joseph_dal.batch import _BatchSource
    from joseph_dal.coverage import CatalogCompleteness, Coverage, CoverageCell
    from joseph_dal.legacy_adapter import LegacyAdapter, register_legacy_adapter
    from joseph_dal.preflight import SourceSpec, preflight
    from joseph_dal.universe_filter import admitted_catalog

    root = tmp_path / "catalog"
    root.mkdir()
    data = b"catalog"
    (root / "data").write_bytes(data)
    files = (RevisionFile(path="data", size=len(data), digest=hashlib.sha256(data).hexdigest()),)
    record = RevisionRecord(
        capability_id="contract-catalog",
        schema_version="1",
        source="source",
        revision_id="old",
        content_digest=RevisionRecord.compute_content_digest(
            "contract-catalog", "1", "source", files
        ),
        files=files,
    )
    (root / "receipt.json").write_text(record.to_json())
    day = date(2024, 1, 2)
    stamp = datetime(2024, 1, 2, tzinfo=UTC)
    old_cell = CoverageCell("contract-catalog", day, "CFFEX.IF")
    cell = CoverageCell("future-contract-catalog", day, "CFFEX.IF")

    def coverage(revision):
        return Coverage(
            "source",
            "1",
            frozenset({old_cell}),
            True,
            True,
            (CatalogCompleteness(old_cell, record.revision_id, record.content_digest, stamp),),
        )

    adapter = LegacyAdapter(
        "catalog",
        "fixture",
        "source",
        "1",
        "contract-catalog",
        coverage,
        lambda revision, cells: [(old_cell, stamp, {"symbol": "CFFEX.IF1"})],
    )
    reg = register_legacy_adapter(adapter)
    source = _BatchSource(
        reg, reg.capabilities[cell.capability_id], "strict_local", tmp_path, tmp_path
    )
    result = preflight(
        {cell},
        SourceSpec(source, revisions=(root,)),
        expected_record=record,
        persist_manifest=False,
    )
    rows, identities = admitted_catalog(result, cell, stamp)
    assert rows == [{"symbol": "CFFEX.IF1"}]
    assert '"capability_id":"contract-catalog"' in identities[0]
    assert result.revisions[0].revision.record == record


def test_host_rejects_retired_id_before_activation(monkeypatch):
    from joseph_dal.exceptions import ProviderDiscoveryError
    from joseph_dal.host import discover_providers
    from joseph_dal.protocols import CapabilityDeclaration

    class Provider:
        capabilities = (
            CapabilityDeclaration(
                capability_id="daily_bars",
                schema_version="1",
                source="fixture",
                history_mode="by_date",
            ),
        )

        def __init__(self):
            raise AssertionError("must not activate")

    class Entry:
        name = "fixture"

        def load(self):
            return Provider

    monkeypatch.setattr("joseph_dal.host._entry_points", lambda group: [Entry()])
    with pytest.raises(ProviderDiscoveryError, match="spot-bar"):
        discover_providers()


def test_historical_partition_empty_proof_is_translated(tmp_path):
    from datetime import date

    from joseph_dal.batch import _BatchSource
    from joseph_dal.coverage import CoverageCell
    from joseph_dal.legacy_adapter import LegacyAdapter, register_legacy_adapter
    from joseph_dal.partitioned import read_partition_manifest
    from joseph_dal.preflight import SourceSpec, preflight
    from joseph_dal.row_provider import RowProviderSpec
    from joseph_dal.row_store import write_rows

    old_cell = CoverageCell("daily_bars", date(2024, 1, 2), "X")
    new_cell = CoverageCell("spot-bar", old_cell.day, old_cell.symbol)
    spec = RowProviderSpec(
        "fixture", "daily_bars", ("close",), ("close",), lambda row: old_cell, lambda cells: []
    )
    root = tmp_path / "old"
    root.mkdir()
    record = write_rows(
        [], spec=spec, schema_version="1", out_dir=root, empty_cells=frozenset({old_cell})
    )
    (root / "receipt.json").write_text(record.to_json())
    adapter = LegacyAdapter(
        "old",
        "fixture",
        "fixture",
        "1",
        "daily_bars",
        lambda rev: read_partition_manifest(rev).coverage,
        lambda rev, cells: (),
        covered_empty=lambda rev: read_partition_manifest(rev).empty_cells,
    )
    reg = register_legacy_adapter(adapter)
    source = _BatchSource(reg, reg.capabilities["spot-bar"], "strict_local", tmp_path, tmp_path)
    result = preflight(
        {new_cell},
        SourceSpec(source, revisions=(root,)),
        expected_record=record,
        persist_manifest=False,
    )
    assert source.covered_empty(result.revisions[0].revision) == frozenset({new_cell})


def test_explicit_interval_historical_index_minute_pin_keeps_identity_and_clock(tmp_path):
    import hashlib
    from datetime import UTC, date, datetime

    from joseph_api import RevisionFile, RevisionRecord

    from joseph_dal.batch import _BatchSource
    from joseph_dal.coverage import Coverage, CoverageCell
    from joseph_dal.legacy_adapter import LegacyAdapter, register_legacy_adapter
    from joseph_dal.preflight import GapError, SourceSpec, preflight
    from joseph_dal.streaming import open_stream

    day = date(2024, 1, 2)
    stamp = datetime(2024, 1, 2, 7, tzinfo=UTC)
    root = tmp_path / "old"
    root.mkdir()
    (root / "data").write_bytes(b"original")
    files = (RevisionFile(path="data", size=8, digest=hashlib.sha256(b"original").hexdigest()),)
    record = RevisionRecord(
        capability_id="index-bar-minute",
        schema_version="1",
        source="fixture",
        revision_id="old",
        files=files,
        content_digest=RevisionRecord.compute_content_digest(
            "index-bar-minute", "1", "fixture", files
        ),
    )
    (root / "receipt.json").write_text(record.to_json())
    old = CoverageCell("index-bar-minute", day, "EX.A", 5)
    row = {"close": 3.0, "known_at": stamp, "bar_timestamp": stamp}
    adapter = LegacyAdapter(
        "prior-minute",
        "fixture",
        "fixture",
        "1",
        "index-bar-minute",
        lambda rev: Coverage("fixture", "1", frozenset({old}), True),
        lambda rev, cells: [(old, stamp, row)] if old in cells else [],
    )
    reg = register_legacy_adapter(adapter)
    source = _BatchSource(
        reg, reg.capabilities["spot-bar-minute"], "strict_local", tmp_path, tmp_path
    )
    demand = CoverageCell("spot-bar-minute", day, "EX.A", 5)
    result = preflight(
        {demand},
        SourceSpec(source, revisions=(root,)),
        expected_record=record,
        persist_manifest=False,
    )
    assert result.revisions[0].revision.record == record
    stream = open_stream(result.revisions, "spot-bar-minute")
    assert stream.peek() == stamp
    assert stream.next() == row
    with pytest.raises(GapError):
        preflight(
            {CoverageCell("spot-bar-minute", day, "EX.A", 1)},
            SourceSpec(source, revisions=(root,)),
            expected_record=record,
            persist_manifest=False,
        )
    with pytest.raises(ValueError, match="retired capability"):
        preflight(
            {old},
            SourceSpec(source, revisions=(root,)),
            expected_record=record,
            persist_manifest=False,
        )


def test_historical_explicit_minute_empty_proof_keeps_interval(tmp_path):
    from datetime import date

    from joseph_dal.batch import _BatchSource
    from joseph_dal.coverage import CoverageCell
    from joseph_dal.legacy_adapter import LegacyAdapter, register_legacy_adapter
    from joseph_dal.partitioned import read_partition_manifest
    from joseph_dal.preflight import GapError, SourceSpec, preflight
    from joseph_dal.row_provider import RowProviderSpec
    from joseph_dal.row_store import write_rows

    old = CoverageCell("index-bar-minute", date(2024, 1, 2), "X", 5)
    cell = CoverageCell("spot-bar-minute", old.day, old.symbol, 5)
    spec = RowProviderSpec(
        "fixture",
        "index-bar-minute",
        ("close",),
        ("close",),
        lambda row: old,
        lambda cells: [],
        supported_intervals=(5,),
    )
    root = tmp_path / "old"
    root.mkdir()
    record = write_rows(
        [], spec=spec, schema_version="1", out_dir=root, empty_cells=frozenset({old})
    )
    (root / "receipt.json").write_text(record.to_json())
    adapter = LegacyAdapter(
        "old",
        "fixture",
        "fixture",
        "1",
        "index-bar-minute",
        lambda rev: read_partition_manifest(rev).coverage,
        lambda rev, cells: (),
        covered_empty=lambda rev: read_partition_manifest(rev).empty_cells,
    )
    reg = register_legacy_adapter(adapter)
    source = _BatchSource(
        reg, reg.capabilities["spot-bar-minute"], "strict_local", tmp_path, tmp_path
    )
    result = preflight(
        {cell},
        SourceSpec(source, revisions=(root,)),
        expected_record=record,
        persist_manifest=False,
    )
    assert source.covered_empty(result.revisions[0].revision) == frozenset({cell})
    with pytest.raises(GapError):
        preflight(
            {CoverageCell("spot-bar-minute", old.day, old.symbol, 1)},
            SourceSpec(source, revisions=(root,)),
            expected_record=record,
            persist_manifest=False,
        )


def test_minute_row_timestamp_uses_explicit_availability_and_rejects_unknown(tmp_path):
    from datetime import UTC, date, datetime

    from joseph_dal.coverage import CoverageCell
    from joseph_dal.row_provider import RowProviderError, RowProviderSpec
    from joseph_dal.row_store import iter_rows, write_rows
    from joseph_dal.verify import admit_receipt_file

    day = date(2024, 1, 2)
    cell = CoverageCell("spot-bar-minute", day, "EX.A", 5)
    spec = RowProviderSpec(
        "fixture",
        "spot-bar-minute",
        ("close", "bar_timestamp"),
        ("close",),
        lambda row: cell,
        lambda cells: [],
        supported_intervals=(5,),
    )
    row = {
        "day": day,
        "symbol": "EX.A",
        "close": 1.0,
        "bar_timestamp": "2024-01-02T10:25:00+08:00",
        "known_at": "2024-01-02T10:30:00+08:00",
    }
    root = tmp_path / "rows"
    root.mkdir()
    record = write_rows([(cell, row)], spec=spec, schema_version="1", out_dir=root)
    (root / "receipt.json").write_text(record.to_json())
    event = list(iter_rows(admit_receipt_file(root, "receipt.json", record), spec=spec))
    assert event[0][1] == datetime(2024, 1, 2, 2, 30, tzinfo=UTC)
    from datetime import timedelta

    from joseph_dal.preflight import SourceSpec, preflight
    from joseph_dal.row_registration import register_row_provider
    from joseph_dal.streaming import open_stream

    provider = register_row_provider(spec, registry=default_registry()).provider
    result = preflight({cell}, SourceSpec(provider, revisions=(root,)), persist_manifest=False)
    before = open_stream(
        result.revisions,
        "spot-bar-minute",
        provider,
        cutoff=event[0][1] - timedelta(microseconds=1),
    )
    assert before.peek() is None
    visible = open_stream(result.revisions, "spot-bar-minute", provider, cutoff=event[0][1])
    assert visible.next()["close"] == 1.0
    for bad in (
        {**row, "timestamp": "2024-01-02T10:29:00+08:00"},
        {**row, "known_at": "2024-01-02T10:30:00"},
        {**row, "known_at": "2024-01-02T10:20:00+08:00"},
    ):
        with pytest.raises(RowProviderError, match="availability"):
            write_rows([(cell, bad)], spec=spec, schema_version="1", out_dir=tmp_path / "invalid")
    with pytest.raises(RowProviderError, match="availability"):
        missing = {key: value for key, value in row.items() if key != "known_at"}
        write_rows([(cell, missing)], spec=spec, schema_version="1", out_dir=tmp_path / "missing")
