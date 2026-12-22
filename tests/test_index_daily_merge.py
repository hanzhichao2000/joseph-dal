import hashlib
from datetime import UTC, date, datetime, timedelta

import pytest
from joseph_api import RevisionFile, RevisionRecord

from joseph_dal.batch import _BatchSource
from joseph_dal.coverage import Coverage, CoverageCell
from joseph_dal.legacy_adapter import LegacyAdapter, _index_daily_row, register_legacy_adapter
from joseph_dal.preflight import GapError, SourceSpec, preflight
from joseph_dal.row_provider import RowProviderSpec
from joseph_dal.schemas import default_registry
from joseph_dal.streaming import open_stream

DAY = date(2024, 1, 2)
STAMP = datetime(2024, 1, 2, 10, tzinfo=UTC)


def test_schema_optional_index_clocks_preserve_spot_v1():
    registry = default_registry()
    schema = registry.for_capability("spot-bar")
    assert schema.pit_fields == ("close", "adj_close", "amount")
    assert set(schema.optional_pit_fields) == {"open", "high", "low", "volume"}
    spec = RowProviderSpec(
        "fixture",
        "spot-bar",
        ("open", "volume"),
        ("open", "volume"),
        lambda row: CoverageCell("spot-bar", DAY, "SSE.000001"),
        lambda cells: [],
    )
    assert registry.validate(spec) == spec
    assert len(registry.schemas()) == 14
    assert (
        "index-constituents" in registry
        and "future-bar" in registry
        and "index-bar" not in registry
    )


@pytest.mark.parametrize("old", ["index_bars", "index-bar"])
def test_index_pin_keeps_identity_and_clocks(tmp_path, old):
    data = b"original"
    (tmp_path / "data").write_bytes(data)
    files = (RevisionFile(path="data", size=len(data), digest=hashlib.sha256(data).hexdigest()),)
    record = RevisionRecord(
        capability_id=old,
        schema_version="1",
        source="fixture",
        revision_id="v",
        content_digest=RevisionRecord.compute_content_digest(old, "1", "fixture", files),
        files=files,
    )
    (tmp_path / "receipt.json").write_text(record.to_json())
    old_cell = CoverageCell(old, DAY, "SSE.000001")
    old_row = {
        "open": 1.0,
        "close": 2.0,
        "known_at": STAMP,
        "availability": {"open": STAMP - timedelta(hours=1)},
    }
    adapter = LegacyAdapter(
        "old",
        "fixture",
        "fixture",
        "1",
        old,
        lambda rev: Coverage("fixture", "1", frozenset({old_cell}), True),
        lambda rev, cells: [(old_cell, STAMP, old_row)] if old_cell in cells else (),
    )
    reg = register_legacy_adapter(adapter)
    source = _BatchSource(reg, reg.capabilities["spot-bar"], "strict_local", tmp_path, tmp_path)
    demand = CoverageCell("spot-bar", DAY, "SSE.000001")
    spec = SourceSpec(source, revisions=(tmp_path,))
    result = preflight({demand}, spec, expected_record=record, persist_manifest=False)
    assert result.revisions[0].revision.record == record
    row = open_stream(result.revisions, "spot-bar").next()
    assert row["asset_type"] == "INDEX" and row["tradable"] is False
    assert row["availability"] == {"open": STAMP - timedelta(hours=1), "close": STAMP}
    assert not {"adj_close", "volume", "amount"} & row.keys()
    assert (
        open_stream(result.revisions, "spot-bar", cutoff=STAMP - timedelta(seconds=1)).peek()
        is None
    )
    for symbol in ("SZSE.000001", "000001", "000001.SH"):
        with pytest.raises(GapError):
            preflight(
                {CoverageCell("spot-bar", DAY, symbol)},
                spec,
                expected_record=record,
                persist_manifest=False,
            )


@pytest.mark.parametrize(
    "row",
    [
        {"close": 1, "known_at": STAMP, "asset_type": "ETF"},
        {"close": 1, "known_at": STAMP, "tradable": True},
        {"close": 1},
        {"close": 1, "known_at": STAMP, "availability": {"close": None}},
        {"close": 1, "known_at": STAMP, "availability": {"close": STAMP + timedelta(seconds=1)}},
        {
            "close": 1,
            "known_at": STAMP,
            "availability": {"close": STAMP},
            "field_known_at": {"close": STAMP - timedelta(seconds=1)},
        },
    ],
)
def test_index_invalid_identity_or_clock_rejected(row):
    with pytest.raises(ValueError):
        _index_daily_row(row, STAMP)


def test_optional_clocks_cannot_emit_native_row_early():
    from joseph_dal.row_registration import _fetch

    cell = CoverageCell("spot-bar", DAY, "SSE.000001")
    spec = RowProviderSpec(
        "fixture",
        "spot-bar",
        ("open",),
        ("open",),
        lambda row: cell,
        lambda cells: [{"open": 1.0, "timestamp": STAMP, "known_at": STAMP + timedelta(seconds=1)}],
    )
    with pytest.raises(ValueError, match="unavailable"):
        _fetch(
            spec,
            frozenset({cell}),
            optional_pit_fields=("open",),
            schema_fields=default_registry().for_capability("spot-bar").fields,
        )


def test_optional_clocks_survive_native_published_revision(tmp_path):
    from joseph_dal.row_registration import register_row_provider

    cell = CoverageCell("spot-bar", DAY, "SSE.000001")
    earlier = STAMP - timedelta(hours=1)
    spec = RowProviderSpec(
        "fixture",
        "spot-bar",
        ("open",),
        ("open",),
        lambda row: cell,
        lambda cells: [{"open": 1.0, "timestamp": STAMP, "known_at": earlier}],
    )
    registration = register_row_provider(spec, registry=default_registry())
    (root,) = registration.provider().acquire(frozenset({cell}), target_dir=tmp_path)
    result = preflight(
        {cell}, SourceSpec(registration.provider, revisions=(root,)), persist_manifest=False
    )
    row = open_stream(result.revisions, "spot-bar", registration.provider).next()
    assert row["open"] == 1.0
    assert row["availability"]["open"] == earlier
    assert (
        open_stream(
            result.revisions, "spot-bar", registration.provider, cutoff=STAMP - timedelta(seconds=1)
        ).peek()
        is None
    )


@pytest.mark.parametrize(
    "changes",
    [
        {"availability": {"open": STAMP, "close": STAMP + timedelta(hours=1)}},
        {
            "availability": {"open": STAMP, "close": STAMP},
            "field_known_at": {"close": STAMP + timedelta(hours=1)},
        },
        {"known_at": STAMP + timedelta(hours=1), "availability": {"open": STAMP, "close": STAMP}},
    ],
)
def test_optional_declaration_checks_all_pit_and_row_clocks(changes):
    from joseph_dal.row_registration import _fetch

    cell = CoverageCell("spot-bar", DAY, "SSE.000001")
    row = {"open": 1.0, "close": 2.0, "timestamp": STAMP, "known_at": STAMP, **changes}
    spec = RowProviderSpec(
        "fixture",
        "spot-bar",
        ("open", "close"),
        ("open", "close"),
        lambda row: cell,
        lambda cells: [row],
    )
    with pytest.raises(ValueError):
        _fetch(
            spec,
            frozenset({cell}),
            optional_pit_fields=("open",),
            schema_fields=default_registry().for_capability("spot-bar").fields,
        )


@pytest.mark.parametrize(
    "changes",
    [
        {"tradable": True},
        {"amount": 10, "availability": {"open": STAMP, "amount": STAMP + timedelta(hours=1)}},
        {"close": 10, "known_at": STAMP + timedelta(hours=1), "availability": {"close": STAMP}},
    ],
)
def test_native_index_cannot_bypass_identity_or_clocks(changes):
    from joseph_dal.row_registration import _fetch

    cell = CoverageCell("spot-bar", DAY, "SSE.000001")
    row = {"asset_type": "INDEX", "open": 1, "timestamp": STAMP, "known_at": STAMP, **changes}
    fields = tuple(
        name for name in ("asset_type", "open", "amount", "close", "tradable") if name in row
    )
    spec = RowProviderSpec(
        "fixture", "spot-bar", fields, ("open",), lambda row: cell, lambda cells: [row]
    )
    with pytest.raises(ValueError):
        _fetch(
            spec,
            frozenset({cell}),
            optional_pit_fields=("open",),
            schema_fields=default_registry().for_capability("spot-bar").fields,
        )


def test_legacy_index_rejects_uncontracted_adjusted_close():
    with pytest.raises(ValueError, match="outside its contract"):
        _index_daily_row(
            {
                "close": 1,
                "adj_close": 2,
                "known_at": STAMP,
                "availability": {"adj_close": STAMP + timedelta(hours=1)},
            },
            STAMP,
        )


@pytest.mark.parametrize(
    "undeclared",
    ["high", "low", "close", "adj_close", "volume", "amount", "dividend", "split", "payment"],
)
def test_index_rejects_undeclared_schema_fields_in_storage_and_memory(tmp_path, undeclared):
    from joseph_dal.memory_batch import admit_memory
    from joseph_dal.row_registration import RowMemorySource, register_row_provider

    cell = CoverageCell("spot-bar", DAY, "SSE.000001")
    row = {
        "open": 1.0,
        "asset_type": "INDEX",
        "tradable": False,
        "timestamp": STAMP,
        "known_at": STAMP,
        undeclared: 2.0,
        "availability": {"open": STAMP, undeclared: STAMP + timedelta(hours=1)},
    }
    spec = RowProviderSpec(
        "fixture",
        "spot-bar",
        ("open", "asset_type"),
        ("open",),
        lambda row: cell,
        lambda cells: [row],
    )
    registration = register_row_provider(spec, registry=default_registry())
    provider = registration.provider
    with pytest.raises(ValueError, match="undeclared fields"):
        list(provider().acquire(frozenset({cell}), target_dir=tmp_path))
    memory = RowMemorySource(
        spec,
        registration.capabilities["spot-bar"],
        provider.row_conditional_fields,
        provider.row_covered_empty,
        provider.row_optional_pit_fields,
        provider.row_schema_fields,
    )
    with pytest.raises(ValueError, match="undeclared fields"):
        admit_memory({cell}, memory)


def test_index_declared_fields_and_metadata_survive_real_storage_and_memory(tmp_path):
    from joseph_dal.memory_batch import admit_memory
    from joseph_dal.row_registration import RowMemorySource, register_row_provider

    cell = CoverageCell("spot-bar", DAY, "SSE.000001")
    row = {
        "open": 1.0,
        "asset_type": "INDEX",
        "tradable": False,
        "timestamp": STAMP,
        "known_at": STAMP,
        "source_evidence": "verified",
    }
    spec = RowProviderSpec(
        "fixture",
        "spot-bar",
        ("open", "asset_type"),
        ("open",),
        lambda row: cell,
        lambda cells: [row],
    )
    registration = register_row_provider(spec, registry=default_registry())
    provider = registration.provider
    (root,) = provider().acquire(frozenset({cell}), target_dir=tmp_path)
    result = preflight({cell}, SourceSpec(provider, revisions=(root,)), persist_manifest=False)
    actual = open_stream(result.revisions, "spot-bar", provider, cutoff=STAMP).next()
    assert actual["open"] == 1.0 and actual["asset_type"] == "INDEX"
    assert actual["tradable"] is False and actual["source_evidence"] == "verified"
    memory = RowMemorySource(
        spec,
        registration.capabilities["spot-bar"],
        provider.row_conditional_fields,
        provider.row_covered_empty,
        provider.row_optional_pit_fields,
        provider.row_schema_fields,
    )
    admitted = admit_memory({cell}, memory)
    stored = list(admitted.rows)
    assert stored[0][1]["source_evidence"] == "verified"
    assert stored[0][1]["tradable"] is False


def test_ordinary_spot_extra_schema_field_keeps_existing_behavior(tmp_path):
    from joseph_dal.row_registration import register_row_provider

    cell = CoverageCell("spot-bar", DAY, "SSE.000001")
    row = {
        "open": 1.0,
        "asset_type": "ETF",
        "timestamp": STAMP,
        "known_at": STAMP,
        "close": 2.0,
        "source_evidence": "verified",
    }
    spec = RowProviderSpec(
        "fixture",
        "spot-bar",
        ("open", "asset_type"),
        ("open",),
        lambda row: cell,
        lambda cells: [row],
    )
    provider = register_row_provider(spec, registry=default_registry()).provider
    (root,) = provider().acquire(frozenset({cell}), target_dir=tmp_path)
    result = preflight({cell}, SourceSpec(provider, revisions=(root,)), persist_manifest=False)
    actual = open_stream(result.revisions, "spot-bar", provider, cutoff=STAMP).next()
    assert actual["close"] == 2.0 and actual["source_evidence"] == "verified"
