from __future__ import annotations

from contextlib import closing
from copy import deepcopy
from datetime import UTC, date, datetime, timedelta

import pytest
from test_export import calendar_provider, make_row_provider, providers_map

from joseph_dal import select_preflight
from joseph_dal.counters import source_counter_scope
from joseph_dal.coverage import CoverageCell
from joseph_dal.export import export_window, read_export
from joseph_dal.file_reader import open_export

CAL_SOURCE = {"trading-calendar": ["fixture-cal"]}


def test_export_stream_preserves_saved_scopes_and_equals_exported_rows(tmp_path):
    bars = make_row_provider("fix-bars", "spot-bar")
    cal = calendar_provider()
    providers = providers_map(bars, cal)
    lake = tmp_path / "lake"
    select_preflight(
        {CoverageCell("spot-bar", date(2024, 1, 2), "AAA")},
        ["fix-bars"],
        providers,
        work_dir=tmp_path / "seed-work",
        cache_dir=lake,
    )
    manifest = export_window(
        "fix-bars",
        "spot-bar",
        start=date(2024, 1, 2),
        end=date(2024, 1, 5),
        symbols=["AAA"],
        providers=providers,
        sources=CAL_SOURCE,
        lake_dir=lake,
    )
    assert len(manifest["chunks"][0]["revisions"]) == 2
    expected = read_export(manifest, providers, work_dir=tmp_path / "expected")

    with source_counter_scope() as sink:
        stream = open_export(manifest, work_dir=tmp_path / "reader")
        actual = []
        stamps = []
        with closing(stream):
            while (stamp := stream.peek()) is not None:
                stamps.append(stamp)
                actual.append(stream.next())

    assert actual == expected
    assert stamps == [datetime(2024, 1, day, tzinfo=UTC) for day in range(2, 6)]
    assert sink.summary()["attempts"] == 0
    assert sink.summary()["live_client_constructions"] == 0


def test_direct_revision_uses_local_provider_id_and_preserves_source(tmp_path):
    bars = make_row_provider("fix-bars", "spot-bar", source_identity="vendor:source")
    cal = calendar_provider()
    providers = providers_map(bars, cal)
    manifest = export_window(
        "fix-bars",
        "spot-bar",
        start=date(2024, 1, 2),
        end=date(2024, 1, 4),
        symbols=["AAA"],
        providers=providers,
        sources=CAL_SOURCE,
        lake_dir=tmp_path / "lake",
    )
    root = manifest["chunks"][0]["revisions"][0]["root"]
    expected = read_export(manifest, providers, work_dir=tmp_path / "expected-direct")

    from joseph_dal.file_reader import open_revision

    stream = open_revision(root, provider_id="reader-alpha", work_dir=tmp_path / "direct")
    actual = []
    with closing(stream):
        while stream.peek() is not None:
            actual.append(stream.next())

    assert actual == expected


def test_loader_orders_by_local_ids_and_preserves_revision_source(tmp_path):
    bars = make_row_provider("fix-bars", "spot-bar", source_identity="vendor:source")
    cal = calendar_provider()
    providers = providers_map(bars, cal)
    manifest = export_window(
        "fix-bars",
        "spot-bar",
        start=date(2024, 1, 2),
        end=date(2024, 1, 3),
        symbols=["AAA"],
        providers=providers,
        sources=CAL_SOURCE,
        lake_dir=tmp_path / "ordered-lake",
    )
    root = manifest["chunks"][0]["revisions"][0]["root"]

    from joseph_dal.file_reader import load_local_readers

    inputs = {"beta": root, "alpha": tmp_path / "ordered-lake" / "export-manifest.json"}
    alphabetical = load_local_readers(inputs)
    configured = load_local_readers(inputs, provider_order=["beta", "alpha"])

    assert list(alphabetical) == ["alpha", "beta"]
    assert list(configured) == ["beta", "alpha"]
    assert alphabetical["alpha"].provider.source == "vendor:source"
    assert alphabetical["alpha"].transports == ("file",)
    assert alphabetical["alpha"].provider.published_only is True


def test_event_scoped_direct_read_requires_and_applies_cutoff(tmp_path):
    from test_corporate_action import CELL, CLOCK, event, spec

    from joseph_dal.file_reader import open_revision
    from joseph_dal.row_registration import register_row_provider
    from joseph_dal.schemas import default_registry

    registration = register_row_provider(
        spec([event("one"), event("two")]), registry=default_registry()
    )
    (root,) = registration.provider().acquire(frozenset({CELL}), target_dir=tmp_path)

    with pytest.raises(ValueError, match="cutoff"):
        open_revision(root, provider_id="corp", work_dir=tmp_path / "without-cutoff")
    stream = open_revision(
        root, provider_id="corp", cutoff=CLOCK, work_dir=tmp_path / "with-cutoff"
    )
    with closing(stream):
        assert [stream.next()["event_id"], stream.next()["event_id"]] == ["one", "two"]
        assert stream.peek() is None


def test_export_with_missing_expected_chunk_is_refused(tmp_path):
    bars = make_row_provider("fix-bars", "spot-bar")
    cal = calendar_provider()
    providers = providers_map(bars, cal)
    manifest = export_window(
        "fix-bars",
        "spot-bar",
        start=date(2024, 1, 31),
        end=date(2024, 2, 1),
        symbols=["AAA"],
        providers=providers,
        sources=CAL_SOURCE,
        lake_dir=tmp_path / "missing-lake",
    )
    assert len(manifest["chunks"]) == 2
    broken = deepcopy(manifest)
    broken["chunks"].pop()

    with pytest.raises(ValueError, match="expected chunks"):
        open_export(broken, work_dir=tmp_path / "missing-reader")


def test_incomplete_empty_and_mixed_identity_exports_are_refused(tmp_path):
    bars = make_row_provider("fix-bars", "spot-bar")
    cal = calendar_provider()
    providers = providers_map(bars, cal)
    manifest = export_window(
        "fix-bars",
        "spot-bar",
        start=date(2024, 1, 31),
        end=date(2024, 2, 1),
        symbols=["AAA"],
        providers=providers,
        sources=CAL_SOURCE,
        lake_dir=tmp_path / "invalid-lake",
    )
    incomplete = deepcopy(manifest)
    incomplete["status"] = "incomplete"
    mixed = deepcopy(manifest)
    mixed["chunks"][1]["source"] = "another-source"

    with pytest.raises(ValueError, match="complete"):
        open_export(incomplete)
    with pytest.raises(ValueError, match="nonempty"):
        open_export({"status": "complete", "chunks": []})
    with pytest.raises(ValueError, match="one revision identity"):
        open_export(mixed)


def test_invalid_provider_orders_are_refused_before_reading_inputs():
    from joseph_dal.file_reader import load_local_readers

    for order in (["alpha", "alpha"], ["beta"], []):
        with pytest.raises(ValueError, match="every reader exactly once"):
            load_local_readers({"alpha": "not-a-real-file"}, provider_order=order)


def test_local_reader_acquisition_always_refuses(tmp_path):
    bars = make_row_provider("fix-bars", "spot-bar")
    cal = calendar_provider()
    providers = providers_map(bars, cal)
    manifest = export_window(
        "fix-bars",
        "spot-bar",
        start=date(2024, 1, 2),
        end=date(2024, 1, 3),
        symbols=["AAA"],
        providers=providers,
        sources=CAL_SOURCE,
        lake_dir=tmp_path / "refuse-lake",
    )

    from joseph_dal.file_reader import load_local_readers

    registration = load_local_readers({"reader": manifest})["reader"]
    with source_counter_scope() as sink, pytest.raises(PermissionError, match="cannot acquire"):
        list(registration.provider().acquire(frozenset(), target_dir=tmp_path / "acquire"))
    assert sink.summary()["attempts"] == 0
    assert sink.summary()["live_client_constructions"] == 0


def test_direct_revision_with_unsupported_schema_is_refused(tmp_path):
    from joseph_dal.file_reader import open_revision
    from joseph_dal.publish import publish_revision
    from joseph_dal.row_store import write_rows

    handle = make_row_provider("fix-bars", "spot-bar")
    spec = handle.registration.provider.row_spec
    cell = CoverageCell("spot-bar", date(2024, 1, 2), "AAA")
    row = {"day": "2024-01-02", "symbol": "AAA", "close": 12.0, "amount": 100.0}

    class UnsupportedSchema:
        def export(self, capability, window, out_dir):
            return write_rows([(cell, row)], spec=spec, schema_version="999", out_dir=out_dir)

    root = tmp_path / "unsupported"
    publish_revision(UnsupportedSchema(), "spot-bar", None, root, receipt_name="receipt.json")
    with pytest.raises(ValueError, match="unsupported revision schema"):
        open_revision(root, provider_id="reader")


def test_export_stream_orders_cached_later_revision_before_newer_gap_revision(tmp_path):
    bars = make_row_provider("fix-bars", "spot-bar")
    cal = calendar_provider()
    providers = providers_map(bars, cal)
    lake = tmp_path / "out-of-order-lake"
    select_preflight(
        {CoverageCell("spot-bar", date(2024, 1, 5), "AAA")},
        ["fix-bars"],
        providers,
        work_dir=tmp_path / "late-seed",
        cache_dir=lake,
    )
    manifest = export_window(
        "fix-bars",
        "spot-bar",
        start=date(2024, 1, 2),
        end=date(2024, 1, 5),
        symbols=["AAA"],
        providers=providers,
        sources=CAL_SOURCE,
        lake_dir=lake,
    )
    assert len(manifest["chunks"][0]["revisions"]) == 2
    expected = read_export(manifest, providers, work_dir=tmp_path / "ordered-expected")

    stream = open_export(manifest, work_dir=tmp_path / "ordered-reader")
    actual = []
    stamps = []
    with closing(stream):
        while (stamp := stream.peek()) is not None:
            stamps.append(stamp)
            actual.append(stream.next())

    assert actual == expected
    assert stamps == [datetime(2024, 1, day, tzinfo=UTC) for day in range(2, 6)]


def _single_day_export(tmp_path):
    bars = make_row_provider("fix-bars", "spot-bar")
    cal = calendar_provider()
    providers = providers_map(bars, cal)
    return export_window(
        "fix-bars",
        "spot-bar",
        start=date(2024, 1, 2),
        end=date(2024, 1, 2),
        symbols=["AAA"],
        providers=providers,
        sources=CAL_SOURCE,
        lake_dir=tmp_path / "duplicate-lake",
    )


def test_duplicate_chunk_window_is_refused_before_stream_construction(tmp_path):
    manifest = _single_day_export(tmp_path)
    manifest["chunks"].append(deepcopy(manifest["chunks"][0]))
    manifest["expected_chunks"].append(deepcopy(manifest["expected_chunks"][0]))

    with pytest.raises(ValueError, match="duplicate export chunk window"):
        open_export(manifest)


def test_overlapping_chunk_demand_is_refused_before_stream_construction(tmp_path):
    manifest = _single_day_export(tmp_path)
    duplicate = deepcopy(manifest["chunks"][0])
    duplicate["window"] = {"start": "2024-01-03", "end": "2024-01-03"}
    manifest["chunks"].append(duplicate)
    manifest["expected_chunks"].append({"start": "2024-01-03", "end": "2024-01-03"})

    with pytest.raises(ValueError, match="duplicate export demand cell"):
        open_export(manifest)


def test_superseded_scopes_with_catalog_binding_merge_by_event_time(tmp_path):
    from test_field_gap_review_regressions import _spot_registration

    days = [date(2024, 1, 2), date(2024, 1, 3), date(2024, 1, 4)]
    symbols = ("AAA", "BBB")
    base_stamp = datetime(2024, 1, 2, 9, 30, tzinfo=UTC)
    cells = [CoverageCell("spot-bar", day, symbol) for day in days for symbol in symbols]
    gap_cells = {
        CoverageCell("spot-bar", days[1], "AAA"),
        CoverageCell("spot-bar", days[2], "AAA"),
    }
    calls = []

    def fetch(requested):
        calls.append(frozenset(requested))
        rows = []
        for cell in sorted(requested, key=lambda c: (c.day, c.symbol or "")):
            stamp = base_stamp + timedelta(days=(cell.day - days[0]).days)
            row = {
                "day": cell.day.isoformat(),
                "symbol": cell.symbol,
                "timestamp": stamp,
                "known_at": stamp,
                "open": 10.0,
                "high": 11.0,
                "low": 9.0,
                "close": 10.5,
                "volume": 5.0,
            }
            if len(calls) == 1 and cell in gap_cells:
                row["close"] = None
                row["missing"] = ["close"]
            rows.append(row)
        return rows

    registration = _spot_registration("reader-supersession", fetch)
    cold = select_preflight(
        cells,
        [registration.provider_id],
        {registration.provider_id: registration},
        work_dir=tmp_path / "supersession-work",
        cache_dir=tmp_path / "supersession-cache",
    )[1]
    assert cold.manifest["status"] == "success"
    assert cold.manifest["superseded_revisions"]
    window = {"start": "2024-01-02", "end": "2024-01-04"}
    manifest = {
        "status": "complete",
        "provider": registration.provider_id,
        "capability": "spot-bar",
        "expected_chunks": [window],
        "chunks": [{**cold.manifest, "window": window}],
        "catalog_binding": {
            "catalog": {
                "capability_id": "future-contract-catalog",
                "demand": [],
                "revisions": [],
            },
            "binding": {
                "products": ["AAA", "BBB"],
                "day_counts": {day.isoformat(): 2 for day in days},
                "product_day_counts": [],
            },
        },
    }

    from joseph_dal.contract_binding import current_contract_binding

    assert current_contract_binding() is None
    stream = open_export(manifest, work_dir=tmp_path / "supersession-reader")
    rows = []
    stamps = []
    with closing(stream):
        while (stamp := stream.peek()) is not None:
            stamps.append(stamp)
            rows.append(stream.next())

    assert len(rows) == 6
    assert {(str(row["day"]), row["symbol"]) for row in rows} == {
        (day.isoformat(), symbol) for day in days for symbol in symbols
    }
    assert all(not row.get("missing") for row in rows)
    assert stamps == sorted(stamps)
    assert current_contract_binding() is None
