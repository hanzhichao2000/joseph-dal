from datetime import UTC, date, datetime, timedelta, timezone
from pathlib import Path
from time import perf_counter

import pytest

from joseph_dal.coverage import CoverageCell
from joseph_dal.partitioned import iter_partitioned_rows, read_partition_manifest
from joseph_dal.publish import publish_revision
from joseph_dal.row_provider import (
    CapabilitySchema,
    RowProviderError,
    RowProviderSpec,
    SchemaRegistry,
)
from joseph_dal.row_store import (
    coverage_from_manifest,
    iter_rows,
    select_partitions,
    write_rows,
)
from joseph_dal.verify import admit_receipt_file

SCHEMA = CapabilitySchema(
    capability_id="spot-bar",
    schema_version="1",
    fields=("close", "amount"),
    pit_fields=("close",),
)


def spec():
    return RowProviderSpec(
        provider_id="fixture",
        capability_id="spot-bar",
        fields=("close", "amount"),
        pit_fields=("close",),
        cell_key=lambda row: CoverageCell(
            "spot-bar", date.fromisoformat(row["day"]), row["symbol"]
        ),
        fetch=lambda cells: (),
    )


def months():
    for year in range(2010, 2022):
        for month in range(1, 13):
            yield date(year, month, 15)


def pairs():
    result = []
    for symbol in ("AAA", "BBB"):
        for index, day in enumerate(months()):
            cell = CoverageCell("spot-bar", day, symbol)
            row = {
                "day": day.isoformat(),
                "symbol": symbol,
                "close": float(index + 1),
                "amount": float((index + 1) * 10),
                "known_at": None,
            }
            result.append((cell, row))
    return result


class Export:
    def __init__(self, entries):
        self.entries = entries

    def export(self, capability, window, out_dir):
        return write_rows(self.entries, spec=spec(), schema_version="1", out_dir=out_dir)


def published(tmp_path: Path):
    record = publish_revision(
        Export(pairs()), "spot-bar", None, tmp_path / "revision", receipt_name="receipt.json"
    )
    return admit_receipt_file(tmp_path / "revision", "receipt.json", record)


def test_layout_is_readable_by_the_existing_partition_parser(tmp_path):
    revision = published(tmp_path)
    manifest = read_partition_manifest(revision)
    assert len(manifest.partitions) == 144
    coverage = coverage_from_manifest(manifest, spec=spec(), schema_version="1")
    assert len(coverage.cells) == 288
    assert coverage.source == "fixture"


def test_window_read_touches_only_overlapping_partitions(tmp_path):
    revision = published(tmp_path)
    manifest = read_partition_manifest(revision)
    window = {
        CoverageCell("spot-bar", day, symbol)
        for symbol in ("AAA", "BBB")
        for day in months()
        if day.year == 2015
    }
    selected = select_partitions(manifest, frozenset(window))
    assert len(selected) == 12
    assert {part.start.year for part in selected} == {2015}

    scoped = list(iter_rows(revision, spec=spec(), cells=frozenset(window)))
    full = [entry for entry in iter_rows(revision, spec=spec()) if entry[0] in window]
    assert len(scoped) == 24
    assert sorted(scoped, key=lambda e: (e[0].day, e[0].symbol)) == sorted(
        full, key=lambda e: (e[0].day, e[0].symbol)
    )


def test_default_stamp_is_the_day_start(tmp_path):
    revision = published(tmp_path)
    cell = CoverageCell("spot-bar", date(2015, 3, 15), "AAA")
    ((seen, stamp, row),) = list(iter_rows(revision, spec=spec(), cells=frozenset({cell})))
    assert seen == cell
    assert stamp == datetime(2015, 3, 15, 0, 0, tzinfo=UTC)
    assert row["close"] > 0


def test_registry_still_validates_the_spec_used_for_storage():
    registry = SchemaRegistry()
    registry.register(SCHEMA)
    assert registry.validate(spec()).provider_id == "fixture"


def test_existing_partition_reader_decodes_written_rows(tmp_path):
    revision = published(tmp_path)
    cell = CoverageCell("spot-bar", date(2015, 3, 15), "AAA")
    ((seen, stamp, payload),) = iter_partitioned_rows(
        revision, cells=frozenset({cell}), columns=("close",)
    )
    assert seen == cell
    assert stamp == datetime(2015, 3, 15, tzinfo=UTC)
    assert payload == {"close": 63.0}


def test_253_session_read_opens_only_overlapping_months(tmp_path, monkeypatch, capsys):
    days = []
    day = date(2010, 1, 1)
    while day < date(2022, 1, 1):
        if day.weekday() < 5:
            days.append(day)
        day += timedelta(days=1)
    entries = [
        (
            CoverageCell("spot-bar", day, symbol),
            {
                "close": float(i),
                "amount": None if i % 7 == 0 else float(i * 10),
                "missing": ["amount"] if i % 7 == 0 else [],
                "scope_marker": f"scope:{day.isoformat()}",
            },
        )
        for i, day in enumerate(days)
        for symbol in ("AAA", "BBB")
    ]
    empty_cells = frozenset(CoverageCell("spot-bar", day, "EMPTY") for day in days[::7])

    class EmptyExport:
        def export(self, capability, window, out_dir):
            return write_rows(
                entries, spec=spec(), schema_version="1", out_dir=out_dir, empty_cells=empty_cells
            )

    record = publish_revision(
        EmptyExport(), "spot-bar", None, tmp_path / "revision", receipt_name="receipt.json"
    )
    revision = admit_receipt_file(tmp_path / "revision", "receipt.json", record)
    manifest = read_partition_manifest(revision)
    chosen = days[1300:1553]
    assert len(chosen) == 253
    cells = frozenset(
        CoverageCell("spot-bar", day, symbol) for day in chosen for symbol in ("AAA", "BBB")
    )
    cells |= frozenset(cell for cell in empty_cells if cell.day in chosen)
    assert any(cell.day in chosen for cell in empty_cells)
    assert any(cell.day not in chosen for cell in empty_cells)
    expected_paths = {part.path for part in manifest.partitions if part.cells & cells}
    opened = []
    verified = []
    verify_file = revision.verify_file

    def record_verify(path):
        if path.startswith("partitions/"):
            verified.append(path)
        return verify_file(path)

    monkeypatch.setattr(revision, "verify_file", record_verify)
    original = revision.open_verified

    def record_open(path):
        if path.startswith("partitions/"):
            opened.append(path)
        return original(path)

    monkeypatch.setattr(revision, "open_verified", record_open)
    from joseph_dal import row_store

    decoded_markers = []
    unpack = row_store._unpack

    def track_unpack(value):
        if (
            isinstance(value, list)
            and len(value) == 2
            and value[0] == "scalar"
            and isinstance(value[1], str)
            and value[1].startswith("scope:")
        ):
            decoded_markers.append(value[1])
        return unpack(value)

    monkeypatch.setattr(row_store, "_unpack", track_unpack)
    decoded_diagnostics = []
    loads = row_store.json.loads

    def track_loads(value, *args, **kwargs):
        if isinstance(value, str) and value in ("[]", '["amount"]'):
            decoded_diagnostics.append(value)
        return loads(value, *args, **kwargs)

    monkeypatch.setattr(row_store.json, "loads", track_loads)
    assert "row-metadata.json" not in {file.path for file in record.files}
    assert "missing.json" not in {file.path for file in record.files}
    started = perf_counter()
    scoped = list(iter_rows(revision, spec=spec(), cells=cells))
    assert set(decoded_markers) == {f"scope:{day.isoformat()}" for day in chosen}
    assert len(decoded_diagnostics) == 506
    assert set(verified) <= expected_paths
    assert any(row.get("missing") == ["amount"] for _, _, row in scoped)
    scoped_seconds = perf_counter() - started
    assert set(opened) == expected_paths
    assert len(opened) == len(expected_paths) < len(manifest.partitions)
    started = perf_counter()
    full = list(iter_rows(revision, spec=spec()))
    full_seconds = perf_counter() - started
    assert scoped == [entry for entry in full if entry[0] in cells]
    assert len(scoped) == 506
    print(
        f"12-year rows={len(full)}, months={len(manifest.partitions)}, scoped_sessions=253, scoped_months={len(expected_paths)}, scoped_seconds={scoped_seconds:.3f}, full_seconds={full_seconds:.3f}"
    )


def test_uncovered_cell_does_not_open_same_month_partition(tmp_path, monkeypatch):
    revision = published(tmp_path)
    opened = []
    original = revision.open_verified

    def record_open(path):
        if path.startswith("partitions/"):
            opened.append(path)
        return original(path)

    monkeypatch.setattr(revision, "open_verified", record_open)
    missing = CoverageCell("spot-bar", date(2015, 3, 16), "AAA")
    assert list(iter_rows(revision, spec=spec(), cells=frozenset({missing}))) == []
    assert opened == []


def test_late_known_at_does_not_reorder_or_break_the_daily_stream(tmp_path):
    first = CoverageCell("spot-bar", date(2024, 1, 2), "AAA")
    second = CoverageCell("spot-bar", date(2024, 1, 3), "AAA")
    entries = [
        (first, {"close": 1.0, "amount": 2.0, "known_at": datetime(2024, 1, 10, tzinfo=UTC)}),
        (second, {"close": 1.0, "amount": 2.0, "known_at": datetime(2024, 1, 4, tzinfo=UTC)}),
    ]
    record = publish_revision(
        Export(entries), "spot-bar", None, tmp_path / "revision", receipt_name="receipt.json"
    )
    revision = admit_receipt_file(tmp_path / "revision", "receipt.json", record)
    events = list(iter_rows(revision, spec=spec()))
    assert [(cell, stamp) for cell, stamp, _ in events] == [
        (first, datetime(2024, 1, 2, tzinfo=UTC)),
        (second, datetime(2024, 1, 3, tzinfo=UTC)),
    ]
    assert events[0][2]["known_at"] == datetime(2024, 1, 10, tzinfo=UTC)

    # Old persisted rows keep their replay order, but cannot prove an earlier cutoff.
    from joseph_dal.row_registration import register_row_provider
    from joseph_dal.streaming import ScopedRevision, open_stream

    registry = SchemaRegistry()
    registry.register(SCHEMA)
    provider = register_row_provider(spec(), registry=registry).provider
    scoped = ScopedRevision(revision, frozenset({first}), provider)
    with pytest.raises(ValueError, match="unavailable"):
        open_stream([scoped], "spot-bar", cutoff=datetime(2024, 1, 5, tzinfo=UTC)).next()
    visible = open_stream([scoped], "spot-bar", cutoff=datetime(2024, 1, 10, tzinfo=UTC))
    assert visible.next()["close"] == 1.0


def test_row_missing_a_declared_field_is_refused(tmp_path):
    entries = pairs()
    cell, row = entries[0]
    entries[0] = (cell, {k: v for k, v in row.items() if k != "amount"})
    with pytest.raises(RowProviderError, match="amount"):
        write_rows(entries, spec=spec(), schema_version="1", out_dir=tmp_path / "r")


def test_arrow_type_failure_is_a_row_provider_error_with_context(tmp_path):
    entries = pairs()
    cell, row = entries[0]
    entries[0] = (cell, {**row, "close": "not-a-number"})
    with pytest.raises(RowProviderError, match=r"fixture.*close|close.*fixture") as caught:
        write_rows(entries, spec=spec(), schema_version="1", out_dir=tmp_path / "r")
    assert "2010-01" in str(caught.value)


def test_decoded_row_timestamp_is_the_utc_iso_of_the_stream_stamp(tmp_path):
    plus8 = timezone(timedelta(hours=8))
    day = date(2026, 10, 12)
    base = {"day": day.isoformat(), "close": 1.0, "amount": 2.0}
    rows = {
        "AAA": {
            **base,
            "symbol": "AAA",
            "timestamp": datetime(2026, 10, 12, 9, 35, tzinfo=plus8),
            "known_at": datetime(2026, 10, 12, 9, 30, tzinfo=plus8),
            "field_known_at": {"close": datetime(2026, 10, 12, 9, 31, tzinfo=plus8)},
        },
        "BBB": {**base, "symbol": "BBB", "timestamp": "2026-10-12T09:35:00+08:00"},
        "CCC": {**base, "symbol": "CCC", "timestamp": "2026-10-12T01:35:00+00:00"},
        "DDD": {**base, "symbol": "DDD"},
    }
    entries = [(CoverageCell("spot-bar", day, symbol), row) for symbol, row in rows.items()]
    record = publish_revision(
        Export(entries), "spot-bar", None, tmp_path / "revision", receipt_name="receipt.json"
    )
    revision = admit_receipt_file(tmp_path / "revision", "receipt.json", record)
    decoded = {cell.symbol: (stamp, row) for cell, stamp, row in iter_rows(revision, spec=spec())}
    expected = "2026-10-12T01:35:00+00:00"
    for symbol in ("AAA", "BBB", "CCC"):
        stamp, row = decoded[symbol]
        assert row["timestamp"] == expected == stamp.isoformat()
    assert "timestamp" not in decoded["DDD"][1]
    assert decoded["AAA"][1]["known_at"] == rows["AAA"]["known_at"]
    assert decoded["AAA"][1]["field_known_at"] == rows["AAA"]["field_known_at"]
    assert decoded["AAA"][1]["known_at"].utcoffset() == timedelta(hours=8)


class _ForeignClock(datetime):
    nanosecond = 789


@pytest.mark.parametrize("field", ["timestamp", "known_at", "close", "metadata", "completeness"])
def test_row_store_refuses_unrecognized_clock_subclasses(tmp_path, field):
    cell, row = pairs()[0]
    clock = _ForeignClock(2010, 1, 15, microsecond=123456, tzinfo=UTC)
    completeness = None
    if field == "completeness":
        completeness = {cell: clock}
    else:
        row[field] = clock
    with pytest.raises(RowProviderError, match="clock"):
        write_rows(
            [(cell, row)],
            spec=spec(),
            schema_version="1",
            out_dir=tmp_path,
            completeness=completeness,
        )


def test_exact_payload_and_microsecond_partition_round_trip(tmp_path):
    from joseph_dal.row_store import _unpack

    exact = pytest.importorskip("joseph_api.clock").EpochNanosecond
    clock = datetime(2010, 1, 15, microsecond=123456, tzinfo=UTC)
    ns = exact.from_datetime(clock).epoch_ns
    cell, row = pairs()[0]
    row.update(timestamp=clock, known_at=clock, close=exact(ns + 1), metadata=[exact(ns + 2)])
    root = tmp_path / "revision"
    record = publish_revision(
        Export([(cell, row)]), "spot-bar", None, root, receipt_name="receipt.json"
    )
    revision = admit_receipt_file(root, "receipt.json", record)
    ((_, stamp, stored),) = iter_rows(revision, spec=spec())
    assert stamp == stored["known_at"] == clock
    assert stored["close"].epoch_ns == ns + 1
    assert stored["metadata"][0].epoch_ns == ns + 2
    assert _unpack(["utc-epoch-nanosecond-v1", ns + 1]) == stored["close"]
    assert _unpack(["utc-epoch-nanosecond-decimal-v1", str(ns + 2)]) == stored["metadata"][0]
    for name in ("timestamp", "known_at"):
        with pytest.raises(RowProviderError, match="microsecond"):
            write_rows(
                [(cell, row | {name: exact(ns)})], spec=spec(), schema_version="1", out_dir=tmp_path
            )
