"""Column-wise snapshot validation against the row-wise reference path."""

from __future__ import annotations

import time
from datetime import UTC, date, datetime, timedelta
from zoneinfo import ZoneInfo

import pytest
from test_export import calendar_provider, make_row_provider, providers_map

from joseph_dal import row_store, vector_validate
from joseph_dal.coverage import CoverageCell
from joseph_dal.export import export_window
from joseph_dal.lake_snapshot import (
    Cutover,
    LakeExport,
    _clear_identity_cache,
    _clear_snapshot_pure_cache,
    _snapshot_inputs,
    publish_snapshot,
)

CAP = "spot-bar-minute"
DAY = date(2025, 1, 2)
FETCH = datetime(2025, 1, 1, 23, 0, tzinfo=UTC)
ZONE = "Asia/Shanghai"
OPEN = "09:30"
INTERVAL = 5
SYMBOLS = ("AAA", "BBB")
SHANGHAI = ZoneInfo(ZONE)


def bar_minute(hour: int, minute: int) -> datetime:
    return datetime(2025, 1, 2, hour, minute, tzinfo=SHANGHAI).astimezone(UTC)


def bar_stamp(hour: int, minute: int) -> str:
    return datetime(2025, 1, 2, hour, minute, tzinfo=SHANGHAI).isoformat()


def valid_rows() -> list[dict[str, object]]:
    rows = []
    for symbol in SYMBOLS:
        for minute in (35, 40):
            stamp = bar_minute(9, minute)
            rows.append(
                {
                    "day": DAY,
                    "symbol": symbol,
                    "interval": INTERVAL,
                    "close": 10.0 + minute,
                    "known_at": stamp.isoformat(),
                    "timestamp": stamp.isoformat(),
                    "bar_timestamp": bar_stamp(9, minute),
                }
            )
    return rows


def valid_stamps() -> list[datetime]:
    return [bar_minute(9, minute) for _ in SYMBOLS for minute in (35, 40)]


def scope_cells() -> dict[CoverageCell, tuple[str, datetime]]:
    return {
        CoverageCell(CAP, DAY, symbol, INTERVAL): ("rid-" + symbol, FETCH) for symbol in SYMBOLS
    }


@pytest.fixture(autouse=True)
def isolated_process_cache(monkeypatch):
    monkeypatch.delenv("JOSEPH_DAL_ROW_VALIDATE", raising=False)
    _clear_snapshot_pure_cache()
    _clear_identity_cache()
    yield
    _clear_snapshot_pure_cache()
    _clear_identity_cache()


def minute_snapshot(root):
    def fetch(cells):
        rows = []
        for cell in sorted(cells, key=lambda c: (c.day, c.symbol or "")):
            for minute in (35, 40):
                stamp = bar_minute(9, minute)
                rows.append(
                    {
                        "day": cell.day.isoformat() if cell.day else "",
                        "symbol": cell.symbol or "",
                        "interval": INTERVAL,
                        "close": 10.0 + minute,
                        "known_at": stamp.isoformat(),
                        "timestamp": stamp.isoformat(),
                        "bar_timestamp": bar_stamp(9, minute),
                    }
                )
        return rows

    bars = make_row_provider("early", CAP, fetch=fetch)
    doc = export_window(
        "early",
        CAP,
        start=DAY,
        end=DAY,
        symbols=list(SYMBOLS),
        interval=INTERVAL,
        providers=providers_map(calendar_provider(), bars),
        sources={"trading-calendar": ["fixture-cal"]},
        lake_dir=root / "export",
    )
    rid = doc["chunks"][0]["revisions"][0]["record"]["revision_id"]
    batch_input = LakeExport(doc, {rid: FETCH}, ZONE, "fraction", "v1", "identity", OPEN)
    demand = [CoverageCell(CAP, DAY, symbol, INTERVAL) for symbol in SYMBOLS]
    pin = publish_snapshot(
        root,
        [batch_input],
        demand,
        cutover=Cutover("test", CAP, INTERVAL, DAY, "early", "late"),
        parent=None,
    )
    return pin, demand


def poison_decode(monkeypatch, mutate):
    original = row_store._decode_rows

    def wrapped(*args, **kwargs):
        for cell, stamp, row in original(*args, **kwargs):
            mutate(cell, stamp, row)
            yield cell, stamp, row

    monkeypatch.setattr(row_store, "_decode_rows", wrapped)


def poison_first_minute_row(monkeypatch, mutate_row):
    def mutate(cell, stamp, row):
        if row.get("symbol") == "AAA" and "09:35" in str(row.get("bar_timestamp")):
            mutate_row(row)

    poison_decode(monkeypatch, mutate)


def snap_read(monkeypatch, root, pin, demand, *, row_validate):
    """Verify the full scope through the fused hook, the vector hot path."""
    _clear_snapshot_pure_cache()
    _clear_identity_cache()
    if row_validate:
        monkeypatch.setenv("JOSEPH_DAL_ROW_VALIDATE", "1")
    else:
        monkeypatch.delenv("JOSEPH_DAL_ROW_VALIDATE", raising=False)
    return _snapshot_inputs(root, pin, demand, scope_only=True)


VALID_POISONS = ("utc_offset_grid", "cutoff_known_at")


@pytest.mark.parametrize(
    ("name", "mutate"),
    [
        ("off_grid", lambda row: row.update(bar_timestamp=bar_stamp(9, 36))),
        ("naive_bar", lambda row: row.update(bar_timestamp="2025-01-02T09:40:00")),
        ("empty_bar", lambda row: row.update(bar_timestamp="")),
        ("malformed_bar", lambda row: row.update(bar_timestamp="not-a-time")),
        ("late_bar", lambda row: row.update(bar_timestamp=bar_stamp(18, 0))),
        ("opening_bar", lambda row: row.update(bar_timestamp=bar_stamp(9, 30))),
        ("utc_offset_grid", None),
        ("cross_day_utc_grid", None),
        ("cross_day_utc_off_grid", None),
        ("before_open", lambda row: row.update(bar_timestamp=bar_stamp(9, 0))),
        ("missing_known_at", lambda row: row.update(known_at=None)),
        ("naive_known_at", lambda row: row.update(known_at="2025-01-02T09:00:00")),
        ("malformed_known_at", lambda row: row.update(known_at="not-a-time")),
        ("cutoff_known_at", None),
        ("assumed_basis", lambda row: row.update(availability_basis="assumed")),
        ("provenance_conflict", lambda row: row.update(data_provider="other")),
        ("provenance_none", lambda row: row.update(data_provider=None)),
        ("outside_scope", lambda row: row.update(symbol="ZZZ")),
    ],
)
def test_row_and_vector_paths_agree(tmp_path, monkeypatch, name, mutate):
    pin, demand = minute_snapshot(tmp_path)

    def poison(row):
        if name == "utc_offset_grid":
            stamp = "2025-01-02T01:35:00Z"
            row["bar_timestamp"] = stamp
            row["timestamp"] = stamp
            row["known_at"] = stamp
        elif name == "cross_day_utc_grid":
            # 17:35Z on the previous UTC day is 01:35 local, before the open.
            stamp = "2025-01-01T17:35:00Z"
            row["bar_timestamp"] = stamp
            row["timestamp"] = stamp
            row["known_at"] = stamp
        elif name == "cross_day_utc_off_grid":
            stamp = "2025-01-01T17:36:00Z"
            row["bar_timestamp"] = stamp
            row["timestamp"] = stamp
        elif name == "cutoff_known_at":
            row["known_at"] = FETCH.isoformat()
        else:
            assert mutate is not None
            mutate(row)

    poison_first_minute_row(monkeypatch, poison)
    if name in VALID_POISONS:
        row_rows = snap_read(monkeypatch, tmp_path, pin, demand, row_validate=True)
        vector_rows = snap_read(monkeypatch, tmp_path, pin, demand, row_validate=False)
        assert vector_rows == row_rows
        return
    with pytest.raises(ValueError) as row_error:
        snap_read(monkeypatch, tmp_path, pin, demand, row_validate=True)
    with pytest.raises(ValueError) as vector_error:
        snap_read(monkeypatch, tmp_path, pin, demand, row_validate=False)
    assert str(vector_error.value) == str(row_error.value)


def bad_poisons() -> list[dict[str, object]]:
    return [
        {},
        {"bar_timestamp": bar_stamp(9, 36)},
        {"bar_timestamp": "2025-01-02T09:40:00"},
        {"bar_timestamp": ""},
        {"bar_timestamp": "not-a-time"},
        {"_stamp": bar_minute(9, 35), "bar_timestamp": bar_stamp(18, 0)},
        {"bar_timestamp": bar_stamp(9, 30)},
        {"bar_timestamp": bar_stamp(9, 0)},
        {"known_at": None},
        {"known_at": "2025-01-02T09:00:00"},
        {"known_at": "not-a-time"},
        {"availability_basis": "assumed"},
        {"data_provider": "other"},
        {"data_provider": None},
        {"symbol": "ZZZ"},
    ]


# bad_poisons()[0] is an unpoisoned control and the trailing subject row is
# valid, so only indices 1..14 must be rejected by both paths.
BAD_POISONS = [False, *([True] * 14), False]


def test_vector_validate_matches_row_validate():
    poisons = bad_poisons()
    rows = []
    stamps = []
    for index, poison in enumerate(poisons):
        row = dict(valid_rows()[index % len(valid_rows())])
        stamp = poison.pop("_stamp", None) or bar_minute(9, (35, 40)[index % 2])
        row.update(poison)
        rows.append(row)
        stamps.append(stamp)
    rows.append(dict(valid_rows()[0], subject=""))
    stamps.append(bar_minute(9, 35))

    reference = vector_validate.make_scope(CAP, scope_cells(), "early", ZONE, OPEN, INTERVAL, False)
    row_wise_bad = set()
    for index, (stamp, row) in enumerate(zip(stamps, rows, strict=True)):
        try:
            reference.check(stamp, dict(row))
        except ValueError:
            row_wise_bad.add(index)
    expected_bad = {index for index, poison in enumerate(BAD_POISONS) if poison}
    assert row_wise_bad == expected_bad

    batch_scope = vector_validate.make_scope(
        CAP, scope_cells(), "early", ZONE, OPEN, INTERVAL, False, events=stamps
    )
    mask = vector_validate.validate_batch(batch_scope, vector_validate.row_table(rows))
    assert mask.null_count == 0
    assert len(mask) == len(rows)
    vector_bad = {index for index, ok in enumerate(mask.to_pylist()) if not ok}
    assert vector_bad == row_wise_bad


def test_vector_error_message_identical():
    reference = vector_validate.make_scope(CAP, scope_cells(), "early", ZONE, OPEN, INTERVAL, False)
    for poison in bad_poisons()[1:]:
        stamp = poison.pop("_stamp", None) or bar_minute(9, 35)
        row = dict(valid_rows()[0])
        row.update(poison)
        table = vector_validate.row_table([row])
        batch_scope = vector_validate.make_scope(
            CAP, scope_cells(), "early", ZONE, OPEN, INTERVAL, False, events=[stamp]
        )
        mask = vector_validate.validate_batch(batch_scope, table)
        assert mask.to_pylist() == [False]
        try:
            reference.check(stamp, dict(row))
            raise AssertionError("poisoned row passed the row-wise reference")
        except ValueError as exc:
            expected = str(exc)
        issue = vector_validate.first_invalid(table, mask)
        assert issue is not None
        assert str(issue) == expected


def test_vector_empty_and_single_row():
    cells = {CoverageCell(CAP, DAY, "AAA", INTERVAL): ("rid", FETCH)}
    stamp = bar_minute(9, 35)
    empty_scope = vector_validate.make_scope(
        CAP, cells, "early", ZONE, OPEN, INTERVAL, False, events=[]
    )
    empty_table = vector_validate.row_table([])
    empty_mask = vector_validate.validate_batch(empty_scope, empty_table)
    assert len(empty_mask) == 0
    assert vector_validate.first_invalid(empty_table, empty_mask) is None

    good = valid_rows()[0]
    single_scope = vector_validate.make_scope(
        CAP, cells, "early", ZONE, OPEN, INTERVAL, False, events=[stamp]
    )
    single_mask = vector_validate.validate_batch(single_scope, vector_validate.row_table([good]))
    assert single_mask.to_pylist() == [True]

    off_grid = dict(good, bar_timestamp=bar_stamp(9, 41))
    off_grid_scope = vector_validate.make_scope(
        CAP, cells, "early", ZONE, OPEN, INTERVAL, False, events=[bar_minute(9, 45)]
    )
    off_grid_mask = vector_validate.validate_batch(
        off_grid_scope, vector_validate.row_table([off_grid])
    )
    assert off_grid_mask.to_pylist() == [False]
    issue = vector_validate.first_invalid(vector_validate.row_table([off_grid]), off_grid_mask)
    assert issue is not None
    assert str(issue) == "ambiguous minute opening observation"

    all_bad = [off_grid, dict(good, known_at=None)]
    all_bad_scope = vector_validate.make_scope(
        CAP,
        cells,
        "early",
        ZONE,
        OPEN,
        INTERVAL,
        False,
        events=[bar_minute(9, 45), bar_minute(9, 45)],
    )
    all_bad_mask = vector_validate.validate_batch(all_bad_scope, vector_validate.row_table(all_bad))
    assert all_bad_mask.to_pylist() == [False, False]
    first = vector_validate.first_invalid(vector_validate.row_table(all_bad), all_bad_mask)
    assert first is not None
    assert str(first) == "ambiguous minute opening observation"


def test_row_validate_switch(tmp_path, monkeypatch):
    pin, demand = minute_snapshot(tmp_path)
    vector_rows = snap_read(monkeypatch, tmp_path, pin, demand, row_validate=False)

    def refuse(*args, **kwargs):
        raise AssertionError("vector path must not run under JOSEPH_DAL_ROW_VALIDATE")

    monkeypatch.setattr(vector_validate, "validate_batch", refuse)
    monkeypatch.setattr(vector_validate, "row_table", refuse)
    monkeypatch.setenv("JOSEPH_DAL_ROW_VALIDATE", "1")
    assert vector_validate.row_validate_requested()
    assert not vector_validate.vector_ready()
    assert snap_read(monkeypatch, tmp_path, pin, demand, row_validate=True) == vector_rows

    monkeypatch.delenv("JOSEPH_DAL_ROW_VALIDATE", raising=False)
    assert vector_validate.vector_ready()
    # The identity memo, pure cache and cross-process verification cache all
    # short-circuit a warm read before any decoding. Drain them so the read
    # really reaches the fused vector hook and its refuse sentinel.
    monkeypatch.setenv("JOSEPH_DAL_VERIFY_CACHE", str(tmp_path / "vector-switch-cache"))
    _clear_snapshot_pure_cache()
    _clear_identity_cache()
    # The host wraps the sentinel AssertionError while decoding, the snapshot
    # reader wraps that again, so only the exception class name survives.
    with pytest.raises(ValueError, match=r"failed revision decoding \(AssertionError\)"):
        snap_read(monkeypatch, tmp_path, pin, demand, row_validate=False)


@pytest.mark.parametrize("subject", [123, 1.5, b"123"])
def test_vector_refuses_non_string_identity_columns(subject):
    # A text coercion would match these rows against the string scope cell
    # that the row-wise raw-value comparison rejects, so the vector path
    # must fail the batch loudly instead of casting.
    cells = {CoverageCell(CAP, DAY, "123", INTERVAL): ("rid-123", FETCH)}
    stamp = bar_minute(9, 35)
    row = dict(valid_rows()[0], symbol="123", subject=subject)
    scope = vector_validate.make_scope(
        CAP, cells, "early", ZONE, OPEN, INTERVAL, False, events=[stamp]
    )
    table = vector_validate.row_table([row])
    with pytest.raises(ValueError, match=r"subject column must be string"):
        vector_validate.validate_batch(scope, table)


def test_sample_replay_surfaces_reverse_divergence():
    cells = {CoverageCell(CAP, DAY, "AAA", INTERVAL): ("rid-AAA", FETCH)}
    stamp = bar_minute(9, 35)
    scope = vector_validate.make_scope(
        CAP, cells, "early", ZONE, OPEN, INTERVAL, False, events=[stamp]
    )
    vector_validate.sample_replay(scope, vector_validate.row_table([valid_rows()[0]]))
    rejected = vector_validate.row_table([dict(valid_rows()[0], known_at=None)])
    with pytest.raises(AssertionError, match="row-wise path rejects"):
        vector_validate.sample_replay(scope, rejected)


def test_vector_batch_is_ten_times_faster():
    pyarrow = pytest.importorskip("pyarrow")
    import pyarrow.compute as pc

    days = [DAY - timedelta(days=offset) for offset in range(3)]
    symbols = [f"S{index:03d}" for index in range(8)]
    cells = {
        CoverageCell(CAP, day, symbol, INTERVAL): (f"rid-{symbol}-{day.day}", FETCH)
        for day in days
        for symbol in symbols
    }
    wall = [bar_minute(9, minute) for minute in (35, 40)]
    total = 1_000_000
    rows = []
    stamps = []
    for index in range(total):
        stamp = wall[index % 2]
        rows.append(
            {
                "day": days[(index // 8) % 3],
                "symbol": symbols[index % 8],
                "interval": INTERVAL,
                "close": 10.0,
                "known_at": stamp.isoformat() if index % 3 else FETCH.isoformat(),
                "timestamp": stamp.isoformat(),
                "bar_timestamp": stamp.isoformat(),
            }
        )
        stamps.append(stamp)

    reference = vector_validate.make_scope(CAP, cells, "early", ZONE, OPEN, INTERVAL, False)
    row_seconds = None
    for _ in range(2):
        started = time.perf_counter()
        for stamp, row in zip(stamps, rows, strict=True):
            reference.check(stamp, row)
        elapsed = time.perf_counter() - started
        row_seconds = elapsed if row_seconds is None else min(row_seconds, elapsed)

    table = vector_validate.row_table(rows)
    batch_scope = vector_validate.make_scope(
        CAP, cells, "early", ZONE, OPEN, INTERVAL, False, events=stamps
    )
    vector_seconds = None
    for _ in range(2):
        started = time.perf_counter()
        mask = vector_validate.validate_batch(batch_scope, table)
        elapsed = time.perf_counter() - started
        assert mask.null_count == 0
        assert pc.all(mask).as_py() is True
        vector_seconds = elapsed if vector_seconds is None else min(vector_seconds, elapsed)

    print(f"\nrow-wise {row_seconds:.3f}s vs vector {vector_seconds:.3f}s for {total} rows")
    assert vector_seconds * 10 <= row_seconds
    assert pyarrow is not None
