"""One-minute diagnostics use synthetic, post-admission evidence only."""

from copy import deepcopy
from datetime import UTC, date, datetime, timedelta, timezone

import pytest

from joseph_dal._minute_quality import Evidence, diagnose, summarize

DAY = date(2025, 1, 2)
ZONE = timezone(timedelta(hours=8))
SYMBOLS = ("AA01", "BB01", "CC01", "DD01")
PRICE, LOTS = "unadjusted_points", "single_sided_lots"


def ends(hour, minute, count):
    t = datetime(2025, 1, 2, hour, minute, tzinfo=ZONE)
    return [t + timedelta(minutes=i) for i in range(count)]


def fixture(grid=None):
    grid = grid or ends(14, 4, 5)
    daily = [
        {"day": DAY, "symbol": s, "close": 100 + i, "volume": 2} for i, s in enumerate(SYMBOLS)
    ]
    rows = [
        dict(
            r,
            instrument=r["symbol"],
            interval=1,
            bar_timestamp=t.astimezone(UTC).isoformat(),
            known_at=grid[-1] + timedelta(hours=1),
            volume=2 if j == 0 else 0,
        )
        for j, t in enumerate(grid)
        for r in daily
    ]
    return rows, {
        "day": DAY,
        "contracts": SYMBOLS,
        "grid": grid,
        "minutes": Evidence("m1", PRICE, LOTS),
        "min_minutes": 3,
        "daily": Evidence("d1", PRICE, LOTS),
        "daily_rows": daily,
        "calendar_pin": "session-v1",
        "day_grid": grid,
    }


def test_complete_grid_and_distinct_flat_prices_one_warning():
    rows, args = fixture(ends(14, 4, 57))
    original = deepcopy((rows, args))
    result = diagnose(reversed(rows), **args)
    assert (rows, args) == original
    assert not result["gaps"]
    (warning,) = result["warnings"]
    assert warning["code"] == "synchronous_zero_volume_flat_close"
    assert warning["minutes"] == 56
    assert warning["start"] == "2025-01-02T14:05:00+08:00"
    assert warning["end"] == "2025-01-02T15:00:00+08:00"
    assert warning["previous"] == "2025-01-02T14:04:00+08:00"
    assert set(warning["last_positive"].values()) == {warning["previous"]}
    assert warning["closes"] == dict(zip(SYMBOLS, range(100, 104)))
    assert diagnose(rows, **dict(args, min_minutes=57))["warnings"] == []


@pytest.mark.parametrize("case", ["single", "thin", "changing", "short", "lunch"])
def test_legal_quiet_minutes_do_not_join(case):
    grid = ends(11, 28, 3) + ends(13, 1, 2) if case == "lunch" else ends(14, 4, 5)
    rows, args = fixture(grid)
    for j, r in enumerate(rows):
        if case == "single":
            r["volume"] = int(r["symbol"] != SYMBOLS[0])
        elif case == "thin":
            r["volume"] = int(j // 4 % 4 == j % 4)
        elif case == "changing":
            if r["symbol"] == SYMBOLS[0]:
                r["close"] += j
        elif case == "short" and j == 12:
            r["volume"] = 1
    assert not diagnose(rows, **dict(args, daily_rows=[]))["warnings"]


@pytest.mark.parametrize(
    "fault",
    [
        "gap",
        "duplicate",
        "null",
        "nan",
        "bool",
        "wrong_day",
        "wrong_stamp",
        "wrong_interval",
        "wrong_leg",
    ],
)
def test_unusable_cell_splits_run_and_invalidates_volume(fault):
    rows, args = fixture(ends(14, 4, 8))
    bad = rows[12]
    if fault == "gap":
        rows.pop(12)
    elif fault == "duplicate":
        rows.extend([dict(bad, volume=9), dict(bad)])
    else:
        bad.update(
            {
                "null": {"close": None},
                "nan": {"volume": float("nan")},
                "bool": {"volume": False},
                "wrong_day": {"day": date(2024, 1, 2)},
                "wrong_stamp": {"bar_timestamp": "2025-01-02T14:07:00"},
                "wrong_interval": {"interval": 5},
                "wrong_leg": {"instrument": "OTHER"},
            }[fault]
        )
    args["daily_rows"][0]["volume"] = 200
    result = diagnose(rows, **args)
    (warning,) = result["warnings"]
    assert warning["minutes"] == 4 and warning["start"] == args["grid"][4].isoformat()
    assert set(warning["last_positive"].values()) == {None}
    assert {"missing_or_invalid_minutes", "incomplete_day"} <= {g["reason"] for g in result["gaps"]}


def test_daily_comparisons_are_independent_of_stall_and_each_other():
    rows, args = fixture()
    args["min_minutes"] = 5
    args["daily_rows"][0].update(close=130, volume=4)
    args["daily_rows"][1].update(settle=999)
    result = diagnose(rows, **args)
    assert not result["gaps"]
    assert [
        (w["symbol"], w["field"], w["minute_value"], w["daily_value"]) for w in result["warnings"]
    ] == [(SYMBOLS[0], "close", 100, 130), (SYMBOLS[0], "volume", 2, 4)]
    for override in (
        {"day_grid": ends(9, 31, 2) + args["grid"]},
        {"daily": Evidence("d1", PRICE, None)},
        {"minutes": Evidence("m1", PRICE, "native")},
        {"daily": Evidence("d1", PRICE, "double_sided_lots")},
    ):
        report = diagnose(rows, **dict(args, **override))
        assert [w["field"] for w in report["warnings"]] == ["close"]
        assert {g["field"] for g in report["gaps"]} == {"volume"}
    report = diagnose(rows, **dict(args, minutes=Evidence("m1", None, LOTS)))
    assert [w["field"] for w in report["warnings"]] == ["volume"]


def test_missing_or_ambiguous_daily_evidence_does_not_hide_stall():
    rows, args = fixture()
    daily = args["daily_rows"]
    daily[0]["day"] = DAY - timedelta(days=1)
    daily.append(dict(daily[1], volume=10))
    daily[2]["close"] = None
    daily[3]["symbol"] = "OTHER"
    result = diagnose(rows, **args)
    assert len(result["warnings"]) == 1 and len(result["gaps"]) == 4
    assert {g["symbol"] for g in result["gaps"]} == set(SYMBOLS)
    assert (
        diagnose(rows, **dict(args, minutes=Evidence(None)))["gaps"][0]["reason"]
        == "missing_minute_pin"
    )


def test_scope_and_end_of_run_limits():
    rows, args = fixture()
    for override in (
        {"contracts": [SYMBOLS[0]] * 4},
        {"min_minutes": 0},
        {"grid": [args["grid"][0]] * 2},
        {"grid": [args["grid"][0].replace(tzinfo=None)]},
    ):
        assert diagnose(rows, **dict(args, **override))["gaps"] == [{"reason": "invalid_scope"}]
    first = diagnose(rows, **args)
    repeat = diagnose(reversed(rows), **args)
    different = diagnose(rows, **dict(args, minutes=Evidence("m2", PRICE, LOTS)))
    clean = diagnose(rows, **dict(args, min_minutes=6))
    assert summarize([clean, first, repeat, different], limit=1) == {
        "clean_reports": 1,
        "warnings": 1,
        "omitted_warnings": 1,
        "omitted_gaps": 0,
        "gaps": 0,
        "duplicates": 1,
        "omitted": 1,
        "reports": [first],
    }


def test_plateau_at_window_start_counts_first_observation_but_does_not_invent_history():
    rows, args = fixture(ends(14, 5, 3))
    for row in rows:
        row["volume"] = 0
    args["daily_rows"] = []
    (warning,) = diagnose(rows, **args)["warnings"]
    assert warning["start"] == args["grid"][0].isoformat() and warning["minutes"] == 3
    assert warning["previous"] is None and set(warning["last_positive"].values()) == {None}
    assert not diagnose(rows, **dict(args, min_minutes=4))["warnings"]
    rows[0]["close"] += 1
    assert not diagnose(rows, **args)["warnings"]


def test_partial_grid_cannot_establish_full_volume_or_unproven_close():
    rows, args = fixture(ends(14, 58, 3))
    args["daily_rows"][0].update(close=130, volume=200)
    args["day_grid"] = ends(9, 31, 120) + ends(13, 1, 120)
    result = diagnose(rows, **args)
    assert [w["field"] for w in result["warnings"]] == ["close"]
    assert not result["full_day"]
    for override in ({"calendar_pin": None}, {"day_grid": []}, {"day_grid": ends(13, 1, 3)}):
        report = diagnose(rows, **dict(args, **override))
        assert report["gaps"] and not report["warnings"]
    summary = summarize([result] * 10, limit=0)
    assert not summary["reports"] and summary["omitted"] == summary["omitted_warnings"] == 10


def test_conflicting_minute_providers_and_off_session_grid_are_not_joined():
    rows, args = fixture()
    rows[0]["data_provider"] = "one"
    rows[1]["data_provider"] = "two"
    assert diagnose(rows, **args)["gaps"] == [{"reason": "mixed_minute_providers"}]
    args["day_grid"] = ends(9, 31, 120)
    result = diagnose(rows, **args)
    assert not result["warnings"] and result["gaps"] == [{"reason": "outside_calendar"}]


def test_lunch_restarts_evidence_and_fractional_lots_are_unverified():
    grid = ends(11, 27, 4) + ends(13, 1, 3)
    rows, args = fixture(grid)
    rows[0]["volume"] = 1.5
    report = diagnose(rows, **args)
    first, second = report["warnings"]
    assert first["minutes"] == second["minutes"] == 3
    assert second["previous"] is None and set(second["last_positive"].values()) == {None}
    assert report["gaps"] == [
        {"symbol": SYMBOLS[0], "field": "volume", "reason": "non_integral_lots"}
    ]
