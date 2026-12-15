"""Integration from declared windows to a verified daily cache."""

from datetime import UTC, date, datetime, timedelta

import pytest

import joseph_dal as dal
from joseph_dal import local

START = date(2024, 1, 1)
DAYS = [START + timedelta(days=i) for i in range(150)]
DAYS = [d for d in DAYS if d.weekday() < 5 and d != date(2024, 5, 1)]
END = DAYS[-1]


def at(day, hour):
    return datetime(day.year, day.month, day.day, hour, tzinfo=UTC)


def test_one_preparation_for_distinct_consumer_windows(tmp_path):
    calls = []

    def quotes(symbols, days):
        calls.append((symbols, days))
        return [
            {"symbol": s, "day": d, "close": 10, "other": 99, "known_at": at(d, 16).isoformat()}
            for s in symbols
            for d in days
        ]

    feed = local(quotes)
    price = dal.DailyInput(feed.source, feed.version, ("close",), symbols=("X.A",))
    returns = dal.DailyWindow(price, 2)
    consumers = {
        name: [dal.DailyWindow(returns, n)]
        for name, n in (("short", 20), ("long", 60), ("allocation", 90))
    }
    plan = dal.plan_daily(consumers, sessions=DAYS, cutoffs={END: at(END, 17)})
    missing = dal.prepare_daily(plan, [feed], cache_dir=tmp_path)
    assert not calls and not missing.complete
    assert {entry.status for entry in missing.entries} == {"missing"}
    with pytest.raises(ValueError):
        missing.rows_for("short", END)
    result = dal.prepare_daily(plan, [feed], cache_dir=tmp_path, allow_acquire=True)
    assert len(calls) == 1 and sorted(calls[0][1]) == DAYS[-91:]
    assert result.complete
    for consumer, length in (("short", 21), ("long", 61), ("allocation", 91)):
        rows = result.rows_for(consumer, END)
        assert len(rows) == length
        assert all(x.values == {"close": 10} for x in rows)
    with pytest.raises(KeyError):
        result.rows_for("stranger", END)
    warm = dal.prepare_daily(plan, [feed], cache_dir=tmp_path, allow_acquire=True)
    assert len(calls) == 1
    assert result.entries == warm.entries
    assert len(result.manifests) == 1


def test_cutoff_and_missing_fields_do_not_leak(tmp_path):
    def readings(symbols, days):
        return [
            {
                "symbol": s,
                "day": d,
                "close": 10,
                "known_at": None if s == "B" else at(d, 16).isoformat(),
            }
            for s in symbols
            for d in days
        ]

    feed = local(readings)

    def request(symbol, field):
        return [dal.DailyInput(feed.source, feed.version, (field,), symbols=(symbol,))]

    plan = dal.plan_daily(
        {
            "ok": request("A", "close"),
            "unknown": request("B", "close"),
            "no_field": request("A", "absent"),
        },
        sessions=DAYS,
        cutoffs={END: at(END, 16)},
    )
    result = dal.prepare_daily(plan, [feed], cache_dir=tmp_path, allow_acquire=True)
    assert result.rows_for("ok", END)[0].values == {"close": 10}
    assert {e.status for e in result.entries} == {"covered", "unverified", "missing_field"}
    assert all(not e.values for e in result.entries if e.status != "covered")
    plan = dal.plan_daily(
        {"early": request("A", "close")}, sessions=DAYS, cutoffs={END: at(END, 15)}
    )
    early = dal.prepare_daily(plan, [feed], cache_dir=tmp_path)
    assert early.entries[0].status == "late" and not early.entries[0].values
    with pytest.raises(ValueError):
        early.rows_for("early", END)


def test_check_all_bindings_before_any_acquisition(tmp_path):
    def quotes(symbols, days):
        pytest.fail("invalid bindings must not acquire")

    feed = local(quotes, source="prices", version="v1")
    demands = [dal.DailyInput("prices", v, ("close",), symbols=("X",)) for v in ("v1", "v2")]
    plan = dal.plan_daily({"s": demands}, sessions=DAYS, cutoffs={END: at(END, 17)})
    for sources in ([feed], [feed, feed]):
        with pytest.raises(ValueError, match="binding"):
            dal.prepare_daily(plan, sources, cache_dir=tmp_path, allow_acquire=True)


def test_overlapping_demands_are_unique_and_rechecked_per_decision(tmp_path):
    calls = []

    def prices(symbols, days):
        calls.append(days)
        return [
            {"symbol": s, "day": d, "known_at": at(d, 16), "close": 11, "volume": 5}
            for s in symbols
            for d in days
        ]

    feed = local(prices)
    close = dal.DailyInput(feed.source, feed.version, ("close",), symbols=("X",))
    both = dal.DailyInput(feed.source, feed.version, ("close", "volume"), symbols=("X",))
    previous = DAYS[-2]
    plan = dal.plan_daily(
        {"s": [dal.DailyWindow(close, 2), both]},
        sessions=DAYS,
        cutoffs={previous: at(previous, 15), END: at(END, 17)},
    )
    result = dal.prepare_daily(plan, [feed], cache_dir=tmp_path, allow_acquire=True)
    assert calls == [DAYS[-3:]]
    assert len(result.entries) == 4
    with pytest.raises(ValueError):
        result.rows_for("s", previous)
    assert [row.values for row in result.rows_for("s", END)] == [
        {"close": 11},
        {"close": 11, "volume": 5},
    ]
    assert [e.values for e in result.entries if e.status == "late"] == [{}]
