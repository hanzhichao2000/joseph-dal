"""Share one synthetic sentiment function between two daily decisions."""

from datetime import UTC, date, datetime, time
from pathlib import Path
from tempfile import TemporaryDirectory

import joseph_dal as dal
from joseph_dal import local

sessions = [date(2024, 1, d) for d in (5, 8, 9)]
today = sessions[-1]
calls = []


def sentiment(symbols, days):
    calls.append(days)
    return [
        {"symbol": s, "day": d, "score": 0.3, "known_at": datetime.combine(d, time(16), UTC)}
        for s in symbols
        for d in days
    ]


feed = local(sentiment)
score = dal.DailyInput(feed.source, feed.version, ("score",), symbols=("X",))


def plan(width, decision_hour=17):
    return dal.plan_daily(
        {"signal": [score], "allocation": [dal.DailyWindow(score, width)]},
        sessions=sessions,
        cutoffs={today: datetime.combine(today, time(decision_hour), UTC)},
    )


with TemporaryDirectory() as root:
    cache = Path(root)
    initial = plan(2)
    check = dal.prepare_daily(initial, [feed], cache_dir=cache)
    assert not calls and {e.status for e in check.entries} == {"missing"}
    ready = dal.prepare_daily(initial, [feed], cache_dir=cache, allow_acquire=True)
    assert len(ready.rows_for("signal", today)) == 1
    assert len(ready.rows_for("allocation", today)) == 2
    warm = dal.prepare_daily(initial, [feed], cache_dir=cache)
    assert warm.complete and calls == [sessions[-2:]]

    extended = dal.prepare_daily(plan(3), [feed], cache_dir=cache, allow_acquire=True)
    assert calls == [sessions[-2:], sessions[:1]]
    print("Fetched dates per call", calls)
    early = dal.prepare_daily(plan(3, 15), [feed], cache_dir=cache)
    assert not early.complete
    print(
        "Unavailable at 15:00 UTC", [(e.consumer, e.status) for e in early.entries if not e.values]
    )

    manifest = extended.manifests[feed.source, feed.version]
    del feed
    assert len(dal.replay_local(manifest).rows) == 3 and len(calls) == 2
