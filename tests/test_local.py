"""Local daily functions use the verified batch cache without plugin installation."""

import json
import traceback
from datetime import UTC, date, datetime
from typing import TypedDict

import pytest

from joseph_dal import local, replay_local
from joseph_dal.exceptions import DalHostError

D1 = date(2024, 2, 5)
D2 = date(2024, 2, 6)
KEY = ("A", D1)
ROW = {"symbol": "A", "day": D1, "score": 1}


def test_discovery_is_offline_and_dispatch_is_batched(tmp_path):
    calls = []

    class Score(TypedDict):
        symbol: str
        day: date
        score: int

    def sentiment(symbols, days) -> list[Score]:
        calls.append((symbols, days))
        return [{"symbol": s, "day": d, "score": 1} for s in symbols for d in days]

    feed = local(sentiment)
    demand = [KEY, KEY, ("B", D1)]
    preview = feed.preflight(demand, cache_dir=tmp_path)
    assert preview.fields == feed.fields == ("day", "score", "symbol")
    assert preview.gaps == frozenset(demand)
    assert feed.prepare(demand, cache_dir=tmp_path).gaps == preview.gaps
    with pytest.raises(TypeError):
        feed.prepare(demand, cache_dir=tmp_path, allow_acquire=1)
    assert not calls
    first = feed.prepare(demand, cache_dir=tmp_path, allow_acquire=True)
    assert not first.gaps and first.unverified == preview.gaps
    assert first.rows == feed.prepare(demand, cache_dir=tmp_path, allow_acquire=True).rows
    assert calls == [(["A", "B"], [D1])]
    extended = feed.prepare([*demand, ("A", D2), ("C", D1)], cache_dir=tmp_path, allow_acquire=True)
    assert calls[1:] == [(["A"], [D2]), (["C"], [D1])]
    assert not extended.gaps and len(extended.rows) == 4
    manifest = json.loads(json.dumps(extended.manifest))
    del feed, sentiment
    assert replay_local(manifest).rows == extended.rows


def test_retry_only_absent_rows_and_keep_availability(tmp_path):
    calls = []

    def partial(symbols, days):
        calls.append(days)
        return [{**ROW, "day": days[0], "known_at": "2024-02-06T08:00:00+08:00"}]

    feed = local(partial)
    assert feed.fields == ()
    demand = [KEY, ("A", D2)]
    first = feed.prepare(demand, cache_dir=tmp_path, allow_acquire=True)
    assert first.gaps == {("A", D2)} and not first.unverified
    assert first.rows[0]["known_at"] == "2024-02-06T00:00:00+00:00"
    assert first.fields == ("day", "known_at", "score", "symbol")
    assert feed.preflight(demand, cache_dir=tmp_path).gaps == first.gaps
    complete = feed.prepare(demand, cache_dir=tmp_path, allow_acquire=True)
    assert not complete.gaps and calls == [[D1, D2], [D2]]


def test_stable_identity_and_private_parameters(tmp_path):
    secret = "sensitive-value"

    def fn(symbols, days, token, scale):
        assert token == secret
        return [{**ROW, "score": scale}]

    params = {"token": secret, "scale": 1}
    feed = local(fn, source="demo", version="1", params=params)
    params["scale"] = 2
    result = feed.prepare([KEY], cache_dir=tmp_path, allow_acquire=True)
    assert result.rows[0]["score"] == 1
    assert secret not in repr(feed) + repr(result.manifest)
    assert all(secret.encode() not in p.read_bytes() for p in tmp_path.rglob("*") if p.is_file())

    def cached(source="demo", version="1", scale=1):
        return local(
            fn, source=source, version=version, params={"scale": scale, "token": secret}
        ).preflight([KEY], cache_dir=tmp_path)

    assert cached().rows == result.rows
    assert cached(version="2").gaps and cached(source="other").gaps and cached(scale=2).gaps
    for kwargs in ({}, {"version": "1"}, {"source": "demo"}):
        assert (
            local(fn, params=params, **kwargs).registration.provider_id
            != local(fn, params=params, **kwargs).registration.provider_id
        )


@pytest.mark.parametrize(
    "kwargs",
    [
        {"version": ""},
        {"version": 42},
        {"source": " "},
        {"params": False},
        {"params": {1: 1}},
        {"params": {"value": float("inf")}},
    ],
)
def test_bad_identity_and_parameters(kwargs):
    with pytest.raises(ValueError):
        local(lambda s, d, **kwargs: [], **kwargs)


def test_failure_keeps_credentials_out_of_tracebacks(tmp_path):
    secret = "example-secret"

    def bad(symbols, days):
        yield ROW
        raise RuntimeError(secret)

    with pytest.raises(ValueError) as exc:
        local(bad, params={secret: 1})
    assert secret not in "".join(traceback.format_exception(exc.value))
    feed = local(bad)
    with pytest.raises(DalHostError, match="LocalFunctionError") as error:
        feed.prepare([KEY], cache_dir=tmp_path, allow_acquire=True)
    assert secret not in "".join(traceback.format_exception(error.value))
    assert feed.preflight([KEY], cache_dir=tmp_path).gaps == {KEY}


@pytest.mark.parametrize(
    ("rows", "reason"),
    [
        ([ROW, ROW], "DuplicateLocalRow"),
        ([ROW, {**ROW, "symbol": "B"}], "UnexpectedLocalRow"),
        ([{**ROW, "known_at": datetime(2024, 2, 5)}], "InvalidLocalRow"),
        ([{"symbol": "A", "day": D1}], "InvalidLocalRow"),
    ],
)
def test_bad_rows_are_not_published(rows, reason, tmp_path):
    feed = local(lambda symbols, days: rows)
    with pytest.raises(DalHostError, match=reason):
        feed.prepare([KEY], cache_dir=tmp_path, allow_acquire=True)
    assert feed.preflight([KEY], cache_dir=tmp_path).gaps == {KEY}


def test_open_week_needs_pinned_replay(tmp_path):
    today = datetime.now(UTC).date()
    calls = []

    def score(symbols, days):
        calls.append(days)
        return [{**ROW, "day": today, "score": len(calls)}]

    feed = local(score)
    demand = [("A", today)]
    first = feed.prepare(demand, cache_dir=tmp_path, allow_acquire=True)
    assert not first.gaps
    assert feed.preflight(demand, cache_dir=tmp_path).gaps == set(demand)
    assert replay_local(first.manifest).rows == first.rows and len(calls) == 1
    second = feed.prepare(demand, cache_dir=tmp_path, allow_acquire=True)
    assert second.rows != first.rows and len(calls) == 2
    assert replay_local(first.manifest).rows == first.rows


@pytest.mark.parametrize("final", [1, 3])
def test_open_snapshots_never_age_into_closed_cache(monkeypatch, tmp_path, final):
    from importlib import import_module

    module = import_module("joseph_dal.function_source")
    monkeypatch.setattr(module, "_week", lambda: D1)
    values = iter([1, 2, final])

    def score(symbols, days):
        return [{**ROW, "score": next(values)}]

    feed = local(score)

    def read():
        return feed.prepare([KEY], cache_dir=tmp_path, allow_acquire=True)

    first, second = read(), read()
    monkeypatch.setattr(module, "_week", lambda: date(2024, 2, 12))
    assert feed.preflight([KEY], cache_dir=tmp_path).gaps == {KEY}
    closed = read()
    assert closed.rows[0]["score"] == final
    assert read().rows == feed.preflight([KEY], cache_dir=tmp_path).rows == closed.rows
    snapshots = [first, second, closed]
    assert len({s.manifest["revisions"][0]["root"] for s in snapshots}) == 3
    for snapshot in snapshots:
        assert replay_local(snapshot.manifest).rows == snapshot.rows
