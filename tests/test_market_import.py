from pathlib import Path

import pytest
from joseph_dal_lake import market_import


def row(day="2024-01-02", close=1):
    return {
        "symbol": "510300.SH",
        "day": day,
        "open": 1,
        "high": 2,
        "low": 1,
        "close": close,
        "volume": 1,
        "amount": None,
        "received_at": "2024-01-03T00:00:00+00:00",
        "revision": "r1",
    }


@pytest.fixture
def store(monkeypatch):
    state = {"pin": None, "rows": [], "snapshots": {}, "calls": []}

    def read(root, source, exchange, pin=None):
        if pin is not None:
            return pin, list(state["snapshots"][pin])
        return state["pin"], list(state["rows"])

    def append(root, source, exchange, rows, parent, *, recheck):
        recheck()
        assert state["pin"] == parent
        state["calls"].append("append")
        merged = {(r["symbol"], r["day"]): r for r in state["rows"] + rows}
        if len(merged) != len(state["rows"]):
            state["pin"] = "new"
            state["rows"] = sorted(merged.values(), key=lambda r: (r["symbol"], r["day"]))
            state["snapshots"]["new"] = list(state["rows"])
        return state["pin"]

    monkeypatch.setattr(market_import.observations, "read", read)
    monkeypatch.setattr(market_import.observations, "append", append)
    return state


@pytest.mark.parametrize("source", ["cne", "ashareapi-qfq"])
def test_apply_and_idempotent(source, store):
    root = Path("/tmp/example")
    rows = [row()]
    plan = market_import.inspect_rows(root, source, "SSE", rows)
    assert (plan["parent"], plan["present"], plan["incoming"], plan["total"]) == (None, 0, 1, 1)
    result = market_import.apply_rows(
        root, source, "SSE", rows, plan, lambda: store["calls"].append("recheck")
    )
    assert result == {"pin": "new", "added": 1, "verified": 1}
    assert store["calls"] == ["recheck", "append"]
    plan = market_import.inspect_rows(root, source, "SSE", rows)
    assert (plan["present"], plan["incoming"]) == (1, 0)
    assert market_import.apply_rows(root, source, "SSE", rows, plan, lambda: None)["added"] == 0


def test_invalid_stale_and_empty(store):
    root = Path("/tmp/example")
    plan = market_import.inspect_rows(root, "cne", "SSE", [row()])
    with pytest.raises(ValueError):
        market_import.apply_rows(root, "cne", "SSE", [row(close=2)], plan, lambda: None)
    with pytest.raises(ValueError):
        market_import.inspect_rows(root, "cne", "SSE", [row(), row()])
    empty = market_import.inspect_rows(root, "cne", "SSE", [])
    assert market_import.apply_rows(root, "cne", "SSE", [], empty, lambda: pytest.fail()) == {
        "pin": None,
        "added": 0,
        "verified": 0,
    }
    assert not store["calls"]
    store["pin"] = "other"
    with pytest.raises(ValueError):
        market_import.apply_rows(root, "cne", "SSE", [row()], plan, lambda: None)


def test_conflict_and_callback_failure(store):
    root = Path("/tmp/example")
    market_import.apply_rows(
        root,
        "cne",
        "SSE",
        [row()],
        market_import.inspect_rows(root, "cne", "SSE", [row()]),
        lambda: None,
    )
    with pytest.raises(ValueError, match="conflicting"):
        market_import.inspect_rows(root, "cne", "SSE", [row(close=2)])
    rows = [row("2024-01-03")]
    plan = market_import.inspect_rows(root, "cne", "SSE", rows)

    def fail():
        raise RuntimeError("changed source")

    with pytest.raises(RuntimeError):
        market_import.apply_rows(root, "cne", "SSE", rows, plan, fail)
    assert len(store["calls"]) == 1


def test_published_child_recovery_counts_no_new_rows(tmp_path):
    args = (tmp_path, "cne", "SSE", [row()])
    plan = market_import.inspect_rows(*args)
    first = market_import.apply_rows(*args, plan, lambda: None)
    retry = market_import.apply_rows(*args, plan, lambda: None)
    assert retry["pin"] == first["pin"]
    assert retry["recovered"] == 1 and retry["added"] == 0
