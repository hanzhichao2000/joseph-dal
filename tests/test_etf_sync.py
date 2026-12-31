from copy import deepcopy
from types import SimpleNamespace

import pytest
from joseph_dal_lake import etf_sync

from joseph_dal.sync import _digest

DAY = "2025-01-02"
SYMBOL = "510050.SH"


def row(symbol=SYMBOL, amount=20, revision="revision"):
    return {
        "symbol": symbol,
        "day": DAY,
        "open": 10,
        "high": 11,
        "low": 9,
        "close": 10,
        "volume": 2,
        "amount": amount,
        "received_at": "2025-01-02T16:00:00+08:00",
        "revision": revision,
    }


@pytest.fixture
def env(tmp_path, monkeypatch):
    state = {}
    calls = []
    source_rows = {"cne": [row()], "akshare": []}
    failed = set()

    def read(root, source, exchange, pin=None):
        current, rows = state.get((source, exchange), (None, []))
        if pin is not None and pin != current:
            raise ValueError("unknown pin")
        return current, deepcopy(rows)

    def append(root, source, exchange, rows, parent):
        if (source, exchange) in failed:
            raise ValueError("injected")
        current, old = read(root, source, exchange)
        if parent != current:
            raise ValueError("stale parent")
        pin = _digest(old + rows)
        state[source, exchange] = (pin, deepcopy(old + rows))
        return pin

    def load(source):
        def f(path, scope):
            calls.append((source, set(scope)))
            return [deepcopy(r) for r in source_rows[source] if (r["symbol"], r["day"]) in scope]

        return f

    modules = {
        "joseph_dal_lake.observations": SimpleNamespace(read=read, append=append),
        "joseph_dal_cnequity.observations": SimpleNamespace(load=load("cne")),
        "joseph_dal_akshare.observations": SimpleNamespace(load=load("akshare")),
    }
    monkeypatch.setattr(etf_sync, "_load", lambda name: modules[name])
    request = {
        "command": "sync",
        "dataset": "etf-local",
        "cohort": "pilot",
        "mode": "full",
        "source": "all",
        "start": DAY,
        "end": DAY,
        "root": str(tmp_path / "lake"),
        "config": {
            "symbols": [SYMBOL],
            "days": [DAY],
            "calendar_start": DAY,
            "calendar_end": DAY,
            "cne_roots": [str(tmp_path / "input")],
            "ak_ledger": str(tmp_path / "ledger"),
        },
    }
    return request, state, calls, source_rows, failed


def execute(request, driver, plan):
    return driver.execute(request, plan, _digest({"request": request, "plan": plan}))


def test_full_update_recheck_and_readback(env):
    request, state, calls, _, _ = env
    driver = etf_sync.Driver()
    plan = driver.preview(request)
    assert plan["ready"] and not plan["gaps"] and not state
    assert [x[0] for x in calls] == ["cne"]
    result = execute(request, driver, plan)
    assert result["complete"] and not result["research_ready"]
    assert state["cne", "SSE"][1] == [row()]
    request["mode"] = "update"
    calls.clear()
    p2 = driver.preview(request)
    assert not calls and execute(request, driver, p2)["complete"]
    request["mode"] = "full"
    calls.clear()
    driver.preview(request)
    assert calls == [("cne", {(SYMBOL, DAY)})]


def test_fallback_amount_and_separate_leaves(env):
    request, state, calls, sources, _ = env
    sources["cne"] = [row(amount=None)]
    sources["akshare"] = [row(amount=42, revision="other")]
    driver = etf_sync.Driver()
    plan = driver.preview(request)
    assert [x[0] for x in calls] == ["cne", "akshare"]
    result = execute(request, driver, plan)
    assert result["complete"] and state["cne", "SSE"][1][0]["amount"] is None
    assert state["akshare", "SSE"][1][0]["amount"] == 42
    assert "tradable" not in state["cne", "SSE"][1][0]


def test_stale_plan_and_changed_source(env):
    request, state, _, sources, _ = env
    driver = etf_sync.Driver()
    plan = driver.preview(request)
    with pytest.raises(ValueError):
        driver.execute(request, plan, "0" * 64)
    sources["cne"] = [row(revision="changed")]
    with pytest.raises(ValueError):
        execute(request, driver, plan)
    assert not state


def test_partial_leaf_failure_reports_gaps(env):
    request, state, _, sources, failed = env
    other = "159901.SZ"
    request["config"]["symbols"].append(other)
    sources["cne"].append(row(other))
    failed.add(("cne", "SZSE"))
    driver = etf_sync.Driver()
    plan = driver.preview(request)
    result = execute(request, driver, plan)
    assert not result["complete"] and result["gaps"] == [
        {"symbol": other, "day": DAY, "field": "bar"}
    ]
    assert state["cne", "SSE"][1] == [row()]


def test_unavailable_amount_and_full_missing_existing(env):
    request, _, _, sources, _ = env
    sources["cne"] = [row(amount=None)]
    driver = etf_sync.Driver()
    plan = driver.preview(request)
    assert plan["gaps"] == [{"symbol": SYMBOL, "day": DAY, "field": "amount"}]
    assert not execute(request, driver, plan)["complete"]
    sources["cne"] = []
    plan = driver.preview(request)
    assert plan["gaps"] == [{"symbol": SYMBOL, "day": DAY, "field": "bar"}]


def test_invalid_inputs_and_calendar_bounds(env):
    request, _, _, sources, _ = env
    driver = etf_sync.Driver()
    bad = deepcopy(request)
    bad["start"] = "2025-01-01"
    with pytest.raises(ValueError):
        driver.preview(bad)
    bad = deepcopy(request)
    bad["config"]["symbols"] *= 12
    with pytest.raises(ValueError):
        driver.preview(bad)
    sources["cne"] = [row(), row()]
    with pytest.raises(ValueError):
        driver.preview(request)
    sources["cne"] = [dict(row(), tradable=True)]
    with pytest.raises(ValueError):
        driver.preview(request)


def test_readback_failure_blocks_and_reports_key(env, monkeypatch):
    request, state, _, _, _ = env
    driver = etf_sync.Driver()
    plan = driver.preview(request)
    lake = etf_sync._load("joseph_dal_lake.observations")
    original = lake.read

    def corrupt(root, source, exchange, pin=None):
        actual_pin, rows = original(root, source, exchange, pin=pin)
        if pin is not None and rows:
            rows[0]["amount"] = 1234
        return actual_pin, rows

    monkeypatch.setattr(lake, "read", corrupt)
    result = execute(request, driver, plan)
    assert state and not result["complete"]
    assert result["gaps"] == [{"symbol": SYMBOL, "day": DAY, "field": "bar"}]


def test_changed_parent_blocks_before_any_write(env):
    request, state, _, _, _ = env
    driver = etf_sync.Driver()
    plan = driver.preview(request)
    state["cne", "SSE"] = ("changed", [row()])
    with pytest.raises(ValueError):
        execute(request, driver, plan)
    assert state["cne", "SSE"][0] == "changed"


def test_twenty_symbols_incremental_and_partial_source_gaps(env):
    request, state, calls, sources, _ = env
    symbols = [f"{510000 + i:06d}.SH" if i < 10 else f"{159900 + i:06d}.SZ" for i in range(20)]
    request["config"]["symbols"] = symbols
    sources["cne"] = [row(s) for s in symbols[:19]]
    driver = etf_sync.Driver()
    plan = driver.preview(request)
    assert plan["expected"] == 20
    assert plan["gaps"] == [{"symbol": symbols[19], "day": DAY, "field": "bar"}]
    assert not execute(request, driver, plan)["complete"]
    request["mode"] = "update"
    sources["cne"].append(row(symbols[19]))
    calls.clear()
    plan = driver.preview(request)
    assert calls == [("cne", {(symbols[19], DAY)})]
    assert execute(request, driver, plan)["complete"]
    assert sum(len(rows) for _, rows in state.values()) == 20
    request["config"]["symbols"].append("159999.SZ")
    with pytest.raises(ValueError, match="pilot symbols"):
        driver.preview(request)


def test_full_reports_source_gap_but_counts_verified_existing_rows(env):
    request, _, _, sources, _ = env
    other = "159901.SZ"
    request["config"]["symbols"].append(other)
    sources["cne"] = [row(), row(other, amount=None)]
    driver = etf_sync.Driver()
    execute(request, driver, driver.preview(request))
    sources["cne"] = [row()]
    plan = driver.preview(request)
    assert plan["gaps"] == [{"symbol": other, "day": DAY, "field": "bar"}]
    result = execute(request, driver, plan)
    assert result["source_gaps"] == plan["gaps"]
    assert result["gaps"] == [{"symbol": other, "day": DAY, "field": "amount"}]
    assert not result["complete"]
    assert "Bars 2/2" in result["summary"]


def test_optional_preserved_calendar_verification(env, monkeypatch):
    request, _, _, _, _ = env
    calls = []
    original = etf_sync._load

    def load(name):
        if name == "joseph_dal_cnequity.etf_calendar":

            def verify(*args):
                calls.append(args)
                return "verified calendar digest"

            return SimpleNamespace(verify=verify)
        return original(name)

    monkeypatch.setattr(etf_sync, "_load", load)
    driver = etf_sync.Driver()
    assert driver.preview(request)["calendar"] == "caller-supplied; not independently verified"
    request["config"]["calendar_verification"] = "cne-preserved"
    assert driver.preview(request)["calendar"] == "verified calendar digest"
    assert calls == [([etf_sync.Path(request["config"]["cne_roots"][0])], DAY, DAY, [DAY])]
    request["config"]["calendar_verification"] = "other"
    with pytest.raises(ValueError, match="configuration"):
        driver.preview(request)
