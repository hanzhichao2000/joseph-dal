"""Offline examples for discovery planning over admitted adapter snapshots."""

from copy import deepcopy

from joseph_dal_lake.market_plan import Driver, _history

from joseph_dal.market_catalog import member_digest

DAY = "2020-01-02"
CLOCK = "2020-01-02T16:00:00+08:00"


def demand():
    return {
        "id": "etf-daily",
        "asset": "etf",
        "market": "CN",
        "exchanges": ["SSE"],
        "timezone": "Asia/Shanghai",
        "start": DAY,
        "end": DAY,
        "fields": ["close", "volume"],
        "frequency": "1d",
        "adjustment": "raw",
        "purpose": "research",
        "sources": ["a", "b"],
    }


def member(identity="id-1", symbol="510001.SH", exchange="SSE", **overrides):
    row = {
        "identity": identity,
        "symbol": symbol,
        "asset": "etf",
        "exchange": exchange,
        "start": "2010-01-01",
        "end": None,
        "through": "2021-01-01",
        "known_at": CLOCK,
        "clock": "verified",
        "source": "catalog",
        "pin": "catalog-pin",
    }
    row.update(overrides)
    return row


def inventory(symbol="510001.SH", **overrides):
    bar = {
        "symbol": symbol,
        "adjustment": "raw",
        "frequency": "1d",
        "purpose": "research",
        "verified_fields": ["close", "volume"],
        "registered": True,
        "readback": True,
        "pin": "inventory-pin",
        "clock": "verified",
        "field_known_at": {"close": CLOCK, "volume": CLOCK},
    }
    bar.update(overrides)
    return bar


def evidence(rows=None, exchange="SSE", day=DAY):
    rows = [member(exchange=exchange)] if rows is None else rows
    return {
        "records": rows,
        "proof": {
            "verified": True,
            "independent": True,
            "delisted_covered": True,
            "source": "independent-auditor",
            "pin": "proof-pin",
            "day": day,
            "asset": "etf",
            "exchange": exchange,
            "members_sha256": member_digest(rows),
            "clock": "verified",
            "known_at": CLOCK,
        },
        "verified_inventory": {"a": {"id-1": inventory()}},
    }


def snapshot(e=None, exchange="SSE", day=DAY):
    return {"history": {exchange: {day: evidence(exchange=exchange, day=day) if e is None else e}}}


def run(e=None, *, query=None, states=None, as_of=None):
    return _history(query or demand(), "SSE", states or {DAY: "open"}, snapshot(e), as_of, True)


def test_verified_historical_fixture_and_unknown_denominator():
    result = run()
    assert result["expected"] == result["verified"] == 1
    assert result["complete"] is True
    unknown = _history(demand(), "SSE", {DAY: "open"}, {}, None, True)
    assert unknown["expected"] is None and unknown["complete"] is False
    e = evidence()
    e["proof"]["independent"] = False
    unknown = run(e)
    assert unknown["expected"] is None and unknown["years"]["2020"]["unknown_catalog_days"] == 1
    assert run(states={DAY: "unknown"})["expected"] is None


def test_inventory_fields_source_and_identity_constraints():
    e = evidence()
    e["verified_inventory"]["a"]["id-1"]["verified_fields"] = ["close"]
    result = run(e)
    assert result["verified"] == 0 and result["examples"][0]["state"] == "missing_fields"
    e["verified_inventory"]["b"] = {"id-1": inventory()}
    assert run(e)["verified"] == 1
    limited = demand()
    limited["sources"] = ["a"]
    assert run(e, query=limited)["verified"] == 0
    e["verified_inventory"]["a"]["id-1"] = inventory(symbol="other")
    assert run(e, query=limited)["examples"][0]["state"] == "missing"
    e["verified_inventory"]["a"]["id-1"] = inventory(adjustment="forward")
    assert run(e, query=limited)["verified"] == 0


def test_as_of_requires_timely_verified_catalog_proof_and_fields():
    e = evidence()
    before = "2020-01-02T15:00:00+08:00"
    assert run(e, as_of=before)["expected"] is None
    assert run(e, as_of=CLOCK)["verified"] == 1
    e["verified_inventory"]["a"]["id-1"]["field_known_at"]["volume"] = "2020-01-02T17:00:00+08:00"
    assert run(e, as_of=CLOCK)["examples"][0]["state"] == "unverified"
    e["verified_inventory"]["a"]["id-1"]["clock"] = "observed"
    assert run(e, as_of=CLOCK)["verified"] == 0


def test_exchange_proof_and_calendar_are_not_substitutable():
    e = evidence()
    e["proof"]["exchange"] = "SZSE"
    assert run(e)["expected"] is None
    e = evidence()
    e["records"][0]["exchange"] = "SZSE"
    assert run(e)["expected"] is None
    assert run(states={DAY: "conflict"})["expected"] is None


def test_preview_is_offline_and_current_directory_does_not_certify_universe(tmp_path):
    root = tmp_path / "not-created"
    facts = {
        "revision": "r1",
        "calendar": [{"day": DAY, "is_trading": True, "source": "a", "known_at": CLOCK}],
        "candidates": [{"asset": "etf", "exchange": "SSE", "start": None, "end": None}],
    }
    policy = {
        "dependency_root": str(root),
        "bindings": [
            {
                "market": "CN",
                "asset": "etf",
                "exchanges": ["SSE"],
                "timezone": "Asia/Shanghai",
                "purposes": ["research"],
                "plugin": "local",
                "root": str(tmp_path),
            }
        ],
    }
    calls = []

    def factory(name):
        calls.append(name)
        return lambda path: deepcopy(facts)

    result = Driver().preview([demand()], policy, factory, None, "lake", "gaps")
    scope = result["scopes"][0]
    assert calls == ["local"] and not root.exists() and result["requests"] == 0
    assert scope["calendar"] == {"open": 1} and scope["directory"]["observed"] == 1
    assert scope["directory"]["historical_complete"] is False and scope["expected"] is None
    assert result["complete"] is False and result["research_ready"] is False
    strict = Driver().preview([demand()], policy, factory, CLOCK, "lake", "gaps")
    assert strict["scopes"][0]["calendar"] == {"unknown": 1}


def test_same_identity_agreeing_sources_count_once():
    a = member()
    b = member(source="second", pin="second-pin")
    result = run(evidence([a, b]))
    assert result["expected"] == result["verified"] == 1


def test_same_day_later_source_conflict_cannot_be_hidden():
    e = evidence()
    e["verified_inventory"]["b"] = {"id-1": inventory(conflict=True)}
    result = run(e)
    assert result["verified"] == 0 and result["examples"][0]["state"] == "conflict"


def test_preview_uses_certified_history_for_each_exchange(tmp_path):
    query = demand()
    query["exchanges"] = ["SSE", "SZSE"]
    sz = member(identity="id-sz", symbol="159001.SZ", exchange="SZSE")
    sz_evidence = evidence([sz], exchange="SZSE")
    sz_evidence["verified_inventory"] = {"a": {"id-sz": inventory(symbol="159001.SZ")}}
    facts = {
        "revision": "revision",
        "calendar": [{"day": DAY, "is_trading": True, "source": "a", "known_at": CLOCK}],
        "candidates": [],
        "history": {"SSE": {DAY: evidence()}, "SZSE": {DAY: sz_evidence}},
    }
    policy = {
        "dependency_root": str(tmp_path / "unused"),
        "bindings": [
            {
                "market": "CN",
                "asset": "etf",
                "exchanges": ["SSE", "SZSE"],
                "timezone": "Asia/Shanghai",
                "purposes": ["research"],
                "plugin": "local",
                "root": str(tmp_path),
            }
        ],
    }
    result = Driver().preview(
        [query], policy, lambda name: lambda root: facts, None, "lake", "gaps"
    )
    assert [
        (scope["exchange"], scope["expected"], scope["verified"]) for scope in result["scopes"]
    ] == [
        ("SSE", 1, 1),
        ("SZSE", 1, 1),
    ]
    assert result["complete"] and not result["research_ready"] and result["requests"] == 0
