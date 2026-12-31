from types import SimpleNamespace
from unittest.mock import Mock

import pytest
from joseph_dal_lake import market_online


@pytest.fixture
def jobs(monkeypatch, tmp_path):
    day = "2026-01-05"
    symbol = "510050.SH"
    auth = {
        "enabled": True,
        "purpose": "research",
        "source": "test",
        "semantics": "adjusted",
        "target": str(tmp_path),
        "exchanges": ["SSE"],
    }
    b = {
        **auth,
        "input": str(tmp_path),
        "online": {
            **auth,
            "max_requests": 1,
            "preview": "plan",
            "execute": "send",
            "suffix": {"SSE": ".SH"},
        },
    }
    request = {"symbols": [symbol], "start": day, "end": day, "source": "test"}
    p = {
        "physical_limit": 1,
        "requests": [[request, [day]]],
        "symbols": [symbol],
        "days": [day],
        "observed": 0,
    }
    monkeypatch.setattr(market_online.observations, "read", lambda *a: (None, []))
    return SimpleNamespace(
        jobs=[
            (
                b,
                (tmp_path, "test", "SSE"),
                [],
                {"parent": None},
                {"start": day, "end": day, "profile": "sample"},
            )
        ],
        policy={"sources": {"test": {"free_online": True}}},
        open_days={("sample", "SSE"): {day}},
        factory={"plan": Mock(return_value=p), "send": Mock()}.__getitem__,
    )


def test_limits_and_preview(jobs):
    assert len(market_online.OnlinePull(jobs, "sample", 1).queue) == 1
    with pytest.raises(ValueError, match="limit"):
        market_online.OnlinePull(jobs, "sample", 2)
    jobs.policy["sources"]["test"].clear()
    with pytest.raises(ValueError, match="scope"):
        market_online.OnlinePull(jobs, "sample", 1)
    jobs.factory("send").assert_not_called()


def test_revoked_before_request(jobs):
    acquisition = market_online.OnlinePull(jobs, "sample", 1)
    with pytest.raises(PermissionError):
        acquisition.execute(
            {"observations": [{"exchange": "SSE", "profile": "sample", "pin": None}]},
            Mock(side_effect=PermissionError),
        )
    jobs.factory("send").assert_not_called()


def test_partial_receipt_stops_requests(jobs):
    jobs.factory("plan").return_value["receipt_gaps"] = [["510050.SH", "2026-01-05"]]
    assert not market_online.OnlinePull(jobs, "sample", 1).queue


def test_gap_during_replan(jobs):
    acquisition = market_online.OnlinePull(jobs, "sample", 1)
    jobs.factory("plan").return_value = {
        **acquisition.plan,
        "receipt_gaps": [["510050.SH", "2026-01-05"]],
        "needed": 1,
    }
    report = acquisition.execute(
        {
            "observations": [{"exchange": "SSE", "profile": "sample", "pin": None, "verified": 0}],
            "online": {},
            "local_verified": 0,
            "local_added": 0,
        },
        lambda: None,
    )
    jobs.factory("send").assert_not_called()
    assert report["online"]["gaps"] == 1


def test_managed_without_grant_never_sends(jobs):
    jobs.policy["sources"]["test"] = {"managed_online": True}
    with pytest.raises(ValueError, match="Unapproved"):
        market_online.OnlinePull(jobs, "sample", 1)
    plan = jobs.factory("plan").return_value
    queue = plan["requests"]
    plan.update(requests=[], physical_limit=0)
    acquisition = market_online.OnlinePull(jobs, "sample", 1)
    assert acquisition.queue == []
    acquisition.queue = queue
    with pytest.raises(ValueError, match="Unapproved"):
        acquisition.execute({}, Mock())
    jobs.factory("send").assert_not_called()
