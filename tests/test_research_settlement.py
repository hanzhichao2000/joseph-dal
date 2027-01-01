from dataclasses import replace
from datetime import UTC, date, datetime, timedelta, timezone

import pytest

from joseph_dal.research_settlement import (
    Comparison,
    DailyEvidence,
    SettlementError,
    decide,
    reconcile,
)

DAY = date(2025, 4, 4)
NEXT = date(2025, 4, 7)
T = datetime(2025, 4, 4, 10, tzinfo=UTC)
E = DailyEvidence("IF", DAY, 0, 100, T, T, "a" * 64, "source", "CNY", "raw", True, True)


def run(e=E, **kwargs):
    return decide(
        e,
        expected_contract="IF",
        expected_day=DAY,
        cutoff=T,
        research_view=T,
        allow_estimate=kwargs.get("allow_estimate", True),
    )


def test_estimate_and_strict():
    d = run()
    assert d.price == 100 and d.estimated and d.reason == "zero"
    assert d.identity == run().identity
    with pytest.raises(SettlementError, match="estimate_not_allowed"):
        run(allow_estimate=False)
    assert not run(replace(E, settle=101)).estimated
    assert run(replace(E, settle=None, settle_missing=True)).reason == "missing"


@pytest.mark.parametrize(
    "changes,code",
    [
        ({"settle": -1}, "invalid_settlement"),
        ({"settle": True}, "invalid_settlement"),
        ({"settle": float("nan")}, "invalid_settlement"),
        ({"close": float("inf")}, "invalid_close"),
        ({"close_visible_at": T + timedelta(seconds=1)}, "late_close_evidence"),
        ({"settle_visible_at": T + timedelta(seconds=1)}, "late_settlement_evidence"),
        ({"contract": "OTHER"}, "scope_mismatch"),
        ({"trading_day": NEXT}, "scope_mismatch"),
        ({"verified": False}, "unverified_evidence"),
        ({"conflict": True}, "conflicting_evidence"),
        ({"settle_visible_at": T.replace(tzinfo=None)}, "invalid_time"),
    ],
)
def test_fail_closed(changes, code):
    with pytest.raises(SettlementError, match=code):
        run(replace(E, **changes))


def test_reconciliation():
    d = run()
    c = Comparison(
        "IF",
        NEXT,
        101,
        T + timedelta(days=3),
        "b" * 64,
        "source",
        "CNY",
        "raw",
        True,
        True,
    )
    assert reconcile(d, c, next_trading_day=NEXT, observed_at=T) is None
    w = reconcile(d, c, next_trading_day=NEXT, observed_at=c.visible_at)
    assert w.difference == 1 and w.decision_identity == d.identity
    assert (
        reconcile(
            d,
            replace(c, prev_settle=100),
            next_trading_day=NEXT,
            observed_at=c.visible_at,
        )
        is None
    )
    with pytest.raises(SettlementError, match="comparison_scope_mismatch"):
        reconcile(
            d,
            replace(c, contract="OTHER"),
            next_trading_day=NEXT,
            observed_at=c.visible_at,
        )


def test_type_digest_and_late_view():
    for e in (replace(E, verified="yes"), replace(E, authorized="yes")):
        with pytest.raises(SettlementError, match="invalid_boolean"):
            run(e)
    with pytest.raises(SettlementError, match="unverified_evidence"):
        run(replace(E, digest="bad"))
    with pytest.raises(SettlementError, match="invalid_boolean"):
        run(allow_estimate="yes")
    with pytest.raises(SettlementError, match="late_research_view"):
        decide(
            replace(E, settle=101),
            expected_contract="IF",
            expected_day=DAY,
            cutoff=T,
            research_view=T + timedelta(seconds=1),
            allow_estimate=True,
        )


def test_original_hides_close_and_normalizes_time():
    a = run(replace(E, settle=101, close=999, close_visible_at=T + timedelta(days=1)))
    b = run(replace(E, settle=101, close=None, close_visible_at=T))
    assert a == b and a.evidence.close is None
    offset = timezone(timedelta(hours=8))
    c = run(replace(E, settle=101, settle_visible_at=T.astimezone(offset)))
    assert b.identity == c.identity


def test_reconcile_hides_future_and_detects_tampering():
    d = run()
    c = Comparison("OTHER", NEXT, -1, T + timedelta(days=3), "bad", "", "bad", "bad", "bad", "bad")
    assert reconcile(d, c, next_trading_day=NEXT, observed_at=T) is None
    c = Comparison("IF", NEXT, 101, T, "b" * 64, "source", "CNY", "raw", True, True)
    with pytest.raises(SettlementError, match="invalid_decision"):
        reconcile(replace(d, price=999), c, next_trading_day=NEXT, observed_at=T)
    with pytest.raises(SettlementError, match="invalid_decision"):
        reconcile(
            replace(d, evidence=replace(E, close=999)),
            c,
            next_trading_day=NEXT,
            observed_at=T,
        )
