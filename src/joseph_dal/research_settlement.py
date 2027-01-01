"""Point-in-time research settlement and independent reconciliation.

Inputs must originate from independently verified evidence; this module does not
fetch, authenticate, or publish data. No decision mutates its input.
"""

from __future__ import annotations

import hashlib
import json
import math
import re
from dataclasses import asdict, dataclass, replace
from datetime import UTC, date, datetime
from typing import Any


class SettlementError(ValueError):
    """A settlement cannot be admitted; ``code`` identifies the reason."""

    def __init__(self, code: str):
        self.code = code
        super().__init__(code)


def _time(value: datetime) -> datetime:
    if not isinstance(value, datetime) or value.tzinfo is None or value.utcoffset() is None:
        raise SettlementError("invalid_time")
    return value.astimezone(UTC)


def _digest(value: Any) -> bool:
    return isinstance(value, str) and re.fullmatch(r"[0-9a-fA-F]{64}", value) is not None


def _price(value: Any) -> bool:
    return (
        isinstance(value, (int, float))
        and not isinstance(value, bool)
        and math.isfinite(value)
        and value > 0
    )


@dataclass(frozen=True)
class DailyEvidence:
    contract: str
    trading_day: date
    settle: Any
    close: Any
    settle_visible_at: datetime
    close_visible_at: datetime
    digest: str
    source: str
    units: str
    price_basis: str
    authorized: bool
    verified: bool
    conflict: bool = False
    settle_missing: bool = False


@dataclass(frozen=True)
class Decision:
    contract: str
    trading_day: date
    price: float
    estimated: bool
    visible_at: datetime
    cutoff: datetime
    evidence: DailyEvidence
    reason: str
    identity: str
    research_view: datetime
    policy: str = "research-close-v1"


def decide(
    evidence: DailyEvidence,
    *,
    expected_contract: str,
    expected_day: date,
    cutoff: datetime,
    research_view: datetime,
    allow_estimate: bool,
) -> Decision:
    cutoff, research_view = _time(cutoff), _time(research_view)
    if type(allow_estimate) is not bool or any(
        type(x) is not bool
        for x in (
            evidence.authorized,
            evidence.verified,
            evidence.conflict,
            evidence.settle_missing,
        )
    ):
        raise SettlementError("invalid_boolean")
    if research_view > cutoff:
        raise SettlementError("late_research_view")
    if evidence.contract != expected_contract or evidence.trading_day != expected_day:
        raise SettlementError("scope_mismatch")
    if (
        not _digest(evidence.digest)
        or not evidence.authorized
        or not evidence.verified
        or not all((evidence.digest, evidence.source, evidence.units, evidence.price_basis))
    ):
        raise SettlementError("unverified_evidence")
    if evidence.conflict:
        raise SettlementError("conflicting_evidence")
    settlement_time = _time(evidence.settle_visible_at)
    if settlement_time > cutoff:
        raise SettlementError("late_settlement_evidence")
    value = evidence.settle
    if evidence.settle_missing:
        if value is not None:
            raise SettlementError("conflicting_evidence")
        reason = "missing"
    elif _price(value):
        reason = "original"
    elif (
        isinstance(value, (int, float))
        and not isinstance(value, bool)
        and math.isfinite(value)
        and value == 0
    ):
        reason = "zero"
    else:
        raise SettlementError("invalid_settlement")
    estimated = reason != "original"
    visible = settlement_time
    if estimated:
        if not allow_estimate:
            raise SettlementError("estimate_not_allowed")
        close_time = _time(evidence.close_visible_at)
        if not _price(evidence.close):
            raise SettlementError("invalid_close")
        visible = max(settlement_time, close_time, research_view)
        if visible > cutoff:
            raise SettlementError("late_close_evidence")
        value = evidence.close
    if not estimated:
        evidence = replace(evidence, close=None, close_visible_at=settlement_time)
    else:
        evidence = replace(evidence, close_visible_at=_time(evidence.close_visible_at))
    evidence = replace(evidence, settle_visible_at=settlement_time)
    payload = {
        "evidence": asdict(evidence),
        "expected_contract": expected_contract,
        "expected_day": expected_day,
        "cutoff": cutoff,
        "research_view": research_view,
        "estimated": estimated,
        "reason": reason,
        "policy": "research-close-v1",
    }
    identity = hashlib.sha256(
        json.dumps(payload, sort_keys=True, default=str, separators=(",", ":")).encode()
    ).hexdigest()
    return Decision(
        expected_contract,
        expected_day,
        float(value),
        estimated,
        visible,
        cutoff,
        evidence,
        reason,
        identity,
        research_view,
    )


@dataclass(frozen=True)
class Comparison:
    contract: str
    trading_day: date
    prev_settle: Any
    visible_at: datetime
    digest: str
    source: str
    units: str
    price_basis: str
    verified: bool
    authorized: bool


@dataclass(frozen=True)
class Warning:
    decision_identity: str
    contract: str
    trading_day: date
    estimated_price: float
    comparison_price: float
    difference: float
    decision_evidence: DailyEvidence
    comparison: Comparison
    visible_at: datetime


def reconcile(
    decision: Decision,
    comparison: Comparison | None,
    *,
    next_trading_day: date,
    observed_at: datetime,
) -> Warning | None:
    observed_at = _time(observed_at)
    if comparison is None:
        return None
    visible = _time(comparison.visible_at)
    if visible > observed_at:
        return None
    if type(comparison.verified) is not bool or type(comparison.authorized) is not bool:
        raise SettlementError("invalid_boolean")
    try:
        verified_decision = decide(
            decision.evidence,
            expected_contract=decision.contract,
            expected_day=decision.trading_day,
            cutoff=decision.cutoff,
            research_view=decision.research_view,
            allow_estimate=True,
        )
    except (SettlementError, TypeError, ValueError) as exc:
        raise SettlementError("invalid_decision") from exc
    if decision != verified_decision:
        raise SettlementError("invalid_decision")
    if not decision.estimated:
        return None
    if (
        comparison.contract != decision.contract
        or comparison.trading_day != next_trading_day
        or next_trading_day <= decision.trading_day
    ):
        raise SettlementError("comparison_scope_mismatch")
    if (
        not comparison.verified
        or not comparison.authorized
        or not _digest(comparison.digest)
        or not comparison.source
    ):
        raise SettlementError("unverified_comparison")
    if (comparison.units, comparison.price_basis) != (
        decision.evidence.units,
        decision.evidence.price_basis,
    ):
        raise SettlementError("comparison_basis_mismatch")
    if not _price(comparison.prev_settle):
        raise SettlementError("invalid_comparison")
    if comparison.prev_settle == decision.price:
        return None
    return Warning(
        decision.identity,
        decision.contract,
        decision.trading_day,
        decision.price,
        float(comparison.prev_settle),
        float(comparison.prev_settle) - decision.price,
        decision.evidence,
        comparison,
        visible,
    )
