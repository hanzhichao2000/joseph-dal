"""Read execution-cost records from one admitted, receipt-pinned JSON revision."""

import json
import math
from dataclasses import dataclass
from datetime import date, datetime
from typing import Any

from joseph_api import RevisionRecord

from joseph_dal.verify import AdmittedRevision


@dataclass(frozen=True)
class CostRecord:
    symbol: str
    trading_date: date
    known_at: datetime
    rate: float
    fixed_per_lot: float
    multiplier: float
    close_rate: float | None = None
    close_today_rate: float | None = None
    close_fixed_per_lot: float | None = None
    close_today_fixed_per_lot: float | None = None


def _number(value: Any, *, positive: bool = False) -> float:
    if isinstance(value, bool) or not isinstance(value, (int, float)):
        raise TypeError("cost value must be numeric")
    result = float(value)
    if not math.isfinite(result) or result < 0 or (positive and result == 0):
        raise ValueError("invalid cost value")
    return result


def _record(raw: Any) -> CostRecord:
    if not isinstance(raw, dict):
        raise TypeError("invalid cost record")
    required = {"symbol", "trading_date", "known_at", "rate", "fixed_per_lot", "multiplier"}
    optional = {
        "close_rate",
        "close_today_rate",
        "close_fixed_per_lot",
        "close_today_fixed_per_lot",
    }
    if not required <= raw.keys() or raw.keys() - required - optional:
        raise ValueError("invalid cost fields")
    symbol = raw["symbol"]
    if not isinstance(symbol, str) or not symbol:
        raise ValueError("invalid cost symbol")
    try:
        day = date.fromisoformat(raw["trading_date"])
        known_at = datetime.fromisoformat(raw["known_at"])
    except (TypeError, ValueError):
        raise ValueError("invalid cost date or clock") from None
    if known_at.utcoffset() is None:
        raise ValueError("known_at must be timezone-aware")
    return CostRecord(
        symbol,
        day,
        known_at,
        _number(raw["rate"]),
        _number(raw["fixed_per_lot"]),
        _number(raw["multiplier"], positive=True),
        **{name: _number(raw[name]) for name in optional if name in raw},
    )


def _object(pairs: list[tuple[str, Any]]) -> dict[str, Any]:
    result: dict[str, Any] = {}
    for key, value in pairs:
        if key in result:
            raise ValueError("duplicate JSON key")
        result[key] = value
    return result


class ExecutionCostInputs:
    def __init__(self, revision: AdmittedRevision) -> None:
        if (
            revision.record.capability_id != "execution-costs"
            or revision.record.schema_version != "1"
        ):
            raise ValueError("expected execution-costs revision schema 1")
        self._revision = revision
        self._index: dict[tuple[str, date], list[CostRecord]] = {}
        for row in self._read():
            self._index.setdefault((row.symbol, row.trading_date), []).append(row)

    @property
    def receipt(self) -> RevisionRecord:
        return self._revision.record

    def _read(self) -> tuple[CostRecord, ...]:
        try:
            raw = json.loads(
                self._revision.read_bytes("execution-costs.json"), object_pairs_hook=_object
            )
            if not isinstance(raw, list):
                raise TypeError("cost revision must contain a JSON array")
            return tuple(_record(item) for item in raw)
        except (UnicodeError, json.JSONDecodeError) as exc:
            raise ValueError("invalid execution-costs JSON") from exc

    def fee(self, symbol: str, trading_day: date, at: datetime) -> CostRecord:
        if at.utcoffset() is None:
            raise ValueError("query time must be timezone-aware")
        rows = [row for row in self._index.get((symbol, trading_day), ()) if row.known_at <= at]
        if not rows:
            raise ValueError("missing or unavailable execution costs")
        latest = max(row.known_at for row in rows)
        matches = {row for row in rows if row.known_at == latest}
        if len(matches) != 1:
            raise ValueError("conflicting execution costs")
        return matches.pop()

    def cost(self, symbol: str, trading_day: date, at: datetime) -> CostRecord:
        return self.fee(symbol, trading_day, at)

    def multiplier(self, symbol: str, trading_day: date, at: datetime) -> float:
        return self.cost(symbol, trading_day, at).multiplier
