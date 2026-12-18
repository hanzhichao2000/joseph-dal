from __future__ import annotations

import json
import math
from datetime import UTC, date, datetime, timedelta
from typing import Any

from joseph_dal.coverage import Coverage, CoverageCell
from joseph_dal.execution_costs import ExecutionCostInputs, _object, _record
from joseph_dal.protocols import CapabilityDeclaration


class _FileProvider:
    capability: str
    source: str
    requires_expected_record = True
    single_revision = True
    transports = ("file",)

    @classmethod
    def compatible(cls, revision: Any) -> bool:
        record = revision.record
        return (record.capability_id, record.schema_version, record.source) == (
            cls.capability,
            "1",
            cls.source,
        )

    @staticmethod
    def closed_week_before() -> date:
        today = date.today()
        return today - timedelta(days=today.weekday())

    @classmethod
    def _rows(cls, revision: Any) -> list[tuple[CoverageCell, datetime, dict[str, Any]]]:
        if not cls.compatible(revision):
            raise ValueError("revision identity mismatch")
        rows = json.loads(revision.read_bytes(cls.capability + ".json"), object_pairs_hook=_object)
        if not isinstance(rows, list) or not rows:
            raise ValueError("expected nonempty row array")
        result = []
        seen = set()
        for row in rows:
            if cls.capability == "execution-costs":
                cost = _record(row)
                cell = CoverageCell(cls.capability, cost.trading_date, None)
                key = (cost.symbol, cost.trading_date)
                timestamp = cost.known_at
            else:
                if not isinstance(row, dict) or set(row) != {
                    "day",
                    "subject",
                    "symbol",
                    "asset_type",
                    "timestamp",
                    "known_at",
                    "close",
                    "volume",
                    "tradable",
                    "split",
                    "dividend",
                }:
                    raise ValueError("invalid daily fields")
                day = date.fromisoformat(row["day"])
                timestamp = datetime.fromisoformat(row["timestamp"])
                known = datetime.fromisoformat(row["known_at"])
                symbol = row["symbol"]
                if (
                    not isinstance(symbol, str)
                    or not symbol
                    or row["subject"] != symbol
                    or row["asset_type"] != "ETF"
                    or timestamp.utcoffset() is None
                    or known.utcoffset() is None
                    or known > timestamp
                    or timestamp.date() != day
                    or type(row["tradable"]) is not bool
                    or type(row["split"]) not in (int, float)
                    or row["split"] != 1
                    or type(row["dividend"]) not in (int, float)
                    or row["dividend"] != 0
                    or any(
                        type(row[k]) not in (int, float) or not math.isfinite(row[k])
                        for k in ("close", "volume")
                    )
                    or row["close"] <= 0
                    or row["volume"] < 0
                ):
                    raise ValueError("invalid daily row")
                cell = CoverageCell(cls.capability, day, symbol)
                key = (symbol, day)
            if key in seen:
                raise ValueError("duplicate row")
            seen.add(key)
            result.append((cell, timestamp.astimezone(UTC), row))
        result.sort(key=lambda item: item[1])
        return result

    @classmethod
    def coverage(cls, revision: Any) -> Coverage:
        return Coverage(
            cls.source, "1", frozenset(cell for cell, _, _ in cls._rows(revision)), True
        )

    @classmethod
    def iter_events(cls, revision: Any, capability: str) -> Any:
        yield from cls.iter_events_scoped(revision, capability, cells=cls.coverage(revision).cells)

    @classmethod
    def iter_events_scoped(cls, revision: Any, capability: str, *, cells: Any) -> Any:
        if capability != cls.capability:
            raise ValueError("capability mismatch")
        yield from (event for event in cls._rows(revision) if event[0] in cells)


class DerivedDailyBarsProvider(_FileProvider):
    provider_id = "derived_daily_bars"
    capability = "daily_bars"
    source = "derived-file"
    receipt_name = "daily_bars.revision.json"

    @staticmethod
    def validate_cash_universe(config: dict[str, Any]) -> bool:
        universe = config.get("universe")
        return (
            isinstance(universe, list)
            and len(universe) == 1
            and isinstance(universe[0], dict)
            and universe[0].get("symbol") == "SSE.510050"
        )

    capabilities = (
        CapabilityDeclaration(
            capability_id=capability, schema_version="1", source=source, history_mode="by_date"
        ),
    )


class ExperimentalExecutionCostsProvider(_FileProvider):
    provider_id = "experimental_execution_costs"
    capability = "execution-costs"
    source = "experimental-fixed-cost"
    receipt_name = "execution-costs.revision.json"
    capabilities = (
        CapabilityDeclaration(
            capability_id=capability, schema_version="1", source=source, history_mode="by_date"
        ),
    )

    @staticmethod
    def inputs(revision: Any) -> ExecutionCostInputs:
        return ExecutionCostInputs(revision)
