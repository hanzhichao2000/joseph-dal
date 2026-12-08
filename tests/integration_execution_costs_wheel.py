"""Run against installed DAL, gateway and API candidate wheels outside the source tree."""

import hashlib
import json
import tempfile
from collections import deque
from dataclasses import dataclass
from datetime import UTC, date, datetime, timedelta
from decimal import ROUND_HALF_UP, Decimal
from pathlib import Path

from joseph_api import RevisionFile, RevisionRecord
from joseph_api.execution import OrderCommand
from joseph_trading_gw_bar import BarGateway, FillSynthesisConfig

from joseph_dal import admit_revision
from joseph_dal.execution_costs import ExecutionCostInputs


@dataclass
class Bar:
    symbol: str
    trading_date: date
    open_time: datetime
    timestamp: datetime
    open: float = 100
    high: float = 100
    low: float = 100
    close: float = 100
    volume: float = 100
    limit_up: float | None = None
    limit_down: float | None = None


class Feed:
    def __init__(self):
        self.bars = deque()

    def fetch(self):
        return self.bars.popleft() if self.bars else None

    @property
    def ended(self):
        return False


def main():
    with tempfile.TemporaryDirectory() as directory:
        root = Path(directory)
        first = datetime(2026, 1, 2, 9, 30, tzinfo=UTC)
        rows = [
            {
                "symbol": "IF",
                "trading_date": "2026-01-02",
                "known_at": first.isoformat(),
                "rate": 0.001,
                "fixed_per_lot": 2,
                "multiplier": 10,
            },
            {
                "symbol": "IF",
                "trading_date": "2026-01-02",
                "known_at": (first + timedelta(minutes=5)).isoformat(),
                "rate": 0.002,
                "fixed_per_lot": 3,
                "multiplier": 10,
            },
            {
                "symbol": "IF",
                "trading_date": "2026-01-03",
                "known_at": (first + timedelta(days=1)).isoformat(),
                "rate": 0.004,
                "fixed_per_lot": 5,
                "multiplier": 10,
            },
        ]
        data = json.dumps(rows).encode()
        (root / "execution-costs.json").write_bytes(data)
        files = (
            RevisionFile(
                path="execution-costs.json", size=len(data), digest=hashlib.sha256(data).hexdigest()
            ),
        )
        receipt = RevisionRecord(
            capability_id="execution-costs",
            schema_version="1",
            source="integration",
            revision_id="integration",
            files=files,
            content_digest=RevisionRecord.compute_content_digest(
                "execution-costs", "1", "integration", files
            ),
        )
        costs = ExecutionCostInputs(admit_revision(root, receipt.to_json(), receipt))
        feed = Feed()
        gateway = BarGateway(
            feed,
            cost_inputs=costs,
            synthesis=FillSynthesisConfig(
                mode="sample", min_fills=10, max_fills=10, seed=42, price_tolerance_bps=0
            ),
        )
        for index in range(2):
            start = first + timedelta(days=index)
            gateway.submit(
                OrderCommand(
                    order_id=f"order-{index}",
                    symbol="IF",
                    side="BUY",
                    offset="OPEN",
                    type="MARKET",
                    quantity=10,
                    timing="next_open",
                    as_of=start,
                )
            )
            list(gateway.poll())
            feed.bars.append(Bar("IF", start.date(), start, start + timedelta(minutes=10)))
            fills = [r for r in gateway.poll() if r.kind == "fill"]
            assert len(fills) == 10
            if index == 0:
                assert {fill.venue_clock < start + timedelta(minutes=5) for fill in fills} == {
                    True,
                    False,
                }
            for fill in fills:
                if index == 1:
                    rate, fixed = Decimal("0.004"), Decimal(5)
                elif fill.venue_clock < start + timedelta(minutes=5):
                    rate, fixed = Decimal("0.001"), Decimal(2)
                else:
                    rate, fixed = Decimal("0.002"), Decimal(3)
                expected = Decimal(str(fill.quantity)) * (
                    Decimal(str(fill.price)) * 10 * rate + fixed
                )
                expected = expected.quantize(Decimal("0.01"), rounding=ROUND_HALF_UP)
                assert Decimal(str(fill.fee)) == expected
                assert fill.trading_day == start.date()
        assert costs.receipt == receipt


if __name__ == "__main__":
    main()
    print("Installed DAL/gateway execution-cost integration passed")
