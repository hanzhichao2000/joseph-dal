"""Optional public REST projection comparison; never used by DAL replay."""

from __future__ import annotations

import hashlib
import json
from datetime import UTC, date, datetime
from typing import Any

from joseph_dal.counters import report_transport_attempt


def compare_ccxt(exchange: Any, symbol: str, day: date, bars: list[Any]) -> dict[str, Any]:
    """Compare a complete closed day using a caller-supplied CCXT spot client."""
    if symbol not in {"BTC/USDT", "ETH/USDT"} or len(bars) != 1440:
        raise ValueError("comparison requires a supported spot symbol and 1440 bars")
    start = int(datetime(day.year, day.month, day.day, tzinfo=UTC).timestamp()) * 1000
    end = start + 86_400_000
    route = "BINANCE.SPOT:" + symbol.replace("/", "")
    for index, bar in enumerate(bars):
        expected_us = (start + index * 60_000) * 1000
        if (
            bar.instrument.symbol != route
            or bar.window.start.microseconds != expected_us
            or bar.window.end_microseconds != expected_us + 60_000_000
            or bar.interval.microseconds != 60_000_000
            or bar.closed is not True
        ):
            raise ValueError(f"archive instrument or minute window mismatch at index {index}")
    cursor = start
    observed: list[list[Any]] = []
    page_sizes: list[int] = []
    while cursor < end:
        limit = min(1000, (end - cursor) // 60_000)
        ok = False
        try:
            page = exchange.fetch_ohlcv(symbol, timeframe="1m", since=cursor, limit=limit)
            ok = True
        finally:
            report_transport_attempt(
                "spot-ohlcv", "ok" if ok else "failed", "page" if page_sizes else "initial", limit
            )
        if not page:
            raise ValueError(f"REST returned no rows at {cursor}")
        if len(page) > limit:
            raise ValueError(
                f"REST returned {len(page)} rows above requested limit {limit} at {cursor}"
            )
        page_sizes.append(len(page))
        for row in page:
            if len(row) < 6 or row[0] != cursor or cursor >= end:
                raise ValueError(f"REST duplicate, gap, or out-of-scope timestamp at {cursor}")
            observed.append(row[:6])
            cursor += 60_000
    for index, (row, bar) in enumerate(zip(observed, bars, strict=True)):
        projection = [
            bar.window.start.microseconds // 1000,
            *(
                float(getattr(bar, field))
                for field in ("open", "high", "low", "close", "base_volume")
            ),
        ]
        if row != projection:
            raise ValueError(f"REST OHLCV mismatch at {row[0]}")
    digest = hashlib.sha256(
        json.dumps(observed, separators=(",", ":"), allow_nan=False).encode()
    ).hexdigest()
    return {
        "symbol": symbol,
        "start_ms": start,
        "end_ms_exclusive": end,
        "rows": len(observed),
        "page_sizes": page_sizes,
        "sha256": digest,
    }
