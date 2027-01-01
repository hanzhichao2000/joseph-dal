"""Explicit, read-only CCXT comparison for one UTC spot day."""

from __future__ import annotations

import argparse
import json
from datetime import UTC, date, datetime

from .compare import compare_ccxt
from .spot import _download, verify_day


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("symbol", choices=("BTCUSDT", "ETHUSDT"))
    parser.add_argument("day", type=date.fromisoformat)
    args = parser.parse_args()
    try:
        import ccxt
    except ImportError as exc:
        raise SystemExit("Install CCXT in an isolated verification environment") from exc
    exchange = ccxt.binance(
        {
            "timeout": 10000,
            "enableRateLimit": True,
            "options": {"defaultType": "spot", "fetchMarkets": ["spot"]},
        }
    )
    base = "https://data-api.binance.vision/api/v3"
    exchange.urls["api"]["public"] = base
    exchange.session.trust_env = False
    print(
        json.dumps(
            {
                "ccxt": ccxt.__version__,
                "time_utc": datetime.now(UTC).isoformat(),
                "public_base": base,
            }
        ),
        flush=True,
    )
    bars, _, digest, count = verify_day(
        "BINANCE.SPOT:" + args.symbol, args.day, _download, collect_trades=False
    )
    print(
        json.dumps(
            {
                "trade_zip_sha256": digest,
                "kline_zip_sha256": bars[0].source.source_revision,
                "trades": count,
                "minutes": len(bars),
            }
        ),
        flush=True,
    )
    original = exchange.fetch_ohlcv

    def logged(symbol: str, timeframe: str, since: int, limit: int):
        print(
            json.dumps({"path": "/klines", "symbol": symbol, "since_ms": since, "limit": limit}),
            flush=True,
        )
        return original(symbol, timeframe=timeframe, since=since, limit=limit)

    exchange.fetch_ohlcv = logged
    print(json.dumps(compare_ccxt(exchange, args.symbol[:-4] + "/USDT", args.day, bars)))


if __name__ == "__main__":
    main()
