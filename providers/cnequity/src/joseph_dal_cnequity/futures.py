"""Convert an already-read futures row to the shared Bar without modifying its revision."""

from __future__ import annotations

import math
from collections.abc import Mapping
from datetime import datetime
from typing import Any

from joseph_api import Bar
from joseph_api.symbol_utils import exchange_from_code, format_internal_symbol


def futures_bar(row: Mapping[str, Any], *, start: datetime, end: datetime, freq: str = "1d") -> Bar:
    """Use caller-supplied bar times; no settlement or trading time is inferred."""
    exchange = exchange_from_code(row["exchange"])
    symbol = format_internal_symbol(exchange, row["exchange_code"])
    extra: dict[str, Any] = {}
    for key in ("settle", "pre_settle"):
        value = row.get(key)
        if value is None:
            continue
        number = float(value)
        if math.isnan(number):
            continue
        if not math.isfinite(number):
            raise ValueError(f"invalid {key}")
        extra[key] = number
    return Bar(
        symbol=symbol,
        exchange=exchange,
        start=start,
        end=end,
        open=row["open"],
        high=row["high"],
        low=row["low"],
        close=row["close"],
        volume=math.nan if row.get("volume") is None else float(row["volume"]),
        open_interest=math.nan if row.get("open_interest") is None else float(row["open_interest"]),
        freq=freq,
        extra=extra,
    )
