"""Read sealed ETF daily receipts from a local ledger without network access."""

from __future__ import annotations

import base64
import binascii
import hashlib
import json
import math
import re
import sqlite3
from contextlib import closing
from datetime import date, datetime, timedelta
from pathlib import Path
from typing import Any

_PRINCIPAL = "etf-cn-public-v1"
_ENDPOINT = "etf-daily-kline-v1"
_REVISION = "akshare-1.21.2-eastmoney-unadjusted-v1"
_FIELDS = sorted(f"f{i}" for i in range(51, 62))
_SYMBOL = re.compile(r"([0-9]{6})\.(SH|SZ)\Z")


def _date(value: str) -> str:
    if not isinstance(value, str) or date.fromisoformat(value).isoformat() != value:
        raise ValueError("invalid ISO date")
    return value


def _symbol(value: str) -> re.Match[str]:
    match = _SYMBOL.fullmatch(value) if isinstance(value, str) else None
    if match is None:
        raise ValueError("invalid symbol")
    return match


def _number(value: str) -> float:
    try:
        result = float(value)
    except (TypeError, ValueError) as exc:
        raise ValueError("invalid numeric field") from exc
    if not math.isfinite(result):
        raise ValueError("nonfinite numeric field")
    return result


def _rows(identity: dict, receipt: bytes, digest: str, requested: set) -> list[dict[str, Any]]:
    if not isinstance(receipt, bytes) or hashlib.sha256(receipt).hexdigest() != digest:
        raise ValueError("receipt digest mismatch")
    envelope = json.loads(receipt)
    if (
        not isinstance(envelope, dict)
        or set(envelope) != {"version", "received_at", "sha256", "body_base64"}
        or type(envelope["version"]) is not int
        or envelope["version"] != 1
    ):
        raise ValueError("invalid receipt envelope")
    clock = envelope["received_at"]
    if not isinstance(clock, str) or datetime.fromisoformat(clock).utcoffset() != timedelta(0):
        raise ValueError("invalid UTC receipt time")
    try:
        body = base64.b64decode(envelope["body_base64"], validate=True)
    except (ValueError, TypeError, binascii.Error) as exc:
        raise ValueError("invalid body encoding") from exc
    if hashlib.sha256(body).hexdigest() != envelope["sha256"]:
        raise ValueError("body digest mismatch")
    payload = json.loads(body)
    if not isinstance(payload, dict) or "data" not in payload or payload.get("rc", 0) != 0:
        raise ValueError("invalid upstream response")
    data = payload["data"]
    if data is None:
        return []
    if not isinstance(data, dict) or not isinstance(data.get("klines"), list):
        raise ValueError("invalid klines")  # noqa: TRY004
    symbol = identity["symbols"][0]
    match = _symbol(symbol)
    if str(data.get("code")) != match[1] or str(data.get("market")) != (
        "1" if match[2] == "SH" else "0"
    ):
        raise ValueError("missing or mismatched security identity")
    result = []
    seen = set()
    for kline in data["klines"]:
        if not isinstance(kline, str):
            raise ValueError("invalid kline")  # noqa: TRY004
        parts = kline.split(",")
        if len(parts) != 11:
            raise ValueError("invalid kline length")
        day = _date(parts[0])
        if day in seen or not identity["start"] <= day <= identity["end"]:
            raise ValueError("duplicate or out-of-range day")
        seen.add(day)
        if (symbol, day) not in requested:
            continue
        op, close, high, low, volume, amount = map(_number, parts[1:7])
        if not (
            0 < low <= min(op, close) <= max(op, close) <= high and volume >= 0 and amount >= 0
        ):
            raise ValueError("invalid OHLC, volume or amount")
        result.append(
            {
                "symbol": symbol,
                "day": day,
                "open": op,
                "high": high,
                "low": low,
                "close": close,
                "volume": volume,
                "amount": amount,
                "received_at": clock,
                "revision": "sha256:" + digest,
            }
        )
    return result


def load(ledger: Path, scope: set[tuple[str, str]]) -> list[dict[str, Any]]:
    """Read verified matching sealed receipts, rejecting ambiguity and corruption.

    The ledger is opened read-only. Missing paths and empty scope return no
    observations; absence of observations does not imply non-trading.
    """
    if not isinstance(scope, set):
        raise ValueError("scope must be a set")  # noqa: TRY004
    for key in scope:
        if not isinstance(key, tuple) or len(key) != 2:
            raise ValueError("invalid scope key")
        _symbol(key[0])
        _date(key[1])
    ledger = Path(ledger)
    if not scope or not ledger.exists():
        return []
    result = {}
    with closing(sqlite3.connect(ledger.resolve().as_uri() + "?mode=ro", uri=True)) as db:
        for identity_raw, receipt, digest in db.execute(
            "SELECT identity, receipt, digest FROM requests WHERE principal=? AND state='sealed'",
            (_PRINCIPAL,),
        ):
            identity = json.loads(identity_raw)
            if not isinstance(identity, dict):
                raise ValueError("invalid identity")  # noqa: TRY004
            if identity.get("source") != "akshare" or identity.get("endpoint") != _ENDPOINT:
                continue
            if (
                set(identity)
                != {
                    "source",
                    "endpoint",
                    "symbols",
                    "start",
                    "end",
                    "fields",
                    "revision",
                }
                or not isinstance(identity["symbols"], list)
                or len(identity["symbols"]) != 1
            ):
                raise ValueError("invalid AK identity")
            symbol = identity["symbols"][0]
            _symbol(symbol)
            start, end = _date(identity["start"]), _date(identity["end"])
            if start > end:
                raise ValueError("invalid request interval")
            requested = {(s, d) for s, d in scope if s == symbol and start <= d <= end}
            if not requested:
                continue
            if identity["fields"] != _FIELDS or identity["revision"] != _REVISION:
                raise ValueError("incompatible AK identity")
            for row in _rows(identity, receipt, digest, requested):
                key = (row["symbol"], row["day"])
                if key in result:
                    raise ValueError("duplicate AK observation")
                result[key] = row
    return [result[key] for key in sorted(result)]
