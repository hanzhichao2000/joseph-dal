"""Read CNE 0.25.0 local catalog evidence without executing its views.

Requires duckdb and pyarrow; the former is an optional runtime dependency.
Observation timestamps do not establish historical publication or eligibility.
"""

from __future__ import annotations

import hashlib
import importlib
import json
import re
from datetime import date, datetime, timedelta
from pathlib import Path
from typing import Any

_COLUMNS = {
    "instruments": [
        ("symbol", "VARCHAR"),
        ("name", "VARCHAR"),
        ("exchange", "VARCHAR"),
        ("asset_type", "VARCHAR"),
        ("list_date", "DATE"),
        ("delist_date", "DATE"),
        ("prev_symbol", "VARCHAR"),
        ("source", "VARCHAR"),
        ("data_version", "VARCHAR"),
        ("fetched_at", "TIMESTAMP WITH TIME ZONE"),
    ],
    "trading_calendar": [
        ("trade_date", "DATE"),
        ("is_trading", "BOOLEAN"),
        ("source", "VARCHAR"),
        ("data_version", "VARCHAR"),
        ("fetched_at", "TIMESTAMP WITH TIME ZONE"),
    ],
}


def _no_symlink(path: Path) -> None:
    if any(part.is_symlink() for part in (path, *path.parents)):
        raise ValueError("symlink in CNE path")


def _paths(sql: str, name: str, root: Path) -> list[Path]:
    fields = ", ".join(
        f"CAST({chr(34) + col + chr(34) if col in {'name', 'close', 'source'} else col} AS {typ}) AS {chr(34) + col + chr(34) if col in {'name', 'close', 'source'} else col}"
        for col, typ in _COLUMNS[name]
    )
    prefix = f"CREATE VIEW {name} AS SELECT * FROM (SELECT {fields} FROM read_parquet(list_value("
    suffix = "), (union_by_name = true), (hive_partitioning = false)));"
    if not sql.startswith(prefix) or not sql.endswith(suffix):
        raise ValueError(f"untrusted CNE view: {name}")
    base = root / "lake" / "data" / "main" / name
    result = []
    for entry in sql[len(prefix) : -len(suffix)].split(", "):
        if not re.fullmatch(r"'[A-Za-z0-9_./-]+\.parquet'", entry):
            raise ValueError("untrusted parquet path")
        path = Path(entry[1:-1])
        if not path.is_absolute() or not path.is_relative_to(base) or ".." in path.parts:
            raise ValueError("parquet outside dataset root")
        _no_symlink(path)
        if not path.is_file() or path in result:
            raise ValueError("missing or duplicate parquet input")
        result.append(path)
    return result


def _timestamp(value: Any) -> str:
    if not isinstance(value, datetime) or value.utcoffset() is None:
        raise ValueError("missing or invalid observation timestamp")
    return value.isoformat()


def _source(value: Any) -> str:
    if not isinstance(value, str) or not value.strip():
        raise ValueError("missing source")
    return value


def _date(value: Any) -> str | None:
    if value is None:
        return None
    if not isinstance(value, date) or isinstance(value, datetime):
        raise TypeError("invalid date")
    return value.isoformat()


def load(root: Path) -> dict[str, Any]:
    """Return observed calendar and current ETF candidates, not historical completeness."""
    import pyarrow as pa
    import pyarrow.parquet as pq

    duckdb = importlib.import_module("duckdb")
    if not root.is_absolute() or ".." in root.parts:
        raise ValueError("root must be an absolute normalized path")
    db = root / "duckdb" / "cnequity.duckdb"
    _no_symlink(db)
    if not db.is_file():
        raise ValueError("missing CNE database")
    con = duckdb.connect(
        str(db),
        read_only=True,
        config={
            "enable_external_access": "false",
            "autoload_known_extensions": "false",
            "autoinstall_known_extensions": "false",
            "temp_directory": "",
        },
    )
    try:
        rows = con.execute(
            "SELECT view_name, sql FROM duckdb_views() WHERE database_name = current_database() AND schema_name = 'main' AND view_name IN ('instruments','trading_calendar')"
        ).fetchall()
    finally:
        con.close()
    views = dict(rows)
    if len(rows) != 2 or set(views) != set(_COLUMNS):
        raise ValueError("missing or ambiguous CNE views")
    calendar: list[dict[str, Any]] = []
    candidates: list[dict[str, Any]] = []
    hashes: dict[str, list[str]] = {}
    for name, columns in _COLUMNS.items():
        hashes[name] = []
        for path in _paths(views[name], name, root):
            raw = path.read_bytes()
            hashes[name].append(hashlib.sha256(raw).hexdigest())
            table = pq.read_table(pa.BufferReader(raw), columns=[col for col, _ in columns])
            for row in table.to_pylist():
                if name == "trading_calendar":
                    day = _date(row["trade_date"])
                    if day is None or type(row["is_trading"]) is not bool:
                        raise ValueError("invalid calendar row")
                    calendar.append(
                        {
                            "day": day,
                            "is_trading": row["is_trading"],
                            "source": _source(row["source"]),
                            "known_at": _timestamp(row["fetched_at"]),
                        }
                    )
                    continue
                if row["asset_type"] != "etf":
                    continue
                symbol = row["symbol"]
                if not isinstance(symbol, str) or not re.fullmatch(r"\d{6}\.(SH|SZ)", symbol):
                    raise ValueError("invalid ETF symbol")
                exchange = {"SH": "SSE", "SZ": "SZSE"}[symbol[-2:]]
                if row["exchange"] not in (exchange, symbol[-2:]):
                    raise ValueError("ETF exchange mismatch")
                start, last = _date(row["list_date"]), _date(row["delist_date"])
                if start and last and last < start:
                    raise ValueError("invalid listing interval")
                end = (date.fromisoformat(last) + timedelta(days=1)).isoformat() if last else None
                candidates.append(
                    {
                        "symbol": symbol,
                        "exchange": exchange,
                        "asset": "etf",
                        "start": start,
                        "end": end,
                        "source": _source(row["source"]),
                        "known_at": _timestamp(row["fetched_at"]),
                    }
                )
    calendar.sort(key=lambda row: (row["day"], row["source"], row["known_at"]))
    candidates.sort(key=lambda row: (row["symbol"], row["known_at"]))
    if len({r["day"] for r in calendar}) != len(calendar) or len(
        {r["symbol"] for r in candidates}
    ) != len(candidates):
        raise ValueError("duplicate calendar date or ETF symbol")
    evidence = {
        "version": 1,
        "parquet_sha256": hashes,
        "calendar": calendar,
        "candidates": candidates,
    }
    revision = hashlib.sha256(
        json.dumps(evidence, sort_keys=True, separators=(",", ":"), ensure_ascii=True).encode()
    ).hexdigest()
    return {"revision": revision, "calendar": calendar, "candidates": candidates}
