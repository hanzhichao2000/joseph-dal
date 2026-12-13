from __future__ import annotations

import hashlib
import json
import math
from datetime import UTC, date, datetime, time, timedelta
from typing import Any

import pyarrow.parquet as pq

from joseph_dal.coverage import Coverage, CoverageCell
from joseph_dal.protocols import Window
from joseph_dal.verify import AdmittedRevision

from .etf import ETF_CAPABILITY, ETF_SCHEMA, _check_instruments, _sessions
from .etf_inventory import _events, _rows, _unique_object, _verify_coverage

_SOURCE = "cnequity@0.25.0"
_FILES = frozenset(
    {
        "daily-bars.parquet",
        "total-return.parquet",
        "trading-calendar.parquet",
        "instruments.parquet",
        "dividends.json",
        "dividend-inventory.json",
        "source-receipt.json",
    }
)


def _json(revision: AdmittedRevision, name: str) -> Any:
    with revision.open_verified(name) as stream:
        return json.load(stream, object_pairs_hook=_unique_object)


def _table(revision: AdmittedRevision, name: str) -> Any:
    with revision.open_verified(name) as stream:
        return pq.read_table(stream)


def _snapshot(
    revision: AdmittedRevision,
) -> tuple[Coverage, list[dict[str, Any]], list[dict[str, Any]], list[dict[str, Any]]]:
    record = revision.record
    if (record.capability_id, record.schema_version, record.source) != (
        ETF_CAPABILITY,
        ETF_SCHEMA,
        _SOURCE,
    ) or {f.path for f in record.files} != _FILES:
        raise ValueError("ETF revision identity or payload list mismatch")
    source = _json(revision, "source-receipt.json")
    receipt = source["source_receipt"]
    request = receipt["request"]
    symbols = tuple(request["symbols"])
    if (
        not symbols
        or len(set(symbols)) != len(symbols)
        or any(not isinstance(s, str) or not s for s in symbols)
    ):
        raise ValueError("invalid ETF symbols")
    window = Window(
        start=date.fromisoformat(request["start"]), end=date.fromisoformat(request["end"])
    )
    if (
        window.end < window.start
        or source.get("source_version") != "0.25.0"
        or receipt.get("replayable") is not True
        or receipt.get("unpinned_datasets") != []
        or request.get("adjust") != "total_return"
        or request.get("strict_adj") is not True
    ):
        raise ValueError("invalid ETF source receipt")
    calendar = _table(revision, "trading-calendar.parquet")
    trading = _sessions(calendar, window)
    _check_instruments(_table(revision, "instruments.parquet"), symbols)
    raw = _table(revision, "daily-bars.parquet").to_pylist()
    adjusted = _table(revision, "total-return.parquet").to_pylist()
    expected = {(symbol, day) for symbol in symbols for day in trading}

    def index(rows: list[dict[str, Any]], derived: bool) -> dict[tuple[str, date], dict[str, Any]]:
        result = {}
        for row in rows:
            key = row["symbol"], row["trade_date"]
            close = row["close"]
            if (
                key in result
                or type(close) not in (int, float)
                or not math.isfinite(close)
                or close <= 0
            ):
                raise ValueError("invalid ETF price")
            if derived and (
                type(row["adj_is_exact"]) is not bool
                or type(row["adj_close"]) not in (int, float)
                or not math.isfinite(row["adj_close"])
                or row["adj_close"] <= 0
            ):
                raise ValueError("invalid adjusted ETF price")
            result[key] = row
        if result.keys() != expected:
            raise ValueError("ETF price coverage mismatch")
        return result

    raw_index = index(raw, False)
    adjusted_index = index(adjusted, True)
    if any(raw_index[key]["close"] != adjusted_index[key]["close"] for key in expected):
        raise ValueError("ETF raw and adjusted closes differ")
    coverage = receipt.get("coverage", {})
    if (
        coverage.get("requested_start") != request["start"]
        or coverage.get("requested_end") != request["end"]
        or coverage.get("row_count") != len(expected)
    ):
        raise ValueError("ETF receipt coverage mismatch")
    with revision.open_verified("dividend-inventory.json") as stream:
        inventory_bytes = stream.read()
    if hashlib.sha256(inventory_bytes).hexdigest() != source.get("dividend_inventory_digest"):
        raise ValueError("ETF dividend inventory digest mismatch")
    inventory = json.loads(inventory_bytes, object_pairs_hook=_unique_object)
    if (
        inventory.get("schema_version") != 1
        or inventory.get("corporate_actions_revision")
        != receipt["dependencies"]["corporate_actions"]["revision_id"]
    ):
        raise ValueError("ETF dividend inventory identity mismatch")
    _verify_coverage(_rows(inventory, "coverage"), set(symbols), window)
    regular = _events(_rows(inventory, "events"), set(symbols), window, boundary=False)
    boundary = _events(_rows(inventory, "boundary_events"), set(symbols), window, boundary=True)
    dividends = _json(revision, "dividends.json")
    if (
        dividends.get("schema_version") != 1
        or dividends.get("currency") != "CNY"
        or dividends.get("amount_basis") != "per_unit"
        or _events(_rows(dividends, "events"), set(symbols), window, boundary=False) != regular
        or regular.keys() & boundary.keys()
    ):
        raise ValueError("ETF dividend evidence mismatch")
    events = list(regular.values()) + list(boundary.values())
    if len({event["notice_sha256"] for event in events}) != len(events):
        raise ValueError("duplicate or conflicting dividend event identity")
    if any(
        date.fromisoformat(e["publication_date"]) >= date.fromisoformat(e["record_date"])
        for e in events
    ):
        raise ValueError("late dividend announcement cannot be safely timed")
    cells = frozenset(CoverageCell(ETF_CAPABILITY, day, symbol) for symbol, day in expected)
    rows = []
    for key in sorted(expected, key=lambda k: (k[1], k[0])):
        row = dict(raw_index[key])
        row.update(
            day=key[1],
            adj_close=adjusted_index[key]["adj_close"],
            adj_is_exact=adjusted_index[key]["adj_is_exact"],
        )
        rows.append(row)
    return Coverage(_SOURCE, ETF_SCHEMA, cells, True), rows, events, calendar.to_pylist()


class CnequityEtfDecoder:
    @staticmethod
    def compatible(revision: AdmittedRevision) -> bool:
        return (
            revision.record.capability_id,
            revision.record.schema_version,
            revision.record.source,
        ) == (ETF_CAPABILITY, ETF_SCHEMA, _SOURCE)

    @staticmethod
    def coverage(revision: AdmittedRevision) -> Coverage:
        return _snapshot(revision)[0]

    @staticmethod
    def calendar(revision: AdmittedRevision) -> list[dict[str, Any]]:
        return _snapshot(revision)[3]

    @staticmethod
    def closed_week_before() -> date:
        today = date.today()
        return today - timedelta(days=today.weekday())

    @staticmethod
    def iter_events(revision: AdmittedRevision, capability: str) -> Any:
        if capability != ETF_CAPABILITY:
            raise ValueError("ETF capability mismatch")
        coverage = CnequityEtfDecoder.coverage(revision)
        yield from CnequityEtfDecoder.iter_events_scoped(revision, capability, cells=coverage.cells)

    @staticmethod
    def iter_events_scoped(
        revision: AdmittedRevision, capability: str, *, cells: frozenset[CoverageCell]
    ) -> Any:
        if capability != ETF_CAPABILITY:
            raise ValueError("ETF capability mismatch")
        coverage, rows, distributions, _ = _snapshot(revision)
        cells = cells & coverage.cells
        events = []
        for row in rows:
            day = row["day"]
            timestamp = datetime.combine(day, time(7), UTC)
            cell = CoverageCell(capability, day, row["symbol"])
            if cell in cells:
                row["timestamp"] = timestamp
                events.append((cell, timestamp, row))
        for event in distributions:
            published = date.fromisoformat(event["publication_date"])
            candidates = sorted(
                cell.day
                for cell in cells
                if cell.symbol == event["symbol"] and cell.day is not None and cell.day >= published
            )
            if not candidates:
                continue
            timestamp = datetime.combine(published, time(15, 59, 59, 999999), UTC)
            events.append(
                (
                    CoverageCell(capability, candidates[0], event["symbol"]),
                    timestamp,
                    {
                        **event,
                        "type": "distribution",
                        "timestamp": timestamp,
                        "day": published,
                        "event_id": event["notice_sha256"],
                        "amount_per_unit": event["cash_yuan_per_unit"],
                    },
                )
            )
        yield from sorted(events, key=lambda item: (item[1], item[0].symbol or ""))
