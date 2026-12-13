"""Reconcile a reviewed dividend inventory with a pinned CNEquity action read."""

from __future__ import annotations

import hashlib
import json
import re
from datetime import date
from decimal import Decimal, InvalidOperation
from pathlib import Path
from typing import Any
from urllib.parse import urlsplit

from joseph_dal.protocols import Window

_CASH_TOLERANCE = Decimal("0.00000001")
_SHA256 = re.compile(r"[0-9a-f]{64}")
_EVENT_FIELDS = (
    "symbol",
    "ex_date",
    "record_date",
    "payment_date",
    "cash_yuan_per_unit",
    "publication_date",
    "notice_url",
    "notice_sha256",
)


def _unique_object(items: list[tuple[str, Any]]) -> dict[str, Any]:
    obj = {}
    for key, value in items:
        if key in obj:
            raise ValueError(f"duplicate dividend inventory JSON key: {key}")
        obj[key] = value
    return obj


def _text(row: dict[str, Any], field: str) -> str:
    value = row.get(field)
    if not isinstance(value, str) or not value.strip():
        raise ValueError(f"dividend evidence requires {field}")
    return value


def _date(value: str) -> date:
    result = date.fromisoformat(value)
    if value != result.isoformat():
        raise ValueError("dividend dates must use YYYY-MM-DD")
    return result


def _cash(value: Any) -> Decimal:
    if type(value) not in (str, int, float):
        raise ValueError("invalid dividend amount")
    try:
        result = Decimal(str(value))
    except InvalidOperation as exc:
        raise ValueError("invalid dividend amount") from exc
    if not result.is_finite() or result <= 0:
        raise ValueError("dividend amount must be finite and positive")
    return result


def _rows(inventory: dict[str, Any], field: str) -> list[dict[str, Any]]:
    rows = inventory.get(field)
    if not isinstance(rows, list) or any(not isinstance(row, dict) for row in rows):
        raise ValueError(f"dividend inventory requires a {field} list of objects")
    return rows


def _verify_coverage(rows: list[dict[str, Any]], symbols: set[str], window: Window) -> None:
    covered = set()
    for row in rows:
        symbol = _text(row, "symbol")
        if symbol in covered:
            raise ValueError("duplicate dividend inventory coverage for symbol")
        if (_date(_text(row, "start")), _date(_text(row, "end"))) != (window.start, window.end):
            raise ValueError("dividend inventory coverage window mismatch")
        sources = row.get("checked_sources")
        if (
            not isinstance(sources, list)
            or not sources
            or any(not isinstance(source, str) or not source.strip() for source in sources)
        ):
            raise ValueError("dividend inventory coverage requires checked sources")
        covered.add(symbol)
    if covered != symbols:
        raise ValueError("dividend inventory coverage symbols mismatch")


def _events(
    rows: list[dict[str, Any]], symbols: set[str], window: Window, *, boundary: bool
) -> dict[tuple[str, date], dict[str, str]]:
    events: dict[tuple[str, date], dict[str, str]] = {}
    for row in rows:
        event = {field: _text(row, field) for field in _EVENT_FIELDS}
        symbol = event["symbol"]
        if symbol not in symbols:
            raise ValueError("dividend event symbol is outside reviewed coverage")
        ex_date = _date(event["ex_date"])
        record_date = _date(event["record_date"])
        payment_date = _date(event["payment_date"])
        publication_date = _date(event["publication_date"])
        if not publication_date <= record_date <= ex_date <= payment_date:
            raise ValueError(
                "dividend announcement, entitlement, ex-date and payment are out of order"
            )
        if boundary:
            if not window.start <= record_date <= window.end < ex_date:
                raise ValueError("unsupported dividend boundary outside the ex-date window")
        elif not window.start <= ex_date <= window.end:
            raise ValueError("dividend ex-date is outside the reviewed window")
        amount = _cash(event["cash_yuan_per_unit"])
        if "event_id" in row and row["event_id"] != event["notice_sha256"]:
            raise ValueError("dividend event identity conflicts with notice")
        if "amount_per_unit" in row and _cash(row["amount_per_unit"]) != amount:
            raise ValueError("dividend event amount conflicts with evidence")
        url = urlsplit(event["notice_url"])
        if url.scheme != "https" or not url.netloc or not _SHA256.fullmatch(event["notice_sha256"]):
            raise ValueError("invalid dividend notice URL or SHA-256")
        key = (symbol, ex_date)
        if key in events:
            raise ValueError("duplicate or conflicting reviewed dividend event")
        events[key] = event
    return events


def _verify_published_events(
    rows: list[dict[str, Any]], expected: dict[tuple[str, date], dict[str, str]]
) -> None:
    seen = set()
    for row in rows:
        key = (_text(row, "symbol"), _date(_text(row, "ex_date")))
        event = expected.get(key)
        if event is None or row.get("action_type") != "cash_dividend":
            raise ValueError("unexpected published dividend event")
        if key in seen:
            raise ValueError("duplicate published dividend event")
        seen.add(key)
        if (
            abs(_cash(row.get("cash_dividend")) - _cash(event["cash_yuan_per_unit"]))
            > _CASH_TOLERANCE
        ):
            raise ValueError("published dividend cash amount differs from reviewed evidence")
        if _date(_text(row, "payment_date")) != _date(event["payment_date"]):
            raise ValueError("published dividend payment date differs from reviewed evidence")
        provenance = row.get("payment_source")
        if (
            isinstance(provenance, str)
            and ":sha256:" in provenance
            and provenance.rsplit(":sha256:", 1)[1] != event["notice_sha256"]
        ):
            raise ValueError("published dividend notice hash differs from reviewed evidence")
    if seen != set(expected):
        raise ValueError("published dividends are missing reviewed events")


def write_dividend_evidence(
    *,
    source_rows: list[dict[str, Any]],
    destination: Path,
    inventory_path: Path,
    inventory_digest: str,
    actions_revision: str,
    symbols: tuple[str, ...],
    window: Window,
) -> None:
    """Write reviewed cash events in CNY per unit and their exact inventory bytes."""
    encoded = inventory_path.read_bytes()
    if hashlib.sha256(encoded).hexdigest() != inventory_digest:
        raise ValueError("dividend inventory digest mismatch")
    inventory = json.loads(encoded, object_pairs_hook=_unique_object)
    if (
        not isinstance(inventory, dict)
        or type(inventory.get("schema_version")) is not int
        or inventory["schema_version"] != 1
    ):
        raise ValueError("unsupported dividend inventory schema")
    if _text(inventory, "corporate_actions_revision") != actions_revision:
        raise ValueError("dividend inventory corporate_actions revision mismatch")
    covered = set(symbols)
    _verify_coverage(_rows(inventory, "coverage"), covered, window)
    expected = _events(_rows(inventory, "events"), covered, window, boundary=False)
    _events(_rows(inventory, "boundary_events"), covered, window, boundary=True)
    _verify_published_events(source_rows, expected)

    artifact = {
        "schema_version": 1,
        "currency": "CNY",
        "amount_basis": "per_unit",
        "events": [expected[key] for key in sorted(expected)],
    }
    (destination / "dividend-inventory.json").write_bytes(encoded)
    (destination / "dividends.json").write_text(
        json.dumps(artifact, sort_keys=True, ensure_ascii=False, indent=2) + "\n", encoding="utf-8"
    )
