"""Experimental row access to independently verified CNE daily source evidence.

The existing provider remains authoritative for replay and corporate actions until
DAL supports event rows and consumers have migrated.
"""

from __future__ import annotations

from datetime import UTC, date, datetime, time
from pathlib import Path
from typing import Any

from joseph_api import RevisionRecord

from joseph_dal.coverage import CoverageCell
from joseph_dal.row_provider import RowProviderFactory, RowProviderSpec
from joseph_dal.verify import AdmittedRevision, admit_receipt_file

from .daily_batch import _json, _normalize_source, _rows


def _cell(capability: str, row: dict[str, Any]) -> CoverageCell:
    return CoverageCell(capability, row["day"], row.get("symbol"))


def spot_bar(revision: AdmittedRevision) -> RowProviderSpec:
    """Normalize validated source bars; do not project through the legacy reader."""

    def fetch(cells: frozenset[CoverageCell]) -> list[dict[str, Any]]:
        bars, _, _ = _normalize_source(revision)
        rows = []
        for (symbol, day), bar in sorted(bars.items(), key=lambda item: (item[0][1], item[0][0])):
            if CoverageCell("spot-bar", day, symbol) in cells:
                stamp = datetime.combine(day, time(7), UTC)
                rows.append(
                    {
                        "day": day,
                        "symbol": symbol,
                        "timestamp": stamp,
                        "availability_basis": "assumed",
                        "close": bar["close"],
                        "volume": bar["volume"],
                        "asset_type": "ETF",
                    }
                )
        return rows

    return RowProviderSpec(
        provider_id="cnequity_daily_rows",
        capability_id="spot-bar",
        fields=("close", "volume", "asset_type"),
        pit_fields=(),
        cell_key=lambda row: _cell("spot-bar", row),
        fetch=fetch,
        source_identity=f"cnequity-daily-assumed:{revision.record.content_digest}",
        transports=("file",),
    )


def trading_calendar(revision: AdmittedRevision) -> RowProviderSpec:
    """Normalize the calendar from the same independently verified source bundle."""

    def fetch(cells: frozenset[CoverageCell]) -> list[dict[str, Any]]:
        _normalize_source(revision)
        flags = {
            row["trade_date"]: row["is_trading"] for row in _rows(revision, "trading_calendar")
        }
        return [
            {
                "day": day,
                "is_trading": flag,
                "timestamp": datetime.combine(day, time.min, UTC),
                "availability_basis": "assumed",
            }
            for day, flag in sorted(flags.items())
            if CoverageCell("trading-calendar", day, None) in cells
        ]

    return RowProviderSpec(
        provider_id="cnequity_calendar_rows",
        capability_id="trading-calendar",
        fields=("is_trading",),
        pit_fields=(),
        cell_key=lambda row: _cell("trading-calendar", row),
        fetch=fetch,
        source_identity=f"cnequity-calendar-assumed:{revision.record.content_digest}",
        transports=("file",),
    )


def corporate_action(revision: AdmittedRevision) -> RowProviderSpec:
    """Expose actions only when the independently recorded publication instant is known."""

    fields = (
        "event_id",
        "event_type",
        "publication_date",
        "record_date",
        "ex_date",
        "payment_date",
        "cash_dividend",
        "conversion_ratio",
    )

    def fetch(cells: frozenset[CoverageCell]) -> list[dict[str, Any]]:
        _, _, terms = _normalize_source(revision)
        inventory = _json(revision, "action-inventory.json")
        rows: list[dict[str, Any]] = []
        identities: set[str] = set()
        for symbol, evidence in inventory["symbols"].items():
            for kind, items in (
                ("dividend", evidence["events"]),
                ("conversion", evidence["conversions"]),
            ):
                for item in items:
                    identity = item.get("event_id")
                    value = item.get("publication_timestamp")
                    if (
                        not isinstance(identity, str)
                        or not identity.strip()
                        or identity in identities
                    ):
                        raise ValueError("action requires a unique source event_id")
                    identities.add(identity)
                    try:
                        stamp = datetime.fromisoformat(value)
                        if stamp.utcoffset() is None:
                            raise ValueError
                    except (ValueError, TypeError):
                        raise ValueError(
                            "action requires an explicit timezone-aware publication timestamp"
                        ) from None
                    publication = stamp.date()
                    ex = date.fromisoformat(item["ex"] if kind == "dividend" else item["day"])
                    record = date.fromisoformat(item["record"]) if kind == "dividend" else None
                    payment = date.fromisoformat(item["payment"]) if kind == "dividend" else None
                    if publication >= (record or ex):
                        raise ValueError("action publication must precede record or ex date")
                    row = {
                        "day": publication,
                        "symbol": symbol,
                        "timestamp": stamp,
                        "known_at": stamp,
                        "event_id": identity,
                        "event_type": kind,
                        "publication_date": publication,
                        "record_date": record,
                        "ex_date": ex,
                        "payment_date": payment,
                        "cash_dividend": terms[(ex, symbol)]["dividend"]
                        if kind == "dividend"
                        else None,
                        "conversion_ratio": item["split"] if kind == "conversion" else None,
                    }
                    row["missing"] = [field for field in fields if row[field] is None]
                    if _cell("corporate-action", row) in cells:
                        rows.append(row)
        return sorted(rows, key=lambda row: (row["timestamp"], row["symbol"], row["event_id"]))

    return RowProviderSpec(
        provider_id="cnequity_action_rows",
        capability_id="corporate-action",
        fields=fields,
        pit_fields=fields[1:],
        cell_key=lambda row: _cell("corporate-action", row),
        fetch=fetch,
        source_identity=f"cnequity-action:{revision.record.content_digest}",
        transports=("file",),
    )


def _source(root: str, receipt: str, expected_record: str) -> AdmittedRevision:
    source, expected = Path(root), Path(expected_record)
    if not source.is_absolute() or not expected.is_absolute():
        raise ValueError("source and independent expected record must be absolute")
    if expected.resolve().is_relative_to(source.resolve()):
        raise ValueError("expected record must be outside the source")
    if expected.samefile(source / receipt):
        raise ValueError("expected record must be independent of the source receipt")
    pin = RevisionRecord.model_validate_json(expected.read_text())
    return admit_receipt_file(source, receipt, pin)


def spot_bar_source(*, root: str, receipt: str, expected_record: str) -> RowProviderSpec:
    return spot_bar(_source(root, receipt, expected_record))


def calendar_source(*, root: str, receipt: str, expected_record: str) -> RowProviderSpec:
    return trading_calendar(_source(root, receipt, expected_record))


def action_source(*, root: str, receipt: str, expected_record: str) -> RowProviderSpec:
    return corporate_action(_source(root, receipt, expected_record))


DAL_PROVIDERS = {
    "cnequity_daily_rows": RowProviderFactory("cnequity_daily_rows", "spot-bar", spot_bar_source),
    "cnequity_action_rows": RowProviderFactory(
        "cnequity_action_rows", "corporate-action", action_source
    ),
    "cnequity_calendar_rows": RowProviderFactory(
        "cnequity_calendar_rows", "trading-calendar", calendar_source
    ),
}

cnequity_daily_rows = DAL_PROVIDERS["cnequity_daily_rows"]
cnequity_calendar_rows = DAL_PROVIDERS["cnequity_calendar_rows"]

cnequity_action_rows = DAL_PROVIDERS["cnequity_action_rows"]
