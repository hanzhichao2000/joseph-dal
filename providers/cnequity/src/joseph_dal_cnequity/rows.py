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
from joseph_dal.row_provider import (
    RowProviderFactory,
    RowProviderSpec,
    _daily_time,
    _historical_daily,
    china_daily_availability,
)
from joseph_dal.verify import AdmittedRevision, admit_receipt_file

from .daily_batch import DAILY_CLOCK_ALIASES, UNMAPPED_DAILY_CLOCKS, _json, _normalize_source, _rows


def _cell(capability: str, row: dict[str, Any]) -> CoverageCell:
    return CoverageCell(capability, row["day"], row.get("symbol"))


def _historical_clocks(
    revision: AdmittedRevision | None,
    day: date,
    raw: dict[str, Any],
    trusted: bool,
    verified_paths: set[str],
) -> dict[str, Any]:
    if any(raw.get(key) is not None for key in UNMAPPED_DAILY_CLOCKS):
        raise ValueError("unsupported source clock field cannot be discarded")
    for alias, key in DAILY_CLOCK_ALIASES.items():
        if raw.get(alias) is None:
            continue
        if raw.get(key) is not None and _daily_time(raw[key], key) != _daily_time(
            raw[alias], alias
        ):
            raise ValueError(f"conflicting source clocks for {key}")
        raw = {**raw, key: raw[alias]}
    extended = any(key.startswith("historical_") for key in raw)
    status = raw.get("historical_publication_status", None if extended else "unknown")
    observation_status = raw.get("historical_observation_status", None if extended else "unknown")
    if status is None or observation_status is None:
        raise ValueError("explicit historical clock statuses are required")
    if status == "lost" or observation_status == "lost":
        raise ValueError("historical clock evidence was lost")
    if status not in ("unknown", "verified") or observation_status not in ("unknown", "recorded"):
        raise ValueError("invalid historical clock status")
    publication = raw.get("historical_publication_at")
    proof = raw.get("historical_publication_evidence")
    if status == "unknown" and (publication is not None or proof is not None):
        raise ValueError("unknown publication cannot carry evidence")
    if status == "verified":
        if not trusted or revision is None:
            raise ValueError("publication evidence requires explicit source trust")
        if not isinstance(proof, str) or not proof.strip():
            raise ValueError("publication evidence path is required")
        if proof not in verified_paths:
            with revision.open_verified(proof) as file:
                while file.read(1024 * 1024):
                    pass
            verified_paths.add(proof)
    if raw.get("publication_timestamp") is not None:
        reported = _daily_time(raw["publication_timestamp"], "publication")
        if status == "verified" and reported != _daily_time(publication, "publication"):
            raise ValueError("conflicting publication evidence")
        if status == "unknown":
            status, publication = "reported", raw["publication_timestamp"]
    observed = raw.get("historical_observed_at")
    if observation_status == "unknown" and observed is not None:
        raise ValueError("unknown observation cannot carry a timestamp")
    if raw.get("observed_at") is not None:
        original = _daily_time(raw["observed_at"], "observation")
        if observation_status == "recorded" and original != _daily_time(observed, "observation"):
            raise ValueError("conflicting observation evidence")
        if observation_status == "unknown":
            observation_status, observed = "recorded", raw["observed_at"]
    result: dict[str, Any] = {
        "research_convention": "china-daily-18-v1",
        "bar_timestamp": datetime.combine(day, time(7), UTC),
        "source_publication_status": status,
        "source_publication_at": publication,
        "source_publication_evidence": proof,
        "source_observation_status": observation_status,
        "source_observed_at": observed,
    }
    if observation_status == "recorded":
        result["observed_at"] = _daily_time(observed, "observation")
    if raw.get("fetched_at") is not None:
        result["source_fetched_at"] = _daily_time(raw["fetched_at"], "fetched_at")
    if raw.get("known_at") is not None:
        result["source_known_at"] = _daily_time(raw["known_at"], "known_at")
    visible, basis = china_daily_availability({"day": day, **result})
    return {
        **result,
        "timestamp": visible,
        "known_at": visible,
        "availability_basis": "assumed" if basis == "assumed-shanghai-18" else basis,
        "availability_convention": basis,
        "research_available_at": visible.isoformat(),
        "research_available_basis": basis,
    }


def historical_visible(row: dict[str, Any], cutoff: datetime) -> bool:
    """Check a normalized historical daily row at a timezone-aware cutoff."""
    cutoff = _daily_time(cutoff, "cutoff")
    stamp = _daily_time(row.get("timestamp"), "timestamp")
    if not _historical_daily("spot-bar", row, stamp):
        raise ValueError("explicit historical research row required")
    return stamp <= cutoff


def spot_bar(
    revision: AdmittedRevision,
    *,
    historical_research: bool = False,
    trust_source_publication: bool = False,
) -> RowProviderSpec:
    """Normalize validated historical daily bars and retain source clock evidence."""
    if type(historical_research) is not bool or type(trust_source_publication) is not bool:
        raise ValueError("historical research and publication trust must be booleans")
    if trust_source_publication and not historical_research:
        raise ValueError("publication trust is only valid in historical research mode")

    def fetch(cells: frozenset[CoverageCell]) -> list[dict[str, Any]]:
        bars, _, _ = _normalize_source(revision, include_historical_clocks=True)
        rows = []
        verified_paths: set[str] = set()
        for (symbol, day), bar in sorted(bars.items(), key=lambda item: (item[0][1], item[0][0])):
            if CoverageCell("spot-bar", day, symbol) in cells:
                row = {
                    "day": day,
                    "symbol": symbol,
                    **_historical_clocks(
                        revision,
                        day,
                        bar["_historical_clocks"],
                        trust_source_publication,
                        verified_paths,
                    ),
                    "close": bar["close"],
                    "volume": bar["volume"],
                    "asset_type": "ETF",
                }
                rows.append(row)
        return rows

    identity = "cnequity-daily-historical-18-v2-" + (
        "trusted" if trust_source_publication else "explicit" if historical_research else "default"
    )
    return RowProviderSpec(
        provider_id="cnequity_daily_rows",
        capability_id="spot-bar",
        fields=("close", "volume", "asset_type"),
        pit_fields=("close",),
        cell_key=lambda row: _cell("spot-bar", row),
        fetch=fetch,
        source_identity=f"{identity}:{revision.record.content_digest}",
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


def spot_bar_source(
    *,
    root: str,
    receipt: str,
    expected_record: str,
    historical_research: bool = False,
    trust_source_publication: bool = False,
) -> RowProviderSpec:
    return spot_bar(
        _source(root, receipt, expected_record),
        historical_research=historical_research,
        trust_source_publication=trust_source_publication,
    )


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
