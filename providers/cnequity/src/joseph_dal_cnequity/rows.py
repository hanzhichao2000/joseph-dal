"""Row-provider specifications backed by independently admitted CNE revisions."""

from __future__ import annotations

from collections.abc import Callable, Iterable
from datetime import UTC, datetime, time
from typing import Any

from joseph_dal.coverage import CoverageCell
from joseph_dal.row_provider import RowProviderSpec
from joseph_dal.verify import AdmittedRevision

from .daily_batch import CnequityDailyBatchProvider
from .etf_replay import CnequityEtfDecoder
from .index_constituents import CnequityIndexConstituentsProvider


def _cell(capability: str, row: dict[str, Any]) -> CoverageCell:
    return CoverageCell(capability, row["day"], row.get("symbol"))


def _spec(
    provider: str,
    capability: str,
    fields: tuple[str, ...],
    pit: tuple[str, ...],
    fetch: Callable[[frozenset[CoverageCell]], Iterable[dict[str, Any]]],
    *,
    projected_from: tuple[str, ...] = (),
    source_identity: str,
    history_mode: str = "by_date",
) -> RowProviderSpec:
    return RowProviderSpec(
        provider_id=provider,
        capability_id=capability,
        fields=fields,
        pit_fields=pit,
        cell_key=lambda row: _cell(capability, row),
        fetch=fetch,
        projected_from=projected_from,
        source_identity=source_identity,
        history_mode=history_mode,  # type: ignore[arg-type]
    )


def daily_bars(revision: AdmittedRevision) -> RowProviderSpec:
    """Project the validated legacy daily snapshot into DAL's row admission path."""

    def fetch(cells: frozenset[CoverageCell]) -> Iterable[dict[str, Any]]:
        for _, _, row in CnequityDailyBatchProvider.iter_events_scoped(
            revision, "daily_bars", cells=cells
        ):
            yield {**row, "day": datetime.fromisoformat(row["day"]).date()}

    return _spec(
        "cnequity_daily_rows",
        "daily_bars",
        ("close", "volume", "asset_type"),
        ("close",),
        fetch,
        source_identity=f"cnequity-daily:{revision.record.content_digest}",
    )


def trading_calendar(revision: AdmittedRevision) -> RowProviderSpec:
    """Expose the validated calendar embedded in a pinned ETF bundle."""

    def fetch(cells: frozenset[CoverageCell]) -> Iterable[dict[str, Any]]:
        for row in CnequityEtfDecoder.calendar(revision):
            day = row["trade_date"]
            if CoverageCell("trading_calendar", day, None) in cells:
                yield {
                    "day": day,
                    "is_trading": row["is_trading"],
                    "timestamp": datetime.combine(day, time.min, UTC),
                }

    return _spec(
        "cnequity_calendar_rows",
        "trading_calendar",
        ("is_trading",),
        ("is_trading",),
        fetch,
        source_identity=f"cnequity-calendar:{revision.record.content_digest}",
    )


def index_constituents(revision: AdmittedRevision) -> RowProviderSpec:
    """Preserve snapshot evidence without asserting point-in-time completeness."""

    def fetch(cells: frozenset[CoverageCell]) -> Iterable[dict[str, Any]]:
        for cell, stamp, observation in CnequityIndexConstituentsProvider.iter_events(
            revision, "index_constituents"
        ):
            if cell in cells:
                yield {
                    "day": cell.day,
                    "symbol": cell.symbol,
                    "timestamp": stamp,
                    "provider_code": observation.provider_code,
                    "membership": observation.membership.model_dump(mode="python"),
                    "weights": None,
                    "missing": ["weights"],
                }

    return _spec(
        "cnequity_index_rows",
        "index_constituents",
        ("provider_code", "membership", "weights"),
        ("membership", "weights"),
        fetch,
        source_identity=f"cnequity-index:{revision.record.content_digest}",
        history_mode="snapshot_with_backfill",
    )
