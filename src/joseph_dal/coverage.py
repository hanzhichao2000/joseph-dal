"""Exact coverage cells and source-isolated gap calculation."""

from __future__ import annotations

from collections.abc import Iterable
from dataclasses import dataclass
from datetime import date, datetime

from joseph_dal.capability_ids import (
    LEGACY_EXPLICIT_MINUTE_IDS,
    LEGACY_MINUTE_INTERVALS,
    MINUTE_CAPABILITY_IDS,
)


@dataclass(frozen=True)
class CoverageCell:
    capability_id: str
    day: date | None
    symbol: str | None
    interval: int | None = None

    def __post_init__(self) -> None:
        if self.capability_id in MINUTE_CAPABILITY_IDS | LEGACY_EXPLICIT_MINUTE_IDS:
            if type(self.interval) is not int or self.interval <= 0:
                raise ValueError(
                    f"minute interval must be a positive integer, got {self.interval!r}"
                )
        elif self.capability_id in LEGACY_MINUTE_INTERVALS:
            # Historical implied-interval identities keep their receipt shape; an explicit
            # demand cell may carry a positive interval for admission to validate at 5.
            if self.interval is not None and (type(self.interval) is not int or self.interval <= 0):
                raise ValueError(
                    f"minute interval must be a positive integer, got {self.interval!r}"
                )
        elif self.interval is not None:
            raise ValueError(f"interval is not valid for capability {self.capability_id!r}")


@dataclass(frozen=True)
class CatalogCompleteness:
    cell: CoverageCell
    revision_id: str
    content_digest: str
    known_at: datetime


@dataclass(frozen=True)
class Coverage:
    source: str
    schema_version: str
    cells: frozenset[CoverageCell]
    supported: bool
    complete: bool = False
    catalog_completeness: tuple[CatalogCompleteness, ...] = ()


def coverage_gaps(
    demand: Iterable[CoverageCell],
    coverage: Iterable[Coverage],
    *,
    source: str,
    schema_version: str,
) -> set[CoverageCell]:
    remaining = set(demand)
    for item in coverage:
        if item.source != source or item.schema_version != schema_version:
            raise ValueError("coverage source or schema mismatch")
        if item.supported:
            remaining.difference_update(item.cells)
    return remaining
