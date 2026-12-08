"""Exact coverage cells and source-isolated gap calculation."""

from __future__ import annotations

from collections.abc import Iterable
from dataclasses import dataclass
from datetime import date, datetime


@dataclass(frozen=True)
class CoverageCell:
    capability_id: str
    day: date | None
    symbol: str | None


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
