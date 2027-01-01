"""Catalog-bound daily views shared by consumers of one admitted session."""

from __future__ import annotations

import json
from collections.abc import Callable, Iterator, Mapping
from copy import deepcopy
from dataclasses import dataclass, replace
from datetime import date, datetime
from threading import Lock
from typing import TYPE_CHECKING, Any

from joseph_api.symbol_utils import extract_variety_and_date

from joseph_dal.contract_binding import is_canonical_product_name
from joseph_dal.coverage import Coverage, CoverageCell
from joseph_dal.preflight import GapError, PreflightResult, _cells
from joseph_dal.row_provider import missing_required_fields
from joseph_dal.streaming import ScopedRevision, Stream, _decode_scoped, open_stream
from joseph_dal.universe_filter import DataDemand, admitted_catalog, revision_identity

if TYPE_CHECKING:
    from joseph_dal.admission import AdmissionRequest, AdmittedCandidate


def needs_daily_catalog(capability: str, cells: frozenset[CoverageCell]) -> bool:
    return capability == "future-bar" and any(
        is_canonical_product_name(cell.symbol) for cell in cells
    )


def _visible(clock: Any, cutoff: datetime) -> bool:
    return isinstance(clock, datetime) and clock.utcoffset() is not None and clock <= cutoff


def _metadata_clocks_valid(row: dict[str, Any], cutoff: datetime) -> bool:
    clocks = row.get("field_known_at")
    if not isinstance(clocks, dict):
        return False
    for field in ("symbol", "product", "listing_date", "maturity_date"):
        if field == "listing_date" and row.get(field) is None and field in row.get("missing", ()):
            continue
        clock = clocks.get(field)
        if not isinstance(clock, datetime) or clock.utcoffset() is None or clock > cutoff:
            return False
    return True


def is_research_catalog(result: PreflightResult, cell: CoverageCell) -> bool:
    from joseph_dal.row_registration import is_research_catalog_provider
    from joseph_dal.row_store import CATALOG_MEMBERS_PATH

    covering = [item for item in result.revisions if cell in item.scope]
    return (
        len(covering) == 1
        and is_research_catalog_provider(covering[0].provider)
        and any(f.path == CATALOG_MEMBERS_PATH for f in covering[0].revision.record.files)
    )


def _active_on(row: Mapping[str, Any], day: date | None) -> bool:
    if day is None:
        return False
    listing = row["listing_date"]
    return bool((listing is None or listing <= day) and day <= row["maturity_date"])


def daily_catalog(
    result: PreflightResult, cell: CoverageCell, cutoff: datetime
) -> tuple[list[Any], tuple[str, ...]]:
    from joseph_dal.schemas import CONTRACT_CATALOG_V2

    if (
        cell.capability_id != "future-contract-catalog"
        or type(cell.day) is not date
        or not is_canonical_product_name(cell.symbol)
    ):
        raise ValueError("expected session product catalog")
    research = is_research_catalog(result, cell)
    rows, identities = admitted_catalog(result, cell, cutoff)
    if json.loads(identities[0])["schema_version"] != CONTRACT_CATALOG_V2.schema_version:
        raise ValueError("expected v2 catalog")
    seen = set()
    for row in rows:
        if row["symbol"] in seen:
            raise ValueError("duplicate daily catalog contract")
        seen.add(row["symbol"])
        exchange, suffix = row["symbol"].split(".", 1)
        variety, _ = extract_variety_and_date(suffix)
        if (
            f"{exchange}.{variety}" != cell.symbol
            or row["product"] != cell.symbol
            or row.get("day", cell.day) != cell.day
            or not _visible(row.get("known_at"), cutoff)
            or not _metadata_clocks_valid(row, cutoff)
            or (
                type(row["listing_date"]) is not date
                and not (
                    research
                    and row["listing_date"] is None
                    and "listing_date" in row.get("missing", ())
                )
            )
            or type(row["maturity_date"]) is not date
            or (row["listing_date"] is not None and row["listing_date"] > row["maturity_date"])
            or set(missing_required_fields(CONTRACT_CATALOG_V2, row))
            - ({"listing_date"} if research else set())
        ):
            raise ValueError("invalid daily catalog membership")
    return rows, identities


@dataclass(frozen=True)
class DailyFact:
    cell: CoverageCell
    source_cell: CoverageCell
    row: dict[str, Any]
    catalog_identity: str
    source_identity: str
    event_at: datetime


@dataclass(frozen=True)
class DailyCoverage:
    rows: dict[CoverageCell, tuple[DailyFact, ...]]
    gaps: dict[CoverageCell, frozenset[CoverageCell]]


class _CheckedReader:
    def __init__(
        self, provider: Any, product: CoverageCell, roster: frozenset[CoverageCell]
    ) -> None:
        self.roster = roster
        self.provider = provider
        self.product = product

    def iter_events_scoped(
        self, revision: Any, capability: str, *, cells: frozenset[CoverageCell]
    ) -> Iterator[tuple[CoverageCell, datetime, Any]]:
        for cell, ts, row in _decode_scoped(self.provider, revision, capability, cells):
            if cell in cells:
                physical = CoverageCell("future-bar", cell.day, row.get("symbol"))
                if (
                    physical not in self.roster
                    or (cell == self.product and row.get("subject") != cell.symbol)
                    or (cell != self.product and physical != cell)
                    or row.get("day") != cell.day
                    or row.get("product") != self.product.symbol
                    or row.get("subject", cell.symbol) not in (cell.symbol, self.product.symbol)
                    or row.get("availability_basis") == "assumed"
                ):
                    raise ValueError("daily row identity or availability mismatch")
                yield cell, ts, (physical, cell, row)


class DailyBars:
    """One request group, pinned to a catalog revision and bar source."""

    def __init__(
        self, catalog: PreflightResult, cell: CoverageCell, cutoff: datetime, source: str
    ) -> None:
        rows, identities = daily_catalog(catalog, cell, cutoff)
        self._catalog_identity = identities[0]
        self._product = CoverageCell("future-bar", cell.day, cell.symbol)
        self._source = source
        self._cutoff = cutoff
        self._roster = frozenset(
            CoverageCell("future-bar", cell.day, row["symbol"])
            for row in rows
            if _active_on(row, cell.day)
        )
        self._facts: dict[CoverageCell, DailyFact] = {}
        self._lock = Lock()

    def _read(
        self, result: PreflightResult, needed: frozenset[CoverageCell]
    ) -> dict[CoverageCell, DailyFact]:
        from joseph_dal.contract_binding import contract_binding_scope

        with contract_binding_scope(None):
            return self._read_isolated(result, needed)

    def _read_isolated(
        self, result: PreflightResult, needed: frozenset[CoverageCell]
    ) -> dict[CoverageCell, DailyFact]:
        from joseph_dal.schemas import CONTRACT_DAY_V2

        if not isinstance(result, PreflightResult):
            raise TypeError("missing daily preflight")
        pending: dict[CoverageCell, DailyFact] = {}
        for scoped in result.revisions:
            record = scoped.revision.record
            coverage = scoped.provider.coverage(scoped.revision)
            if (
                record.capability_id != "future-bar"
                or record.source != self._source
                or record.schema_version != CONTRACT_DAY_V2.schema_version
                or not isinstance(coverage, Coverage)
                or not coverage.supported
                or coverage.source != record.source
                or coverage.schema_version != record.schema_version
            ):
                raise ValueError("daily revision or coverage mismatch")
            scope = (scoped.scope & coverage.cells & (needed | {self._product})) - result.gaps
            reader = _CheckedReader(scoped.provider, self._product, self._roster)
            stream: Stream[Any, Any] = open_stream(
                [ScopedRevision(scoped.revision, scope, reader)],
                "future-bar",
                isolate_binding=True,
            )
            try:
                while (event_at := stream.peek()) is not None:
                    cell, source_cell, row = stream.next()
                    if cell not in needed or cell in result.gaps:
                        continue
                    if cell in pending:
                        raise ValueError("overlapping daily revisions")
                    pending[cell] = DailyFact(
                        cell,
                        source_cell,
                        deepcopy(row),
                        self._catalog_identity,
                        revision_identity(record),
                        event_at,
                    )
            finally:
                stream.close()
        return pending

    def prepare(
        self,
        demand: DataDemand,
        admit: Callable[[frozenset[CoverageCell]], PreflightResult],
        *,
        cutoff: datetime | None = None,
    ) -> DailyCoverage:
        """Dispatch only missing physical cells and credit complete original views."""
        from joseph_dal.schemas import CONTRACT_DAY_V2

        cutoff = cutoff or self._cutoff
        if cutoff < self._cutoff or demand.items - self._roster - {self._product}:
            raise ValueError("outside daily catalog scope")
        views = {
            cell: self._roster if cell == self._product else frozenset({cell})
            for cell in demand.items
        }
        needed = frozenset(c for group in views.values() for c in group)
        with self._lock:
            missing = frozenset(needed.difference(self._facts))
            if missing:
                fresh = self._read(admit(missing), missing)
                self._facts.update(
                    {
                        cell: fact
                        for cell, fact in fresh.items()
                        if not missing_required_fields(CONTRACT_DAY_V2, fact.row)
                    }
                )
            available = {
                cell
                for cell in needed
                if cell in self._facts
                and self._facts[cell].event_at <= cutoff
                and all(
                    _visible(self._facts[cell].row.get("field_known_at", {}).get(field), cutoff)
                    for field in CONTRACT_DAY_V2.pit_fields
                )
            }
            rows = {}
            gaps = {}
            for cell, group in views.items():
                if group - available:
                    gaps[cell] = group - available
                else:
                    rows[cell] = tuple(
                        deepcopy(self._facts[c])
                        for c in sorted(group, key=lambda c: c.symbol or "")
                    )
            return DailyCoverage(rows, gaps)

    def observations(
        self,
        cells: frozenset[CoverageCell],
        catalog_identities: tuple[str, ...],
        *,
        cutoff: datetime | None = None,
    ) -> tuple[list[Any], tuple[str, ...]]:
        if catalog_identities != (self._catalog_identity,) or cells - self._roster:
            raise ValueError("daily catalog mismatch")
        cutoff = cutoff or self._cutoff
        if cutoff.utcoffset() is None or cutoff < self._cutoff:
            raise ValueError("outside daily cutoff scope")
        with self._lock:
            rows = []
            identities = set()
            for cell in cells:
                fact = self._facts[cell]
                if fact.event_at > cutoff:
                    raise ValueError("daily event after cutoff")
                identities.add(fact.source_identity)
                row = fact.row
                rows.append(
                    {
                        "symbol": cell.symbol,
                        **{
                            field: {
                                "value": row[field],
                                "known_at": row.get("field_known_at", {}).get(field),
                            }
                            for field in ("close", "volume", "open_interest")
                        },
                    }
                )
            return rows, tuple(sorted(identities))


class _DailyViewReader:
    """Expose a logical scope while decoding each physical coordinate once."""

    def __init__(self, provider: Any, views: dict[CoverageCell, frozenset[CoverageCell]]) -> None:
        self.provider = provider
        self.views = views

    def iter_events_scoped(
        self, revision: Any, capability: str, *, cells: frozenset[CoverageCell]
    ) -> Iterator[tuple[CoverageCell, datetime, Any]]:
        subjects = {physical: cell for cell in cells for physical in self.views[cell]}
        # When both views are requested the product includes the physical row.
        for cell in cells:
            if is_canonical_product_name(cell.symbol):
                subjects.update(dict.fromkeys(self.views[cell], cell))
        for physical, ts, row in _decode_scoped(
            self.provider, revision, capability, frozenset(subjects)
        ):
            if physical in subjects:
                key = subjects[physical]
                yield key, ts, {**row, "subject": key.symbol}


@dataclass(frozen=True)
class DailyViews:
    members: dict[CoverageCell, frozenset[CoverageCell]]
    gaps: dict[CoverageCell, frozenset[CoverageCell]]
    groups: dict[CoverageCell, DailyBars]

    def diagnostics(self) -> list[dict[str, Any]]:
        return [
            {"view": _cells([cell])[0], "missing": _cells(self.gaps[cell])}
            for cell in sorted(self.gaps, key=lambda cell: (str(cell.day), str(cell.symbol)))
        ]

    def scoped(
        self, scoped: ScopedRevision[Any], requested: frozenset[CoverageCell]
    ) -> ScopedRevision[Any]:
        views = {
            cell: self.members[cell] & scoped.scope
            for cell in requested
            if self.members[cell] & scoped.scope
        }
        return ScopedRevision(
            scoped.revision, frozenset(views), _DailyViewReader(scoped.provider, views)
        )


class DailyPlan:
    """Expand before normal preflight, build logical views after policy validation."""

    def __init__(
        self, catalog: PreflightResult, requested: frozenset[CoverageCell], cutoff: datetime | None
    ) -> None:
        from joseph_dal.futures_schema import _product_for_symbol

        if cutoff is None:
            raise ValueError("daily product admission requires a cutoff")
        self.cutoff = cutoff
        self.catalog = catalog
        self.requested = requested
        self.groups: dict[CoverageCell, set[CoverageCell]] = {}
        self.members: dict[CoverageCell, frozenset[CoverageCell]] = {}
        for cell in requested:
            product = CoverageCell("future-bar", cell.day, _product_for_symbol(cell.symbol or ""))
            self.groups.setdefault(product, set()).add(cell)
        for product, cells in self.groups.items():
            if product not in cells:
                for cell in cells:
                    self.members[cell] = frozenset({cell})
                continue
            rows, _ = daily_catalog(
                catalog,
                CoverageCell("future-contract-catalog", product.day, product.symbol),
                cutoff,
            )
            roster = frozenset(
                CoverageCell("future-bar", product.day, row["symbol"])
                for row in rows
                if _active_on(row, product.day)
            )
            if not roster or cells - roster - {product}:
                raise ValueError("daily demand outside admitted catalog")
            for cell in cells:
                self.members[cell] = roster if cell == product else frozenset({cell})
        self.physical = frozenset(c for group in self.members.values() for c in group)

    @staticmethod
    def verify_replay(
        manifest: Mapping[str, Any] | None, binding: Mapping[str, Any] | None
    ) -> None:
        if manifest is None:
            return
        previous = manifest.get("catalog_binding")
        if (
            not isinstance(previous, Mapping)
            or not isinstance(previous.get("catalog"), Mapping)
            or binding is None
            or previous["catalog"].get("revisions") != binding["catalog"]["revisions"]
            or previous.get("binding") != binding["binding"]
        ):
            raise ValueError("daily replay catalog binding mismatch")

    def views(self, result: PreflightResult, source: str) -> DailyViews:
        groups = {}
        gaps = {}
        for product, cells in self.groups.items():
            if product not in cells:
                gaps.update({cell: frozenset({cell}) for cell in cells & result.gaps})
                continue
            bars = DailyBars(
                self.catalog,
                CoverageCell("future-contract-catalog", product.day, product.symbol),
                self.cutoff,
                source,
            )
            coverage = bars.prepare(DataDemand(frozenset(cells)), lambda _: result)
            gaps.update(coverage.gaps)
            groups[product] = bars
        return DailyViews(self.members, gaps, groups)

    def logical_gap(self, error: GapError) -> GapError:
        missing = {cell for cell, group in self.members.items() if group & error.gaps}
        if not missing:
            return GapError(error.gaps, payload=error.payload)
        details = {
            **error.payload,
            "missing_cells": _cells(missing),
            "physical_gaps": _cells(error.gaps),
        }
        logical = GapError(missing, payload=details)
        logical.manifest = error.manifest
        return logical

    def project(
        self, request: AdmissionRequest, candidates: list[AdmittedCandidate]
    ) -> list[AdmittedCandidate]:
        from joseph_dal.admission import AdmissionError

        logical = []
        for candidate in candidates:
            source = request.providers[candidate.provider_id].capabilities["future-bar"].source
            try:
                views = self.views(candidate.result, source)
            except (ValueError, TypeError, KeyError) as exc:
                raise AdmissionError("invalid admitted daily view") from exc
            if views.gaps and not request.allow_partial:
                raise GapError(
                    views.gaps,
                    payload={
                        "physical_gaps": _cells({c for group in views.gaps.values() for c in group})
                    },
                )
            logical.append(replace(candidate, gaps=frozenset(views.gaps), daily_views=views))
        return logical
