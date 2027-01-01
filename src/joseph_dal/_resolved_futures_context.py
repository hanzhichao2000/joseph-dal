"""Construct internal resolved windows from already prepared admission groups.

The caller owns the original selection and its admitted selection context.
No provider or Universe selection is invoked by this module.
"""

from collections.abc import Mapping, Sequence
from copy import deepcopy
from dataclasses import dataclass
from datetime import date, datetime
from itertools import pairwise
from typing import Any, Literal

from joseph_dal._futures_market import _build_market_inputs
from joseph_dal._selection import parse_selector
from joseph_dal.admission import (
    AdmissionRequest,
    AdmissionResult,
    AdmittedCandidate,
    AdmittedWindow,
    admit_capabilities,
)
from joseph_dal.coverage import CoverageCell
from joseph_dal.daily_selection import DailyBars, _active_on, daily_catalog, is_research_catalog
from joseph_dal.ranked_futures import (
    RankedFuturesError,
    _bind_resolution_window,
    _window_from_resolutions,
)
from joseph_dal.universe_filter import DataDemand, NormalNull, Resolved, revision_identity


def _unique_candidate(window: AdmittedWindow, cell: CoverageCell) -> AdmittedCandidate:
    if cell.day is None:
        raise ValueError("expected dated admission")
    if cell not in window.demand:
        raise RankedFuturesError(cell.day, "admission_scope")
    matches = [candidate for candidate in window.candidates if cell in candidate.scope]
    if len(matches) != 1:
        raise RankedFuturesError(cell.day, "ambiguous_admission")
    return matches[0]


@dataclass(frozen=True)
class _CatalogView:
    admission: AdmissionResult
    cell: CoverageCell
    cutoff: datetime
    rows: Any
    snapshot: Any
    identities: tuple[str, ...]
    research: bool


def _capture_catalog(
    admission: AdmissionResult, product: str, day: date, cutoff: datetime
) -> _CatalogView:
    """Retain one validated catalog read before consuming prepared facts."""
    cell = CoverageCell("future-contract-catalog", day, product)
    _unique_candidate(admission.window("future-contract-catalog"), cell)
    _, catalog = admission.scoped("future-contract-catalog", {cell})
    rows, identities = daily_catalog(catalog, cell, cutoff)
    return _CatalogView(
        admission,
        cell,
        cutoff,
        rows,
        deepcopy(rows),
        identities,
        is_research_catalog(catalog, cell),
    )


def _catalog_identities(admission: AdmissionResult, cell: CoverageCell) -> tuple[str, ...]:
    if cell.day is None:
        raise ValueError("expected dated catalog")
    window = admission.window("future-contract-catalog")
    _unique_candidate(window, cell)
    catalog = window.select({cell})
    ids = tuple(sorted(revision_identity(item.revision.record) for item in catalog.revisions))
    if len(ids) != 1:
        raise RankedFuturesError(cell.day, "catalog_identity")
    return ids


def _prepared(admission: AdmissionResult, product: str, day: date, cutoff: datetime) -> Any:
    """Recover only the uniquely assigned, already prepared physical facts."""
    product_cell = CoverageCell("future-bar", day, product)
    catalog_cell = CoverageCell("future-contract-catalog", day, product)
    window = admission.window("future-bar")
    catalog_window = admission.window("future-contract-catalog")
    if window.context is None or window.context.cutoff != cutoff:
        raise RankedFuturesError(day, "admission_cutoff")
    candidate = _unique_candidate(window, product_cell)
    _unique_candidate(catalog_window, catalog_cell)
    views = candidate.daily_views
    if views is None or product_cell not in views.groups or product_cell in views.gaps:
        raise RankedFuturesError(day, "missing_daily_view")
    group = views.groups[product_cell]
    if (
        not isinstance(group, DailyBars)
        or group._product != product_cell
        or group._cutoff != cutoff
    ):
        raise RankedFuturesError(day, "daily_identity")

    def no_admit(_: frozenset[CoverageCell]) -> Any:
        raise RankedFuturesError(day, "unprepared_facts")

    coverage = group.prepare(DataDemand(frozenset({product_cell})), no_admit, cutoff=cutoff)
    facts = coverage.rows.get(product_cell)
    if coverage.gaps or facts is None or not facts:
        raise RankedFuturesError(day, "unprepared_facts")
    catalog_ids = _catalog_identities(admission, catalog_cell)
    physical = views.members.get(product_cell)
    if physical is None or {fact.cell for fact in facts} != set(physical):
        raise RankedFuturesError(day, "physical_coverage")
    chosen: dict[int, Any] = {}
    for fact in facts:
        if (
            fact.catalog_identity != catalog_ids[0]
            or fact.cell != fact.source_cell
            or fact.cell.capability_id != "future-bar"
            or fact.cell.day != day
            or fact.row.get("symbol") != fact.cell.symbol
            or fact.row.get("product") != product
        ):
            raise RankedFuturesError(day, "fact_identity")
        matches = [
            scoped
            for scoped in candidate.result.revisions
            if fact.cell in scoped.scope
            and revision_identity(scoped.revision.record) == fact.source_identity
        ]
        # Reject overlapping physical allocations even if only one happens to
        # have the expected identity. Never choose the first matching revision.
        covering = [
            scoped
            for possible in window.candidates
            for scoped in possible.result.revisions
            if fact.cell in scoped.scope
        ]
        if len(matches) != 1 or len(covering) != 1:
            raise RankedFuturesError(day, "physical_allocation")
        chosen[id(matches[0])] = matches[0]
    revisions = tuple(chosen.values())
    identities = tuple(sorted({fact.source_identity for fact in facts}))
    if len(identities) != len(revisions):
        raise RankedFuturesError(day, "physical_allocation")
    return facts, catalog_ids, revisions, identities


def _physical_prepared(
    admission: AdmissionResult,
    product: str,
    day: date,
    cutoff: datetime,
    catalog: _CatalogView,
    group: DailyBars | None,
) -> Any:
    """Prepare exact physical demand from the complete admitted catalog once."""
    window = admission.window("future-bar")
    if window.context is None or window.context.cutoff != cutoff:
        raise RankedFuturesError(day, "admission_cutoff")
    if catalog.admission is not admission or catalog.cutoff != cutoff:
        raise RankedFuturesError(day, "catalog_binding")
    cells = set()
    for row in catalog.rows:
        # daily_catalog has verified any explicit research membership and its clocks.
        if _active_on(row, day):
            cells.add(CoverageCell("future-bar", day, row["symbol"]))
    if not cells or window.demand != frozenset(cells):
        raise RankedFuturesError(day, "physical_coverage")
    selected = []
    for cell in sorted(cells, key=lambda item: item.symbol or ""):
        candidate = _unique_candidate(window, cell)
        matches = [rev for rev in candidate.result.revisions if cell in rev.scope]
        all_matches = [
            rev
            for other in window.candidates
            for rev in other.result.revisions
            if cell in rev.scope
        ]
        if len(matches) != 1 or len(all_matches) != 1:
            raise RankedFuturesError(day, "physical_allocation")
        selected.append((cell, matches[0]))
    revisions = tuple({id(item): item for _, item in selected}.values())
    sources = {item.revision.record.source for item in revisions}
    identities = tuple(sorted({revision_identity(item.revision.record) for item in revisions}))
    if len(sources) != 1 or len(identities) != len(revisions):
        raise RankedFuturesError(day, "physical_allocation")
    catalog_cell = CoverageCell("future-contract-catalog", day, product)
    cat_ids = _catalog_identities(admission, catalog_cell)
    if cat_ids != catalog.identities:
        raise RankedFuturesError(day, "catalog_binding")
    if group is None:
        _, admitted_catalog = admission.scoped("future-contract-catalog", {catalog_cell})
        group = DailyBars(admitted_catalog, catalog_cell, cutoff, next(iter(sources)))
        physical = window.select(cells)
        coverage = group.prepare(DataDemand(frozenset(cells)), lambda _: physical, cutoff=cutoff)
    else:
        if (
            group._product != CoverageCell("future-bar", day, product)
            or group._cutoff != cutoff
            or group._roster != frozenset(cells)
            or group._source not in sources
        ):
            raise RankedFuturesError(day, "daily_identity")

        def no_admit(_: frozenset[CoverageCell]) -> Any:
            raise RankedFuturesError(day, "unprepared_facts")

        coverage = group.prepare(DataDemand(frozenset(cells)), no_admit, cutoff=cutoff)
    if coverage.gaps or set(coverage.rows) != cells:
        raise RankedFuturesError(day, "unprepared_facts")
    facts = tuple(coverage.rows[cell][0] for cell, _ in selected if len(coverage.rows[cell]) == 1)
    if len(facts) != len(cells):
        raise RankedFuturesError(day, "physical_allocation")
    for fact, (cell, revision) in zip(facts, selected, strict=True):
        if (
            fact.cell != cell
            or fact.source_cell != cell
            or fact.catalog_identity != cat_ids[0]
            or fact.source_identity != revision_identity(revision.revision.record)
            or fact.row.get("symbol") != cell.symbol
            or fact.row.get("product") != product
        ):
            raise RankedFuturesError(day, "fact_identity")
    return facts, cat_ids, revisions, identities, group


@dataclass(frozen=True)
class _PreparedContext:
    """Owner-held snapshot captured immediately after the admission returns."""

    admission: AdmissionResult
    product: str
    day: date
    cutoff: datetime
    catalog: _CatalogView
    catalog_seal: Any
    facts_seal: Any
    allocation_seal: Any
    physical_group: DailyBars | None = None


def _seal(value: Any) -> Any:
    """Create immutable, type-sensitive snapshots of supported admitted values."""
    if isinstance(value, dict):
        if any(not isinstance(k, str) for k in value):
            raise ValueError("unsupported admitted row key")
        return ("mapping", tuple((k, _seal(value[k])) for k in sorted(value)))
    if isinstance(value, (list, tuple)):
        return (type(value).__name__, tuple(_seal(item) for item in value))
    if type(value) is datetime:
        return ("datetime", value.isoformat(), value.fold)
    if type(value) is date:
        return ("date", value.isoformat())
    if type(value) is float:
        return ("float", value.hex())
    if value is None or type(value) in (str, int, bool):
        return (type(value).__name__, value)
    raise ValueError("unsupported admitted value")


def _fact_seal(facts: Any) -> Any:
    return tuple(
        (
            fact.cell,
            fact.source_cell,
            fact.catalog_identity,
            fact.source_identity,
            fact.event_at,
            _seal(fact.row),
        )
        for fact in sorted(facts, key=lambda item: item.cell.symbol or "")
    )


def _allocation_seal(revisions: Any) -> Any:
    return tuple(
        sorted((revision_identity(item.revision.record), item.scope) for item in revisions)
    )


def _capture_prepared(
    admission: AdmissionResult, product: str, day: date, cutoff: datetime
) -> _PreparedContext:
    """Capture once at the trusted owner immediately after admission, before reuse."""
    catalog = _capture_catalog(admission, product, day, cutoff)
    product_cell = CoverageCell("future-bar", day, product)
    group = None
    if product_cell in admission.window("future-bar").demand:
        facts, catalog_ids, revisions, _ = _prepared(admission, product, day, cutoff)
    else:
        facts, catalog_ids, revisions, _, group = _physical_prepared(
            admission, product, day, cutoff, catalog, None
        )
    if catalog.identities != catalog_ids:
        raise RankedFuturesError(day, "catalog_binding")
    return _PreparedContext(
        admission,
        product,
        day,
        cutoff,
        catalog,
        _seal(catalog.rows),
        _fact_seal(facts),
        _allocation_seal(revisions),
        group,
    )


def _admit_and_capture(
    request: AdmissionRequest, product: str, day: date, cutoff: datetime
) -> tuple[AdmissionResult, _PreparedContext]:
    """Own the first admission and capture before exposing its prepared facts."""
    admission = admit_capabilities(request)
    return admission, _capture_prepared(admission, product, day, cutoff)


def _read_prepared(context: _PreparedContext, product: str, day: date, cutoff: datetime) -> Any:
    if context.product != product or context.day != day or context.cutoff != cutoff:
        raise RankedFuturesError(day, "admission_cutoff")
    catalog = context.catalog
    if (
        catalog.admission is not context.admission
        or catalog.cell != CoverageCell("future-contract-catalog", day, product)
        or catalog.cutoff != cutoff
        or _seal(catalog.rows) != context.catalog_seal
        or _seal(catalog.snapshot) != context.catalog_seal
    ):
        raise RankedFuturesError(day, "catalog_binding")
    if context.physical_group is None:
        facts, cat_ids, revisions, ids = _prepared(context.admission, product, day, cutoff)
    else:
        facts, cat_ids, revisions, ids, _ = _physical_prepared(
            context.admission, product, day, cutoff, catalog, context.physical_group
        )
    if (
        cat_ids != catalog.identities
        or _fact_seal(facts) != context.facts_seal
        or _allocation_seal(revisions) != context.allocation_seal
    ):
        raise RankedFuturesError(day, "prepared_changed")
    return facts, cat_ids, revisions, ids


def _selection_inputs(context: _PreparedContext) -> dict[str, Any]:
    """Hand the same captured physical group to an in-process resolver."""
    if context.physical_group is None:
        raise RankedFuturesError(context.day, "physical_context_required")
    _read_prepared(context, context.product, context.day, context.cutoff)
    cell = CoverageCell("future-contract-catalog", context.day, context.product)
    _, catalog = context.admission.scoped("future-contract-catalog", {cell})
    return {"catalog": catalog, "daily_bars": context.physical_group}


def _selection_fact_ids(
    context: _PreparedContext, facts: Any, effective_day: date
) -> tuple[str, ...]:
    """Exactly the physical candidates Universe observes before its filters."""
    cells = set()
    for row in context.catalog.rows:
        maturity, symbol = row["maturity_date"], row["symbol"]
        if _active_on(row, context.day) and maturity >= effective_day:
            cells.add(CoverageCell("future-bar", context.day, symbol))
    by_cell = {fact.cell: fact for fact in facts}
    if not cells or not cells <= by_cell.keys():
        raise RankedFuturesError(context.day, "selection_coverage")
    return tuple(sorted({by_cell[cell].source_identity for cell in cells}))


def _check_snapshot(
    result: Any,
    snapshot: Any,
    *,
    day: date,
    previous_day: date,
    selector: str,
    instance: str,
    cutoff: datetime,
    expected_catalog_ids: tuple[str, ...],
    expected_fact_ids: tuple[str, ...],
) -> None:
    """Match a retained selection and snapshot to the owner's admission context."""
    if not isinstance(result, (Resolved, NormalNull)):
        raise RankedFuturesError(day, "unresolved_selection")
    receipt = result.receipt
    expected = tuple(sorted((*expected_catalog_ids, *expected_fact_ids)))
    contract = result.contract if isinstance(result, Resolved) else None
    reason = result.reason if isinstance(result, NormalNull) else None
    try:
        snapshot_fields = (
            snapshot.day,
            snapshot.previous_day,
            snapshot.selector,
            snapshot.cutoff,
            snapshot.contract,
            snapshot.reason,
            snapshot.receipt,
        )
    except AttributeError as exc:
        raise RankedFuturesError(day, "snapshot_context") from exc
    if (
        receipt.day != day
        or receipt.previous_day != previous_day
        or receipt.cutoff != cutoff
        or receipt.selector != selector
        or receipt.instance != instance
        or receipt.input_identities != expected
        or snapshot_fields[:6] != (day, previous_day, selector, cutoff, contract, reason)
        or snapshot_fields[6] is not receipt
    ):
        raise RankedFuturesError(day, "snapshot_context")
    if isinstance(result, NormalNull):
        raise RankedFuturesError(day, "unresolved_selection")


def _dated_members(
    observed: _CatalogView,
    priced: _CatalogView,
    previous: date,
    day: date,
    sessions: int,
    winner: str,
) -> dict[str, date] | None:
    """Use verified membership for a single price point only, never infer listing dates."""
    if all(row["listing_date"] is not None for view in (observed, priced) for row in view.rows):
        return None
    if sessions != 1 or not observed.research or not priced.research:
        raise RankedFuturesError(day, "unsupported_listing")
    members = {row["symbol"]: row["maturity_date"] for row in observed.rows}
    current = {row["symbol"]: row["maturity_date"] for row in priced.rows}
    if (
        members != current
        or winner not in members
        or not all(
            _active_on(row, previous) and row["maturity_date"] >= day for row in observed.rows
        )
        or not all(_active_on(row, day) for row in priced.rows)
    ):
        raise RankedFuturesError(day, "research_membership")
    return members


def _window_from_admitted_facts(
    calendar: Sequence[date],
    results: Mapping[date, Any],
    snapshots: Mapping[date, Any],
    selection_contexts: Mapping[date, _PreparedContext],
    price_contexts: Mapping[date, _PreparedContext],
    *,
    selector: str,
    instance: str,
    filters: tuple[tuple[str, str], ...],
    selection_cutoffs: Mapping[date, datetime],
    observation_cutoffs: Mapping[date, datetime],
    price_cutoffs: Mapping[date, datetime],
    adjustment: Literal["ratio", "raw"] = "ratio",
) -> Any:
    """Build, bind and consume from one uniquely allocated prepared context per day."""
    product, marker, _ = parse_selector(selector)
    if marker not in ("%", "$", "*"):
        raise ValueError("unsupported selection context")
    if len(calendar) < 2 or any(a >= b for a, b in pairwise(calendar)):
        raise ValueError("expected ordered calendar")
    sessions = calendar[1:]
    if any(
        set(group) != set(sessions)
        for group in (
            results,
            snapshots,
            selection_contexts,
            price_contexts,
            selection_cutoffs,
            observation_cutoffs,
            price_cutoffs,
        )
    ):
        raise ValueError("expected exact session coverage")
    memberships = None
    markets = {}
    mappings = {}
    revisions = {}
    identities = {}
    for observation, day in zip(calendar, sessions, strict=False):
        if observation_cutoffs[day] > selection_cutoffs[day]:
            raise RankedFuturesError(day, "selection_cutoff")
        selection = selection_contexts[day]
        selection_facts, cat_ids, _, _ = _read_prepared(
            selection, product, observation, observation_cutoffs[day]
        )
        fact_ids = _selection_fact_ids(selection, selection_facts, day)
        _check_snapshot(
            results[day],
            snapshots[day],
            day=day,
            previous_day=observation,
            selector=selector,
            instance=instance,
            cutoff=selection_cutoffs[day],
            expected_catalog_ids=cat_ids,
            expected_fact_ids=fact_ids,
        )
        price = price_contexts[day]
        facts, _, revs, ids = _read_prepared(price, product, day, price_cutoffs[day])
        catalog = price.catalog
        memberships = _dated_members(
            selection.catalog, catalog, observation, day, len(sessions), results[day].contract
        )
        built, maps = _build_market_inputs(
            [day],
            [product],
            [fact.row for fact in facts],
            {day: catalog.rows},
            {day: price_cutoffs[day]},
            research_members=memberships,
        )
        if day not in built[product] or day not in maps:
            raise RankedFuturesError(day, "missing_market")
        markets[day] = built[product][day]
        mappings[day] = maps[day]
        revisions[day] = revs
        identities[day] = ids
    binding = _bind_resolution_window(
        results,
        markets,
        mappings,
        price_cutoffs=price_cutoffs,
        admitted_price_bars={day: market.bars for day, market in markets.items()},
        price_revisions=revisions,
        expected_price_identities=identities,
    )
    return _window_from_resolutions(
        calendar,
        results,
        markets,
        mappings,
        selector=selector,
        instance=instance,
        filters=filters,
        cutoffs=selection_cutoffs,
        binding=binding,
        adjustment=adjustment,
        research_members=memberships,
    )
