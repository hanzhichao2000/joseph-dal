"""Explicit activation and data contracts for pure Universe filters."""

from __future__ import annotations

import json
from dataclasses import dataclass
from datetime import date, datetime
from hashlib import sha256
from importlib.metadata import entry_points
from pathlib import Path
from typing import Any, cast

from joseph_dal.batch import BatchProviderRegistration, select_preflight
from joseph_dal.coverage import CoverageCell
from joseph_dal.preflight import PreflightResult

ENTRY_POINT_GROUP = "joseph_dal.universe_filters"


@dataclass(frozen=True)
class DataDemand:
    items: frozenset[CoverageCell]

    def __post_init__(self) -> None:
        if any(not isinstance(item, CoverageCell) for item in self.items):
            raise TypeError("demand must contain CoverageCell values")


def preflight_demands(
    demand: DataDemand,
    selections: dict[str, tuple[list[str], dict[str, Any]]],
    providers: dict[str, BatchProviderRegistration],
    *,
    work_dir: Path,
) -> dict[str, tuple[str, PreflightResult]]:
    grouped: dict[str, set[CoverageCell]] = {}
    for cell in demand.items:
        grouped.setdefault(cell.capability_id, set()).add(cell)
    if grouped.keys() - selections.keys():
        raise ValueError("missing capability selection")
    results = {}
    for capability, cells in sorted(grouped.items()):
        provider_ids, options = selections[capability]
        results[capability] = select_preflight(
            cells,
            provider_ids,
            providers,
            work_dir=work_dir / f"capability-{sha256(capability.encode('utf-8')).hexdigest()}",
            **options,
        )
    return results


def union_demands(*demands: DataDemand) -> DataDemand:
    return DataDemand(frozenset(item for demand in demands for item in demand.items))


@dataclass(frozen=True)
class Receipt:
    plugin: str
    rule: str
    selector: str
    instance: str
    filters: tuple[tuple[str, str], ...]
    input_identities: tuple[str, ...]
    day: date
    previous_day: date
    cutoff: datetime
    plugin_version: str
    ir: Any = None


@dataclass(frozen=True)
class Resolved:
    contract: str
    receipt: Receipt


@dataclass(frozen=True)
class NormalNull:
    reason: str
    receipt: Receipt


@dataclass(frozen=True)
class DataError:
    day: date
    instance: str
    selector: str
    cause: str


def revision_identity(record: Any) -> str:
    return json.dumps(
        {
            "capability_id": record.capability_id,
            "source": record.source,
            "schema_version": record.schema_version,
            "revision_id": record.revision_id,
            "content_digest": record.content_digest,
        },
        sort_keys=True,
        separators=(",", ":"),
    )


def admitted_catalog(result: Any, cell: Any, cutoff: datetime) -> tuple[list[Any], tuple[str, ...]]:
    from joseph_dal.contract_binding import contract_binding_scope

    # Catalog completeness describes the entire product roster. An ambient
    # contract projection must not alter either provider decoding or the stream.
    with contract_binding_scope(None):
        return _admitted_catalog(result, cell, cutoff)


def _admitted_catalog(
    result: Any, cell: Any, cutoff: datetime
) -> tuple[list[Any], tuple[str, ...]]:
    from joseph_dal.coverage import CatalogCompleteness, Coverage, CoverageCell
    from joseph_dal.preflight import PreflightResult, _cells
    from joseph_dal.streaming import ScopedRevision, Stream, open_stream
    from joseph_dal.verify import AdmittedRevision

    if not isinstance(result, PreflightResult) or not isinstance(cell, CoverageCell):
        raise TypeError("missing admitted catalog")
    if cell in result.gaps:
        raise ValueError("catalog has an admitted gap")
    target = _cells([cell])[0]
    if (
        not result.manifest
        or not isinstance(result.manifest.get("demand"), list)
        or target not in result.manifest["demand"]
        or not isinstance(result.manifest.get("gaps"), list)
        or target in result.manifest["gaps"]
        or not isinstance(result.manifest.get("revisions"), list)
        or result.manifest.get("status") != "success"
        or result.manifest.get("capability_id") != cell.capability_id
    ):
        raise ValueError("invalid catalog preflight manifest")
    identities = []
    selected: list[Any] = []
    for scoped in result.revisions:
        if not isinstance(scoped, ScopedRevision) or not isinstance(
            scoped.revision, AdmittedRevision
        ):
            raise TypeError("invalid admitted catalog")
        revision = scoped.revision
        record = revision.record
        legacy_id = getattr(scoped.provider, "legacy_capability_id", None)
        if (
            record.capability_id not in ("future-contract-catalog", legacy_id)
            or cell not in scoped.scope
        ):
            continue
        if (
            result.manifest.get("source") != record.source
            or result.manifest.get("schema_version") != record.schema_version
        ):
            raise ValueError("catalog manifest source or schema mismatch")
        matches = [
            entry
            for entry in result.manifest["revisions"]
            if isinstance(entry, dict)
            and entry.get("record") == record.model_dump(mode="json")
            and isinstance(entry.get("scope"), list)
            and target in entry["scope"]
        ]
        if len(matches) != 1:
            raise ValueError("catalog manifest does not bind target revision")
        coverage = cast(Any, scoped.provider).coverage(revision)
        if (
            not isinstance(coverage, Coverage)
            or not coverage.supported
            or coverage.complete is not True
            or coverage.source != record.source
            or coverage.schema_version != record.schema_version
            or cell not in coverage.cells
        ):
            raise ValueError("incomplete admitted catalog")
        evidence = [
            item
            for item in coverage.catalog_completeness
            if isinstance(item, CatalogCompleteness)
            and item.cell == cell
            and item.revision_id == record.revision_id
            and item.content_digest == record.content_digest
        ]
        if (
            len(evidence) != 1
            or not isinstance(evidence[0].known_at, datetime)
            or evidence[0].known_at.utcoffset() is None
            or evidence[0].known_at > cutoff
        ):
            raise ValueError("invalid catalog completeness evidence")
        if selected:
            raise ValueError("overlapping catalog revisions")
        identities.append(revision_identity(record))
        selected.append(ScopedRevision(revision, frozenset({cell}), scoped.provider))
    if not selected:
        raise ValueError("missing admitted catalog")
    stream: Stream[Any, Any] = open_stream(
        selected, "future-contract-catalog", isolate_binding=True
    )
    try:
        rows = []
        while (timestamp := stream.peek()) is not None:
            if timestamp > cutoff:
                raise ValueError("catalog event after cutoff")
            rows.append(stream.next())
    finally:
        stream.close()
    return rows, tuple(sorted(identities))


def admitted_observations(result: Any, cells: frozenset[Any]) -> tuple[list[Any], tuple[str, ...]]:
    from joseph_dal.coverage import Coverage
    from joseph_dal.preflight import PreflightResult
    from joseph_dal.streaming import ScopedRevision, Stream, open_stream
    from joseph_dal.verify import AdmittedRevision

    if not isinstance(result, PreflightResult):
        raise TypeError("missing admitted observations")
    remaining = set(cells)
    selected = []
    identities = []
    for scoped in result.revisions:
        if not isinstance(scoped, ScopedRevision) or not isinstance(
            scoped.revision, AdmittedRevision
        ):
            raise TypeError("invalid admitted observations")
        record = scoped.revision.record
        if record.capability_id != "contract-observation":
            raise ValueError("observation capability mismatch")
        coverage = cast(Any, scoped.provider).coverage(scoped.revision)
        if (
            not isinstance(coverage, Coverage)
            or not coverage.supported
            or coverage.source != record.source
            or coverage.schema_version != record.schema_version
        ):
            raise ValueError("observation coverage mismatch")
        scope = scoped.scope & coverage.cells & cells
        if scope & (set(cells) - remaining):
            raise ValueError("overlapping observation revisions")
        remaining.difference_update(scope)
        if not scope:
            # Revisions absent from the stream still require an integrity check.
            scoped.revision._verify_files()
            continue
        selected.append(ScopedRevision(scoped.revision, frozenset(scope), scoped.provider))
        identities.append(revision_identity(record))
    if remaining:
        raise ValueError("missing observation coverage")
    from joseph_dal.schemas import CONTRACT_OBSERVATION
    from joseph_dal.streaming import _decode_scoped

    class CheckedProvider:
        def __init__(self, provider: Any) -> None:
            self.provider = provider

        def iter_events_scoped(self, revision: Any, capability: str, *, cells: Any) -> Any:
            for cell, timestamp, event in _decode_scoped(
                self.provider, revision, capability, cells
            ):
                if cell in cells:
                    event = self._normalized(cell, event)
                yield cell, timestamp, event

        @staticmethod
        def _normalized(cell: Any, event: Any) -> Any:
            if (
                not isinstance(event, dict)
                or event.get("symbol") != cell.symbol
                or cell.day is None
            ):
                raise ValueError("observation identity mismatch")
            day = event.get("day")
            if event.get("trading_date") == cell.day.isoformat():
                return event
            if type(day) is not date or day != cell.day:
                raise ValueError("observation identity mismatch")
            # Row-provider shape: flat fields with per-field clocks. A field
            # without its own clock stays flat so the consumer fails closed.
            clocks = event.get("field_known_at")
            event = dict(event, trading_date=cell.day.isoformat())
            if isinstance(clocks, dict):
                for field in CONTRACT_OBSERVATION.fields:
                    if field in event and not isinstance(event[field], dict) and field in clocks:
                        event[field] = {"value": event[field], "known_at": clocks[field]}
            return event

    checked = [
        ScopedRevision(item.revision, item.scope, CheckedProvider(item.provider))
        for item in selected
    ]
    stream: Stream[Any, Any] = open_stream(checked, "contract-observation")
    try:
        rows = []
        while stream.peek() is not None:
            rows.append(stream.next())
    finally:
        stream.close()
    return rows, tuple(sorted(identities))


def activate_filters(names: list[str]) -> dict[str, Any]:
    entries = list(entry_points(group=ENTRY_POINT_GROUP))
    if len(set(names)) != len(names):
        raise ValueError("duplicate Universe plugin activation")
    plugins: dict[str, Any] = {}
    owners: dict[str, str] = {}
    for name in names:
        matches = [entry for entry in entries if entry.name == name]
        if name == "futures":
            from joseph_dal.futures_universe import FuturesUniverseFilter

            if matches:
                raise ValueError(f"Universe plugin {name!r} missing or duplicated")
            plugin = FuturesUniverseFilter()
        else:
            if len(matches) != 1:
                raise ValueError(f"Universe plugin {name!r} missing or duplicated")
            factory = matches[0].load()
            plugin = factory() if isinstance(factory, type) else factory
        for selector in plugin.selectors:
            if selector in owners:
                raise ValueError(f"duplicate selector ownership {selector!r}")
            owners[selector] = name
        plugins[name] = plugin
    return plugins


def require_filter(plugins: dict[str, Any], selector: str) -> Any:
    matches = []
    for plugin in plugins.values():
        matcher = getattr(plugin, "matches_selector", None)
        owns = (
            matcher(selector) if matcher is not None else selector.endswith(tuple(plugin.selectors))
        )
        if owns:
            matches.append(plugin)
    if len(matches) != 1:
        raise ValueError(f"selector {selector!r} requires an activated Universe plugin")
    return matches[0]
