"""Scoped, ordered streaming over offline provider decoders."""

from __future__ import annotations

import heapq
import itertools
from collections.abc import Iterable, Iterator, Mapping
from dataclasses import dataclass
from datetime import datetime, timedelta
from typing import Any, Generic, Protocol, TypeVar

from joseph_dal.contract_binding import ContractBinding, current_contract_binding, row_contract_name
from joseph_dal.coverage import CoverageCell
from joseph_dal.verify import AdmittedRevision

Event = TypeVar("Event")
Revision = TypeVar("Revision")
Revision_contra = TypeVar("Revision_contra", contravariant=True)
Event_co = TypeVar("Event_co", covariant=True)


@dataclass(frozen=True)
class ScopedRevision(Generic[Revision]):
    revision: Revision
    scope: frozenset[CoverageCell]
    provider: object | None = None


class StreamingProvider(Protocol[Revision_contra, Event_co]):
    def iter_events(
        self, revision: Revision_contra, capability: str
    ) -> Iterator[tuple[CoverageCell, datetime, Event_co]]:
        """Decode offline records, verifying files through the DAL's safe interface."""
        ...


class ScopedStreamingProvider(Protocol[Revision_contra, Event_co]):
    def iter_events_scoped(
        self,
        revision: Revision_contra,
        capability: str,
        *,
        cells: frozenset[CoverageCell],
    ) -> Iterator[tuple[CoverageCell, datetime, Event_co]]:
        """Decode only the requested coverage cells through the DAL's safe interface."""
        ...


_MISSING = object()


def _decode_scoped(
    provider: object | None,
    revision: AdmittedRevision,
    capability: str,
    cells: frozenset[CoverageCell],
) -> Iterator[tuple[CoverageCell, datetime, Any]]:
    scoped = getattr(provider, "iter_events_scoped", _MISSING)
    if scoped is not _MISSING:
        if not callable(scoped):
            raise TypeError("iter_events_scoped must be callable")
        return iter(scoped(revision, capability, cells=cells))
    legacy = getattr(provider, "iter_events", _MISSING)
    if legacy is _MISSING:
        raise ValueError("revision has no streaming provider")
    if not callable(legacy):
        raise TypeError("iter_events must be callable")
    return iter(legacy(revision, capability))


def _windows_disjoint_in_order(items: tuple[ScopedRevision[Revision], ...]) -> bool:
    for left, right in itertools.pairwise(items):
        if not isinstance(left.revision, AdmittedRevision) or not isinstance(
            right.revision, AdmittedRevision
        ):
            return False
        left_window = left.revision.record.window
        right_window = right.revision.record.window
        if left_window is None or right_window is None:
            return False
        if left_window.end >= right_window.start:
            return False
    return True


def _plan_segments(
    revisions: tuple[ScopedRevision[Revision], ...],
) -> list[tuple[str, tuple[ScopedRevision[Revision], ...]]]:
    """Group disjoint scopes with overlapping time windows for lazy timestamp merge."""
    runs: list[list[ScopedRevision[Revision]]] = []
    current: list[ScopedRevision[Revision]] = []
    current_cells: set[CoverageCell] = set()
    for item in revisions:
        if current and item.scope & current_cells:
            runs.append(current)
            current = []
            current_cells = set()
        current.append(item)
        current_cells.update(item.scope)
    if current:
        runs.append(current)

    segments: list[tuple[str, tuple[ScopedRevision[Revision], ...]]] = []
    for run in runs:
        packed = tuple(run)
        if len(run) > 1 and not _windows_disjoint_in_order(packed):
            segments.append(("merge", packed))
        else:
            segments.append(("sequential", packed))
    return segments


class Stream(Generic[Revision, Event]):
    def __init__(
        self,
        revisions: Iterable[ScopedRevision[Revision]],
        capability: str,
        provider: StreamingProvider[Revision, Event]
        | ScopedStreamingProvider[Revision, Event]
        | None,
        cutoff: datetime | None = None,
        isolate_binding: bool = False,
        projection_binding: ContractBinding | None = None,
    ) -> None:
        if cutoff is not None and (not isinstance(cutoff, datetime) or cutoff.utcoffset() is None):
            raise ValueError("cutoff must be timezone-aware")
        if capability == "corporate-action" and cutoff is None:
            raise ValueError("corporate-action reads require an explicit cutoff")
        self._cutoff = cutoff
        self._isolate_binding = isolate_binding
        self._projection_binding = projection_binding
        self._source_revisions = revisions
        self._segments = _plan_segments(tuple(revisions))
        self._seg_index = 0
        self._active: Iterator[tuple[datetime, Event]] | None = None
        self._capability = capability
        self._provider = provider
        self._pending: tuple[datetime, Event] | None = None
        self._last: datetime | None = None
        self._closed = False
        self._exhausted = False
        self._error: Exception | None = None

    def _iter_one(self, scoped: ScopedRevision[Revision]) -> Iterator[tuple[datetime, Event]]:
        if any(cell.capability_id != self._capability for cell in scoped.scope):
            raise ValueError("scope capability mismatch")
        if not isinstance(scoped.revision, AdmittedRevision):
            raise TypeError("revision must be an AdmittedRevision")
        revision: AdmittedRevision = scoped.revision
        selected_provider = self._provider if self._provider is not None else scoped.provider
        legacy_id = getattr(selected_provider, "legacy_capability_id", None)
        if revision.record.capability_id not in (self._capability, legacy_id):
            raise ValueError("revision capability mismatch")
        scope = scoped.scope
        revision._verify_files()
        if not scope:
            return
        provider = self._provider if self._provider is not None else scoped.provider
        from joseph_dal.row_provider import (
            _historical_daily,
            _observation_after_cutoff,
            _schema_clocked_fields,
        )
        from joseph_dal.row_registration import (
            _research_catalog_reader,
            is_research_catalog_provider,
        )

        research = self._capability == "future-contract-catalog" and is_research_catalog_provider(
            provider
        )
        if research and self._cutoff is not None:
            reader = _research_catalog_reader(provider)
            events = reader.iter_research_catalog(revision, cells=scope, cutoff=self._cutoff)
        else:
            events = _decode_scoped(provider, revision, self._capability, scope)
        local_last: datetime | None = None
        try:
            while True:
                try:
                    cell, timestamp, event = next(events)
                except StopIteration:
                    return
                if cell not in scope:
                    continue
                if not isinstance(timestamp, datetime) or timestamp.utcoffset() != timedelta(0):
                    raise ValueError("event time must be timezone-aware UTC")
                if local_last is not None and timestamp < local_last:
                    raise ValueError("event time decreased")
                local_last = timestamp
                if self._cutoff is not None:
                    if _observation_after_cutoff(self._capability, timestamp, self._cutoff):
                        continue
                    if isinstance(event, Mapping):
                        _schema_clocked_fields(self._capability, dict(event), self._cutoff)
                if (
                    self._cutoff is not None
                    and isinstance(event, Mapping)
                    and not _historical_daily(self._capability, event, timestamp)
                    and event.get("availability_basis") == "assumed"
                    and not research
                ):
                    raise ValueError("assumed replay times cannot establish cutoff availability")
                if (
                    self._cutoff is not None
                    and self._capability == "spot-bar"
                    and isinstance(event, Mapping)
                ):
                    from joseph_dal.row_provider import _clocked_fields
                    from joseph_dal.schemas import DAILY_BARS

                    _clocked_fields(dict(event), self._cutoff, DAILY_BARS.pit_fields)
                if isinstance(event, Mapping) and cell.day is not None:
                    binding = (
                        self._projection_binding
                        if self._isolate_binding
                        else current_contract_binding()
                    )
                    if binding is not None:
                        bound = binding.for_cell(cell)
                        if bound is not None and row_contract_name(cell, event) not in bound:
                            continue
                yield timestamp, event
        finally:
            close = getattr(events, "close", None)
            if callable(close):
                close()

    def _iter_sequential(
        self, items: tuple[ScopedRevision[Revision], ...]
    ) -> Iterator[tuple[datetime, Event]]:
        for scoped in items:
            yield from self._iter_one(scoped)

    def _iter_merged(
        self, items: tuple[ScopedRevision[Revision], ...]
    ) -> Iterator[tuple[datetime, Event]]:
        iterators: list[Iterator[tuple[datetime, Event]]] = []
        heap: list[tuple[datetime, int, int, Event]] = []
        counter = 0
        try:
            for idx, scoped in enumerate(items):
                it = self._iter_one(scoped)
                iterators.append(it)
                first = next(it, None)
                if first is not None:
                    heapq.heappush(heap, (first[0], counter, idx, first[1]))
                    counter += 1
            while heap:
                timestamp, _order, idx, event = heapq.heappop(heap)
                yield timestamp, event
                nxt = next(iterators[idx], None)
                if nxt is not None:
                    heapq.heappush(heap, (nxt[0], counter, idx, nxt[1]))
                    counter += 1
        finally:
            for it in iterators:
                close = getattr(it, "close", None)
                if callable(close):
                    close()

    def peek(self) -> datetime | None:
        if self._closed:
            raise ValueError("stream is closed")
        if self._error is not None:
            raise self._error
        if self._pending is not None:
            return self._pending[0]
        if self._exhausted:
            return None
        try:
            while True:
                if self._active is None:
                    if self._seg_index >= len(self._segments):
                        self._exhausted = True
                        return None
                    mode, seg_items = self._segments[self._seg_index]
                    self._seg_index += 1
                    self._active = (
                        self._iter_sequential(seg_items)
                        if mode == "sequential"
                        else self._iter_merged(seg_items)
                    )
                try:
                    timestamp, event = next(self._active)
                except StopIteration:
                    self._active = None
                    continue
                if self._last is not None and timestamp < self._last:
                    raise ValueError("event time decreased")
                self._pending = timestamp, event
                return timestamp
        except Exception as exc:
            self._error = exc
            raise

    def next(self) -> Event:
        if self.peek() is None:
            raise StopIteration
        assert self._pending is not None
        timestamp, event = self._pending
        self._pending = None
        self._last = timestamp
        return event

    def close(self) -> None:
        if self._closed:
            return
        self._closed = True
        if self._active is not None:
            close = getattr(self._active, "close", None)
            if close is not None:
                close()
            self._active = None
        close_revisions = getattr(self._source_revisions, "close", None)
        if close_revisions is not None:
            close_revisions()


def open_stream(
    revisions: Iterable[ScopedRevision[Revision]],
    capability: str,
    provider: StreamingProvider[Revision, Event]
    | ScopedStreamingProvider[Revision, Event]
    | None = None,
    *,
    single_revision: bool = False,
    cutoff: datetime | None = None,
    isolate_binding: bool = False,
    projection_binding: ContractBinding | None = None,
) -> Stream[Revision, Event]:
    if single_revision:
        revisions = tuple(revisions)
        if len(revisions) > 1:
            raise ValueError("single revision policy requires at most one scoped revision")
    return Stream(
        revisions,
        capability,
        provider,
        cutoff,
        isolate_binding=isolate_binding,
        projection_binding=projection_binding,
    )


open = open_stream

__all__ = [
    "AdmittedRevision",
    "ScopedRevision",
    "ScopedStreamingProvider",
    "Stream",
    "StreamingProvider",
    "open",
    "open_stream",
]
