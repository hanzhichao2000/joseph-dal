"""Scoped, ordered streaming over offline provider decoders."""

from __future__ import annotations

from collections.abc import Iterable, Iterator, Mapping
from dataclasses import dataclass
from datetime import datetime, timedelta
from typing import Any, Generic, Protocol, TypeVar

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


class Stream(Generic[Revision, Event]):
    def __init__(
        self,
        revisions: Iterable[ScopedRevision[Revision]],
        capability: str,
        provider: StreamingProvider[Revision, Event]
        | ScopedStreamingProvider[Revision, Event]
        | None,
        cutoff: datetime | None = None,
    ) -> None:
        if cutoff is not None and (not isinstance(cutoff, datetime) or cutoff.utcoffset() is None):
            raise ValueError("cutoff must be timezone-aware")
        if capability == "corporate-action" and cutoff is None:
            raise ValueError("corporate-action reads require an explicit cutoff")
        self._cutoff = cutoff
        self._revisions = iter(revisions)
        self._capability = capability
        self._provider = provider
        self._events: Iterator[tuple[CoverageCell, datetime, Event]] | None = None
        self._scope: frozenset[CoverageCell] = frozenset()
        self._pending: tuple[datetime, Event] | None = None
        self._last: datetime | None = None
        self._closed = False
        self._exhausted = False
        self._error: Exception | None = None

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
                if self._events is None:
                    try:
                        scoped = next(self._revisions)
                    except StopIteration:
                        self._exhausted = True
                        return None
                    if any(cell.capability_id != self._capability for cell in scoped.scope):
                        raise ValueError("scope capability mismatch")
                    if not isinstance(scoped.revision, AdmittedRevision):
                        raise TypeError("revision must be an AdmittedRevision")
                    selected_provider = (
                        self._provider if self._provider is not None else scoped.provider
                    )
                    legacy_id = getattr(selected_provider, "legacy_capability_id", None)
                    if scoped.revision.record.capability_id not in (self._capability, legacy_id):
                        raise ValueError("revision capability mismatch")
                    self._scope = scoped.scope
                    scoped.revision._verify_files()
                    if not self._scope:
                        continue
                    provider = self._provider if self._provider is not None else scoped.provider
                    self._events = _decode_scoped(
                        provider, scoped.revision, self._capability, self._scope
                    )
                try:
                    cell, timestamp, event = next(self._events)
                except StopIteration:
                    self._events = None
                    continue
                if cell not in self._scope:
                    continue
                if not isinstance(timestamp, datetime) or timestamp.utcoffset() != timedelta(0):
                    raise ValueError("event time must be timezone-aware UTC")
                if self._last is not None and timestamp < self._last:
                    raise ValueError("event time decreased")
                if self._cutoff is not None and timestamp > self._cutoff:
                    continue
                if (
                    self._cutoff is not None
                    and isinstance(event, Mapping)
                    and event.get("availability_basis") == "assumed"
                ):
                    raise ValueError("assumed replay times cannot establish cutoff availability")
                if (
                    self._cutoff is not None
                    and self._capability == "spot-bar"
                    and isinstance(event, Mapping)
                ):
                    # Cached rows can predate acquisition-time checks. Never rewrite their receipts.
                    from joseph_dal.row_provider import _clocked_fields
                    from joseph_dal.schemas import DAILY_BARS

                    _clocked_fields(dict(event), self._cutoff, DAILY_BARS.pit_fields)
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
        if self._events is not None:
            close = getattr(self._events, "close", None)
            if close is not None:
                close()
        close_revisions = getattr(self._revisions, "close", None)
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
) -> Stream[Revision, Event]:
    if single_revision:
        revisions = tuple(revisions)
        if len(revisions) > 1:
            raise ValueError("single revision policy requires at most one scoped revision")
    return Stream(revisions, capability, provider, cutoff)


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
