"""In-memory Batch admission for live providers whose terms forbid retention.

A :class:`MemorySource` serves one capability's requested cells from memory. The host
applies the complete-coverage rule of file preflight and returns the rows in arrival
order next to a synthetic revision whose only content is a digest. Nothing here opens,
writes or caches a file; no receipt or manifest is persisted and no row is logged.
"""

from __future__ import annotations

import hashlib
import json
from collections.abc import Iterable, Iterator, Mapping
from dataclasses import dataclass
from datetime import date, datetime, timedelta
from typing import Any, Protocol

from joseph_api import RevisionRecord, RevisionWindow

from joseph_dal.coverage import CoverageCell
from joseph_dal.preflight import GapError, PreflightResult
from joseph_dal.protocols import CapabilityDeclaration
from joseph_dal.row_store import _pack, _unpack

MEMORY_MODE = "memory"


class MemorySource(Protocol):
    """One provider's in-memory rows for one capability.

    ``availability`` names the assumption behind each row's arrival instant, for example
    ``assumed_session_close``. It is recorded with the provenance and must never be read
    as a verified reception time.
    """

    @property
    def provider_id(self) -> str: ...

    @property
    def declaration(self) -> CapabilityDeclaration: ...

    @property
    def availability(self) -> str: ...

    def rows(
        self, demand: frozenset[CoverageCell]
    ) -> Iterable[tuple[CoverageCell, datetime, Mapping[str, Any]]]: ...


@dataclass(frozen=True)
class MemoryRevision:
    """A digest over canonical rows. Unlike AdmittedRevision it has no files to verify."""

    record: RevisionRecord
    scope: frozenset[CoverageCell]
    provider: str


@dataclass(frozen=True)
class MemoryPreflight(PreflightResult):
    """One in-memory admission; a PreflightResult whose rows stay in this process.

    Hosts read ``manifest``, ``revisions`` and ``events`` only. ``manifest["mode"]`` is
    ``memory`` and ``manifest["availability"]`` names the assumption behind each row's
    arrival instant, so a receipt can never be mistaken for verified reception.
    """

    _rows: tuple[tuple[datetime, str], ...] = ()
    _cells: tuple[CoverageCell, ...] = ()

    @property
    def rows(self) -> tuple[tuple[datetime, Mapping[str, Any]], ...]:
        return tuple((stamp, _unpack(json.loads(payload))) for stamp, payload in self._rows)

    def events(self) -> Iterator[tuple[datetime, Mapping[str, Any]]]:
        yield from self.rows


def _canonical(cell: CoverageCell, stamp: datetime, row: Mapping[str, Any]) -> str:
    payload = {
        "capability_id": cell.capability_id,
        "day": cell.day.isoformat() if cell.day else None,
        "symbol": cell.symbol,
        **({"interval": cell.interval} if cell.interval is not None else {}),
        "timestamp": stamp.isoformat(),
        "row": dict(row),
    }
    return json.dumps(_pack(payload), sort_keys=True, separators=(",", ":"), allow_nan=False)


def _check_cell(
    cell: CoverageCell,
    requested: frozenset[CoverageCell],
    seen: set[CoverageCell],
    allow_multiple: bool = False,
) -> None:
    if cell not in requested:
        raise ValueError("memory source returned an undemanded cell")
    if cell in seen and not allow_multiple:
        raise ValueError("memory source returned a duplicate cell")
    seen.add(cell)


def _check_row(
    cell: CoverageCell, row: Mapping[str, Any], allow_distinct_symbol: bool = False
) -> None:
    if not isinstance(row, Mapping):
        raise TypeError("memory rows must be mappings")
    if not allow_distinct_symbol and "symbol" in row and row["symbol"] != cell.symbol:
        raise ValueError("memory row symbol does not match its cell")
    for key in ("day", "date"):
        if key not in row:
            continue
        value = row[key]
        actual = value.isoformat() if type(value) is date else str(value)[:10]
        if actual != (cell.day.isoformat() if cell.day is not None else None):
            raise ValueError("memory row date does not match its cell")


def admit_memory(demand: Iterable[CoverageCell], source: MemorySource) -> MemoryPreflight:
    """Validate one capability's demand against an in-memory source without any file.

    Every requested cell must arrive exactly once; the remainder is reported as a
    :class:`GapError` exactly like file preflight. Rows are returned ordered by their
    UTC arrival instant, which the source derives from its own calendar. The source,
    not the host, decides what that instant means and must label it as an assumption
    when no receipt record exists.
    """
    requested = frozenset(demand)
    if not requested:
        raise ValueError("memory admission requires a nonempty demand")
    declaration = source.declaration
    capability = declaration.capability_id
    if capability == "corporate-action":
        raise ValueError(
            "corporate-action requires a cutoff-aware revision reader; in-memory admission is unavailable"
        )
    if any(cell.capability_id != capability for cell in requested):
        raise ValueError("demand capability mismatch")
    availability = getattr(source, "availability", None)
    if not isinstance(availability, str) or not availability.strip():
        raise ValueError("memory source must declare its availability assumption")
    seen: set[CoverageCell] = set()
    collected: list[tuple[datetime, str, CoverageCell, Mapping[str, Any]]] = []
    for cell, stamp, row in source.rows(requested):
        if not isinstance(cell, CoverageCell) or cell.day is None:
            raise ValueError("memory admission requires dated coverage cells")
        if not isinstance(stamp, datetime) or stamp.utcoffset() != timedelta(0):
            raise ValueError("memory row time must be timezone-aware UTC")
        _check_cell(cell, requested, seen, getattr(source, "allow_multiple_rows", False) is True)
        _check_row(cell, row, getattr(source, "allow_multiple_rows", False) is True)
        snapshot = _unpack(
            json.loads(json.dumps(_pack(dict(row)), sort_keys=True, allow_nan=False))
        )
        collected.append((stamp, cell.symbol or "", cell, snapshot))
    empty: frozenset[CoverageCell] = getattr(source, "empty", frozenset())
    if not isinstance(empty, frozenset) or not empty <= requested or empty & seen:
        raise ValueError("invalid empty coverage")
    if missing := requested - seen - empty:
        raise GapError(missing)
    collected.sort(key=lambda item: (item[0], item[1], item[2].day, str(item[2].interval)))
    rows = tuple(
        (
            stamp,
            json.dumps(_pack(dict(row)), sort_keys=True, separators=(",", ":"), allow_nan=False),
        )
        for stamp, _, _, row in collected
    )
    digest = hashlib.sha256(
        (
            "\n".join(_canonical(cell, stamp, row) for stamp, _, cell, row in collected)
            + (json.dumps(_cells(empty), sort_keys=True) if empty else "")
        ).encode()
    ).hexdigest()
    days = sorted(cell.day for cell in requested if cell.day is not None)
    record = RevisionRecord(
        capability_id=capability,
        schema_version=declaration.schema_version,
        source=declaration.source,
        revision_id=digest,
        content_digest=digest,
        files=(),
        window=RevisionWindow(start=days[0], end=days[-1]) if days else None,
    )
    scope = frozenset(requested)
    revision = MemoryRevision(record, scope, source.provider_id)
    manifest: dict[str, Any] = {
        "status": "success",
        "mode": MEMORY_MODE,
        "revisions": [{"record": json.loads(record.to_json()), "scope": _cells(scope)}],
        "source": declaration.source,
        "schema_version": declaration.schema_version,
        "capability_id": capability,
        "read_policy": MEMORY_MODE,
        "availability": availability,
        "demand": _cells(scope),
        "host_counters": {},
        "source_counters": {},
        "nested_live_transport": None,
        "strict_local_zero_host_live": None,
        "strict_local_zero_live": None,
        "rows": len(rows),
        "covered_empty": _cells(empty),
    }
    return MemoryPreflight(
        (revision,), [], manifest, frozenset(), rows, tuple(cell for _, _, cell, _ in collected)
    )


def _cells(cells: Iterable[CoverageCell]) -> list[dict[str, str | int | None]]:
    result = [
        {
            "capability_id": cell.capability_id,
            "day": cell.day.isoformat() if cell.day else None,
            "symbol": cell.symbol,
            **({"interval": cell.interval} if cell.interval is not None else {}),
        }
        for cell in cells
    ]
    return sorted(
        result,
        key=lambda row: (
            str(row["capability_id"] or ""),
            str(row["day"] or ""),
            str(row["symbol"] or ""),
            str(row.get("interval", "")),
        ),
    )


__all__ = [
    "MEMORY_MODE",
    "MemoryPreflight",
    "MemoryRevision",
    "MemorySource",
    "admit_memory",
]
