"""Durable request evidence, independent of dispatch and coverage admission.

Create ``RequestJournal(path)`` with an existing parent directory. Call
``asked(run_id, request_id, cells, auth_source=...)`` and wait for it to return
before dispatch. After the response, call ``outcome`` with only completely
verified cells; the journal records received, partial or empty plus the exact
remaining cells. ``asked`` optionally persists a redacted ``auth_source`` — the
``Credentials.auth_source.as_dict()`` record of source kind, file path, and
present field names, never a value — validated on write and re-validated on
every read.
Cells are structural objects with capability_id, day (date or None), symbol (str or None),
and a positive integer interval for minute data. Historical three-field records
remain readable without inferring an interval. ``events()`` returns
JSON-safe records in append order. An unresolved asked event is evidence only:
opening the journal never sends requests, and callers must recompute gaps from
admitted revision coverage, not from journal entries.

Each append locks the journal across processes and fsyncs the file before
returning; on POSIX it also fsyncs the parent directory. On Windows the parent
directory fsync is skipped because Windows cannot fsync a directory handle
(NTFS journals the file write itself), so the parent-entry durability guarantee
is weaker there than on POSIX. A truncated or invalid journal fails closed;
repair and interpretation of ambiguous writes are operator responsibilities.
This requires a filesystem with working advisory locks and fsync semantics.
"""

from __future__ import annotations

import json
import os
from collections.abc import Iterable, Iterator, Mapping
from contextlib import contextmanager
from datetime import date
from pathlib import Path
from typing import IO, Any, Protocol, runtime_checkable

from joseph_dal._locks import LOCK_EX, LOCK_UN, flock, sync_directory
from joseph_dal.coverage import CoverageCell

_AUTH_SOURCE_KINDS = frozenset({"explicit", "file", "environment"})
_AUTH_SOURCE_KEYS = frozenset({"kind", "path", "keys_present"})
_ASKED_KEYS = frozenset({"type", "run_id", "request_id", "cells"})


def _auth_source_record(value: object) -> dict[str, object]:
    """Validate a redacted auth-source record: kind, path, and present field names only."""
    if not isinstance(value, Mapping) or set(value) != _AUTH_SOURCE_KEYS:
        raise ValueError("invalid auth_source")
    kind, path, keys_present = value["kind"], value["path"], value["keys_present"]
    if not isinstance(kind, str) or kind not in _AUTH_SOURCE_KINDS:
        raise ValueError("invalid auth_source")
    if path is not None and not isinstance(path, str):
        raise ValueError("invalid auth_source")
    if not isinstance(keys_present, (list, tuple)) or not all(
        isinstance(key, str) for key in keys_present
    ):
        raise ValueError("invalid auth_source")
    return {"kind": kind, "path": path, "keys_present": list(keys_present)}


class Cell(Protocol):
    capability_id: str
    day: date | None
    symbol: str | None


@runtime_checkable
class _IntervalCell(Protocol):
    interval: int | None


def _identity(row: Mapping[str, Any]) -> tuple[Any, ...]:
    return row["capability_id"], row["day"], row["symbol"], row.get("interval")


def _cells(cells: Iterable[Cell]) -> list[dict[str, str | int | None]]:
    result = []
    seen: set[tuple[Any, ...]] = set()
    for cell in cells:
        if not isinstance(cell.capability_id, str) or not cell.capability_id:
            raise ValueError("invalid capability id")
        if cell.day is not None and type(cell.day) is not date:
            raise ValueError("invalid day")
        if cell.symbol is not None and not isinstance(cell.symbol, str):
            raise ValueError("invalid symbol")
        interval = cell.interval if isinstance(cell, _IntervalCell) else None
        CoverageCell(cell.capability_id, cell.day, cell.symbol, interval)
        item: dict[str, str | int | None] = {
            "capability_id": cell.capability_id,
            "day": cell.day.isoformat() if cell.day else None,
            "symbol": cell.symbol,
        }
        if interval is not None:
            item["interval"] = interval
        key = _identity(item)
        if key in seen:
            raise ValueError("duplicate cell")
        seen.add(key)
        result.append(item)
    return result


def _unique_object(pairs: list[tuple[str, Any]]) -> dict[str, Any]:
    result: dict[str, Any] = {}
    for key, value in pairs:
        if key in result:
            raise ValueError("duplicate journal field")
        result[key] = value
    return result


def _read_cells(value: Any) -> list[dict[str, str | int | None]]:
    if not isinstance(value, list):
        raise ValueError("invalid journal cells")  # noqa: TRY004
    result: list[dict[str, str | int | None]] = []
    seen: set[tuple[Any, ...]] = set()
    for cell in value:
        if not isinstance(cell, dict) or set(cell) not in (
            {"capability_id", "day", "symbol"},
            {"capability_id", "day", "symbol", "interval"},
        ):
            raise ValueError("invalid journal cell")
        capability, day, symbol = cell["capability_id"], cell["day"], cell["symbol"]
        if not isinstance(capability, str) or not capability:
            raise ValueError("invalid journal cell")
        parsed_day = None
        if day is not None:
            if not isinstance(day, str):
                raise ValueError("invalid journal cell")
            try:
                parsed_day = date.fromisoformat(day)
            except ValueError as exc:
                raise ValueError("invalid journal cell") from exc
            if parsed_day.isoformat() != day:
                raise ValueError("invalid journal cell")
        if symbol is not None and not isinstance(symbol, str):
            raise ValueError("invalid journal cell")
        if "interval" in cell:
            if cell["interval"] is None:
                raise ValueError("invalid journal interval")
            CoverageCell(capability, parsed_day, symbol, cell["interval"])
        key = _identity(cell)
        if key in seen:
            raise ValueError("duplicate journal cell")
        seen.add(key)
        result.append(cell)
    return result


class RequestJournal:
    """For a provider constructed with credentials, pass credentials.auth_source.as_dict() to asked."""

    def __init__(self, path: str | Path):
        self.path = Path(path)

    @contextmanager
    def _locked(self) -> Iterator[IO[bytes]]:
        with self.path.open("a+b") as file:
            flock(file.fileno(), LOCK_EX)
            try:
                yield file
            finally:
                flock(file.fileno(), LOCK_UN)

    @staticmethod
    def _read(file: IO[bytes]) -> list[dict[str, Any]]:
        file.seek(0)
        data = file.read()
        if data and not data.endswith(b"\n"):
            raise ValueError("incomplete journal record")
        try:
            records = [
                json.loads(line, object_pairs_hook=_unique_object)
                for line in data.split(b"\n")[:-1]
            ]
        except (ValueError, UnicodeDecodeError) as exc:
            raise ValueError("invalid journal record") from exc
        requests: dict[tuple[str, str], list[dict[str, str | int | None]] | None] = {}
        for record in records:
            if not isinstance(record, dict):
                raise ValueError("invalid journal record")  # noqa: TRY004
            kind, run_id, request_id = (
                record.get("type"),
                record.get("run_id"),
                record.get("request_id"),
            )
            if (
                not isinstance(kind, str)
                or kind not in {"asked", "received", "partial", "empty"}
                or not isinstance(run_id, str)
                or not run_id
                or not isinstance(request_id, str)
                or not request_id
            ):
                raise ValueError("invalid journal record")
            key = (run_id, request_id)
            if kind == "asked":
                if (
                    set(record) not in (_ASKED_KEYS, _ASKED_KEYS | {"auth_source"})
                    or key in requests
                ):
                    raise ValueError("invalid journal request")
                cells = _read_cells(record["cells"])
                if not cells:
                    raise ValueError("invalid journal request")
                if "auth_source" in record:
                    _auth_source_record(record["auth_source"])
                requests[key] = cells
            else:
                if set(record) != {
                    "type",
                    "run_id",
                    "request_id",
                    "observed_cells",
                    "missing_cells",
                }:
                    raise ValueError("invalid journal outcome")
                asked = requests.get(key)
                if asked is None:
                    raise ValueError("uncorrelated journal outcome")
                observed = _read_cells(record["observed_cells"])
                missing = _read_cells(record["missing_cells"])
                asked_keys = {_identity(c) for c in asked}
                observed_keys = {_identity(c) for c in observed}
                if not observed_keys <= asked_keys or missing != [
                    cell for cell in asked if _identity(cell) not in observed_keys
                ]:
                    raise ValueError("inconsistent journal outcome")
                expected = "empty" if not observed else "partial" if missing else "received"
                if kind != expected:
                    raise ValueError("inconsistent journal outcome")
                requests[key] = None
        return records

    def events(self) -> list[dict[str, Any]]:
        with self._locked() as file:
            return self._read(file)

    def _append(self, file: IO[bytes], event: dict[str, Any]) -> None:
        file.write((json.dumps(event, separators=(",", ":")) + "\n").encode())
        file.flush()
        os.fsync(file.fileno())
        sync_directory(self.path.parent)

    def asked(
        self,
        run_id: str,
        request_id: str,
        cells: Iterable[Cell],
        *,
        auth_source: Mapping[str, object] | None = None,
    ) -> None:
        if (
            not isinstance(run_id, str)
            or not run_id
            or not isinstance(request_id, str)
            or not request_id
        ):
            raise ValueError("run and request ids must be nonempty strings")
        items = _cells(cells)
        if not items:
            raise ValueError("request must contain cells")
        source = None if auth_source is None else _auth_source_record(auth_source)
        with self._locked() as file:
            records = self._read(file)
            if any(
                r.get("run_id") == run_id and r.get("request_id") == request_id for r in records
            ):
                raise ValueError("request already recorded")
            event: dict[str, Any] = {
                "type": "asked",
                "run_id": run_id,
                "request_id": request_id,
                "cells": items,
            }
            if source is not None:
                event["auth_source"] = source
            self._append(file, event)

    def outcome(self, run_id: str, request_id: str, verified_cells: Iterable[Cell]) -> None:
        observed = _cells(verified_cells)
        with self._locked() as file:
            records = [
                r
                for r in self._read(file)
                if r.get("run_id") == run_id and r.get("request_id") == request_id
            ]
            if len(records) != 1 or records[0].get("type") != "asked":
                raise ValueError("request missing or already resolved")
            asked = records[0]["cells"]
            asked_keys = {_identity(c) for c in asked}
            observed_keys = {_identity(c) for c in observed}
            if not observed_keys <= asked_keys:
                raise ValueError("observed cell was not requested")
            missing = [cell for cell in asked if _identity(cell) not in observed_keys]
            kind = "empty" if not observed else "partial" if missing else "received"
            self._append(
                file,
                {
                    "type": kind,
                    "run_id": run_id,
                    "request_id": request_id,
                    "observed_cells": observed,
                    "missing_cells": missing,
                },
            )
