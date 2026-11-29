"""Pinned preflight orchestration with operator-trusted file extractors.

Registered callbacks are trusted local code, not sandboxed or monitored. Host
counters record only calls made here; nested live transport activity is unknown.
"""

from __future__ import annotations

import json
import os
import tempfile
from collections.abc import Callable, Iterable, Mapping
from dataclasses import dataclass
from pathlib import Path
from types import MappingProxyType
from typing import Any, cast

from joseph_api import RevisionRecord

from joseph_dal.coverage import Coverage, CoverageCell, coverage_gaps
from joseph_dal.journal import Cell, RequestJournal
from joseph_dal.verify import AdmittedRevision, admit_revision


@dataclass(frozen=True)
class PinInput:
    root: Path
    receipt: str
    pin: RevisionRecord


Extractor = Callable[[AdmittedRevision], Coverage]
Adapter = Callable[[frozenset[CoverageCell]], Iterable[PinInput]]


class TrustedExtractors:
    def __init__(self, registrations: Mapping[tuple[str, str, str], Extractor]):
        self._registrations = MappingProxyType(dict(registrations))

    def get(self, pin: RevisionRecord) -> Extractor:
        extractor = self._registrations.get((pin.source, pin.schema_version, pin.capability_id))
        if extractor is None:
            raise ValueError("unregistered trusted coverage extractor")
        return extractor


class GapError(ValueError):
    def __init__(self, gaps: Iterable[CoverageCell]):
        self.gaps = frozenset(gaps)
        super().__init__(f"uncovered cells: {self.gaps!r}")


def _cells(cells: Iterable[CoverageCell]) -> list[dict[str, str | None]]:
    result = [
        {
            "capability_id": c.capability_id,
            "day": c.day.isoformat() if c.day else None,
            "symbol": c.symbol,
        }
        for c in cells
    ]
    return sorted(
        result, key=lambda c: (c["capability_id"] or "", c["day"] or "", c["symbol"] or "")
    )


def _persist(path: Path, manifest: dict[str, Any]) -> None:
    fd, name = tempfile.mkstemp(dir=path.parent, prefix=".preflight-")
    try:
        with os.fdopen(fd, "w") as output:
            json.dump(manifest, output, sort_keys=True)
            output.flush()
            os.fsync(output.fileno())
        os.replace(name, path)
        directory = os.open(path.parent, os.O_RDONLY | os.O_DIRECTORY)
        try:
            os.fsync(directory)
        finally:
            os.close(directory)
    finally:
        if os.path.exists(name):
            os.unlink(name)


def _strict_local_counts_valid(counters: Mapping[str, int]) -> bool:
    keys = (
        "constructor_attempts",
        "constructor_successes",
        "dispatch_attempts",
        "dispatch_successes",
    )
    return all(type(counters.get(key)) is int and counters[key] == 0 for key in keys)


def preflight(
    *,
    demand: Iterable[CoverageCell],
    source: str,
    schema_version: str,
    pins: Iterable[PinInput],
    extractors: TrustedExtractors,
    journal: RequestJournal,
    manifest_path: Path,
    run_id: str,
    request_id: str,
    read_policy: str = "live",
    on_gap: str = "dispatch",
    adapter_factory: Callable[[], Adapter] | None = None,
) -> tuple[AdmittedRevision, ...]:
    if read_policy not in ("live", "local_first", "strict_local"):
        raise ValueError("invalid read policy")
    if on_gap not in ("dispatch", "reject"):
        raise ValueError("invalid gap policy")
    requested = frozenset(demand)
    reused = tuple(pins)
    new: tuple[PinInput, ...] = ()
    gaps = set(requested)
    counters: dict[str, int] = {
        "constructor_attempts": 0,
        "constructor_successes": 0,
        "dispatch_attempts": 0,
        "dispatch_successes": 0,
    }
    status = "failure"
    error: str | None = None

    readers: list[AdmittedRevision] = []

    def coverage(inputs: Iterable[PinInput]) -> list[Coverage]:
        result = []
        for item in inputs:
            pin = item.pin
            if pin.source != source or pin.schema_version != schema_version:
                raise ValueError("pin source or schema mismatch")
            reader = admit_revision(item.root, item.receipt, pin)
            value = extractors.get(pin)(reader)
            if (
                value.source != pin.source
                or value.schema_version != pin.schema_version
                or any(cell.capability_id != pin.capability_id for cell in value.cells)
            ):
                raise ValueError("extractor coverage identity mismatch")
            result.append(value)
            readers.append(reader)
        return result

    try:
        initial = coverage(reused)
        gaps = coverage_gaps(requested, initial, source=source, schema_version=schema_version)
        if gaps:
            if read_policy == "strict_local" or on_gap == "reject":
                raise GapError(gaps)
            if adapter_factory is None:
                raise ValueError("adapter factory required for dispatch")
            asked = frozenset(gaps)
            journal.asked(run_id, request_id, cast(Iterable[Cell], asked))
            counters["constructor_attempts"] += 1
            adapter = adapter_factory()
            counters["constructor_successes"] += 1
            counters["dispatch_attempts"] += 1
            new = tuple(adapter(asked))
            counters["dispatch_successes"] += 1
            combined = [*initial, *coverage(new)]
            gaps = coverage_gaps(requested, combined, source=source, schema_version=schema_version)
            journal.outcome(run_id, request_id, cast(Iterable[Cell], asked - gaps))
            if gaps:
                raise GapError(gaps)
        for reader in readers:
            for entry in reader.record.files:
                reader.read_bytes(entry.path)
        if read_policy == "strict_local" and not _strict_local_counts_valid(counters):
            raise ValueError("strict-local host counts unavailable or nonzero")
        status = "success"
        return tuple(readers)
    except BaseException as exc:
        error = type(exc).__name__
        raise
    finally:
        manifest = {
            "status": status,
            "error": error,
            "run_id": run_id,
            "read_policy": read_policy,
            "on_gap": on_gap,
            "source": source,
            "schema_version": schema_version,
            "demand": _cells(requested),
            "gaps": _cells(gaps),
            "host_counters": counters,
            "nested_live_transport": None,
            "strict_local_zero_host_live": (
                True if status == "success" and read_policy == "strict_local" else None
            ),
            "strict_local_zero_live": None,
            "reused_pins": [json.loads(item.pin.to_json()) for item in reused],
            "new_pins": [json.loads(item.pin.to_json()) for item in new],
        }
        _persist(manifest_path, manifest)
