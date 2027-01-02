"""Pinned preflight orchestration with operator-trusted file extractors.

Registered callbacks are trusted local code, not sandboxed or monitored. Host
counters record only calls made here; nested live transport activity is unknown.
"""

from __future__ import annotations

import json
import math
import os
import sys
import tempfile
import uuid
from collections import deque
from collections.abc import Callable, Iterable, Iterator, Mapping
from contextlib import ExitStack
from dataclasses import dataclass, field
from datetime import date
from pathlib import Path
from types import MappingProxyType
from typing import Any, cast

from joseph_api import RevisionRecord

from joseph_dal._locks import sync_directory
from joseph_dal.capability_ids import (
    CANONICAL_CAPABILITY_IDS,
    LEGACY_MINUTE_INTERVALS,
    MINUTE_CAPABILITY_IDS,
)
from joseph_dal.contract_binding import (
    ContractBinding,
    contract_binding_scope,
    current_contract_binding,
    row_contract_name,
)
from joseph_dal.counters import CounterSink, source_counter_scope
from joseph_dal.coverage import Coverage, CoverageCell, coverage_gaps
from joseph_dal.exceptions import ArchiveAcquisitionError, DalHostError, RevisionVerificationError
from joseph_dal.futures_schema import safe_validation_reason
from joseph_dal.journal import Cell, RequestJournal
from joseph_dal.pit_availability import PitTally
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
    def __init__(
        self,
        gaps: Iterable[CoverageCell],
        *,
        payload: Mapping[str, Any] | None = None,
    ):
        self.gaps = frozenset(gaps)
        self.manifest: dict[str, Any] | None = None
        self.payload: dict[str, Any] = (
            json.loads(json.dumps(dict(payload))) if payload is not None else {}
        )
        self.payload.setdefault("missing_cells", _cells(self.gaps))
        super().__init__(f"uncovered cells: {self.gaps!r}")


class LegacyIntervalError(GapError):
    """A legacy implied-interval capability received a non-matching minute demand."""

    def __init__(self, gaps: Iterable[CoverageCell], message: str):
        super().__init__(gaps)
        self.args = (message,)


class IncompatibleRevisionError(ValueError):
    """A pinned or acquired revision's identity or compatibility does not match demand."""

    def __init__(self, message: str, diagnostic: Mapping[str, Any]):
        self.diagnostic: dict[str, Any] = json.loads(json.dumps(dict(diagnostic)))
        self.payload: dict[str, Any] = dict(self.diagnostic)
        super().__init__(message)


def _incompatibility_diagnostic(
    record: RevisionRecord | None,
    *,
    expected_source: Any,
    expected_capability: str,
    expected_schema_version: str,
    reason: str,
    root: Path | None = None,
    actual: Mapping[str, Any] | None = None,
) -> dict[str, Any]:
    actual_block = (
        dict(actual)
        if actual is not None
        else {
            "source": record.source if record is not None else None,
            "capability_id": record.capability_id if record is not None else None,
            "schema_version": record.schema_version if record is not None else None,
        }
    )
    expected_block = {
        "source": expected_source,
        "capability_id": expected_capability,
        "schema_version": expected_schema_version,
    }
    return {
        "type": "incompatible_revision",
        "reason": reason,
        "root": str(root) if root is not None else None,
        "source": actual_block.get("source"),
        "actual_source": actual_block.get("source"),
        "expected_source": expected_source,
        "capability_id": actual_block.get("capability_id"),
        "expected_capability_id": expected_capability,
        "schema_version": actual_block.get("schema_version"),
        "expected_schema_version": expected_schema_version,
        "revision_id": record.revision_id if record is not None else None,
        "actual": actual_block,
        "expected": expected_block,
    }


def _cells(cells: Iterable[CoverageCell]) -> list[dict[str, str | int | None]]:
    result = [
        {
            "capability_id": c.capability_id,
            "day": c.day.isoformat() if c.day else None,
            "symbol": c.symbol,
            **({"interval": c.interval} if c.interval is not None else {}),
        }
        for c in cells
    ]
    return sorted(
        result,
        key=lambda c: (
            c["capability_id"] or "",
            c["day"] or "",
            c["symbol"] or "",
            str(c.get("interval", "")),
        ),
    )


def _persist(path: Path, manifest: dict[str, Any]) -> None:
    fd, name = tempfile.mkstemp(dir=path.parent, prefix=".preflight-")
    try:
        with os.fdopen(fd, "w") as output:
            json.dump(manifest, output, sort_keys=True)
            output.flush()
            os.fsync(output.fileno())
        os.replace(name, path)
        sync_directory(path.parent)
    finally:
        if os.path.exists(name):
            os.unlink(name)


def _persist_work_manifest(work_dir: Path, manifest: dict[str, Any]) -> None:
    work_dir.mkdir(parents=True, exist_ok=True)
    _persist(work_dir / "manifest.json", manifest)


_SUPERSESSION_NAME = ".dal-supersessions.json"


@dataclass
class _FieldScan:
    entries: list[dict[str, Any]] = field(default_factory=list)
    contracts: dict[CoverageCell, set[str]] = field(default_factory=dict)
    gap_cells: set[CoverageCell] = field(default_factory=set)
    empty_cells: set[CoverageCell] = field(default_factory=set)


def _plan_stage(stage: str, cells: Iterable[CoverageCell]) -> dict[str, Any]:
    cells = set(cells)
    return {
        "stage": stage,
        "cells": len(cells),
        "symbols": len({cell.symbol for cell in cells}),
        "days": len({cell.day for cell in cells}),
        "batches": 0,
    }


def _gap_plan(
    requested: Iterable[CoverageCell], remaining: Iterable[CoverageCell], dispatch: bool
) -> dict[str, Any]:
    """Plan the upstream work from gaps preflight already computed.

    A batch is one DAL ``acquire`` dispatch; vendor requests are counted separately in
    ``source_counters`` and are never estimated here.
    """
    demand = len(set(requested))
    initial = _plan_stage("initial", remaining)
    initial["batches"] = 1 if dispatch else 0
    reused = demand - initial["cells"]
    return {
        "demand_cells": demand,
        "cached_cells": reused,
        "cache_state": "warm" if not initial["cells"] else ("cold" if not reused else "partial"),
        "stages": [initial],
        "batches": initial["batches"],
    }


def _supersession_sort_key(cell: CoverageCell) -> tuple[str, str, str, int]:
    return (
        cell.capability_id,
        cell.day.isoformat() if cell.day else "",
        cell.symbol or "",
        cell.interval or 0,
    )


@dataclass
class _SupersessionIndex:
    entries: dict[tuple[CoverageCell, str], dict[str, Any]] = field(default_factory=dict)
    non_serving: dict[tuple[CoverageCell, str], set[str]] = field(default_factory=dict)


def _supersession_cell(raw: Any) -> CoverageCell:
    if (
        not isinstance(raw, dict)
        or not isinstance(raw.get("capability_id"), str)
        or (raw.get("symbol") is not None and not isinstance(raw.get("symbol"), str))
    ):
        raise ValueError("invalid supersession record")
    day_raw = raw.get("day")
    if day_raw is not None and not isinstance(day_raw, str):
        raise ValueError("invalid supersession record")
    interval = raw.get("interval")
    if interval is not None and (type(interval) is not int or interval <= 0):
        raise ValueError("invalid supersession record")
    return CoverageCell(
        raw["capability_id"],
        date.fromisoformat(day_raw) if day_raw is not None else None,
        raw.get("symbol"),
        interval,
    )


def _read_supersessions(cache_dir: Path | None) -> _SupersessionIndex:
    result = _SupersessionIndex()
    if cache_dir is None:
        return result
    path = cache_dir / _SUPERSESSION_NAME
    try:
        raw = path.read_text(encoding="utf-8")
    except FileNotFoundError:
        return result
    try:
        document = json.loads(raw)
        if (
            not isinstance(document, dict)
            or not set(document) <= {"version", "entries", "non_serving"}
            or document.get("version") != 2
            or not isinstance(document.get("entries"), list)
            or not isinstance(document.get("non_serving", []), list)
        ):
            raise ValueError("invalid supersession record")
        for item in document["entries"]:
            if not isinstance(item, dict):
                raise ValueError("invalid supersession record")  # noqa: TRY004
            cell = _supersession_cell(item.get("cell"))
            source = item.get("source")
            superseded = item.get("superseded")
            replacement_id = item.get("replacement_revision_id")
            if (
                not isinstance(source, str)
                or not source
                or not isinstance(superseded, list)
                or any(not isinstance(value, str) or not value for value in superseded)
                or not isinstance(replacement_id, str)
                or not replacement_id
            ):
                raise ValueError("invalid supersession record")
            key = (cell, source)
            prior = result.entries.get(key)
            merged_superseded = (set(prior["superseded"]) if prior is not None else set()) | set(
                superseded
            )
            merged_superseded.discard(replacement_id)
            result.entries[key] = {
                "source": source,
                "superseded": merged_superseded,
                "replacement_revision_id": replacement_id,
            }
        for item in document.get("non_serving", []):
            if not isinstance(item, dict):
                raise ValueError("invalid supersession record")  # noqa: TRY004
            cell = _supersession_cell(item.get("cell"))
            source = item.get("source")
            revision_id = item.get("revision_id")
            if (
                not isinstance(source, str)
                or not source
                or not isinstance(revision_id, str)
                or not revision_id
            ):
                raise ValueError("invalid supersession record")
            result.non_serving.setdefault((cell, source), set()).add(revision_id)
        return result
    except (ValueError, TypeError, KeyError) as exc:
        raise ValueError("invalid supersession record") from exc


def _persist_supersessions(cache_dir: Path, index: _SupersessionIndex) -> None:
    ordered_keys = sorted(
        index.entries,
        key=lambda pair: (_supersession_sort_key(pair[0]), pair[1]),
    )
    entries = [
        {
            "cell": _cells([cell])[0],
            "source": source,
            "superseded": sorted(
                set(index.entries[(cell, source)]["superseded"])
                - {index.entries[(cell, source)]["replacement_revision_id"]}
            ),
            "replacement_revision_id": index.entries[(cell, source)]["replacement_revision_id"],
        }
        for cell, source in ordered_keys
        if index.entries[(cell, source)]["superseded"]
        or index.entries[(cell, source)]["replacement_revision_id"]
    ]
    non_serving = [
        {
            "cell": _cells([cell])[0],
            "source": source,
            "revision_id": revision_id,
        }
        for (cell, source), revision_ids in sorted(
            index.non_serving.items(),
            key=lambda pair: (_supersession_sort_key(pair[0][0]), pair[0][1]),
        )
        for revision_id in sorted(revision_ids)
    ]
    cache_dir.mkdir(parents=True, exist_ok=True)
    _persist(
        cache_dir / _SUPERSESSION_NAME,
        {"version": 2, "entries": entries, "non_serving": non_serving},
    )


def _lookup_contract_plan(plan: Any, cell: CoverageCell) -> frozenset[str]:
    if cell.day is None or not isinstance(plan, Mapping):
        return frozenset()
    value: Any = None
    found = False
    for key in (
        (cell.day, cell.symbol),
        (cell.day.isoformat(), cell.symbol),
        cell.day,
        cell.day.isoformat(),
    ):
        try:
            present = key in plan
        except TypeError:
            continue
        if present:
            value = plan[key]
            found = True
            break
    if not found:
        return frozenset()
    if isinstance(value, Mapping):
        value = value.get(cell.symbol) if cell.symbol is not None else None
    if isinstance(value, (str, bytes)) or not isinstance(value, (list, tuple, set, frozenset)):
        return frozenset()
    return frozenset(item for item in value if isinstance(item, str) and item)


def _declared_contracts(
    provider: Any,
    registration: Any,
    cell: CoverageCell,
    binding: ContractBinding | None = None,
) -> frozenset[str]:
    active = binding if binding is not None else current_contract_binding()
    if active is not None:
        bound = active.for_cell(cell)
        if bound is not None:
            return frozenset(bound)
    targets: list[Any] = [provider]
    try:
        reg_provider = registration.provider
    except AttributeError:
        reg_provider = None
    if reg_provider is not None and reg_provider not in targets:
        targets.append(reg_provider)
    for target in targets:
        try:
            demanded = target.demanded_contracts
        except AttributeError:
            demanded = None
        found = _lookup_contract_plan(demanded, cell)
        if found:
            return found
        try:
            by_day = target.contracts_by_day
        except AttributeError:
            by_day = None
        found = _lookup_contract_plan(by_day, cell)
        if found:
            return found
    return frozenset()


def _contract_gap_entry(cell: CoverageCell, contract: str) -> dict[str, Any]:
    entry: dict[str, Any] = {
        "capability_id": cell.capability_id,
        "day": cell.day.isoformat() if cell.day else None,
        "symbol": cell.symbol,
        "contract": contract,
        "missing_fields": [],
        "missing_contract": True,
    }
    if cell.interval is not None:
        entry["interval"] = cell.interval
    return entry


def _strict_local_counts_valid(counters: Mapping[str, int]) -> bool:
    keys = (
        "constructor_attempts",
        "constructor_successes",
        "dispatch_attempts",
        "dispatch_successes",
    )
    return all(type(counters.get(key)) is int and counters[key] == 0 for key in keys)


def _legacy_preflight(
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
    for cell in requested:
        replacement = CANONICAL_CAPABILITY_IDS.get(cell.capability_id, cell.capability_id)
        if replacement != cell.capability_id:
            raise ValueError(f"retired capability {cell.capability_id!r}; use {replacement!r}")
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
                reader.verify_file(entry.path)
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
        original_error = sys.exception()
        try:
            _persist(manifest_path, manifest)
        except BaseException as persistence_error:
            if original_error is None:
                raise
            original_error.add_note(f"Failed to persist preflight evidence: {persistence_error!r}")


@dataclass(frozen=True)
class SourceSpec:
    source: Any
    revisions: tuple[Path, ...] = ()
    manifest: Mapping[str, Any] | None = None


@dataclass(frozen=True)
class PreflightResult:
    revisions: tuple[Any, ...]
    journal: list[dict[str, Any]]
    manifest: dict[str, Any]
    gaps: frozenset[CoverageCell] = frozenset()


def _check_cache_overlap(
    provider: Any,
    left: AdmittedRevision,
    right: AdmittedRevision,
    overlap: frozenset[CoverageCell],
    *,
    require_nonempty: bool = False,
) -> None:
    """Prove whole partitions equal or compare the remaining per-cell sequences."""
    from joseph_dal.partitioned import _proved_overlap_cells
    from joseph_dal.streaming import _decode_scoped

    nan = object()
    end = object()

    def normalized(value: Any) -> Any:
        if isinstance(value, float) and math.isnan(value):
            return nan
        if isinstance(value, dict):
            return {key: normalized(item) for key, item in value.items()}
        if isinstance(value, list):
            return [normalized(item) for item in value]
        if isinstance(value, tuple):
            return tuple(normalized(item) for item in value)
        return value

    def events(
        stack: ExitStack, revision: AdmittedRevision, cells: frozenset[CoverageCell]
    ) -> Iterator[tuple[CoverageCell, tuple[Any, Any]]]:
        decoded = _decode_scoped(provider, revision, revision.record.capability_id, cells)
        close = getattr(decoded, "close", None)
        if callable(close):
            stack.callback(close)
        return (
            (cell, (timestamp, normalized(event)))
            for cell, timestamp, event in decoded
            if cell in cells
        )

    def compare_legacy() -> None:
        pending: dict[CoverageCell, deque[tuple[Any, Any]]] = {cell: deque() for cell in overlap}
        with ExitStack() as stack:
            for cell, event in events(stack, left, overlap):
                pending[cell].append(event)
        left_nonempty = {cell for cell, rows in pending.items() if rows}
        if require_nonempty and left_nonempty != set(overlap):
            raise ValueError("overlap has no equality evidence")
        right_nonempty: set[CoverageCell] = set()
        with ExitStack() as stack:
            for cell, event in events(stack, right, overlap):
                right_nonempty.add(cell)
                rows = pending[cell]
                if cell not in left_nonempty:
                    raise ValueError("missing overlap data")
                if not rows or not rows.popleft() == event:
                    raise ValueError("overlap differs")
        if left_nonempty != right_nonempty:
            raise ValueError("missing overlap data")
        if any(pending.values()):
            raise ValueError("overlap differs")

    try:
        missing = object()
        decoder = getattr(provider, "iter_events_scoped", missing)
        if decoder is missing:
            compare_legacy()
            return
        if callable(decoder) and getattr(provider, "_partition_digest_equivalence", False) is True:
            overlap -= _proved_overlap_cells(left, right, overlap)
        for cell in sorted(
            overlap,
            key=lambda c: (
                c.day is not None,
                c.day,
                c.symbol is not None,
                c.symbol,
                str(c.interval),
            ),
        ):
            cells = frozenset({cell})
            with ExitStack() as stack:
                lhs = events(stack, left, cells)
                rhs = events(stack, right, cells)
                a, b = next(lhs, end), next(rhs, end)
                if a is end and b is end:
                    if require_nonempty:
                        raise ValueError("overlap has no equality evidence")
                    continue
                if a is end or b is end:
                    raise ValueError("missing overlap data")
                while a is not end and b is not end:
                    if not a == b:
                        raise ValueError("overlap differs")
                    a, b = next(lhs, end), next(rhs, end)
                if a is not end or b is not end:
                    raise ValueError("overlap differs")
    except Exception:  # noqa: BLE001 - uncomparable provider events must fail closed
        raise ValueError(
            "cache overlap conflict or incomparable pins: "
            f"{left.record.revision_id}, {right.record.revision_id}"
        ) from None


def plan_preflight(
    demand: Iterable[CoverageCell],
    source: SourceSpec | Any,
    *,
    expected_record: RevisionRecord | None = None,
    contract_binding: ContractBinding | None = None,
) -> PreflightResult:
    """Inspect supplied local revisions without dispatching or persisting a manifest.

    As with preflight, provider coverage and row callbacks are trusted local code.
    This does not discover a cache or authorize acquisition or publication.
    """
    from joseph_dal.batch import BatchProviderRegistration

    provider = source.source if isinstance(source, SourceSpec) else source
    registration = getattr(provider, "registration", None)
    if registration is not None:
        safe = (
            isinstance(registration, BatchProviderRegistration)
            and registration.transports == ("file",)
            and registration.trusted_local is True
        )
    else:
        safe = getattr(provider, "transports", None) == ("file",)
    if not safe:
        raise ValueError("offline planning requires a trusted file transport")
    result = _preflight(
        demand,
        source,
        allow_partial=True,
        persist_manifest=False,
        expected_record=expected_record,
        contract_binding=contract_binding,
        compare_explicit_overlaps=True,
    )
    has_gaps = bool(result.gaps)
    result.manifest["offline_plan"] = {
        "batches": None if has_gaps else 0,
        "request_cost": None if has_gaps else 0,
        "quota": None,
        "unknown_reason": (
            "Provider batching, physical request cost and quota are not established by "
            "local coverage; any fixed pins cannot be repaired in place."
            if has_gaps
            else "Quota has not been inspected."
        ),
    }
    return result


def preflight(
    demand: Iterable[CoverageCell],
    source: SourceSpec | Any,
    *,
    persist_manifest: bool = True,
    expected_record: RevisionRecord | None = None,
    contract_binding: ContractBinding | None = None,
) -> PreflightResult:
    return _preflight(
        demand,
        source,
        persist_manifest=persist_manifest,
        expected_record=expected_record,
        contract_binding=contract_binding,
    )


def _preflight(
    demand: Iterable[CoverageCell],
    source: SourceSpec | Any,
    cache_dir: Path | None = None,
    *,
    allow_partial: bool = False,
    dispatch_partial: bool = False,
    retain_cache_overlaps: bool = False,
    persist_manifest: bool = True,
    expected_record: RevisionRecord | None = None,
    cache_provenance: Mapping[str, Any] | None = None,
    contract_binding: ContractBinding | None = None,
    catalog_binding_provenance: Mapping[str, Any] | None = None,
    compare_explicit_overlaps: bool = False,
    snapshot_selection: tuple[Any, dict[str, Any]] | None = None,
) -> PreflightResult:
    if type(persist_manifest) is not bool:
        raise TypeError("persist_manifest must be bool")

    from types import SimpleNamespace

    from joseph_dal.streaming import ScopedRevision
    from joseph_dal.verify import (
        _admit_receipt_file,
        admit_receipt_file,
        count_admissions,
        count_hash_bytes,
    )

    requested = frozenset(demand)
    supplied = source if isinstance(source, SourceSpec) else SourceSpec(source)
    provider = supplied.source
    row_spec = getattr(provider, "row_spec", None)
    registration = getattr(provider, "registration", None)
    if row_spec is None and registration is not None:
        row_spec = getattr(registration.provider, "row_spec", None)
    if row_spec is not None:
        from joseph_dal.row_registration import validate_intervals

        validate_intervals(row_spec, requested)
    elif requested and next(iter(requested)).capability_id in MINUTE_CAPABILITY_IDS:
        declaration_provider = registration.provider if registration is not None else provider
        legacy_id = getattr(declaration_provider, "legacy_capability_id", None)
        implied = LEGACY_MINUTE_INTERVALS.get(legacy_id) if legacy_id is not None else None
        if implied is not None:
            intervals = {cell.interval for cell in requested}
            if intervals != {implied}:
                raise LegacyIntervalError(
                    requested,
                    f"legacy capability {legacy_id!r} requires implied minute interval {implied}; "
                    f"got {sorted(intervals, key=str)!r}",
                )
        elif legacy_id is None:
            supported = getattr(declaration_provider, "supported_intervals", ())
            intervals = {cell.interval for cell in requested}
            from joseph_dal.schemas import capability_descriptor

            capability_descriptor(
                next(iter(requested)).capability_id
            ).interval_rule.reject_undeclared(next(iter(requested)).capability_id, intervals)
            if (
                not isinstance(supported, tuple)
                or any(type(value) is not int or value <= 0 for value in supported)
                or len(intervals) != 1
                or not intervals <= set(supported)
            ):
                raise ValueError(f"unsupported minute interval: {sorted(intervals, key=str)!r}")
    if getattr(provider, "single_revision", False) is True and (
        len(supplied.revisions) > 1
        or (supplied.manifest is not None and len(supplied.manifest.get("revisions", ())) > 1)
    ):
        raise ValueError("single revision policy requires at most one revision")
    if expected_record is not None and not isinstance(expected_record, RevisionRecord):
        raise TypeError("expected record must be a RevisionRecord")
    if getattr(provider, "requires_expected_record", False) and expected_record is None:
        raise ValueError("provider requires a caller expected record")
    capabilities = {cell.capability_id for cell in requested}
    for capability in capabilities:
        replacement = CANONICAL_CAPABILITY_IDS.get(capability, capability)
        if replacement != capability:
            raise ValueError(f"retired capability {capability!r}; use {replacement!r}")
    if len(capabilities) > 1:
        raise ValueError("demand capability mismatch")
    spec = SimpleNamespace(
        source=getattr(provider, "source", getattr(provider, "provider_id", None)),
        schema_version=getattr(provider, "schema_version", "1"),
        capability_id=next(iter(capabilities), getattr(provider, "capability_id", "")),
        provider=provider,
        revisions=supplied.revisions,
        manifest=supplied.manifest,
        receipt_name=getattr(provider, "receipt_name", "receipt.json"),
        read_policy=getattr(provider, "read_policy", "live"),
        on_gap=getattr(provider, "on_gap", "dispatch"),
        work_dir=getattr(provider, "work_dir", None),
        cache_dir=cache_dir,
        exclusive_scopes=getattr(provider, "exclusive_scopes", False),
    )

    from joseph_dal.schemas import default_capability_registry

    descriptor = default_capability_registry().descriptors_by_id.get(spec.capability_id)
    exact_archive = descriptor is not None and descriptor.policy.exact_archive_replay
    exact_archive_cache = exact_archive and expected_record is not None
    if exact_archive:
        if row_spec is None or row_spec.capability_id != spec.capability_id:
            raise ValueError(f"{spec.capability_id}: archive replay requires its own row provider")
        fixed = bool(spec.revisions) or spec.manifest is not None
        if fixed and spec.cache_dir is not None:
            raise ValueError("archive replay cannot combine pinned revisions and automatic cache")
        if (fixed or spec.read_policy == "strict_local") and expected_record is None:
            raise ValueError(f"{spec.capability_id}: missing independent expected record")
        if len(spec.revisions) > 1:
            raise ValueError(f"{spec.capability_id}: archive replay requires exactly one revision")
        if expected_record is not None:
            if (
                expected_record.capability_id,
                expected_record.schema_version,
                expected_record.source,
            ) != (spec.capability_id, spec.schema_version, spec.source):
                raise ValueError(f"{spec.capability_id}: expected record identity mismatch")
            spec.on_gap = "reject"

    from joseph_dal.row_provider import SchemaVersionRefused

    current_record: RevisionRecord | None = None

    def check_identity(record: RevisionRecord) -> None:
        nonlocal current_record
        current_record = record
        allowed_capability = (
            getattr(provider, "legacy_capability_id", None) if expected_record is not None else None
        )
        expected_capability = allowed_capability or spec.capability_id
        if (record.source, record.capability_id) != (spec.source, expected_capability):
            reason = "source_mismatch" if record.source != spec.source else "capability_mismatch"
            raise IncompatibleRevisionError(
                "revision identity mismatch",
                _incompatibility_diagnostic(
                    record,
                    expected_source=spec.source,
                    expected_capability=expected_capability,
                    expected_schema_version=spec.schema_version,
                    reason=reason,
                ),
            )
        declaration = getattr(provider, "declaration", None)
        previous = getattr(declaration, "previous_schema_version", None)
        if record.schema_version != spec.schema_version:
            schema_diag = _incompatibility_diagnostic(
                record,
                expected_source=spec.source,
                expected_capability=expected_capability,
                expected_schema_version=spec.schema_version,
                reason="schema_version",
            )
            if previous is None:
                admit_version = getattr(provider, "admit_schema_version", None)
                try:
                    if admit_version is not None:
                        admit_version(record.schema_version)
                except SchemaVersionRefused as exc:
                    exc.__dict__["diagnostic"] = schema_diag
                    raise
                except ValueError:
                    raise IncompatibleRevisionError(
                        "revision identity mismatch", schema_diag
                    ) from None
                raise IncompatibleRevisionError("revision identity mismatch", schema_diag)
            if record.schema_version != previous:
                err = SchemaVersionRefused(
                    spec.capability_id, record.schema_version, spec.schema_version, previous
                )
                err.__dict__["diagnostic"] = schema_diag
                raise err

    from joseph_dal.row_provider import CapabilitySchema
    from joseph_dal.schemas import CONTRACT_CATALOG, CONTRACT_DAY, default_registry

    row_spec_fields: tuple[str, ...] | None = None
    if row_spec is not None:
        try:
            row_spec_fields = tuple(row_spec.fields)
        except AttributeError:
            row_spec_fields = None
    field_schema: CapabilitySchema | None = None
    if spec.capability_id != "trading-calendar":
        try:
            candidate_schema = default_registry().for_capability(spec.capability_id)
            field_schema = (
                next(
                    (
                        item
                        for item in (CONTRACT_DAY, CONTRACT_CATALOG)
                        if item.capability_id == spec.capability_id
                    ),
                    candidate_schema,
                )
                if candidate_schema.schema_version != spec.schema_version
                else candidate_schema
            )
        except ValueError:
            field_schema = None
    read_only_field_gaps = False
    explicit_pin = (
        expected_record is not None
        or bool(supplied.revisions)
        or supplied.manifest is not None
        or snapshot_selection is not None
    )
    pass_counts = {"initial": 0, "field_gap_requery": 0, "total": 0}
    unresolved_field_cells: set[CoverageCell] = set()
    incompatible_candidates: list[dict[str, Any]] = []
    provider_name = getattr(provider, "provider_id", None)
    if not isinstance(provider_name, str) or not provider_name:
        registration_obj = getattr(provider, "registration", None)
        candidate_name = (
            getattr(registration_obj, "provider_id", None) if registration_obj else None
        )
        provider_name = candidate_name if isinstance(candidate_name, str) else None

    scoped: list[Any] = []
    remaining = set(requested)
    counters: dict[str, int] = {
        "constructor_attempts": 0,
        "constructor_successes": 0,
        "dispatch_attempts": 0,
        "dispatch_successes": 0,
    }
    counters.update(
        {
            "admissions": 0,
            "hash_bytes_admission": 0,
            "hash_bytes_compatible": 0,
            "hash_bytes_coverage": 0,
            "index_candidates": 0,
            "index_entries_read": 0,
        }
    )

    def measured(key: str, function: Callable[..., Any], *args: Any) -> Any:
        with count_hash_bytes() as count:
            try:
                return function(*args)
            finally:
                counters[key] += count[0]

    def measure_coverage(revision: AdmittedRevision) -> Coverage:
        try:
            return cast(Coverage, measured("hash_bytes_coverage", spec.provider.coverage, revision))
        except (ArchiveAcquisitionError, DalHostError) as error:
            if not isinstance(error, ArchiveAcquisitionError) and not isinstance(
                error.__cause__, ArchiveAcquisitionError
            ):
                raise
            failure = ValueError("provider failed coverage check (unverified archive error)")
        # Unlike dispatch, coverage cannot attest an acquisition cell or partition.
        raise failure

    def admit(
        root: Path,
        name: str,
        pin: RevisionRecord | None = None,
        *,
        reuse: bool = False,
        unpinned: bool = False,
        initial: AdmittedRevision | None = None,
    ) -> AdmittedRevision:
        """Admit one receipt; ``reuse`` lets the registration memo answer a repeat receipt.

        The memo is keyed by cache root and receipt digest. A hit still proves the root and
        every recorded file unchanged and still enforces the pin, so explicit revisions and
        replay rows share it with automatic candidates. Data reads keep their own verification.
        """
        if expected_record is not None and not unpinned:
            if pin is not None and pin != expected_record:
                raise ValueError("manifest expected record mismatch")
            pin = expected_record
        memo = getattr(provider, "_admission_memo", None) if reuse else None
        with count_admissions() as count:
            try:
                if memo is not None or initial is not None:
                    return cast(
                        AdmittedRevision,
                        measured(
                            "hash_bytes_admission",
                            _admit_receipt_file,
                            root,
                            name,
                            pin,
                            memo,
                            initial,
                        ),
                    )
                return cast(
                    AdmittedRevision,
                    measured("hash_bytes_admission", admit_receipt_file, root, name, pin),
                )
            finally:
                counters["admissions"] += count[0]

    manifest: dict[str, Any] = {
        "status": "failure",
        "revisions": [],
        "source": spec.source,
        "schema_version": spec.schema_version,
        "capability_id": spec.capability_id,
        "read_policy": spec.read_policy,
        "demand": _cells(requested),
        "host_counters": counters,
        "source_counters": CounterSink().summary(),
        "field_gaps": [],
        "incompatible_candidates": incompatible_candidates,
        "superseded_revisions": [],
        "pass_counts": dict(pass_counts),
        "nested_live_transport": None,
        "strict_local_zero_host_live": None,
        "strict_local_zero_live": None,
    }
    pit_tally = PitTally()
    adapter_provenance = getattr(provider, "legacy_adapter", None)
    if adapter_provenance is not None:
        if (
            not isinstance(adapter_provenance, dict)
            or set(adapter_provenance) != {"id"}
            or not isinstance(adapter_provenance["id"], str)
            or not adapter_provenance["id"]
        ):
            raise ValueError("invalid legacy adapter provenance")
        manifest["legacy_adapter"] = dict(adapter_provenance)
    if (
        supplied.manifest is not None
        and supplied.manifest.get("legacy_adapter") != adapter_provenance
    ):
        raise ValueError("legacy adapter provenance mismatch")
    if cache_provenance is not None:
        manifest["cache"] = dict(cache_provenance)
    if catalog_binding_provenance is not None:
        manifest["catalog_binding"] = json.loads(json.dumps(dict(catalog_binding_provenance)))
    resolved_binding = (
        contract_binding if contract_binding is not None else current_contract_binding()
    )
    journal: list[dict[str, Any]] = []
    pending_request: (
        tuple[RequestJournal, str, frozenset[CoverageCell], set[CoverageCell]] | None
    ) = None

    def close_pending(
        verified_cells: Iterable[CoverageCell] | None = None, *, skip_empty: bool = False
    ) -> None:
        nonlocal journal, pending_request
        if pending_request is None:
            return
        jobj, run_id, asked, own = pending_request
        pending_request = None
        pool = own if verified_cells is None else (own & set(verified_cells))
        observed = pool & asked
        if skip_empty and not observed:
            return
        jobj.outcome(run_id, "request", cast(Iterable[Cell], observed))
        journal = jobj.events()

    def scan_field_rows(
        items: list[Any], target: set[CoverageCell], *, record_pit: bool = True
    ) -> _FieldScan:
        from joseph_dal.row_provider import _missing_fields, _schema_clocked_fields
        from joseph_dal.row_registration import is_research_catalog_provider
        from joseph_dal.streaming import _decode_scoped

        scan = _FieldScan()
        if field_schema is None or not target or not items:
            return scan
        missing_by_key: dict[tuple[CoverageCell, str], set[str]] = {}
        schema_seen: set[CoverageCell] = set()
        empty_method = getattr(provider, "covered_empty", None)
        required = field_schema.required_fields
        # Precompute the projection before applying event-specific requirements.
        # Sparse and legacy projections still depend on each decoded row.
        supplied = frozenset(row_spec_fields or ())
        full_projection = row_spec_fields is not None and supplied.issuperset(required)
        for item in items:
            item_scope = frozenset(cell for cell in item.scope if cell in target)
            if not item_scope:
                continue
            is_current_schema = item.revision.record.schema_version == field_schema.schema_version
            if callable(empty_method):
                try:
                    value = empty_method(item.revision)
                except Exception as exc:
                    raise ValueError(f"covered_empty verification failed: {exc}") from exc
                if isinstance(value, frozenset):
                    scan.empty_cells.update(cell for cell in value if cell in item_scope)
            events = _decode_scoped(item.provider, item.revision, spec.capability_id, item_scope)
            revision_id = item.revision.record.revision_id
            item_pit = PitTally()
            for cell in item_scope:
                item_pit.touch(revision_id, cell)
            try:
                for cell, _stamp, row in events:
                    if cell not in item_scope or not isinstance(row, Mapping):
                        continue
                    if field_schema.row_validator is not None:
                        field_schema.row_validator(cell, row)
                    if field_schema.explicit_field_clocks:
                        _schema_clocked_fields(spec.capability_id, dict(row), _stamp)
                    if field_schema.unique_per_cell and cell in schema_seen:
                        raise ValueError(f"{spec.capability_id}: duplicate row for {cell}")
                    schema_seen.add(cell)
                    item_pit.add(revision_id, cell, row)
                    contract = row_contract_name(cell, row)
                    scan.contracts.setdefault(cell, set()).add(contract)
                    row_dict = row if isinstance(row, dict) else dict(row)
                    raw_missing = row_dict.get("missing")
                    missing_names = raw_missing if isinstance(raw_missing, (list, tuple)) else ()
                    if row_spec_fields is None:
                        fields = tuple(name for name in required if name in missing_names)
                    elif is_current_schema and full_projection:
                        fields = required
                    else:
                        extra = supplied if is_current_schema else missing_names
                        fields = tuple(
                            name for name in required if name in row_dict or name in extra
                        )
                    for field_name in _missing_fields(field_schema.capability_id, row_dict, fields):
                        if (
                            field_name == "listing_date"
                            and is_research_catalog_provider(provider)
                            and row_dict.get("listing_date") is None
                            and "listing_date" in missing_names
                        ):
                            continue
                        missing_by_key.setdefault((cell, contract), set()).add(field_name)
            finally:
                close = getattr(events, "close", None)
                if callable(close):
                    close()
            if record_pit:
                pit_tally.update(item_pit)
        if field_schema.unique_per_cell and target - schema_seen:
            raise ValueError(f"{spec.capability_id}: missing row for covered cell")
        for (cell, contract), names in sorted(
            missing_by_key.items(),
            key=lambda pair: (_supersession_sort_key(pair[0][0]), pair[0][1]),
        ):
            ordered = sorted(names)
            if not ordered:
                continue
            entry: dict[str, Any] = {
                "capability_id": cell.capability_id,
                "day": cell.day.isoformat() if cell.day else None,
                "symbol": cell.symbol,
                "contract": contract,
                "missing_fields": ordered,
            }
            if cell.interval is not None:
                entry["interval"] = cell.interval
            scan.entries.append(entry)
            scan.gap_cells.add(cell)
        return scan

    def record_incompatible(diag: Mapping[str, Any], root: Path | None = None) -> None:
        entry = dict(diag)
        if entry.get("root") is None and root is not None:
            entry["root"] = str(root)
        marker = (
            entry.get("root"),
            entry.get("reason"),
            entry.get("source"),
            entry.get("schema_version"),
            entry.get("revision_id"),
        )
        for existing in incompatible_candidates:
            existing_marker = (
                existing.get("root"),
                existing.get("reason"),
                existing.get("source"),
                existing.get("schema_version"),
                existing.get("revision_id"),
            )
            if existing_marker == marker:
                return
        incompatible_candidates.append(entry)

    def make_gap_payload(
        missing_cell_set: Iterable[CoverageCell], entries: list[dict[str, Any]]
    ) -> dict[str, Any]:
        return {
            "incompatible_candidates": [dict(d) for d in incompatible_candidates],
            "capability_id": spec.capability_id,
            "provider": provider_name,
            "source": spec.source,
            "schema_version": spec.schema_version,
            "missing_cells": _cells(missing_cell_set),
            "field_gaps": entries,
            "passes": pass_counts["total"],
            "pass_counts": dict(pass_counts),
            "source_counters": json.loads(json.dumps(manifest["source_counters"])),
            "host_counters": dict(counters),
        }

    try:
        if spec.read_policy not in ("live", "local_first", "strict_local"):
            raise ValueError("invalid read policy")
        if spec.on_gap not in ("dispatch", "reject"):
            raise ValueError("invalid gap policy")
        if any(cell.capability_id != spec.capability_id for cell in requested):
            raise ValueError("demand capability mismatch")
        if snapshot_selection is not None:
            # The snapshot selector admitted the source receipt under its own identity.
            # Keep the outer provider identity and run normal scoped field and file checks.
            item, binding = snapshot_selection
            record = item.revision.record
            if (
                spec.read_policy != "strict_local"
                or spec.cache_dir is not None
                or spec.manifest is not None
                or spec.revisions
                or expected_record is not None
                or item.scope != requested
                or record.capability_id != spec.capability_id
                or record.schema_version != spec.schema_version
            ):
                raise ValueError("invalid direct snapshot selection")
            scoped.append(item)
            remaining.clear()
            manifest["snapshot"] = binding
            manifest["revisions"].append(
                {
                    "root": str(item.revision._root),
                    "record": json.loads(record.to_json()),
                    "scope": _cells(item.scope),
                }
            )
        if spec.manifest is not None and "snapshot" in spec.manifest:
            raise ValueError("snapshot replay requires grouped admission")
        if spec.manifest is not None and spec.revisions:
            raise ValueError("manifest and revisions are mutually exclusive")
        replay_rows = spec.manifest.get("revisions") if spec.manifest is not None else None
        if spec.manifest is not None and (
            spec.manifest.get("status") != "success" or not isinstance(replay_rows, list)
        ):
            raise ValueError("invalid replay manifest")
        if exact_archive and replay_rows is not None and len(replay_rows) != 1:
            raise ValueError(f"{spec.capability_id}: archive replay requires exactly one revision")
        inputs: list[dict[str, Any]] = (
            replay_rows if replay_rows is not None else [{"root": str(p)} for p in spec.revisions]
        )
        if spec.manifest is not None and any(
            spec.manifest.get(key) != value
            for key, value in (
                ("source", spec.source),
                ("schema_version", spec.schema_version),
                ("capability_id", spec.capability_id),
                ("demand", _cells(requested)),
            )
        ):
            raise ValueError("manifest identity or demand mismatch")
        replay_scopes: list[frozenset[CoverageCell]] = []
        if replay_rows is not None:
            from datetime import date

            for row in replay_rows:
                if (
                    not isinstance(row, dict)
                    or set(row) != {"root", "record", "scope"}
                    or not isinstance(row["root"], str)
                    or not row["root"]
                    or not isinstance(row["record"], dict)
                    or not isinstance(row["scope"], list)
                    or not row["scope"]
                ):
                    raise ValueError("invalid manifest revision")
                RevisionRecord.model_validate(row["record"])
                raw_scope = row["scope"]
                if any(
                    not isinstance(c, dict)
                    or set(c)
                    not in (
                        {"capability_id", "day", "symbol"},
                        {"capability_id", "day", "symbol", "interval"},
                    )
                    or not isinstance(c["capability_id"], str)
                    or (c["day"] is not None and not isinstance(c["day"], str))
                    or (c["symbol"] is not None and not isinstance(c["symbol"], str))
                    for c in raw_scope
                ):
                    raise ValueError("invalid manifest scope")
                replay_scope = frozenset(
                    CoverageCell(
                        c["capability_id"],
                        date.fromisoformat(c["day"]) if c["day"] else None,
                        c["symbol"],
                        c.get("interval"),
                    )
                    for c in raw_scope
                )
                if (
                    len(replay_scope) != len(raw_scope)
                    or _cells(replay_scope) != raw_scope
                    or not replay_scope <= requested
                ):
                    raise ValueError("invalid manifest scope")
                replay_scopes.append(replay_scope)
        boundary = None
        if (
            spec.cache_dir is not None
            and spec.read_policy == "local_first"
            and (not exact_archive or exact_archive_cache)
            and replay_rows is None
            and not spec.revisions
        ):
            from datetime import date

            published_only = getattr(spec.provider, "published_only", False) is True
            if not (published_only or exact_archive_cache):
                authority = getattr(spec.provider, "closed_week_before", None)
                boundary = authority() if authority is not None else None
                if type(boundary) is not date:
                    raise ValueError("reliable closed week boundary required")
            if any(cell.day is None for cell in requested):
                raise ValueError("cache requires dated demand")
            start_cache = getattr(spec.provider, "_start_cache", None)
            if start_cache is not None:
                start_cache()
            candidates: list[tuple[Path, AdmittedRevision, frozenset[CoverageCell]]] = []
            supersession_index = (
                _read_supersessions(spec.cache_dir)
                if expected_record is None
                else _SupersessionIndex()
            )
            if spec.cache_dir.exists():
                loaded: dict[Path, tuple[AdmittedRevision, frozenset[CoverageCell]]] = {}
                retired = False

                def load_candidate(root: Path) -> frozenset[CoverageCell] | None:
                    nonlocal retired
                    candidate: AdmittedRevision | None = None
                    try:
                        if expected_record is not None:
                            unpinned_candidate = admit(root, spec.receipt_name, unpinned=True)
                            if unpinned_candidate.record != expected_record:
                                return None
                            candidate = admit(
                                root, spec.receipt_name, reuse=True, initial=unpinned_candidate
                            )
                        else:
                            candidate = admit(root, spec.receipt_name, reuse=True)
                        check_identity(candidate.record)
                        if (
                            measured("hash_bytes_compatible", spec.provider.compatible, candidate)
                            is not True
                        ):
                            record_incompatible(
                                _incompatibility_diagnostic(
                                    candidate.record,
                                    expected_source=spec.source,
                                    expected_capability=spec.capability_id,
                                    expected_schema_version=spec.schema_version,
                                    reason="compatible_false",
                                    root=root,
                                )
                            )
                            return None
                        candidate_coverage = measure_coverage(candidate)
                        if (candidate_coverage.source, candidate_coverage.schema_version) != (
                            spec.source,
                            candidate.record.schema_version,
                        ) or not candidate_coverage.supported:
                            return None
                        cells = frozenset(
                            c
                            for c in candidate_coverage.cells
                            if c.capability_id == spec.capability_id
                        )
                        if supersession_index.entries or supersession_index.non_serving:
                            effective_cells = set()
                            for cell in cells:
                                source_key = candidate.record.source
                                sup_entry = supersession_index.entries.get((cell, source_key))
                                if (
                                    sup_entry is not None
                                    and candidate.record.revision_id in sup_entry["superseded"]
                                ):
                                    continue
                                non_serving_ids = supersession_index.non_serving.get(
                                    (cell, source_key)
                                )
                                if (
                                    non_serving_ids
                                    and candidate.record.revision_id in non_serving_ids
                                ):
                                    continue
                                effective_cells.add(cell)
                            cells = frozenset(effective_cells)
                        loaded[root] = (candidate, cells)
                        return cells
                    except (IncompatibleRevisionError, SchemaVersionRefused) as exc:
                        diag = exc.__dict__.get("diagnostic")
                        if isinstance(diag, dict):
                            record_incompatible(diag, root)
                        else:
                            record_incompatible(
                                _incompatibility_diagnostic(
                                    candidate.record if candidate is not None else None,
                                    expected_source=spec.source,
                                    expected_capability=spec.capability_id,
                                    expected_schema_version=spec.schema_version,
                                    reason="schema_version",
                                    root=root,
                                )
                            )
                        # Incompatible identities are reported, never treated as corrupt.
                        return None
                    except (
                        OSError,
                        ValueError,
                        TypeError,
                        KeyError,
                        AttributeError,
                        RevisionVerificationError,
                    ):
                        retire = getattr(spec.provider, "_retire_corrupt_revision", None)
                        if retire is not None:
                            retired = retire(root) or retired
                        return None

                index = None
                index_factory = getattr(spec.provider, "_cache_index", None)
                if index_factory is None:
                    roots = sorted(spec.cache_dir.iterdir())
                else:
                    index = index_factory(spec.cache_dir)
                    pin_identity = (
                        expected_record.to_json() if expected_record is not None else None
                    )
                    roots = index.lookup(requested, load_candidate, pin_identity)
                    counters["index_entries_read"] = index.entries_read
                    if retired:
                        retired = False
                        loaded.clear()
                        roots = index.lookup(requested, load_candidate, pin_identity)
                        counters["index_entries_read"] += index.entries_read
                        if retired:
                            raise ValueError("cache changed repeatedly during retirement")
                counters["index_candidates"] = len(roots)
                for root in roots:
                    if root.is_symlink() or not root.is_dir() or root.name.startswith("."):
                        continue
                    if root not in loaded and load_candidate(root) is None:
                        continue
                    candidate, cells = loaded[root]
                    eligible = cells & requested
                    if not exact_archive_cache:
                        if published_only:
                            authority = getattr(
                                spec.provider, "closed_week_before_for_revision", None
                            )
                            boundary = authority(candidate) if callable(authority) else None
                            if type(boundary) is not date:
                                raise ValueError("reliable closed week boundary required")
                        assert boundary is not None
                        eligible = frozenset(
                            c for c in eligible if c.day is not None and c.day < boundary
                        )
                    # A single revision cannot be assembled from a retained
                    # fragment and a second acquisition. For a full request,
                    # reacquire it as a unit if only some dates are closed.
                    if (
                        getattr(provider, "single_revision", False) is True
                        and spec.on_gap == "dispatch"
                        and not allow_partial
                        and requested <= cells
                        and eligible != requested
                    ):
                        continue
                    if eligible:
                        if not retain_cache_overlaps:
                            for _, previous, previous_cells in candidates:
                                overlap = eligible & previous_cells
                                if overlap:
                                    _check_cache_overlap(
                                        spec.provider, previous, candidate, overlap
                                    )
                        candidates.append((root, candidate, eligible))
                if index is not None and index.fd >= 0 and not index.unchanged():
                    raise ValueError("cache changed during selection; retry preflight")
                for root, candidate, eligible in candidates:
                    selected = eligible if retain_cache_overlaps else eligible & remaining
                    if selected:
                        record_access = getattr(spec.provider, "_record_cache_access", None)
                        if record_access is not None:
                            record_access(candidate)
                        scoped.append(ScopedRevision(candidate, frozenset(selected), spec.provider))
                        remaining.difference_update(selected)
                        manifest["revisions"].append(
                            {
                                "root": str(root),
                                "record": json.loads(candidate.record.to_json()),
                                "scope": _cells(selected),
                            }
                        )
            print(
                f"preflight reused={len(requested - remaining)} remaining={len(remaining)}",
                file=sys.stderr,
            )
        schema_pinned_scopes: list[Any] = []
        explicit_candidates: list[tuple[AdmittedRevision, frozenset[CoverageCell]]] = []
        for index, row in enumerate(inputs):
            root = Path(row["root"])
            expected = (
                RevisionRecord.model_validate(row["record"]) if replay_rows is not None else None
            )
            reader = admit(root, spec.receipt_name, expected, reuse=True)
            record = reader.record
            check_identity(record)
            compatible = getattr(spec.provider, "compatible", None)
            if (
                compatible is not None
                and measured("hash_bytes_compatible", compatible, reader) is not True
            ):
                raise IncompatibleRevisionError(
                    "incompatible revision",
                    _incompatibility_diagnostic(
                        record,
                        expected_source=spec.source,
                        expected_capability=spec.capability_id,
                        expected_schema_version=spec.schema_version,
                        reason="compatible_false",
                        root=root,
                    ),
                )
            value = measure_coverage(reader)
            if (value.source, value.schema_version) != (spec.source, record.schema_version) or any(
                cell.capability_id != spec.capability_id for cell in value.cells
            ):
                raise ValueError("coverage identity mismatch")
            if (
                value.supported
                and field_schema is not None
                and (field_schema.row_validator is not None or field_schema.unique_per_cell)
            ):
                schema_pinned_scopes.append(ScopedRevision(reader, value.cells, spec.provider))
            cells = value.cells & requested if value.supported else frozenset()
            if compare_explicit_overlaps and replay_rows is None:
                for previous, previous_cells in explicit_candidates:
                    for cell in previous_cells & cells:
                        try:
                            _check_cache_overlap(
                                spec.provider,
                                previous,
                                reader,
                                frozenset({cell}),
                                require_nonempty=True,
                            )
                        except ValueError as exc:
                            raise ValueError(f"{exc}; coordinate: {_cells([cell])}") from exc
                explicit_candidates.append((reader, frozenset(cells)))
            if replay_rows is not None:
                replay_scope = replay_scopes[index]
                if compare_explicit_overlaps and replay_scope <= cells:
                    for previous in scoped:
                        overlap = previous.scope & replay_scope
                        if overlap:
                            raise ValueError(
                                "manifest duplicate scope for pins "
                                f"{previous.revision.record.revision_id}, {record.revision_id}; "
                                f"coordinates: {_cells(overlap)}"
                            )
                if not replay_scope <= cells or (
                    spec.exclusive_scopes and not replay_scope <= remaining
                ):
                    raise ValueError("manifest scope mismatch")
                cells = replay_scope
            elif spec.exclusive_scopes or compare_explicit_overlaps:
                cells = cells & remaining
            if cells:
                scoped.append(ScopedRevision(reader, frozenset(cells), spec.provider))
                remaining.difference_update(cells)
                manifest["revisions"].append(
                    {
                        "root": str(root),
                        "record": json.loads(record.to_json()),
                        "scope": _cells(cells),
                    }
                )
        if remaining and replay_rows is not None:
            raise GapError(remaining, payload=make_gap_payload(remaining, []))
        dispatch_initial = bool(
            remaining
            and (not allow_partial or dispatch_partial)
            and spec.read_policy != "strict_local"
            and (not exact_archive or not explicit_pin)
            and spec.on_gap == "dispatch"
        )
        manifest["gap_plan"] = _gap_plan(requested, remaining, dispatch_initial)
        with source_counter_scope() as sink, contract_binding_scope(resolved_binding):
            try:
                if dispatch_initial:
                    if spec.work_dir is None:
                        raise ValueError("work_dir required for acquisition")
                    spec.work_dir.mkdir(parents=True, exist_ok=True)
                    durable = RequestJournal(spec.work_dir / "journal.jsonl")
                    asked = frozenset(remaining)
                    run_id = uuid.uuid4().hex
                    durable.asked(
                        run_id,
                        "request",
                        cast(Iterable[Cell], asked),
                        auth_source=getattr(spec.provider, "auth_source", None),
                    )
                    journal = durable.events()
                    own1: set[CoverageCell] = set()
                    pass1_readers: list[AdmittedRevision] = []
                    pending_request = (durable, run_id, asked, own1)
                    counters["dispatch_attempts"] += 1
                    pass_counts["initial"] += 1
                    pass_counts["total"] += 1
                    sink.begin_dispatch()
                    try:
                        acquired = spec.provider.acquire(asked)
                        for root in acquired:
                            reader = admit(root, spec.receipt_name)
                            pass1_readers.append(reader)
                            record = reader.record
                            check_identity(record)
                            compatible = getattr(spec.provider, "compatible", None)
                            if (
                                compatible is not None
                                and measured("hash_bytes_compatible", compatible, reader)
                                is not True
                            ):
                                raise IncompatibleRevisionError(
                                    "incompatible revision",
                                    _incompatibility_diagnostic(
                                        record,
                                        expected_source=spec.source,
                                        expected_capability=spec.capability_id,
                                        expected_schema_version=spec.schema_version,
                                        reason="compatible_false",
                                        root=root,
                                    ),
                                )
                            value = measure_coverage(reader)
                            if (
                                value.source,
                                value.schema_version,
                            ) != (spec.source, record.schema_version) or any(
                                cell.capability_id != spec.capability_id for cell in value.cells
                            ):
                                raise ValueError("coverage identity mismatch")
                            register = getattr(spec.provider, "_register_cache_revision", None)
                            if (
                                spec.cache_dir is not None
                                and register is not None
                                and value.supported
                            ):
                                register(root, record)
                            cells = value.cells & asked if value.supported else frozenset()
                            if spec.exclusive_scopes:
                                if value.supported and value.cells & (requested - asked):
                                    raise ValueError("acquired revision overlaps retained coverage")
                                cells = cells & remaining
                            if cells:
                                scoped.append(
                                    ScopedRevision(reader, frozenset(cells), spec.provider)
                                )
                                own1.update(cells)
                                remaining.difference_update(cells)
                                manifest["revisions"].append(
                                    {
                                        "root": str(root),
                                        "record": json.loads(record.to_json()),
                                        "scope": _cells(cells),
                                    }
                                )
                        counters["dispatch_successes"] += 1
                    finally:
                        sink.end_dispatch()
                        manifest["pass_counts"] = dict(pass_counts)
                    for pass1_reader in pass1_readers:
                        for entry in pass1_reader.record.files:
                            pass1_reader.verify_file(entry.path)
                    close_pending()

                if (
                    field_schema is not None
                    # Archive coverage already validates the complete row inventory.
                    and not exact_archive
                    and not dispatch_partial
                    and (
                        row_spec_fields is not None
                        or not explicit_pin
                        or field_schema.row_validator is not None
                        or field_schema.unique_per_cell
                    )
                ):
                    covered_before = {cell for item in scoped for cell in item.scope} & requested
                    if compare_explicit_overlaps:
                        # Validate each complete physical revision independently, then
                        # compute field gaps only from the selected ownership scopes.
                        for item in schema_pinned_scopes:
                            scan_field_rows([item], set(item.scope), record_pit=False)
                        scan_items = list(scoped)
                    else:
                        pinned_ids = {
                            item.revision.record.revision_id for item in schema_pinned_scopes
                        }
                        scan_items = schema_pinned_scopes + [
                            item
                            for item in scoped
                            if item.revision.record.revision_id not in pinned_ids
                        ]
                    scan_target = {cell for item in scan_items for cell in item.scope}
                    initial_scan = scan_field_rows(scan_items, scan_target)
                    initial_scan.entries = [
                        entry
                        for entry in initial_scan.entries
                        if any(
                            cell in covered_before
                            and cell.capability_id == entry["capability_id"]
                            and cell.day.isoformat() == entry["day"]
                            and cell.symbol == entry["symbol"]
                            and cell.interval == entry.get("interval")
                            for cell in covered_before
                        )
                    ]
                    initial_scan.gap_cells.intersection_update(covered_before)
                    initial_entries = list(initial_scan.entries)
                    initial_gap_cells = set(initial_scan.gap_cells)
                    declared_by_cell: dict[CoverageCell, frozenset[str]] = {}
                    binding_cells: set[CoverageCell] = set()
                    for cell in sorted(covered_before, key=_supersession_sort_key):
                        bound = (
                            resolved_binding.for_cell(cell)
                            if resolved_binding is not None
                            else None
                        )
                        if bound is None:
                            if cell in initial_scan.empty_cells:
                                continue
                            declared = _declared_contracts(provider, registration, cell)
                            declared_by_cell[cell] = declared
                            for missing_contract in sorted(
                                declared - initial_scan.contracts.get(cell, set())
                            ):
                                initial_entries.append(_contract_gap_entry(cell, missing_contract))
                                initial_gap_cells.add(cell)
                            continue
                        binding_cells.add(cell)
                        expected_set = set(bound)
                        actual_set = set(initial_scan.contracts.get(cell, set()))
                        declared_by_cell[cell] = frozenset(expected_set)
                        missing_c = sorted(expected_set - actual_set)
                        for missing_contract in missing_c:
                            initial_entries.append(_contract_gap_entry(cell, missing_contract))
                        for extra_contract in sorted(actual_set - expected_set):
                            roster_entry = _contract_gap_entry(cell, extra_contract)
                            roster_entry["extra_contract"] = True
                            initial_entries.append(roster_entry)
                        if (
                            missing_c
                            or (actual_set - expected_set)
                            or (cell in initial_scan.empty_cells and expected_set)
                        ):
                            initial_gap_cells.add(cell)
                    manifest["field_gaps"] = initial_entries
                    requery_stage = _plan_stage("field_gap_requery", initial_gap_cells)
                    requery_stage["field_gap_entries"] = len(initial_entries)
                    manifest["gap_plan"]["stages"].append(requery_stage)
                    read_only_pin = (
                        explicit_pin
                        and spec.read_policy != "strict_local"
                        and spec.on_gap == "dispatch"
                        and not allow_partial
                    )
                    if allow_partial:
                        if initial_gap_cells:
                            scoped_after: list[Any] = []
                            rows_after: list[dict[str, Any]] = []
                            for item, row in zip(scoped, manifest["revisions"], strict=True):
                                kept = item.scope - initial_gap_cells
                                if kept:
                                    scoped_after.append(
                                        ScopedRevision(
                                            item.revision, frozenset(kept), item.provider
                                        )
                                    )
                                    row_copy = dict(row)
                                    row_copy["scope"] = _cells(kept)
                                    rows_after.append(row_copy)
                            scoped[:] = scoped_after
                            manifest["revisions"][:] = rows_after
                            remaining = set(
                                requested - {cell for item in scoped for cell in item.scope}
                            )
                    elif not read_only_pin and (
                        spec.read_policy == "strict_local"
                        or spec.on_gap != "dispatch"
                        or getattr(provider, "single_revision", False) is True
                    ):
                        if initial_gap_cells:
                            unresolved_field_cells.update(initial_gap_cells)
                            raise GapError(
                                initial_gap_cells,
                                payload=make_gap_payload(initial_gap_cells, initial_entries),
                            )
                    elif not read_only_pin and initial_gap_cells:
                        if spec.work_dir is None:
                            raise ValueError("work_dir required for acquisition")
                        spec.work_dir.mkdir(parents=True, exist_ok=True)
                        requery_stage["batches"] = 1
                        manifest["gap_plan"]["batches"] += 1
                        requery_cells = frozenset(initial_gap_cells)
                        requery_journal = RequestJournal(spec.work_dir / "journal.jsonl")
                        requery_run_id = uuid.uuid4().hex
                        requery_journal.asked(
                            requery_run_id,
                            "request",
                            cast(Iterable[Cell], requery_cells),
                            auth_source=getattr(spec.provider, "auth_source", None),
                        )
                        journal = requery_journal.events()
                        own2: set[CoverageCell] = set()
                        pass2_readers: list[AdmittedRevision] = []
                        pending_request = (
                            requery_journal,
                            requery_run_id,
                            requery_cells,
                            own2,
                        )
                        counters["dispatch_attempts"] += 1
                        pass_counts["field_gap_requery"] += 1
                        pass_counts["total"] += 1
                        manifest["pass_counts"] = dict(pass_counts)

                        pass2_items: list[Any] = []
                        pass2_rows: list[dict[str, Any]] = []
                        pass2_supported: list[bool] = []
                        pass2_raw: list[tuple[Any, frozenset[CoverageCell]]] = []
                        replacement_by_cell: dict[CoverageCell, Any] = {}
                        pass2_assigned: set[CoverageCell] = set()
                        sink.begin_dispatch()
                        try:
                            acquired2 = spec.provider.acquire(requery_cells)
                            for root in acquired2:
                                reader = admit(root, spec.receipt_name)
                                pass2_readers.append(reader)
                                record = reader.record
                                check_identity(record)
                                compatible = getattr(spec.provider, "compatible", None)
                                if (
                                    compatible is not None
                                    and measured("hash_bytes_compatible", compatible, reader)
                                    is not True
                                ):
                                    raise IncompatibleRevisionError(
                                        "incompatible revision",
                                        _incompatibility_diagnostic(
                                            record,
                                            expected_source=spec.source,
                                            expected_capability=spec.capability_id,
                                            expected_schema_version=spec.schema_version,
                                            reason="compatible_false",
                                            root=root,
                                        ),
                                    )
                                value = measure_coverage(reader)
                                if (
                                    value.source,
                                    value.schema_version,
                                ) != (spec.source, record.schema_version) or any(
                                    cell.capability_id != spec.capability_id for cell in value.cells
                                ):
                                    raise ValueError("coverage identity mismatch")
                                cells2 = (
                                    value.cells & requery_cells if value.supported else frozenset()
                                )
                                if (
                                    spec.exclusive_scopes
                                    and value.supported
                                    and value.cells & (requested - requery_cells)
                                ):
                                    raise ValueError("acquired revision overlaps retained coverage")
                                if value.supported and cells2:
                                    pass2_raw.append((reader, frozenset(cells2)))
                                    own2.update(cells2)
                                cells2 = frozenset(cells2 - pass2_assigned)
                                pass2_assigned.update(cells2)
                                if cells2:
                                    pass2_items.append(
                                        ScopedRevision(reader, cells2, spec.provider)
                                    )
                                    pass2_rows.append(
                                        {
                                            "root": str(root),
                                            "record": json.loads(record.to_json()),
                                            "scope": _cells(cells2),
                                        }
                                    )
                                    pass2_supported.append(value.supported)
                                    for cell in cells2:
                                        replacement_by_cell.setdefault(cell, reader)
                            counters["dispatch_successes"] += 1
                        finally:
                            sink.end_dispatch()
                        for pass2_reader in pass2_readers:
                            for entry in pass2_reader.record.files:
                                pass2_reader.verify_file(entry.path)
                        close_pending()

                        covered_by_pass2 = {cell for item in pass2_items for cell in item.scope}
                        prospective: list[Any] = []
                        for item in scoped:
                            kept = item.scope - covered_by_pass2
                            if kept:
                                prospective.append(
                                    ScopedRevision(item.revision, frozenset(kept), item.provider)
                                )
                        prospective.extend(pass2_items)
                        after_scan = scan_field_rows(prospective, set(requested))
                        for cell in sorted(
                            requery_cells & covered_by_pass2, key=_supersession_sort_key
                        ):
                            if cell in binding_cells:
                                expected_c = set(declared_by_cell.get(cell, frozenset()))
                                now_c = set(after_scan.contracts.get(cell, set()))
                                for missing_contract in sorted(expected_c - now_c):
                                    after_scan.entries.append(
                                        _contract_gap_entry(cell, missing_contract)
                                    )
                                    after_scan.gap_cells.add(cell)
                                for extra_contract in sorted(now_c - expected_c):
                                    roster_entry = _contract_gap_entry(cell, extra_contract)
                                    roster_entry["extra_contract"] = True
                                    after_scan.entries.append(roster_entry)
                                    after_scan.gap_cells.add(cell)
                                if cell in after_scan.empty_cells and expected_c:
                                    after_scan.gap_cells.add(cell)
                                continue
                            if cell in after_scan.empty_cells:
                                continue
                            expected_c = set(initial_scan.contracts.get(cell, set())) | set(
                                declared_by_cell.get(cell, frozenset())
                            )
                            now_c = after_scan.contracts.get(cell, set())
                            for missing_contract in sorted(expected_c - now_c):
                                after_scan.entries.append(
                                    _contract_gap_entry(cell, missing_contract)
                                )
                                after_scan.gap_cells.add(cell)
                        unresolved_after = set(after_scan.gap_cells) & requested
                        resolved_cells = (covered_by_pass2 & requested) - unresolved_after

                        register_hook = getattr(spec.provider, "_register_cache_revision", None)
                        for pass_item, pass_row, supported_flag in zip(
                            pass2_items, pass2_rows, pass2_supported, strict=True
                        ):
                            if (
                                spec.cache_dir is not None
                                and register_hook is not None
                                and supported_flag
                                and pass_item.scope & resolved_cells
                            ):
                                register_hook(Path(pass_row["root"]), pass_item.revision.record)

                        prior_ids_by_cell: dict[CoverageCell, set[str]] = {}
                        reduced_scoped: list[Any] = []
                        reduced_rows: list[dict[str, Any]] = []
                        for item, row in zip(scoped, manifest["revisions"], strict=True):
                            kept = item.scope - resolved_cells
                            for cell in item.scope & requery_cells:
                                prior_ids_by_cell.setdefault(cell, set()).add(
                                    item.revision.record.revision_id
                                )
                            if kept:
                                reduced_scoped.append(
                                    ScopedRevision(item.revision, frozenset(kept), item.provider)
                                )
                                updated = dict(row)
                                updated["scope"] = _cells(kept)
                                reduced_rows.append(updated)

                        superseded_ids: set[str] = set()
                        replacement_ids = {
                            replacement_reader.record.revision_id
                            for replacement_reader in replacement_by_cell.values()
                        }
                        non_serving_added = False
                        sidecar = (
                            _read_supersessions(spec.cache_dir)
                            if spec.cache_dir is not None
                            else _SupersessionIndex()
                        )
                        source_key = str(spec.source)
                        for cell in sorted(resolved_cells, key=_supersession_sort_key):
                            if cell not in replacement_by_cell:
                                continue
                            replacement_reader = replacement_by_cell[cell]
                            replacement_id = replacement_reader.record.revision_id
                            entry_key = (cell, source_key)
                            prior_sidecar = sidecar.entries.get(entry_key)
                            superseded_set = set(prior_ids_by_cell.get(cell, set())) - {
                                replacement_id
                            }
                            if prior_sidecar is not None:
                                superseded_set |= set(prior_sidecar["superseded"])
                                superseded_set -= {replacement_id}
                            superseded_ids.update(superseded_set)
                            sidecar.entries[entry_key] = {
                                "source": source_key,
                                "superseded": superseded_set,
                                "replacement_revision_id": replacement_id,
                            }
                        for raw_reader, raw_pass2_cells in pass2_raw:
                            failed_id = raw_reader.record.revision_id
                            for cell in raw_pass2_cells - resolved_cells:
                                if failed_id in prior_ids_by_cell.get(cell, set()):
                                    continue
                                sidecar.non_serving.setdefault((cell, source_key), set()).add(
                                    failed_id
                                )
                                non_serving_added = True

                        index_by_rev: dict[str, int] = {
                            item.revision.record.revision_id: index
                            for index, item in enumerate(reduced_scoped)
                        }
                        used_cells = {cell for item in reduced_scoped for cell in item.scope}
                        for item, row in zip(pass2_items, pass2_rows, strict=True):
                            scope = item.scope & resolved_cells - used_cells
                            if not scope:
                                continue
                            used_cells.update(scope)
                            rev_id = item.revision.record.revision_id
                            if rev_id in index_by_rev:
                                position = index_by_rev[rev_id]
                                merged = reduced_scoped[position].scope | scope
                                reduced_scoped[position] = ScopedRevision(
                                    item.revision, frozenset(merged), item.provider
                                )
                                merged_row = dict(reduced_rows[position])
                                merged_row["scope"] = _cells(merged)
                                reduced_rows[position] = merged_row
                            else:
                                index_by_rev[rev_id] = len(reduced_scoped)
                                reduced_scoped.append(
                                    ScopedRevision(item.revision, frozenset(scope), item.provider)
                                )
                                new_row = dict(row)
                                new_row["scope"] = _cells(scope)
                                reduced_rows.append(new_row)

                        if spec.cache_dir is not None and (resolved_cells or non_serving_added):
                            _persist_supersessions(spec.cache_dir, sidecar)
                        scoped[:] = reduced_scoped
                        manifest["revisions"][:] = reduced_rows
                        superseded_total = set(manifest["superseded_revisions"]) | (
                            superseded_ids - replacement_ids
                        )
                        manifest["superseded_revisions"] = sorted(superseded_total)

                        final_entries = [dict(entry) for entry in after_scan.entries]
                        manifest["field_gaps"] = final_entries
                        if unresolved_after:
                            unresolved_field_cells.update(unresolved_after)
                            raise GapError(
                                remaining | unresolved_after,
                                payload=make_gap_payload(
                                    remaining | unresolved_after, final_entries
                                ),
                            )
                    elif read_only_pin and initial_gap_cells:
                        read_only_field_gaps = True
                        remaining.update(initial_gap_cells)
            finally:
                manifest["source_counters"] = sink.summary()
                manifest["pass_counts"] = dict(pass_counts)
        if getattr(provider, "single_revision", False) is True and len(scoped) > 1:
            raise ValueError("single revision policy requires at most one revision")
        for item in scoped:
            for entry in item.revision.record.files:
                item.revision.verify_file(entry.path)
        close_pending()
        manifest["pit_availability"] = pit_tally.entries(
            (item.revision.record.revision_id, cell) for item in scoped for cell in item.scope
        )
        if remaining and not allow_partial and not read_only_field_gaps:
            raise GapError(remaining, payload=make_gap_payload(remaining, manifest["field_gaps"]))
        if spec.read_policy == "strict_local":
            if not _strict_local_counts_valid(counters):
                raise ValueError("strict-local host counts unavailable or nonzero")
            manifest["strict_local_zero_host_live"] = True
        manifest["status"] = "partial" if (remaining or read_only_field_gaps) else "success"
        manifest["gaps"] = _cells(remaining)
        if persist_manifest and spec.work_dir is not None:
            spec.work_dir.mkdir(parents=True, exist_ok=True)
            _persist(spec.work_dir / "manifest.json", manifest)
        print(
            f"preflight verified={len(requested - remaining)} remaining={len(remaining)}",
            file=sys.stderr,
        )
        return PreflightResult(tuple(scoped), journal, manifest, frozenset(remaining))
    except BaseException as exc:
        verified: set[CoverageCell] = set()
        verified_rows = []
        for item, row in zip(scoped, manifest["revisions"]):
            try:
                for entry in item.revision.record.files:
                    item.revision.verify_file(entry.path)
                verified.update(item.scope)
                verified_rows.append(row)
            except BaseException as evidence_error:  # noqa: BLE001
                exc.add_note(f"Failed to verify partial revision: {evidence_error!r}")
        manifest["revisions"] = verified_rows
        key_to_cell: dict[tuple[Any, Any, Any, Any], CoverageCell] = {
            (
                c.capability_id,
                c.day.isoformat() if c.day else None,
                c.symbol,
                c.interval,
            ): c
            for c in requested
        }
        field_gap_cells_in_manifest: set[CoverageCell] = set()
        for gap_entry in manifest.get("field_gaps", []):
            if isinstance(gap_entry, Mapping):
                found = key_to_cell.get(
                    (
                        gap_entry.get("capability_id"),
                        gap_entry.get("day"),
                        gap_entry.get("symbol"),
                        gap_entry.get("interval"),
                    )
                )
                if found is not None:
                    field_gap_cells_in_manifest.add(found)
        remaining = (
            (set(requested) - verified)
            | (unresolved_field_cells & requested)
            | field_gap_cells_in_manifest
        )
        try:
            close_pending(verified, skip_empty=True)
        except BaseException as evidence_error:  # noqa: BLE001
            exc.add_note(f"Failed to record partial acquisition: {evidence_error!r}")
        manifest["pass_counts"] = dict(pass_counts)
        exc_diag: dict[str, Any] | None = None
        if isinstance(exc, IncompatibleRevisionError):
            exc_diag = exc.diagnostic
        elif isinstance(exc, SchemaVersionRefused):
            raw_diag = exc.__dict__.get("diagnostic")
            exc_diag = dict(raw_diag) if isinstance(raw_diag, dict) else None
            if exc_diag is None:
                exc_diag = _incompatibility_diagnostic(
                    current_record,
                    expected_source=spec.source,
                    expected_capability=spec.capability_id,
                    expected_schema_version=spec.schema_version,
                    reason="schema_version",
                )
        if exc_diag is not None:
            record_incompatible(exc_diag)
            manifest["incompatibility"] = dict(exc_diag)
            exc.__dict__["diagnostic"] = exc_diag
        manifest["status"] = "failure"
        try:
            manifest["error"] = type(exc).__name__
            if isinstance(exc, DalHostError) and exc.__cause__ is not None:
                cause = exc.__cause__
                reason = safe_validation_reason(cause)
                if reason is not None:
                    manifest["error_reason"] = reason
                if type(cause) is ArchiveAcquisitionError:
                    manifest["archive_failure"] = {
                        "code": cause.code,
                        "cell": _cells((cause.cell,))[0],
                        "partition": cause.partition,
                    }
            manifest["gaps"] = _cells(remaining)
            if isinstance(exc, GapError):
                exc.gaps = frozenset(remaining)
                exc.payload["missing_cells"] = _cells(remaining)
                exc.payload["field_gaps"] = manifest["field_gaps"]
                exc.payload["passes"] = pass_counts["total"]
                exc.payload["pass_counts"] = dict(pass_counts)
                exc.payload["source_counters"] = manifest["source_counters"]
                exc.payload["host_counters"] = dict(counters)
                exc.payload["incompatible_candidates"] = [dict(d) for d in incompatible_candidates]
                exc.payload.setdefault("capability_id", spec.capability_id)
                exc.payload.setdefault("provider", provider_name)
                exc.payload.setdefault("source", spec.source)
                exc.payload.setdefault("schema_version", spec.schema_version)
            elif isinstance(exc, IncompatibleRevisionError):
                exc.payload["incompatible_candidates"] = [dict(d) for d in incompatible_candidates]
            elif isinstance(exc, SchemaVersionRefused):
                exc.__dict__["payload"] = {
                    "incompatibility": dict(exc_diag) if exc_diag is not None else None,
                    "incompatible_candidates": [dict(d) for d in incompatible_candidates],
                }
            if persist_manifest and spec.work_dir is not None:
                spec.work_dir.mkdir(parents=True, exist_ok=True)
                _persist(spec.work_dir / "manifest.json", manifest)
        except BaseException as evidence_error:  # noqa: BLE001
            exc.add_note(f"Failed to persist preflight evidence: {evidence_error!r}")
        try:
            print(
                f"preflight verified={len(requested - remaining)} remaining={len(remaining)}",
                file=sys.stderr,
            )
        except BaseException as progress_error:  # noqa: BLE001
            exc.add_note(f"Failed to report preflight progress: {progress_error!r}")
        try:
            exc.journal = journal  # type: ignore[attr-defined]
            exc.manifest = manifest  # type: ignore[attr-defined]
        except BaseException as evidence_error:  # noqa: BLE001
            exc.add_note(f"Failed to attach preflight evidence: {evidence_error!r}")
        raise
