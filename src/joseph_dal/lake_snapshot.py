"""Immutable local snapshots over complete, independently staged DAL exports."""

from __future__ import annotations

import copy
import json
import os
import re
import sys
from collections import OrderedDict
from collections.abc import Callable, Iterable, Mapping
from contextlib import nullcontext
from dataclasses import asdict, dataclass, field, replace
from datetime import date, datetime, timedelta
from hashlib import sha256
from pathlib import Path
from tempfile import NamedTemporaryFile, TemporaryDirectory
from threading import Lock
from types import MappingProxyType
from typing import TYPE_CHECKING, Any
from zoneinfo import ZoneInfo

from joseph_api import RevisionRecord

from joseph_dal import vector_validate, verify_cache
from joseph_dal._locks import LOCK_EX, flock
from joseph_dal.coverage import CoverageCell
from joseph_dal.exceptions import DalHostError
from joseph_dal.export import _demand_from_json
from joseph_dal.file_reader import _document, _scan_minute_export, open_export
from joseph_dal.partitioned import (
    PartitionPushdown,
    _isolate_payload,
    partition_predicate_scope,
    read_partition_manifest,
)
from joseph_dal.preflight import _cells
from joseph_dal.row_store import COMPLETENESS_PATH, _catalog_parse_scope, _pack
from joseph_dal.schemas import capability_descriptor, default_registry
from joseph_dal.verify import (
    AdmittedRevision,
    FileIdentity,
    _clear_trusted_files,
    _full_verification,
    _personal_sources,
    _signature,
    admit_receipt_file,
    trust_verified_files,
    verification_scope,
)

if TYPE_CHECKING:
    import pyarrow as pa

    from joseph_dal.streaming import ScopedRevision


@dataclass(frozen=True)
class _DirectSource:
    scoped: ScopedRevision[AdmittedRevision]
    fetched_at: datetime
    timezone: str
    session_open: str | None
    projected: bool


_PROVENANCE = {"data_provider", "source_revision", "fetched_at"}


@dataclass(frozen=True)
class Cutover:
    market: str
    capability_id: str
    interval: int | None
    day: date
    history: str
    increment: str


@dataclass(frozen=True)
class LakeExport:
    manifest: Mapping[str, Any]
    fetched_at: Mapping[str, datetime]
    timezone: str
    units: str
    transform: str
    symbol_mapping: str
    # Required local session opens for minute data (completed bars only).
    session_open: str | None = None
    source_units: str | None = None


def _digest(data: bytes) -> str:
    return sha256(data).hexdigest()


def _json(value: Any) -> bytes:
    return json.dumps(value, sort_keys=True, separators=(",", ":"), allow_nan=False).encode()


def _pin(value: str) -> str:
    if not re.fullmatch("[0-9a-f]{64}", value):
        raise ValueError("invalid snapshot digest")
    return value


def _inside(root: Path, path: Path) -> Path:
    if ".." in path.parts or path.resolve() != path or not path.is_relative_to(root):
        raise ValueError(f"unsafe lake path {path}")
    return path


def current_snapshot(root: Path) -> str | None:
    root = root.resolve()
    pointer = _inside(root, root / "CURRENT")
    try:
        return _pin(pointer.read_text())
    except FileNotFoundError:
        return None


def _object(record: dict[str, Any]) -> str:
    return "objects/" + _digest(_json(record))


def _stage(root: Path, item: LakeExport, scope: frozenset[CoverageCell]) -> dict[str, Any]:
    doc = copy.deepcopy(_document(item.manifest))
    out = {
        k: doc[k]
        for k in (
            "version",
            "status",
            "provider",
            "capability",
            "expected_chunks",
            "chunks",
            "interval",
        )
    }
    research = doc.get("research_catalog_cutoff")
    if research is not None:
        clock = datetime.fromisoformat(research)
        if clock.utcoffset() is None or doc["capability"] != "future-contract-catalog":
            raise ValueError("invalid research export convention")
        out["research_catalog_cutoff"] = research
    base = _inside(root, Path(doc["effective_location"]))
    times = {}
    objects = _inside(root, root / "objects")
    objects.mkdir(exist_ok=True)
    for chunk in out["chunks"]:
        if not _demand_from_json(chunk["demand"]) <= scope:
            raise ValueError("export outside publication scope")
        chunk.pop("effective_location", None)
        for rev in chunk["revisions"]:
            record = RevisionRecord.model_validate(rev["record"])
            when = item.fetched_at.get(record.revision_id)
            if when is None or when.utcoffset() != timedelta(0):
                raise ValueError(f"missing or non-UTC fetched_at for {record.revision_id}")
            times[record.revision_id] = when.isoformat()
            if not _demand_from_json(rev["scope"]) <= scope:
                raise ValueError("revision outside publication scope")
            source = _inside(base, Path(rev["root"]))
            admitted = admit_receipt_file(source, "receipt.json", record)
            rev["root"] = _object(rev["record"])
            dest = _inside(root, root / rev["root"])
            if not dest.exists():
                with TemporaryDirectory(dir=objects) as tmp:
                    for f in record.files:
                        path = Path(tmp) / f.path
                        path.parent.mkdir(parents=True, exist_ok=True)
                        path.write_bytes(admitted.read_bytes(f.path))
                    (Path(tmp) / "receipt.json").write_text(record.model_dump_json())
                    (Path(tmp) / "acquisition.txt").write_text(when.isoformat())
                    Path(tmp).rename(dest)
    return {
        "manifest": out,
        "fetched_at": times,
        "timezone": item.timezone,
        "units": item.units,
        "source_units": item.source_units if item.source_units is not None else item.units,
        "transform": item.transform,
        "symbol_mapping": item.symbol_mapping,
        "session_open": item.session_open,
    }


def snapshot_cell(capability_id: str, row: dict[str, Any]) -> CoverageCell:
    """Recover the scope key without replacing a physical contract symbol."""
    shape = capability_descriptor(capability_id).demand_shape
    symbol = None
    if shape.symbol_scoped:
        symbol = (
            row.get("product")
            if capability_id == "future-contract-catalog"
            else row.get("subject") or row.get("symbol")
        )
    return CoverageCell(capability_id, row["day"], symbol, row.get("interval"))


def catalog_clocks(revision: AdmittedRevision) -> dict[CoverageCell, datetime]:
    """Validate only evidence carried by this exact physical receipt."""
    record = revision.record
    if record.capability_id != "future-contract-catalog" or not any(
        f.path == COMPLETENESS_PATH for f in record.files
    ):
        return {}
    result = {}
    for day, symbol, stamp in json.loads(revision.read_bytes(COMPLETENESS_PATH)):
        cell = CoverageCell(record.capability_id, date.fromisoformat(day), symbol)
        at = datetime.fromisoformat(stamp)
        if cell in result or at.utcoffset() is None:
            raise ValueError(f"invalid catalog completeness evidence {cell}")
        result[cell] = at
    if set(result) != read_partition_manifest(revision).coverage.cells:
        raise ValueError("catalog completeness differs from revision coverage")
    return result


@dataclass(frozen=True)
class _ResearchReceipt:
    provider: str
    path: Path
    record: RevisionRecord
    scope: frozenset[CoverageCell]
    chosen: frozenset[CoverageCell]

    @classmethod
    def from_export(
        cls,
        root: Path,
        manifest: dict[str, Any],
        chunk: dict[str, Any],
        rev: dict[str, Any],
        policy: Cutover,
    ) -> _ResearchReceipt:
        cells = _demand_from_json(rev["scope"])
        chosen = frozenset(
            cell
            for cell in cells
            if chunk["source"]
            == (
                policy.history
                if cell.day is not None and cell.day <= policy.day
                else policy.increment
            )
        )
        return cls(
            manifest["provider"],
            root / _object(rev["record"]),
            RevisionRecord.model_validate(rev["record"]),
            cells,
            chosen,
        )

    def authorize(
        self, revision: AdmittedRevision, cells: frozenset[CoverageCell], cutoff: datetime
    ) -> None:
        from joseph_dal.file_reader import _registration
        from joseph_dal.row_store import iter_research_catalog

        registration = _registration(self.provider, self.record, revision, list(self.scope))
        for _ in iter_research_catalog(
            revision, spec=registration.provider.row_spec, cells=cells, cutoff=cutoff
        ):
            pass


@dataclass
class _MinuteScope:
    """Transactional staging for disjoint batches. No row leaves before validation."""

    rows: list[tuple[datetime, str, CoverageCell, dict[str, Any]]] | None
    coordinates: set[tuple[CoverageCell, datetime, str]] = field(default_factory=set)

    def add(
        self, cell: CoverageCell, event: datetime, row: dict[str, Any], meta: dict[str, Any]
    ) -> None:
        symbol = str(row.get("symbol"))
        key = cell, event, symbol
        if key in self.coordinates:
            raise ValueError(f"duplicate coordinate {cell}")
        self.coordinates.add(key)
        if self.rows is not None:
            if len(self.rows) >= _PURE_CACHE_MAX_ROWS:
                self.rows = None
            else:
                self.rows.append((event, symbol, cell, {**row, **meta}))


def _rows(
    root: Path,
    batch: dict[str, Any],
    policy: Cutover,
    scope: frozenset[CoverageCell],
    evidence: dict[tuple[str, CoverageCell], datetime | None],
    empty: dict[CoverageCell, set[str]],
    research_catalog_cutoff: datetime | None = None,
    research_requested: frozenset[CoverageCell] | None = None,
    receipts: list[_ResearchReceipt] | None = None,
    *,
    minute_scope: _MinuteScope | None = None,
    predicate_cells: frozenset[CoverageCell] | None = None,
    direct_sources: list[_DirectSource] | None = None,
) -> Iterable[tuple[CoverageCell, datetime, dict[str, Any]]]:
    doc = copy.deepcopy(batch["manifest"])
    zone = ZoneInfo(batch["timezone"])
    if any(not batch[k].strip() for k in ("units", "source_units", "transform", "symbol_mapping")):
        raise ValueError("incomplete transformation metadata")
    if (
        doc["version"] != 1
        or doc["capability"] != policy.capability_id
        or doc["interval"] != policy.interval
    ):
        raise ValueError("export dataset or interval mismatch")
    revisions = {}
    local_empty: set[CoverageCell] = set()
    for chunk in doc["chunks"]:
        if (
            chunk["gaps"]
            or chunk["field_gaps"]
            or chunk["source"] not in (policy.history, policy.increment)
        ):
            raise ValueError("export gaps or unknown source")
        for rev in chunk["revisions"]:
            record = rev["record"]
            if (record["source"], record["schema_version"], record["capability_id"]) != (
                chunk["source"],
                chunk["schema_version"],
                policy.capability_id,
            ):
                raise ValueError("incompatible receipt identity")
            if rev["root"] != _object(record):
                raise ValueError("unexpected revision path")
            path = _inside(root, root / rev["root"])
            rev["root"] = str(path)
            rid = record["revision_id"]
            stamp = batch["fetched_at"][rid]
            when = datetime.fromisoformat(stamp)
            if (
                when.utcoffset() != timedelta(0)
                or _inside(root, path / "acquisition.txt").read_text() != stamp
            ):
                raise ValueError("invalid or changed fetched_at")
            clocks = {}
            revision_obj = None
            if policy.capability_id == "future-contract-catalog":
                revision_obj = admit_receipt_file(
                    path, "receipt.json", RevisionRecord.model_validate(record)
                )
                clocks = catalog_clocks(revision_obj)
            rev_scope = frozenset(_demand_from_json(rev["scope"]))
            if revision_obj is not None and doc.get("research_catalog_cutoff") is not None:
                from joseph_dal.row_store import _read_research_catalog_evidence

                _, source_evidence, _ = _read_research_catalog_evidence(revision_obj)
                receipt = _ResearchReceipt.from_export(root, doc, chunk, rev, policy)
                if receipts is not None:
                    receipts.append(receipt)
                selected = rev_scope & (research_requested or frozenset())
                if selected and research_catalog_cutoff is not None:
                    receipt.authorize(revision_obj, selected, research_catalog_cutoff)
                if any(
                    cell not in source_evidence or source_evidence[cell]["fetched_at"] != when
                    for cell in rev_scope
                ):
                    raise ValueError("research source acquisition time missing or inconsistent")
            if revision_obj is not None:
                for empty_cell in read_partition_manifest(revision_obj).empty_cells:
                    if empty_cell not in clocks or empty_cell not in rev_scope:
                        raise ValueError(f"empty catalog cell lacks completeness {empty_cell}")
                    local_empty.add(empty_cell)
                    empty.setdefault(empty_cell, set()).add(chunk["source"])
            for cell in rev_scope:
                if cell in revisions or cell not in scope:
                    raise ValueError(f"duplicate or unexpected scope {cell}")
                revisions[cell] = (rid, when)
                if policy.capability_id == "future-contract-catalog":
                    key = (chunk["source"], cell)
                    if key in evidence:
                        raise ValueError(f"duplicate catalog scope {cell}")
                    evidence[key] = clocks.get(cell)
    if set(revisions) != {c for chunk in doc["chunks"] for c in _demand_from_json(chunk["demand"])}:
        raise ValueError("revision scope mismatch")
    research = doc.get("research_catalog_cutoff") is not None
    if research and research_catalog_cutoff is None:
        raise ValueError("research snapshot requires an explicit cutoff")
    if not research and research_catalog_cutoff is not None:
        raise ValueError("research snapshots cannot mix ordinary exports")
    # Validate the complete retained export at its recorded cutoff. Replay
    # authorizes requested cells separately, including on cache hits.
    stream_cutoff = datetime.fromisoformat(doc["research_catalog_cutoff"]) if research else None
    seen: set[CoverageCell] = set()
    validator = vector_validate.make_scope(
        policy.capability_id,
        revisions,
        doc["chunks"][0]["source"],
        zone,
        batch["session_open"],
        policy.interval,
        research,
    )

    def validate(
        event: datetime, row: dict[str, Any]
    ) -> tuple[CoverageCell, datetime, dict[str, Any]]:
        cell, event, meta = validator.check(event, row)
        seen.add(cell)
        return cell, event, meta

    def observe(stamp: datetime, row: dict[str, Any]) -> None:
        assert minute_scope is not None
        cell, event, meta = validate(stamp, row)
        minute_scope.add(cell, event, row, meta)

    batch_observe = None
    if minute_scope is not None and vector_validate.vector_ready():
        batch_observe = _minute_batch_observer(validator, seen, minute_scope)

    start_index = len(minute_scope.rows) if minute_scope and minute_scope.rows else 0
    if minute_scope is None or not _scan_minute_export(doc, observe, batch_observe):
        if minute_scope is not None:
            minute_scope.coordinates.clear()
            if minute_scope.rows is not None:
                del minute_scope.rows[start_index:]
            seen.clear()
        stream = open_export(doc, research_catalog_cutoff=stream_cutoff)
        if direct_sources is not None:
            source_revisions = tuple(stream._source_revisions)
            if (
                len(source_revisions) == 1
                and type(source_revisions[0].revision) is AdmittedRevision
            ):
                scoped = source_revisions[0]
                rid = scoped.revision.record.revision_id
                direct_sources.append(
                    _DirectSource(
                        scoped,
                        datetime.fromisoformat(batch["fetched_at"][rid]),
                        batch["timezone"],
                        batch["session_open"],
                        predicate_cells is not None,
                    )
                )
        try:
            while (event := stream.peek()) is not None:
                row = stream.next()
                if minute_scope is not None:
                    observe(event, row)
                else:
                    cell, event, meta = validate(event, row)
                    yield cell, event, {**row, **meta}
        finally:
            stream.close()
    if local_empty & seen:
        overlap = sorted(local_empty & seen, key=lambda c: (str(c.day), str(c.symbol)))
        raise ValueError(f"empty catalog cell carries rows {overlap[:3]}")
    required = set(revisions) - local_empty
    expected = required if predicate_cells is None else required & predicate_cells
    if required != seen and not expected <= seen:
        raise ValueError(f"export gap {required - seen}")


def _minute_batch_observer(
    scope: vector_validate.ValidationScope,
    seen: set[CoverageCell],
    minute_scope: _MinuteScope,
) -> Callable[[list[tuple[datetime, dict[str, Any]]]], None]:
    """Stage buffered rows after column validation, preserving stream order."""

    def observe_batch(stamped: list[tuple[datetime, dict[str, Any]]]) -> None:
        rows = [row for _, row in stamped]
        scoped = scope.with_events(vector_validate.stamp_array([stamp for stamp, _ in stamped]))
        table = vector_validate.row_table(rows)
        mask = vector_validate.validate_batch(scoped, table)
        first = vector_validate.index_of_invalid(mask)
        if first < 0:
            # The mask accepted the whole batch; sample it against the
            # row-wise reference so a wrongly accepted row stays loud.
            vector_validate.sample_replay(scoped, table)
        cells, events, metas = vector_validate.project(scoped, table)
        limit = len(rows) if first < 0 else first
        for index in range(limit):
            cell = cells[index]
            seen.add(cell)
            minute_scope.add(cell, events[index], rows[index], metas[index])
        if first >= 0:
            issue = vector_validate.first_invalid(table, mask)
            if issue is None:
                raise AssertionError("vector mask rejected a row the row-wise path accepts")
            raise issue

    return observe_batch


@dataclass(frozen=True)
class _MinuteIndex:
    """Immutable revision slices derived only from a fully verified minute pin."""

    policy: Cutover
    by_cell: Mapping[CoverageCell, tuple[int, ...]]
    revisions: tuple[tuple[frozenset[CoverageCell], bytes], ...]
    size: int

    def window(self, requested: frozenset[CoverageCell]) -> frozenset[CoverageCell]:
        selected = {i for cell in requested for i in self.by_cell[cell]}
        # Never infer coverage from just one side of an overlapping cutover.
        return frozenset(
            cell
            for i in selected
            for cell in self.revisions[i][0]
            if selected.issuperset(self.by_cell[cell])
        )

    def batches(self, cells: frozenset[CoverageCell]) -> Iterable[dict[str, Any]]:
        for i in sorted({i for cell in cells for i in self.by_cell[cell]}):
            yield json.loads(self.revisions[i][1])


_MAX_INDEX_BYTES = 32 * 1024**2


def _minute_index(doc: dict[str, Any], budget: int) -> _MinuteIndex | None:
    policy = Cutover(**{**doc["cutover"], "day": date.fromisoformat(doc["cutover"]["day"])})
    if not policy.interval and policy.capability_id != "future-contract-catalog":
        return None
    revisions: list[tuple[frozenset[CoverageCell], bytes]] = []
    by_cell: dict[CoverageCell, tuple[int, ...]] = {}
    size = 0
    for batch in doc["batches"]:
        manifest = batch["manifest"]
        for chunk in manifest["chunks"]:
            for rev in chunk["revisions"]:
                cells = _demand_from_json(rev["scope"])
                rid = rev["record"]["revision_id"]
                # Keep one independently replayable slice, never the mutable JSON tree.
                part = dict(chunk, revisions=[rev], demand=_cells(cells))
                export = dict(manifest, chunks=[part], expected_chunks=[chunk["window"]])
                times = {rid: batch["fetched_at"][rid]}
                packed = _json(dict(batch, manifest=export, fetched_at=times))
                size += len(packed)
                if size > min(_MAX_INDEX_BYTES, budget):
                    return None
                for cell in cells:
                    by_cell[cell] = (*by_cell.get(cell, ()), len(revisions))
                revisions.append((cells, packed))
    return _MinuteIndex(policy, MappingProxyType(by_cell), tuple(revisions), size)


def _requested_batches(
    batches: list[dict[str, Any]], requested: frozenset[CoverageCell]
) -> Iterable[dict[str, Any]]:
    """Replay complete intersecting revisions of an already verified snapshot."""
    for batch in batches:
        manifest = batch["manifest"]
        chunks = []
        for chunk in manifest["chunks"]:
            revisions = []
            demand: set[CoverageCell] = set()
            for revision in chunk["revisions"]:
                cells = _demand_from_json(revision["scope"])
                if not cells.isdisjoint(requested):
                    revisions.append(revision)
                    demand.update(cells)
            if revisions:
                chunks.append(dict(chunk, revisions=revisions, demand=_cells(demand)))
        if chunks:
            windows = [chunk["window"] for chunk in chunks]
            yield dict(batch, manifest=dict(manifest, chunks=chunks, expected_chunks=windows))


def _stream_minute_scope(
    root: Path, batches: list[dict[str, Any]], policy: Cutover, scope: frozenset[CoverageCell]
) -> tuple[bool, list[dict[str, Any]] | None]:
    """Check disjoint minute batches, retaining rows only within the cache budget."""
    # Publication counts are only a retention hint. Neither coverage nor row
    # integrity is inferred from them. Malformed or missing hints are optional.
    estimate = 0
    covered: set[CoverageCell] = set()
    for batch in batches:
        for chunk in batch["manifest"]["chunks"]:
            markers = chunk.get("pit_availability")
            if isinstance(markers, list):
                estimate += sum(
                    item["rows"]
                    for item in markers
                    if isinstance(item, dict) and type(item.get("rows")) is int
                )
            cells = _demand_from_json(chunk["demand"])
            if chunk["source"] != batch["manifest"]["chunks"][0]["source"]:
                return False, None
            if not covered.isdisjoint(cells) or any(
                cell.day is None
                or chunk["source"]
                != (policy.history if cell.day <= policy.day else policy.increment)
                for cell in cells
            ):
                # Overlaps require the normal cross-source conflict comparison.
                return False, None
            covered.update(cells)
    if covered != scope:
        return False, None

    # _rows validates every revision, the exact declared scope, timestamps,
    # provenance and gaps. Disjoint cells make duplicate checks batch-local.
    staged = _MinuteScope(None if estimate > _PURE_CACHE_MAX_ROWS else [])
    for batch in batches:
        staged.coordinates.clear()
        for _ in _rows(root, batch, policy, scope, {}, {}, minute_scope=staged):
            raise AssertionError("scope verification returned a row")
        covered.difference_update(cell for cell, _, _ in staged.coordinates)
    if covered:
        raise ValueError("minute coverage gap")
    if staged.rows is None:
        return True, None
    # Match _select's stable coordinate sort after its day/symbol traversal.
    staged.rows.sort(key=lambda x: (x[0], x[1], str(x[2].day), str(x[2].symbol)))
    return True, [item[3] for item in staged.rows]


def _select(
    root: Path,
    doc: dict[str, Any] | None,
    requested: frozenset[CoverageCell],
    *,
    research_catalog_cutoff: datetime | None = None,
    _research_integrity_only: bool = False,
    _scope_only: bool = False,
    _verified: _PureSnapshot | None = None,
    receipts: list[_ResearchReceipt] | None = None,
    predicate: pa.compute.Expression | None = None,
    predicate_cells: frozenset[CoverageCell] | None = None,
    direct_sources: list[_DirectSource] | None = None,
) -> tuple[
    list[dict[str, Any]] | None,
    dict[CoverageCell, datetime],
    frozenset[CoverageCell],
    tuple[str, ...],
]:
    evidence: dict[tuple[str, CoverageCell], datetime | None] = {}
    completeness: dict[CoverageCell, datetime] = {}
    batches: Iterable[dict[str, Any]]
    fields = _verified.layout[0] if _verified is not None else ()
    if doc is None:
        if _verified is None or _verified.minute_index is None or not requested <= _verified.scope:
            raise ValueError("missing verified minute index")
        policy = _verified.minute_index.policy
        scope = _verified.scope
        batches = _verified.minute_index.batches(requested)
    else:
        policy = Cutover(**{**doc["cutover"], "day": date.fromisoformat(doc["cutover"]["day"])})
        scope = _demand_from_json(doc["scope"])
        if doc["version"] != 1 or not requested or not requested <= scope:
            raise ValueError("unsupported snapshot or request outside scope")
        if not all(v.strip() for v in (policy.market, policy.history, policy.increment)) or any(
            c.day is None
            or c.capability_id != policy.capability_id
            or c.interval != policy.interval
            for c in scope
        ):
            raise ValueError("invalid cutover scope")
        batches = doc["batches"]
        if _verified is None:
            fields = _layout(root, doc)
            if _scope_only and policy.interval and not _research_integrity_only:
                verified, retained = _stream_minute_scope(root, doc["batches"], policy, scope)
                if verified:
                    return retained, {}, frozenset(), fields
        else:
            # Only a full prior verification can establish coverage, layout and
            # conflicts outside demand. Keep both sides of any requested cutover.
            if scope != _verified.scope or (_verified.receipts and not _research_integrity_only):
                raise ValueError("invalid verified projection scope")
            batches = _requested_batches(doc["batches"], requested)
    candidates: dict[CoverageCell, dict[str, dict[tuple[datetime, str], dict[str, Any]]]] = {}
    empty: dict[CoverageCell, set[str]] = {}
    selected_empty: set[CoverageCell] = set()
    daily = set()
    pushdown: PartitionPushdown | None = None
    if (
        predicate is not None
        and predicate_cells is not None
        and _verified is not None
        and predicate_cells <= requested
    ):
        pushdown = PartitionPushdown(predicate, predicate_cells)
    with partition_predicate_scope(pushdown):
        for batch in batches:
            chunks = batch["manifest"]["chunks"]
            source = chunks[0]["source"]
            batch_cutoff: datetime | None
            if _research_integrity_only:
                raw_cutoff = batch["manifest"].get("research_catalog_cutoff")
                if not isinstance(raw_cutoff, str):
                    raise ValueError("research snapshot batch lacks recorded export cutoff")
                batch_cutoff = datetime.fromisoformat(raw_cutoff)
                if batch_cutoff.utcoffset() is None:
                    raise ValueError("research snapshot export cutoff must be timezone-aware")
            else:
                batch_cutoff = research_catalog_cutoff
            sources_by_path = {}
            if _verified is not None and _verified.personal:
                sources_by_path = {
                    root / _object(rev["record"]): RevisionRecord.model_validate(rev["record"])
                    for chunk in chunks
                    for rev in chunk["revisions"]
                }
            with _personal_sources(sources_by_path):
                for cell, event, row in _rows(
                    root,
                    batch,
                    policy,
                    scope,
                    evidence,
                    empty,
                    batch_cutoff,
                    frozenset() if _research_integrity_only else requested,
                    receipts,
                    predicate_cells=predicate_cells if pushdown is not None else None,
                    direct_sources=direct_sources,
                ):
                    coords = candidates.setdefault(cell, {}).setdefault(source, {})
                    # A second daily publication for a symbol is not a second bar.
                    key = (event, str(row.get("symbol")))
                    if not policy.interval:
                        daily_key = (cell, source, key[1])
                        if daily_key in daily:
                            raise ValueError(f"duplicate daily coordinate {cell}")
                        daily.add(daily_key)
                    if key in coords:
                        raise ValueError(f"duplicate coordinate {cell}")
                    coords[key] = row
    for empty_cell, sources in empty.items():
        for source in sources:
            candidates.setdefault(empty_cell, {}).setdefault(source, {})
    result: list[tuple[tuple[datetime, str], dict[str, Any]]] = []
    checked = (
        scope if _verified is None else (pushdown.cells if pushdown is not None else requested)
    )
    for cell in sorted(checked, key=lambda c: (str(c.day), str(c.symbol))):
        assert cell.day is not None
        source = policy.history if cell.day <= policy.day else policy.increment
        options = candidates.get(cell, {})
        if source not in options:
            raise ValueError(f"coverage gap {cell} source {source}")
        selected = options[source]
        for name, values in options.items():
            if name == source:
                continue
            if values.keys() != selected.keys() or any(
                {k: v for k, v in row.items() if k not in _PROVENANCE}
                != {k: v for k, v in selected[key].items() if k not in _PROVENANCE}
                for key, row in values.items()
            ):
                raise ValueError(f"conflict at {cell} between {name} and {source}")
        if cell in requested:
            if (clock := evidence.get((source, cell))) is not None:
                completeness[cell] = clock
            if not selected:
                selected_empty.add(cell)
            result.extend(selected.items())
    rows_out = [row for _, row in sorted(result, key=lambda pair: pair[0])]
    clocks_out = {cell: stamp for cell, stamp in completeness.items() if cell in requested}
    return rows_out, clocks_out, frozenset(selected_empty), fields


def _load(root: Path, pin: str) -> dict[str, Any]:
    raw = _inside(root, root / f"{_pin(pin)}.json").read_bytes()
    if _digest(raw) != pin:
        raise ValueError("snapshot digest mismatch")
    doc = json.loads(raw)
    if not isinstance(doc, dict) or doc.get("version") != 1:
        raise ValueError("unsupported snapshot version")
    return doc


def _is_research_catalog_snapshot(root: Path, pin: str, *, for_scope_check: bool = False) -> bool:
    """Identify a pinned research catalog for integrity-only bundle checks."""
    root = root.resolve()
    key = _capability_key(root, pin, "future-contract-catalog")
    if for_scope_check and key is not None and not _full_verification():
        # Dispatch only. Consumption still checks the current verification policy.
        namespace = verify_cache.personal_namespace()
        with _PURE_CACHE_LOCK:
            entry = _PURE_CACHE.get(key)
            if entry is not None and entry.personal == namespace:
                return bool(entry.receipts)
    cached = _cached_snapshot(key)
    if cached is not None:
        return bool(cached.receipts)
    doc = _load(root, pin)
    if doc["cutover"]["capability_id"] != "future-contract-catalog":
        return False
    return any(
        batch["manifest"].get("research_catalog_cutoff") is not None for batch in doc["batches"]
    )


def _bundle_layout(
    root: Path, pin: str, capability_id: str
) -> tuple[tuple[tuple[str, ...], int | None], bool]:
    """Compare declarations only. Never use this lookup to authorize a read."""
    key = _capability_key(root.resolve(), pin, capability_id)
    if key is not None and not _full_verification():
        namespace = verify_cache.personal_namespace()
        with _PURE_CACHE_LOCK:
            entry = _PURE_CACHE.get(key)
            if entry is not None and entry.personal == namespace and entry.layout_version == key[3]:
                return entry.layout, entry.direct_source is not None
    if capability_id != "future-bar" or _full_verification() or verify_cache.personal_key():
        return snapshot_layout(root, pin, capability_id), False
    root = root.resolve()
    doc = _load(root, pin)
    layout = _declared_layout(root, doc, capability_id)
    # A speculative fetch would decode an oversized pin twice before the
    # independent row comparison. Check the same input budget before decoding.
    if not _direct_eligible(doc):
        return layout, False
    files = _snapshot_identities(root, pin, doc)
    return layout, _input_bytes(files) <= _PURE_CACHE_MAX_INPUT_BYTES


def snapshot_layout(root: Path, pin: str, capability_id: str) -> tuple[tuple[str, ...], int | None]:
    """Discover the pinned row declaration. Full admission occurs on every read."""
    root = root.resolve()
    key = _capability_key(root, pin, capability_id)
    cached = _cached_snapshot(key)
    if cached is not None and key is not None:
        if cached.layout_version != key[3]:
            raise ValueError("snapshot schema version does not match requested registry")
        return cached.layout
    return _declared_layout(root, _load(root, pin), capability_id)


def _declared_layout(
    root: Path, doc: dict[str, Any], capability_id: str
) -> tuple[tuple[str, ...], int | None]:
    policy = doc["cutover"]
    if policy["capability_id"] != capability_id:
        raise ValueError("snapshot capability mismatch")
    expected = default_registry().for_capability(capability_id)
    if any(
        chunk["schema_version"] != expected.schema_version
        for batch in doc["batches"]
        for chunk in batch["manifest"]["chunks"]
    ):
        raise ValueError("snapshot schema version does not match requested registry")
    return _layout(root, doc), policy["interval"]


def _layout(root: Path, doc: dict[str, Any]) -> tuple[str, ...]:
    identities = {
        (batch["units"], batch["symbol_mapping"], chunk["schema_version"])
        for batch in doc["batches"]
        for chunk in batch["manifest"]["chunks"]
    }
    if len(identities) != 1:
        raise ValueError("incompatible snapshot units, symbol mapping or schema version")
    layouts: set[tuple[str, ...]] = set()
    for batch in doc["batches"]:
        for chunk in batch["manifest"]["chunks"]:
            for revision in chunk["revisions"]:
                record = revision["record"]
                path = _inside(root, root / _object(record) / "row-fields.json")
                raw = path.read_bytes()
                if [f["digest"] for f in record["files"] if f["path"] == "row-fields.json"] != [
                    _digest(raw)
                ]:
                    raise ValueError("snapshot field digest mismatch")
                layouts.add(tuple(json.loads(raw)))
    if len(layouts) != 1:
        raise ValueError("inconsistent snapshot fields")
    return layouts.pop()


def read_snapshot(
    root: Path,
    pin: str,
    demand: Iterable[CoverageCell],
    *,
    research_catalog_cutoff: datetime | None = None,
) -> list[dict[str, Any]]:
    return _snapshot_inputs(root, pin, demand, research_catalog_cutoff=research_catalog_cutoff)[0]


@dataclass(frozen=True)
class _PureSnapshot:
    # None retains integrity evidence only. An empty list is a verified empty payload.
    rows: list[dict[str, Any]] | None
    clocks: dict[CoverageCell, datetime]
    empty: frozenset[CoverageCell]
    scope: frozenset[CoverageCell]
    identities: tuple[tuple[Path, tuple[int, ...]], ...]
    positions: dict[CoverageCell, list[int]]
    input_bytes: int
    layout: tuple[tuple[str, ...], int | None]
    layout_version: str
    receipts: tuple[_ResearchReceipt, ...] = ()
    row_scope: frozenset[CoverageCell] = frozenset()
    minute_index: _MinuteIndex | None = None
    personal: tuple[Path, str] | None = None
    direct_source: _DirectSource | None = None

    def window(self, requested: frozenset[CoverageCell]) -> frozenset[CoverageCell]:
        if self.minute_index is not None:
            return self.minute_index.window(requested)
        return requested

    def with_rows(
        self, capability: str, rows: list[dict[str, Any]], cells: frozenset[CoverageCell]
    ) -> _PureSnapshot:
        positions: dict[CoverageCell, list[int]] = {}
        for index, row in enumerate(rows):
            positions.setdefault(snapshot_cell(capability, row), []).append(index)
        return replace(self, rows=rows, positions=positions, row_scope=cells)

    def authorize(
        self,
        requested: frozenset[CoverageCell],
        cutoff: datetime | None,
        evidence: dict[CoverageCell, dict[str, Any]] | None,
    ) -> None:
        from joseph_dal.row_store import _read_research_catalog_evidence

        if not self.receipts:
            if cutoff is not None:
                raise ValueError("research snapshots cannot mix ordinary exports")
            return
        if cutoff is None:
            raise ValueError("research snapshot requires an explicit cutoff")
        if not requested or not requested <= self.scope:
            raise ValueError("unsupported snapshot or request outside scope")
        # Check every overlapping receipt, even the other side of a cutover.
        # Only the chosen source contributes evidence to the projected rows.
        result: dict[CoverageCell, dict[str, Any]] = {}
        verified: set[CoverageCell] = set()
        for receipt in self.receipts:
            cells = requested & receipt.scope
            if not cells:
                continue
            with _personal_sources({receipt.path: receipt.record} if self.personal else {}):
                revision = admit_receipt_file(receipt.path, "receipt.json", receipt.record)
                receipt.authorize(revision, cells, cutoff)
                verified.update(cells)
                if evidence is not None and (chosen := cells & receipt.chosen):
                    _, source, _ = _read_research_catalog_evidence(revision)
                    for cell in chosen:
                        if cell in result or cell not in source:
                            raise ValueError("ambiguous research snapshot source evidence")
                        result[cell] = source[cell]
        if verified != requested or (evidence is not None and result.keys() != requested):
            raise ValueError("research snapshot source evidence is incomplete")
        if not self.personal and (changed := _changed_identity(self.identities)):
            raise ValueError(f"snapshot file changed during authorization: {changed}")
        if evidence is not None:
            evidence.update(result)

    def project(
        self, requested: frozenset[CoverageCell], scope_only: bool
    ) -> tuple[list[dict[str, Any]], dict[CoverageCell, datetime], frozenset[CoverageCell]]:
        if not requested or not requested <= self.scope:
            raise ValueError("unsupported snapshot or request outside scope")
        rows = []
        if not scope_only:
            if self.rows is None or not requested <= self.row_scope:
                raise ValueError("snapshot scope has no cached rows")
            if requested == self.row_scope:
                rows = [_isolate_payload(row) for row in self.rows]
            else:
                # Preserve the global event/symbol order, including interleaved cells.
                indices = sorted(i for cell in requested for i in self.positions.get(cell, ()))
                rows = [_isolate_payload(self.rows[i]) for i in indices]
        return (
            rows,
            {c: self.clocks[c] for c in requested if c in self.clocks},
            self.empty & requested,
        )


_PURE_CACHE_CAPACITY = 32
_PURE_CACHE_MAX_ROWS = 1_000_000
_MAX_PROJECTION_ROWS = 8192
_PURE_CACHE_MAX_INPUT_BYTES = 512 * 1024**2
_PURE_CACHE_LOCK = Lock()
_PURE_CACHE: OrderedDict[tuple[Path, str, str, str], _PureSnapshot] = OrderedDict()
_IDENTITY_LOCK = Lock()
_IDENTITY_MEMO: dict[tuple[Path, str], tuple[tuple[Path, tuple[int, ...]], ...]] = {}


def _clear_snapshot_pure_cache() -> None:
    with _PURE_CACHE_LOCK:
        _PURE_CACHE.clear()


def _clear_identity_cache() -> None:
    with _IDENTITY_LOCK:
        _IDENTITY_MEMO.clear()


def _reset_after_fork() -> None:
    global _PURE_CACHE_LOCK, _IDENTITY_LOCK
    _PURE_CACHE_LOCK = Lock()
    _PURE_CACHE.clear()
    _IDENTITY_LOCK = Lock()
    _IDENTITY_MEMO.clear()
    _clear_trusted_files()


if sys.platform != "win32":
    os.register_at_fork(after_in_child=_reset_after_fork)


def _pure_cache_key(
    root: Path, pin: str, requested: frozenset[CoverageCell]
) -> tuple[Path, str, str, str] | None:
    capabilities = {cell.capability_id for cell in requested}
    if len(capabilities) != 1:
        return None
    return _capability_key(root, pin, next(iter(capabilities)))


def _capability_key(root: Path, pin: str, capability_id: str) -> tuple[Path, str, str, str] | None:
    try:
        schema_version = default_registry().for_capability(capability_id).schema_version
    except ValueError:
        return None
    return root, pin, capability_id, schema_version


def _identity(path: Path, directory: bool = False) -> tuple[int, ...]:
    # Directories carry no times: publishing another pin rewrites them.
    signature = _signature(os.stat(path, follow_symlinks=False))
    return signature[:3] if directory else signature


def _snapshot_identities(
    root: Path, pin: str, doc: dict[str, Any]
) -> tuple[tuple[Path, tuple[int, ...]], ...]:
    files = [root / f"{pin}.json"]
    for batch in doc["batches"]:
        for chunk in batch["manifest"]["chunks"]:
            for rev in chunk["revisions"]:
                base = root / _object(rev["record"])
                files += [base / "receipt.json", base / "acquisition.txt"]
                files += [base / entry["path"] for entry in rev["record"]["files"]]
    directories = {root}
    for path in files:
        parent = path.parent
        while parent not in directories:
            directories.add(parent)
            parent = parent.parent
    identities = [(path, _identity(path, True)) for path in sorted(directories)]
    identities += [(path, _identity(path)) for path in dict.fromkeys(files)]
    return tuple(identities)


def _changed_identity(identities: tuple[tuple[Path, tuple[int, ...]], ...]) -> Path | None:
    for path, expected in identities:
        try:
            found = _identity(path, directory=len(expected) == 3)
        except OSError:
            return path
        if found != expected:
            return path
    return None


def recheck_identity(root: Path, digest: str) -> None:
    """Re-verify every pinned file against the identities recorded in this process."""
    root = root.resolve()
    pin = _pin(digest)
    try:
        doc = _load(root, pin)
        found = _snapshot_identities(root, pin, doc)
    except OSError as exc:
        raise ValueError(
            f"snapshot file changed since verification: {exc.filename or root}"
        ) from exc
    with _IDENTITY_LOCK:
        expected = _IDENTITY_MEMO.get((root, pin))
        if expected is None:
            _IDENTITY_MEMO[(root, pin)] = found
            return
    if found != expected:
        changed = root / f"{pin}.json"
        for (path, one), (_, other) in zip(expected, found):
            if one != other:
                changed = path
                break
        with _IDENTITY_LOCK:
            if _IDENTITY_MEMO.get((root, pin)) is expected:
                del _IDENTITY_MEMO[(root, pin)]
        raise ValueError(f"snapshot file changed since verification: {changed}")


def _personal_hit(entry: _PureSnapshot) -> _PureSnapshot:
    return entry


def _personal_path(key: tuple[Path, str, str, str], bundle: str) -> tuple[Path, list[str]]:
    binding = ["personal-v1", bundle, str(key[0]), *key[1:]]
    return verify_cache.cache_dir() / binding[0] / f"{_digest(_json(binding))}.json", binding


def _save_personal(
    key: tuple[Path, str, str, str], entry: _PureSnapshot, bundle: str
) -> _PureSnapshot:
    # Persist coverage only. Replay the original rows to retain named zones and field order.
    path, binding = _personal_path(key, bundle)
    try:
        verify_cache._write(
            path,
            {
                "binding": binding,
                "fields": entry.layout[0],
                "bytes": entry.input_bytes,
                "empty": _cells(entry.empty),
                "clocks": [
                    [_cells([cell])[0], stamp.isoformat()] for cell, stamp in entry.clocks.items()
                ],
            },
        )
    except (OSError, DalHostError, ValueError, TypeError):
        pass  # Disk caching is optional, even in personal mode.
    return replace(entry, personal=(verify_cache.cache_dir(), bundle))


def _restore_personal(key: tuple[Path, str, str, str], bundle: str) -> _PureSnapshot | None:
    path, binding = _personal_path(key, bundle)
    root, pin, cap, version = key
    try:
        value = json.loads(path.read_bytes())
        if value["binding"] != binding:
            return None
        doc = _load(root, pin)
        scope = _demand_from_json(doc["scope"])
        fields = tuple(value["fields"])
        size = value["bytes"]
        if (
            not fields
            or not all(isinstance(f, str) for f in fields)
            or type(size) is not int
            or size < 0
            or doc["cutover"]["capability_id"] != cap
        ):
            return None
        clocks = {
            next(iter(_demand_from_json([cell]))): datetime.fromisoformat(stamp)
            for cell, stamp in value["clocks"]
        }
        empty = _demand_from_json(value["empty"])
        if not empty <= scope or (cap == "future-contract-catalog" and clocks.keys() != scope):
            return None
        receipts = []
        if cap == "future-contract-catalog":
            policy = Cutover(**{**doc["cutover"], "day": date.fromisoformat(doc["cutover"]["day"])})
            receipts = [
                _ResearchReceipt.from_export(root, batch["manifest"], chunk, rev, policy)
                for batch in doc["batches"]
                if batch["manifest"].get("research_catalog_cutoff") is not None
                for chunk in batch["manifest"]["chunks"]
                for rev in chunk["revisions"]
            ]
        entry = _index_snapshot(cap, None, clocks, empty, scope, (), tuple(receipts), doc, fields)
        if entry.layout_version != version:
            return None
        index = _minute_index(doc, _PURE_CACHE_MAX_INPUT_BYTES)
        return replace(
            entry,
            personal=(verify_cache.cache_dir(), bundle),
            input_bytes=max(size, entry.input_bytes + (index.size if index else 0)),
            minute_index=index,
        )
    except (OSError, DalHostError, ValueError, TypeError, KeyError, IndexError, AttributeError):
        return None


def _cached_snapshot(key: tuple[Path, str, str, str] | None) -> _PureSnapshot | None:
    if key is None or _full_verification():
        return None
    with _PURE_CACHE_LOCK:
        entry = _PURE_CACHE.get(key)
        if entry is not None:
            _PURE_CACHE.move_to_end(key)
    personal = verify_cache.personal_key()
    if personal:
        if entry is not None and entry.personal == (verify_cache.cache_dir(), personal):
            return _personal_hit(entry)
        restored = _restore_personal(key, personal)
        if restored is not None:
            _cache_snapshot(key, restored)
        return restored
    if entry is None or entry.personal:
        return None
    changed = _changed_identity(entry.identities)
    if changed is None:
        return entry
    with _PURE_CACHE_LOCK:
        if _PURE_CACHE.get(key) is entry:
            del _PURE_CACHE[key]
    raise ValueError(f"snapshot file changed since verification: {changed}")


def _cache_snapshot(key: tuple[Path, str, str, str], entry: _PureSnapshot) -> None:
    with _PURE_CACHE_LOCK:
        _PURE_CACHE[key] = entry
        _PURE_CACHE.move_to_end(key)
        while (
            len(_PURE_CACHE) > _PURE_CACHE_CAPACITY
            or sum(item.input_bytes for item in _PURE_CACHE.values()) > _PURE_CACHE_MAX_INPUT_BYTES
            or sum(len(item.rows) for item in _PURE_CACHE.values() if item.rows is not None)
            > _PURE_CACHE_MAX_ROWS
        ):
            _PURE_CACHE.popitem(last=False)


def _disk_cacheable(key: tuple[Path, str, str, str]) -> bool:
    # Catalog admission compares per-cell clocks that the disk record does not
    # carry, so catalogs always verify through the ordinary cold path.
    return key[2] != "future-contract-catalog"


def _pinned_file_identities(
    root: Path, identities: tuple[tuple[Path, tuple[int, ...]], ...]
) -> dict[str, tuple[int, ...]]:
    return {path.relative_to(root).as_posix(): sig for path, sig in identities if len(sig) > 3}


def _pin_files(root: Path, fresh: Mapping[str, tuple[int, ...]]) -> None:
    """Register verified files under the receipt directories that admit them."""
    receipts = {
        parent.as_posix()
        for parent in (Path(path).parent for path in fresh)
        if (parent / "receipt.json").as_posix() in fresh
    }
    by_dir: dict[str, dict[str, FileIdentity]] = {}
    for path, sig in fresh.items():
        current = Path(path)
        anchor = current.parent.as_posix()
        while anchor != "." and anchor not in receipts:
            anchor = Path(anchor).parent.as_posix()
        by_dir.setdefault(anchor, {})[current.relative_to(anchor).as_posix()] = (
            sig[3],
            sig[4],
            sig[5],
            sig[1],
            sig[0],
        )
    for anchor, files in by_dir.items():
        try:
            fd = os.open(
                root if anchor == "." else root / anchor,
                os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW,
            )
        except OSError:
            continue
        try:
            trust_verified_files(fd, files)
        finally:
            os.close(fd)


def _minute_index_payload(index: _MinuteIndex) -> bytes:
    return _json(
        {
            "policy": {**asdict(index.policy), "day": index.policy.day.isoformat()},
            "revisions": [[_cells(cells), packed.decode()] for cells, packed in index.revisions],
        }
    )


def _restored_minute_index(
    raw: bytes, doc: dict[str, Any], scope: frozenset[CoverageCell]
) -> _MinuteIndex | None:
    try:
        value = json.loads(raw)
        policy = Cutover(**{**doc["cutover"], "day": date.fromisoformat(doc["cutover"]["day"])})
        if not isinstance(value, dict) or value.get("policy") != {
            **asdict(policy),
            "day": policy.day.isoformat(),
        }:
            return None
        rows = value.get("revisions")
        if not isinstance(rows, list) or not rows:
            return None
        revisions: list[tuple[frozenset[CoverageCell], bytes]] = []
        for row in rows:
            if not isinstance(row, list) or len(row) != 2 or not isinstance(row[1], str):
                return None
            revisions.append((frozenset(_demand_from_json(row[0])), row[1].encode()))
    except (ValueError, TypeError, KeyError):
        return None
    by_cell: dict[CoverageCell, tuple[int, ...]] = {}
    size = 0
    for position, (cells, packed) in enumerate(revisions):
        size += len(packed)
        for cell in cells:
            by_cell[cell] = (*by_cell.get(cell, ()), position)
    if frozenset(by_cell) != scope:
        return None
    return _MinuteIndex(policy, MappingProxyType(by_cell), tuple(revisions), size)


def _save_verification(
    root: Path,
    pin: str,
    identities: tuple[tuple[Path, tuple[int, ...]], ...],
    index: _MinuteIndex | None,
) -> None:
    """Persist one completed full verification for later processes. Best effort."""
    if _full_verification():
        return
    fresh = _pinned_file_identities(root, identities)
    _pin_files(root, fresh)
    files: dict[str, verify_cache.FileIdentity] = {
        path: (sig[3], sig[4], sig[1], sig[5], os.path.realpath(root / path))
        for path, sig in fresh.items()
    }
    try:
        verify_cache.save(pin, root, files, None if index is None else _minute_index_payload(index))
    except (OSError, ValueError):
        return


def _disk_cached_snapshot(
    root: Path,
    pin: str,
    key: tuple[Path, str, str, str],
    requested: frozenset[CoverageCell],
) -> _PureSnapshot | None:
    """Rebuild the process entry from a disk record whose files all still match.

    A missing or damaged record, and any file whose identity drifted, returns
    `None` after registering the files that still match: the ordinary full
    verification then rehashes only the drifted files and refreshes the record.
    The caller caches the returned entry exactly as a cold read would.
    """
    stored = verify_cache.load(pin, root)
    if stored is None:
        return None
    doc = _load(root, pin)
    scope = _demand_from_json(doc["scope"])
    if not requested or not requested <= scope:
        raise ValueError("unsupported snapshot or request outside scope")
    identities = _snapshot_identities(root, pin, doc)
    fresh = _pinned_file_identities(root, identities)
    matched = {}
    for path, sig in fresh.items():
        found = stored.identities.get(path)
        if found is not None and (sig[3], sig[4], sig[1], sig[5]) == found[:4]:
            matched[path] = sig
    _pin_files(root, matched)
    if len(matched) != len(fresh) or len(fresh) != len(stored.identities):
        return None
    with _IDENTITY_LOCK:
        _IDENTITY_MEMO[(root, pin)] = identities
    entry = _index_snapshot(
        key[2], None, {}, frozenset(), scope, identities, (), doc, _layout(root, doc)
    )
    index = (
        None
        if stored.minute_index is None
        else _restored_minute_index(stored.minute_index, doc, scope)
    )
    if index is not None:
        entry = replace(entry, minute_index=index, input_bytes=entry.input_bytes + index.size)
    return entry


def _input_bytes(identities: tuple[tuple[Path, tuple[int, ...]], ...]) -> int:
    return sum(sig[3] for _, sig in identities if len(sig) > 3)


def _index_snapshot(
    capability: str,
    rows: list[dict[str, Any]] | None,
    clocks: dict[CoverageCell, datetime],
    empty: frozenset[CoverageCell],
    scope: frozenset[CoverageCell],
    identities: tuple[tuple[Path, tuple[int, ...]], ...],
    receipts: tuple[_ResearchReceipt, ...],
    doc: dict[str, Any],
    fields: tuple[str, ...],
) -> _PureSnapshot:
    # Charge the entire input even if only one small projection is retained.
    input_bytes = _input_bytes(identities)
    # _layout verified one common field declaration and schema across all chunks.
    version = doc["batches"][0]["manifest"]["chunks"][0]["schema_version"]
    layout = fields, doc["cutover"]["interval"]
    entry = _PureSnapshot(
        None, clocks, empty, scope, identities, {}, input_bytes, layout, version, receipts
    )
    if rows is None or len(rows) > _PURE_CACHE_MAX_ROWS:
        return entry
    return entry.with_rows(capability, rows, scope)


def _project_oversized(
    key: tuple[Path, str, str, str],
    entry: _PureSnapshot,
    rows: list[dict[str, Any]],
    requested: frozenset[CoverageCell],
    window: frozenset[CoverageCell],
    populate_cache: bool,
) -> tuple[list[dict[str, Any]], dict[CoverageCell, datetime], frozenset[CoverageCell]]:
    limit = min(_MAX_PROJECTION_ROWS, _PURE_CACHE_MAX_ROWS)
    if window != requested and (not populate_cache or len(rows) > limit):
        rows = [row for row in rows if snapshot_cell(key[2], row) in requested]
        window = requested
    if populate_cache:
        if len(rows) <= limit:
            # Replace the previous projection, never accumulate windows.
            entry = entry.with_rows(key[2], rows, window)
            _cache_snapshot(key, entry)
            return entry.project(requested, scope_only=False)
        _cache_snapshot(key, entry)
    # Fresh uncached rows are owned by this caller.
    _, clocks, empty = entry.project(requested, scope_only=True)
    return rows, clocks, empty


def _direct_eligible(doc: dict[str, Any] | None) -> bool:
    if doc is None or doc["cutover"]["capability_id"] != "future-bar":
        return False
    batches = doc["batches"]
    if (
        len(batches) != 1
        or _full_verification()
        or verify_cache.personal_key()
        or doc["cutover"]["interval"] is not None
    ):
        return False
    manifest = batches[0]["manifest"]
    chunks = manifest["chunks"]
    return (
        manifest.get("research_catalog_cutoff") is None
        and len(doc["scope"]) <= _PURE_CACHE_MAX_ROWS
        and len(chunks) == 1
        and len(chunks[0]["revisions"]) == 1
    )


def _snapshot_inputs(
    root: Path,
    pin: str,
    demand: Iterable[CoverageCell],
    *,
    scope_only: bool = False,
    populate_cache: bool = True,
    research_evidence: dict[CoverageCell, dict[str, Any]] | None = None,
    research_catalog_cutoff: datetime | None = None,
    predicate: pa.compute.Expression | None = None,
) -> tuple[list[dict[str, Any]], dict[CoverageCell, datetime], frozenset[CoverageCell]]:
    requested = frozenset(demand)
    daily = any(cell.capability_id == "future-bar" for cell in requested)
    with (
        verification_scope(),
        _catalog_parse_scope()
        if research_catalog_cutoff is not None and not _full_verification()
        else nullcontext(),
    ):
        result = _snapshot_inputs_unchecked(
            root,
            pin,
            requested,
            scope_only=scope_only,
            populate_cache=populate_cache,
            research_evidence=research_evidence,
            research_catalog_cutoff=research_catalog_cutoff,
            predicate=predicate,
        )
    if scope_only or not daily:
        return result
    from joseph_dal.research_read_guard import guard_rows

    rows, clocks, empty = result
    guard_rows(root, pin, rows)
    return rows, clocks, empty


def _snapshot_inputs_unchecked(
    root: Path,
    pin: str,
    demand: Iterable[CoverageCell],
    *,
    scope_only: bool = False,
    populate_cache: bool = True,
    research_evidence: dict[CoverageCell, dict[str, Any]] | None = None,
    research_catalog_cutoff: datetime | None = None,
    predicate: pa.compute.Expression | None = None,
) -> tuple[list[dict[str, Any]], dict[CoverageCell, datetime], frozenset[CoverageCell]]:
    root = root.resolve()
    requested = frozenset(demand)
    try:
        key = _pure_cache_key(root, pin, requested)
        cached = _cached_snapshot(key)
        if (
            cached is None
            and key is not None
            and _disk_cacheable(key)
            and not verify_cache.personal_key()
            and research_catalog_cutoff is None
        ):
            cached = _disk_cached_snapshot(root, pin, key, requested)
        if cached is not None and key is not None:
            if not requested <= cached.scope:
                raise ValueError("unsupported snapshot or request outside scope")
            if scope_only or requested <= cached.row_scope:
                cached.authorize(requested, research_catalog_cutoff, research_evidence)
                if populate_cache:
                    _cache_snapshot(key, cached)
                return cached.project(requested, scope_only)
            if not cached.receipts or cached.personal:
                cached.authorize(requested, research_catalog_cutoff, research_evidence)
                window = cached.window(requested)
                doc = _load(root, pin) if cached.minute_index is None else None
                compared = window
                direct_sources: list[_DirectSource] = []
                if cached.receipts:
                    rows, clocks, empty, _ = _select(
                        root, doc, window, _verified=cached, _research_integrity_only=True
                    )
                elif predicate is not None and window == requested:
                    compared = requested
                    rows, clocks, empty, _ = _select(
                        root,
                        doc,
                        window,
                        _verified=cached,
                        predicate=predicate,
                        predicate_cells=requested,
                        direct_sources=direct_sources if _direct_eligible(doc) else None,
                    )
                else:
                    rows, clocks, empty, _ = _select(
                        root,
                        doc,
                        window,
                        _verified=cached,
                        direct_sources=direct_sources if _direct_eligible(doc) else None,
                    )
                assert rows is not None
                if not cached.personal and (changed := _changed_identity(cached.identities)):
                    raise ValueError(f"snapshot file changed during projection: {changed}")
                if ([], clocks, empty) != cached.project(compared, scope_only=True):
                    raise ValueError("projected snapshot evidence mismatch")
                if len(direct_sources) == 1:
                    cached = replace(cached, direct_source=direct_sources[0])
                return _project_oversized(key, cached, rows, requested, window, populate_cache)
        manifest_path = _inside(root, root / f"{_pin(pin)}.json")
        manifest = _identity(manifest_path)
        doc = _load(root, pin)
        scope = _demand_from_json(doc["scope"])
        if not requested or not requested <= scope or key is None:
            raise ValueError("unsupported snapshot or request outside scope")
        identities = _snapshot_identities(root, pin, doc)
        receipts: list[_ResearchReceipt] = []
        direct_sources = []
        if scope_only and research_catalog_cutoff is None and doc["cutover"]["interval"]:
            rows, clocks, empty, fields = _select(root, doc, scope, _scope_only=True)
        elif research_catalog_cutoff is None:
            rows, clocks, empty, fields = _select(
                root, doc, scope, direct_sources=direct_sources if _direct_eligible(doc) else None
            )
        else:
            # Only the full export at the recorded clocks is reusable. Authorize
            # the consumer separately on both cold and warm reads.
            if key[2] != "future-contract-catalog":
                raise ValueError("research cutoff requires a catalog")
            rows, clocks, empty, fields = _select(
                root, doc, scope, _research_integrity_only=True, receipts=receipts
            )
        if (
            _snapshot_identities(root, pin, doc) != identities
            or _identity(manifest_path) != manifest
        ):
            raise ValueError("snapshot files changed while loading")
        with _IDENTITY_LOCK:
            _IDENTITY_MEMO[(root, pin)] = identities
        if (
            research_catalog_cutoff is None
            and not populate_cache
            and not scope_only
            and requested == scope
        ):
            assert rows is not None
            # A cold full-scope verifier owns these fresh rows. Nothing is shared
            # with the replay cache, so no positions or isolated copy are needed.
            if _disk_cacheable(key):
                _save_verification(root, pin, identities, None)
            return rows, clocks, empty
        entry = _index_snapshot(
            key[2], rows, clocks, empty, scope, identities, tuple(receipts), doc, fields
        )
        if len(direct_sources) == 1:
            entry = replace(entry, direct_source=direct_sources[0])
        entry.authorize(requested, research_catalog_cutoff, research_evidence)
        if (
            entry.rows is None
            and populate_cache
            and entry.input_bytes <= _PURE_CACHE_MAX_INPUT_BYTES
            and not receipts
        ):
            index = _minute_index(doc, _PURE_CACHE_MAX_INPUT_BYTES - entry.input_bytes)
            if index is not None:
                entry = replace(
                    entry, minute_index=index, input_bytes=entry.input_bytes + index.size
                )
        if personal := verify_cache.personal_key():
            entry = _save_personal(key, entry, personal)
        elif _disk_cacheable(key):
            _save_verification(root, pin, identities, entry.minute_index)
        if entry.rows is None and not scope_only:
            assert rows is not None
            window = entry.window(requested)
            if window != scope:
                rows = [row for row in rows if snapshot_cell(key[2], row) in window]
            return _project_oversized(key, entry, rows, requested, window, populate_cache)
        if populate_cache:
            _cache_snapshot(key, entry)
        return entry.project(requested, scope_only)
    except (OSError, DalHostError, ValueError, TypeError, KeyError, IndexError) as exc:
        raise ValueError(f"invalid snapshot {pin} for {_cells(requested)[:3]}: {exc}") from exc


def _verify_research_snapshot_scope(
    root: Path, pin: str, *, populate_cache: bool = False
) -> tuple[dict[CoverageCell, datetime], frozenset[CoverageCell]]:
    """Verify every retained batch at its recorded export cutoff without authorizing consumption."""
    root = root.resolve()
    try:
        key = _capability_key(root, pin, "future-contract-catalog")
        cached = _cached_snapshot(key)
        if cached is not None and cached.receipts:
            return cached.clocks.copy(), cached.empty
        manifest_path = _inside(root, root / f"{_pin(pin)}.json")
        identity = _identity(manifest_path)
        doc = _load(root, pin)
        scope = _demand_from_json(doc["scope"])
        if not scope:
            raise ValueError("research snapshot scope is empty")
        before = _snapshot_identities(root, pin, doc)
        receipts: list[_ResearchReceipt] = []
        rows, clocks, empty, fields = _select(
            root, doc, scope, _research_integrity_only=True, receipts=receipts
        )
        if _snapshot_identities(root, pin, doc) != before or _identity(manifest_path) != identity:
            raise ValueError("snapshot files changed while verifying scope")
        with _IDENTITY_LOCK:
            _IDENTITY_MEMO[(root, pin)] = before
        if populate_cache and key is not None and receipts:
            entry = _index_snapshot(
                key[2], rows, clocks, empty, scope, before, tuple(receipts), doc, fields
            )
            if personal := verify_cache.personal_key():
                entry = _save_personal(key, entry, personal)
            _cache_snapshot(key, entry)
            return clocks.copy(), empty
        return clocks, empty
    except (OSError, DalHostError, ValueError, TypeError, KeyError, IndexError) as exc:
        raise ValueError(f"invalid research snapshot {pin}: {exc}") from exc


def snapshot_inputs(
    root: Path, pin: str, demand: Iterable[CoverageCell]
) -> tuple[list[dict[str, Any]], dict[CoverageCell, datetime]]:
    """Return selected rows and their original receipt-bound catalog clocks."""
    rows, clocks, _ = _snapshot_inputs(root, pin, demand)
    return rows, clocks


def publish_snapshot(
    root: Path,
    exports: Iterable[LakeExport],
    demand: Iterable[CoverageCell],
    *,
    cutover: Cutover,
    parent: str | None,
    research_catalog_cutoff: datetime | None = None,
) -> str:
    root = root.resolve(strict=True)
    scope = frozenset(demand)
    with _inside(root, root / ".publish.lock").open("a") as lock:
        flock(lock, LOCK_EX)
        if current_snapshot(root) != parent:
            raise ValueError("stale parent snapshot, replan publication")
        doc = {
            "version": 1,
            "parent": parent,
            "cutover": {**asdict(cutover), "day": cutover.day.isoformat()},
            "scope": _cells(scope),
            "batches": [_stage(root, item, scope) for item in exports],
        }
        _select(root, doc, scope, research_catalog_cutoff=research_catalog_cutoff)
        raw = _json(doc)
        pin = _digest(raw)
        path = _inside(root, root / f"{pin}.json")
        if path.exists():
            if path.read_bytes() != raw:
                raise ValueError("immutable snapshot digest mismatch")
        else:
            with NamedTemporaryFile(dir=root) as manifest:
                manifest.write(raw)
                manifest.flush()
                os.link(manifest.name, path)
        with TemporaryDirectory(dir=root) as tmp:
            pointer = Path(tmp) / "CURRENT"
            pointer.write_text(pin)
            os.replace(pointer, root / "CURRENT")
        return pin


@dataclass(frozen=True)
class DeliveryComparison:
    """Independent raw-digest and normalized business comparison of two deliveries."""

    raw_digest_equal: bool
    business_equal: bool
    unit_semantics_equal: bool
    detail: str = ""


def _business_row_key(row: Mapping[str, Any]) -> str:
    business = {key: value for key, value in row.items() if key not in _PROVENANCE}
    return json.dumps(_pack(business), sort_keys=True)


def _delivery_units(doc: Mapping[str, Any]) -> set[tuple[Any, ...]]:
    return {
        (
            batch["units"],
            batch.get("source_units"),
            batch["symbol_mapping"],
            batch["transform"],
            chunk["schema_version"],
            chunk.get("interval", batch["manifest"].get("interval")),
        )
        for batch in doc["batches"]
        for chunk in batch["manifest"]["chunks"]
    }


def compare_deliveries(
    root: Path,
    left_pin: str,
    right_pin: str,
    demand: Iterable[CoverageCell],
    *,
    other_root: Path | None = None,
) -> DeliveryComparison:
    """Report raw digest equality separately from normalized business equivalence.

    Both manifests and referenced files are verified before comparison. Business
    equivalence never substitutes for locked pin identity.
    """
    left_root = root.resolve()
    right_root = other_root.resolve() if other_root is not None else left_root
    left_doc = _load(left_root, left_pin)
    right_doc = _load(right_root, right_pin)
    left_raw = _inside(left_root, left_root / f"{_pin(left_pin)}.json").read_bytes()
    right_raw = _inside(right_root, right_root / f"{_pin(right_pin)}.json").read_bytes()
    raw_equal = _digest(left_raw) == _digest(right_raw)
    requested = frozenset(demand)
    try:
        left_layout = _layout(left_root, left_doc)
        right_layout = _layout(right_root, right_doc)
        unit_equal = (
            left_layout == right_layout
            and _delivery_units(left_doc) == _delivery_units(right_doc)
            and left_doc["cutover"]["capability_id"] == right_doc["cutover"]["capability_id"]
            and left_doc["cutover"]["interval"] == right_doc["cutover"]["interval"]
        )
    except (ValueError, KeyError, TypeError, OSError) as exc:
        unit_equal = False
        detail = f"unit/layout check failed: {exc}"
    else:
        detail = "compared" if unit_equal else "unit, schema or key layout differs"
    rows_a, _clocks_a, empty_a = _snapshot_inputs(left_root, left_pin, requested)
    rows_b, _clocks_b, empty_b = _snapshot_inputs(right_root, right_pin, requested)
    biz_a = sorted(_business_row_key(row) for row in rows_a)
    biz_b = sorted(_business_row_key(row) for row in rows_b)
    business_equal = bool(unit_equal and empty_a == empty_b and biz_a == biz_b)
    return DeliveryComparison(
        raw_digest_equal=raw_equal,
        business_equal=business_equal,
        unit_semantics_equal=unit_equal,
        detail=detail,
    )
