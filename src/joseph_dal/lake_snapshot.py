"""Immutable local snapshots over complete, independently staged DAL exports."""

from __future__ import annotations

import copy
import json
import os
import re
import sys
from collections import OrderedDict
from collections.abc import Iterable, Mapping
from dataclasses import asdict, dataclass
from datetime import UTC, date, datetime, timedelta
from hashlib import sha256
from pathlib import Path
from tempfile import NamedTemporaryFile, TemporaryDirectory
from threading import Lock
from typing import Any
from zoneinfo import ZoneInfo

from joseph_api import RevisionRecord

from joseph_dal._locks import LOCK_EX, flock
from joseph_dal.coverage import CoverageCell
from joseph_dal.exceptions import DalHostError
from joseph_dal.export import _demand_from_json
from joseph_dal.file_reader import _document, open_export
from joseph_dal.partitioned import _isolate_payload, read_partition_manifest
from joseph_dal.preflight import _cells
from joseph_dal.row_store import COMPLETENESS_PATH, _pack
from joseph_dal.schemas import capability_descriptor, default_registry
from joseph_dal.verify import AdmittedRevision, _signature, admit_receipt_file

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


def _rows(
    root: Path,
    batch: dict[str, Any],
    policy: Cutover,
    scope: frozenset[CoverageCell],
    evidence: dict[tuple[str, CoverageCell], datetime | None],
    empty: dict[CoverageCell, set[str]],
    research_catalog_cutoff: datetime | None = None,
    research_requested: frozenset[CoverageCell] | None = None,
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
                selected = rev_scope & (research_requested or frozenset())
                if selected and research_catalog_cutoff is not None:
                    from joseph_dal.file_reader import _registration
                    from joseph_dal.row_store import iter_research_catalog

                    registration = _registration(
                        doc["provider"], revision_obj.record, revision_obj, list(rev_scope)
                    )
                    list(
                        iter_research_catalog(
                            revision_obj,
                            spec=registration.provider.row_spec,
                            cells=selected,
                            cutoff=research_catalog_cutoff,
                        )
                    )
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
    # Validate the complete retained export at its recorded cutoff.  The requested
    # cells were independently verified above at the consumer's decision cutoff.
    stream_cutoff = datetime.fromisoformat(doc["research_catalog_cutoff"]) if research else None
    stream = open_export(doc, research_catalog_cutoff=stream_cutoff)
    seen = set()
    try:
        while (event := stream.peek()) is not None:
            row = stream.next()
            cell = snapshot_cell(policy.capability_id, row)
            if cell not in revisions:
                raise ValueError(f"row outside scope {cell}")
            if policy.interval:
                if not row.get("bar_timestamp"):
                    raise ValueError("minute bars require explicit bar_timestamp")
                bar = datetime.fromisoformat(str(row["bar_timestamp"]))
                if bar.utcoffset() is None or bar > event:
                    raise ValueError("invalid bar_timestamp")
                local = bar.astimezone(zone)
                start = batch["session_open"]
                if not start:
                    raise ValueError("minute bars require a local session open")
                opening = datetime.combine(
                    local.date(), datetime.strptime(start, "%H:%M").time(), zone
                )
                if local <= opening or (local - opening) % timedelta(minutes=policy.interval):
                    raise ValueError("ambiguous minute opening observation")
                event = bar.astimezone(UTC)
            if policy.capability_id != "trading-calendar" and (
                (row.get("availability_basis") == "assumed" and not research)
                or not row.get("known_at")
                or datetime.fromisoformat(str(row["known_at"])).utcoffset() is None
            ):
                raise ValueError(f"unproven known_at {cell}")
            seen.add(cell)
            rid, when = revisions[cell]
            meta = {
                "data_provider": doc["chunks"][0]["source"],
                "source_revision": rid,
                "fetched_at": when,
            }
            if any(k in row and row[k] != v for k, v in meta.items()):
                raise ValueError(f"conflicting provenance {cell}")
            yield cell, event, {**row, **meta}
        if local_empty & seen:
            overlap = sorted(local_empty & seen, key=lambda c: (str(c.day), str(c.symbol)))
            raise ValueError(f"empty catalog cell carries rows {overlap[:3]}")
        if set(revisions) - local_empty != seen:
            raise ValueError(f"export gap {set(revisions) - local_empty - seen}")
    finally:
        stream.close()


def _select(
    root: Path,
    doc: dict[str, Any],
    requested: frozenset[CoverageCell],
    *,
    research_catalog_cutoff: datetime | None = None,
    _research_integrity_only: bool = False,
) -> tuple[list[dict[str, Any]], dict[CoverageCell, datetime], frozenset[CoverageCell]]:
    evidence: dict[tuple[str, CoverageCell], datetime | None] = {}
    completeness: dict[CoverageCell, datetime] = {}
    policy = Cutover(**{**doc["cutover"], "day": date.fromisoformat(doc["cutover"]["day"])})
    scope = _demand_from_json(doc["scope"])
    if doc["version"] != 1 or not requested or not requested <= scope:
        raise ValueError("unsupported snapshot or request outside scope")
    if not all(v.strip() for v in (policy.market, policy.history, policy.increment)) or any(
        c.day is None or c.capability_id != policy.capability_id or c.interval != policy.interval
        for c in scope
    ):
        raise ValueError("invalid cutover scope")
    _layout(root, doc)
    candidates: dict[CoverageCell, dict[str, dict[tuple[datetime, str], dict[str, Any]]]] = {}
    empty: dict[CoverageCell, set[str]] = {}
    selected_empty: set[CoverageCell] = set()
    daily = set()
    for batch in doc["batches"]:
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
        for cell, event, row in _rows(
            root,
            batch,
            policy,
            scope,
            evidence,
            empty,
            batch_cutoff,
            frozenset() if _research_integrity_only else requested,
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
    for cell in sorted(scope, key=lambda c: (str(c.day), str(c.symbol))):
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
    return rows_out, clocks_out, frozenset(selected_empty)


def _load(root: Path, pin: str) -> dict[str, Any]:
    raw = _inside(root, root / f"{_pin(pin)}.json").read_bytes()
    if _digest(raw) != pin:
        raise ValueError("snapshot digest mismatch")
    doc = json.loads(raw)
    if not isinstance(doc, dict) or doc.get("version") != 1:
        raise ValueError("unsupported snapshot version")
    return doc


def _is_research_catalog_snapshot(root: Path, pin: str) -> bool:
    """Identify a pinned research catalog for integrity-only bundle checks."""
    doc = _load(root.resolve(), pin)
    if doc["cutover"]["capability_id"] != "future-contract-catalog":
        return False
    return any(
        batch["manifest"].get("research_catalog_cutoff") is not None for batch in doc["batches"]
    )


def snapshot_layout(root: Path, pin: str, capability_id: str) -> tuple[tuple[str, ...], int | None]:
    """Discover the pinned row declaration. Full admission occurs on every read."""
    root = root.resolve()
    doc = _load(root, pin)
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
    rows: list[dict[str, Any]]
    clocks: dict[CoverageCell, datetime]
    empty: frozenset[CoverageCell]
    scope: frozenset[CoverageCell]
    identities: tuple[tuple[Path, tuple[int, ...]], ...]
    positions: dict[CoverageCell, list[int]]
    input_bytes: int

    def project(
        self, requested: frozenset[CoverageCell], scope_only: bool
    ) -> tuple[list[dict[str, Any]], dict[CoverageCell, datetime], frozenset[CoverageCell]]:
        if not requested or not requested <= self.scope:
            raise ValueError("unsupported snapshot or request outside scope")
        rows = []
        if not scope_only:
            if requested == self.scope:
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
_PURE_CACHE_MAX_INPUT_BYTES = 512 * 1024**2
_PURE_CACHE_LOCK = Lock()
_PURE_CACHE: OrderedDict[tuple[Path, str, str, str], _PureSnapshot] = OrderedDict()


def _clear_snapshot_pure_cache() -> None:
    with _PURE_CACHE_LOCK:
        _PURE_CACHE.clear()


def _reset_after_fork() -> None:
    global _PURE_CACHE_LOCK
    _PURE_CACHE_LOCK = Lock()
    _PURE_CACHE.clear()


if sys.platform != "win32":
    os.register_at_fork(after_in_child=_reset_after_fork)


def _pure_cache_key(
    root: Path, pin: str, requested: frozenset[CoverageCell]
) -> tuple[Path, str, str, str] | None:
    capabilities = {cell.capability_id for cell in requested}
    if len(capabilities) != 1:
        return None
    capability_id = next(iter(capabilities))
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


def _cached_snapshot(key: tuple[Path, str, str, str] | None) -> _PureSnapshot | None:
    if key is None:
        return None
    with _PURE_CACHE_LOCK:
        entry = _PURE_CACHE.get(key)
        if entry is None:
            return None
        _PURE_CACHE.move_to_end(key)
    changed = _changed_identity(entry.identities)
    if changed is None:
        return entry
    with _PURE_CACHE_LOCK:
        if _PURE_CACHE.get(key) is entry:
            del _PURE_CACHE[key]
    raise ValueError(f"snapshot file changed since verification: {changed}")


def _cache_snapshot(key: tuple[Path, str, str, str], entry: _PureSnapshot) -> None:
    if len(entry.rows) > _PURE_CACHE_MAX_ROWS or entry.input_bytes > _PURE_CACHE_MAX_INPUT_BYTES:
        return
    with _PURE_CACHE_LOCK:
        _PURE_CACHE[key] = entry
        _PURE_CACHE.move_to_end(key)
        while (
            len(_PURE_CACHE) > _PURE_CACHE_CAPACITY
            or sum(item.input_bytes for item in _PURE_CACHE.values()) > _PURE_CACHE_MAX_INPUT_BYTES
            or sum(len(item.rows) for item in _PURE_CACHE.values()) > _PURE_CACHE_MAX_ROWS
        ):
            _PURE_CACHE.popitem(last=False)


def _snapshot_inputs(
    root: Path,
    pin: str,
    demand: Iterable[CoverageCell],
    *,
    scope_only: bool = False,
    populate_cache: bool = True,
    research_catalog_cutoff: datetime | None = None,
) -> tuple[list[dict[str, Any]], dict[CoverageCell, datetime], frozenset[CoverageCell]]:
    root = root.resolve()
    requested = frozenset(demand)
    try:
        key = _pure_cache_key(root, pin, requested)
        cached = _cached_snapshot(key) if research_catalog_cutoff is None else None
        if cached is not None:
            return cached.project(requested, scope_only)
        manifest_path = _inside(root, root / f"{_pin(pin)}.json")
        manifest = _identity(manifest_path)
        doc = _load(root, pin)
        scope = _demand_from_json(doc["scope"])
        if not requested or not requested <= scope or key is None:
            raise ValueError("unsupported snapshot or request outside scope")
        identities = _snapshot_identities(root, pin, doc)
        if research_catalog_cutoff is None:
            rows, clocks, empty = _select(root, doc, scope)
        else:
            rows, clocks, empty = _select(
                root, doc, requested, research_catalog_cutoff=research_catalog_cutoff
            )
        if (
            _snapshot_identities(root, pin, doc) != identities
            or _identity(manifest_path) != manifest
        ):
            raise ValueError("snapshot files changed while loading")
        if research_catalog_cutoff is not None:
            return ([] if scope_only else [_isolate_payload(row) for row in rows], clocks, empty)
        if not populate_cache and not scope_only and requested == scope:
            # A cold full-scope verifier owns these fresh rows. Nothing is shared
            # with the replay cache, so no positions or isolated copy are needed.
            return rows, clocks, empty
        positions: dict[CoverageCell, list[int]] = {}
        for index, row in enumerate(rows):
            positions.setdefault(snapshot_cell(key[2], row), []).append(index)
        # File signatures include st_size. Directory signatures omit size and timestamps.
        input_bytes = sum(sig[3] for _, sig in identities if len(sig) > 3)
        entry = _PureSnapshot(rows, clocks, empty, scope, identities, positions, input_bytes)
        if populate_cache:
            _cache_snapshot(key, entry)
        return entry.project(requested, scope_only)
    except (OSError, DalHostError, ValueError, TypeError, KeyError, IndexError) as exc:
        raise ValueError(f"invalid snapshot {pin} for {_cells(requested)[:3]}: {exc}") from exc


def _verify_research_snapshot_scope(
    root: Path, pin: str
) -> tuple[dict[CoverageCell, datetime], frozenset[CoverageCell]]:
    """Verify every retained batch at its recorded export cutoff without authorizing consumption."""
    root = root.resolve()
    try:
        manifest_path = _inside(root, root / f"{_pin(pin)}.json")
        identity = _identity(manifest_path)
        doc = _load(root, pin)
        scope = _demand_from_json(doc["scope"])
        if not scope:
            raise ValueError("research snapshot scope is empty")
        before = _snapshot_identities(root, pin, doc)
        _, clocks, empty = _select(root, doc, scope, _research_integrity_only=True)
        if _snapshot_identities(root, pin, doc) != before or _identity(manifest_path) != identity:
            raise ValueError("snapshot files changed while verifying scope")
        return clocks, empty
    except (OSError, DalHostError, ValueError, TypeError, KeyError, IndexError) as exc:
        raise ValueError(f"invalid research snapshot {pin}: {exc}") from exc


def _research_snapshot_evidence(
    root: Path, pin: str, demand: Iterable[CoverageCell], *, cutoff: datetime
) -> dict[CoverageCell, dict[str, Any]]:
    """Project source evidence from pinned revision files, never from selected rows."""
    from joseph_dal.row_store import _read_research_catalog_evidence

    root = root.resolve()
    cells = frozenset(demand)
    _snapshot_inputs(root, pin, cells, research_catalog_cutoff=cutoff)
    doc = _load(root, pin)
    policy = Cutover(**{**doc["cutover"], "day": date.fromisoformat(doc["cutover"]["day"])})
    result: dict[CoverageCell, dict[str, Any]] = {}
    for batch in doc["batches"]:
        for chunk in batch["manifest"]["chunks"]:
            for rev in chunk["revisions"]:
                scope = frozenset(_demand_from_json(rev["scope"])) & cells
                selected = {
                    cell
                    for cell in scope
                    if chunk["source"]
                    == (
                        policy.history
                        if cell.day is not None and cell.day <= policy.day
                        else policy.increment
                    )
                }
                if not selected:
                    continue
                record = RevisionRecord.model_validate(rev["record"])
                revision = admit_receipt_file(
                    _inside(root, root / rev["root"]), "receipt.json", record
                )
                _, evidence, _ = _read_research_catalog_evidence(revision)
                for cell in selected:
                    if cell in result or cell not in evidence:
                        raise ValueError("ambiguous research snapshot source evidence")
                    result[cell] = evidence[cell]
    if set(result) != set(cells):
        raise ValueError("research snapshot source evidence is incomplete")
    return result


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
