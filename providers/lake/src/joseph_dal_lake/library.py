"""Shared local lake with a root writer lock, per-pin registrations and SQLite WAL index."""

from __future__ import annotations

import argparse
import errno
import inspect
import json
import os
import re
import sqlite3
import stat
import sys
import warnings
from collections.abc import Callable, Iterable, Iterator, Mapping, Sequence
from concurrent.futures import Executor
from contextlib import contextmanager
from dataclasses import dataclass, replace
from datetime import UTC, date, datetime, timedelta
from hashlib import sha256
from importlib import metadata
from pathlib import Path
from tempfile import NamedTemporaryFile, TemporaryDirectory
from typing import Any

from joseph_dal._locks import LOCK_EX, LOCK_NB, LOCK_UN, flock, sync_directory
from joseph_dal.coverage import CoverageCell
from joseph_dal.exceptions import DalHostError
from joseph_dal.lake_admission import LakePin
from joseph_dal.lake_snapshot import (
    Cutover,
    LakeExport,
    current_snapshot,
    publish_snapshot,
    read_snapshot,
)

LEGACY_IMPORT = "legacy_import"
NATIVE_DOWNLOAD = "native_download"
ACQUISITION_ORIGINS = frozenset({LEGACY_IMPORT, NATIVE_DOWNLOAD})

_META_DIR = ".lake-meta"
_SCHEMA_VERSION = 1
_TOKEN = re.compile(r"[A-Za-z0-9][A-Za-z0-9_.-]*")
_PIN = re.compile(r"[0-9a-f]{64}")
_CURRENT: Any = object()
_ANY_INTERVAL: Any = object()

_DDL = """
CREATE TABLE registrations (
    leaf TEXT NOT NULL,
    pin TEXT NOT NULL,
    parent TEXT,
    source_family TEXT NOT NULL,
    source TEXT NOT NULL,
    market TEXT NOT NULL,
    exchange TEXT NOT NULL,
    capability TEXT NOT NULL,
    interval INTEGER,
    acquisition_origin TEXT NOT NULL,
    imported_at TEXT NOT NULL,
    fetched_at_min TEXT NOT NULL,
    fetched_at_max TEXT NOT NULL,
    min_day TEXT NOT NULL,
    max_day TEXT NOT NULL,
    cell_count INTEGER NOT NULL,
    version INTEGER NOT NULL,
    PRIMARY KEY (leaf, pin)
);
CREATE TABLE coverage (
    leaf TEXT NOT NULL,
    pin TEXT NOT NULL,
    day TEXT NOT NULL,
    symbol TEXT NOT NULL,
    PRIMARY KEY (leaf, pin, day, symbol)
) WITHOUT ROWID;
CREATE TABLE index_state (
    key TEXT PRIMARY KEY,
    value TEXT NOT NULL
) WITHOUT ROWID;
CREATE INDEX coverage_day_symbol ON coverage (day, symbol);
CREATE INDEX coverage_symbol_day ON coverage (symbol, day);
CREATE INDEX registrations_scope ON registrations
    (market, source, capability, interval, exchange, acquisition_origin);
"""
_DDL_STATEMENTS = tuple(s.strip() for s in _DDL.split(";") if s.strip())


class LakeLockError(RuntimeError):
    """Raised immediately when another writer holds the library writer lock."""


def _token(value: Any, label: str) -> str:
    if not isinstance(value, str) or not _TOKEN.fullmatch(value):
        raise ValueError(f"invalid {label}: {value!r}")
    return value


def _pin(value: Any) -> str:
    if not isinstance(value, str) or not _PIN.fullmatch(value):
        raise ValueError("invalid snapshot pin digest")
    return value


def _canonical(value: Any) -> bytes:
    return json.dumps(value, sort_keys=True, separators=(",", ":"), allow_nan=False).encode()


def _iso_day(value: date | str | None) -> str | None:
    if value is None:
        return None
    return (value if isinstance(value, date) else date.fromisoformat(value)).isoformat()


def _check_chain(base: Path, rel: Path, *, must_exist: bool) -> Path:
    """Return base/rel after rejecting symlink or non-directory ancestors."""
    if rel.is_absolute() or ".." in rel.parts:
        raise ValueError(f"unsafe relative path {rel}")
    cur = base
    parts = rel.parts
    for i, part in enumerate(parts):
        cur = cur / part
        try:
            mode = cur.lstat().st_mode
        except FileNotFoundError:
            if must_exist:
                raise ValueError(f"missing required path {cur}") from None
            return cur
        if stat.S_ISLNK(mode):
            raise ValueError(f"symlink is not allowed in lake path: {cur}")
        if i < len(parts) - 1 and not stat.S_ISDIR(mode):
            raise ValueError(f"expected directory in lake path: {cur}")
    return cur


def leaf_relative_path(
    source_family: str,
    market: str,
    exchange: str,
    capability: str,
    interval: int | None = None,
) -> Path:
    """Return the canonical relative leaf directory for a single-source dataset."""
    for value, label in (
        (source_family, "source_family"),
        (market, "market"),
        (exchange, "exchange"),
        (capability, "capability"),
    ):
        _token(value, label)
    if interval is not None and (type(interval) is not int or interval <= 0):
        raise ValueError("interval must be a positive integer or None")
    base = Path(source_family) / market / exchange / capability
    return (base / f"{interval}m") if interval is not None else base


def _scope_from_json(rows: Any) -> frozenset[CoverageCell]:
    if not isinstance(rows, list) or not rows:
        raise ValueError("snapshot scope must be a non-empty list")
    cells = set()
    for row in rows:
        if not isinstance(row, Mapping) or not row.get("day"):
            raise ValueError("invalid snapshot scope entry")
        cells.add(
            CoverageCell(
                row["capability_id"],
                date.fromisoformat(row["day"]),
                row.get("symbol"),
                row.get("interval"),
            )
        )
    if len(cells) != len(rows):
        raise ValueError("duplicate snapshot scope cells")
    return frozenset(cells)


def _production_report() -> dict[str, Any]:
    # A v1 registration binds a snapshot and declared origin, without writer attestation.
    return {
        "qualification": "unknown",
        "writer": "unknown",
        "raw_request": "unknown",
        "raw_response": "unknown",
        "quality": "unknown",
    }


@dataclass(frozen=True)
class Registration:
    """Immutable per-pin registration bound to one leaf, source, exchange and origin."""

    root: Path
    leaf: str
    pin: str
    parent: str | None
    source_family: str
    source: str
    market: str
    exchange: str
    capability: str
    interval: int | None
    acquisition_origin: str
    imported_at: str
    fetched_at_min: str
    fetched_at_max: str
    min_day: str
    max_day: str
    cell_count: int
    scope: frozenset[CoverageCell]
    version: int = 1

    @property
    def production(self) -> dict[str, Any]:
        """Report evidence separately from the immutable registration record."""
        return _production_report()

    def lake_pin(self) -> LakePin:
        """Return the admission pin for this exact leaf and snapshot digest."""
        return LakePin(self.root.resolve(), self.pin, self.scope)

    def to_record(self) -> dict[str, Any]:
        return {
            "version": self.version,
            "leaf": self.leaf,
            "pin": self.pin,
            "parent": self.parent,
            "source_family": self.source_family,
            "source": self.source,
            "market": self.market,
            "exchange": self.exchange,
            "capability": self.capability,
            "interval": self.interval,
            "acquisition_origin": self.acquisition_origin,
            "imported_at": self.imported_at,
            "fetched_at_min": self.fetched_at_min,
            "fetched_at_max": self.fetched_at_max,
            "min_day": self.min_day,
            "max_day": self.max_day,
            "cell_count": self.cell_count,
        }

    @classmethod
    def from_record(
        cls, record: Mapping[str, Any], *, root: Path, scope: frozenset[CoverageCell]
    ) -> Registration:
        interval = record.get("interval")
        if interval is not None and (type(interval) is not int or interval <= 0):
            raise ValueError("invalid registration interval")
        if record.get("acquisition_origin") not in ACQUISITION_ORIGINS:
            raise ValueError("invalid registration acquisition_origin")
        if int(record.get("version", 0)) != 1:
            raise ValueError("unsupported registration version")
        return cls(
            root=root,
            leaf=str(record["leaf"]),
            pin=_pin(record["pin"]),
            parent=_pin(record["parent"]) if record.get("parent") is not None else None,
            source_family=_token(record["source_family"], "source_family"),
            source=str(record["source"]),
            market=_token(record["market"], "market"),
            exchange=_token(record["exchange"], "exchange"),
            capability=_token(record["capability"], "capability"),
            interval=interval,
            acquisition_origin=str(record["acquisition_origin"]),
            imported_at=str(record["imported_at"]),
            fetched_at_min=str(record["fetched_at_min"]),
            fetched_at_max=str(record["fetched_at_max"]),
            min_day=str(record["min_day"]),
            max_day=str(record["max_day"]),
            cell_count=int(record["cell_count"]),
            scope=scope,
            version=int(record.get("version", 0)),
        )


def _read_verified_manifest(leaf_root: Path, pin: str) -> dict[str, Any]:
    path = _check_chain(leaf_root, Path(f"{_pin(pin)}.json"), must_exist=True)
    if not stat.S_ISREG(path.lstat().st_mode):
        raise ValueError(f"snapshot manifest is not a regular file: {path}")
    raw = path.read_bytes()
    if sha256(raw).hexdigest() != pin:
        raise ValueError(f"snapshot digest mismatch for {pin}")
    doc = json.loads(raw)
    if not isinstance(doc, dict) or doc.get("version") != 1:
        raise ValueError("unsupported snapshot manifest version")
    return doc


def _check_doc_source(
    doc: Mapping[str, Any], *, capability: str, interval: int | None, source: str
) -> None:
    cutover = doc["cutover"]
    if (
        not source
        or cutover["capability_id"] != capability
        or cutover.get("interval") != interval
        or cutover["history"] != source
        or cutover["increment"] != source
    ):
        raise ValueError("registration source, capability or interval differs from cutover")
    batches = doc.get("batches")
    if not isinstance(batches, list) or not batches:
        raise ValueError("snapshot has no batches")
    for batch in batches:
        chunks = batch["manifest"]["chunks"]
        if not chunks:
            raise ValueError("snapshot batch has no chunks")
        for chunk in chunks:
            if chunk["source"] != source:
                raise ValueError("mixed sources inside a single-source leaf")
            for rev in chunk["revisions"]:
                if rev["record"]["source"] != source:
                    raise ValueError("receipt source differs from leaf source")


def _verify_registration(
    library_root: Path,
    leaf_root: Path,
    *,
    source_family: str,
    market: str,
    exchange: str,
    pin: str,
    source: str | None,
    acquisition_origin: str,
    imported_at: str | None,
    research_catalog_cutoff: datetime | None = None,
    _integrity_only: bool = False,
) -> Registration:
    pin = _pin(pin)
    if acquisition_origin not in ACQUISITION_ORIGINS:
        raise ValueError(f"invalid acquisition_origin {acquisition_origin!r}")
    if leaf_root.resolve() != leaf_root or not leaf_root.is_relative_to(library_root):
        raise ValueError(f"leaf must be a real directory inside the library: {leaf_root}")
    if leaf_root == library_root:
        raise ValueError("leaf must be a child directory of the library root")
    leaf_rel = leaf_root.relative_to(library_root)
    if not stat.S_ISDIR(_check_chain(library_root, leaf_rel, must_exist=True).lstat().st_mode):
        raise ValueError("leaf is not a real directory")
    doc = _read_verified_manifest(leaf_root, pin)
    cutover = doc["cutover"]
    capability = _token(cutover["capability_id"], "capability")
    interval = cutover.get("interval")
    if leaf_relative_path(source_family, market, exchange, capability, interval) != leaf_rel:
        raise ValueError(f"leaf path {leaf_rel} does not match canonical dataset path")
    exact_source = cutover["history"]
    if not isinstance(exact_source, str) or (source is not None and source != exact_source):
        raise ValueError("leaf source differs from cutover source")
    _check_doc_source(doc, capability=capability, interval=interval, source=exact_source)
    stamps: list[datetime] = []
    for batch in doc["batches"]:
        fetched = batch["fetched_at"]
        rids = {
            rev["record"]["revision_id"]
            for chunk in batch["manifest"]["chunks"]
            for rev in chunk["revisions"]
        }
        if not rids <= set(fetched):
            raise ValueError("batch is missing fetched_at for a revision")
        for rid in rids:
            when = datetime.fromisoformat(fetched[rid])
            if when.utcoffset() != timedelta(0):
                raise ValueError("fetched_at must be UTC")
            stamps.append(when)
    if not stamps:
        raise ValueError("snapshot has no original fetched_at evidence")
    scope = _scope_from_json(doc.get("scope"))
    for cell in scope:
        if cell.capability_id != capability or cell.interval != interval or cell.day is None:
            raise ValueError("scope cell does not match leaf capability or interval")
    from joseph_dal.lake_snapshot import (
        _is_research_catalog_snapshot,
        _snapshot_inputs,
        _verify_research_snapshot_scope,
    )

    if (
        _integrity_only
        and capability == "future-contract-catalog"
        and _is_research_catalog_snapshot(leaf_root, pin)
    ):
        clocks, _ = _verify_research_snapshot_scope(leaf_root, pin)
        if set(clocks) != scope:
            raise ValueError("research snapshot lacks complete catalog clocks")
    else:
        # Older hosts verify the same inputs but always populate their replay cache.
        options = {}
        if _integrity_only:
            parameter = inspect.signature(_snapshot_inputs).parameters.get("populate_cache")
            if parameter is not None and parameter.kind in (
                inspect.Parameter.KEYWORD_ONLY,
                inspect.Parameter.POSITIONAL_OR_KEYWORD,
            ):
                options["populate_cache"] = False
        rows, clocks, empty = _snapshot_inputs(
            leaf_root,
            pin,
            scope,
            research_catalog_cutoff=research_catalog_cutoff,
            **options,
        )
        if (not rows and (empty != scope or set(clocks) != scope)) or any(
            row.get("data_provider") != exact_source for row in rows
        ):
            raise ValueError("snapshot rows disagree with the leaf source")
    days = sorted(cell.day for cell in scope if cell.day is not None)
    return Registration(
        root=leaf_root,
        leaf=leaf_rel.as_posix(),
        pin=pin,
        parent=_pin(doc["parent"]) if doc.get("parent") is not None else None,
        source_family=source_family,
        source=exact_source,
        market=market,
        exchange=exchange,
        capability=capability,
        interval=interval,
        acquisition_origin=acquisition_origin,
        imported_at=imported_at or datetime.now(UTC).isoformat(),
        fetched_at_min=min(stamps).isoformat(),
        fetched_at_max=max(stamps).isoformat(),
        min_day=days[0].isoformat(),
        max_day=days[-1].isoformat(),
        cell_count=len(scope),
        scope=scope,
    )


def _verify_registration_file(root: Path, path: Path) -> Registration:
    registrations = root / _META_DIR / "registrations"
    rel_to_meta = path.relative_to(registrations)
    _check_chain(registrations, rel_to_meta, must_exist=True)
    leaf_rel = Path(*rel_to_meta.parts[:-1])
    if len(leaf_rel.parts) not in (4, 5) or not all(
        _TOKEN.fullmatch(part) for part in leaf_rel.parts
    ):
        raise ValueError(f"invalid registration leaf path {leaf_rel}")
    if not _PIN.fullmatch(path.stem) or path.name != f"{path.stem}.json":
        raise ValueError(f"invalid registration file name {path.name}")
    record = json.loads(path.read_bytes())
    if not isinstance(record, dict) or record.get("version") != 1:
        raise ValueError(f"unsupported registration version in {path}")
    if record.get("pin") != path.stem or record.get("leaf") != leaf_rel.as_posix():
        raise ValueError(f"registration key mismatch in {path}")
    leaf_root = root / leaf_rel
    reg = _verify_registration(
        root,
        leaf_root,
        source_family=record["source_family"],
        market=record["market"],
        exchange=record["exchange"],
        pin=path.stem,
        source=record["source"],
        acquisition_origin=record["acquisition_origin"],
        imported_at=record["imported_at"],
        _integrity_only=True,
    )
    if reg.to_record() != record:
        raise ValueError(f"registration record disagrees with manifest {path}")
    return reg


# Version 1 supplies an isolated executor factory and a per-file verifier.
# The host retains registration enumeration, ordering, locking and publication.
_RebuildBackend = tuple[Callable[[int], Executor], Callable[[Path, Path], Registration]]


def _resolve_rebuild_backend(backend: str) -> _RebuildBackend | None:
    if backend == "python":
        return None
    if backend not in ("auto", "native"):
        raise ValueError("backend must be auto, native or python")
    try:
        plugins = metadata.entry_points(group="joseph_dal_lake.rebuild", name="native")
        if len(plugins) == 1:
            plugin = next(iter(plugins)).load()
            pool, verify = plugin(1)
            if not callable(pool) or not callable(verify):
                raise TypeError("invalid rebuild backend")
            return pool, verify
    except (ImportError, OSError, AttributeError, RuntimeError, TypeError, ValueError):
        # Do not echo plugin exceptions or include them in CLI tracebacks.
        reason = "compatibility check failed"
    else:
        if not plugins:
            if backend == "auto":
                return None
            raise RuntimeError("native rebuild backend is not installed")
        reason = "multiple plugins installed"

    # No data or registration paths are passed to the probe. Once selected,
    # executor and verification errors must propagate without a retry.
    message = f"native rebuild backend unavailable: {reason}"
    if backend == "native":
        raise RuntimeError(message)
    warnings.warn(f"{message}; using Python", RuntimeWarning, stacklevel=3)
    return None


def _check_reader(leaf: Path, scope: frozenset[CoverageCell], cutoff: datetime | None) -> None:
    """Check compatibility before acquisition or any change to CURRENT."""
    from joseph_dal.lake_snapshot import _snapshot_inputs

    inspect.signature(_snapshot_inputs).bind(leaf, None, scope, research_catalog_cutoff=cutoff)


class LakeLibrary:
    """Manage one local lake root with a nonblocking root lock and rebuildable index."""

    def __init__(self, root: str | Path, *, create: bool = True) -> None:
        if isinstance(root, str) and not root.strip():
            raise ValueError("library root must be a non-empty path")
        path = Path(root)
        if create:
            path.mkdir(parents=True, exist_ok=True)
        resolved = path.resolve(strict=True)
        if not resolved.is_dir() or resolved.lstat().st_mode & stat.S_IFLNK:
            raise ValueError(f"library root is not a directory: {path}")
        self.root = resolved
        self.meta_dir = resolved / _META_DIR
        self.registrations_dir = self.meta_dir / "registrations"
        self.index_path = self.meta_dir / "index.sqlite3"

    def _check_base_paths(self) -> None:
        if not stat.S_ISDIR(self.root.lstat().st_mode) or self.root.is_symlink():
            raise ValueError("library root is not a real directory")
        _check_chain(self.root, Path(_META_DIR) / "registrations", must_exist=False)
        for name in ("index.sqlite3", "index.sqlite3-wal", "index.sqlite3-shm"):
            _check_chain(self.root, Path(_META_DIR) / name, must_exist=False)

    def _check_lock_path(self) -> None:
        lock_path = self.root / ".writer.lock"
        try:
            mode = lock_path.lstat().st_mode
        except FileNotFoundError:
            return
        if stat.S_ISLNK(mode) or not stat.S_ISREG(mode):
            raise ValueError("writer lock must be a regular non-symlink file")

    def _check_leaf_paths(self, leaf_rel: Path, *, must_exist: bool) -> None:
        _check_chain(self.root, leaf_rel, must_exist=must_exist)
        leaf_root = self.root / leaf_rel
        try:
            mode = leaf_root.lstat().st_mode
        except FileNotFoundError:
            return
        if not stat.S_ISDIR(mode):
            raise ValueError(f"leaf path is not a real directory: {leaf_root}")
        for name in (".publish.lock", "CURRENT"):
            p = leaf_root / name
            try:
                pmode = p.lstat().st_mode
            except FileNotFoundError:
                continue
            if stat.S_ISLNK(pmode):
                raise ValueError(f"symlink is not allowed for leaf {name}")

    def _ensure_meta(self) -> None:
        self._check_base_paths()
        self.meta_dir.mkdir(exist_ok=True)
        self.registrations_dir.mkdir(exist_ok=True)
        self._check_base_paths()

    @contextmanager
    def writer_lock(self) -> Iterator[None]:
        """Hold the root nonblocking exclusive flock; competitors raise LakeLockError."""
        self._check_lock_path()
        fd = os.open(
            self.root / ".writer.lock",
            os.O_CREAT | os.O_RDWR | getattr(os, "O_NOFOLLOW", 0),
            0o644,
        )
        with os.fdopen(fd, "a+") as handle:
            try:
                flock(handle, LOCK_EX | LOCK_NB)
            except OSError as exc:
                if exc.errno in (errno.EAGAIN, errno.EWOULDBLOCK):
                    raise LakeLockError(f"another lake writer holds {self.root}") from exc
                raise
            try:
                self._check_lock_path()
                yield
            finally:
                flock(handle, LOCK_UN)

    def _connect(self, path: Path | None = None, *, write: bool) -> sqlite3.Connection:
        target = self.index_path if path is None else path
        if write:
            conn = sqlite3.connect(target, timeout=5.0, isolation_level=None)
            conn.execute("PRAGMA busy_timeout=5000")
            conn.execute("PRAGMA journal_mode=WAL")
            conn.execute("PRAGMA synchronous=FULL")
            return conn
        conn = sqlite3.connect(
            f"file:{target}?mode=ro", uri=True, timeout=5.0, isolation_level=None
        )
        conn.execute("PRAGMA busy_timeout=5000")
        conn.execute("PRAGMA query_only=ON")
        return conn

    @staticmethod
    def _index_current(conn: sqlite3.Connection) -> bool:
        try:
            version = conn.execute("PRAGMA user_version").fetchone()[0]
            tables = {
                row[0]
                for row in conn.execute(
                    "SELECT name FROM sqlite_master WHERE type='table'"
                ).fetchall()
            }
            if (
                version != _SCHEMA_VERSION
                or not {
                    "registrations",
                    "coverage",
                    "index_state",
                }
                <= tables
            ):
                return False
            row = conn.execute("SELECT value FROM index_state WHERE key='complete'").fetchone()
            return row is not None and row[0] == "1"
        except sqlite3.DatabaseError:
            return False

    @staticmethod
    def _index_registration(conn: sqlite3.Connection, reg: Registration) -> None:
        rec = reg.to_record()
        cols = tuple(rec)
        conn.execute(
            f"INSERT OR REPLACE INTO registrations ({', '.join(cols)}) "
            f"VALUES ({', '.join('?' for _ in cols)})",
            tuple(rec[c] for c in cols),
        )
        conn.execute("DELETE FROM coverage WHERE leaf=? AND pin=?", (reg.leaf, reg.pin))
        conn.executemany(
            "INSERT OR IGNORE INTO coverage (leaf, pin, day, symbol) VALUES (?, ?, ?, ?)",
            [
                (reg.leaf, reg.pin, cell.day.isoformat(), cell.symbol or "")
                for cell in sorted(reg.scope, key=lambda c: (c.day or date.min, c.symbol or ""))
                if cell.day is not None
            ],
        )

    def _record_path(self, leaf_rel: str, pin: str) -> Path:
        rel = Path(leaf_rel)
        if rel.is_absolute() or ".." in rel.parts or not rel.parts:
            raise ValueError(f"unsafe leaf path {leaf_rel}")
        return self.registrations_dir.joinpath(rel) / f"{_pin(pin)}.json"

    def _check_record_path(self, leaf_rel: str, pin: str, *, must_exist: bool) -> Path:
        self._check_base_paths()
        leaf_dir = _check_chain(self.registrations_dir, Path(leaf_rel), must_exist=must_exist)
        target = leaf_dir / f"{_pin(pin)}.json"
        try:
            mode = target.lstat().st_mode
        except FileNotFoundError:
            if must_exist:
                raise ValueError(f"missing registration record for {pin}") from None
            return target
        if stat.S_ISLNK(mode) or not stat.S_ISREG(mode):
            raise ValueError("registration record must be a regular non-symlink file")
        return target

    def _write_record(self, reg: Registration) -> Registration:
        self._check_record_path(reg.leaf, reg.pin, must_exist=False)
        target = self._record_path(reg.leaf, reg.pin)
        target.parent.mkdir(parents=True, exist_ok=True)
        self._check_record_path(reg.leaf, reg.pin, must_exist=False)
        raw = _canonical(reg.to_record())
        tmp_name = ""
        try:
            with NamedTemporaryFile(dir=target.parent, delete=False) as tmp:
                tmp_name = tmp.name
                tmp.write(raw)
                tmp.flush()
                os.fsync(tmp.fileno())
            try:
                os.link(tmp_name, target)
            except FileExistsError:
                self._check_record_path(reg.leaf, reg.pin, must_exist=True)
                existing = json.loads(target.read_bytes())
                if not isinstance(existing, dict):
                    raise TypeError("invalid existing registration record")
                existing_cmp = {k: v for k, v in existing.items() if k != "imported_at"}
                candidate_cmp = {k: v for k, v in reg.to_record().items() if k != "imported_at"}
                if existing_cmp != candidate_cmp:
                    raise ValueError(f"immutable registration conflict for {reg.leaf} {reg.pin}")
                return replace(reg, imported_at=str(existing["imported_at"]))
            sync_directory(target.parent)
            return reg
        finally:
            if tmp_name:
                Path(tmp_name).unlink(missing_ok=True)

    def _record_index_unlocked(self, reg: Registration) -> None:
        self._check_base_paths()
        if self.index_path.exists():
            try:
                conn = self._connect(write=True)
                try:
                    healthy = self._index_current(conn)
                finally:
                    conn.close()
            except sqlite3.DatabaseError:
                healthy = False
            if healthy:
                conn = self._connect(write=True)
                try:
                    conn.execute("BEGIN IMMEDIATE")
                    try:
                        self._index_registration(conn, reg)
                        conn.execute("COMMIT")
                    except Exception:
                        if conn.in_transaction:
                            conn.execute("ROLLBACK")
                        raise
                finally:
                    conn.close()
                return
        self._rebuild_index_unlocked()

    def publish(
        self,
        source_family: str,
        market: str,
        exchange: str,
        exports: Iterable[LakeExport],
        demand: Iterable[CoverageCell],
        *,
        cutover: Cutover,
        source: str | None = None,
        acquisition_origin: str = NATIVE_DOWNLOAD,
        parent: str | None = _CURRENT,
        research_catalog_cutoff: datetime | None = None,
    ) -> Registration:
        """Publish and register one single-source snapshot inside the root writer lock.

        Pass the complete LakeExport batches covering demand; already staged objects
        in the leaf are reused. By default parent is the leaf's current CURRENT digest,
        which makes an incremental call fail with a stale-parent error on conflict.
        """
        with self.writer_lock():
            return self._publish_locked(
                source_family,
                market,
                exchange,
                exports,
                demand,
                cutover=cutover,
                source=source,
                acquisition_origin=acquisition_origin,
                parent=parent,
                research_catalog_cutoff=research_catalog_cutoff,
            )

    def _publish_locked(
        self,
        source_family: str,
        market: str,
        exchange: str,
        exports: Iterable[LakeExport],
        demand: Iterable[CoverageCell],
        *,
        cutover: Cutover,
        source: str | None = None,
        acquisition_origin: str = NATIVE_DOWNLOAD,
        parent: str | None = _CURRENT,
        research_catalog_cutoff: datetime | None = None,
    ) -> Registration:
        """Publish while the caller holds this library's writer lock."""
        if cutover.market != market:
            raise ValueError("cutover market differs from registration market")
        items = list(exports)
        scope = frozenset(demand)
        if not items or not scope:
            raise ValueError("publication requires exports and demand")
        if acquisition_origin not in ACQUISITION_ORIGINS:
            raise ValueError(f"invalid acquisition_origin {acquisition_origin!r}")
        exact_source = source if source is not None else cutover.history
        if not exact_source or cutover.history != exact_source or cutover.increment != exact_source:
            raise ValueError("leaf cutover must use the single leaf source for both sides")
        for item in items:
            for chunk in item.manifest["chunks"]:
                if chunk["source"] != exact_source or any(
                    rev["record"]["source"] != exact_source for rev in chunk["revisions"]
                ):
                    raise ValueError("export contains sources other than the leaf source")
        leaf_rel = leaf_relative_path(
            source_family, market, exchange, cutover.capability_id, cutover.interval
        )
        self._check_record_path(leaf_rel.as_posix(), "0" * 64, must_exist=False)
        self._check_lock_path()
        self._check_leaf_paths(leaf_rel, must_exist=False)
        leaf_root = self.root / leaf_rel
        self._check_record_path(leaf_rel.as_posix(), "0" * 64, must_exist=False)
        self._check_leaf_paths(leaf_rel, must_exist=False)
        self._ensure_meta()
        leaf_root.parent.mkdir(parents=True, exist_ok=True)
        self._check_leaf_paths(leaf_rel, must_exist=False)
        leaf_root.mkdir(exist_ok=True)
        self._check_leaf_paths(leaf_rel, must_exist=True)
        _check_reader(leaf_root, scope, research_catalog_cutoff)
        chosen_parent = current_snapshot(leaf_root) if parent is _CURRENT else parent
        if chosen_parent is not None:
            _pin(chosen_parent)
            parent_doc = _read_verified_manifest(leaf_root, chosen_parent)
            parent_scope = _scope_from_json(parent_doc["scope"])
            if not parent_scope <= scope:
                raise ValueError("publication must preserve parent scope")
            read_snapshot(
                leaf_root,
                chosen_parent,
                parent_scope,
                research_catalog_cutoff=research_catalog_cutoff,
            )
        pin = publish_snapshot(
            leaf_root,
            items,
            scope,
            cutover=cutover,
            parent=chosen_parent,
            research_catalog_cutoff=research_catalog_cutoff,
        )
        reg = _verify_registration(
            self.root,
            leaf_root,
            source_family=source_family,
            market=market,
            exchange=exchange,
            pin=pin,
            source=exact_source,
            acquisition_origin=acquisition_origin,
            imported_at=None,
            research_catalog_cutoff=research_catalog_cutoff,
        )
        stored = self._write_record(reg)
        self._record_index_unlocked(stored)
        return stored

    def register_leaf(
        self,
        leaf: str | Path,
        *,
        source_family: str,
        market: str,
        exchange: str,
        source: str | None = None,
        pin: str | None = None,
        acquisition_origin: str = LEGACY_IMPORT,
        research_catalog_cutoff: datetime | None = None,
    ) -> Registration:
        """Verify and register an existing single-source leaf without altering it."""
        raw_leaf = Path(leaf)
        candidate = raw_leaf if raw_leaf.is_absolute() else self.root / raw_leaf
        leaf_root = candidate.resolve()
        if candidate.is_symlink() or leaf_root != candidate:
            raise ValueError("leaf path must not contain symlinks")
        try:
            leaf_rel = leaf_root.relative_to(self.root)
        except ValueError:
            raise ValueError("existing leaf must live inside the library root") from None
        self._check_base_paths()
        self._check_lock_path()
        self._check_leaf_paths(leaf_rel, must_exist=True)
        with self.writer_lock():
            self._ensure_meta()
            self._check_leaf_paths(leaf_rel, must_exist=True)
            chosen_pin = pin if pin is not None else current_snapshot(leaf_root)
            if chosen_pin is None:
                raise ValueError(f"existing leaf has no CURRENT snapshot: {leaf_root}")
            reg = _verify_registration(
                self.root,
                leaf_root,
                source_family=source_family,
                market=market,
                exchange=exchange,
                pin=chosen_pin,
                source=source,
                acquisition_origin=acquisition_origin,
                imported_at=None,
                research_catalog_cutoff=research_catalog_cutoff,
            )
            stored = self._write_record(reg)
            self._record_index_unlocked(stored)
            return stored

    def rebuild_index(self, *, workers: int = 1, backend: str = "auto") -> int:
        """Verify pins using auto, native or python before publishing the index."""
        if type(workers) is not int or not 1 <= workers <= 32:
            raise ValueError("workers must be an integer from 1 to 32")
        selected = _resolve_rebuild_backend(backend)
        with self.writer_lock():
            return self._rebuild_index_unlocked(workers=workers, selected=selected)

    def _collect_verified_registrations(
        self, workers: int, selected: _RebuildBackend | None = None
    ) -> list[Registration]:
        self._ensure_meta()
        paths = sorted(self.registrations_dir.rglob("*.json"))
        if not paths:
            return []
        if selected is None and (workers == 1 or len(paths) < 2):
            return [_verify_registration_file(self.root, path) for path in paths]

        from collections import deque
        from concurrent.futures import Future, ProcessPoolExecutor
        from multiprocessing import get_context

        # Spawn without inheriting the writer lock or SQLite connections. Ordered
        # results preserve registration order. Join workers before opening SQLite.
        count = min(workers, len(paths))
        if selected is None:
            executor: Executor = ProcessPoolExecutor(
                max_workers=count, mp_context=get_context("spawn")
            )
            verify = _verify_registration_file
        else:
            create_executor, verify = selected
            executor = create_executor(count)
        with executor as pool:
            # Bound queued work even on Python versions without map(buffersize).
            pending: deque[Future[Registration]] = deque()
            verified = []
            try:
                for path in paths:
                    pending.append(pool.submit(verify, self.root, path))
                    if len(pending) >= 4 * workers:
                        verified.append(pending.popleft().result())
                verified.extend(job.result() for job in pending)
            finally:
                for job in pending:
                    job.cancel()
            return verified

    def _rebuild_index_unlocked(
        self, *, workers: int = 1, selected: _RebuildBackend | None = None
    ) -> int:
        self._ensure_meta()
        verified = self._collect_verified_registrations(workers, selected)
        self._check_base_paths()

        def populate(conn: sqlite3.Connection, *, fresh: bool) -> None:
            conn.execute("BEGIN IMMEDIATE")
            try:
                if fresh:
                    for stmt in _DDL_STATEMENTS:
                        conn.execute(stmt)
                else:
                    conn.execute("DELETE FROM registrations")
                    conn.execute("DELETE FROM coverage")
                for reg in verified:
                    self._index_registration(conn, reg)
                conn.execute(
                    "INSERT OR REPLACE INTO index_state (key, value) VALUES ('complete', '1')"
                )
                conn.execute(f"PRAGMA user_version={_SCHEMA_VERSION}")
                conn.execute("COMMIT")
            except Exception:
                if conn.in_transaction:
                    conn.execute("ROLLBACK")
                raise

        if self.index_path.exists():
            try:
                conn = self._connect(write=True)
            except sqlite3.DatabaseError:
                conn = None
            if conn is not None:
                try:
                    if self._index_current(conn):
                        populate(conn, fresh=False)
                        return len(verified)
                except sqlite3.DatabaseError:
                    pass
                finally:
                    conn.close()

        with TemporaryDirectory(dir=self.meta_dir) as tmp_dir_str:
            tmp_dir = Path(tmp_dir_str)
            tmp_db = tmp_dir / "index.sqlite3"
            conn = self._connect(tmp_db, write=True)
            try:
                populate(conn, fresh=True)
                conn.execute("PRAGMA wal_checkpoint(TRUNCATE)")
            finally:
                conn.close()
            for leftover in (tmp_dir / "index.sqlite3-wal", tmp_dir / "index.sqlite3-shm"):
                leftover.unlink(missing_ok=True)
            for suffix in ("", "-wal", "-shm"):
                old = Path(f"{self.index_path}{suffix}")
                if os.path.lexists(old):
                    self._check_base_paths()
                    os.replace(old, tmp_dir / f"quarantined{suffix}")
            os.replace(tmp_db, self.index_path)
            sync_directory(self.meta_dir)
        return len(verified)

    def registered_pin(self, leaf: str, pin: str) -> Registration | None:
        """Verify one exact registration without consulting or scanning the index."""
        try:
            self._check_base_paths()
            path = self._check_record_path(leaf, _pin(pin), must_exist=True)
            record = json.loads(path.read_bytes())
            if (
                not isinstance(record, dict)
                or record.get("leaf") != leaf
                or record.get("pin") != pin
            ):
                return None
            return self._record_from_verified(record, None, None, None)
        except (ValueError, TypeError, KeyError, OSError):
            return None

    def registrations_in_leaf(
        self, leaf: str, verified: frozenset[str] = frozenset()
    ) -> tuple[list[Registration], bool]:
        """Verify registrations in one leaf, skipping pins verified by this discovery."""
        try:
            self._check_base_paths()
            rel = Path(leaf)
            if rel.is_absolute() or ".." in rel.parts or len(rel.parts) not in (4, 5):
                return [], False
            _check_chain(self.registrations_dir, rel, must_exist=True)
            directory = self.registrations_dir / rel
            entries = sorted(path for path in directory.iterdir() if path.suffix == ".json")
        except (ValueError, OSError):
            return [], False
        records = []
        complete = True
        for path in entries:
            if path.stem in verified:
                continue
            reg = self.registered_pin(leaf, path.stem)
            if reg is None:
                complete = False
            else:
                records.append(reg)
        return records, complete

    def discover(
        self,
        *,
        market: str | None = None,
        source: str | None = None,
        source_family: str | None = None,
        exchange: str | None = None,
        capability: str | None = None,
        interval: int | None = _ANY_INTERVAL,
        acquisition_origin: str | None = None,
        start_day: date | str | None = None,
        end_day: date | str | None = None,
        symbols: Iterable[str] | None = None,
        current_only: bool = False,
        allow_record_fallback: bool = True,
    ) -> list[Registration]:
        """Return verified registered pins matching bounded criteria (read-only).

        Never takes the writer lock and never writes or unlinks the index. The
        SQLite read transaction is closed before manifests are checked. Missing,
        corrupt or incomplete indexes fall back to verified on-disk registrations.
        """
        clauses: list[str] = []
        params: list[Any] = []
        for col, value in (
            ("r.market", market),
            ("r.source", source),
            ("r.source_family", source_family),
            ("r.exchange", exchange),
            ("r.capability", capability),
            ("r.acquisition_origin", acquisition_origin),
        ):
            if value is not None:
                clauses.append(f"{col}=?")
                params.append(value)
        if interval is not _ANY_INTERVAL:
            if interval is None:
                clauses.append("r.interval IS NULL")
            else:
                clauses.append("r.interval=?")
                params.append(interval)
        start_iso, end_iso = _iso_day(start_day), _iso_day(end_day)
        if start_iso and end_iso and start_iso > end_iso:
            raise ValueError("start_day must not be after end_day")
        symbol_list = sorted(set(symbols)) if symbols is not None else None
        symbol_set = set(symbol_list) if symbol_list is not None else None
        if start_iso or end_iso or symbol_set is not None:
            sub = ["c.leaf=r.leaf", "c.pin=r.pin"]
            if start_iso:
                sub.append("c.day>=?")
                params.append(start_iso)
            if end_iso:
                sub.append("c.day<=?")
                params.append(end_iso)
            if symbol_list is not None:
                if not symbol_list:
                    return []
                sub.append(f"c.symbol IN ({', '.join('?' for _ in symbol_list)})")
                params.extend(symbol_list)
            clauses.append(f"EXISTS (SELECT 1 FROM coverage c WHERE {' AND '.join(sub)})")
        where = f"WHERE {' AND '.join(clauses)}" if clauses else ""
        sql = f"SELECT r.* FROM registrations r {where} ORDER BY r.leaf, r.pin"

        self._check_base_paths()
        rows: list[dict[str, Any]] | None = None
        if self.index_path.exists():
            try:
                conn = self._connect(write=False)
            except sqlite3.DatabaseError:
                conn = None
            if conn is not None:
                try:
                    conn.execute("BEGIN")
                    try:
                        if self._index_current(conn):
                            cursor = conn.execute(sql, params)
                            cols = [d[0] for d in cursor.description or ()]
                            rows = [dict(zip(cols, row)) for row in cursor.fetchall()]
                    finally:
                        if conn.in_transaction:
                            conn.execute("COMMIT")
                except sqlite3.DatabaseError:
                    rows = None
                finally:
                    conn.close()

        if rows is not None:
            results: list[Registration] = []
            for row in rows:
                found = self._verified_candidate(
                    row, start_iso=start_iso, end_iso=end_iso, symbols=symbol_set
                )
                if found is None:
                    continue
                if current_only and current_snapshot(found.root) != found.pin:
                    continue
                results.append(found)
            return results
        if not allow_record_fallback:
            return []
        return self._discover_from_records(
            market=market,
            source=source,
            source_family=source_family,
            exchange=exchange,
            capability=capability,
            interval=interval,
            acquisition_origin=acquisition_origin,
            start_iso=start_iso,
            end_iso=end_iso,
            symbols=symbol_set,
            current_only=current_only,
        )

    def _discover_from_records(
        self,
        *,
        market: str | None,
        source: str | None,
        source_family: str | None,
        exchange: str | None,
        capability: str | None,
        interval: int | None,
        acquisition_origin: str | None,
        start_iso: str | None,
        end_iso: str | None,
        symbols: set[str] | None,
        current_only: bool,
    ) -> list[Registration]:
        if not self.registrations_dir.is_dir():
            return []
        results: list[Registration] = []
        for path in sorted(self.registrations_dir.rglob("*.json")):
            try:
                rel = path.relative_to(self.registrations_dir)
                _check_chain(self.registrations_dir, rel, must_exist=True)
                leaf_rel = Path(*rel.parts[:-1])
                if len(leaf_rel.parts) not in (4, 5) or path.name != f"{path.stem}.json":
                    continue
                record = json.loads(path.read_bytes())
                if not isinstance(record, dict):
                    continue
                if str(leaf_rel.as_posix()) != record.get("leaf") or record.get("pin") != path.stem:
                    continue
                found = self._record_from_verified(record, start_iso, end_iso, symbols)
            except (ValueError, TypeError, KeyError, OSError):
                continue
            if found is None:
                continue
            if market is not None and found.market != market:
                continue
            if source is not None and found.source != source:
                continue
            if source_family is not None and found.source_family != source_family:
                continue
            if exchange is not None and found.exchange != exchange:
                continue
            if capability is not None and found.capability != capability:
                continue
            if interval is not _ANY_INTERVAL and found.interval != interval:
                continue
            if acquisition_origin is not None and found.acquisition_origin != acquisition_origin:
                continue
            if current_only and current_snapshot(found.root) != found.pin:
                continue
            results.append(found)
        return results

    def _verified_candidate(
        self,
        row: Mapping[str, Any],
        *,
        start_iso: str | None,
        end_iso: str | None,
        symbols: set[str] | None,
    ) -> Registration | None:
        try:
            record_path = self._check_record_path(
                str(row["leaf"]), _pin(row["pin"]), must_exist=True
            )
            record = json.loads(record_path.read_bytes())
            if not isinstance(record, dict) or record.get("version") != 1:
                return None
            for key in row:
                if record.get(key) != row[key]:
                    return None
            return self._record_from_verified(record, start_iso, end_iso, symbols)
        except (ValueError, TypeError, KeyError, OSError):
            return None

    def _record_from_verified(
        self,
        record: Mapping[str, Any],
        start_iso: str | None,
        end_iso: str | None,
        symbols: set[str] | None,
    ) -> Registration | None:
        try:
            leaf_rel = Path(str(record["leaf"]))
            if leaf_rel.is_absolute() or ".." in leaf_rel.parts or not leaf_rel.parts:
                return None
            pin = _pin(record["pin"])
            self._check_record_path(leaf_rel.as_posix(), pin, must_exist=True)
            leaf_root = self.root / leaf_rel
            _check_chain(self.root, leaf_rel, must_exist=True)
            leaf_root = leaf_root.resolve()
            if leaf_root != self.root / leaf_rel or not leaf_root.is_relative_to(self.root):
                return None
            doc = _read_verified_manifest(leaf_root, pin)
            reg = Registration.from_record(record, root=leaf_root, scope=frozenset())
            _check_doc_source(
                doc,
                capability=reg.capability,
                interval=reg.interval,
                source=reg.source,
            )
            if (
                leaf_relative_path(
                    reg.source_family, reg.market, reg.exchange, reg.capability, reg.interval
                )
                != leaf_rel
            ):
                return None
            scope = _scope_from_json(doc["scope"])
            days = sorted(cell.day for cell in scope if cell.day is not None)
            if (
                len(scope) != reg.cell_count
                or not days
                or days[0].isoformat() != reg.min_day
                or days[-1].isoformat() != reg.max_day
            ):
                return None
            reg = replace(reg, scope=scope)
            if reg.to_record() != dict(record):
                return None
            if start_iso or end_iso or symbols is not None:
                matched = any(
                    cell.day is not None
                    and (start_iso is None or cell.day.isoformat() >= start_iso)
                    and (end_iso is None or cell.day.isoformat() <= end_iso)
                    and (symbols is None or (cell.symbol or "") in symbols)
                    for cell in scope
                )
                if not matched:
                    return None
            return reg
        except (ValueError, TypeError, KeyError, OSError):
            return None


def main(argv: Sequence[str] | None = None) -> int:
    """Command-line entry for leaf registration, index rebuild and discovery."""
    parser = argparse.ArgumentParser(description="Manage a shared local lake library")
    parser.add_argument("library", help="local lake library root")
    sub = parser.add_subparsers(dest="command", required=True)

    fix = sub.add_parser("repair-market", help="preview a registered leaf market correction")
    fix.add_argument("leaf", help="canonical leaf path relative to the library")
    fix.add_argument("--expected-pin", required=True, help="reviewed CURRENT digest")
    fix.add_argument("--apply", action="store_true", help="publish the metadata successor")

    p_reg = sub.add_parser("register-leaf", help="register an existing single-source leaf")
    p_reg.add_argument("leaf", help="leaf directory relative to the library root")
    p_reg.add_argument("--source-family", required=True)
    p_reg.add_argument("--market", required=True)
    p_reg.add_argument("--exchange", required=True)
    p_reg.add_argument("--source", default=None, help="exact receipt source")
    p_reg.add_argument("--pin", default=None, help="snapshot pin (defaults to CURRENT)")
    p_reg.add_argument(
        "--acquisition-origin",
        choices=sorted(ACQUISITION_ORIGINS),
        default=LEGACY_IMPORT,
    )

    p_rebuild = sub.add_parser("rebuild-index", help="rebuild the SQLite index from registrations")

    p_rebuild.add_argument("--backend", choices=("auto", "native", "python"), default="auto")
    p_rebuild.add_argument("--workers", type=int, default=1, help="verification processes (1-32)")
    p_disc = sub.add_parser("discover", help="discover registered snapshots")
    p_disc.add_argument("--market", default=None)
    p_disc.add_argument("--source", default=None)
    p_disc.add_argument("--source-family", default=None)
    p_disc.add_argument("--exchange", default=None)
    p_disc.add_argument("--capability", default=None)
    p_disc.add_argument("--start-day", default=None)
    p_disc.add_argument("--end-day", default=None)
    p_disc.add_argument("--current-only", action="store_true")

    check = sub.add_parser("preflight", help="verify local coverage without fetching or writing")
    check.add_argument("request", type=Path, help="JSON backfill request")
    ingest = sub.add_parser("ingest", help="plan and fill missing cells in one authorized leaf")
    ingest.add_argument("request", type=Path, help="JSON backfill request")
    ingest.add_argument("--authorize-acquisition", action="store_true", required=True)
    ingest.add_argument("--authorize-target", type=Path, required=True, help="exact target leaf")

    p_plan = sub.add_parser("backfill-plan", help="plan explicit backfill without acquisition")
    p_plan.add_argument("request", type=Path, help="JSON request with explicit cells and source")
    p_run = sub.add_parser("backfill-execute", help="execute a pinned backfill plan")
    p_run.add_argument("plan", type=Path, help="JSON output from backfill-plan")
    p_run.add_argument("--authorize-acquisition", action="store_true")
    p_run.add_argument("--authorize-target", type=Path, help="exact leaf authorized for writing")
    p_run.add_argument("--strict-local", action="store_true")

    args = parser.parse_args(argv)
    if args.command in {"preflight", "ingest"}:
        from joseph_dal_lake.backfill import execute, plan, target_leaf

        try:
            library = LakeLibrary(args.library, create=False)
            request = json.loads(args.request.read_text())
            if not isinstance(request, dict):
                print(f"{args.command}: request must be a JSON object", file=sys.stderr)
                return 1
            planned = plan(library, request)
            target = target_leaf(library, request)
            if args.command == "preflight":
                report = {
                    "pin": planned["parent"],
                    "missing": planned["batches"],
                    "production": _production_report(),
                }
            else:
                report = execute(
                    library,
                    planned,
                    authorize=args.authorize_acquisition,
                    authorized_target=args.authorize_target,
                )
        except (OSError, KeyError, ValueError, DalHostError) as exc:
            print(f"{args.command}: {exc}", file=sys.stderr)
            return 1
        print(json.dumps({"target": str(target), **report}, sort_keys=True))
        return 2 if report["missing"] else 0

    if args.command in {"backfill-plan", "backfill-execute"}:
        from joseph_dal_lake.backfill import execute, plan

        try:
            lib = LakeLibrary(args.library, create=False)
            path = args.request if args.command == "backfill-plan" else args.plan
            document = json.loads(path.read_text())
            if not isinstance(document, dict):
                raise TypeError("input must be a JSON object")
            if args.command == "backfill-execute" and not isinstance(document.get("request"), dict):
                raise TypeError("plan request must be a JSON object")
            if args.command == "backfill-plan":
                result = plan(lib, document)
            else:
                result = execute(
                    lib,
                    document,
                    authorize=args.authorize_acquisition,
                    authorized_target=args.authorize_target,
                    strict_local=args.strict_local,
                )
        except (OSError, KeyError, TypeError, ValueError, DalHostError) as exc:
            if argv is not None:
                raise
            print(f"{args.command}: {exc}", file=sys.stderr)
            return 1
        print(json.dumps(result, sort_keys=True))
        return 0

    lib = LakeLibrary(args.library, create=args.command != "repair-market")
    if args.command == "repair-market":
        from joseph_dal_lake.market_repair import repair

        correction = repair(lib, args.leaf, args.expected_pin, apply=args.apply)
        print(json.dumps(correction, sort_keys=True))
        return 0
    if args.command == "rebuild-index":
        result: Any = {"indexed": lib.rebuild_index(workers=args.workers, backend=args.backend)}
    elif args.command == "register-leaf":
        reg = lib.register_leaf(
            args.leaf,
            source_family=args.source_family,
            market=args.market,
            exchange=args.exchange,
            source=args.source,
            pin=args.pin,
            acquisition_origin=args.acquisition_origin,
        )
        result = {**reg.to_record(), "production": reg.production}
    else:
        result = [
            {**reg.to_record(), "production": reg.production}
            for reg in lib.discover(
                market=args.market,
                source=args.source,
                source_family=args.source_family,
                exchange=args.exchange,
                capability=args.capability,
                start_day=args.start_day,
                end_day=args.end_day,
                current_only=args.current_only,
            )
        ]
    print(json.dumps(result, sort_keys=True))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
