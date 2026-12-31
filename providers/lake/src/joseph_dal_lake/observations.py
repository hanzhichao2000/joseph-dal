"""Offline, immutable raw daily observations stored in dedicated Lake leaves.

Rows retain source receipt time and revision.  They are observations, not a
statement of trading status, units, market-calendar coverage or research readiness.
"""

from __future__ import annotations

import copy
import json
import math
import os
import re
import sqlite3
import stat
import sys
import tempfile
from contextlib import closing
from datetime import UTC, date, datetime
from pathlib import Path

from joseph_dal._locks import sync_directory
from joseph_dal.batch import select_preflight
from joseph_dal.coverage import CoverageCell
from joseph_dal.lake_snapshot import (
    Cutover,
    LakeExport,
    current_snapshot,
    snapshot_inputs,
)
from joseph_dal.row_provider import RowProviderSpec
from joseph_dal.row_registration import register_row_provider
from joseph_dal.schemas import default_registry
from joseph_dal.sync import _digest
from joseph_dal_lake.backfill import _exports
from joseph_dal_lake.library import (
    LakeLibrary,
    _check_doc_source,
    _read_verified_manifest,
    _scope_from_json,
    _verify_registration,
    _verify_registration_file,
    leaf_relative_path,
)

_CAPABILITY = "customized-data"
_NATIVE_SUFFIX = "-native"
_FIELDS = (
    "symbol",
    "day",
    "open",
    "high",
    "low",
    "close",
    "volume",
    "amount",
    "received_at",
    "revision",
)
_NUMBERS = ("open", "high", "low", "close", "volume", "amount")


def _native_base(source: str) -> str:
    match = re.fullmatch(rf"([a-z][a-z0-9]*{_NATIVE_SUFFIX})-[0-9]{{4}}(?:0[1-9]|1[0-2])", source)
    return match[1] if match else source


def _identity(root: Path, source: str, exchange: str) -> tuple[Path, str, Path]:
    base = _native_base(source)
    native = re.fullmatch(rf"[a-z][a-z0-9]*{_NATIVE_SUFFIX}", base) is not None
    if (not native and base not in ("cne", "akshare", "ashareapi-qfq")) or exchange not in (
        "SSE",
        "SZSE",
    ):
        raise ValueError("unsupported source or exchange")
    path = Path(root).expanduser().absolute()
    if path.resolve() != path:
        raise ValueError("lake root must not contain symlinks")
    if native:
        name = base[: -len(_NATIVE_SUFFIX)]
        profile = Path(sys.prefix) / "etc/joseph-dal/discovery.json"
        try:
            binding = json.loads(profile.read_bytes())["local_imports"][name + "-daily"]
            source_name, leaf_source, target = (
                binding["source"],
                binding["leaf_source"],
                binding["target"],
            )
        except (OSError, KeyError, TypeError, ValueError) as exc:
            raise ValueError("unregistered private native observation source") from exc
        if (
            source_name != name
            or leaf_source != base
            or target != str(path)
            or not path.is_relative_to(Path.home().absolute())
            or path.parts[-3:] != ("private", name + "-etf", "lake")
        ):
            raise ValueError("unexpected private native observation root")
        _check_private_root(path)
    if source == "ashareapi-qfq":
        # The installation owns the private root. A dataset request cannot override it.
        profile = Path(sys.prefix) / "etc/joseph-dal/sync-defaults.json"
        settings = json.loads(profile.read_bytes())
        if (
            settings.get("dataset") != "personal-etf"
            or str(path) != settings.get("root")
            or not path.is_relative_to(Path.home().absolute())
            or path.parts[-3:] != ("private", "ashareapi-etf", "lake")
        ):
            raise ValueError("ashareapi-qfq requires the private lake root")
        _check_private_root(path)
    family = "daily-observations-" + source
    return (
        path,
        family,
        path / leaf_relative_path(family, "CN", exchange, _CAPABILITY, None),
    )


def _check_private_root(path: Path, *, create: bool = False) -> None:
    """Check the private boundary without following symlinks; create it owner-only."""
    home = Path.home().absolute()
    current = home
    for part in path.relative_to(home).parts:
        current = current / part
        private = "private" in current.relative_to(home).parts
        try:
            info = current.lstat()
        except FileNotFoundError:
            if not create:
                continue
            current.mkdir(mode=0o700)
            info = current.lstat()
        if not stat.S_ISDIR(info.st_mode):
            raise ValueError("private lake path must contain only directories, not symlinks")
        if private and (info.st_uid != os.geteuid() or info.st_mode & 0o077):
            raise ValueError("unsafe private lake permissions or ownership")


def _validate(rows: list[dict], exchange: str) -> list[dict]:
    if not isinstance(rows, list):
        raise TypeError("rows must be a list")
    output: list[dict] = []
    seen = set()
    for row in rows:
        if not isinstance(row, dict) or set(row) != set(_FIELDS):
            raise ValueError("observation fields do not match the public format")
        symbol, day = row["symbol"], row["day"]
        suffix = "SH" if exchange == "SSE" else "SZ"
        if not isinstance(symbol, str) or not re.fullmatch(r"[0-9]{6}\." + suffix, symbol):
            raise ValueError("symbol does not match exchange")
        if not isinstance(day, str) or date.fromisoformat(day).isoformat() != day:
            raise ValueError("day must be a canonical ISO date")
        key = (symbol, day)
        if key in seen:
            raise ValueError("duplicate observation key")
        seen.add(key)
        for field in _NUMBERS:
            value = row[field]
            if field == "amount" and value is None:
                continue
            if type(value) not in (int, float) or not math.isfinite(value) or value < 0:
                raise ValueError("invalid observation number")
        if not (
            row["low"] > 0
            and row["low"] <= min(row["open"], row["close"])
            and row["high"] >= max(row["open"], row["close"])
        ):
            raise ValueError("invalid OHLC values")
        clock = row["received_at"]
        if not isinstance(clock, str) or datetime.fromisoformat(clock).utcoffset() is None:
            raise ValueError("received_at must be timezone-aware ISO")
        if not isinstance(row["revision"], str) or not row["revision"].strip():
            raise ValueError("original revision is required")
        output.append(dict(row))
    return sorted(output, key=lambda r: (r["symbol"], r["day"]))


def _read(leaf: Path, source: str, exchange: str, pin: str) -> list[dict]:
    doc = _read_verified_manifest(leaf, pin)
    identity = "daily-observations-" + source + "-v1"
    _check_doc_source(doc, capability=_CAPABILITY, interval=None, source=identity)
    if doc["cutover"]["market"] not in ("CN", exchange):
        raise ValueError("snapshot exchange mismatch")
    scope = _scope_from_json(doc["scope"])
    rows, _ = snapshot_inputs(leaf, pin, scope)
    result = []
    for row in rows:
        payload = row.get("payload")
        if not isinstance(payload, dict) or row.get("data_provider") != identity:
            raise ValueError("invalid observation payload or source")
        if row["day"].isoformat() != payload.get("day") or row.get("symbol") != payload.get(
            "symbol"
        ):
            raise ValueError("observation key mismatch")
        result.append(payload)
    result = _validate(result, exchange)
    if {
        CoverageCell(_CAPABILITY, date.fromisoformat(r["day"]), r["symbol"]) for r in result
    } != scope:
        raise ValueError("observation coverage mismatch")
    return result


def read(
    root: Path, source: str, exchange: str, pin: str | None = None
) -> tuple[str | None, list[dict]]:
    """Read exactly one immutable snapshot, or the current snapshot if no pin is supplied."""
    path, _, leaf = _identity(root, source, exchange)
    if path.exists() and not path.is_dir():
        raise ValueError("lake root is not a directory")
    if not path.exists() or not leaf.exists():
        if pin is not None:
            raise ValueError("requested snapshot does not exist")
        return None, []
    lib = LakeLibrary(path, create=False)
    lib._check_leaf_paths(leaf.relative_to(path), must_exist=True)
    selected = current_snapshot(leaf) if pin is None else pin
    if selected is None:
        return None, []
    return selected, _read(leaf, source, exchange, selected)


def _intent(leaf, parent, rows):
    return _digest(
        [leaf.name, parent, sorted(rows, key=lambda r: (r["symbol"], r["day"]))]
    ).encode()


def _indexed(lib, reg):
    if not lib.index_path.exists():
        return False
    try:
        with closing(lib._connect(write=False)) as conn:
            if not lib._index_current(conn):
                return False
            args = (reg.leaf, reg.pin)
            cur = conn.execute("SELECT * FROM registrations WHERE leaf=? AND pin=?", args)
            record = cur.fetchone()
            if not record or dict(zip((c[0] for c in cur.description), record)) != reg.to_record():
                return False
            actual = set(
                conn.execute("SELECT day,symbol FROM coverage WHERE leaf=? AND pin=?", args)
            )
            return actual == {(cell.day.isoformat(), cell.symbol) for cell in reg.scope}
    except sqlite3.DatabaseError:
        return False


def _ensure_registered(lib, leaf, family, exchange, pin, rows):
    """Under the writer lock, repair only an exact interrupted publication."""
    rel = leaf.relative_to(lib.root).as_posix()
    record = lib._check_record_path(rel, pin, must_exist=False)
    if not record.exists():
        intent = leaf / ".observation-intent"
        parent = _read_verified_manifest(leaf, pin)["parent"]
        if (
            current_snapshot(leaf) != pin
            or intent.is_symlink()
            or not intent.is_file()
            or intent.read_bytes() != _intent(leaf, parent, rows)
        ):
            raise ValueError("missing matching observation publication intent")
        reg = _verify_registration(
            lib.root,
            leaf,
            source_family=family,
            market="CN",
            exchange=exchange,
            pin=pin,
            source=family + "-v1",
            acquisition_origin="legacy_import",
            imported_at=None,
        )
        lib._write_record(reg)
        record = lib._check_record_path(rel, pin, must_exist=True)
    reg = _verify_registration_file(lib.root, record)
    if not _indexed(lib, reg):
        lib._record_index_unlocked(reg)
        if not _indexed(lib, reg):
            raise ValueError("unverified observation index")


def append(
    root: Path, source: str, exchange: str, rows: list[dict], parent: str | None, *, recheck=None
) -> str:
    """Append new coordinates to a real Lake snapshot, rejecting stale or conflicting parents."""
    path, family, leaf = _identity(root, source, exchange)
    incoming = _validate(rows, exchange)
    if _native_base(source) != source and any(
        row["day"][:7].replace("-", "") != source[-6:] for row in incoming
    ):
        raise ValueError("wrong observation month")
    if source == "ashareapi-qfq" or _native_base(source).endswith(_NATIVE_SUFFIX):
        _check_private_root(path, create=True)
    lib = LakeLibrary(path)
    with lib.writer_lock():
        if recheck is not None:
            recheck()
        lib._check_leaf_paths(leaf.relative_to(path), must_exist=False)
        current = current_snapshot(leaf)
        if current != parent:
            raise ValueError("stale parent snapshot")
        prior = _read(leaf, source, exchange, current) if current else []
        if current:
            _ensure_registered(lib, leaf, family, exchange, current, prior)
        old = {(row["symbol"], row["day"]): row for row in prior}
        for row in incoming:
            key = (row["symbol"], row["day"])
            if key in old and old[key] != row:
                raise ValueError("conflicting observation revision")
        added = [row for row in incoming if (row["symbol"], row["day"]) not in old]
        if not added:
            if current is None:
                raise ValueError("cannot publish empty observations")
            return current
        leaf.mkdir(parents=True, exist_ok=True)
        lib._check_leaf_paths(leaf.relative_to(path), must_exist=True)
        identity = "daily-observations-" + source + "-v1"
        cells = frozenset(
            CoverageCell(_CAPABILITY, date.fromisoformat(r["day"]), r["symbol"]) for r in added
        )
        data = [
            {
                "symbol": r["symbol"],
                "day": r["day"],
                # Daily labels sort by session. Availability remains the receipt clock.
                "timestamp": (
                    r["day"] + "T15:00:00+08:00"
                    if source == "ashareapi-qfq" or _native_base(source).endswith(_NATIVE_SUFFIX)
                    else r["received_at"]
                ),
                "known_at": r["received_at"],
                "payload": r,
            }
            for r in added
        ]
        provider = register_row_provider(
            RowProviderSpec(
                provider_id="local_observation",
                capability_id=_CAPABILITY,
                fields=("payload",),
                pit_fields=(),
                source_identity=identity,
                cell_key=lambda r: CoverageCell(
                    _CAPABILITY, date.fromisoformat(r["day"]), r["symbol"]
                ),
                fetch=lambda demand: [
                    r
                    for r in data
                    if CoverageCell(_CAPABILITY, date.fromisoformat(r["day"]), r["symbol"])
                    in demand
                ],
                transports=("file",),
            ),
            registry=default_registry(),
        )
        with tempfile.TemporaryDirectory(prefix="observation-", dir=leaf) as scratch:
            work = Path(scratch)
            _, selected = select_preflight(
                cells,
                [provider.provider_id],
                {provider.provider_id: provider},
                work_dir=work / "work",
                cache_dir=work / "export",
                persist_manifest=False,
            )
            if selected.gaps or frozenset().union(*(r.scope for r in selected.revisions)) != cells:
                raise ValueError("observation preflight incomplete")
            chunk = copy.deepcopy(selected.manifest)
            window = {
                "start": min(r["day"] for r in added),
                "end": max(r["day"] for r in added),
            }
            chunk.update(
                window=window,
                cells=copy.deepcopy(chunk["demand"]),
                effective_location=str(work / "export"),
            )
            manifest = {
                "version": 1,
                "status": "complete",
                "provider": provider.provider_id,
                "capability": _CAPABILITY,
                "effective_location": str(work / "export"),
                "expected_chunks": [window],
                "chunks": [chunk],
                "interval": None,
            }
            observed_at = datetime.now(UTC)
            times = {r["record"]["revision_id"]: observed_at for r in chunk["revisions"]}
            export = LakeExport(
                manifest,
                times,
                "Asia/Shanghai",
                "unknown",
                "raw-observation-v1",
                "identity",
            )
            old_doc = _read_verified_manifest(leaf, current) if current else None
            exports = (_exports(leaf, old_doc) if old_doc else []) + [export]
            scope = cells | (_scope_from_json(old_doc["scope"]) if old_doc else frozenset())
            cut = Cutover("CN", _CAPABILITY, None, max(c.day for c in scope), identity, identity)
            with tempfile.NamedTemporaryFile(dir=work, delete=False) as out:
                out.write(_intent(leaf, current, prior + added))
                out.flush()
                os.fsync(out.fileno())
            os.replace(out.name, leaf / ".observation-intent")
            sync_directory(leaf)
            pin = lib._publish_locked(
                family,
                "CN",
                exchange,
                exports,
                scope,
                cutover=cut,
                parent=current,
                acquisition_origin="legacy_import",
            ).pin
        if _read(leaf, source, exchange, pin) != _validate(prior + added, exchange):
            raise ValueError("published observations failed readback")
        _ensure_registered(lib, leaf, family, exchange, pin, prior + added)
        return pin
