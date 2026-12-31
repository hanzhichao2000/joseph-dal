"""Conditionally commit verified collections of Lake snapshot pins."""

from __future__ import annotations

import hashlib
import json
import os
import re
import tempfile
from collections.abc import Callable
from pathlib import Path
from typing import Any

from joseph_dal.lake_snapshot import current_snapshot
from joseph_dal_lake.library import LakeLibrary, _read_verified_manifest, _verify_registration_file

_DIGEST = re.compile(r"[0-9a-f]{64}\Z")
_DIR = ".market-delivery"


def _encoded(value: Any) -> bytes:
    return json.dumps(value, sort_keys=True, separators=(",", ":"), allow_nan=False).encode()


def _digest(value: Any) -> str:
    return hashlib.sha256(_encoded(value)).hexdigest()


def _hash(value: object) -> str:
    if not isinstance(value, str) or not _DIGEST.fullmatch(value):
        raise ValueError("invalid digest")
    return value


def _pins(value: dict[str, str]) -> dict[str, str]:
    if not isinstance(value, dict) or not value:
        raise ValueError("pins must be a nonempty mapping")
    result = {}
    for leaf, pin in value.items():
        if not isinstance(leaf, str) or not leaf or Path(leaf).as_posix() != leaf:
            raise ValueError("invalid leaf path")
        path = Path(leaf)
        if path.is_absolute() or any(part in (".", "..") for part in path.parts):
            raise ValueError("invalid leaf path")
        result[leaf] = _hash(pin)
    return result


def _directory(root: Path) -> Path:
    path = root / _DIR
    if path.is_symlink() or (path.exists() and not path.is_dir()):
        raise ValueError("invalid delivery directory")
    return path


def _load(path: Path) -> Any:
    if path.is_symlink() or not path.is_file():
        raise ValueError("missing or invalid delivery file")
    return json.loads(path.read_bytes())


def _version(directory: Path, digest: str) -> dict[str, Any]:
    digest = _hash(digest)
    versions = directory / "versions"
    if versions.is_symlink():
        raise ValueError("invalid versions directory")
    obj = _load(versions / (digest + ".json"))
    if not isinstance(obj, dict) or set(obj) != {
        "version",
        "generation",
        "parent",
        "plan_digest",
        "pins",
    }:
        raise ValueError("invalid delivery receipt")
    if (
        _digest(obj) != digest
        or obj["version"] != 1
        or type(obj["generation"]) is not int
        or obj["generation"] < 1
    ):
        raise ValueError("invalid delivery receipt")
    _hash(obj["plan_digest"])
    _pins(obj["pins"])
    if obj["parent"] is not None:
        _hash(obj["parent"])
    return obj


def read(root: Path) -> dict[str, Any] | None:
    """Read the latest immutable receipt and validate its entire parent chain."""
    directory = _directory(root)
    pointer = directory / "CURRENT"
    if not os.path.lexists(pointer):
        return None
    digest = _hash(_load(pointer))
    obj = _version(directory, digest)
    current = obj
    seen = {digest}
    while current["parent"] is not None:
        parent = current["parent"]
        if parent in seen:
            raise ValueError("delivery parent cycle")
        seen.add(parent)
        previous = _version(directory, parent)
        if previous["generation"] + 1 != current["generation"]:
            raise ValueError("invalid delivery generation")
        current = previous
    if current["generation"] != 1:
        raise ValueError("invalid initial delivery generation")
    return {**obj, "digest": digest}


def _atomic(path: Path, value: Any) -> None:
    fd, temporary = tempfile.mkstemp(dir=path.parent, prefix=".pending-")
    try:
        with os.fdopen(fd, "wb") as stream:
            stream.write(_encoded(value))
            stream.flush()
            os.fsync(stream.fileno())
        os.replace(temporary, path)
        directory_fd = os.open(path.parent, os.O_RDONLY | os.O_DIRECTORY)
        try:
            os.fsync(directory_fd)
        finally:
            os.close(directory_fd)
    finally:
        if os.path.exists(temporary):
            os.unlink(temporary)


def _check_pins(lib: LakeLibrary, pins: dict[str, str]) -> None:
    lib._check_base_paths()
    with lib._connect(write=False) as conn:
        if not lib._index_current(conn):
            raise ValueError("Lake index is incomplete")
        for leaf, pin in pins.items():
            lib._check_leaf_paths(Path(leaf), must_exist=True)
            if current_snapshot(lib.root / leaf) != pin:
                raise ValueError("Lake CURRENT differs from pin")
            reg = _verify_registration_file(
                lib.root, lib._check_record_path(leaf, pin, must_exist=True)
            )
            if reg.leaf != leaf or reg.pin != pin:
                raise ValueError("Lake registration mismatch")
            cursor = conn.execute("SELECT * FROM registrations WHERE leaf=? AND pin=?", (leaf, pin))
            row = cursor.fetchone()
            if (
                row is None
                or dict(zip((col[0] for col in cursor.description), row, strict=True))
                != reg.to_record()
            ):
                raise ValueError("Lake index registration mismatch")
            indexed = set(
                conn.execute("SELECT day, symbol FROM coverage WHERE leaf=? AND pin=?", (leaf, pin))
            )
            expected = {
                (cell.day.isoformat(), cell.symbol or "")
                for cell in reg.scope
                if cell.day is not None
            }
            if indexed != expected:
                raise ValueError("Lake index coverage mismatch")


def commit(
    root: Path,
    parent: str | None,
    plan_digest: str,
    pins: dict[str, str],
    verify: Callable[[], dict[str, str]],
    *,
    recheck: Callable[[], None] | None = None,
    reuse: bool = False,
) -> dict[str, Any]:
    """Verify all leaves and atomically advance a collection from its expected parent."""
    _hash(plan_digest)
    if parent is not None:
        _hash(parent)
    pins = _pins(pins).copy()
    lib = LakeLibrary(root, create=False)
    with lib.writer_lock():
        prior = read(lib.root)
        if (prior["digest"] if prior else None) != parent:
            raise ValueError("stale delivery parent")
        _check_pins(lib, pins)
        if prior:
            if not prior["pins"].keys() <= pins.keys():
                raise ValueError("delivery cannot drop a parent leaf")
            for leaf, old_pin in prior["pins"].items():
                candidate = pins[leaf]
                seen = set()
                while candidate != old_pin:
                    if candidate in seen:
                        raise ValueError("snapshot parent cycle")
                    seen.add(candidate)
                    candidate = _read_verified_manifest(lib.root / leaf, candidate)["parent"]
                    if candidate is None:
                        raise ValueError("delivery pin is not a descendant")
        if verify() != pins:
            raise ValueError("verified collection differs from pins")
        _check_pins(lib, pins)
        if read(lib.root) != prior:
            raise ValueError("delivery changed during verification")
        if recheck:
            recheck()
        if reuse and prior and pins == prior["pins"]:
            return prior
        obj = {
            "version": 1,
            "generation": prior["generation"] + 1 if prior else 1,
            "parent": parent,
            "plan_digest": plan_digest,
            "pins": pins,
        }
        digest = _digest(obj)
        directory = _directory(lib.root)
        directory.mkdir(exist_ok=True)
        versions = directory / "versions"
        if versions.is_symlink():
            raise ValueError("invalid versions directory")
        versions.mkdir(exist_ok=True)
        target = versions / (digest + ".json")
        if os.path.lexists(target):
            if _version(directory, digest) != obj:
                raise ValueError("immutable delivery conflict")
        else:
            _atomic(target, obj)
        _atomic(directory / "CURRENT", digest)
        return {**obj, "digest": digest}
