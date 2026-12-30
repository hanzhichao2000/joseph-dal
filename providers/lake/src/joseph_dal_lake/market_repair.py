"""Plan and apply a narrowly scoped correction to a leaf's market metadata."""

from __future__ import annotations

import copy
import json
import os
import stat
from hashlib import sha256
from pathlib import Path
from tempfile import NamedTemporaryFile, TemporaryDirectory
from typing import Any

from joseph_dal._locks import LOCK_EX, flock, sync_directory
from joseph_dal.lake_snapshot import _json, current_snapshot
from joseph_dal_lake.library import (
    LakeLibrary,
    _read_verified_manifest,
    _verify_registration,
    _verify_registration_file,
)


def _plan(lib: LakeLibrary, leaf: str, expected_pin: str) -> tuple[dict[str, Any], Any, bytes]:
    rel = Path(leaf)
    if rel.is_absolute() or not rel.parts or leaf != rel.as_posix() or ".." in rel.parts:
        raise ValueError("leaf must be a canonical relative path")
    lib._check_leaf_paths(rel, must_exist=True)
    record = lib._check_record_path(leaf, expected_pin, must_exist=True)
    reg = _verify_registration_file(lib.root, record)
    if reg.leaf != leaf or current_snapshot(reg.root) != expected_pin:
        raise ValueError("stale parent or registration identity mismatch")
    old = _read_verified_manifest(reg.root, expected_pin)
    if any(
        batch["manifest"].get("research_catalog_cutoff") is not None for batch in old["batches"]
    ):
        raise ValueError("research catalog leaves are not supported")
    cut = old["cutover"]
    if cut["market"] == reg.market:
        raise ValueError("leaf market metadata already matches registration market")
    predicted = copy.deepcopy(old)
    predicted["parent"] = expected_pin
    predicted["cutover"]["market"] = reg.market
    raw = _json(predicted)
    pin = sha256(raw).hexdigest()
    return (
        {
            "leaf": leaf,
            "parent": expected_pin,
            "pin": pin,
            "old_market": cut["market"],
            "market": reg.market,
            "source": reg.source,
            "acquisition_origin": reg.acquisition_origin,
            "applied": False,
        },
        reg,
        raw,
    )


def _install_manifest(root: Path, pin: str, raw: bytes) -> None:
    target = root / f"{pin}.json"
    with NamedTemporaryFile(dir=root) as tmp:
        tmp.write(raw)
        tmp.flush()
        os.fsync(tmp.fileno())
        try:
            os.link(tmp.name, target)
        except FileExistsError:
            pass
    if _read_verified_manifest(root, pin) != json.loads(raw):
        raise ValueError("immutable snapshot manifest conflict")
    sync_directory(root)


def repair(lib: LakeLibrary, leaf: str, expected_pin: str, *, apply: bool = False) -> dict:
    """Preview or publish a metadata-only correction for a registered current leaf."""
    if not isinstance(leaf, str):
        raise TypeError("leaf must be a canonical relative path")
    plan, _, _ = _plan(lib, leaf, expected_pin)
    if not apply:
        return plan
    with lib.writer_lock():
        lib._check_leaf_paths(Path(leaf), must_exist=True)
        root = lib.root / leaf
        fd = os.open(
            root / ".publish.lock", os.O_CREAT | os.O_RDWR | os.O_NOFOLLOW | os.O_NONBLOCK, 0o644
        )
        with os.fdopen(fd, "a+") as lock:
            if not stat.S_ISREG(os.fstat(lock.fileno()).st_mode):
                raise ValueError("leaf lock must be a regular file")
            flock(lock, LOCK_EX)
            checked, reg, raw = _plan(lib, leaf, expected_pin)
            if checked != plan:
                raise ValueError("leaf changed while planning repair")
            _install_manifest(root, plan["pin"], raw)
            successor = _verify_registration(
                lib.root,
                root,
                source_family=reg.source_family,
                market=reg.market,
                exchange=reg.exchange,
                pin=plan["pin"],
                source=reg.source,
                acquisition_origin=reg.acquisition_origin,
                imported_at=None,
            )
            stored = lib._write_record(successor)
            lib._record_index_unlocked(stored)
            lib._check_leaf_paths(Path(leaf), must_exist=True)
            if current_snapshot(root) != expected_pin:
                raise ValueError("stale parent snapshot, replan publication")
            with TemporaryDirectory(dir=root) as tmp:
                pointer = Path(tmp) / "CURRENT"
                with pointer.open("x") as handle:
                    handle.write(plan["pin"])
                    handle.flush()
                    os.fsync(handle.fileno())
                os.replace(pointer, root / "CURRENT")
            sync_directory(root)
    return {**plan, "applied": True}
