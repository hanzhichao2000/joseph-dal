"""Cross-process verification cache for pinned lake snapshots.

One JSON record per pin digest stores the identity of every verified file
(size, modification time, inode, change time, real path) and the optional
minute index. A later process that finds every identity unchanged may trust
the earlier full verification without hashing or decoding again.
"""

from __future__ import annotations

import json
import os
import re
import tempfile
from collections.abc import Iterator, Mapping
from contextlib import contextmanager
from contextvars import ContextVar
from dataclasses import dataclass
from pathlib import Path

from joseph_dal.verify import _full_verification, verification_scope, verification_settings

_VERSION = 1
FileIdentity = tuple[int, int, int, int, str]


@dataclass(frozen=True)
class CachedVerification:
    identities: Mapping[str, FileIdentity]
    minute_index: bytes | None


def cache_dir() -> Path:
    return verification_settings().cache_dir


def _record_path(pin_digest: str) -> Path:
    if re.fullmatch("[0-9a-f]{64}", pin_digest) is None:
        raise ValueError("invalid snapshot digest")
    return cache_dir() / f"{pin_digest}.json"


def _identities(value: Mapping[str, object]) -> dict[str, FileIdentity] | None:
    rows = value.get("files")
    if not isinstance(rows, list) or not rows:
        return None
    identities: dict[str, FileIdentity] = {}
    for row in rows:
        if (
            not isinstance(row, list)
            or len(row) != 6
            or not isinstance(row[0], str)
            or any(type(item) is not int for item in row[1:5])
            or not isinstance(row[5], str)
            or row[0] in identities
        ):
            return None
        identities[row[0]] = (row[1], row[2], row[3], row[4], row[5])
    return identities


def load(pin_digest: str, root: Path) -> CachedVerification | None:
    """Return the pin's cached verification when its record is intact.

    A missing, damaged or foreign record, a digest or version mismatch, and any
    file whose real path no longer matches all return `None` so the caller
    verifies in full.
    """
    if _full_verification():
        return None
    try:
        value = json.loads(_record_path(pin_digest).read_bytes())
        if (
            not isinstance(value, dict)
            or not set(value) <= {"version", "pin", "files", "minute_index"}
            or value.get("version") != _VERSION
            or value.get("pin") != pin_digest
        ):
            return None
        identities = _identities(value)
        if identities is None:
            return None
        for path, identity in identities.items():
            if os.path.realpath(root / path) != identity[4]:
                return None
        raw_index = value.get("minute_index")
        if raw_index is not None and not isinstance(raw_index, str):
            return None
    except (OSError, ValueError, TypeError, UnicodeError):
        return None
    return CachedVerification(identities, None if raw_index is None else raw_index.encode())


def save(
    pin_digest: str,
    root: Path,
    identities: Mapping[str, FileIdentity],
    minute_index: bytes | None,
) -> Path:
    """Persist one pin's verified identities, replacing any earlier record atomically."""
    payload: dict[str, object] = {
        "version": _VERSION,
        "pin": pin_digest,
        "files": [[path, *identity] for path, identity in sorted(identities.items())],
    }
    if minute_index is not None:
        payload["minute_index"] = minute_index.decode()
    return _write(_record_path(pin_digest), payload)


def _write(target: Path, payload: Mapping[str, object]) -> Path:
    target.parent.mkdir(parents=True, exist_ok=True)
    data = json.dumps(payload, sort_keys=True, separators=(",", ":")).encode()
    with tempfile.NamedTemporaryFile(dir=target.parent, delete=False) as temp:
        temp.write(data)
        temp.flush()
        os.fsync(temp.fileno())
    os.replace(temp.name, target)
    return target


_PERSONAL: ContextVar[str | None] = ContextVar("personal_bundle", default=None)


@contextmanager
def personal_replay(digest: str | None) -> Iterator[None]:
    """Only a fixed, strict-local admission can opt into personal snapshot trust."""
    with verification_scope():
        token = _PERSONAL.set(digest if verification_settings().personal else None)
        try:
            yield
        finally:
            _PERSONAL.reset(token)


def personal_key() -> str | None:
    return _PERSONAL.get() if verification_settings().personal else None


def personal_namespace() -> tuple[Path, str] | None:
    """An in-memory proof must not outlive a switch of private cache roots."""
    digest = personal_key()
    return (cache_dir(), digest) if digest else None
