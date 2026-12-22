"""Atomic publication for staging-only providers."""

from __future__ import annotations

import ctypes
import errno
import os
import tempfile
from pathlib import Path
from typing import Protocol

from joseph_api import RevisionRecord

from joseph_dal.capability_ids import CANONICAL_CAPABILITY_IDS
from joseph_dal.exceptions import RevisionVerificationError
from joseph_dal.protocols import Window
from joseph_dal.verify import _safe_path, admit_receipt_file, verify_revision


class StagingProvider(Protocol):
    def export(self, capability: str, window: Window | None, out_dir: Path) -> RevisionRecord: ...


def _publish_no_replace(staging: Path, destination: Path) -> None:
    try:
        rename = ctypes.CDLL(None, use_errno=True).renameat2
    except AttributeError as exc:
        raise OSError(errno.ENOSYS, "atomic no-replace rename unavailable") from exc
    rename.argtypes = [ctypes.c_int, ctypes.c_char_p, ctypes.c_int, ctypes.c_char_p, ctypes.c_uint]
    rename.restype = ctypes.c_int
    if rename(-100, os.fsencode(staging), -100, os.fsencode(destination), 1) != 0:
        code = ctypes.get_errno()
        raise OSError(code, os.strerror(code), str(destination))


def _write_receipt(root: Path, name: str, record: RevisionRecord) -> None:
    parts = name.split("/")
    fd = os.open(root, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW)
    try:
        for part in parts[:-1]:
            os.mkdir(part, dir_fd=fd)
            next_fd = os.open(part, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW, dir_fd=fd)
            os.close(fd)
            fd = next_fd
        receipt = os.open(
            parts[-1], os.O_WRONLY | os.O_CREAT | os.O_EXCL | os.O_NOFOLLOW, 0o600, dir_fd=fd
        )
        with os.fdopen(receipt, "w", encoding="utf-8") as stream:
            stream.write(record.to_json())
    finally:
        os.close(fd)


def publish_revision(
    provider: StagingProvider,
    capability: str,
    window: Window | None,
    destination: Path,
    *,
    receipt_name: str,
) -> RevisionRecord:
    replacement = CANONICAL_CAPABILITY_IDS.get(capability, capability)
    if replacement != capability:
        raise ValueError(f"retired capability {capability!r}; use {replacement!r}")
    if not _safe_path(receipt_name):
        raise RevisionVerificationError("unsafe revision receipt path")
    destination = Path(destination)
    with tempfile.TemporaryDirectory(
        prefix=f".{destination.name}.staging-", dir=destination.parent
    ) as tmp:
        staging = Path(tmp) / "revision"
        staging.mkdir()
        record = provider.export(capability, window, staging)
        if record.capability_id != capability or (
            (record.window is None) != (window is None)
            or (
                record.window is not None
                and window is not None
                and (record.window.start, record.window.end) != (window.start, window.end)
            )
        ):
            raise RevisionVerificationError("revision does not match request")
        verify_revision(staging, record)
        for parent, dirs, files in os.walk(staging, followlinks=False):
            for name in dirs + files:
                if (Path(parent) / name).is_symlink():
                    raise RevisionVerificationError("symlink in staged revision")
        _write_receipt(staging, receipt_name, record)
        admit_receipt_file(staging, receipt_name, record)
        try:
            _publish_no_replace(staging, destination)
        except FileExistsError:
            return admit_receipt_file(destination, receipt_name, record).record
        return admit_receipt_file(destination, receipt_name, record).record
