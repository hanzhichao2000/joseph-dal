"""Ownership and conservative retirement of DAL-managed cache revisions."""

from __future__ import annotations

import errno
import json
import os
import shutil
import uuid
from pathlib import Path

from joseph_api import RevisionRecord

from joseph_dal.exceptions import DalHostError, RevisionVerificationError
from joseph_dal.publish import _publish_no_replace
from joseph_dal.verify import admit_receipt_file

_MARKER = ".dal-managed.json"


def _owner(fd: int, receipt_name: str, record: RevisionRecord) -> dict[str, object]:
    info = os.fstat(fd)
    return {
        "version": 1,
        "device": info.st_dev,
        "inode": info.st_ino,
        "receipt": receipt_name,
        "source": record.source,
        "schema": record.schema_version,
        "capability": record.capability_id,
    }


def _read_marker(fd: int) -> dict[str, object] | None:
    try:
        marker_fd = os.open(_MARKER, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK, dir_fd=fd)
        with os.fdopen(marker_fd, "rb") as stream:
            data = stream.read(4097)
        value = json.loads(data)
        return value if isinstance(value, dict) else None
    except (OSError, ValueError, UnicodeError):
        return None


def _marker_matches(fd: int, data: bytes) -> bool:
    try:
        marker_fd = os.open(_MARKER, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK, dir_fd=fd)
        with os.fdopen(marker_fd, "rb") as stream:
            return stream.read(len(data) + 1) == data
    except OSError:
        return False


def mark_managed(
    root: Path, receipt_name: str, record: RevisionRecord, expected_root: tuple[int, int]
) -> None:
    """Mark a revision only after the caller verified its publication."""
    fd = os.open(root, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW)
    try:
        value = _owner(fd, receipt_name, record)
        if (value["device"], value["inode"]) != expected_root:
            raise DalHostError("cache revision changed before marking ownership")
        data = json.dumps(value, sort_keys=True, separators=(",", ":")).encode()
        if _marker_matches(fd, data):
            return
        temporary = f".dal-managed-{uuid.uuid4().hex}.tmp"
        marker_fd = os.open(
            temporary, os.O_WRONLY | os.O_CREAT | os.O_EXCL | os.O_NOFOLLOW, 0o600, dir_fd=fd
        )
        try:
            with os.fdopen(marker_fd, "wb") as stream:
                stream.write(data)
                stream.flush()
                os.fsync(stream.fileno())
            try:
                os.link(temporary, _MARKER, src_dir_fd=fd, dst_dir_fd=fd, follow_symlinks=False)
            except FileExistsError as exc:
                if not _marker_matches(fd, data):
                    raise DalHostError("unrecognized cache ownership marker") from exc
            else:
                os.fsync(fd)
        finally:
            os.unlink(temporary, dir_fd=fd)
        current = root.stat(follow_symlinks=False)
        if (current.st_dev, current.st_ino) != (value["device"], value["inode"]):
            raise DalHostError("cache revision changed while marking ownership")
    finally:
        os.close(fd)


def _definitely_corrupt(root: Path, receipt: str) -> bool:
    try:
        admit_receipt_file(root, receipt)
        return False
    except RevisionVerificationError as exc:
        cause = exc.__cause__
        if isinstance(cause, OSError):
            return cause.errno == errno.ENOENT
        if isinstance(cause, UnicodeError):
            return True
        text = str(exc)
        if "file changed or exceeded size limit" in text:
            return False
        return any(
            part in text
            for part in (
                "invalid revision receipt",
                "invalid receipt file",
                "content digest mismatch",
                "unsafe or duplicate revision file path",
                "size or digest mismatch",
            )
        )
    except (OSError, ValueError, TypeError):
        return False


def retire_corrupt(root: Path, receipt: str, source: str, schema: str, capability: str) -> bool:
    """Quarantine and recheck an identified corrupt managed revision before removal."""
    try:
        parent_fd = os.open(root.parent, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW)
    except OSError:
        return False
    try:
        try:
            fd = os.open(root.name, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW, dir_fd=parent_fd)
        except OSError:
            return False
        try:
            return _retire_open(root, receipt, source, schema, capability, parent_fd, fd)
        finally:
            os.close(fd)
    finally:
        os.close(parent_fd)


def _retire_open(
    root: Path, receipt: str, source: str, schema: str, capability: str, parent_fd: int, fd: int
) -> bool:
    anchored_root = Path(f"/proc/self/fd/{parent_fd}") / root.name
    info = os.fstat(fd)
    marker = _read_marker(fd)
    if marker != {
        "version": 1,
        "device": info.st_dev,
        "inode": info.st_ino,
        "receipt": receipt,
        "source": source,
        "schema": schema,
        "capability": capability,
    } or not _definitely_corrupt(anchored_root, receipt):
        return False
    name = f".dal-retire-{uuid.uuid4().hex}"
    os.mkdir(name, 0o700, dir_fd=parent_fd)
    quarantine_fd = os.open(name, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW, dir_fd=parent_fd)
    quarantine = root.parent / name
    moved = Path(f"/proc/self/fd/{quarantine_fd}") / "revision"
    try:
        _publish_no_replace(anchored_root, moved)
        moved_stat = moved.stat(follow_symlinks=False)
        same = (moved_stat.st_dev, moved_stat.st_ino) == (info.st_dev, info.st_ino)
        if not same or _read_marker(fd) != marker or not _definitely_corrupt(moved, receipt):
            try:
                _publish_no_replace(moved, anchored_root)
            except OSError as exc:
                raise DalHostError(f"cache quarantine preserved at {quarantine}") from exc
            raise DalHostError("cache revision changed during retirement")
        try:
            shutil.rmtree(moved)
        except OSError as exc:
            raise DalHostError(f"cache quarantine preserved at {quarantine}") from exc
        return True
    finally:
        try:
            if not moved.exists() and not moved.is_symlink():
                os.rmdir(name, dir_fd=parent_fd)
        finally:
            os.close(quarantine_fd)
