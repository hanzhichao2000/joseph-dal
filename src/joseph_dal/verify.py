"""Revision verification and receipt-pinned reads."""

from __future__ import annotations

import hashlib
import json
import os
import stat
from collections import OrderedDict
from collections.abc import Iterator
from contextlib import contextmanager
from contextvars import ContextVar
from pathlib import Path, PurePosixPath
from threading import Lock
from typing import TYPE_CHECKING, Any, BinaryIO

from joseph_api import RevisionFile, RevisionRecord

from joseph_dal.exceptions import RevisionVerificationError

if TYPE_CHECKING:
    from joseph_dal.partitioned import PartitionManifest


# Counters are scoped to a call context, so concurrent preflights do not mix.
_HASH_COUNTER: ContextVar[list[int] | None] = ContextVar("hash_counter", default=None)
_ADMISSION_COUNTER: ContextVar[list[int] | None] = ContextVar("admission_counter", default=None)


class _AdmissionMemo:
    """Bounded admission evidence owned by a provider registration for one run."""

    def __init__(self, limit: int = 16384) -> None:
        self.entries: OrderedDict[tuple[Path, str], AdmittedRevision] = OrderedDict()
        self.lock = Lock()
        self.limit = limit


@contextmanager
def count_hash_bytes() -> Iterator[list[int]]:
    count = [0]
    token = _HASH_COUNTER.set(count)
    try:
        yield count
    finally:
        _HASH_COUNTER.reset(token)


@contextmanager
def count_admissions() -> Iterator[list[int]]:
    """Count full receipt verification attempts in this call context."""
    count = [0]
    token = _ADMISSION_COUNTER.set(count)
    try:
        yield count
    finally:
        _ADMISSION_COUNTER.reset(token)


def _safe_path(path: str) -> bool:
    return (
        bool(path)
        and not path.startswith("~")
        and "\\" not in path
        and "\x00" not in path
        and not PurePosixPath(path).is_absolute()
        and all(part not in ("", ".", "..") for part in path.split("/"))
    )


def _validate_record(record: RevisionRecord) -> None:
    paths = [entry.path for entry in record.files]
    if not paths or any(not _safe_path(path) for path in paths) or len(paths) != len(set(paths)):
        raise RevisionVerificationError("unsafe or duplicate revision file path")
    expected = RevisionRecord.compute_content_digest(
        record.capability_id, record.schema_version, record.source, record.files
    )
    if expected != record.content_digest:
        raise RevisionVerificationError(f"revision {record.revision_id!r}: content digest mismatch")


@contextmanager
def _root_fd(root: Path) -> Iterator[int]:
    try:
        fd = os.open(root, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW)
    except OSError as exc:
        raise RevisionVerificationError(f"cannot open revision root: {exc}") from exc
    try:
        yield fd
    finally:
        os.close(fd)


def _identity(fd: int) -> tuple[int, int]:
    info = os.fstat(fd)
    return info.st_dev, info.st_ino


def _signature(info: os.stat_result) -> tuple[int, int, int, int, int, int]:
    return (
        info.st_dev,
        info.st_ino,
        info.st_mode,
        info.st_size,
        info.st_mtime_ns,
        info.st_ctime_ns,
    )


def _open_entry(root_fd: int, path: str) -> int:
    fd = os.dup(root_fd)
    try:
        parts = path.split("/")
        for part in parts[:-1]:
            next_fd = os.open(part, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW, dir_fd=fd)
            os.close(fd)
            fd = next_fd
        return os.open(parts[-1], os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK, dir_fd=fd)
    finally:
        os.close(fd)


def _unchanged(root_fd: int, reader: AdmittedRevision) -> bool:
    if _identity(root_fd) != reader._root_identity:
        return False
    try:
        for path, expected in reader._signatures.items():
            fd = _open_entry(root_fd, path)
            try:
                info = os.fstat(fd)
                if not stat.S_ISREG(info.st_mode) or _signature(info) != expected:
                    return False
            finally:
                os.close(fd)
    except OSError:
        return False
    return True


@contextmanager
def _verified_file(
    root_fd: int,
    entry: RevisionFile,
    *,
    collect: bool = False,
    signatures: dict[str, tuple[int, int, int, int, int, int]] | None = None,
) -> Iterator[tuple[BinaryIO, tuple[int, int], bytes]]:
    yielded = False
    try:
        file_fd = _open_entry(root_fd, entry.path)
        with os.fdopen(file_fd, "rb") as fh:
            info = os.fstat(fh.fileno())
            if not stat.S_ISREG(info.st_mode):
                raise RevisionVerificationError(f"invalid file {entry.path!r}")
            digest = hashlib.sha256()
            chunks: list[bytes] = []
            size = 0
            while chunk := fh.read(min(1024 * 1024, max(1, entry.size - size + 1))):
                size += len(chunk)
                if size > entry.size:
                    raise RevisionVerificationError(
                        f"revision file {entry.path!r} size or digest mismatch"
                    )
                digest.update(chunk)
                counter = _HASH_COUNTER.get()
                if counter is not None:
                    counter[0] += len(chunk)
                if collect:
                    chunks.append(chunk)
            after = os.fstat(fh.fileno())
            if (
                _signature(info) != _signature(after)
                or size != entry.size
                or digest.hexdigest() != entry.digest
            ):
                raise RevisionVerificationError(
                    f"revision file {entry.path!r} size or digest mismatch"
                )
            if signatures is not None:
                signatures[entry.path] = _signature(after)
            fh.seek(0)
            yielded = True
            yield fh, (info.st_dev, info.st_ino), b"".join(chunks)
    except OSError as exc:
        if yielded:
            raise
        raise RevisionVerificationError(
            f"cannot open revision file {entry.path!r}: {exc}",
            missing=entry.path if isinstance(exc, FileNotFoundError) else None,
        ) from exc


def _read(
    root_fd: int,
    entry: RevisionFile,
    *,
    collect: bool = False,
    signatures: dict[str, tuple[int, int, int, int, int, int]] | None = None,
) -> tuple[bytes, tuple[int, int]]:
    with _verified_file(root_fd, entry, collect=collect, signatures=signatures) as (
        _,
        identity,
        data,
    ):
        return data, identity


def verify_revision(root: Path, record: RevisionRecord) -> None:
    _validate_record(record)
    with _root_fd(root) as fd:
        for entry in record.files:
            _read(fd, entry)


def _object(pairs: list[tuple[str, Any]]) -> dict[str, Any]:
    result: dict[str, Any] = {}
    for key, value in pairs:
        if key in result:
            raise ValueError(f"duplicate JSON key {key!r}")
        result[key] = value
    return result


def admit_revision(root: Path, receipt: str, pin: RevisionRecord) -> AdmittedRevision:
    with _root_fd(root) as fd:
        return _admit_revision(root, fd, receipt, pin)


def _admit_revision(
    root: Path, root_fd: int, receipt: str, pin: RevisionRecord
) -> AdmittedRevision:
    counter = _ADMISSION_COUNTER.get()
    if counter is not None:
        counter[0] += 1
    try:
        raw = json.loads(receipt, object_pairs_hook=_object)
        for entry in raw["files"]:
            if not isinstance(entry["path"], str) or not _safe_path(entry["path"]):
                raise ValueError("unsafe revision path")
        record = RevisionRecord.model_validate_json(receipt, strict=True)
    except (ValueError, TypeError, KeyError) as exc:
        raise RevisionVerificationError(f"invalid revision receipt: {exc}") from exc
    for field in ("capability_id", "schema_version", "source", "revision_id", "content_digest"):
        if getattr(record, field) != getattr(pin, field):
            raise RevisionVerificationError(f"revision pin mismatch: {field}")
    _validate_record(record)
    signatures: dict[str, tuple[int, int, int, int, int, int]] = {}
    identities = {
        entry.path: _read(root_fd, entry, signatures=signatures)[1] for entry in record.files
    }
    revision = AdmittedRevision(root, record, identities, _identity(root_fd), signatures)
    if any(entry.path == "partitions.json" for entry in record.files):
        try:
            manifest = json.loads(revision.read_bytes("partitions.json"))
        except (ValueError, UnicodeDecodeError):
            manifest = None  # Legacy manifests retain their existing admission behavior.
        if isinstance(manifest, dict) and (
            "first_observed" in manifest or "auxiliary_files" in manifest
        ):
            from joseph_dal.partitioned import read_partition_manifest

            read_partition_manifest(revision)
    return revision


def _bounded_regular_read(fd: int, limit: int) -> bytes:
    with os.fdopen(fd, "rb") as fh:
        before = os.fstat(fh.fileno())
        if not stat.S_ISREG(before.st_mode) or before.st_size > limit:
            raise ValueError("invalid or oversized file")
        data = fh.read(limit + 1)
        after = os.fstat(fh.fileno())
        if len(data) > limit or (before.st_mtime_ns, before.st_ctime_ns, before.st_size) != (
            after.st_mtime_ns,
            after.st_ctime_ns,
            after.st_size,
        ):
            raise ValueError("file changed or exceeded size limit")
        return data


def admit_receipt_file(
    root: Path, name: str, pin: RevisionRecord | None = None
) -> AdmittedRevision:
    return _admit_receipt_file(root, name, pin, None)


def _admit_receipt_file(
    root: Path, name: str, pin: RevisionRecord | None, memo: _AdmissionMemo | None
) -> AdmittedRevision:
    if not _safe_path(name):
        raise RevisionVerificationError("unsafe revision receipt path")
    fd = -1
    root_fd = -1
    try:
        root_fd = os.open(root, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW)
        fd = os.dup(root_fd)
        parts = name.split("/")
        for part in parts[:-1]:
            next_fd = os.open(part, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW, dir_fd=fd)
            os.close(fd)
            fd = next_fd
        receipt_fd = os.open(parts[-1], os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK, dir_fd=fd)
        try:
            receipt = _bounded_regular_read(receipt_fd, 8 * 1024 * 1024)
        except ValueError as exc:
            raise RevisionVerificationError(f"invalid receipt file: {exc}") from exc
        text = receipt.decode("utf-8")
        if pin is None:
            try:
                pin = RevisionRecord.model_validate_json(text, strict=True)
            except ValueError as exc:
                raise RevisionVerificationError(f"invalid revision receipt: {exc}") from exc
        if memo is None:
            reader = _admit_revision(root, root_fd, text, pin)
            if reader.record != pin:
                raise RevisionVerificationError("revision receipt differs from expected record")
            return reader
        key = (root.resolve(), hashlib.sha256(receipt).hexdigest())
        with memo.lock:
            cached = memo.entries.get(key)
            if cached is not None and not _unchanged(root_fd, cached):
                del memo.entries[key]
                cached = None
            if cached is None:
                cached = _admit_revision(root, root_fd, text, pin)
                if cached.record != pin:
                    raise RevisionVerificationError("revision receipt differs from expected record")
                memo.entries[key] = cached
                if len(memo.entries) > memo.limit:
                    memo.entries.popitem(last=False)
            if cached.record != pin:
                raise RevisionVerificationError("revision receipt differs from expected record")
            memo.entries.move_to_end(key)
            # Provider decode caches never cross admissions.
            reader = AdmittedRevision(
                root, cached.record, cached._identities, cached._root_identity, cached._signatures
            )
            proof = cached._partition_manifest
            if (
                proof is not None
                and proof[0] is cached.record
                and proof[1].first_observed is not None
            ):
                reader._partition_manifest = proof
            return reader
    except (OSError, UnicodeError) as exc:
        raise RevisionVerificationError(f"cannot open revision receipt {name!r}: {exc}") from exc
    finally:
        if fd >= 0:
            os.close(fd)
        if root_fd >= 0:
            os.close(root_fd)


class AdmittedRevision:
    def __init__(
        self,
        root: Path,
        record: RevisionRecord,
        identities: dict[str, tuple[int, int]],
        root_identity: tuple[int, int],
        signatures: dict[str, tuple[int, int, int, int, int, int]] | None = None,
    ) -> None:
        self._root = root
        self._root_identity = root_identity
        self.record = record
        self._files = {entry.path: entry for entry in record.files}
        self._identities = identities
        self._signatures = signatures if signatures is not None else {}
        self._partition_manifest: tuple[RevisionRecord, PartitionManifest] | None = None
        self._partition_manifest_lock = Lock()
        self._partition_rows: OrderedDict[Any, Any] = OrderedDict()
        self._partition_rows_lock = Lock()

    @contextmanager
    def open_verified(self, path: str) -> Iterator[BinaryIO]:
        entry = self._files.get(path)
        if entry is None:
            raise RevisionVerificationError(f"file {path!r} is not in admitted revision")
        with _root_fd(self._root) as fd:
            if _identity(fd) != self._root_identity:
                raise RevisionVerificationError("revision root replaced")
            with _verified_file(fd, entry) as (fh, identity, _):
                if identity != self._identities[path]:
                    raise RevisionVerificationError(f"revision file {path!r} replaced")
                yield fh

    def verify_file(self, path: str) -> None:
        entry = self._files.get(path)
        if entry is None:
            raise RevisionVerificationError(f"file {path!r} is not in admitted revision")
        with _root_fd(self._root) as fd:
            if _identity(fd) != self._root_identity:
                raise RevisionVerificationError("revision root replaced")
            _, identity = _read(fd, entry)
        if identity != self._identities[path]:
            raise RevisionVerificationError(f"revision file {path!r} replaced")

    def read_bytes(self, path: str) -> bytes:
        entry = self._files.get(path)
        if entry is None:
            raise RevisionVerificationError(f"file {path!r} is not in admitted revision")
        with _root_fd(self._root) as fd:
            if _identity(fd) != self._root_identity:
                raise RevisionVerificationError("revision root replaced")
            data, identity = _read(fd, entry, collect=True)
        if identity != self._identities[path]:
            raise RevisionVerificationError(f"revision file {path!r} replaced")
        return data
