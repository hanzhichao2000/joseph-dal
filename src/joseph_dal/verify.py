"""Revision verification and receipt-pinned reads."""

from __future__ import annotations

import hashlib
import json
import logging
import os
import stat
from collections import OrderedDict
from collections.abc import Iterable, Iterator, Mapping
from contextlib import ExitStack, contextmanager
from contextvars import ContextVar
from dataclasses import dataclass
from datetime import date, datetime
from itertools import groupby
from pathlib import Path, PurePosixPath
from threading import Lock
from types import MappingProxyType
from typing import TYPE_CHECKING, Any, BinaryIO

from joseph_api import RevisionFile, RevisionRecord
from joseph_api.env import Declaration, Registry, config_path, read_shared_file

from joseph_dal.exceptions import DalHostError, RevisionVerificationError

if TYPE_CHECKING:
    from joseph_dal.partitioned import PartitionManifest


# A listed file's identity as recorded for once-per-day verification: size,
# modification time, change time, inode and device.
FileIdentity = tuple[int, int, int, int, int]
_FULL_VERIFICATION = "JOSEPH_DAL_FULL_VERIFICATION"
_PERSONAL_RESEARCH = "JOSEPH_DAL_PERSONAL_RESEARCH"
_VERIFY_CACHE = "JOSEPH_DAL_VERIFY_CACHE"
VERIFICATION_DECLARATIONS = (
    Declaration("dal", _FULL_VERIFICATION),
    Declaration("dal", _PERSONAL_RESEARCH),
    Declaration("dal", _VERIFY_CACHE, sensitive=True),
)

_REPLAY_VERIFICATION: ContextVar[_ReplayVerification | None] = ContextVar(
    "replay_verification", default=None
)

# Counters are scoped to a call context, so concurrent preflights do not mix.
_HASH_COUNTER: ContextVar[list[int] | None] = ContextVar("hash_counter", default=None)
_ADMISSION_COUNTER: ContextVar[list[int] | None] = ContextVar("admission_counter", default=None)


class _AdmissionMemo:
    """Bounded admission evidence owned by a provider registration for one run.

    Each entry carries the local calendar date of its verification. The evidence
    never answers an admission on a later day.
    """

    def __init__(self, limit: int = 16384) -> None:
        self.entries: OrderedDict[tuple[Path, str], tuple[AdmittedRevision, date]] = OrderedDict()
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


def _local_date() -> date:
    """The machine's local calendar date that bounds a verification record."""
    return datetime.now().date()


@dataclass(frozen=True)
class VerificationSettings:
    """One host's validated verification policy and private cache location."""

    full: bool
    personal: bool
    cache_dir: Path


_VERIFICATION: ContextVar[VerificationSettings | None] = ContextVar("verification", default=None)


def parse_verification(values: Mapping[str, str]) -> VerificationSettings:
    """Validate values already resolved by the host's joseph_api.env registry."""

    def enabled(name: str) -> bool:
        value = values.get(name, "")
        if value not in ("", "0", "1"):
            raise ValueError(f"{name} must be 0 or 1")
        return value == "1"

    full = enabled(_FULL_VERIFICATION)
    personal = enabled(_PERSONAL_RESEARCH)
    raw = values.get(_VERIFY_CACHE, "") or "~/.cache/joseph-dal/verify"
    if not raw.strip() or "\0" in raw:
        raise ValueError(f"invalid {_VERIFY_CACHE} directory")
    try:
        directory = Path(raw).expanduser().absolute()
    except (OSError, RuntimeError, ValueError):
        raise ValueError(f"invalid {_VERIFY_CACHE} directory") from None
    return VerificationSettings(full, personal and not full, directory)


def _standalone_verification(*, controlled: bool = False) -> VerificationSettings:
    """Standalone DAL has no enclosing runtime to resolve these declarations."""
    registry = Registry()
    for declaration in VERIFICATION_DECLARATIONS:
        registry.register(declaration)
    registry.finalize()
    try:
        path = config_path(os.environ.get("XDG_CONFIG_HOME"), Path.home())
        file = read_shared_file(path, controlled=controlled)
        values, diagnostics = registry.resolve_sources(file, os.environ, controlled=controlled)
        for diagnostic in diagnostics:
            logging.getLogger("joseph_dal").warning("configuration: %s", " ".join(diagnostic))
        return parse_verification(values)
    except ValueError as exc:
        raise DalHostError(str(exc)) from None


@contextmanager
def verification_scope(
    settings: VerificationSettings | None = None, *, controlled: bool = False
) -> Iterator[None]:
    """Bind one frozen host policy, or explicitly bootstrap standalone DAL once."""
    if settings is None:
        if _VERIFICATION.get() is not None and not controlled:
            yield
            return
        settings = _standalone_verification(controlled=controlled)
    token = _VERIFICATION.set(settings)
    try:
        yield
    finally:
        _VERIFICATION.reset(token)


def verification_settings() -> VerificationSettings:
    return _VERIFICATION.get() or _standalone_verification()


def _full_verification() -> bool:
    return verification_settings().full


_TRUSTED_LOCK = Lock()
# Pinned-snapshot revision directories whose listed files were verified in full
# and recorded on disk: (device, inode) -> relative path -> verified identity.
# A file is trusted only while a fresh stat still shows the recorded identity.
_TRUSTED: dict[tuple[int, int], dict[str, FileIdentity]] = {}


def trust_verified_files(directory_fd: int, files: Mapping[str, FileIdentity]) -> None:
    """Record full-verification evidence for one revision directory's files."""
    info = os.fstat(directory_fd)
    with _TRUSTED_LOCK:
        _TRUSTED[(info.st_dev, info.st_ino)] = dict(files)


def _clear_trusted_files() -> None:
    with _TRUSTED_LOCK:
        _TRUSTED.clear()


def _trusted_signature(root_fd: int, path: str) -> tuple[int, int, int, int, int, int] | None:
    """Return the file's current signature while recorded verification still binds it.

    `None` sends the caller through full hashing, whether the file was never
    recorded, moved, or changed in any recorded respect, or full verification
    is forced.
    """
    if _full_verification():
        return None
    with _TRUSTED_LOCK:
        trusted = _TRUSTED.get(_identity(root_fd))
    expected = None if trusted is None else trusted.get(path)
    if expected is None:
        return None
    try:
        fd = _open_entry(root_fd, path)
    except OSError:
        return None
    try:
        info = os.fstat(fd)
    finally:
        os.close(fd)
    if not stat.S_ISREG(info.st_mode) or _file_identity(info) != expected:
        return None
    return _signature(info)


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


def _file_identity(info: os.stat_result) -> FileIdentity:
    return (info.st_size, info.st_mtime_ns, info.st_ctime_ns, info.st_ino, info.st_dev)


def _recorded_identity(signature: tuple[int, int, int, int, int, int]) -> FileIdentity:
    device, inode, _, size, mtime_ns, ctime_ns = signature
    return (size, mtime_ns, ctime_ns, inode, device)


@contextmanager
def _relative_directory(root_fd: int, directory: str) -> Iterator[int]:
    fd = root_fd
    try:
        if directory:
            for part in directory.split("/"):
                next_fd = os.open(part, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW, dir_fd=fd)
                if fd != root_fd:
                    os.close(fd)
                fd = next_fd
        yield fd
    finally:
        if fd != root_fd:
            os.close(fd)


def _open_leaf(directory_fd: int, name: str) -> int:
    return os.open(name, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK, dir_fd=directory_fd)


def _open_entry(root_fd: int, path: str) -> int:
    fd = root_fd
    try:
        parts = path.split("/")
        for part in parts[:-1]:
            next_fd = os.open(part, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW, dir_fd=fd)
            if fd != root_fd:
                os.close(fd)
            fd = next_fd
        return _open_leaf(fd, parts[-1])
    finally:
        if fd != root_fd:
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
    with verification_scope(), _root_fd(root) as fd:
        return _admit_revision(root, fd, receipt, pin)


def _checked_record(receipt: str, pin: RevisionRecord) -> RevisionRecord:
    """Parse a receipt and check it against the pin before any listed file is read."""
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
    return record


_SOURCES: ContextVar[Mapping[Path, RevisionRecord]] = ContextVar(
    "snapshot_sources", default=MappingProxyType({})
)


@contextmanager
def _personal_sources(sources: Mapping[Path, RevisionRecord]) -> Iterator[None]:
    """Bound only around reads from previously verified snapshot slices."""
    token = _SOURCES.set(sources)
    try:
        yield
    finally:
        _SOURCES.reset(token)


def _personal_revision(root: Path, fd: int, record: RevisionRecord) -> AdmittedRevision:
    revision = _PersonalRevision(root, record, {}, _identity(fd))
    _admit_partition_evidence(revision)
    return revision


def _admit_revision(
    root: Path, root_fd: int, receipt: str, pin: RevisionRecord
) -> AdmittedRevision:
    counter = _ADMISSION_COUNTER.get()
    if counter is not None:
        counter[0] += 1
    record = _checked_record(receipt, pin)
    if _SOURCES.get().get(root) == record and not _full_verification():
        return _personal_revision(root, root_fd, record)
    signatures: dict[str, tuple[int, int, int, int, int, int]] = {}
    identities: dict[str, tuple[int, int]] = {}
    for entry in record.files:
        signature = _trusted_signature(root_fd, entry.path)
        if signature is None:
            identities[entry.path] = _read(root_fd, entry, signatures=signatures)[1]
        else:
            signatures[entry.path] = signature
            identities[entry.path] = (signature[0], signature[1])
    revision = AdmittedRevision(
        root, record, identities, _identity(root_fd), signatures, _local_date()
    )
    _admit_partition_evidence(revision)
    return revision


def _admit_partition_evidence(revision: AdmittedRevision) -> None:
    record = revision.record
    if any(entry.path == "partitions.json" for entry in record.files):
        try:
            manifest = json.loads(revision.read_bytes("partitions.json"))
        except (ValueError, UnicodeDecodeError):
            manifest = None  # Legacy manifests retain their existing admission behavior.
        if isinstance(manifest, dict) and (
            (manifest.get("format_version") == 2 and "empty_cells" in manifest)
            or "first_observed" in manifest
            or "auxiliary_files" in manifest
        ):
            from joseph_dal.partitioned import read_partition_manifest

            read_partition_manifest(revision)


def _admit_day(
    root: Path,
    root_fd: int,
    name: str,
    receipt: bytes,
    text: str,
    pin: RevisionRecord,
    today: date,
) -> AdmittedRevision | None:
    """Admit without hashing when the entry's full verification of today is on record.

    The entry must be managed, its record must bind this exact receipt to the
    local calendar date, and every listed file must still be a regular file with
    the recorded identity. Any doubt returns `None` and the caller hashes in full.
    """
    from joseph_dal._cache_store import verified_identities

    record = _checked_record(text, pin)
    if record != pin:
        raise RevisionVerificationError("revision receipt differs from expected record")
    recorded = verified_identities(
        root_fd, name, record, hashlib.sha256(receipt).hexdigest(), today
    )
    if recorded is None:
        return None
    identities: dict[str, tuple[int, int]] = {}
    signatures: dict[str, tuple[int, int, int, int, int, int]] = {}
    try:
        for entry in record.files:
            file_fd = _open_entry(root_fd, entry.path)
            try:
                info = os.fstat(file_fd)
            finally:
                os.close(file_fd)
            if not stat.S_ISREG(info.st_mode) or _file_identity(info) != recorded.get(entry.path):
                return None
            identities[entry.path] = (info.st_dev, info.st_ino)
            signatures[entry.path] = _signature(info)
    except OSError:
        return None
    revision = AdmittedRevision(root, record, identities, _identity(root_fd), signatures, today)
    _admit_partition_evidence(revision)
    return revision


def _record_verification(
    root_fd: int, name: str, revision: AdmittedRevision, digest: str, today: date
) -> None:
    """Bind one full verification to the identity of every listed file it verified."""
    from joseph_dal._cache_store import record_verification

    record_verification(
        root_fd,
        name,
        revision.record,
        digest,
        {path: _recorded_identity(value) for path, value in revision._signatures.items()},
        today,
    )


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


@verification_scope()
def _admit_receipt_file(
    root: Path,
    name: str,
    pin: RevisionRecord | None,
    memo: _AdmissionMemo | None,
    initial: AdmittedRevision | None = None,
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

        def admit_full() -> AdmittedRevision:
            if initial is not None:
                record = _checked_record(text, pin)
                if (
                    record == initial.record
                    and initial._verified_on == _local_date()
                    and _unchanged(root_fd, initial)
                ):
                    reader = AdmittedRevision(
                        root,
                        initial.record,
                        initial._identities,
                        initial._root_identity,
                        initial._signatures,
                        initial._verified_on,
                    )
                    reader._partition_manifest = initial._partition_manifest
                    return reader
            return _admit_revision(root, root_fd, text, pin)

        if memo is None or root in _SOURCES.get() or _full_verification():
            reader = admit_full()
            if reader.record != pin:
                raise RevisionVerificationError("revision receipt differs from expected record")
            return reader
        digest = hashlib.sha256(receipt).hexdigest()
        key = (root.resolve(), digest)
        today = _local_date()
        with memo.lock:
            cached = memo.entries.get(key)
            if cached is not None and (cached[1] != today or not _unchanged(root_fd, cached[0])):
                del memo.entries[key]
                cached = None
            if cached is None:
                revision = _admit_day(root, root_fd, name, receipt, text, pin, today)
                if revision is None:
                    revision = admit_full()
                    _record_verification(root_fd, name, revision, digest, today)
                cached = (revision, today)
                memo.entries[key] = cached
                if len(memo.entries) > memo.limit:
                    memo.entries.popitem(last=False)
            revision = cached[0]
            if revision.record != pin:
                raise RevisionVerificationError("revision receipt differs from expected record")
            memo.entries.move_to_end(key)
            # Provider decode caches never cross admissions.
            reader = AdmittedRevision(
                root,
                revision.record,
                revision._identities,
                revision._root_identity,
                revision._signatures,
                revision._verified_on,
            )
            proof = revision._partition_manifest
            if proof is not None and proof[0] is revision.record:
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
        verified_on: date | None = None,
    ) -> None:
        self._root = root
        self._root_identity = root_identity
        self.record = record
        self._files = {entry.path: entry for entry in record.files}
        self._identities = identities
        self._signatures = signatures if signatures is not None else {}
        # The local calendar date of the full verification this reader was born from.
        # Reads on that date check file identity instead of hashing again.
        self._verified_on = verified_on
        self._coverage_memo: dict[str, Any] = {}
        self._partition_manifest: tuple[RevisionRecord, PartitionManifest] | None = None
        self._partition_manifest_lock = Lock()
        self._partition_rows: OrderedDict[Any, Any] = OrderedDict()
        self._partition_rows_lock = Lock()

    def _open_unchanged_fd(
        self, root_fd: int, path: str, directory_fd: int | None = None
    ) -> int | None:
        """Open a file whose identity still matches today's verification, else None.

        None means the caller must fall back to full verification; a file that
        cannot be opened is left to that path so it reports the designed error.
        The caller owns a returned descriptor.
        """
        if self._verified_on is None or _full_verification() or self._verified_on != _local_date():
            return None
        expected = self._signatures.get(path)
        if expected is None:
            return None
        try:
            file_fd = (
                _open_entry(root_fd, path)
                if directory_fd is None
                else _open_leaf(directory_fd, path.rpartition("/")[2])
            )
        except OSError:
            return None
        matched = False
        try:
            info = os.fstat(file_fd)
            matched = stat.S_ISREG(info.st_mode) and _signature(info) == expected
            return file_fd if matched else None
        finally:
            if not matched:
                os.close(file_fd)

    def _open_unchanged(self, root_fd: int, path: str) -> BinaryIO | None:
        fd = self._open_unchanged_fd(root_fd, path)
        return os.fdopen(fd, "rb") if fd is not None else None

    @contextmanager
    def open_verified(self, path: str) -> Iterator[BinaryIO]:
        entry = self._files.get(path)
        if entry is None:
            raise RevisionVerificationError(f"file {path!r} is not in admitted revision")
        with _root_fd(self._root) as fd:
            if _identity(fd) != self._root_identity:
                raise RevisionVerificationError("revision root replaced")
            unchanged = self._open_unchanged(fd, path)
            if unchanged is not None:
                expected = self._signatures[path]
                try:
                    yield unchanged
                finally:
                    info = os.fstat(unchanged.fileno())
                    unchanged.close()
                    if _signature(info) != expected:
                        raise RevisionVerificationError(
                            f"revision file {path!r} changed while open"
                        )
                return
            with _verified_file(fd, entry) as (fh, identity, _):
                if identity != self._identities[path]:
                    raise RevisionVerificationError(f"revision file {path!r} replaced")
                yield fh

    def _verify_entry(
        self, root_fd: int, entry: RevisionFile, directory_fd: int | None = None
    ) -> None:
        unchanged = self._open_unchanged_fd(root_fd, entry.path, directory_fd)
        if unchanged is not None:
            os.close(unchanged)
            return
        _, identity = _read(root_fd, entry)
        if identity != self._identities[entry.path]:
            raise RevisionVerificationError(f"revision file {entry.path!r} replaced")

    def verify_file(self, path: str) -> None:
        entry = self._files.get(path)
        if entry is None:
            raise RevisionVerificationError(f"file {path!r} is not in admitted revision")
        with _root_fd(self._root) as fd:
            if _identity(fd) != self._root_identity:
                raise RevisionVerificationError("revision root replaced")
            self._verify_entry(fd, entry)

    def _verify_files(self) -> None:
        batch = _REPLAY_VERIFICATION.get()
        if (
            batch is not None
            and batch.active
            and self in batch.revisions
            and batch.checked_on == _local_date()
            and not _full_verification()
        ):
            return
        self._verify_receipt()

    def _verify_receipt(self) -> None:
        """Verify every receipt file using one admitted root descriptor."""
        with _root_fd(self._root) as fd:
            if _identity(fd) != self._root_identity:
                raise RevisionVerificationError("revision root replaced")
            for directory, entries in groupby(
                self._files.values(), key=lambda entry: entry.path.rpartition("/")[0]
            ):
                if directory:
                    self._verify_directory(fd, directory, entries)
                else:
                    for entry in entries:
                        self._verify_entry(fd, entry)
            # Resolve the path again, since the open descriptor follows the old
            # directory if the named root is replaced during the traversal.
            with _root_fd(self._root) as current_fd:
                if _identity(current_fd) != self._root_identity:
                    raise RevisionVerificationError("revision root replaced")

    def _verify_directory(
        self, root_fd: int, directory: str, entries: Iterator[RevisionFile]
    ) -> None:
        with ExitStack() as stack:
            try:
                directory_fd = stack.enter_context(_relative_directory(root_fd, directory))
            except OSError:
                # Let the individual check report the failing receipt path.
                directory_fd = None
            for entry in entries:
                self._verify_entry(root_fd, entry, directory_fd)
            if directory_fd is not None:
                try:
                    with _relative_directory(root_fd, directory) as current_fd:
                        if _identity(current_fd) != _identity(directory_fd):
                            raise RevisionVerificationError("revision directory replaced")
                except OSError as exc:
                    raise RevisionVerificationError("cannot reopen revision directory") from exc

    def read_bytes(self, path: str) -> bytes:
        entry = self._files.get(path)
        if entry is None:
            raise RevisionVerificationError(f"file {path!r} is not in admitted revision")
        with _root_fd(self._root) as fd:
            if _identity(fd) != self._root_identity:
                raise RevisionVerificationError("revision root replaced")
            unchanged = self._open_unchanged(fd, path)
            if unchanged is not None:
                with unchanged:
                    data = unchanged.read()
                    if _signature(os.fstat(unchanged.fileno())) != self._signatures[path]:
                        raise RevisionVerificationError(
                            f"revision file {path!r} changed while open"
                        )
                    return data
            data, identity = _read(fd, entry, collect=True)
        if identity != self._identities[path]:
            raise RevisionVerificationError(f"revision file {path!r} replaced")
        return data


class _PersonalRevision(AdmittedRevision):
    """A short-lived, source-only reader. Never populate the ordinary admission memo."""

    def _require_source(self) -> None:
        if _full_verification() or _SOURCES.get().get(self._root) != self.record:
            raise RevisionVerificationError("personal snapshot reader outside its verified slice")

    def verify_file(self, path: str) -> None:
        self._require_source()
        if path not in self._files:
            raise RevisionVerificationError(f"file {path!r} is not in admitted revision")

    def _verify_receipt(self) -> None:
        self._require_source()

    @contextmanager
    def open_verified(self, path: str) -> Iterator[BinaryIO]:
        self.verify_file(path)
        with _root_fd(self._root) as fd, os.fdopen(_open_entry(fd, path), "rb") as file:
            if not stat.S_ISREG(os.fstat(file.fileno()).st_mode):
                raise RevisionVerificationError("expected a regular file")
            yield file

    def read_bytes(self, path: str) -> bytes:
        with self.open_verified(path) as file:
            return file.read()


class _ReplayVerification:
    def __init__(self, checked_on: date, revisions: Iterable[AdmittedRevision]) -> None:
        self.checked_on = checked_on
        self.revisions = frozenset(revisions)
        self.active = True


def _replay_signatures(
    revision: AdmittedRevision,
) -> dict[str, tuple[int, int, int, int, int, int]] | None:
    # Use the signatures bound to admission, including ctime. Rehashing equal
    # bytes could miss a file that was changed and restored during the replay.
    directories = {path.rpartition("/")[0] for path in revision._files}
    directories.add("")
    if revision._signatures.keys() != revision._files.keys():
        return None
    with _root_fd(revision._root) as fd:
        if not _unchanged(fd, revision):
            return None
        signatures = {}
        for directory in directories:
            with _relative_directory(fd, directory) as dir_fd:
                signatures[directory] = _signature(os.fstat(dir_fd))
        return signatures


def replay_verification_covers(revisions: Iterable[AdmittedRevision]) -> bool:
    batch = _REPLAY_VERIFICATION.get()
    return (
        batch is not None
        and batch.active
        and batch.checked_on == _local_date()
        and not _full_verification()
        and all(item in batch.revisions for item in revisions)
    )


@contextmanager
def replay_verification(revisions: Iterable[AdmittedRevision]) -> Iterator[None]:
    """Check exact pins at replay boundaries before the caller can publish results.

    Providers must keep using verified reads and the caller must keep the revisions
    immutable. A failed replay leaves the previous context in place.
    """
    if _full_verification():
        yield
        return
    checked_on = _local_date()
    admitted = {}
    for revision in dict.fromkeys(revisions):
        if revision._verified_on == checked_on:
            try:
                signatures = _replay_signatures(revision)
            except OSError:
                signatures = None
            if signatures is not None:
                admitted[revision] = signatures
    batch = _ReplayVerification(checked_on, admitted)
    token = _REPLAY_VERIFICATION.set(batch)
    try:
        yield
    finally:
        batch.active = False
        _REPLAY_VERIFICATION.reset(token)
    for revision, signatures in admitted.items():
        try:
            unchanged = _replay_signatures(revision) == signatures
        except OSError:
            unchanged = False
        if not unchanged:
            raise RevisionVerificationError("pinned revision changed during replay")
