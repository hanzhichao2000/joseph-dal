"""Ownership, once-per-day verification and retirement of DAL-managed cache revisions.

Windows boundary: importing this module works, but every cache lifecycle entry
point opens directories with ``os.O_DIRECTORY`` (and uses ``dir_fd=``), which
Windows does not provide. On Windows these calls fail immediately with
``AttributeError`` (``os.O_DIRECTORY``) before any lock is attempted. The
``ENOTSUP`` guard in ``joseph_dal._locks.flock`` is the Windows branch rejecting
non-regular descriptors; POSIX directory descriptors lock and unlock normally.
Cache mutation therefore remains POSIX-only until a separate Windows port
replaces directory descriptors.
"""

from __future__ import annotations

import errno
import hashlib
import json
import os
import re
import shutil
import stat
import time
import uuid
from collections.abc import Callable, Mapping
from datetime import date
from pathlib import Path

from joseph_api import RevisionRecord

from joseph_dal._locks import LOCK_EX, LOCK_NB, LOCK_UN, flock
from joseph_dal.exceptions import DalHostError, RevisionVerificationError
from joseph_dal.publish import _publish_no_replace
from joseph_dal.verify import FileIdentity, admit_receipt_file

_MARKER = ".dal-managed.json"
_RECEIPT_PROOF = ".dal-receipt-proof"
_ACCESS = ".dal-access"
_ACCESS_MAGIC = b"joseph-dal-access-v1\n"
_VERIFIED = ".dal-verified"
_VERIFIED_MAGIC = b"joseph-dal-verified-v1\n"
_PROTECTED = ".dal-protected"
_PROTECTED_MAGIC = b"joseph-dal-protected-v1\n"
_VERIFIED_VERSION = 1
_VERIFIED_LIMIT = 32 * 1024 * 1024
_protected: set[tuple[int, int]] = set()
_MAX_AGE = 30 * 24 * 60 * 60
_MAX_BYTES = 128 * 1000**3
_LifecycleState = tuple[int, int, tuple[tuple[str, int, int, int, int], ...], bool]


def record_access(
    root: Path,
    expected_root: tuple[int, int],
    receipt: str,
    record: RevisionRecord,
    *,
    now: float | None = None,
) -> bool:
    """Record admission on a managed entry, without modifying its receipt.

    The directory lock coordinates updates with lifecycle retirement in other processes.
    Unmanaged entries remain untouched.
    """
    fd = os.open(root, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW)
    try:
        flock(fd, LOCK_EX)
        info = os.fstat(fd)
        identity = (info.st_dev, info.st_ino)
        marker = _read_marker(fd)
        if identity != expected_root:
            raise DalHostError("cache revision changed before recording access")
        if marker != _owner(fd, receipt, record):
            return False
        try:
            access_fd = os.open(
                _ACCESS, os.O_RDWR | os.O_CREAT | os.O_EXCL | os.O_NOFOLLOW, 0o600, dir_fd=fd
            )
            created = True
        except FileExistsError:
            access_fd = os.open(_ACCESS, os.O_RDWR | os.O_NOFOLLOW | os.O_NONBLOCK, dir_fd=fd)
            created = False
        access_stat = None
        try:
            access_stat = os.fstat(access_fd)
            if not stat.S_ISREG(access_stat.st_mode) or access_stat.st_nlink != 1:
                raise DalHostError("invalid cache access marker")
            if created:
                if os.write(access_fd, _ACCESS_MAGIC) != len(_ACCESS_MAGIC):
                    raise OSError("short cache access marker write")
            elif os.read(access_fd, len(_ACCESS_MAGIC) + 1) != _ACCESS_MAGIC:
                raise DalHostError("unrecognized cache access marker")
            timestamp = time.time() if now is None else now
            timestamp_ns = int(timestamp * 1_000_000_000)
            if not created:
                timestamp_ns = max(access_stat.st_mtime_ns, timestamp_ns)
            os.utime(access_fd, ns=(timestamp_ns, timestamp_ns))
            if created:
                os.fsync(access_fd)
                os.fsync(fd)
        except BaseException:
            if created and access_stat is not None:
                try:
                    current = os.stat(_ACCESS, dir_fd=fd, follow_symlinks=False)
                    if (current.st_dev, current.st_ino) == (access_stat.st_dev, access_stat.st_ino):
                        os.unlink(_ACCESS, dir_fd=fd)
                except OSError:
                    pass
            raise
        finally:
            os.close(access_fd)
        current = root.stat(follow_symlinks=False)
        if (current.st_dev, current.st_ino) != identity:
            raise DalHostError("cache revision changed while recording access")
        _protected.add(identity)
        return True
    finally:
        os.close(fd)


def _verified_state(fd: int) -> tuple[os.stat_result, bytes] | None:
    """Stat and read the entry's verification record; `None` when the entry has none."""
    from joseph_dal.verify import _bounded_regular_read

    try:
        verified_fd = os.open(_VERIFIED, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK, dir_fd=fd)
    except FileNotFoundError:
        return None
    try:
        info = os.fstat(verified_fd)
    except BaseException:
        os.close(verified_fd)
        raise
    # The bounded read takes ownership of the descriptor.
    return info, _bounded_regular_read(verified_fd, _VERIFIED_LIMIT)


def _verification_record(data: bytes) -> dict[str, object] | None:
    """Parse the payload that follows the magic of a verification record.

    `None` means the entry carries no verification evidence: its record is damaged
    or was not written in this format. Either way it is verified in full.
    """
    if not data.startswith(_VERIFIED_MAGIC):
        return None
    from joseph_dal.verify import _object

    try:
        value = json.loads(data[len(_VERIFIED_MAGIC) :], object_pairs_hook=_object)
    except (ValueError, UnicodeError):
        return None
    return value if isinstance(value, dict) else None


def verified_identities(
    fd: int, receipt: str, record: RevisionRecord, digest: str, day: date
) -> dict[str, FileIdentity] | None:
    """Return each listed file's identity as recorded by the full verification of `day`.

    `digest` is the SHA-256 of the exact receipt bytes that were verified. The
    result is `None`, never partial, unless the entry is managed and its record is
    intact and names this receipt, this local calendar date and exactly the files
    the receipt lists.
    """
    try:
        if _read_marker(fd) != _owner(fd, receipt, record):
            return None
        verified = _verified_state(fd)
        if verified is None:
            return None
        value = _verification_record(verified[1])
        if (
            value is None
            or set(value) != {"version", "receipt", "day", "files"}
            or type(value["version"]) is not int
            or value["version"] != _VERIFIED_VERSION
            or value["receipt"] != digest
            or value["day"] != day.isoformat()
            or not isinstance(value["files"], list)
        ):
            return None
        identities: dict[str, FileIdentity] = {}
        for row in value["files"]:
            if (
                not isinstance(row, list)
                or len(row) != 6
                or not isinstance(row[0], str)
                or any(type(item) is not int for item in row[1:])
            ):
                return None
            if row[0] in identities:
                return None
            identities[row[0]] = (row[1], row[2], row[3], row[4], row[5])
        if set(identities) != {entry.path for entry in record.files}:
            return None
        return identities
    except (OSError, ValueError, TypeError, UnicodeError):
        return None


def record_verification(
    fd: int,
    receipt: str,
    record: RevisionRecord,
    digest: str,
    identities: Mapping[str, FileIdentity],
    day: date,
) -> bool:
    """Record one successful full verification in a managed entry.

    The caller holds `fd` on the entry it has just verified in full and does not
    hold the entry lock through it. The record is a file of its own: the last
    access marker keeps its bytes, and a host that does not know the record still
    reads the entry and treats the file as content it must preserve. Writing is an
    optimization, so an unmanaged entry, an existing file this format did not
    write, a busy entry lock or any write failure returns `False` and the entry
    keeps verifying in full.
    """
    if any(entry.path not in identities for entry in record.files):
        return False
    payload = {
        "version": _VERIFIED_VERSION,
        "receipt": digest,
        "day": day.isoformat(),
        "files": [[entry.path, *identities[entry.path]] for entry in record.files],
    }
    data = _VERIFIED_MAGIC + json.dumps(payload, sort_keys=True, separators=(",", ":")).encode()
    if len(data) > _VERIFIED_LIMIT:
        return False
    try:
        flock(fd, LOCK_EX | LOCK_NB)
    except OSError:
        return False
    try:
        if _read_marker(fd) != _owner(fd, receipt, record):
            return False
        existing = _verified_state(fd)
        if existing is not None and not existing[1].startswith(_VERIFIED_MAGIC):
            return False
        temporary = f".dal-managed-{uuid.uuid4().hex}.tmp"
        temporary_fd = os.open(
            temporary, os.O_WRONLY | os.O_CREAT | os.O_EXCL | os.O_NOFOLLOW, 0o600, dir_fd=fd
        )
        try:
            with os.fdopen(temporary_fd, "wb") as stream:
                stream.write(data)
                stream.flush()
                os.fsync(stream.fileno())
            os.replace(temporary, _VERIFIED, src_dir_fd=fd, dst_dir_fd=fd)
        finally:
            try:
                os.unlink(temporary, dir_fd=fd)
            except FileNotFoundError:
                pass
        os.fsync(fd)
        return True
    except (OSError, ValueError):
        return False
    finally:
        flock(fd, LOCK_UN)


def _lifecycle_state(
    root: Path, fd: int, receipt: str, owner: dict[str, object]
) -> _LifecycleState | None:
    """Measure indexed files without reading payload bytes; reject unknown content."""
    try:
        marker = _read_marker(fd)
        info = os.fstat(fd)
        if marker != {**owner, "device": info.st_dev, "inode": info.st_ino}:
            return None
        from joseph_dal.verify import _bounded_regular_read, _object, _open_entry, _validate_record

        raw = _bounded_regular_read(_open_entry(fd, receipt), 8 * 1024 * 1024)
        json.loads(raw, object_pairs_hook=_object)
        record = RevisionRecord.model_validate_json(raw, strict=True)
        _validate_record(record)
        if (record.source, record.schema_version, record.capability_id) != (
            owner["source"],
            owner["schema"],
            owner["capability"],
        ):
            return None
        permitted = {
            receipt,
            _MARKER,
            _RECEIPT_PROOF,
            _ACCESS,
            _VERIFIED,
            _PROTECTED,
            *(entry.path for entry in record.files),
        }
        directories = {
            str(parent) for name in permitted for parent in Path(name).parents if str(parent) != "."
        }
        signatures = []
        total = 0
        removable = True
        for parent, dirs, files in os.walk(root, followlinks=False):
            directory = Path(parent)
            if any(
                (directory / name).is_symlink()
                or (directory / name).relative_to(root).as_posix() not in directories
                for name in dirs
            ):
                removable = False
            for name in files:
                path = directory / name
                relative = path.relative_to(root).as_posix()
                info = path.stat(follow_symlinks=False)
                if relative not in permitted or not stat.S_ISREG(info.st_mode):
                    removable = False
                signatures.append(
                    (relative, info.st_ino, info.st_size, info.st_mtime_ns, info.st_ctime_ns)
                )
                total += info.st_size
        access = root / _ACCESS
        if access.exists() and _bounded_regular_read(_open_entry(fd, _ACCESS), 64) != _ACCESS_MAGIC:
            removable = False
        verified = root / _VERIFIED
        if verified.exists() and not _bounded_regular_read(
            _open_entry(fd, _VERIFIED), _VERIFIED_LIMIT
        ).startswith(_VERIFIED_MAGIC):
            removable = False
        last = (
            access.stat(follow_symlinks=False).st_mtime_ns
            if access.exists()
            else (root / receipt).stat().st_mtime_ns
        )
        return last, total, tuple(sorted(signatures)), removable
    except (OSError, ValueError, TypeError, RevisionVerificationError):
        return None


def _candidate_state(
    fd: int, receipt: str, owner: dict[str, object]
) -> tuple[int, int, bytes, tuple[int, int, int, int]] | None:
    """Read verified receipt metadata without enumerating the payload tree."""
    try:
        from joseph_dal.verify import _bounded_regular_read, _object, _open_entry, _validate_record

        info = os.fstat(fd)
        if _read_marker(fd) != {**owner, "device": info.st_dev, "inode": info.st_ino}:
            return None
        receipt_fd = _open_entry(fd, receipt)
        receipt_info = os.fstat(receipt_fd)
        raw = _bounded_regular_read(receipt_fd, 8 * 1024 * 1024)
        json.loads(raw, object_pairs_hook=_object)
        record = RevisionRecord.model_validate_json(raw, strict=True)
        _validate_record(record)
        if (record.source, record.schema_version, record.capability_id) != (
            owner["source"],
            owner["schema"],
            owner["capability"],
        ):
            return None
        proof_fd = _open_entry(fd, _RECEIPT_PROOF)
        proof_info = os.fstat(proof_fd)
        proof = _bounded_regular_read(proof_fd, 128)
        digest = hashlib.sha256(raw).digest()
        if proof_info.st_nlink != 1 or proof != b"v1 " + digest.hex().encode() + b"\n":
            return None
        marker_info = os.stat(_MARKER, dir_fd=fd, follow_symlinks=False)
        total = (
            receipt_info.st_size
            + marker_info.st_size
            + proof_info.st_size
            + sum(f.size for f in record.files)
        )
        try:
            access_fd = _open_entry(fd, _ACCESS)
        except FileNotFoundError:
            last = receipt_info.st_mtime_ns
            access_signature = (0, 0, 0, 0)
        else:
            access_info = os.fstat(access_fd)
            if _bounded_regular_read(access_fd, 64) != _ACCESS_MAGIC:
                return None
            last = access_info.st_mtime_ns
            total += access_info.st_size
            access_signature = (
                access_info.st_ino,
                access_info.st_size,
                access_info.st_mtime_ns,
                access_info.st_ctime_ns,
            )
        try:
            verified_fd = _open_entry(fd, _VERIFIED)
        except FileNotFoundError:
            pass
        else:
            try:
                total += os.fstat(verified_fd).st_size
            finally:
                os.close(verified_fd)
        return last, total, digest, access_signature
    except (OSError, ValueError, TypeError, RevisionVerificationError):
        return None


def maintain_cache_root(
    cache_root: Path, *, clock: Callable[[], float] = time.time, limit: int = _MAX_BYTES
) -> bool:
    """Maintain registered entries across a cache root at an explicit boundary.

    Only immediate provider-hash namespaces and their immediate, managed children
    are considered. The cache-root directory lock serializes concurrent sweeps;
    entry locks and identity checks coordinate each retirement with admissions.
    """
    from joseph_dal.verify import _bounded_regular_read, _object, _safe_path

    if limit < 0:
        raise ValueError("cache limit must be nonnegative")
    try:
        root_fd = os.open(cache_root, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW)
    except FileNotFoundError:
        return False
    try:
        flock(root_fd, LOCK_EX)
        root_info = os.fstat(root_fd)
        root_identity = (root_info.st_dev, root_info.st_ino)
        entries = []
        with os.scandir(root_fd) as namespaces:
            for namespace_entry in namespaces:
                if re.fullmatch(r"provider-[0-9a-f]{64}", namespace_entry.name) is None:
                    continue
                try:
                    namespace_fd = os.open(
                        namespace_entry.name,
                        os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW,
                        dir_fd=root_fd,
                    )
                except OSError:
                    continue
                try:
                    namespace_info = os.fstat(namespace_fd)
                    namespace_identity = (namespace_info.st_dev, namespace_info.st_ino)
                    with os.scandir(namespace_fd) as children:
                        for child_entry in children:
                            if child_entry.name.startswith("."):
                                continue
                            try:
                                fd = os.open(
                                    child_entry.name,
                                    os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW,
                                    dir_fd=namespace_fd,
                                )
                            except OSError:
                                continue
                            try:
                                info = os.fstat(fd)
                                identity = (info.st_dev, info.st_ino)
                                if _marker_matches(fd, _PROTECTED_MAGIC, _PROTECTED):
                                    continue
                                marker_fd = os.open(
                                    _MARKER, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK, dir_fd=fd
                                )
                                raw = _bounded_regular_read(marker_fd, 4096)
                                marker = json.loads(raw, object_pairs_hook=_object)
                                if (
                                    not isinstance(marker, dict)
                                    or set(marker)
                                    != {
                                        "version",
                                        "device",
                                        "inode",
                                        "receipt",
                                        "source",
                                        "schema",
                                        "capability",
                                    }
                                    or type(marker["version"]) is not int
                                    or marker["version"] != 1
                                    or type(marker["device"]) is not int
                                    or type(marker["inode"]) is not int
                                    or (marker["device"], marker["inode"]) != identity
                                    or any(
                                        not isinstance(marker[key], str) or not marker[key]
                                        for key in ("receipt", "source", "schema", "capability")
                                    )
                                    or not _safe_path(marker["receipt"])
                                ):
                                    continue
                                receipt = marker["receipt"]
                                owner = {
                                    key: value
                                    for key, value in marker.items()
                                    if key not in ("device", "inode")
                                }
                                state = _candidate_state(fd, receipt, owner)
                                if state is not None:
                                    entries.append(
                                        (
                                            state[0],
                                            namespace_entry.name,
                                            child_entry.name,
                                            namespace_identity,
                                            identity,
                                            receipt,
                                            owner,
                                            state,
                                        )
                                    )
                            except (OSError, ValueError, TypeError, RevisionVerificationError):
                                continue
                            finally:
                                os.close(fd)
                finally:
                    os.close(namespace_fd)
        total = sum(entry[7][1] for entry in entries)
        now_ns = int(clock() * 1_000_000_000)
        removed = False
        for last, namespace, child, namespace_identity, identity, receipt, owner, state in sorted(
            entries, key=lambda entry: (entry[0], entry[1], entry[2])
        ):
            if identity in _protected or (
                last >= now_ns - _MAX_AGE * 1_000_000_000 and total <= limit
            ):
                continue
            try:
                current_root = cache_root.stat(follow_symlinks=False)
            except OSError:
                break
            if (current_root.st_dev, current_root.st_ino) != root_identity:
                break
            try:
                current_namespace = os.stat(namespace, dir_fd=root_fd, follow_symlinks=False)
            except OSError:
                continue
            if (current_namespace.st_dev, current_namespace.st_ino) != namespace_identity:
                continue
            anchored = Path(f"/proc/self/fd/{root_fd}") / namespace / child

            def anchor_unchanged(
                namespace_name: str = namespace,
                namespace_expected: tuple[int, int] = namespace_identity,
            ) -> bool:
                try:
                    root_stat = cache_root.stat(follow_symlinks=False)
                    namespace_stat = os.stat(namespace_name, dir_fd=root_fd, follow_symlinks=False)
                    return (root_stat.st_dev, root_stat.st_ino) == root_identity and (
                        namespace_stat.st_dev,
                        namespace_stat.st_ino,
                    ) == namespace_expected
                except OSError:
                    return False

            if _retire_lifecycle(
                anchored,
                receipt,
                owner,
                identity,
                state,
                expected_parent=namespace_identity,
                anchor_unchanged=anchor_unchanged,
            ):
                total -= state[1]
                removed = True
        return removed
    finally:
        os.close(root_fd)


def _retire_lifecycle(
    root: Path,
    receipt: str,
    owner: dict[str, object],
    identity: tuple[int, int],
    state: tuple[int, int, bytes, tuple[int, int, int, int]],
    *,
    expected_parent: tuple[int, int] | None = None,
    anchor_unchanged: Callable[[], bool] | None = None,
) -> bool:
    parent_fd = -1
    try:
        parent_fd = os.open(root.parent, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW)
        fd = os.open(root.name, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW, dir_fd=parent_fd)
    except OSError:
        if parent_fd >= 0:
            os.close(parent_fd)
        return False
    try:
        parent_info = os.fstat(parent_fd)
        if (
            expected_parent is not None
            and (parent_info.st_dev, parent_info.st_ino) != expected_parent
        ):
            return False
        flock(fd, LOCK_EX)
        anchored = Path(f"/proc/self/fd/{parent_fd}") / root.name
        info = os.fstat(fd)
        if (
            (info.st_dev, info.st_ino) != identity
            or identity in _protected
            or _marker_matches(fd, _PROTECTED_MAGIC, _PROTECTED)
            or (anchor_unchanged is not None and not anchor_unchanged())
            or _candidate_state(fd, receipt, owner) != state
        ):
            return False
        lifecycle = _lifecycle_state(anchored, fd, receipt, owner)
        if lifecycle is None or not lifecycle[3]:
            return False
        # Only delete a revision whose current payload still verifies.
        admit_receipt_file(anchored, receipt)
        if _candidate_state(fd, receipt, owner) != state:
            return False
        return _quarantine_remove(
            root,
            parent_fd,
            fd,
            lambda path: (
                (anchor_unchanged is None or anchor_unchanged())
                and _candidate_state(fd, receipt, owner) == state
                and _lifecycle_state(path, fd, receipt, owner) == lifecycle
            ),
        )
    except (OSError, RevisionVerificationError):
        return False
    finally:
        os.close(fd)
        os.close(parent_fd)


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


def _marker_matches(fd: int, data: bytes, name: str = _MARKER) -> bool:
    try:
        marker_fd = os.open(name, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK, dir_fd=fd)
        with os.fdopen(marker_fd, "rb") as stream:
            info = os.fstat(stream.fileno())
            return (
                stat.S_ISREG(info.st_mode)
                and info.st_nlink == 1
                and stream.read(len(data) + 1) == data
            )
    except OSError:
        return False


def _install_marker(fd: int, name: str, data: bytes, label: str) -> None:
    if _marker_matches(fd, data, name):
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
            os.link(temporary, name, src_dir_fd=fd, dst_dir_fd=fd, follow_symlinks=False)
        except FileExistsError as exc:
            if not _marker_matches(fd, data, name):
                raise DalHostError(f"unrecognized cache {label} marker") from exc
        else:
            os.fsync(fd)
    finally:
        os.unlink(temporary, dir_fd=fd)


def mark_managed(
    root: Path,
    receipt_name: str,
    record: RevisionRecord,
    expected_root: tuple[int, int],
    expected_receipt: os.stat_result | None = None,
) -> None:
    """Mark a revision only after the caller verified its publication."""
    from joseph_dal.verify import (
        _bounded_regular_read,
        _object,
        _open_entry,
        _signature,
        _validate_record,
    )

    fd = os.open(root, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW)
    try:
        flock(fd, LOCK_EX)
        value = _owner(fd, receipt_name, record)
        if (value["device"], value["inode"]) != expected_root:
            raise DalHostError("cache revision changed before marking ownership")
        receipt_fd = _open_entry(fd, receipt_name)
        receipt_stat = os.fstat(receipt_fd)
        if expected_receipt is not None and _signature(receipt_stat) != _signature(
            expected_receipt
        ):
            os.close(receipt_fd)
            raise DalHostError("cache receipt changed before marking ownership")
        raw = _bounded_regular_read(receipt_fd, 8 * 1024 * 1024)
        json.loads(raw, object_pairs_hook=_object)
        if RevisionRecord.model_validate_json(raw, strict=True) != record:
            raise DalHostError("cache receipt changed before marking ownership")
        _validate_record(record)
        data = json.dumps(value, sort_keys=True, separators=(",", ":")).encode()
        _install_marker(fd, _MARKER, data, "ownership")
        proof = b"v1 " + hashlib.sha256(raw).hexdigest().encode() + b"\n"
        _install_marker(fd, _RECEIPT_PROOF, proof, "receipt proof")
        current = root.stat(follow_symlinks=False)
        if (current.st_dev, current.st_ino) != (value["device"], value["inode"]):
            raise DalHostError("cache revision changed while marking ownership")
    finally:
        os.close(fd)


def protect_revision(root: Path, receipt_name: str = "receipt.json") -> None:
    """Install a durable, cross-process protection marker beside a verified receipt."""
    fd = os.open(root, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW)
    try:
        flock(fd, LOCK_EX)
        receipt_fd = os.open(receipt_name, os.O_RDONLY | os.O_NOFOLLOW, dir_fd=fd)
        try:
            if not stat.S_ISREG(os.fstat(receipt_fd).st_mode):
                raise DalHostError("protection target receipt is not a regular file")
        finally:
            os.close(receipt_fd)
        _install_marker(fd, _PROTECTED, _PROTECTED_MAGIC, "protection")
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
            flock(fd, LOCK_EX)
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
    return _quarantine_remove(
        root,
        parent_fd,
        fd,
        lambda path: _read_marker(fd) == marker and _definitely_corrupt(path, receipt),
    )


def _quarantine_remove(
    root: Path, parent_fd: int, fd: int, recheck: Callable[[Path], bool]
) -> bool:
    """Move the anchored entry and recheck its identity and caller's deletion predicate."""
    anchored = Path(f"/proc/self/fd/{parent_fd}") / root.name
    info = os.fstat(fd)
    if not recheck(anchored):
        return False
    name = f".dal-retire-{uuid.uuid4().hex}"
    os.mkdir(name, 0o700, dir_fd=parent_fd)
    quarantine_fd = os.open(name, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW, dir_fd=parent_fd)
    quarantine = root.parent / name
    moved = Path(f"/proc/self/fd/{quarantine_fd}") / "revision"
    try:
        _publish_no_replace(anchored, moved)
        moved_stat = moved.stat(follow_symlinks=False)
        same = (moved_stat.st_dev, moved_stat.st_ino) == (info.st_dev, info.st_ino)
        if not same or not recheck(moved):
            try:
                _publish_no_replace(moved, anchored)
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
