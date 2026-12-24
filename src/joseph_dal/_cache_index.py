"""Process-local, disposable lookup of verified cache coverage."""

from __future__ import annotations

import ctypes
import hashlib
import os
import re
import struct
from collections import defaultdict
from collections.abc import Callable, Iterable
from pathlib import Path
from threading import Lock

from joseph_dal.coverage import CoverageCell


class CacheIndex:
    """Index one provider registration, configuration, capability and namespace."""

    def __init__(self, root: Path, receipt_name: str) -> None:
        self.root = root
        self.receipt_name = receipt_name
        self.cells: dict[CoverageCell, set[Path]] = defaultdict(set)
        self.signature = ""
        self.fd = -1
        self.lock = Lock()
        self.ready = False
        self.pin_identity: str | None = None
        self.entries_read = 0
        self.watches: dict[int, Path] = {}
        self.receipts: dict[Path, int] = {}
        self.roots: set[Path] = set()
        self.root_cells: dict[Path, frozenset[CoverageCell]] = {}

    def __del__(self) -> None:
        if self.fd >= 0:
            os.close(self.fd)

    def _watch(self, path: Path) -> None:
        if self.fd < 0:
            return
        libc = ctypes.CDLL(None, use_errno=True)
        # Directory and receipt events, including moves, deletions and in-place writes.
        watch = libc.inotify_add_watch(self.fd, os.fsencode(path), 0x00000FCE | 0x04000000)
        if watch < 0:
            os.close(self.fd)
            self.fd = -1
        else:
            self.watches[watch] = path

    def _events(self) -> list[tuple[Path | None, int, str]] | None:
        if self.fd < 0:
            return None
        try:
            data = os.read(self.fd, 1024 * 1024)
        except BlockingIOError:
            return []
        except OSError:
            return None
        result = []
        offset = 0
        while offset < len(data):
            watch, mask, _, length = struct.unpack_from("iIII", data, offset)
            offset += 16
            name = os.fsdecode(data[offset : offset + length].split(b"\0", 1)[0])
            offset += length
            path = self.watches.get(watch)
            # These host metadata updates do not alter the verified coverage receipt.
            if path in self.roots and (
                name in (".dal-access", ".dal-receipt-proof", ".dal-verified", ".dal-protected")
                or re.fullmatch(r"\.dal-managed-[0-9a-f]{32}\.tmp", name) is not None
            ):
                continue
            result.append((path, mask, name))
        return result

    def _changed(self) -> bool:
        events = self._events()
        return events is None or bool(events)

    def register(
        self,
        root: Path,
        cells: frozenset[CoverageCell],
        receipt_stat: os.stat_result,
        expected_root: tuple[int, int] | None = None,
    ) -> None:
        """Register a verified publication or invalidate on ambiguous notifications."""
        with self.lock:
            if not self.ready:
                self.ready = False
                return
            events = self._events()
            if events is None:
                self.ready = False
                return
            relevant = [
                event
                for event in events
                if not (
                    event[0] == self.root
                    and event[2].startswith(".")
                    and event[1] in (0x40000100, 0x40000200)
                )
            ]
            if root in self.roots:
                try:
                    root_stat = root.stat(follow_symlinks=False)
                except OSError:
                    self.ready = False
                    return
                if (
                    relevant
                    or self.receipts.get(root / self.receipt_name) != receipt_stat.st_mtime_ns
                    or self.root_cells.get(root) != cells
                    or (
                        expected_root is not None
                        and (root_stat.st_dev, root_stat.st_ino) != expected_root
                    )
                ):
                    self.ready = False
                return
            if not relevant or any(
                path != self.root or name != root.name or mask & ~0x40000180
                for path, mask, name in relevant
            ):
                self.ready = False
                return
            self._watch(root)
            parent = root
            for part in Path(self.receipt_name).parts[:-1]:
                parent = parent / part
                self._watch(parent)
            try:
                after = (root / self.receipt_name).stat()
                root_stat = root.stat(follow_symlinks=False)
            except OSError:
                self.ready = False
                return
            if (
                self.fd < 0
                or (
                    after.st_dev,
                    after.st_ino,
                    after.st_mtime_ns,
                    after.st_ctime_ns,
                    after.st_size,
                )
                != (
                    receipt_stat.st_dev,
                    receipt_stat.st_ino,
                    receipt_stat.st_mtime_ns,
                    receipt_stat.st_ctime_ns,
                    receipt_stat.st_size,
                )
                or (
                    expected_root is not None
                    and (root_stat.st_dev, root_stat.st_ino) != expected_root
                )
            ):
                self.ready = False
                return
            self.roots.add(root)
            self.root_cells[root] = cells
            self.receipts[root / self.receipt_name] = after.st_mtime_ns
            self.signature = hashlib.sha256(
                repr(sorted((str(p), m) for p, m in self.receipts.items())).encode()
            ).hexdigest()
            for cell in cells:
                self.cells[cell].add(root)

    def unchanged(self) -> bool:
        """Check for concurrent changes before accepting the selected snapshot."""
        with self.lock:
            if not self.ready:
                return False
            if self._changed():
                self.ready = False
                return False
            return True

    def lookup(
        self,
        demand: Iterable[CoverageCell],
        load: Callable[[Path], frozenset[CoverageCell] | None],
        pin_identity: str | None = None,
    ) -> list[Path]:
        with self.lock:
            self.entries_read = 0
            if self.pin_identity != pin_identity:
                self.ready = False
                self.pin_identity = pin_identity
            if not self.ready or self._changed():
                self._rebuild(load)
            roots: set[Path] = set()
            for cell in demand:
                roots.update(self.cells.get(cell, ()))
            return sorted(roots)

    def _rebuild(self, load: Callable[[Path], frozenset[CoverageCell] | None]) -> None:
        # Install watches before reading; any concurrent change invalidates the build.
        for _ in range(3):
            if self.fd >= 0:
                os.close(self.fd)
            try:
                libc = ctypes.CDLL(None, use_errno=True)
                self.fd = libc.inotify_init1(os.O_NONBLOCK | os.O_CLOEXEC)
            except (AttributeError, OSError):
                self.fd = -1
            self.cells = defaultdict(set)
            self.watches = {}
            self.roots = set()
            self.root_cells = {}
            self.receipts = {}
            signatures: list[tuple[str, int]] = []
            if self.root.exists():
                self._watch(self.root)
                for root in sorted(self.root.iterdir()):
                    self.entries_read += 1
                    if root.is_symlink() or not root.is_dir() or root.name.startswith("."):
                        continue
                    receipt = root / self.receipt_name
                    self.roots.add(root)
                    parent = root
                    self._watch(parent)
                    for part in Path(self.receipt_name).parts[:-1]:
                        parent = parent / part
                        if parent.is_dir() and not parent.is_symlink():
                            self._watch(parent)
                        else:
                            break
                    try:
                        signatures.append((str(receipt), receipt.stat().st_mtime_ns))
                    except OSError:
                        signatures.append((str(receipt), -1))
                    try:
                        before = root.stat(follow_symlinks=False)
                    except OSError:
                        continue
                    cells = load(root)
                    try:
                        after = root.stat(follow_symlinks=False)
                    except OSError:
                        continue
                    if cells:
                        if (before.st_dev, before.st_ino) != (after.st_dev, after.st_ino):
                            continue
                        self.root_cells[root] = cells
                        for cell in cells:
                            self.cells[cell].add(root)
            else:
                self.ready = False
                return
            self.signature = hashlib.sha256(repr(sorted(signatures)).encode()).hexdigest()
            self.receipts = {Path(path): mtime for path, mtime in signatures}
            # Without notifications, discard this snapshot after the current lookup.
            if self.fd < 0:
                self.ready = False
                return
            # The caller checks queued events after candidate overlap validation.
            self.ready = True
            return
