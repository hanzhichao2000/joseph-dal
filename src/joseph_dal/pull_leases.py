"""Cross-process admission and atomic default-reference changes.

All participating entry points must use the same trusted coordination root and
canonical resource identities. The caller establishes compatibility, resolves
aliases, and performs all policy, pending-request and parent-version checks.
"""

from __future__ import annotations

import hashlib
import json
import os
import tempfile
from collections.abc import Callable, Iterator
from contextlib import ExitStack, contextmanager
from pathlib import Path
from threading import local
from typing import Any

from joseph_dal._locks import LOCK_EX, LOCK_NB, LOCK_UN, flock, sync_directory


class LeaseError(RuntimeError):
    """Admission or activation could not safely proceed."""


class _Holder(local):
    root: Path | None = None
    pid: int | None = None


_held = _Holder()


def _root(root: Path) -> Path:
    return root.resolve()


@contextmanager
def lease(
    root: Path,
    accounts: list[str],
    targets: list[str],
    compatible: bool,
    recheck: Callable[[], None],
) -> Iterator[None]:
    """Acquire nonblocking exclusive leases before rechecking and doing any work.

    Identities must already denote real canonical principals and target leaves.
    Every entry point must participate; ``compatible`` is a caller assertion,
    not proof that a legacy entry point uses this protocol.
    """
    if not compatible:
        raise LeaseError("an entry point cannot enforce the shared lease protocol")
    if any(not isinstance(item, str) or not item for item in accounts + targets):
        raise ValueError("resource identities must be nonempty strings")
    root = _root(root)
    if _held.root is not None:
        raise LeaseError("nested leases are not supported")
    lock_dir = root / "locks"
    lock_dir.mkdir(parents=True, exist_ok=True)
    # The common gate also protects the active reference, including operations
    # with disjoint resource sets and a switch racing a new entry point.
    keys = {"gate"}
    keys.update("account:" + item for item in accounts)
    keys.update("target:" + item for item in targets)
    with ExitStack() as stack:
        for key in sorted(keys):
            name = hashlib.sha256(key.encode("utf-8")).hexdigest() + ".lock"
            stream = stack.enter_context((lock_dir / name).open("a+b"))
            try:
                flock(stream, LOCK_EX | LOCK_NB)
            except BlockingIOError as exc:
                raise LeaseError("resource lease is already held") from exc
            stack.callback(flock, stream, LOCK_UN)
        _held.root = root
        _held.pid = os.getpid()
        try:
            recheck()
            yield
        finally:
            _held.root = None
            _held.pid = None


def active(root: Path) -> dict[str, Any] | None:
    """Read the complete atomically published activation record, if present."""
    try:
        raw = (_root(root) / "active.json").read_text(encoding="utf-8")
    except FileNotFoundError:
        return None
    except UnicodeError as exc:
        raise LeaseError("invalid activation record") from exc
    try:
        state = json.loads(raw)
    except (ValueError, UnicodeError) as exc:
        raise LeaseError("invalid activation record") from exc
    if (
        not isinstance(state, dict)
        or set(state) != {"generation", "current", "previous"}
        or type(state["generation"]) is not int
        or state["generation"] < 1
        or not isinstance(state["current"], dict)
        or not (state["previous"] is None or isinstance(state["previous"], dict))
    ):
        raise LeaseError("invalid activation record")
    return state


def switch(root: Path, candidate: dict[str, Any] | None, expected: dict[str, Any] | None) -> None:
    """Atomically switch or roll back, comparing the entire expected record.

    Must run within a lease for this root. None selects the previous reference;
    rolling back swaps references and always creates a fresh generation.
    """
    root = _root(root)
    if _held.root != root or _held.pid != os.getpid():
        raise LeaseError("switch requires a caller-held lease")
    old = active(root)
    if old != expected:
        raise LeaseError("activation record changed; replan before switching")
    previous = None if old is None else old["current"]
    if candidate is None:
        if old is None or old["previous"] is None:
            raise LeaseError("no previous reference to restore")
        candidate = old["previous"]
    if not isinstance(candidate, dict):
        raise TypeError("candidate must be a dictionary")
    state = {
        "generation": 1 if old is None else old["generation"] + 1,
        "current": candidate,
        "previous": previous,
    }
    # Serialization happens before opening the temporary file or touching the
    # current reference; non-JSON values therefore cannot damage old state.
    payload = json.dumps(state, ensure_ascii=False, allow_nan=False, sort_keys=True) + "\n"
    fd, name = tempfile.mkstemp(prefix=".active-", dir=root)
    try:
        with os.fdopen(fd, "w", encoding="utf-8") as stream:
            stream.write(payload)
            stream.flush()
            os.fsync(stream.fileno())
        os.replace(name, root / "active.json")
        sync_directory(root)
    finally:
        try:
            os.unlink(name)
        except FileNotFoundError:
            pass
