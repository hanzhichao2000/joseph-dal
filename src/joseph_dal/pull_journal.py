"""Durable per-principal pull receipts; the caller must hold cross-process leases.

The filesystem must support durable atomic replacement and fsync. A missing or
ambiguous receipt is never interpreted as permission to repeat a sent request.
"""

from __future__ import annotations

import hashlib
import json
import os
import tempfile
from collections.abc import Callable
from pathlib import Path
from typing import Any

from joseph_dal._locks import sync_directory


def _encode(value: Any) -> bytes:
    return json.dumps(value, sort_keys=True, separators=(",", ":"), allow_nan=False).encode("utf-8")


def _digest(value: Any) -> str:
    return hashlib.sha256(_encode(value)).hexdigest()


def _path(root: Path, account: str) -> Path:
    if not isinstance(account, str) or not account:
        raise ValueError("account must identify a principal")
    return root / (hashlib.sha256(account.encode("utf-8")).hexdigest() + ".json")


def _cost(request: dict[str, Any]) -> int:
    value = request.get("budget_units", 1)
    if type(value) is not int or value < 1:
        raise ValueError("invalid request units")
    return value


def inspect(root: Path, account: str) -> dict[str, Any]:
    """Read and validate the principal's journal without creating files."""
    path = _path(root, account)
    try:
        raw = path.read_bytes()
    except FileNotFoundError:
        return {"version": 1, "spent": 0, "entries": {}}
    try:
        state = json.loads(raw)
        if not isinstance(state, dict) or set(state) != {"version", "spent", "entries"}:
            raise ValueError("invalid journal")
        if state["version"] != 1 or type(state["spent"]) is not int or state["spent"] < 0:
            raise ValueError("invalid journal budget")
        entries = state["entries"]
        if not isinstance(entries, dict):
            raise TypeError("invalid journal entries")
        for key, entry in entries.items():
            if not isinstance(entry, dict) or entry.get("status") not in {
                "sent",
                "sealed",
                "verified",
            }:
                raise ValueError("invalid journal entry")
            fields = (
                {"status", "request"}
                if entry["status"] == "sent"
                else {"status", "request", "result", "result_digest"}
            )
            if set(entry) != fields or not isinstance(entry["request"], dict):
                raise ValueError("invalid journal entry")
            if key != _digest(entry["request"]):
                raise ValueError("invalid request digest")
            if entry["status"] != "sent" and (
                not isinstance(entry["result"], dict)
                or _digest(entry["result"]) != entry["result_digest"]
            ):
                raise ValueError("invalid sealed response")
        if state["spent"] != sum(_cost(e["request"]) for e in entries.values()):
            raise ValueError("invalid journal budget")
        if sum(entry["status"] == "sent" for entry in entries.values()) > 1:
            raise ValueError("multiple unresolved requests")
        _encode(state)
        return state
    except (ValueError, TypeError, KeyError, UnicodeError) as exc:
        raise ValueError("invalid pull journal") from exc


def pending(root: Path, account: str) -> bool:
    """Whether a sent request lacks a durable response."""
    return any(entry["status"] == "sent" for entry in inspect(root, account)["entries"].values())


def _save(root: Path, account: str, state: dict[str, Any]) -> None:
    # Sync the parent even for a newly created journal directory.
    root.mkdir(exist_ok=True)
    sync_directory(root.parent)
    path = _path(root, account)
    fd, name = tempfile.mkstemp(prefix=".pull-journal-", dir=root)
    try:
        with os.fdopen(fd, "wb") as stream:
            stream.write(_encode(state))
            stream.flush()
            os.fsync(stream.fileno())
        os.replace(name, path)
        sync_directory(root)
    finally:
        if os.path.exists(name):
            os.unlink(name)


def execute(
    root: Path,
    account: str,
    request: dict[str, Any],
    limit: int,
    guard: Callable[[], None],
    fetch: Callable[[], dict[str, Any]],
    publish: Callable[[dict[str, Any]], None],
    verify: Callable[[dict[str, Any]], None],
) -> dict[str, Any]:
    """Send at most once, seal the response, publish and verify its readback."""
    if not isinstance(request, dict) or type(limit) is not int or limit < 0:
        raise ValueError("invalid request or budget limit")
    # Snapshot so callbacks cannot change the identity or the sealed response.
    request = json.loads(_encode(request))
    digest = _digest(request)
    state = inspect(root, account)
    entries = state["entries"]
    if any(entry["status"] == "sent" for entry in entries.values()):
        raise RuntimeError("principal has an unresolved request")
    entry = entries.get(digest)
    requests = 0
    if entry is None:
        if state["spent"] + _cost(request) > limit:
            raise RuntimeError("principal request budget exhausted")
        guard()
        entry = {"status": "sent", "request": request}
        entries[digest] = entry
        state["spent"] += _cost(request)
        _save(root, account, state)
        # Guard after persisting intent as well: even a revoked request stays frozen.
        guard()
        result = fetch()
        if not isinstance(result, dict):
            raise ValueError("fetch must return a JSON object")
        result = json.loads(_encode(result))
        entry.update(status="sealed", result=result, result_digest=_digest(result))
        _save(root, account, state)
        requests = 1
    result = entry["result"]
    if entry["status"] == "sealed":
        guard()
        publish(json.loads(_encode(result)))
    guard()
    verify(json.loads(_encode(result)))
    guard()
    if entry["status"] != "verified":
        entry["status"] = "verified"
        _save(root, account, state)
    return {"requests": requests, "digest": digest, "result": result}
