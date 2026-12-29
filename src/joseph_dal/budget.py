"""Durable, shared request reservations for one explicitly authorized ledger.

All executions under an authorization must use the same existing ledger on a
filesystem providing cross-process advisory locks and durable fsync. Creating a
replacement after loss or rollback is unsafe; the caller must protect the ledger
against deletion, replacement and restoring stale backups. The ledger cannot prove
that an uninstrumented transport has been blocked or enforce non-request units.
"""

from __future__ import annotations

import json
import os
from collections.abc import Iterator, Mapping
from contextlib import contextmanager
from dataclasses import dataclass
from datetime import UTC, datetime
from hashlib import sha256
from pathlib import Path
from typing import IO, Any, Literal
from uuid import uuid4

from joseph_dal._locks import LOCK_EX, LOCK_UN, flock, sync_directory
from joseph_dal.coverage import CoverageCell


class BudgetError(ValueError):
    """Authorization, reservation, or durable evidence is insufficient."""


@dataclass(frozen=True)
class Authorization:
    authorization_id: str
    expires_at: datetime
    valid_from: datetime
    scopes: Mapping[str, list[str]]
    total_limit: int
    source_limits: Mapping[str, int]

    def record(self) -> dict[str, Any]:
        if not isinstance(self.authorization_id, str) or not self.authorization_id:
            raise BudgetError("invalid authorization id")
        if not isinstance(self.expires_at, datetime) or self.expires_at.utcoffset() is None:
            raise BudgetError("expiry must be timezone-aware")
        if (
            not isinstance(self.valid_from, datetime)
            or self.valid_from.utcoffset() is None
            or self.valid_from >= self.expires_at
        ):
            raise BudgetError("invalid authorization validity period")
        if type(self.total_limit) is not int or self.total_limit < 0:
            raise BudgetError("invalid total limit")
        if not isinstance(self.scopes, Mapping) or not self.scopes:
            raise BudgetError("missing source scopes")
        if not isinstance(self.source_limits, Mapping) or set(self.source_limits) != set(
            self.scopes
        ):
            raise BudgetError("source limits must match sources")
        scopes = {}
        for source, values in self.scopes.items():
            if (
                not isinstance(source, str)
                or not source
                or not isinstance(values, list)
                or not values
                or any(not isinstance(v, str) or not v for v in values)
                or len(set(values)) != len(values)
            ):
                raise BudgetError("invalid source scopes")
            limit = self.source_limits[source]
            if type(limit) is not int or limit < 0:
                raise BudgetError("invalid source limit")
            scopes[source] = sorted(values)
        return {
            "type": "authorization",
            "id": self.authorization_id,
            "expires_at": self.expires_at.astimezone(UTC).isoformat(),
            "valid_from": self.valid_from.astimezone(UTC).isoformat(),
            "scopes": scopes,
            "total_limit": self.total_limit,
            "source_limits": dict(self.source_limits),
            "unit": "requests",
        }


def _unique(pairs: list[tuple[str, Any]]) -> dict[str, Any]:
    result: dict[str, Any] = {}
    for key, value in pairs:
        if key in result:
            raise BudgetError("duplicate field in ledger")
        result[key] = value
    return result


class BudgetLedger:
    def __init__(self, path: str | Path, authorization: Authorization):
        self._authorization = authorization.record()
        self.path = Path(path).absolute()
        # One durable checkpoint per grant, shared by all batches in the trusted root.
        identity = sha256(authorization.authorization_id.encode()).hexdigest()
        self._checkpoint = self.path.parent / (identity + ".watermark")
        self.authorization = authorization

    @classmethod
    def create(cls, path: str | Path, authorization: Authorization) -> BudgetLedger:
        ledger = cls(path, authorization)
        try:
            with ledger._checkpoint.open("xb"):
                pass
            with ledger.path.open("x+b") as file:
                flock(file, LOCK_EX)
                try:
                    ledger._append(file, ledger._authorization)
                finally:
                    flock(file, LOCK_UN)
        except OSError as exc:
            raise BudgetError("cannot create authorization ledger") from exc
        return ledger

    @contextmanager
    def _locked(self) -> Iterator[IO[bytes]]:
        try:
            with self.path.open("r+b") as file:
                flock(file, LOCK_EX)
                try:
                    stat = os.fstat(file.fileno())
                    current = self.path.stat()
                    if stat.st_nlink != 1 or (stat.st_dev, stat.st_ino) != (
                        current.st_dev,
                        current.st_ino,
                    ):
                        raise BudgetError("ledger identity changed")
                    yield file
                finally:
                    flock(file, LOCK_UN)
        except OSError as exc:
            raise BudgetError("cannot access durable authorization ledger") from exc

    def _digest(self, data: bytes) -> bytes:
        return sha256(os.fsencode(self.path.name) + b"\0" + data).digest()

    def _append(self, file: IO[bytes], event: dict[str, Any]) -> None:
        file.seek(0, os.SEEK_END)
        file.write((json.dumps(event, sort_keys=True, separators=(",", ":")) + "\n").encode())
        file.flush()
        os.fsync(file.fileno())
        file.seek(0)
        digest = self._digest(file.read())
        with self._checkpoint.open("r+b") as marker:
            marker.write(digest)
            marker.flush()
            os.fsync(marker.fileno())
        sync_directory(self.path.parent)

    def _read(self, file: IO[bytes]) -> dict[str, dict[str, Any]]:
        file.seek(0)
        data = file.read()
        if self._checkpoint.read_bytes() != self._digest(data):
            raise BudgetError("ledger checkpoint mismatch")
        if not data or not data.endswith(b"\n"):
            raise BudgetError("missing or incomplete ledger")
        try:
            records = [json.loads(line, object_pairs_hook=_unique) for line in data.splitlines()]
        except (ValueError, UnicodeDecodeError) as exc:
            raise BudgetError("invalid ledger") from exc
        if not records or json.dumps(records[0], sort_keys=True) != json.dumps(
            self._authorization, sort_keys=True
        ):
            raise BudgetError("authorization does not match ledger")
        attempts: dict[str, dict[str, Any]] = {}
        for event in records[1:]:
            if not isinstance(event, dict):
                raise BudgetError("invalid ledger event")
            attempt = event.get("attempt_id")
            if not isinstance(attempt, str) or not attempt:
                raise BudgetError("invalid attempt id")
            if event.get("type") == "reserve":
                if set(event) != {"type", "attempt_id", "source", "scope"} or attempt in attempts:
                    raise BudgetError("invalid reservation")
                source, scope = event["source"], event["scope"]
                if (
                    not isinstance(source, str)
                    or not isinstance(scope, str)
                    or scope not in self._authorization["scopes"].get(source, [])
                ):
                    raise BudgetError("reservation outside authorization")
                attempts[attempt] = {"source": source, "scope": scope, "outcome": None}
            elif event.get("type") == "finish":
                if (
                    set(event) != {"type", "attempt_id", "outcome"}
                    or attempt not in attempts
                    or attempts[attempt]["outcome"] is not None
                    or event["outcome"] not in ("ok", "failed")
                ):
                    raise BudgetError("invalid outcome")
                attempts[attempt]["outcome"] = event["outcome"]
            else:
                raise BudgetError("unknown ledger event")
        counts = {source: 0 for source in self._authorization["scopes"]}
        for entry in attempts.values():
            counts[entry["source"]] += 1
        if len(attempts) > self._authorization["total_limit"] or any(
            counts[s] > limit for s, limit in self._authorization["source_limits"].items()
        ):
            raise BudgetError("ledger exceeds authorization")
        return attempts

    def reserve(self, attempt_id: str, source: str, scope: str) -> None:
        if not isinstance(attempt_id, str) or not attempt_id:
            raise BudgetError("invalid attempt id")
        with self._locked() as file:
            attempts = self._read(file)
            now = datetime.now(UTC)
            if not self.authorization.valid_from <= now < self.authorization.expires_at:
                raise BudgetError("authorization outside validity period")
            if (
                not isinstance(source, str)
                or not isinstance(scope, str)
                or scope not in self._authorization["scopes"].get(source, [])
            ):
                raise BudgetError("outside authorized scope")
            if attempt_id in attempts:
                raise BudgetError("attempt already reserved")
            if (
                len(attempts) >= self._authorization["total_limit"]
                or sum(a["source"] == source for a in attempts.values())
                >= self._authorization["source_limits"][source]
            ):
                raise BudgetError("authorization exhausted")
            self._append(
                file,
                {"type": "reserve", "attempt_id": attempt_id, "source": source, "scope": scope},
            )

    def finish(self, attempt_id: str, outcome: Literal["ok", "failed"]) -> None:
        if outcome not in ("ok", "failed"):
            raise BudgetError("invalid outcome")
        with self._locked() as file:
            attempts = self._read(file)
            if attempt_id not in attempts:
                raise BudgetError("unknown attempt")
            prior = attempts[attempt_id]["outcome"]
            if prior == outcome:
                return
            if prior is not None:
                raise BudgetError("conflicting outcome")
            self._append(file, {"type": "finish", "attempt_id": attempt_id, "outcome": outcome})

    def summary(self) -> dict[str, Any]:
        with self._locked() as file:
            attempts = self._read(file)
        used = len(attempts)
        finished = sum(a["outcome"] is not None for a in attempts.values())
        by_source = {
            source: sum(a["source"] == source for a in attempts.values())
            for source in self._authorization["scopes"]
        }
        return {
            "reserved": used,
            "finished": finished,
            "measured_sends": None,
            "pending": used - finished,
            "remaining": self._authorization["total_limit"] - used,
            "by_source": {
                source: {
                    "reserved": count,
                    "remaining": self._authorization["source_limits"][source] - count,
                }
                for source, count in by_source.items()
            },
        }


@dataclass(frozen=True)
class TransportBudget:
    """Bind one reviewed row factory to its authorized cells and request ledger."""

    ledger: BudgetLedger
    source: str
    provider_id: str
    cells: frozenset[CoverageCell]
    requests: frozenset[str]
    revision: str

    def __post_init__(self) -> None:
        object.__setattr__(self, "cells", frozenset(self.cells))
        object.__setattr__(self, "requests", frozenset(self.requests))
        if not self.requests or not self.revision:
            raise BudgetError("missing approved physical requests or factory revision")
        if not self.cells or not self.provider_id or not self.source:
            raise BudgetError("missing transport scope")
        if self.scope not in self.ledger.authorization.scopes.get(self.source, []):
            raise BudgetError("unapproved transport scope")

    @staticmethod
    def request_key(endpoint: str, payload: object) -> str:
        """Digest only the approved endpoint and JSON body, never authentication headers."""
        body = json.dumps(
            [endpoint, payload], sort_keys=True, allow_nan=False, separators=(",", ":")
        )
        return sha256(body.encode()).hexdigest()

    @staticmethod
    def scope_for(
        provider_id: str, cells: frozenset[CoverageCell], requests: frozenset[str], revision: str
    ) -> str:
        rows = sorted(
            json.dumps(
                [c.capability_id, c.day.isoformat() if c.day else None, c.symbol, c.interval]
            )
            for c in cells
        )
        return sha256(
            json.dumps([provider_id, rows, sorted(requests), revision]).encode()
        ).hexdigest()

    @property
    def scope(self) -> str:
        return self.scope_for(self.provider_id, self.cells, self.requests, self.revision)

    @contextmanager
    def attempt(self, endpoint: str, payload: object) -> Iterator[None]:
        """Reserve immediately before one physical send. Process loss leaves it pending."""
        if self.request_key(endpoint, payload) not in self.requests:
            raise BudgetError("physical request outside approved scope")
        identity = uuid4().hex
        self.ledger.reserve(identity, self.source, self.scope)
        try:
            yield
        except Exception:
            self.ledger.finish(identity, "failed")
            raise
        else:
            self.ledger.finish(identity, "ok")
