"""Read-only observed calendar and ETF catalog discovery adapter."""

from __future__ import annotations

from datetime import date, datetime
from importlib.metadata import version
from pathlib import Path
from typing import Any
from zoneinfo import ZoneInfo

from . import market_discovery

Obj = dict[str, Any]


def etf_days(evidence: Obj, start: str, end: str, exchanges: list[str]) -> dict[str, list[str]]:
    """Return observed trading days per ETF; intervals have exclusive ends."""
    first, last = date.fromisoformat(start), date.fromisoformat(end)
    if first > last:
        raise ValueError("inverted window")
    days = sorted(
        date.fromisoformat(row["day"])
        for row in evidence["calendar"]
        if row["is_trading"] and first <= date.fromisoformat(row["day"]) <= last
    )
    result = {}
    for row in evidence["candidates"]:
        if row["exchange"] not in exchanges:
            continue
        known = datetime.fromisoformat(row["known_at"])
        if known.utcoffset() is None:
            raise ValueError("observation timestamp must be timezone-aware")
        listing = (
            date.fromisoformat(row["start"])
            if row["start"]
            else known.astimezone(ZoneInfo("Asia/Shanghai")).date()
        )
        stop = date.fromisoformat(row["end"]) if row["end"] else None
        result[row["symbol"]] = [
            day.isoformat() for day in days if listing <= day and (stop is None or day < stop)
        ]
    return result


class Adapter:
    """Expose locally observed material without permitting collection or writes."""

    def __init__(self, binding: Obj, target: str) -> None:
        self.binding = binding
        self.directory = Path(binding["directory"])
        if not self.directory.is_absolute() or ".." in self.directory.parts:
            raise ValueError("directory must be an absolute normalized path")
        self._version()

    def _version(self) -> None:
        if version("joseph-dal-cnequity") != self.binding["cne_version"]:
            raise ValueError("plugin version changed")

    def inspect(self, scope: Obj) -> Obj:
        self._version()
        if scope["role"] not in ("calendar", "catalog") or scope["dataset"]["asset"] != "etf":
            raise ValueError("unsupported observed role")
        evidence = market_discovery.load(self.directory)
        exchanges = scope["dataset"]["exchanges"]
        if not exchanges or not set(exchanges) <= {"SSE", "SZSE"}:
            raise ValueError("unsupported exchange")
        first, last = date.fromisoformat(scope["start"]), date.fromisoformat(scope["end"])
        if first > last:
            raise ValueError("inverted window")
        present = any(
            first <= date.fromisoformat(row["day"]) <= last for row in evidence["calendar"]
        )
        if scope["role"] == "catalog":
            present = present and any(
                row["exchange"] in exchanges for row in evidence["candidates"]
            )
        if not present:
            return {"ready": False}
        self._version()
        revision = evidence["revision"]
        # A single pinned evidence item describes the observed material, not historical coverage.
        expected = {"observation": revision}
        return {
            "ready": True,
            "historical_complete": False,
            "observation_only": True,
            "observed_material_satisfied": True,
            "revision": revision,
            "partitions": [
                {
                    "partition": scope["role"],
                    "expected": expected,
                    "verified": dict(expected),
                    "sealed_missing": [],
                    "parent": revision,
                    "revision": revision,
                }
            ],
        }

    def guard(self, scope: Obj, part: Obj) -> None:
        report = self.inspect(scope)
        if not report["ready"] or report["partitions"][0] != part:
            raise ValueError("observation changed")

    def readback(self, scope: Obj, part: Obj) -> Obj:
        self.guard(scope, part)
        return {
            "parent": part["parent"],
            "verified": {"observation": part["parent"]},
            "sealed_missing": [],
        }

    def fetch(self, scope: Obj, part: Obj, request: Obj, guard: Any) -> Obj:
        raise ValueError("observed adapter is read-only")

    def publish(self, scope: Obj, part: Obj, request: Obj, response: Obj, guard: Any) -> None:
        raise ValueError("observed adapter is read-only")

    def reconcile(self, scope: Obj, part: Obj, request: Obj, response: Obj) -> bool:
        raise ValueError("observed adapter is read-only")

    def verify(self, scope: Obj, part: Obj, request: Obj, response: Obj) -> None:
        raise ValueError("observed adapter is read-only")
