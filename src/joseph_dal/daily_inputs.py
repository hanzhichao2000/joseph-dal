"""Prepare local sources once and project daily inputs for each decision."""

from __future__ import annotations

from collections import defaultdict
from collections.abc import Iterable
from copy import deepcopy
from dataclasses import dataclass
from datetime import date, datetime
from pathlib import Path
from typing import Any

from joseph_dal.demand import DailyPlan, DemandIssue
from joseph_dal.function_source import Key, LocalSource, Row

_Binding = tuple[str, str]


@dataclass(frozen=True)
class DailyObservation:
    consumer: str
    evaluation: date
    cutoff: datetime
    source: str
    version: str
    symbol: str
    day: date
    fields: tuple[str, ...]
    status: str
    values: Row


@dataclass(frozen=True)
class DailyReport:
    entries: tuple[DailyObservation, ...]
    issues: tuple[DemandIssue, ...]
    manifests: dict[_Binding, dict[str, Any]]

    @property
    def complete(self) -> bool:
        return not self.issues and all(e.status == "covered" for e in self.entries)

    def rows_for(self, consumer: str, evaluation: date) -> tuple[DailyObservation, ...]:
        """Return one complete decision window, never a silent partial result."""
        if any(i.consumer == consumer and i.evaluation == evaluation for i in self.issues):
            raise ValueError("unresolved input plan")
        rows = tuple(
            e for e in self.entries if e.consumer == consumer and e.evaluation == evaluation
        )
        if not rows:
            raise KeyError((consumer, evaluation))
        if any(e.status != "covered" for e in rows):
            raise ValueError("incomplete or unavailable daily inputs")
        return rows


def _status(row: Row | None, fields: tuple[str, ...], cutoff: datetime) -> str:
    if row is None:
        return "missing"
    if row.get("known_at") is None:
        return "unverified"
    if datetime.fromisoformat(row["known_at"]) > cutoff:
        return "late"
    if any(row.get(field) is None for field in fields):
        return "missing_field"
    return "covered"


def prepare_daily(
    plan: DailyPlan,
    sources: Iterable[LocalSource],
    *,
    cache_dir: Path | None = None,
    allow_acquire: bool = False,
) -> DailyReport:
    """Check a plan offline by default. Only explicit preparation may call sources."""
    bindings = {}
    for source in sources:
        pair = (source.source, source.version)
        if pair in bindings:
            raise ValueError(f"ambiguous source binding for {pair}")
        bindings[pair] = source

    keys: dict[_Binding, set[Key]] = defaultdict(set)
    for group in plan.groups:
        pair = (group.source, group.version)
        if pair not in bindings:
            raise ValueError(f"missing source binding for {pair}")
        keys[pair].update(group.keys)

    manifests = {}
    index = {}
    for pair, demand in keys.items():
        result = bindings[pair].prepare(demand, cache_dir=cache_dir, allow_acquire=allow_acquire)
        manifests[pair] = result.manifest
        index[pair] = {(r["symbol"], date.fromisoformat(r["day"])): r for r in result.rows}

    # A cache hit for a later cutoff grants no access at an earlier decision.
    entries = []
    for group in plan.groups:
        rows = index[group.source, group.version]
        scopes: dict[tuple[str, date, str, date], set[str]] = defaultdict(set)
        for request in group.requests:
            for symbol, day in request.keys:
                scopes[request.consumer, request.evaluation, symbol, day].update(request.fields)
        for (consumer, evaluation, symbol, day), names in sorted(scopes.items()):
            fields = tuple(sorted(names))
            row = rows.get((symbol, day))
            status = _status(row, fields, group.cutoff)
            values = {f: deepcopy(row[f]) for f in fields} if row and status == "covered" else {}
            entries.append(
                DailyObservation(
                    consumer,
                    evaluation,
                    group.cutoff,
                    group.source,
                    group.version,
                    symbol,
                    day,
                    fields,
                    status,
                    values,
                )
            )
    return DailyReport(tuple(entries), plan.issues, manifests)
