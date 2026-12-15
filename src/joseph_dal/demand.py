"""Expand daily declarations on a supplied session calendar, without reading data."""

from __future__ import annotations

from collections import defaultdict
from collections.abc import Iterable, Mapping, Sequence
from dataclasses import dataclass
from datetime import UTC, date, datetime
from functools import partial
from typing import Literal

from joseph_dal.index_constituents import INDEX_CONSTITUENTS, IndexConstituentsCell, _membership

_Key = tuple[str, date]


def _names(names: tuple[str, ...], label: str) -> None:
    if not isinstance(names, tuple) or not all(isinstance(n, str) and n.strip() for n in names):
        raise ValueError(f"{label} must be a tuple of names")


def _clock(value: datetime) -> datetime:
    if not isinstance(value, datetime) or value.utcoffset() is None:
        raise ValueError("cutoff and evidence times must be timezone-aware")
    return value.astimezone(UTC)


@dataclass(frozen=True)
class DailyInput:
    """Bind raw fields to fixed symbols or the evaluation session's admitted members."""

    source: str
    version: str
    fields: tuple[str, ...]
    symbols: tuple[str, ...] = ()
    universe: str | None = None

    def __post_init__(self) -> None:
        _names((self.source, self.version), "source and version")
        _names(self.fields, "fields")
        _names(self.symbols, "symbols")
        if not self.fields:
            raise ValueError("declare at least one field")
        if self.universe is not None:
            _names((self.universe,), "universe")
        if bool(self.symbols) == bool(self.universe):
            raise ValueError("declare either fixed symbols or a universe")


@dataclass(frozen=True)
class DailyWindow:
    """Require size consecutive input observations ending lag sessions before evaluation."""

    input: DailyInput | DailyWindow
    size: int
    lag: int = 0

    def __post_init__(self) -> None:
        if type(self.size) is not int or self.size < 1:
            raise ValueError("window size must be a positive integer")
        if type(self.lag) is not int or self.lag < 0:
            raise ValueError("window lag must be a non-negative integer")


@dataclass(frozen=True)
class MarketException:
    """Caller-verified evidence that an otherwise requested observation is unavailable."""

    source: str
    version: str
    symbol: str
    day: date
    reason: Literal["suspended", "not_applicable"]
    known_at: datetime
    evidence_ref: str

    def __post_init__(self) -> None:
        _names((self.source, self.version, self.symbol, self.evidence_ref), "market evidence")
        if self.reason not in ("suspended", "not_applicable") or type(self.day) is not date:
            raise ValueError("invalid market exception")
        _clock(self.known_at)


@dataclass(frozen=True)
class DailyRequest:
    consumer: str
    evaluation: date
    fields: tuple[str, ...]
    keys: frozenset[_Key]
    reason: str


@dataclass(frozen=True)
class DemandGroup:
    source: str
    version: str
    cutoff: datetime
    requests: tuple[DailyRequest, ...]

    @property
    def keys(self) -> frozenset[_Key]:
        return frozenset(key for request in self.requests for key in request.keys)


@dataclass(frozen=True)
class DemandIssue:
    consumer: str
    evaluation: date
    reason: str
    symbol: str
    day: date
    source: str
    version: str
    cutoff: datetime
    fields: tuple[str, ...]
    evidence_ref: str | None = None


@dataclass(frozen=True)
class DailyPlan:
    groups: tuple[DemandGroup, ...]
    issues: tuple[DemandIssue, ...]

    def for_consumer(self, consumer: str) -> DailyPlan:
        groups = []
        for group in self.groups:
            requests = tuple(r for r in group.requests if r.consumer == consumer)
            if requests:
                groups.append(DemandGroup(group.source, group.version, group.cutoff, requests))
        return DailyPlan(tuple(groups), tuple(i for i in self.issues if i.consumer == consumer))


def _expand(consumer: str, node: DailyInput | DailyWindow) -> tuple[DailyInput, int, int]:
    # Each nested window shares one endpoint with the next.
    width, lag = 1, 0
    while isinstance(node, DailyWindow):
        width += node.size - 1
        lag += node.lag
        node = node.input
    if not isinstance(node, DailyInput):
        raise TypeError(f"{consumer}: declare inputs with DailyInput or DailyWindow")
    return node, width, lag


def _roster_gap(cell: IndexConstituentsCell | None) -> str | None:
    if cell is None:
        return "missing_membership"
    if cell.gap is not None:
        return cell.gap
    if cell.observation is None:
        return "unknown_availability"
    members, gap = _membership(cell.observation.membership, cell.request)
    if gap:
        return gap
    if (
        not cell.index_id
        or cell.revision is None
        or cell.revision.capability_id != INDEX_CONSTITUENTS
        or cell.members != members
    ):
        return "incomplete_membership"
    return None


def plan_daily(
    consumers: Mapping[str, Sequence[DailyInput | DailyWindow]],
    *,
    sessions: Sequence[date],
    cutoffs: Mapping[date, datetime],
    memberships: Iterable[IndexConstituentsCell] = (),
    exceptions: Iterable[MarketException] = (),
) -> DailyPlan:
    """Plan exact daily keys. Supply membership cells from the cutoff-aware DAL reader.

    A roster selects members on the evaluation date. Their windows include pre-entry
    history. Never carry an earlier roster forward or infer a suspension from a gap.
    """
    if any(type(day) is not date for day in sessions) or list(sessions) != sorted(set(sessions)):
        raise ValueError("sessions must be strictly increasing dates")
    positions = {day: i for i, day in enumerate(sessions)}
    if not cutoffs or not positions.keys() >= cutoffs.keys():
        raise ValueError("provide a cutoff for each evaluation session on the calendar")
    evaluations = [(day, _clock(cutoffs[day])) for day in sorted(cutoffs)]
    rosters = {}
    for cell in memberships:
        req = cell.request
        coordinate = (req.index, req.session, _clock(req.cutoff))
        if coordinate in rosters:
            raise ValueError("duplicate membership coordinate")
        rosters[coordinate] = cell
    documented = {}
    for event in exceptions:
        identity = (event.source, event.version, event.symbol, event.day)
        if identity in documented:
            raise ValueError("duplicate market evidence")
        documented[identity] = event

    grouped: dict[tuple[str, str, datetime], list[DailyRequest]] = defaultdict(list)
    issues = []
    for consumer, declarations in consumers.items():
        _names((consumer,), "consumer")
        if not isinstance(declarations, Sequence) or isinstance(declarations, str):
            raise TypeError(f"{consumer}: declare a sequence of daily inputs")
        for declaration in declarations:
            leaf, width, lag = _expand(consumer, declaration)
            source, version = leaf.source, leaf.version
            for evaluation, cutoff in evaluations:
                issue = partial(
                    DemandIssue,
                    consumer,
                    evaluation,
                    source=source,
                    version=version,
                    cutoff=cutoff,
                    fields=leaf.fields,
                )
                symbols = leaf.symbols
                if leaf.universe is not None:
                    roster = rosters.get((leaf.universe, evaluation, cutoff))
                    gap = _roster_gap(roster)
                    if gap is not None:
                        issues.append(issue(gap, leaf.universe, evaluation))
                        continue
                    assert roster is not None
                    symbols = roster.members
                end = positions[evaluation] + 1 - lag
                if end < width:
                    issues.extend(
                        issue("insufficient_history", symbol, evaluation) for symbol in symbols
                    )
                    continue
                keys = set()
                for symbol in symbols:
                    for day in sessions[end - width : end]:
                        evidence = documented.get((source, version, symbol, day))
                        if evidence and _clock(evidence.known_at) <= cutoff:
                            issues.append(
                                issue(
                                    evidence.reason, symbol, day, evidence_ref=evidence.evidence_ref
                                )
                            )
                        else:
                            keys.add((symbol, day))
                if keys:
                    grouped[source, version, cutoff].append(
                        DailyRequest(
                            consumer,
                            evaluation,
                            leaf.fields,
                            frozenset(keys),
                            f"{width} daily observations, lag {lag}",
                        )
                    )
    groups = tuple(DemandGroup(*key, tuple(grouped[key])) for key in sorted(grouped))
    return DailyPlan(groups, tuple(issues))
