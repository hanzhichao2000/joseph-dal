"""Resolve consumer-declared main-contract rules from pinned inputs, without provider access.

The resolver reads only the supplied bundle. Observations and contract rows whose
availability is unknown (a naive clock) or later than the cutoff are excluded, and a
decision that cannot be resolved is published as an explicit gap. Ranking ties break by
earliest maturity, then symbol. DAL chooses no rule: the consumer declares it.
"""

import json
from collections.abc import Mapping, Sequence
from dataclasses import asdict, dataclass
from datetime import date, datetime
from hashlib import sha256
from typing import Any, Literal

from pydantic import BaseModel


@dataclass(frozen=True)
class ContractRow:
    symbol: str
    product: str
    exchange: str
    list_date: date | None
    maturity_date: date | None
    multiplier: float | None
    known_at: datetime


@dataclass(frozen=True)
class Observation:
    symbol: str
    trading_date: date
    session: str
    timezone: str
    observed_at: datetime
    known_at: datetime
    open_interest: float | None
    volume: float | None
    settle: float | None
    multiplier: float | None = None
    margin_rate: float | None = None
    availability: Mapping[str, datetime | None] | None = None


@dataclass(frozen=True)
class Rule:
    """The consumer's roll rule. `ratio`, when set, requires a candidate to beat the current
    contract's metric by that factor, which makes the current contract's observation required."""

    name: str
    version: str
    min_open_interest: float | None
    min_volume: float | None
    min_days_before_expiry: int | None
    metric: Literal["open_interest", "volume"]
    ratio: float | None


@dataclass(frozen=True)
class RolloverState:
    product: str
    current: str | None
    history: tuple[tuple[date, str], ...]


@dataclass(frozen=True)
class Bundle:
    identity: str
    calendar: tuple[date, ...]
    contracts: tuple[ContractRow, ...]
    observations: tuple[Observation, ...]
    state: tuple[RolloverState, ...]


@dataclass(frozen=True)
class Gap:
    product: str
    trading_date: date
    reason: str


@dataclass(frozen=True)
class Decision:
    decision_id: str
    version: int
    product: str
    rule: Rule
    cutoff: datetime
    decision_time: datetime
    effective_date: date | None
    old: str | None
    new: str | None
    availability: datetime
    input_identities: tuple[str, ...]
    gaps: tuple[Gap, ...]
    status: Literal["roll", "hold", "gap"]
    annotations: tuple[str, ...] = ()


@dataclass(frozen=True)
class Resolution:
    decisions: tuple[Decision, ...]
    mapping: Mapping[tuple[str, date], str]


class UniverseDeclaration(BaseModel):
    products: list[str]
    rule: Rule


def _identity(value: Any) -> str:
    return sha256(
        json.dumps(asdict(value), sort_keys=True, separators=(",", ":"), default=str).encode()
    ).hexdigest()


def _known(value: datetime, cutoff: datetime) -> bool:
    return value.utcoffset() is not None and value <= cutoff


def build_bundle(
    rows: Sequence[Mapping[str, Any]],
    calendar: Sequence[date],
    state: Sequence[RolloverState],
    *,
    cutoff: datetime,
    identity: str,
) -> Bundle:
    """Build cutoff-filtered universe inputs from admitted contract-day rows."""
    if cutoff.utcoffset() is None:
        raise ValueError("cutoff must be timezone-aware")
    contracts: dict[tuple[str, str], ContractRow] = {}
    observations: list[Observation] = []

    names = ("open_interest", "volume", "settle", "multiplier", "margin_rate")

    def clock(value: Any) -> datetime | None:
        # Admitted events carry ISO strings; a naive or unparsable clock is unknown.
        if isinstance(value, str):
            try:
                value = datetime.fromisoformat(value)
            except ValueError:
                return None
        return value if isinstance(value, datetime) and value.utcoffset() is not None else None

    def day(value: Any) -> date | None:
        if isinstance(value, str):
            try:
                return date.fromisoformat(value)
            except ValueError:
                return None
        return value if isinstance(value, date) and not isinstance(value, datetime) else None

    def clock_of(row: Mapping[str, Any], name: str) -> datetime | None:
        value = clock((row.get("availability") or {}).get(name, row.get("known_at")))
        return value if value is not None and _known(value, cutoff) else None

    def field(row: Mapping[str, Any], name: str) -> Any:
        if clock_of(row, name) is None:
            return None
        return day(row.get(name)) if name in ("listing_date", "maturity_date") else row.get(name)

    def known_clock(row: Mapping[str, Any], included: Sequence[str]) -> datetime:
        # The whole row counts as known only once every included field is known.
        clocks = [value for name in included if (value := clock_of(row, name)) is not None]
        return max(clocks, default=cutoff)

    def observed_clock(row: Mapping[str, Any], known: datetime) -> datetime:
        value = clock(row.get("observed_at"))
        return value if value is not None else known

    for row in rows:
        symbol, product = row["symbol"], row["product"]
        trading_date = day(row["day"])
        if trading_date is None:
            raise ValueError("contract-day rows carry a trading date")
        key = (product, symbol)
        prior = contracts.get(key)
        listing = field(row, "listing_date")
        maturity = field(row, "maturity_date")
        multiplier = field(row, "multiplier")
        included = [name for name in names if field(row, name) is not None]
        known = known_clock(row, included)
        observed = observed_clock(row, known)
        contracts[key] = ContractRow(
            symbol,
            product,
            "",
            listing if listing is not None else (prior.list_date if prior else None),
            maturity if maturity is not None else (prior.maturity_date if prior else None),
            multiplier if multiplier is not None else (prior.multiplier if prior else None),
            known if prior is None else min(prior.known_at, known),
        )
        observations.append(
            Observation(
                symbol,
                trading_date,
                "day",
                str(observed.tzinfo),
                observed,
                known,
                field(row, "open_interest"),
                field(row, "volume"),
                field(row, "settle"),
                multiplier,
                field(row, "margin_rate"),
                {name: clock_of(row, name) for name in included},
            )
        )
    return Bundle(
        identity, tuple(calendar), tuple(contracts.values()), tuple(observations), tuple(state)
    )


def _latest(symbol: str, day: date, bundle: Bundle, cutoff: datetime) -> Observation | None:
    rows = [
        o
        for o in bundle.observations
        if o.symbol == symbol
        and o.trading_date <= day
        and _known(o.observed_at, cutoff)
        and _known(o.known_at, cutoff)
    ]
    return max(
        rows, key=lambda o: (o.trading_date, o.observed_at, o.known_at, o.session), default=None
    )


def resolve(
    declaration: UniverseDeclaration,
    bundle: Bundle,
    *,
    cutoff: datetime,
    previous: Resolution | None = None,
) -> Resolution:
    """Publish one versioned decision per product and the resulting daily mapping."""
    if cutoff.utcoffset() is None:
        raise ValueError("cutoff must be timezone-aware")
    calendar = sorted(set(bundle.calendar))
    day = next((value for value in calendar if value >= cutoff.date()), None)
    effective = next((value for value in calendar if day is not None and value > day), None)
    decisions: list[Decision] = []
    mapping: dict[tuple[str, date], str] = {}
    for product in declaration.products:
        rule = declaration.rule
        gaps: list[Gap] = []
        annotations: list[str] = []
        if day is None:
            gaps.append(Gap(product, cutoff.date(), "calendar does not cover the decision"))
            decisions.append(
                _decision(
                    rule,
                    product,
                    cutoff,
                    cutoff.date(),
                    None,
                    None,
                    None,
                    bundle,
                    (),
                    gaps,
                    annotations,
                    previous,
                )
            )
            continue
        state = next((s for s in bundle.state if s.product == product), None)
        old = state.current if state else None
        if old is None and state:
            earlier = sorted((d, s) for d, s in state.history if d <= day)
            old = earlier[-1][1] if earlier else None
        if previous:
            earlier = [
                (d, s) for (p, d), s in previous.mapping.items() if p == product and d <= day
            ]
            if earlier:
                old = max(earlier)[1]
        if effective is None:
            reason = (
                "missing current contract and rollover history"
                if old is None
                else "missing next trading day"
            )
            gaps.append(Gap(product, day, reason))
            decisions.append(
                _decision(
                    rule,
                    product,
                    cutoff,
                    day,
                    old,
                    None,
                    None,
                    bundle,
                    (),
                    gaps,
                    annotations,
                    previous,
                )
            )
            if old is not None:
                mapping[(product, day)] = old
            continue
        eligible: list[tuple[ContractRow, Observation]] = []
        used: list[object] = []
        for row in bundle.contracts:
            if row.product != product or row.list_date is None or row.list_date > day:
                continue
            if not _known(row.known_at, cutoff):
                annotations.append(f"excluded {row.symbol}: listing unknown at cutoff")
                continue
            if rule.min_days_before_expiry is not None and (
                row.maturity_date is None
                or (row.maturity_date - effective).days <= rule.min_days_before_expiry
            ):
                continue
            observation = _latest(row.symbol, day, bundle, cutoff)
            if observation is None:
                annotations.append(f"excluded {row.symbol}: observation unknown at cutoff")
                continue
            value = getattr(observation, rule.metric)
            if (
                value is None
                or (
                    rule.min_open_interest is not None
                    and (
                        observation.open_interest is None
                        or observation.open_interest < rule.min_open_interest
                    )
                )
                or (
                    rule.min_volume is not None
                    and (observation.volume is None or observation.volume < rule.min_volume)
                )
            ):
                continue
            eligible.append((row, observation))
            used.extend((row, observation))
        eligible.sort(
            key=lambda pair: (
                -getattr(pair[1], rule.metric),
                pair[0].maturity_date or date.max,
                pair[0].symbol,
            )
        )
        new = eligible[0][0].symbol if eligible else None
        if old is None:
            gaps.append(Gap(product, day, "missing current contract and rollover history"))
        elif new is None:
            gaps.append(Gap(product, day, "missing eligible candidates or required observations"))
        elif new != old and rule.ratio is not None:
            current = _latest(old, day, bundle, cutoff)
            if current is None or getattr(current, rule.metric) is None:
                gaps.append(
                    Gap(product, day, f"current contract observation unknown at cutoff: {old}")
                )
            else:
                used.append(current)
                if getattr(eligible[0][1], rule.metric) < rule.ratio * getattr(
                    current, rule.metric
                ):
                    new = old
        status: Literal["roll", "hold", "gap"] = (
            "gap" if gaps else ("hold" if old == new else "roll")
        )
        decision = _decision(
            rule,
            product,
            cutoff,
            day,
            old,
            new if not gaps else None,
            effective,
            bundle,
            used,
            gaps,
            annotations,
            previous,
        )
        decisions.append(decision)
        if status != "gap" and old is not None and new is not None:
            mapping[(product, day)] = old
            mapping[(product, effective)] = new
    return Resolution(tuple(decisions), mapping)


def _decision(
    rule: Rule,
    product: str,
    cutoff: datetime,
    day: date,
    old: str | None,
    new: str | None,
    effective: date | None,
    bundle: Bundle,
    used: Sequence[Any],
    gaps: list[Gap],
    annotations: list[str],
    previous: Resolution | None,
) -> Decision:
    relevant = tuple(sorted({_identity(value) for value in used}))
    digest = sha256(
        json.dumps(
            [
                product,
                asdict(rule),
                cutoff.isoformat(),
                day.isoformat(),
                old,
                new,
                effective.isoformat() if effective else None,
                list(relevant),
            ],
            sort_keys=True,
            separators=(",", ":"),
            default=str,
        ).encode()
    ).hexdigest()
    prior = (
        next((d for d in previous.decisions if d.product == product), None) if previous else None
    )
    stable = prior is not None and prior.decision_id == digest and prior.cutoff == cutoff
    version = 1 if prior is None or stable else prior.version + 1
    if prior and prior.status == "gap" and not gaps:
        annotations.append(
            f"resolves gap {prior.decision_id[:12]} left at {prior.cutoff.isoformat()}"
        )
    return Decision(
        digest,
        version,
        product,
        rule,
        cutoff,
        cutoff,
        effective,
        old,
        new,
        cutoff,
        (bundle.identity, rule.name, rule.version, *relevant),
        tuple(gaps),
        _status(gaps, old, new),
        tuple(annotations),
    )


def _status(gaps: list[Gap], old: str | None, new: str | None) -> Literal["roll", "hold", "gap"]:
    if gaps:
        return "gap"
    return "hold" if old == new else "roll"


def effective(resolution: Resolution, product: str, as_of: datetime) -> str | None:
    """Return the contract effective for a product at an instant, or None for an explicit gap."""
    if as_of.utcoffset() is None:
        raise ValueError("as_of must be timezone-aware")
    decisions = [
        d for d in resolution.decisions if d.product == product and d.decision_time <= as_of
    ]
    if not decisions:
        return None
    decision = max(decisions, key=lambda d: (d.decision_time, d.version))
    if decision.status == "gap":
        # A roll that cannot be decided for lack of a next trading day still maps the day.
        return resolution.mapping.get((product, as_of.date()))
    if decision.effective_date is None:
        return None
    return decision.new if as_of.date() >= decision.effective_date else decision.old
