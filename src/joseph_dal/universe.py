"""Resolve consumer-declared main-contract rules from pinned inputs, without provider access.

The resolver reads only the supplied bundle. A field is visible iff its effective clock
(its availability clock when supplied, otherwise known_at) is at or before as_of;
naive or missing clocks are unknown. Build bundles with the decision-time cutoff.
A wholly unknown row is not an input. If the latest real observation lacks the ranking
metric, its contract is excluded rather than falling back to an older observation; a
missing eligible candidate produces a gap. At the same observation time (or within
one trading day for undated rows), each field uses its own latest visible clock;
conflicting values at that clock are unknown, but the conflict is recorded in the decision's
input identities. Ranking ties break by earliest maturity, then symbol. DAL chooses no rule:
the consumer declares it.

Pass a prior bundle's contracts as build_bundle(prior_contracts=...) to carry metadata
across streaming batches; each metadata field retains its effective-clock history. For night
sessions pass the bar's trading day to resolve(..., trading_day=...) and
effective(..., trading_day=...); otherwise calendar dates are used. Mini can pass the
bar's trading day and remove its _known_rows and prior cutoff workarounds, while still
building a bundle with the relevant decision-time cutoff.

Mappings remain live: replacing or removing their immutable values is supported, but
in-place mutation of a mutable value inside a mapping is not supported.
"""

import json
from bisect import bisect_right
from collections.abc import Mapping, Sequence
from dataclasses import asdict, dataclass, replace
from datetime import UTC, date, datetime
from hashlib import sha256
from typing import Any, Literal, cast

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
    availability: Mapping[str, datetime | None] | None = None
    history: Mapping[str, tuple[tuple[datetime, Any], ...]] | None = None


@dataclass(frozen=True)
class Observation:
    symbol: str
    trading_date: date
    session: str
    timezone: str
    observed_at: datetime | None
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


def _indexes(
    bundle: Bundle,
) -> tuple[
    dict[str, list[Observation]],
    dict[int, dict[str, tuple[tuple[datetime, ...], tuple[tuple[Any, ...], ...]]]],
]:
    cached = getattr(bundle, "_resolution_indexes", None)
    if cached is not None:
        return cast(
            tuple[
                dict[str, list[Observation]],
                dict[int, dict[str, tuple[tuple[datetime, ...], tuple[tuple[Any, ...], ...]]]],
            ],
            cached,
        )
    observations: dict[str, list[Observation]] = {}
    for observation in bundle.observations:
        observations.setdefault(observation.symbol, []).append(observation)

    def coordinate(observation: Observation) -> tuple[date, tuple[datetime, ...]]:
        observed = observation.observed_at
        return (
            observation.trading_date,
            () if observed is None or observed.utcoffset() is None else (observed.astimezone(UTC),),
        )

    for rows in observations.values():
        rows.sort(key=coordinate, reverse=True)
    histories: dict[int, dict[str, tuple[tuple[datetime, ...], tuple[tuple[Any, ...], ...]]]] = {}
    result = (observations, histories)
    object.__setattr__(bundle, "_resolution_indexes", result)
    return result


def _mapping_signature(mapping: Mapping[str, Any] | None) -> dict[str, Any]:
    return dict(mapping or {})


def _same_signature(left: dict[str, Any], right: dict[str, Any]) -> bool:
    return left.keys() == right.keys() and all(left[key] is right[key] for key in left)


def _history_index(
    bundle: Bundle, row: ContractRow
) -> dict[str, tuple[tuple[datetime, ...], tuple[tuple[Any, ...], ...]]]:
    histories = _indexes(bundle)[1]
    signatures = getattr(bundle, "_history_signatures", None)
    if signatures is None:
        signatures = {}
        object.__setattr__(bundle, "_history_signatures", signatures)
    signature = _mapping_signature(row.history)
    previous = signatures.get(id(row))
    if previous is None or not _same_signature(previous, signature):
        fields = {}
        for name, history in signature.items():
            versions = sorted(
                (
                    (clock.astimezone(UTC), value)
                    for clock, value in history
                    if clock.utcoffset() is not None
                ),
                key=lambda item: item[0],
            )
            clocks: list[datetime] = []
            groups: list[set[Any]] = []
            for clock, value in versions:
                if not clocks or clocks[-1] != clock:
                    clocks.append(clock)
                    groups.append(set())
                groups[-1].add(value)
            fields[name] = (tuple(clocks), tuple(tuple(sorted(group, key=str)) for group in groups))
        histories[id(row)] = fields
        signatures[id(row)] = signature
    return histories[id(row)]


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


_OBSERVATION_FIELDS = ("open_interest", "volume", "settle", "multiplier", "margin_rate")
_ROW_FIELDS = (*_OBSERVATION_FIELDS, "listing_date", "maturity_date")


def _parse_clock(value: Any) -> datetime | None:
    if isinstance(value, str):
        try:
            value = datetime.fromisoformat(value)
        except ValueError:
            return None
    return value if isinstance(value, datetime) and value.utcoffset() is not None else None


def _parse_day(value: Any) -> date | None:
    if isinstance(value, str):
        try:
            return date.fromisoformat(value)
        except ValueError:
            return None
    return value if isinstance(value, date) and not isinstance(value, datetime) else None


@dataclass(frozen=True)
class _ParsedBundleRow:
    symbol: str
    product: str
    trading_date: date
    observed: datetime | None
    values: Mapping[str, Any]
    present: Mapping[str, bool]
    clocks: Mapping[str, datetime | None]
    ordered_clocks: tuple[datetime, ...]
    ordered_names: tuple[str, ...]


def _parse_bundle_row(row: Mapping[str, Any]) -> _ParsedBundleRow:
    symbol, product = row["symbol"], row["product"]
    trading_date = _parse_day(row["day"])
    if trading_date is None:
        raise ValueError("contract-day rows carry a trading date")
    availability = row.get("availability") or {}
    known_at = row.get("known_at")
    clocks = {name: _parse_clock(availability.get(name, known_at)) for name in _ROW_FIELDS}
    values = {name: row.get(name) for name in _ROW_FIELDS}
    present = {name: value is not None for name, value in values.items()}
    for name in ("listing_date", "maturity_date"):
        values[name] = _parse_day(values[name])
    ordered = sorted((clock, name) for name, clock in clocks.items() if clock is not None)
    return _ParsedBundleRow(
        symbol,
        product,
        trading_date,
        _parse_clock(row.get("observed_at")),
        values,
        present,
        clocks,
        tuple(clock for clock, _ in ordered),
        tuple(name for _, name in ordered),
    )


def _add_bundle_history(
    histories: dict[tuple[str, str], dict[str, list[tuple[datetime, str, Any]]]],
    row: _ParsedBundleRow,
) -> None:
    fields = histories.setdefault((row.product, row.symbol), {})
    for name, source in (
        ("list_date", "listing_date"),
        ("maturity_date", "maturity_date"),
        ("multiplier", "multiplier"),
    ):
        clock, value = row.clocks[source], row.values[source]
        if clock is not None and value is not None:
            versions = fields.setdefault(name, [])
            position = bisect_right(versions, (clock, str(value)), key=lambda item: item[:2])
            versions.insert(position, (clock, str(value), value))


def _build_parsed_bundle(
    rows: Sequence[_ParsedBundleRow],
    calendar: Sequence[date],
    state: Sequence[RolloverState],
    *,
    cutoff: datetime,
    identity: str,
    prior_contracts: Sequence[ContractRow],
    observation_cache: dict[int, Observation] | None = None,
    full_history: dict[tuple[str, str], dict[str, list[tuple[datetime, str, Any]]]] | None = None,
) -> Bundle:
    if cutoff.utcoffset() is None:
        raise ValueError("cutoff must be timezone-aware")
    contracts = {
        (row.product, row.symbol): row for row in prior_contracts if _known(row.known_at, cutoff)
    }
    observations: list[Observation] = []
    if full_history is None:
        full_history = {}
        for parsed in rows:
            _add_bundle_history(full_history, parsed)
    completed: set[tuple[str, str]] = set()
    for index, row in enumerate(rows):
        visible = set(row.ordered_names[: bisect_right(row.ordered_clocks, cutoff)])
        if not any(row.present[name] and name in visible for name in _ROW_FIELDS):
            continue
        key = (row.product, row.symbol)
        prior = contracts.get(key)

        def field(name: str, row: _ParsedBundleRow = row, visible: set[str] = visible) -> Any:
            return row.values[name] if name in visible else None

        included = [name for name in _OBSERVATION_FIELDS if field(name) is not None]
        included_clocks = [row.clocks[name] for name in included]
        known = max((clock for clock in included_clocks if clock is not None), default=cutoff)
        first_known = min(
            (
                clock
                for name in _ROW_FIELDS
                if row.present[name] and name in visible and (clock := row.clocks[name]) is not None
            ),
            default=known,
        )
        if key not in completed:
            history: dict[str, tuple[tuple[datetime, Any], ...]] = {}
            metadata_clocks: dict[str, datetime | None] = {}
            metadata_values: dict[str, Any] = {}
            for name in ("list_date", "maturity_date", "multiplier"):
                prior_versions = (prior.history or {}).get(name, ()) if prior else ()
                versions = [(c, v) for c, v in prior_versions if c.utcoffset() is not None]
                if prior and not prior_versions and getattr(prior, name) is not None:
                    prior_clock = (prior.availability or {}).get(name, prior.known_at)
                    if prior_clock is not None and prior_clock.utcoffset() is not None:
                        versions.append((prior_clock, getattr(prior, name)))
                indexed = full_history[key].get(name, [])
                position = bisect_right(indexed, cutoff, key=lambda item: item[0])
                for clock, _, value in indexed[:position]:
                    if (clock, value) not in versions:
                        versions.append((clock, value))
                versions.sort(key=lambda item: (item[0], str(item[1])))
                history[name] = tuple(versions)
                metadata_clocks[name] = versions[-1][0] if versions else None
                metadata_values[name] = (
                    versions[-1][1]
                    if versions
                    and all(v == versions[-1][1] for c, v in versions if c == versions[-1][0])
                    else None
                )
            completed.add(key)
        else:
            assert prior is not None
            history = dict(prior.history or {})
            metadata_clocks = dict(prior.availability or {})
            metadata_values = {
                name: getattr(prior, name) for name in ("list_date", "maturity_date", "multiplier")
            }
        contracts[key] = ContractRow(
            row.symbol,
            row.product,
            "",
            metadata_values["list_date"],
            metadata_values["maturity_date"],
            metadata_values["multiplier"],
            first_known if prior is None else min(prior.known_at, first_known),
            metadata_clocks,
            history,
        )
        observation = Observation(
            row.symbol,
            row.trading_date,
            "day",
            str(row.observed.tzinfo) if row.observed else "",
            row.observed,
            known,
            field("open_interest"),
            field("volume"),
            field("settle"),
            field("multiplier"),
            field("margin_rate"),
            {name: row.clocks[name] for name in included},
        )
        if observation_cache is not None:
            previous = observation_cache.get(index)
            if previous == observation:
                observation = previous
            observation_cache[index] = observation
        observations.append(observation)
    return Bundle(
        identity, tuple(calendar), tuple(contracts.values()), tuple(observations), tuple(state)
    )


def build_bundle(
    rows: Sequence[Mapping[str, Any]],
    calendar: Sequence[date],
    state: Sequence[RolloverState],
    *,
    cutoff: datetime,
    identity: str,
    prior_contracts: Sequence[ContractRow] = (),
) -> Bundle:
    """Build inputs at the decision cutoff, carrying forward previously admitted contracts."""
    if cutoff.utcoffset() is None:
        raise ValueError("cutoff must be timezone-aware")
    return _build_parsed_bundle(
        [_parse_bundle_row(row) for row in rows],
        calendar,
        state,
        cutoff=cutoff,
        identity=identity,
        prior_contracts=prior_contracts,
    )


class BundleBuilder:
    """Accumulate parsed contract-day rows for cutoff-specific bundles."""

    def __init__(
        self,
        calendar: Sequence[date],
        state: Sequence[RolloverState],
        *,
        prior_contracts: Sequence[ContractRow] = (),
    ) -> None:
        self._calendar = tuple(calendar)
        self._state = tuple(state)
        self._prior_contracts = tuple(prior_contracts)
        self._rows: list[_ParsedBundleRow] = []
        self._observations: dict[int, Observation] = {}
        self._histories: dict[tuple[str, str], dict[str, list[tuple[datetime, str, Any]]]] = {}

    def add_rows(self, rows: Sequence[Mapping[str, Any]]) -> None:
        for row in rows:
            parsed = _parse_bundle_row(row)
            self._rows.append(parsed)
            _add_bundle_history(self._histories, parsed)

    def bundle(self, *, cutoff: datetime, identity: str) -> Bundle:
        return _build_parsed_bundle(
            self._rows,
            self._calendar,
            self._state,
            cutoff=cutoff,
            identity=identity,
            prior_contracts=self._prior_contracts,
            observation_cache=self._observations,
            full_history=self._histories,
        )


@dataclass(frozen=True)
class _ObservationConflict:
    symbol: str
    trading_date: date
    observed_at: datetime | None
    field: str
    known_at: datetime
    values: tuple[float, ...]


def _latest(
    symbol: str, day: date, bundle: Bundle, cutoff: datetime
) -> tuple[Observation | None, tuple[_ObservationConflict, ...]]:
    names = ("open_interest", "volume", "settle", "multiplier", "margin_rate")
    latest: tuple[date, tuple[datetime, ...]] | None = None
    rows: list[tuple[Observation, dict[str, tuple[datetime, float]]]] = []
    for observation in _indexes(bundle)[0].get(symbol, ()):
        if observation.trading_date > day:
            continue
        observed = observation.observed_at
        instant = (
            observation.trading_date,
            () if observed is None or observed.utcoffset() is None else (observed.astimezone(UTC),),
        )
        if latest is not None and instant < latest:
            break
        availability = observation.availability or {}
        visible = {
            name: (clock.astimezone(UTC), value)
            for name in names
            if (value := getattr(observation, name)) is not None
            and (clock := availability.get(name, observation.known_at)) is not None
            and _known(clock, cutoff)
        }
        if not visible:
            continue
        if (
            observed is not None
            and observed.utcoffset() is not None
            and observed > cutoff
            and visible.keys() <= {"multiplier", "margin_rate"}
        ):
            # Previously known economics do not make a future market observation visible.
            continue
        if instant != latest:
            latest = instant
            rows.clear()
        rows.append((observation, visible))

    if not rows:
        return None, ()
    assert latest is not None
    cache = getattr(bundle, "_latest_cache", None)
    if cache is None:
        cache = {}
        object.__setattr__(bundle, "_latest_cache", cache)
    key = tuple(
        (id(row), tuple((name, clock) for name, (clock, _) in visible.items()))
        for row, visible in rows
    )
    if key in cache:
        return cast(tuple[Observation, tuple[_ObservationConflict, ...]], cache[key])
    conflicts: list[_ObservationConflict] = []
    selected: dict[str, float] = {}
    clocks: dict[str, datetime] = {}
    for name in names:
        revisions = [visible[name] for _, visible in rows if name in visible]
        if revisions:
            clock, value = max(revisions, key=lambda revision: revision[0])
            clocks[name] = clock
            if all(
                other_clock != clock or other_value == value
                for other_clock, other_value in revisions
            ):
                selected[name] = value
            else:
                conflicts.append(
                    _ObservationConflict(
                        symbol,
                        latest[0],
                        latest[1][0] if latest[1] else None,
                        name,
                        clock,
                        tuple(sorted({v for c, v in revisions if c == clock})),
                    )
                )

    observation = max((row for row, _ in rows), key=lambda row: row.session)
    assert latest is not None
    result = (
        replace(
            observation,
            timezone="UTC" if latest[1] else "",
            observed_at=latest[1][0] if latest[1] else None,
            known_at=max(clocks.values()),
            open_interest=selected.get("open_interest"),
            volume=selected.get("volume"),
            settle=selected.get("settle"),
            multiplier=selected.get("multiplier"),
            margin_rate=selected.get("margin_rate"),
            availability=clocks,
        ),
        tuple(conflicts),
    )
    cache[key] = result
    return result


def resolve(
    declaration: UniverseDeclaration,
    bundle: Bundle,
    *,
    cutoff: datetime,
    previous: Resolution | None = None,
    trading_day: date | None = None,
) -> Resolution:
    """Publish one versioned decision per product and the resulting daily mapping."""
    if cutoff.utcoffset() is None:
        raise ValueError("cutoff must be timezone-aware")
    calendar = sorted(set(bundle.calendar))
    decision_date = trading_day if trading_day is not None else cutoff.date()
    day = next((value for value in calendar if value >= decision_date), None)
    effective = next((value for value in calendar if day is not None and value > day), None)
    decisions: list[Decision] = []
    mapping: dict[tuple[str, date], str] = {}
    for product in declaration.products:
        rule = declaration.rule
        gaps: list[Gap] = []
        annotations: list[str] = []
        if day is None:
            gaps.append(Gap(product, decision_date, "calendar does not cover the decision"))
            decisions.append(
                _decision(
                    rule,
                    product,
                    cutoff,
                    decision_date,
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

        def metadata(
            source: ContractRow, name: str
        ) -> tuple[Any, datetime | None, tuple[Any, ...]]:
            if source.history is not None and name in source.history:
                clocks, groups = _history_index(bundle, source)[name]
                position = bisect_right(clocks, cutoff) - 1
                if position < 0:
                    return None, None, ()
                values = groups[position]
                return (values[0] if len(values) == 1 else None), clocks[position], values
            else:
                clock = (source.availability or {}).get(name, source.known_at)
                value = getattr(source, name)
                visible = (
                    [(clock.astimezone(UTC), value)]
                    if clock is not None and value is not None and _known(clock, cutoff)
                    else []
                )
            if not visible:
                return None, None, ()
            latest_clock = max(clock for clock, _ in visible)
            values = tuple(
                sorted({value for clock, value in visible if clock == latest_clock}, key=str)
            )
            return (values[0] if len(values) == 1 else None), latest_clock, values

        for source_row in bundle.contracts:
            if source_row.product != product:
                continue
            if not _known(source_row.known_at, cutoff):
                annotations.append(f"excluded {source_row.symbol}: listing unknown at cutoff")
                continue
            fields = {
                name: metadata(source_row, name)
                for name in ("list_date", "maturity_date", "multiplier")
            }
            conflict = any(len(field[2]) > 1 for field in fields.values())
            listing = fields["list_date"][0]
            maturity = fields["maturity_date"][0]
            eligible_metadata = (
                listing is not None
                and listing <= day
                and (
                    rule.min_days_before_expiry is None
                    or (
                        maturity is not None
                        and (maturity - effective).days > rule.min_days_before_expiry
                    )
                )
            )
            if not conflict and not eligible_metadata:
                continue
            row_cache = getattr(bundle, "_row_cache", None)
            if row_cache is None:
                row_cache = {}
                object.__setattr__(bundle, "_row_cache", row_cache)
            row_key = (id(source_row), tuple((field[1], field[2]) for field in fields.values()))
            row = row_cache.get(row_key)
            if row is None:
                row = replace(
                    source_row,
                    list_date=fields["list_date"][0],
                    maturity_date=fields["maturity_date"][0],
                    multiplier=fields["multiplier"][0],
                    known_at=source_row.known_at.astimezone(UTC),
                    availability={name: field[1] for name, field in fields.items()},
                    history={
                        name: tuple((field[1], value) for value in field[2] if field[1] is not None)
                        for name, field in fields.items()
                    },
                )
                row_cache[row_key] = row
            if conflict:
                used.append(row)
            if not eligible_metadata:
                continue
            observation, conflicts = _latest(row.symbol, day, bundle, cutoff)
            used.extend(conflicts)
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
            current, conflicts = _latest(old, day, bundle, cutoff)
            used.extend(conflicts)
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
    cache = getattr(bundle, "_identity_cache", None)
    if cache is None:
        cache = {}
        object.__setattr__(bundle, "_identity_cache", cache)
    identities = []
    for value in used:
        key = id(value)
        signatures = tuple(
            _mapping_signature(getattr(value, name))
            for name in ("availability", "history")
            if isinstance(getattr(value, name, None), Mapping)
        )
        entry = cache.get(key)
        if (
            entry is None
            or len(entry[2]) != len(signatures)
            or not all(_same_signature(old, new) for old, new in zip(entry[2], signatures))
        ):
            cache[key] = (value, _identity(value), signatures)
        identities.append(cache[key][1])
    relevant = tuple(sorted(set(identities)))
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
    version = 1 if prior is None else prior.version + (0 if stable else 1)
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


def effective(
    resolution: Resolution, product: str, as_of: datetime, *, trading_day: date | None = None
) -> str | None:
    """Return the contract effective for a product at an instant, or None for an explicit gap."""
    if as_of.utcoffset() is None:
        raise ValueError("as_of must be timezone-aware")
    decisions = [
        d for d in resolution.decisions if d.product == product and d.decision_time <= as_of
    ]
    if not decisions:
        return None
    decision = max(decisions, key=lambda d: (d.decision_time, d.version))
    day = trading_day if trading_day is not None else as_of.date()
    if decision.status == "gap":
        # A roll that cannot be decided for lack of a next trading day still maps the day.
        return resolution.mapping.get((product, day))
    if decision.effective_date is None:
        return None
    return decision.new if day >= decision.effective_date else decision.old
