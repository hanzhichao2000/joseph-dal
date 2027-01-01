"""Price and roll physical contracts already selected by the futures Universe."""

from collections.abc import Mapping, Sequence
from copy import deepcopy
from dataclasses import dataclass
from datetime import UTC, date, datetime
from itertools import pairwise
from math import isfinite
from re import compile
from typing import Any, Literal

from joseph_dal._selection import active

_DIGEST = compile("[0-9a-f]{64}")
_BarValues = tuple[float, float, float, float, float, float]


@dataclass(frozen=True)
class Contract:
    """Inclusive first and last trading dates from the listing source."""

    symbol: str
    listed: date
    expiry: date


@dataclass(frozen=True)
class ContractBar:
    """One physical daily observation including raw amount."""

    symbol: str
    day: date
    open: float
    high: float
    low: float
    close: float
    volume: float
    amount: float
    known_at: datetime | None
    source_digest: str
    open_interest: float | None = None
    availability: Mapping[str, datetime | None] | None = None


@dataclass(frozen=True)
class MarketDay:
    product: str
    day: date
    cutoff: datetime
    roster: tuple[Contract, ...]
    roster_known_at: datetime | None
    roster_digest: str
    bars: tuple[ContractBar, ...]


@dataclass(frozen=True)
class Decision:
    product: str
    day: date
    cutoff: datetime
    rank: int
    symbol: str
    expiry: date
    bar: ContractBar
    roster_digest: str
    roster_known_at: datetime
    roster: tuple[Contract, ...]
    evidence: tuple[ContractBar, ...]
    rule: str


@dataclass(frozen=True)
class Roll:
    day: date
    overlap_day: date
    old_bar: ContractBar
    new_bar: ContractBar
    ratio: float


@dataclass(frozen=True)
class ContractMapping:
    products: Mapping[str, str]
    known_at: datetime | None
    source_digest: str


class RankedFuturesError(ValueError):
    """A rejected daily selection or broken window link."""

    def __init__(self, day: date, reason: str, symbol: str = "", field: str = "") -> None:
        self.day = day
        self.reason = reason
        self.symbol = symbol
        self.field = field
        super().__init__(f"{day}: {reason} {symbol} {field}".rstrip())


def _check_source(
    market: MarketDay, digest: str, known_at: datetime | None, symbol: str = ""
) -> datetime:
    if not isinstance(digest, str) or not _DIGEST.fullmatch(digest):
        raise RankedFuturesError(
            market.day, "invalid_digest", symbol, "source_digest" if symbol else "roster_digest"
        )
    field = "known_at" if symbol else "roster_known_at"
    if not isinstance(known_at, datetime) or known_at.utcoffset() is None:
        raise RankedFuturesError(market.day, "unverified", symbol, field)
    if known_at.astimezone(UTC) > market.cutoff.astimezone(UTC):
        raise RankedFuturesError(market.day, "late", symbol, field)
    return known_at


def _check_value(bar: ContractBar, field: str, cutoff: datetime | None = None) -> None:
    if cutoff is not None and bar.availability is not None and field in bar.availability:
        clock = bar.availability[field]
        if not isinstance(clock, datetime) or clock.utcoffset() is None:
            raise RankedFuturesError(bar.day, "unverified", bar.symbol, field)
        if clock > cutoff:
            raise RankedFuturesError(bar.day, "late", bar.symbol, field)
    value = getattr(bar, field)
    if value is None:
        raise RankedFuturesError(bar.day, "missing_field", bar.symbol, field)
    if (
        type(value) not in (int, float)
        or not isfinite(value)
        or (field in ("volume", "amount", "open_interest") and value < 0)
    ):
        raise RankedFuturesError(bar.day, "invalid_field", bar.symbol, field)


def _roster(
    market: MarketDay, *, research_members: Mapping[str, date] | None = None
) -> dict[str, Contract]:
    roster = {}
    for contract in market.roster:
        symbol = contract.symbol
        if (
            not symbol
            or symbol.strip() != symbol
            or type(contract.expiry) is not date
            or contract.expiry < market.day
            or not (
                (
                    type(contract.listed) is date
                    and active(contract.listed, contract.expiry, market.day, market.day)
                )
                or (
                    contract.listed is None
                    and research_members is not None
                    and research_members.get(symbol) == contract.expiry
                )
            )
        ):
            raise RankedFuturesError(market.day, "invalid_listing", symbol)
        if symbol in roster:
            raise RankedFuturesError(market.day, "duplicate_contract", symbol)
        roster[symbol] = contract
    return roster


def _check_close(bar: ContractBar, cutoff: datetime) -> None:
    _check_value(bar, "close", cutoff)
    if bar.close <= 0:
        raise RankedFuturesError(bar.day, "invalid_close", bar.symbol, "close")
    _check_value(bar, "volume", cutoff)
    if bar.volume <= 0:
        raise RankedFuturesError(bar.day, "untraded_overlap", bar.symbol, "volume")


def _roll(previous: Decision, current: Decision) -> Roll:
    """Adjust at the previous session's visible, traded overlap only."""
    quotes = {bar.symbol: bar for bar in previous.evidence}
    for symbol in (previous.symbol, current.symbol):
        if symbol not in quotes:
            raise RankedFuturesError(current.day, "missing_overlap", symbol)
        _check_close(quotes[symbol], previous.cutoff)
    old, new = quotes[previous.symbol], quotes[current.symbol]
    ratio = new.close / old.close
    if not isfinite(ratio) or ratio <= 0:
        raise RankedFuturesError(current.day, "invalid_ratio")
    return Roll(current.day, previous.day, old, new, ratio)


def validate_listings(previous: Decision, current: Decision) -> None:
    """Check consecutive same-product rosters without requiring overlap prices.

    Pass Universe decisions for adjacent trading sessions as determined
    by the caller's calendar. Compare the inclusive listing and expiry dates.
    """
    if previous.product != current.product:
        raise RankedFuturesError(current.day, "mixed_products")
    if previous.day >= current.day or previous.cutoff.astimezone(UTC) >= current.cutoff.astimezone(
        UTC
    ):
        raise RankedFuturesError(current.day, "broken_sessions")
    prior = {contract.symbol: contract for contract in previous.roster}
    today = {contract.symbol: contract for contract in current.roster}
    for symbol, contract in prior.items():
        if symbol in today and today[symbol] != contract:
            raise RankedFuturesError(current.day, "conflicting_listing", symbol)
        if symbol not in today and contract.expiry >= current.day:
            raise RankedFuturesError(current.day, "incomplete_roster", symbol)
    for symbol, contract in today.items():
        if symbol not in prior and contract.listed <= previous.day:
            raise RankedFuturesError(previous.day, "incomplete_roster", symbol)


def _prices(decision: Decision, factor: float) -> _BarValues:
    bar = decision.bar
    prices = (bar.open * factor, bar.high * factor, bar.low * factor, bar.close * factor)
    if factor <= 0 or not all(map(isfinite, prices)):
        raise RankedFuturesError(decision.day, "invalid_adjustment", decision.symbol)
    return (*prices, bar.volume, bar.amount)


@dataclass(frozen=True)
class _PriceBar:
    symbol: str
    day: date
    open: float
    high: float
    low: float
    close: float
    volume: float
    amount: float
    known_at: datetime | None
    source_digest: str


@dataclass(frozen=True)
class _OverlapBar:
    symbol: str
    day: date
    close: float
    volume: float
    known_at: datetime | None
    source_digest: str


@dataclass(frozen=True)
class _WindowDecision:
    product: str
    day: date
    cutoff: datetime
    rank: int
    symbol: str
    expiry: date
    bar: _PriceBar
    rule: str


@dataclass(frozen=True)
class _WindowRoll:
    day: date
    overlap_day: date | None
    old_bar: _OverlapBar
    new_bar: _OverlapBar
    ratio: float


@dataclass(frozen=True)
class _ResolvedWindow:
    values: tuple[_BarValues, ...]
    decisions: tuple[_WindowDecision, ...]
    rolls: tuple[_WindowRoll, ...]
    roll_basis: Literal["previous_close"] | None = "previous_close"


@dataclass(frozen=True)
class _BoundDay:
    result: Any
    result_copy: Any
    market: MarketDay
    market_copy: MarketDay
    mapping: ContractMapping
    mapping_copy: ContractMapping
    price_cutoff: datetime
    revisions: tuple[Any, ...]
    identities: tuple[str, ...]
    scopes: tuple[frozenset[Any], ...]


def _bind_resolution_window(
    results: Mapping[date, Any],
    markets: Mapping[date, MarketDay],
    mappings: Mapping[date, ContractMapping],
    *,
    price_cutoffs: Mapping[date, datetime],
    admitted_price_bars: Mapping[date, Sequence[ContractBar]],
    price_revisions: Mapping[date, Sequence[Any]],
    expected_price_identities: Mapping[date, tuple[str, ...]],
) -> Mapping[date, _BoundDay]:
    """Called by the trusted owner on its retained decisions and admitted prices.

    The owner retains the decoded price objects from admission and establishes
    their relation to the revisions before binding. This function checks the independently retained
    revision identities and scope, but does not replay or authenticate rows.
    """
    from joseph_dal.coverage import CoverageCell
    from joseph_dal.streaming import ScopedRevision
    from joseph_dal.universe_filter import revision_identity
    from joseph_dal.verify import AdmittedRevision

    days = set(results)
    if any(
        set(group) != days
        for group in (
            markets,
            mappings,
            price_cutoffs,
            admitted_price_bars,
            price_revisions,
            expected_price_identities,
        )
    ):
        raise ValueError("expected exact binding coverage")
    bound = {}
    for day in days:
        market = markets[day]
        cutoff = price_cutoffs[day]
        revisions = tuple(price_revisions[day])
        admitted = tuple(admitted_price_bars[day])
        # The owner retains the decoded objects independently at admission time.
        # A matching symbol or a caller-supplied digest alone is not enough.
        if len(admitted) != len(market.bars) or any(
            actual is not expected for actual, expected in zip(market.bars, admitted, strict=True)
        ):
            raise RankedFuturesError(day, "price_binding")
        if (
            not isinstance(cutoff, datetime)
            or cutoff.utcoffset() is None
            or cutoff != market.cutoff
            or not revisions
        ):
            raise RankedFuturesError(day, "price_binding")
        if any(
            not isinstance(item, ScopedRevision)
            or not isinstance(item.revision, AdmittedRevision)
            or item.revision.record.capability_id != "future-bar"
            for item in revisions
        ):
            raise RankedFuturesError(day, "price_binding")
        identities = tuple(sorted(revision_identity(item.revision.record) for item in revisions))
        if identities != tuple(sorted(expected_price_identities[day])):
            raise RankedFuturesError(day, "price_binding")
        scopes = tuple(item.scope for item in revisions)
        demand = {CoverageCell("future-bar", day, bar.symbol) for bar in market.bars}
        covered: set[Any] = set()
        for scope in scopes:
            selected = demand & scope
            if covered & selected:
                raise RankedFuturesError(day, "price_binding")
            covered.update(selected)
        if covered != demand or not demand:
            raise RankedFuturesError(day, "price_binding")
        bound[day] = _BoundDay(
            results[day],
            deepcopy(results[day]),
            market,
            deepcopy(market),
            mappings[day],
            deepcopy(mappings[day]),
            cutoff,
            revisions,
            identities,
            scopes,
        )
    return bound


def _visible_bar(bar: ContractBar) -> _PriceBar:
    return _PriceBar(
        bar.symbol,
        bar.day,
        bar.open,
        bar.high,
        bar.low,
        bar.close,
        bar.volume,
        bar.amount,
        bar.known_at,
        bar.source_digest,
    )


def _overlap_bar(bar: ContractBar) -> _OverlapBar:
    return _OverlapBar(bar.symbol, bar.day, bar.close, bar.volume, bar.known_at, bar.source_digest)


def _window_from_resolutions(
    calendar: Sequence[date],
    results: Mapping[date, Any],
    markets: Mapping[date, MarketDay],
    mappings: Mapping[date, ContractMapping],
    *,
    selector: str,
    instance: str,
    filters: tuple[tuple[str, str], ...],
    cutoffs: Mapping[date, datetime],
    binding: Mapping[date, _BoundDay],
    adjustment: Literal["ratio", "raw"] = "ratio",
    research_members: Mapping[str, date] | None = None,
) -> _ResolvedWindow:
    """Consume trusted in-process resolve results, not serialized evidence.

    Calendar includes the predecessor of the first priced session. Price evidence
    is independently verified by the caller and checked against each cutoff.
    A null or error cannot form a continuous price window.
    """
    from joseph_dal._selection import parse_selector
    from joseph_dal.universe_filter import Resolved

    if adjustment not in ("ratio", "raw"):
        raise ValueError("unsupported price adjustment")
    product, marker, rank = parse_selector(selector)
    if len(calendar) < 2 or any(a >= b for a, b in pairwise(calendar)):
        raise ValueError("expected an ordered calendar with a predecessor")
    sessions = calendar[1:]
    if (
        set(results) != set(sessions)
        or set(markets) != set(sessions)
        or set(mappings) != set(sessions)
        or set(cutoffs) != set(sessions)
        or set(binding) != set(sessions)
    ):
        raise ValueError("expected exact session coverage")
    decisions: list[Decision] = []
    rolls: dict[date, Roll] = {}
    for previous_day, day in pairwise(calendar):
        result = results[day]
        bound = binding[day]
        from joseph_dal.universe_filter import revision_identity

        if result is not bound.result or result != bound.result_copy:
            raise RankedFuturesError(day, "selection_binding")
        if (
            markets[day] is not bound.market
            or markets[day] != bound.market_copy
            or mappings[day] is not bound.mapping
            or mappings[day] != bound.mapping_copy
            or markets[day].cutoff != bound.price_cutoff
            or tuple(item.scope for item in bound.revisions) != bound.scopes
            or tuple(sorted(revision_identity(item.revision.record) for item in bound.revisions))
            != bound.identities
        ):
            raise RankedFuturesError(day, "price_binding")
        if not isinstance(result, Resolved):
            raise RankedFuturesError(day, "unresolved_selection")
        receipt = result.receipt
        market = markets[day]
        if (
            receipt.plugin != "futures"
            or receipt.filters != filters
            or not receipt.input_identities
            or receipt.cutoff != cutoffs[day]
            or receipt.day != day
            or receipt.previous_day != previous_day
            or receipt.selector != selector
            or receipt.instance != instance
            or receipt.rule != f"{marker}{rank}"
            or not isinstance(receipt.cutoff, datetime)
            or receipt.cutoff.utcoffset() is None
        ):
            raise RankedFuturesError(day, "selection_identity")
        if (
            market.day != day
            or market.product != product
            or not isinstance(market.cutoff, datetime)
            or market.cutoff.utcoffset() is None
            or market.cutoff.date() != day
            or market.cutoff < receipt.cutoff
        ):
            raise RankedFuturesError(day, "market_identity")
        known = _check_source(market, market.roster_digest, market.roster_known_at)
        if research_members is not None and len(sessions) != 1:
            raise RankedFuturesError(day, "unsupported_listing")
        roster = _roster(market, research_members=research_members)
        if (
            research_members is not None
            and {k: v.expiry for k, v in roster.items()} != research_members
        ):
            raise RankedFuturesError(day, "research_membership")
        mapping = mappings[day]
        _check_source(market, mapping.source_digest, mapping.known_at)
        if any(mapping.products.get(symbol) != product for symbol in roster):
            raise RankedFuturesError(day, "contract_mapping")
        bars: dict[str, ContractBar] = {}
        for bar in market.bars:
            if bar.day != day or bar.symbol not in roster or bar.symbol in bars:
                raise RankedFuturesError(day, "invalid_bar", bar.symbol)
            _check_source(market, bar.source_digest, bar.known_at, bar.symbol)
            bars[bar.symbol] = bar
        if set(bars) != set(roster):
            raise RankedFuturesError(day, "missing_bar")
        if result.contract not in bars:
            raise RankedFuturesError(day, "missing_selected", result.contract)
        if (
            roster[result.contract].listed is not None
            and roster[result.contract].listed > previous_day
        ):
            raise RankedFuturesError(day, "selection_listing", result.contract)
        selected = bars[result.contract]
        for name in ("open", "high", "low", "close", "volume", "amount"):
            _check_value(selected, name, market.cutoff)
        _check_close(selected, market.cutoff)
        current = Decision(
            product,
            day,
            market.cutoff,
            rank,
            result.contract,
            roster[result.contract].expiry,
            selected,
            market.roster_digest,
            known,
            tuple(roster.values()),
            tuple(bars.values()),
            receipt.rule,
        )
        if decisions:
            previous = decisions[-1]
            validate_listings(previous, current)
            if adjustment == "ratio" and previous.symbol != current.symbol:
                rolls[day] = _roll(previous, current)
        decisions.append(current)
    factor = 1.0
    values = []
    for decision in reversed(decisions):
        values.append(_prices(decision, factor))
        if decision.day in rolls:
            factor *= rolls[decision.day].ratio
    visible_decisions = tuple(
        _WindowDecision(
            d.product, d.day, d.cutoff, d.rank, d.symbol, d.expiry, _visible_bar(d.bar), d.rule
        )
        for d in decisions
    )
    visible_rolls = tuple(
        _WindowRoll(r.day, r.overlap_day, _overlap_bar(r.old_bar), _overlap_bar(r.new_bar), r.ratio)
        for r in rolls.values()
    )
    return _ResolvedWindow(
        tuple(reversed(values)),
        visible_decisions,
        visible_rolls,
        "previous_close" if adjustment == "ratio" else None,
    )
