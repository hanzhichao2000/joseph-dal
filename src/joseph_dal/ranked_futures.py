"""Pure physical futures ranks and price windows from verified, dated futures inputs.

Supply an independent complete listing roster for each session. The caller verifies
the source pins, units and calendar. No provider or Universe selector is invoked.
"""

from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from dataclasses import field as dataclass_field
from datetime import UTC, date, datetime
from itertools import pairwise
from math import isfinite
from re import compile
from typing import Any, Literal

from joseph_dal._selection import Selection, active, select

_DIGEST = compile("[0-9a-f]{64}")
_BarValues = tuple[float, float, float, float, float, float]
_RollBasis = Literal["switch_close", "previous_close"]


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
    rule: str = "turnover_close_volume_v1"
    ir: Selection | None = None


@dataclass(frozen=True)
class Roll:
    """The ratio applies only to prices before the switch day."""

    day: date
    overlap_day: date | None
    old_bar: ContractBar
    new_bar: ContractBar
    ratio: float
    expiry_overlap: bool
    main_bridge: bool = False
    main_previous: ContractBar | None = None
    main_current: ContractBar | None = None


@dataclass(frozen=True)
class ContinuousWindow:
    """Chronological OHLC, raw volume and raw amount with physical evidence."""

    values: tuple[_BarValues, ...]
    decisions: tuple[Decision, ...]
    rolls: tuple[Roll, ...]
    roll_basis: _RollBasis = "switch_close"


@dataclass(frozen=True)
class ContractMapping:
    products: Mapping[str, str]
    known_at: datetime | None
    source_digest: str


@dataclass(frozen=True)
class PointInTimeWindow:
    window: ContinuousWindow
    physical_bar: ContractBar
    available_after: datetime
    rule: Literal["ratio", "raw"]
    contract_mappings: Mapping[date, ContractMapping] = dataclass_field(default_factory=dict)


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


def _roster(market: MarketDay) -> dict[str, Contract]:
    roster = {}
    for contract in market.roster:
        symbol = contract.symbol
        if (
            not symbol
            or symbol.strip() != symbol
            or type(contract.listed) is not date
            or type(contract.expiry) is not date
            or not active(contract.listed, contract.expiry, market.day, market.day)
        ):
            raise RankedFuturesError(market.day, "invalid_listing", symbol)
        if symbol in roster:
            raise RankedFuturesError(market.day, "duplicate_contract", symbol)
        roster[symbol] = contract
    return roster


def rank_turnover(market: MarketDay, rank: int) -> Decision:
    """Select rank 1 or 2 by descending close times volume, without a tie-break."""

    return _rank(market, rank, None)


def _rank(market: MarketDay, rank: int, open_interest_min_days: int | None) -> Decision:
    day = market.day
    if type(rank) is not int or rank not in (1, 2):
        raise RankedFuturesError(day, "invalid_rank")
    if not market.product or market.product.strip() != market.product:
        raise RankedFuturesError(day, "invalid_product")
    if (
        not isinstance(market.cutoff, datetime)
        or market.cutoff.utcoffset() is None
        or market.cutoff.date() != day
    ):
        raise RankedFuturesError(day, "invalid_cutoff")
    roster_known_at = _check_source(market, market.roster_digest, market.roster_known_at)
    roster = _roster(market)
    bars = {}
    for bar in market.bars:
        if bar.day != day:
            raise RankedFuturesError(day, "wrong_day", bar.symbol)
        if bar.symbol not in roster:
            raise RankedFuturesError(day, "unexpected_bar", bar.symbol)
        if bar.symbol in bars:
            raise RankedFuturesError(day, "duplicate_bar", bar.symbol)
        _check_source(market, bar.source_digest, bar.known_at, bar.symbol)
        _check_value(bar, "amount", market.cutoff)
        bars[bar.symbol] = bar
    missing = roster.keys() - bars.keys()
    if missing:
        raise RankedFuturesError(day, "missing_bar", min(missing))
    if open_interest_min_days is not None:
        if type(open_interest_min_days) is not int or open_interest_min_days < 0:
            raise ValueError("expected nonnegative open_interest_min_days")
        candidates = [
            {
                "symbol": symbol,
                "maturity_date": roster[symbol].expiry,
                "open_interest": bar.open_interest,
            }
            for symbol, bar in bars.items()
        ]
        winner = select(
            candidates,
            day,
            "%",
            rank,
            {"min_days_before_expiry": open_interest_min_days},
            validate=lambda row: _check_value(bars[row["symbol"]], "open_interest", market.cutoff),
        )
        if winner is None:
            raise RankedFuturesError(day, "missing_rank")
        selected = bars[winner["symbol"]]
        _check_close(selected, traded=True, cutoff=market.cutoff)
        rule = f"open_interest_min_days_{open_interest_min_days}_symbol_v1"
    else:
        rows = [
            {
                "symbol": symbol,
                "maturity_date": roster[symbol].expiry,
                "close": bar.close,
                "volume": bar.volume,
            }
            for symbol, bar in bars.items()
        ]

        def validate_turnover(row: dict[str, Any]) -> None:
            for field in ("close", "volume"):
                _check_value(bars[row["symbol"]], field, market.cutoff)

        try:
            winner = select(rows, day, "$", rank, {}, reject_ties=True, validate=validate_turnover)
        except ValueError as exc:
            if str(exc) == "tied_rank":
                raise RankedFuturesError(day, "tied_rank", field="amount") from exc
            if str(exc) == "invalid turnover":
                raise RankedFuturesError(day, "invalid_field", field="turnover") from exc
            raise
        if winner is None:
            raise RankedFuturesError(day, "missing_rank")
        selected = bars[winner["symbol"]]
        rule = "turnover_close_volume_v1"
    for field in ("open", "high", "low", "close", "volume"):
        _check_value(selected, field, market.cutoff)
    return Decision(
        market.product,
        day,
        market.cutoff,
        rank,
        selected.symbol,
        roster[selected.symbol].expiry,
        selected,
        market.roster_digest,
        roster_known_at,
        tuple(roster[symbol] for symbol in sorted(roster)),
        tuple(bars[symbol] for symbol in sorted(bars)),
        rule,
        Selection(
            market.product,
            (("min_days_before_expiry", open_interest_min_days),)
            if open_interest_min_days is not None
            else (),
            (
                "open_interest" if open_interest_min_days is not None else "turnover_close_volume",
                "descending",
                "maturity_symbol",
            ),
            f"point({rank})",
        ),
    )


def far_leg(
    decision: Decision, *, target_days: int, tolerance_days: int, min_gap_days: int
) -> ContractBar | None:
    """Find the closest eligible expiry to the target, then break ties by symbol."""
    if (
        any(
            type(days) is not int or days < 0
            for days in (target_days, tolerance_days, min_gap_days)
        )
        or min_gap_days == 0
    ):
        raise ValueError("expected nonnegative day limits and a positive maturity gap")
    candidates = [
        {"symbol": contract.symbol, "maturity_date": contract.expiry}
        for contract in decision.roster
    ]
    winner = select(
        candidates,
        decision.day,
        "@",
        1,
        {
            "target_days": target_days,
            "tolerance_days": tolerance_days,
            "min_gap_days": min_gap_days,
        },
        decision.expiry,
    )
    if winner is None:
        return None
    bar = next(row for row in decision.evidence if row.symbol == winner["symbol"])
    _check_close(bar, traded=True, cutoff=decision.cutoff)
    return bar


def _check_close(bar: ContractBar, *, traded: bool, cutoff: datetime | None = None) -> None:
    _check_value(bar, "close", cutoff)
    if bar.close <= 0:
        raise RankedFuturesError(bar.day, "invalid_close", bar.symbol, "close")
    if traded:
        _check_value(bar, "volume", cutoff)
        if bar.volume <= 0:
            raise RankedFuturesError(bar.day, "untraded_overlap", bar.symbol, "volume")


def _main_bridge(previous: Decision, current: Decision) -> Roll:
    # A unique second rank guarantees exactly one candidate with higher turnover.
    prior_main = max(previous.evidence, key=lambda bar: bar.close * bar.volume)
    today_main = max(current.evidence, key=lambda bar: bar.close * bar.volume)
    if prior_main.symbol != today_main.symbol:
        raise RankedFuturesError(current.day, "missing_overlap", current.symbol, "main_symbol")
    old, new = previous.bar, current.bar
    for bar, cutoff in (
        (old, previous.cutoff),
        (prior_main, previous.cutoff),
        (today_main, current.cutoff),
        (new, current.cutoff),
    ):
        _check_close(bar, traded=True, cutoff=cutoff)
    ratio = (new.close / today_main.close) * (prior_main.close / old.close)
    if not isfinite(ratio) or ratio <= 0:
        raise RankedFuturesError(current.day, "invalid_ratio")
    return Roll(
        day=current.day,
        overlap_day=None,
        old_bar=old,
        new_bar=new,
        ratio=ratio,
        expiry_overlap=False,
        main_bridge=True,
        main_previous=prior_main,
        main_current=today_main,
    )


def _roll(
    previous: Decision,
    current: Decision,
    allow_expiry_overlap: bool,
    allow_main_bridge: bool,
    roll_basis: _RollBasis,
) -> Roll:
    expired = previous.expiry < current.day
    use_previous = roll_basis == "previous_close"
    if expired and not use_previous and allow_expiry_overlap is not True:
        raise RankedFuturesError(current.day, "missing_overlap", previous.symbol)
    overlap = previous if expired or use_previous else current
    quotes = {bar.symbol: bar for bar in overlap.evidence}
    if (
        expired
        and current.symbol not in quotes
        and allow_main_bridge is True
        and current.rank == 2
        and previous.expiry == previous.day
        and any(c.symbol == current.symbol and c.listed == current.day for c in current.roster)
    ):
        return _main_bridge(previous, current)
    for symbol in (previous.symbol, current.symbol):
        if symbol not in quotes:
            raise RankedFuturesError(current.day, "missing_overlap", symbol)
        _check_close(quotes[symbol], traded=expired or use_previous, cutoff=overlap.cutoff)
    old, new = quotes[previous.symbol], quotes[current.symbol]
    ratio = new.close / old.close
    if not isfinite(ratio) or ratio <= 0:
        raise RankedFuturesError(current.day, "invalid_ratio")
    return Roll(current.day, overlap.day, old, new, ratio, expired and not use_previous)


def validate_listings(previous: Decision, current: Decision) -> None:
    """Check consecutive same-product rosters without requiring overlap prices.

    Pass decisions from rank_turnover for adjacent trading sessions as determined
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


def continuous_window(
    sessions: Sequence[date],
    markets: Mapping[date, MarketDay],
    rank: int,
    *,
    allow_expiry_overlap: bool = False,
    allow_main_bridge: bool = False,
    roll_basis: _RollBasis = "switch_close",
    open_interest_min_days: int | None = None,
) -> ContinuousWindow:
    """Build a window for the exact ordered trading sessions supplied.

    By default use the switch day's close ratio. An explicitly enabled expiry exception
    uses the preceding session with two traded closes. Also enabling the main
    bridge allows rank 2 to link an expiry and new listing across these sessions
    using the unchanged first-ranked contract when direct overlap is impossible.
    The alternate previous_close basis always requires both preceding traded closes
    and accepts neither exception.
    """
    if roll_basis not in ("switch_close", "previous_close"):
        raise ValueError("unknown roll_basis")
    if roll_basis == "previous_close" and (allow_expiry_overlap or allow_main_bridge):
        raise ValueError("previous_close requires direct overlap without exceptions")
    if open_interest_min_days is not None and roll_basis != "previous_close":
        raise ValueError("open interest windows require previous_close")
    if not sessions:
        raise ValueError("empty session calendar")
    requested = set(sessions)
    for day in markets:
        if sessions[0] < day < sessions[-1] and day not in requested:
            raise RankedFuturesError(day, "broken_sessions")
    decisions: list[Decision] = []
    rolls: dict[date, Roll] = {}
    for day in sessions:
        if decisions and day <= decisions[-1].day:
            raise RankedFuturesError(day, "broken_sessions")
        market = markets.get(day)
        if market is None:
            raise RankedFuturesError(day, "missing_session")
        if market.day != day:
            raise RankedFuturesError(day, "wrong_day")
        current = _rank(market, rank, open_interest_min_days)
        if decisions:
            previous = decisions[-1]
            if previous.product == current.product and previous.symbol != current.symbol:
                rolls[day] = _roll(
                    previous, current, allow_expiry_overlap, allow_main_bridge, roll_basis
                )
            validate_listings(previous, current)
        decisions.append(current)

    # Traverse once backwards so no switch adjusts its own bar.
    factor = 1.0
    values = []
    for decision in reversed(decisions):
        values.append(_prices(decision, factor))
        if decision.day in rolls:
            factor *= rolls[decision.day].ratio
    return ContinuousWindow(
        tuple(reversed(values)), tuple(decisions), tuple(rolls.values()), roll_basis
    )


def point_in_time_window(
    sessions: Sequence[date],
    markets: Mapping[date, MarketDay],
    rank: int,
    *,
    rule: Literal["ratio", "raw"],
    contract_products: Mapping[date, ContractMapping],
    open_interest_min_days: int | None = None,
) -> PointInTimeWindow:
    """Build only through the supplied decision day; raw retains roll jumps.

    The caller supplies a complete calendar and verified product-to-contract rosters.
    Results are available only after the final cutoff and are not execution prices.
    """
    if open_interest_min_days is not None and rule != "ratio":
        raise ValueError("open interest windows require ratio")
    if rule not in ("ratio", "raw"):
        raise ValueError("unknown rule")
    if not sessions:
        raise ValueError("empty session calendar")
    for prior_day, next_day in pairwise(sessions):
        if next_day <= prior_day:
            raise RankedFuturesError(next_day, "broken_sessions")
    bounded = {}
    for day in sessions:
        market = markets.get(day)
        if market is None:
            raise RankedFuturesError(day, "missing_session")
        if (
            not isinstance(market.cutoff, datetime)
            or market.cutoff.utcoffset() is None
            or market.cutoff.date() != market.day
        ):
            raise RankedFuturesError(market.day, "invalid_cutoff")
        mapping = contract_products.get(day)
        if mapping is None:
            raise RankedFuturesError(day, "contract_mapping")
        _check_source(market, mapping.source_digest, mapping.known_at)
        for contract in market.roster:
            if mapping.products.get(contract.symbol) != market.product:
                raise RankedFuturesError(day, "contract_mapping", contract.symbol)
        bounded[day] = market
    if rule == "ratio":
        window = continuous_window(
            sessions,
            bounded,
            rank,
            roll_basis="previous_close" if open_interest_min_days is not None else "switch_close",
            open_interest_min_days=open_interest_min_days,
        )
    else:
        decisions: list[Decision] = []
        for day in sessions:
            if decisions and day <= decisions[-1].day:
                raise RankedFuturesError(day, "broken_sessions")
            market = bounded[day]
            if market.day != day:
                raise RankedFuturesError(day, "wrong_day")
            current = rank_turnover(market, rank)
            if decisions:
                validate_listings(decisions[-1], current)
            decisions.append(current)
        window = ContinuousWindow(tuple(_prices(d, 1.0) for d in decisions), tuple(decisions), ())
    decision = window.decisions[-1]
    return PointInTimeWindow(
        window,
        decision.bar,
        decision.cutoff,
        rule,
        {day: contract_products[day] for day in sessions},
    )
