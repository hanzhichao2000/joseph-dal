"""Pure futures Universe filter over admitted daily inputs."""

from __future__ import annotations

import math
import re
from collections.abc import Iterable, Mapping, Sequence
from dataclasses import dataclass
from dataclasses import field as dataclass_field
from datetime import date, datetime
from importlib.metadata import version
from itertools import pairwise
from typing import Any, Literal

from joseph_dal._selection import (
    Ranking,
    Selection,
    active,
    is_selector,
    parse_selector,
    pick,
    rank_candidates,
)
from joseph_dal.coverage import CoverageCell
from joseph_dal.daily_selection import (
    DailyBars,
    _metadata_clocks_valid,
    daily_catalog,
    is_research_catalog,
)
from joseph_dal.ranked_futures import PointInTimeWindow, point_in_time_window
from joseph_dal.universe_filter import (
    DataDemand,
    DataError,
    NormalNull,
    Receipt,
    Resolved,
    admitted_observations,
)


def _consumer_symbol(symbol: str) -> str:
    match = re.fullmatch(r"([A-Z]{1,3}[0-9]{4})\.CFE", symbol)
    return f"CFFEX.{match.group(1)}" if match else symbol


def _valid_config(config: dict[str, Any]) -> bool:
    integer_options = {
        "min_days_before_expiry",
        "min_sessions_before_expiry",
        "target_days",
        "tolerance_days",
        "min_gap_days",
    }
    if config.keys() - integer_options - {"min_volume", "min_open_interest"}:
        return False
    if ("target_days" in config) != ("tolerance_days" in config):
        return False
    if "min_gap_days" in config and "target_days" not in config:
        return False
    for key, value in config.items():
        if key in integer_options:
            if type(value) is not int or value < 0:
                return False
        elif type(value) not in (int, float) or not 0 <= value < math.inf:
            return False
    return True


@dataclass
class _Trace:
    inactive: list[dict[str, Any]] = dataclass_field(default_factory=list)
    session_cut: list[dict[str, Any]] = dataclass_field(default_factory=list)
    ranking: Ranking | None = None
    winner: dict[str, Any] | None = None


@dataclass(frozen=True)
class SessionExplanation:
    day: date
    previous_day: date
    cutoff: datetime | None
    outcome: Literal["resolved", "normal_null", "data_error"]
    selected: str | None
    reason: str | None
    rule: str | None
    input_identities: tuple[str, ...]
    result: Resolved | NormalNull | DataError

    def as_row(self) -> dict[str, Any]:
        return {
            "day": self.day,
            "previous_day": self.previous_day,
            "cutoff": self.cutoff,
            "outcome": self.outcome,
            "selected": self.selected,
            "reason": self.reason,
            "rule": self.rule,
            "input_identities": list(self.input_identities),
        }


@dataclass(frozen=True)
class CandidateExplanation:
    day: date
    contract: str
    listing_date: date | None
    maturity_date: date
    open_interest: float | None
    volume: float | None
    close: float | None
    score: float | None
    order: int | None
    excluded_reason: str | None
    tied: bool
    selected: bool

    def as_row(self) -> dict[str, Any]:
        return {name: getattr(self, name) for name in self.__dataclass_fields__}


@dataclass(frozen=True)
class WindowExplanation:
    sessions: tuple[SessionExplanation, ...]
    candidates: tuple[CandidateExplanation, ...]

    def as_rows(self) -> dict[str, list[dict[str, Any]]]:
        return {
            "sessions": [s.as_row() for s in self.sessions],
            "candidates": [c.as_row() for c in self.candidates],
        }


def _session_explanation(
    day: date, previous_day: date, result: Resolved | NormalNull | DataError
) -> SessionExplanation:
    if isinstance(result, DataError):
        return SessionExplanation(
            day, previous_day, None, "data_error", None, result.cause, None, (), result
        )
    receipt = result.receipt
    selected, reason = (
        (result.contract, None) if isinstance(result, Resolved) else (None, result.reason)
    )
    return SessionExplanation(
        day,
        previous_day,
        receipt.cutoff,
        "resolved" if selected else "normal_null",
        selected,
        reason,
        receipt.rule,
        receipt.input_identities,
        result,
    )


def _candidate_records(day: date, trace: _Trace) -> list[CandidateExplanation]:
    ranking = trace.ranking
    scores: dict[int, float] = {}
    orders: dict[int, int] = {}
    reasons = [(r, "inactive_previous_session") for r in trace.inactive]
    reasons += [(r, "min_sessions_before_expiry") for r in trace.session_cut]
    if ranking is not None:
        reasons += list(ranking.excluded)
        for position, row in enumerate(ranking.ordered):
            orders[id(row)] = position + 1
            if ranking.scores:
                scores[id(row)] = ranking.scores[position]
    tie_score = scores.get(id(trace.winner)) if trace.winner is not None else None
    records = []
    entries = [(row, None) for row in (ranking.ordered if ranking else ())] + reasons
    for row, reason in entries:
        score = scores.get(id(row))
        records.append(
            CandidateExplanation(
                day,
                _consumer_symbol(row["symbol"]),
                row["listing_date"],
                row["maturity_date"],
                row.get("open_interest"),
                row.get("volume"),
                row.get("close"),
                score,
                orders.get(id(row)),
                reason,
                tie_score is not None
                and score == tie_score
                and sum(v == tie_score for v in scores.values()) > 1,
                row is trace.winner,
            )
        )
    records.sort(key=lambda c: (c.maturity_date, c.contract))
    return records


def _required_fields(marker: str, config: dict[str, Any]) -> set[str]:
    required = set()
    if marker in "%*" or "min_open_interest" in config:
        required.add("open_interest")
    if "min_volume" in config:
        required.add("volume")
    if marker in "$*":
        required.update(("volume", "close"))
    return required


@dataclass(frozen=True)
class FarRule:
    """Calendar-day maturity bounds relative to the session and its selected main."""

    target_days: int
    tolerance_days: int
    min_gap_days: int

    def __post_init__(self) -> None:
        limits = (self.target_days, self.tolerance_days, self.min_gap_days)
        if any(type(n) is not int or n < 0 for n in limits) or not self.min_gap_days:
            raise ValueError("invalid far maturity limits")


@dataclass(frozen=True)
class DailyLegRequest:
    """One active strategy consumer at a supplied session and decision cutoff."""

    day: date
    previous_day: date
    inputs: dict[str, Any]
    selector: str
    instance: str
    config: dict[str, Any] = dataclass_field(default_factory=dict)
    far_rule: FarRule | None = None


@dataclass(frozen=True)
class DailyLegs:
    main: Resolved | NormalNull | DataError
    far_rule: FarRule | None
    far: str | None
    reason: str | None


@dataclass(frozen=True)
class DailyLegPlan:
    cells: frozenset[CoverageCell]
    legs: tuple[DailyLegs, ...]


class FuturesUniverseFilter:
    selectors = ("%1", "@1", "$1", "*1")

    def __init__(self) -> None:
        self._daily = True
        self._catalog = daily_catalog

    def daily_leg_demand(self, requests: Iterable[DailyLegRequest]) -> DailyLegPlan:
        """Project active requests to physical bars, separately from selection evidence."""
        cells: set[CoverageCell] = set()
        legs = []
        for request in requests:
            _, marker, rank = parse_selector(request.selector)
            if (marker, rank) != ("%", 1):
                raise ValueError("expected a %1 selector")
            if {"target_days", "min_gap_days", "tolerance_days"} & request.config.keys():
                raise ValueError("declare maturity targets in far_rule")
            main, trace = self._evaluate(
                request.day,
                request.previous_day,
                request.inputs,
                request.selector,
                request.instance,
                request.config,
            )
            rule = request.far_rule
            if not isinstance(main, Resolved):
                reason = main.cause if isinstance(main, DataError) else main.reason
                legs.append(DailyLegs(main, rule, None, reason))
                continue
            cells.add(CoverageCell("future-bar", request.day, main.contract))
            far = None
            gap = None
            if rule is not None:
                assert trace.ranking is not None and trace.winner is not None
                ranked = rank_candidates(
                    list(trace.ranking.ordered),
                    request.day,
                    "@",
                    1,
                    {
                        "target_days": rule.target_days,
                        "tolerance_days": rule.tolerance_days,
                        "min_gap_days": rule.min_gap_days,
                    },
                    trace.winner["maturity_date"],
                )
                chosen = pick(ranked, 1)
                if chosen is None:
                    gap = "no contract in target maturity range"
                else:
                    far = _consumer_symbol(chosen["symbol"])
                    cells.add(CoverageCell("future-bar", request.day, far))
            legs.append(DailyLegs(main, rule, far, gap))
        return DailyLegPlan(frozenset(cells), tuple(legs))

    def ranked_window(
        self,
        sessions: Sequence[date],
        selector: str,
        *,
        contract_day_rows: Sequence[Mapping[str, Any]],
        contract_catalog_rows: Mapping[date, Sequence[Mapping[str, Any]]],
        cutoffs: Mapping[date, datetime],
        rule: Literal["ratio", "raw"],
        open_interest_min_days: int | None = None,
    ) -> PointInTimeWindow:
        """Build a ranked window from rows already admitted by the caller."""
        from joseph_dal._futures_market import _build_market_inputs

        product, marker, rank = parse_selector(selector)
        selection = f"{marker}{rank}"
        expected = "%" if open_interest_min_days is not None else "$"
        if selection[0] != expected or selection[1:] not in ("1", "2"):
            raise ValueError("selector is incompatible with ranked window")
        markets, mappings = _build_market_inputs(
            sessions, [product], contract_day_rows, contract_catalog_rows, cutoffs
        )
        return point_in_time_window(
            sessions,
            markets[product],
            int(selection[1:]),
            rule=rule,
            contract_products=mappings,
            open_interest_min_days=open_interest_min_days,
        )

    @staticmethod
    def matches_selector(selector: str) -> bool:
        return is_selector(selector)

    def expand(
        self, selectors: list[str], sessions: list[date], config: dict[str, Any]
    ) -> DataDemand:
        if "turnover" in config:
            raise ValueError("turnover configuration has been removed; use close times volume")
        if not _valid_config(config):
            raise ValueError("invalid filter configuration")
        products = {parse_selector(selector)[0] for selector in selectors if is_selector(selector)}
        return DataDemand(
            frozenset(
                CoverageCell("future-contract-catalog", session, product)
                for product in products
                for session in sessions
            )
        )

    def observation_demand(
        self,
        day: date,
        previous_day: date,
        catalog: Any,
        cutoff: datetime,
        selector: str,
        *,
        config: dict[str, Any] | None = None,
    ) -> DataDemand:
        if not is_selector(selector) or previous_day >= day or cutoff.utcoffset() is None:
            raise ValueError("invalid observation demand")
        product, marker, _ = parse_selector(selector)
        if self._daily and not _valid_config(config or {}):
            raise ValueError("invalid filter configuration")
        rows, _ = self._catalog(
            catalog, CoverageCell("future-contract-catalog", previous_day, product), cutoff
        )
        research = self._daily and is_research_catalog(
            catalog, CoverageCell("future-contract-catalog", previous_day, product)
        )
        seen: dict[str, dict[str, Any]] = {}
        cells = set()
        for row in rows:
            if not isinstance(row, dict) or row.get("product") != product:
                raise ValueError("invalid contract metadata")
            symbol, listing, maturity, known = (
                row.get(k) for k in ("symbol", "listing_date", "maturity_date", "known_at")
            )
            if (
                not isinstance(symbol, str)
                or not symbol
                or (type(listing) is not date and not (research and listing is None))
                or type(maturity) is not date
                or (listing is not None and maturity < listing)
                or not isinstance(known, datetime)
                or known.utcoffset() is None
                or known > cutoff
            ):
                raise ValueError("invalid contract metadata")
            if not _metadata_clocks_valid(row, cutoff):
                raise ValueError("invalid contract field clocks")
            physical = _consumer_symbol(symbol)
            if physical in seen and seen[physical] != row:
                raise ValueError("conflicting contract metadata")
            seen[physical] = row
            if (listing is None and maturity >= day) or (
                listing is not None and active(listing, maturity, previous_day, day)
            ):
                cells.add(
                    CoverageCell(
                        "future-bar" if self._daily else "contract-observation",
                        previous_day,
                        symbol,
                    )
                )
        if self._daily and not _required_fields(marker, config or {}):
            return DataDemand(frozenset())
        return DataDemand(frozenset(cells))

    def resolve(
        self,
        day: date,
        previous_day: date,
        admitted_inputs: dict[str, Any],
        selector: str,
        instance: str,
        config: dict[str, Any],
    ) -> Resolved | NormalNull | DataError:
        return self._evaluate(day, previous_day, admitted_inputs, selector, instance, config)[0]

    def explain_window(
        self,
        sessions: Iterable[tuple[date, date, dict[str, Any]]],
        selector: str,
        instance: str,
        config: dict[str, Any],
    ) -> WindowExplanation:
        """Explain each session from inputs the caller already admitted.

        Runs the same evaluation as ``resolve`` and reads only the supplied
        inputs; a rejected session reports ``resolve``'s cause and the others continue.
        """
        explained = []
        candidates = []
        for day, previous_day, admitted_inputs in sessions:
            result, trace = self._evaluate(
                day, previous_day, admitted_inputs, selector, instance, config
            )
            explained.append(_session_explanation(day, previous_day, result))
            candidates += _candidate_records(day, trace)
        return WindowExplanation(tuple(explained), tuple(candidates))

    def _evaluate(
        self,
        day: date,
        previous_day: date,
        admitted_inputs: dict[str, Any],
        selector: str,
        instance: str,
        config: dict[str, Any],
    ) -> tuple[Resolved | NormalNull | DataError, _Trace]:
        trace = _Trace()

        def error(cause: str) -> tuple[DataError, _Trace]:
            return DataError(day, instance, selector, cause), _Trace()

        try:
            product, marker, rank = parse_selector(selector)
        except ValueError:
            return error("invalid selector")
        rule = f"{marker}{rank}"
        if "turnover" in config:
            return error("turnover configuration has been removed; use close times volume")
        if not _valid_config(config):
            return error("invalid filter configuration")
        cutoff = admitted_inputs.get("cutoff")
        if not isinstance(cutoff, datetime) or cutoff.utcoffset() is None or previous_day >= day:
            return error("incomplete admitted evidence")
        try:
            rows, identities = self._catalog(
                admitted_inputs["catalog"],
                CoverageCell("future-contract-catalog", previous_day, product),
                cutoff,
            )
        except Exception:  # noqa: BLE001 - provider errors must not leak sensitive details
            return error("incomplete admitted evidence")
        research = self._daily and is_research_catalog(
            admitted_inputs["catalog"],
            CoverageCell("future-contract-catalog", previous_day, product),
        )
        required = _required_fields(marker, config)
        if any(
            not isinstance(row, dict)
            or row.get("product") != product
            or not isinstance(row.get("symbol"), str)
            or not row["symbol"]
            for row in rows
        ):
            return error("invalid contract metadata")
        seen: dict[str, dict[str, Any]] = {}
        candidates = []
        for row in rows:
            symbol, listing, maturity, known = (
                row.get(k) for k in ("symbol", "listing_date", "maturity_date", "known_at")
            )
            if (
                (type(listing) is not date and not (research and listing is None))
                or type(maturity) is not date
                or (listing is not None and maturity < listing)
            ):
                return error("missing contract metadata")
            if not isinstance(known, datetime) or known.utcoffset() is None or known > cutoff:
                return error("late or missing observation")
            if not _metadata_clocks_valid(row, cutoff):
                return error("late or missing metadata field")
            physical = _consumer_symbol(symbol)
            if physical in seen:
                if seen[physical] != row:
                    return error("conflicting contract observations")
                continue
            seen[physical] = row
            if (listing is None and maturity >= day) or (
                listing is not None and active(listing, maturity, previous_day, day)
            ):
                candidates.append(row)
            else:
                trace.inactive.append(row)
        cells = frozenset(
            CoverageCell(
                "future-bar" if self._daily else "contract-observation", previous_day, row["symbol"]
            )
            for row in candidates
        )
        observations = {}
        if cells and required:
            try:
                if self._daily:
                    bars = admitted_inputs.get("daily_bars")
                    if not isinstance(bars, DailyBars):
                        return error("missing admitted daily bars")
                    obs_rows, obs_identities = bars.observations(cells, identities)
                else:
                    obs_rows, obs_identities = admitted_observations(
                        admitted_inputs.get("observations"), cells
                    )
                identities += obs_identities
                for obs in obs_rows:
                    symbol = obs["symbol"]
                    if symbol in observations:
                        return error("conflicting contract observations")
                    observations[symbol] = obs
            except Exception:  # noqa: BLE001 - provider errors must not leak sensitive details
                return error("incomplete admitted evidence")
        session_limit = config.get("min_sessions_before_expiry")
        if session_limit is not None and candidates:
            calendar = admitted_inputs.get("calendar")
            if (
                not isinstance(calendar, (tuple, list))
                or any(type(d) is not date for d in calendar)
                or day not in calendar
                or any(x >= y for x, y in pairwise(calendar))
            ):
                return error("invalid trading calendar")
            # More than N remaining sessions iff expiry reaches session N+1.
            index = calendar.index(day) + session_limit + 1
            if index >= len(calendar):
                if any(row["maturity_date"] > calendar[-1] for row in candidates):
                    return error("insufficient trading calendar")
                trace.session_cut.extend(candidates)
                candidates = []
                identities += ("calendar_end:" + calendar[-1].isoformat(),)
            else:
                minimum = calendar[index]
                trace.session_cut.extend(
                    row for row in candidates if row["maturity_date"] < minimum
                )
                candidates = [row for row in candidates if row["maturity_date"] >= minimum]
                identities += ("minimum_expiry:" + minimum.isoformat(),)
        receipt = Receipt(
            "futures",
            rule,
            selector,
            instance,
            tuple(sorted((str(k), str(v)) for k, v in config.items())),
            tuple(sorted(identities)),
            day,
            previous_day,
            cutoff,
            version("joseph-dal"),
            Selection(
                product,
                tuple(sorted(config.items())),
                (marker, "ascending" if marker == "@" else "descending", "maturity_symbol"),
                f"point({rank})",
            ),
        )
        eligible = []
        for row in candidates:
            symbol = row["symbol"]
            row = dict(row)
            for field in required:
                field_data = observations.get(symbol, {}).get(field)
                if not isinstance(field_data, dict):
                    return error("missing or invalid " + field)
                known_at = field_data.get("known_at")
                value = field_data.get("value")
                if (
                    not isinstance(known_at, datetime)
                    or known_at.utcoffset() is None
                    or known_at > cutoff
                    or not isinstance(value, (int, float))
                    or isinstance(value, bool)
                    or not 0 <= value < math.inf
                ):
                    return error("missing or invalid " + field)
                row[field] = value
            eligible.append(row)
        try:
            near_ranking = rank_candidates(eligible, day, "@", 1, config)
            trace.ranking = near_ranking
            if pick(near_ranking, 1) is None:
                return NormalNull("no eligible contracts", receipt), trace
            near = near_ranking.ordered[0]
            if rule == "@2" and "target_days" in config:
                options = dict(config, min_gap_days=max(1, config.get("min_gap_days", 1)))
                trace.ranking = rank_candidates(
                    eligible, day, "@", 1, options, near["maturity_date"]
                )
                trace.winner = pick(trace.ranking, 1)
                if trace.winner is None:
                    return NormalNull("no contract in target maturity range", receipt), trace
            else:
                trace.ranking = rank_candidates(eligible, day, marker, rank, config)
                trace.winner = pick(trace.ranking, rank)
                if trace.winner is None:
                    return NormalNull("requested rank unavailable", receipt), trace
        except ValueError:
            return error("invalid ranking inputs")
        except ArithmeticError:
            return error("invalid ranking inputs")
        return Resolved(_consumer_symbol(trace.winner["symbol"]), receipt), trace
