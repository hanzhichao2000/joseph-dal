"""Pure futures Universe filter over admitted daily inputs."""

from __future__ import annotations

import math
import re
from collections.abc import Mapping, Sequence
from datetime import date, datetime
from importlib.metadata import version
from itertools import pairwise
from statistics import fmean, pstdev
from typing import Any, Literal

from joseph_dal._futures_selection import active, order_scores
from joseph_dal.coverage import CoverageCell
from joseph_dal.ranked_futures import PointInTimeWindow, point_in_time_window
from joseph_dal.universe_filter import (
    DataDemand,
    DataError,
    NormalNull,
    Receipt,
    Resolved,
    admitted_catalog,
    admitted_observations,
)


def _consumer_symbol(symbol: str) -> str:
    match = re.fullmatch(r"([A-Z]{1,3}[0-9]{4})\.CFE", symbol)
    return f"CFFEX.{match.group(1)}" if match else symbol


def _metadata_clocks_valid(row: dict[str, Any], cutoff: datetime) -> bool:
    clocks = row.get("field_known_at")
    if not isinstance(clocks, dict):
        return False
    for field in ("symbol", "product", "listing_date", "maturity_date"):
        clock = clocks.get(field)
        if not isinstance(clock, datetime) or clock.utcoffset() is None or clock > cutoff:
            return False
    return True


_SELECTOR = re.compile(r"([^\s%@$*]+)([%@$*][1-9][0-9]*)")


def _valid_config(config: dict[str, Any]) -> bool:
    integer_options = {
        "min_days_before_expiry",
        "min_sessions_before_expiry",
        "target_days",
        "tolerance_days",
        "min_gap_days",
    }
    if config.keys() - integer_options - {"min_volume", "min_open_interest", "turnover"}:
        return False
    if ("target_days" in config) != ("tolerance_days" in config):
        return False
    if "min_gap_days" in config and "target_days" not in config:
        return False
    for key, value in config.items():
        if key == "turnover":
            if value not in ("reported", "close_volume"):
                return False
        elif key in integer_options:
            if type(value) is not int or value < 0:
                return False
        elif type(value) not in (int, float) or not 0 <= value < math.inf:
            return False
    return True


def _ranked(eligible: list[dict[str, Any]], marker: str, turnover: str) -> list[dict[str, Any]]:
    # Stable sort keeps the maturity and symbol tie break for every selector.
    if marker == "@":
        return eligible
    if marker == "%":
        return order_scores(eligible, [r["open_interest"] for r in eligible])

    amounts = [
        r["amount"] if turnover == "reported" else r["close"] * r["volume"] for r in eligible
    ]
    if not all(map(math.isfinite, amounts)):
        raise ValueError("invalid turnover")
    scores = amounts
    if marker == "*":
        oi = [r["open_interest"] for r in eligible]
        om, am, os, a_s = fmean(oi), fmean(amounts), pstdev(oi), pstdev(amounts)
        scores = [
            (0 if os == 0 else (o - om) / os) + (0 if a_s == 0 else (a - am) / a_s)
            for o, a in zip(oi, amounts)
        ]
    return order_scores(eligible, scores)


class FuturesUniverseFilter:
    selectors = ("%1", "@1", "$1", "*1")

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

        match = _SELECTOR.fullmatch(selector)
        if match is None:
            raise ValueError("invalid selector")
        product, selection = match.groups()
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
        return _SELECTOR.fullmatch(selector) is not None

    def expand(
        self, selectors: list[str], sessions: list[date], config: dict[str, Any]
    ) -> DataDemand:
        if not _valid_config(config):
            raise ValueError("invalid filter configuration")
        products = {m[1] for selector in selectors if (m := _SELECTOR.fullmatch(selector))}
        return DataDemand(
            frozenset(
                CoverageCell("future-contract-catalog", session, product)
                for product in products
                for session in sessions
            )
        )

    def observation_demand(
        self, day: date, previous_day: date, catalog: Any, cutoff: datetime, selector: str
    ) -> DataDemand:
        match = _SELECTOR.fullmatch(selector)
        if not match or previous_day >= day or cutoff.utcoffset() is None:
            raise ValueError("invalid observation demand")
        product = match[1]
        rows, _ = admitted_catalog(
            catalog, CoverageCell("future-contract-catalog", previous_day, product), cutoff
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
                or type(listing) is not date
                or type(maturity) is not date
                or maturity < listing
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
            if active(listing, maturity, previous_day, day):
                cells.add(CoverageCell("contract-observation", previous_day, symbol))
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
        def error(cause: str) -> DataError:
            return DataError(day, instance, selector, cause)

        match = _SELECTOR.fullmatch(selector)
        if not match:
            return error("invalid selector")
        product, rule = match.groups()
        marker = rule[0]
        if not _valid_config(config):
            return error("invalid filter configuration")
        turnover = config.get("turnover", "close_volume")
        if marker in "$*":
            config = dict(config, turnover=turnover)
        cutoff = admitted_inputs.get("cutoff")
        if not isinstance(cutoff, datetime) or cutoff.utcoffset() is None or previous_day >= day:
            return error("incomplete admitted evidence")
        try:
            rows, identities = admitted_catalog(
                admitted_inputs.get("catalog"),
                CoverageCell("future-contract-catalog", previous_day, product),
                cutoff,
            )
        except Exception:  # noqa: BLE001 - provider errors must not leak sensitive details
            return error("incomplete admitted evidence")
        required = set()
        if marker in "%*" or "min_open_interest" in config:
            required.add("open_interest")
        if "min_volume" in config:
            required.add("volume")
        if marker in "$*":
            required.update(("amount",) if turnover == "reported" else ("volume", "close"))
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
            if type(listing) is not date or type(maturity) is not date or maturity < listing:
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
            if active(listing, maturity, previous_day, day):
                candidates.append(row)
        cells = frozenset(
            CoverageCell("contract-observation", previous_day, row["symbol"]) for row in candidates
        )
        observations = {}
        if cells and required:
            try:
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
                candidates = []
                identities += ("calendar_end:" + calendar[-1].isoformat(),)
            else:
                minimum = calendar[index]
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
        )
        eligible = []
        for row in candidates:
            symbol, maturity = row["symbol"], row["maturity_date"]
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
            if (
                "min_volume" in config
                and row["volume"] < config["min_volume"]
                or "min_open_interest" in config
                and row["open_interest"] < config["min_open_interest"]
                or "min_days_before_expiry" in config
                and (maturity - day).days <= config["min_days_before_expiry"]
            ):
                continue
            eligible.append(row)
        if not eligible:
            return NormalNull("no eligible contracts", receipt)
        eligible.sort(key=lambda r: (r["maturity_date"], r["symbol"]))
        if rule == "@2" and "target_days" in config:
            near = eligible[0]["maturity_date"]

            def distance(contract: dict[str, Any]) -> int:
                maturity: date = contract["maturity_date"]
                target: int = config["target_days"]
                return abs((maturity - day).days - target)

            far = [
                r
                for r in eligible[1:]
                if (r["maturity_date"] - near).days >= max(1, config.get("min_gap_days", 1))
                and distance(r) <= config["tolerance_days"]
            ]
            if not far:
                return NormalNull("no contract in target maturity range", receipt)
            winner = min(far, key=distance)
        else:
            if len(rule[1:]) > len(str(len(eligible))) or int(rule[1:]) > len(eligible):
                return NormalNull("requested rank unavailable", receipt)
            try:
                winner = _ranked(eligible, marker, turnover)[int(rule[1:]) - 1]
            except (ArithmeticError, ValueError):
                return error("invalid ranking inputs")
        return Resolved(_consumer_symbol(winner["symbol"]), receipt)
