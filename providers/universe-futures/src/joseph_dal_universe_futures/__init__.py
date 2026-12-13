"""Pure futures Universe filter over admitted daily inputs."""

from __future__ import annotations

import math
import re
from datetime import date, datetime
from importlib.metadata import version
from statistics import fmean, pstdev
from typing import Any

from joseph_dal.coverage import CoverageCell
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


class FuturesUniverseFilter:
    selectors = ("%1", "@1", "$1", "*1")

    def expand(
        self, selectors: list[str], sessions: list[date], config: dict[str, Any]
    ) -> DataDemand:
        products = {selector[:-2] for selector in selectors if selector[-2:] in self.selectors}
        return DataDemand(
            frozenset(
                CoverageCell("contract-catalog", session, product)
                for product in products
                for session in sessions
            )
        )

    def observation_demand(
        self, day: date, previous_day: date, catalog: Any, cutoff: datetime, selector: str
    ) -> DataDemand:
        if (
            selector[-2:] not in self.selectors
            or not selector[:-2]
            or previous_day >= day
            or cutoff.utcoffset() is None
        ):
            raise ValueError("invalid observation demand")
        rows, _ = admitted_catalog(
            catalog, CoverageCell("contract-catalog", previous_day, selector[:-2]), cutoff
        )
        seen: dict[str, dict[str, Any]] = {}
        cells = set()
        for row in rows:
            if not isinstance(row, dict) or row.get("product") != selector[:-2]:
                raise ValueError("invalid contract metadata")
            symbol, listing, maturity, known = (
                row.get(k) for k in ("symbol", "listing_date", "maturity_date", "known_at")
            )
            if (
                not isinstance(symbol, str)
                or not symbol
                or not isinstance(listing, date)
                or not isinstance(maturity, date)
                or not isinstance(known, datetime)
                or known.utcoffset() is None
                or known > cutoff
            ):
                raise ValueError("invalid contract metadata")
            if not _metadata_clocks_valid(row, cutoff):
                raise ValueError("invalid contract field clocks")
            if symbol in seen and seen[symbol] != row:
                raise ValueError("conflicting contract metadata")
            seen[symbol] = row
            if listing <= previous_day and maturity >= day:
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
        rule = selector[-2:]

        def error(cause: str) -> DataError:
            return DataError(day, instance, selector, cause)

        if rule not in self.selectors or not selector[:-2]:
            return error("invalid selector")
        allowed = {"min_volume", "min_open_interest", "min_days_before_expiry"}
        if config.keys() - allowed:
            return error("invalid filter configuration")
        for key, value in config.items():
            if (
                type(value) not in (int, float)
                or not math.isfinite(value)
                or value < 0
                or (key == "min_days_before_expiry" and type(value) is not int)
            ):
                return error("invalid filter configuration")
        cutoff = admitted_inputs.get("cutoff")
        if not isinstance(cutoff, datetime) or cutoff.utcoffset() is None or previous_day >= day:
            return error("incomplete admitted evidence")
        try:
            rows, identities = admitted_catalog(
                admitted_inputs.get("catalog"),
                CoverageCell("contract-catalog", previous_day, selector[:-2]),
                cutoff,
            )
        except Exception:  # noqa: BLE001 - provider errors must not leak sensitive details
            return error("incomplete admitted evidence")
        required = set()
        if rule in ("%1", "*1") or "min_open_interest" in config:
            required.add("open_interest")
        if rule in ("$1", "*1") or "min_volume" in config:
            required.add("volume")
        if rule in ("$1", "*1"):
            required.add("close")
        if any(
            not isinstance(row, dict)
            or row.get("product") != selector[:-2]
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
            if not isinstance(listing, date) or not isinstance(maturity, date):
                return error("missing contract metadata")
            if not isinstance(known, datetime) or known.utcoffset() is None or known > cutoff:
                return error("late or missing observation")
            if not _metadata_clocks_valid(row, cutoff):
                return error("late or missing metadata field")
            if symbol in seen:
                if seen[symbol] != row:
                    return error("conflicting contract observations")
                continue
            seen[symbol] = row
            if listing <= previous_day and maturity >= day:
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
            version("joseph-dal-universe-futures"),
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
                    or not math.isfinite(value)
                    or value < 0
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
        if rule == "@1":
            winner = eligible[0]
        elif rule == "%1":
            winner = max(eligible, key=lambda r: r["open_interest"])
        elif rule == "$1":
            winner = max(eligible, key=lambda r: r["close"] * r["volume"])
        else:
            oi = [r["open_interest"] for r in eligible]
            amount = [r["close"] * r["volume"] for r in eligible]
            om, am, os, a_s = fmean(oi), fmean(amount), pstdev(oi), pstdev(amount)
            scores = [
                (0 if os == 0 else (o - om) / os) + (0 if a_s == 0 else (a - am) / a_s)
                for o, a in zip(oi, amount)
            ]
            winner = eligible[max(range(len(scores)), key=lambda i: scores[i])]
        return Resolved(_consumer_symbol(winner["symbol"]), receipt)
