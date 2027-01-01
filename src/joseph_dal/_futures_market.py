"""Construct physical price inputs from caller-supplied admitted rows."""

import json
from collections.abc import Mapping, Sequence
from datetime import date, datetime
from hashlib import sha256
from typing import Any, cast

from joseph_dal.ranked_futures import (
    Contract,
    ContractBar,
    ContractMapping,
    MarketDay,
    RankedFuturesError,
)


def _digest(value: Any) -> str:
    return sha256(json.dumps(value, sort_keys=True, default=str).encode()).hexdigest()


def _day(value: date | str) -> date:
    return date.fromisoformat(value) if isinstance(value, str) else value


def _clock(value: datetime | str) -> datetime:
    return datetime.fromisoformat(value) if isinstance(value, str) else value


def _field_clocks(row: Mapping[str, Any]) -> dict[str, datetime | None]:
    """Use the strictest clock when both admitted clock maps name a field."""
    result: dict[str, datetime | None] = {}
    for key in ("availability", "field_known_at"):
        clocks = row.get(key) or {}
        for field, value in clocks.items():
            clock = _clock(value) if value is not None else None
            previous = result.get(field)
            if (
                (field in result and previous is None)
                or not isinstance(clock, datetime)
                or clock.utcoffset() is None
            ):
                result[field] = None
            elif previous is None or clock > previous:
                result[field] = clock
    return result


def _build_market_inputs(
    sessions: Sequence[date],
    products: Sequence[str],
    contract_day_rows: Sequence[Mapping[str, Any]],
    contract_catalog_rows: Mapping[date, Sequence[Mapping[str, Any]]],
    cutoffs: Mapping[date, datetime],
    *,
    research_members: Mapping[str, date] | None = None,
) -> tuple[dict[str, dict[date, MarketDay]], dict[date, ContractMapping]]:
    """Build session markets and contract mappings without selecting contracts."""
    markets: dict[str, dict[date, MarketDay]] = {product: {} for product in products}
    mappings: dict[date, ContractMapping] = {}
    for day in sessions:
        cutoff = cutoffs.get(day)
        if not isinstance(cutoff, datetime) or cutoff.utcoffset() is None or cutoff.date() != day:
            raise RankedFuturesError(day, "invalid_cutoff")
        catalog_rows = []
        for row in contract_catalog_rows.get(day, ()):
            if not isinstance(row.get("product"), str):
                raise RankedFuturesError(day, "invalid_listing")
            if row["product"] not in products:
                continue
            if any(
                row.get(field) is None
                and not (
                    field == "listing_date"
                    and research_members is not None
                    and len(sessions) == 1
                    and "listing_date" in row.get("missing", ())
                    and row.get("symbol") in research_members
                    and research_members[row["symbol"]] == row.get("maturity_date")
                )
                for field in (
                    "symbol",
                    "product",
                    "listing_date",
                    "maturity_date",
                    "day",
                    "known_at",
                )
            ):
                raise RankedFuturesError(day, "invalid_listing", str(row.get("symbol", "")))
            if _day(cast(Any, row["day"])) != day:
                raise RankedFuturesError(day, "wrong_day", str(row["symbol"]))
            clocks = _field_clocks(row)
            for field in ("symbol", "product", "listing_date", "maturity_date", "day"):
                clock = clocks.get(field, row["known_at"])
                clock = _clock(clock) if clock is not None else None
                if not isinstance(clock, datetime) or clock.utcoffset() is None:
                    raise RankedFuturesError(day, "unverified", str(row["symbol"]), field)
                if clock > cutoff:
                    raise RankedFuturesError(day, "late", str(row["symbol"]), field)
            catalog_rows.append(row)
        if catalog_rows:
            pairs = sorted(
                (cast(Any, row.get("symbol")), cast(Any, row.get("product")))
                for row in catalog_rows
            )
            mappings[day] = ContractMapping(
                dict(pairs),
                max(_clock(cast(Any, row.get("known_at"))) for row in catalog_rows),
                _digest(pairs),
            )
        for product in products:
            rows = [row for row in catalog_rows if cast(Any, row.get("product")) == product]
            daily_rows = [
                row
                for row in contract_day_rows
                if cast(Any, row.get("product")) == product
                and cast(Any, row.get("day")) is not None
                and _day(cast(Any, row.get("day"))) == day
            ]
            if not rows:
                continue
            roster_rows = sorted(rows, key=lambda row: cast(Any, row.get("symbol")))
            roster = tuple(
                Contract(
                    cast(Any, row.get("symbol")),
                    _day(cast(Any, row.get("listing_date"))),
                    _day(cast(Any, row.get("maturity_date"))),
                )
                for row in roster_rows
            )
            bars = []
            for row in daily_rows:
                if (
                    cast(Any, row.get("product")) != product
                    or _day(cast(Any, row.get("day"))) != day
                ):
                    continue
                if any(row.get(field) is None for field in ("amount", "known_at")):
                    continue
                bars.append(
                    ContractBar(
                        symbol=cast(Any, row.get("symbol")),
                        day=day,
                        open=cast(Any, row.get("open")),
                        high=cast(Any, row.get("high")),
                        low=cast(Any, row.get("low")),
                        close=cast(Any, row.get("close")),
                        volume=cast(Any, row.get("volume")),
                        amount=cast(Any, row.get("amount")),
                        known_at=_clock(cast(Any, row.get("known_at"))),
                        source_digest=cast(Any, row.get("source_digest"))
                        if "source_digest" in row
                        else _digest(row),
                        open_interest=cast(Any, row.get("open_interest")),
                        availability=_field_clocks(row),
                    )
                )
            bars.sort(key=lambda bar: bar.symbol)
            roster_known_at = max(_clock(cast(Any, row.get("known_at"))) for row in roster_rows)
            roster_digest = _digest(
                [
                    (
                        cast(Any, row.get("symbol")),
                        _day(cast(Any, row.get("listing_date"))),
                        _day(cast(Any, row.get("maturity_date"))),
                        _digest(row),
                    )
                    for row in roster_rows
                ]
            )
            markets[product][day] = MarketDay(
                product,
                day,
                cutoff,
                roster,
                roster_known_at,
                roster_digest,
                tuple(bars),
            )
    return markets, mappings
