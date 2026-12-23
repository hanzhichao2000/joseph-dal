"""Pure futures selection primitives."""

import re
from collections.abc import Callable
from dataclasses import dataclass
from datetime import date
from math import isfinite
from statistics import fmean, pstdev
from typing import Annotated, Any, Self, TypeVar

from joseph_api.enums import Exchange
from joseph_api.symbol_utils import extract_variety_and_date, validate_symbol_contract
from pydantic import (
    BaseModel,
    ConfigDict,
    Field,
    StringConstraints,
    field_validator,
    model_validator,
)

_T = TypeVar("_T")


def active(listed: date, expiry: date, listing_day: date, expiry_day: date) -> bool:
    return listed <= listing_day and expiry >= expiry_day


def order_scores(candidates: list[_T], scores: list[float]) -> list[_T]:
    if len(candidates) != len(scores):
        raise ValueError("candidate and score counts differ")
    return [candidates[i] for i in sorted(range(len(scores)), key=scores.__getitem__, reverse=True)]


@dataclass(frozen=True)
class Selection:
    universe: str
    filter: tuple[tuple[str, Any], ...]
    rank_by: tuple[str, str, str]
    rank_spec: str
    confirm: None = None


def select(
    rows: list[dict[str, Any]],
    day: date,
    marker: str,
    rank: int,
    config: dict[str, Any],
    reference: date | None = None,
    *,
    reject_ties: bool = False,
    validate: Callable[[dict[str, Any]], None] | None = None,
) -> dict[str, Any] | None:
    if "turnover" in config:
        raise ValueError("turnover configuration has been removed; use close times volume")
    eligible = [
        r
        for r in rows
        if ("min_volume" not in config or r["volume"] >= config["min_volume"])
        and ("min_open_interest" not in config or r["open_interest"] >= config["min_open_interest"])
        and (
            "min_days_before_expiry" not in config
            or (r["maturity_date"] - day).days > config["min_days_before_expiry"]
        )
    ]
    eligible.sort(key=lambda r: (r["maturity_date"], r["symbol"]))
    if reference is not None:
        target = config["target_days"]
        eligible = [
            r
            for r in eligible
            if (r["maturity_date"] - reference).days >= config["min_gap_days"]
            and abs((r["maturity_date"] - day).days - target) <= config["tolerance_days"]
        ]
        return min(
            eligible,
            key=lambda r: (abs((r["maturity_date"] - day).days - target), r["symbol"]),
            default=None,
        )
    if rank > len(eligible):
        return None
    if validate is not None:
        for row in eligible:
            validate(row)
    if marker == "%":
        eligible = order_scores(eligible, [r["open_interest"] for r in eligible])
    elif marker in "$*":
        amounts = [r["close"] * r["volume"] for r in eligible]
        if not all(map(isfinite, amounts)):
            raise ValueError("invalid turnover")
        scores = amounts
        if marker == "*" and eligible:
            oi = [r["open_interest"] for r in eligible]
            om, am, os, a_s = fmean(oi), fmean(amounts), pstdev(oi), pstdev(amounts)
            scores = [
                (0 if os == 0 else (o - om) / os) + (0 if a_s == 0 else (a - am) / a_s)
                for o, a in zip(oi, amounts)
            ]
        eligible = order_scores(eligible, scores)
        if reject_ties and scores.count(sorted(scores, reverse=True)[rank - 1]) > 1:
            raise ValueError("tied_rank")
    return eligible[rank - 1]


_NAME = Annotated[str, StringConstraints(pattern=r"^[A-Za-z0-9][A-Za-z0-9_.-]*$", strict=True)]


def parse_selector(symbol: str) -> tuple[str, str, int]:
    match = re.fullmatch(r"([^\s%@$*]+)([%@$*][1-9][0-9]*)", symbol)
    if match is None:
        raise ValueError("invalid selector")
    product, selection = match.groups()
    return product, selection[0], int(selection[1:])


def is_selector(symbol: str) -> bool:
    try:
        parse_selector(symbol)
    except ValueError:
        return False
    return True


class UniverseItem(BaseModel):
    model_config = ConfigDict(extra="forbid")
    symbol: str = Field(min_length=1)
    name: str | None = Field(default=None, min_length=1)
    index: str | None = None
    role: str | None = None

    @field_validator("symbol")
    @classmethod
    def validate_symbol(cls, value: str) -> str:
        if any(marker in value for marker in "%@$*") and not is_selector(value):
            raise ValueError(f"invalid selector: {value}")
        exchange, suffix = validate_symbol_contract(value)
        if exchange == Exchange.UNKNOWN or not suffix or any(ch.isspace() for ch in value):
            raise ValueError(
                "symbol requires a known exchange, a nonblank suffix and no whitespace"
            )
        return value


def _product(symbol: str) -> str:
    if is_selector(symbol):
        return parse_selector(symbol)[0]
    exchange, suffix = validate_symbol_contract(symbol)
    try:
        variety, _ = extract_variety_and_date(suffix)
    except ValueError:
        return symbol
    return f"{exchange.value}.{variety}" if exchange != Exchange.UNKNOWN and variety else symbol


class UniverseSymbolsConfig(BaseModel):
    model_config = ConfigDict(extra="forbid")
    symbols: list[UniverseItem] = Field(min_length=1)
    allow_duplicate_products: bool = Field(default=False, strict=True)
    filters: dict[_NAME, dict[str, Any]] = Field(default_factory=dict)
    plugins: list[_NAME] = Field(default_factory=list)

    @model_validator(mode="after")
    def check_symbols(self) -> Self:
        symbols = [item.symbol for item in self.symbols]
        if len(set(symbols)) != len(symbols):
            raise ValueError("duplicate Universe symbol")
        by_product: dict[str, str] = {}
        for symbol in symbols:
            product = _product(symbol)
            if not self.allow_duplicate_products and product in by_product:
                raise ValueError(
                    f"duplicate futures product {product} in universe.symbols: "
                    f"{by_product[product]} and {symbol}"
                )
            by_product[product] = symbol
        if len(self.plugins) != len(set(self.plugins)):
            raise ValueError("duplicate Universe plugin activation")
        if self.filters.keys() - set(self.plugins) - {"futures", "spot"}:
            raise ValueError("filters require an activated Universe plugin")
        if self.filters.get("spot"):
            raise ValueError("filters.spot is not implemented")
        for options in self.filters.values():
            if "turnover" in options:
                raise ValueError("turnover configuration has been removed; use close times volume")
            for key in (
                "min_volume",
                "min_open_interest",
                "min_days_before_expiry",
                "min_sessions_before_expiry",
            ):
                if key in options:
                    value = options[key]
                    if key == "min_sessions_before_expiry" and type(value) is not int:
                        raise ValueError(
                            "min_sessions_before_expiry must be a non-negative integer"
                        )
                    if (
                        type(value) not in (int, float)
                        or value < 0
                        or (type(value) is float and not isfinite(value))
                    ):
                        raise ValueError(f"{key} must be a non-negative number")
        return self
