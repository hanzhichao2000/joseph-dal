"""Request-scoped canonical contract binding supplied to plugin ``fetch``.

A lookup returns ``None`` when the binding has no entry for the requested
product/day or day, and returns ``()`` when the bound roster is explicitly empty.
The carrier is bound with a ContextVar so ``FetchRows`` and lazy row consumption
share the same binding without changing the fetch protocol signature.
"""

from __future__ import annotations

import json
import re
from collections.abc import Iterable, Iterator, Mapping
from contextlib import contextmanager
from contextvars import ContextVar
from dataclasses import dataclass, field
from datetime import date
from hashlib import sha256
from pathlib import Path
from types import MappingProxyType
from typing import Any

from joseph_api.symbol_utils import validate_symbol_contract

from joseph_dal.coverage import CoverageCell
from joseph_dal.exceptions import ConfigError


@dataclass(frozen=True)
class ManifestRef:
    """External pin for one fixed manifest file and its role references."""

    path: Path
    sha256: str

    def __post_init__(self) -> None:
        if not isinstance(self.path, (str, Path)) or not str(self.path).strip():
            raise ConfigError("manifest path must be a non-empty path")
        path = Path(self.path)
        if str(path) == ".":
            raise ConfigError("manifest path must name a manifest file")
        if (
            not isinstance(self.sha256, str)
            or re.fullmatch(r"[0-9a-fA-F]{64}", self.sha256) is None
        ):
            raise ConfigError("manifest sha256 must be a 64-character hex digest")
        object.__setattr__(self, "path", path)


def coerce_manifest_ref(value: Any) -> ManifestRef:
    if isinstance(value, ManifestRef):
        return value
    if isinstance(value, Mapping):
        if set(value) != {"path", "sha256"}:
            raise ConfigError("manifest requires exactly path and sha256")
        return ManifestRef(path=value["path"], sha256=value["sha256"])
    raise ConfigError("manifest must be a ManifestRef or a path/sha256 mapping")


def check_manifest_pin(value: Any, pins: tuple[Any, Any, Any, Any]) -> ManifestRef:
    """Validate one manifest ref and its exclusivity against the four legacy pin slots."""
    ref = coerce_manifest_ref(value)
    names = ("revisions", "replay_manifests", "lake_snapshots", "expected_records")
    mixed = [name for name, item in zip(names, pins, strict=True) if item]
    if mixed:
        raise ConfigError("manifest cannot be combined with " + ", ".join(mixed))
    return ref


def is_canonical_product_name(value: Any) -> bool:
    if not isinstance(value, str):
        return False
    try:
        exchange, suffix = validate_symbol_contract(value)
    except ValueError:
        return False
    return exchange.value != "UNKNOWN" and suffix.isascii() and suffix.isalpha()


def row_contract_name(cell: CoverageCell, row: Mapping[str, Any]) -> str:
    raw_symbol = row.get("symbol")
    return raw_symbol if isinstance(raw_symbol, str) and raw_symbol else (cell.symbol or "")


def _contract_tuple(values: Iterable[str]) -> tuple[str, ...]:
    if isinstance(values, (str, bytes)) or not isinstance(values, Iterable):
        raise TypeError("contract binding entries must be iterable contract names")
    contracts = tuple(dict.fromkeys(values))
    if any(not isinstance(item, str) or not item for item in contracts):
        raise ValueError("contract binding contracts must be nonempty strings")
    return contracts


@dataclass(frozen=True)
class ContractBinding:
    """Canonical physical contract rosters by (product, day) and optionally by day."""

    by_product_day: Mapping[tuple[str, date], tuple[str, ...]] = field(default_factory=dict)
    by_day: Mapping[date, tuple[str, ...]] = field(default_factory=dict)

    def __post_init__(self) -> None:
        by_product_day: dict[tuple[str, date], tuple[str, ...]] = {}
        day_unions: dict[date, list[str]] = {}
        for key, values in self.by_product_day.items():
            if not isinstance(key, tuple) or len(key) != 2:
                raise ValueError("contract binding keys must be (product, day) pairs")
            product, day = key
            if not isinstance(product, str) or not product or type(day) is not date:
                raise ValueError("contract binding keys must be (nonempty product, date) pairs")
            contracts = _contract_tuple(values)
            by_product_day[(product, day)] = contracts
            union = day_unions.setdefault(day, [])
            for contract in contracts:
                if contract not in union:
                    union.append(contract)
        by_day: dict[date, tuple[str, ...]] = {
            day: tuple(sorted(values)) for day, values in day_unions.items()
        }
        for day, values in self.by_day.items():
            if type(day) is not date:
                raise ValueError("contract binding by_day keys must be dates")
            by_day[day] = _contract_tuple(values)
        object.__setattr__(self, "by_product_day", MappingProxyType(by_product_day))
        object.__setattr__(self, "by_day", MappingProxyType(by_day))

    def for_product(self, product: str, day: date) -> tuple[str, ...] | None:
        return self.by_product_day.get((product, day))

    def for_day(self, day: date) -> tuple[str, ...] | None:
        return self.by_day.get(day)

    def for_cell(self, cell: CoverageCell) -> tuple[str, ...] | None:
        if cell.day is None:
            return None
        if cell.symbol is None or cell.capability_id == "execution-costs":
            return self.for_day(cell.day)
        return self.for_product(cell.symbol, cell.day)

    def get(self, cell: CoverageCell) -> tuple[str, ...] | None:
        return self.for_cell(cell)

    def summary(self) -> dict[str, Any]:
        ordered = sorted(
            self.by_product_day.items(),
            key=lambda item: (item[0][0], item[0][1].isoformat()),
        )
        canonical = [
            [product, day.isoformat(), list(contracts)] for (product, day), contracts in ordered
        ]
        digest = sha256(json.dumps(canonical, separators=(",", ":")).encode("utf-8")).hexdigest()
        return {
            "products": sorted({product for product, _ in self.by_product_day}),
            "days": sorted(day.isoformat() for day in self.by_day),
            "product_day_count": len(ordered),
            "day_counts": {
                day.isoformat(): len(values)
                for day, values in sorted(self.by_day.items(), key=lambda item: item[0])
            },
            "product_day_counts": [
                {"day": day.isoformat(), "product": product, "count": len(contracts)}
                for (product, day), contracts in ordered
            ],
            "binding_digest": digest,
        }


_CURRENT_BINDING: ContextVar[ContractBinding | None] = ContextVar(
    "joseph_dal_contract_binding", default=None
)


def current_contract_binding() -> ContractBinding | None:
    """Return the binding active in this context, or None outside a binding scope."""
    return _CURRENT_BINDING.get()


@contextmanager
def contract_binding_scope(
    binding: ContractBinding | None,
) -> Iterator[ContractBinding | None]:
    """Bind ``binding`` for the enclosed block and restore the prior token on exit."""
    token = _CURRENT_BINDING.set(binding)
    try:
        yield binding
    finally:
        _CURRENT_BINDING.reset(token)
