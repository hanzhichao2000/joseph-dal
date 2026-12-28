"""Request-scoped canonical contract binding supplied to plugin ``fetch``.

A lookup returns ``None`` when the binding has no entry for the requested
product/day or day, and returns ``()`` when the bound roster is explicitly empty.
The carrier is bound with a ContextVar so ``FetchRows`` and lazy row consumption
share the same binding without changing the fetch protocol signature.
"""

from __future__ import annotations

import json
import re
from collections.abc import Iterable, Iterator, Mapping, Sequence
from contextlib import contextmanager
from contextvars import ContextVar
from dataclasses import dataclass, field
from datetime import date
from hashlib import sha256
from pathlib import Path
from types import MappingProxyType
from typing import TYPE_CHECKING, Any

if TYPE_CHECKING:
    from joseph_api import RevisionRecord

    from joseph_dal.admission import AdmissionContext, AdmissionRequest
    from joseph_dal.lake_admission import LakeChecks
    from joseph_dal.preflight import PreflightResult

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


def canonical_futures_contract(product: str, symbol: str) -> str:
    """Validate a physical contract against its admitted product and canonicalize it.

    This validates identity consistency, not historical exchange listing status.
    """
    from joseph_dal.futures_schema import _canonical_contract_symbol

    if not is_canonical_product_name(product) or not isinstance(symbol, str):
        raise ValueError("invalid futures product or contract")
    if "." not in symbol:
        raise ValueError("contract requires an exchange")
    canonical = _canonical_contract_symbol(symbol, product)
    exchange, variety = product.split(".", 1)
    match = re.fullmatch(r"([A-Za-z]+)([0-9]{2})([0-9]{2})", canonical.removeprefix(exchange + "."))
    if (
        not canonical.startswith(exchange + ".")
        or match is None
        or match.group(1) != variety
        or not 1 <= int(match.group(3)) <= 12
    ):
        raise ValueError(f"contract identity does not match product {product!r}: {symbol!r}")
    return canonical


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


def _require_fixed_catalog(
    read_policy: str,
    pins: tuple[Path, ...],
    manifest: Mapping[str, Any] | None,
    lake: LakeChecks | None,
    cells: frozenset[CoverageCell],
    capability: str,
) -> None:
    """Reject strict replay unless a catalog pin covers the exact product-day cells."""
    from joseph_dal.futures_schema import _BINDING_CATALOG_CAPABILITY
    from joseph_dal.preflight import GapError, _cells

    if read_policy != "strict_local" or pins or manifest is not None:
        return
    pin = lake.pins.get(_BINDING_CATALOG_CAPABILITY) if lake is not None else None
    if pin is not None and cells <= pin.scope:
        return
    raise GapError(
        cells,
        payload={
            "type": "catalog_binding_gap",
            "reason": "strict_local catalog binding requires covering catalog pins or a replay manifest",
            "target_capability_id": capability,
            "catalog_capability_id": _BINDING_CATALOG_CAPABILITY,
            "catalog_cells": _cells(cells),
        },
    )


def _resolve_catalog_binding(
    *,
    request: AdmissionRequest,
    capability: str,
    context: AdmissionContext,
    products: set[str],
    revision_paths: Mapping[str, tuple[Path, ...]],
    manifest_maps: Mapping[str, Mapping[str, Any]],
    resolved_expected: Mapping[str, RevisionRecord],
    provider_ids: Sequence[str],
    validated_sources: Mapping[str, tuple[str, ...]],
    corporate_actions: bool = False,
    contract_authority: bool = False,
    demand_days: Iterable[date] | None = None,
    catalog_pairs: frozenset[tuple[str, date]] | None = None,
    lake: LakeChecks | None = None,
    catalog_results: list[PreflightResult] | None = None,
) -> tuple[ContractBinding, dict[str, Any]]:
    from datetime import date

    from joseph_dal.admission import (
        AdmissionError,
        _catalog_manifest_gap,
        _catalog_rows_from_results,
        _narrow_catalog_manifest,
        _validate_catalog_binding_manifest,
    )
    from joseph_dal.batch import select_preflight
    from joseph_dal.futures_schema import (
        _BINDING_CATALOG_CAPABILITY,
        _canonical_contract_symbol,
    )

    session_days = context.session_days
    catalog_pins = revision_paths.get(_BINDING_CATALOG_CAPABILITY, ())
    catalog_manifest = manifest_maps.get(_BINDING_CATALOG_CAPABILITY)
    pairs_set = (
        catalog_pairs
        if catalog_pairs is not None
        else frozenset(
            (product, day)
            for day in (set(demand_days) if demand_days is not None else set(session_days or ()))
            for product in products
        )
    )
    catalog_cells = frozenset(
        CoverageCell(_BINDING_CATALOG_CAPABILITY, day, product) for product, day in pairs_set
    )
    _require_fixed_catalog(
        request.read_policy, catalog_pins, catalog_manifest, lake, catalog_cells, capability
    )
    if not session_days:
        raise AdmissionError(
            f"capability {capability!r}: catalog contract binding requires "
            "context.session_days for T-dated catalog days (or an explicit contract_binding)"
        )
    binding_days = set(demand_days) if demand_days is not None else set(session_days)
    uncovered_days = sorted(binding_days - set(session_days))
    if uncovered_days:
        raise AdmissionError(
            f"capability {capability!r}: context.session_days does not cover demanded "
            f"binding days: {[day.isoformat() for day in uncovered_days]}"
        )
    if not products:
        raise AdmissionError(
            f"capability {capability!r}: cannot infer product for catalog contract binding; "
            "standalone costs require product cells, catalog cells, physical contracts, "
            "scope or a selector"
        )
    if not provider_ids or _BINDING_CATALOG_CAPABILITY not in validated_sources:
        raise AdmissionError(
            f"capability {capability!r}: configure a {_BINDING_CATALOG_CAPABILITY} source "
            "to resolve contract binding"
        )
    effective_cat_manifest: Mapping[str, Any] | None = catalog_manifest
    manifest_narrowed = False
    if catalog_manifest is not None:
        _validate_catalog_binding_manifest(catalog_manifest)
        manifest_gap = _catalog_manifest_gap(
            catalog_manifest, catalog_cells, target_capability=capability
        )
        if manifest_gap is not None:
            raise manifest_gap
        effective_cat_manifest, manifest_narrowed = _narrow_catalog_manifest(
            catalog_manifest, catalog_cells
        )
    from joseph_dal.manifest_replay import fixed_preflight

    runner = (
        fixed_preflight
        if lake is not None
        and _BINDING_CATALOG_CAPABILITY in lake.pins
        and not catalog_pins
        and catalog_manifest is None
        else select_preflight
    )
    selected_cat, cat_result = runner(
        catalog_cells,
        list(provider_ids),
        request.providers,
        work_dir=request.work_dir / f"{capability}-catalog-binding",
        cache_dir=None if (catalog_pins or catalog_manifest is not None) else request.cache_dir,
        revisions=catalog_pins,
        manifest=effective_cat_manifest,
        read_policy=request.read_policy,
        allow_partial=False,
        persist_manifest=request.persist_manifest,
        expected_record=resolved_expected.get(_BINDING_CATALOG_CAPABILITY),
        provider_settings=request.provider_settings,
        corporate_actions=corporate_actions,
        contract_authority=contract_authority,
    )
    buckets: dict[tuple[str, date], list[str]] = {pair: [] for pair in pairs_set}
    if lake is not None:
        lake.verify(_BINDING_CATALOG_CAPABILITY, cat_result, catalog_cells, context.cutoff)
    rows = _catalog_rows_from_results((cat_result,), _BINDING_CATALOG_CAPABILITY)
    for cell_day, cell_symbol, row in rows:
        if context.cutoff is not None:
            from joseph_dal.row_provider import _schema_clocked_fields

            try:
                _schema_clocked_fields(_BINDING_CATALOG_CAPABILITY, dict(row), context.cutoff)
            except (ValueError, TypeError) as exc:
                raise AdmissionError(f"catalog point-in-time validation failed: {exc}") from exc
        product = row.get("product")
        symbol = row.get("symbol")
        raw_day = row.get("day")
        try:
            row_day = date.fromisoformat(raw_day) if isinstance(raw_day, str) else raw_day
        except ValueError:
            row_day = None
        day = cell_day if cell_day is not None else row_day
        if (
            not isinstance(product, str)
            or not product
            or not isinstance(symbol, str)
            or not symbol
            or type(day) is not date
            or (cell_symbol is not None and product != cell_symbol)
            or (cell_day is not None and row_day is not None and row_day != cell_day)
        ):
            raise AdmissionError(
                f"invalid catalog row in {_BINDING_CATALOG_CAPABILITY!r} admission"
            )
        key = (product, day)
        if key not in buckets:
            raise AdmissionError(
                f"catalog row ({product!r}, {day}) is outside requested binding scope"
            )
        physical = _canonical_contract_symbol(symbol, product)
        if physical not in buckets[key]:
            buckets[key].append(physical)
    binding = ContractBinding(
        by_product_day={key: tuple(sorted(values)) for key, values in buckets.items()}
    )
    revision_entries: list[dict[str, Any]] = []
    raw_revisions = cat_result.manifest.get("revisions", ())
    if isinstance(raw_revisions, Sequence) and not isinstance(raw_revisions, (str, bytes)):
        for item in raw_revisions:
            if not isinstance(item, Mapping) or not isinstance(item.get("record"), Mapping):
                continue
            record = item["record"]
            revision_entries.append(
                {
                    "revision_id": record.get("revision_id"),
                    "source": record.get("source"),
                    "schema_version": record.get("schema_version"),
                    "content_digest": record.get("content_digest"),
                    "scope": item.get("scope", []),
                }
            )
    revision_entries.sort(
        key=lambda item: (str(item["revision_id"] or ""), str(item["content_digest"] or ""))
    )
    info = {
        "catalog": {
            "capability_id": _BINDING_CATALOG_CAPABILITY,
            "provider": selected_cat,
            "source": cat_result.manifest.get("source"),
            "schema_version": cat_result.manifest.get("schema_version"),
            "read_policy": cat_result.manifest.get("read_policy"),
            "demand": cat_result.manifest.get("demand", []),
            "revisions": revision_entries,
            "source_counters": cat_result.manifest.get("source_counters", {}),
            "pass_counts": cat_result.manifest.get("pass_counts", {}),
            "host_counters": cat_result.manifest.get("host_counters", {}),
        },
        "binding": binding.summary(),
    }
    if catalog_manifest is not None:
        info["catalog"]["original_manifest_demand"] = catalog_manifest.get("demand", [])
        info["catalog"]["manifest_narrowed"] = manifest_narrowed
    if catalog_results is not None:
        catalog_results.append(cat_result)
    return binding, json.loads(json.dumps(info))
