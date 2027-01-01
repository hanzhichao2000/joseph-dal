"""Futures request policy and contract identity shared across admission paths."""

from __future__ import annotations

import re
from collections.abc import Iterable, Mapping
from datetime import date, datetime
from math import isfinite
from typing import TYPE_CHECKING, Any

from joseph_api.symbol_utils import extract_variety_and_date

from joseph_dal._selection import is_selector, parse_selector
from joseph_dal.coverage import CoverageCell
from joseph_dal.exceptions import ArchiveAcquisitionError
from joseph_dal.row_provider import RowProviderError, _clocked_fields
from joseph_dal.schemas import (
    CONTRACT_CATALOG_V2,
    EXECUTION_TERMS,
    FUTURES_V2_SCHEMAS,
    INTRADAY_OPEN_FIELDS,
    MARGIN_FIELDS,
)

if TYPE_CHECKING:
    from joseph_dal.admission import AdmissionContext
    from joseph_dal.physical_member import PhysicalMemberProof

_BINDING_CATALOG_CAPABILITY = "future-contract-catalog"
_BINDING_BAR_CAPABILITIES = frozenset({"future-bar", "future-bar-minute"})
_CFE_CONTRACT_RE = re.compile(r"([A-Z]{1,3})(\d{4})\.CFE")


def _is_physical_contract_symbol(symbol: str) -> bool:
    if _CFE_CONTRACT_RE.fullmatch(symbol) is not None:
        return True
    suffix = symbol.rsplit(".", 1)[-1]
    try:
        extract_variety_and_date(suffix)
    except ValueError:
        return False
    return True


def _product_for_symbol(symbol: str) -> str:
    cfe = _CFE_CONTRACT_RE.fullmatch(symbol)
    if cfe is not None:
        return f"CFFEX.{cfe.group(1)}"
    if "." in symbol:
        exchange, suffix = symbol.split(".", 1)
        try:
            variety, _ = extract_variety_and_date(suffix)
        except ValueError:
            return symbol
        return f"{exchange}.{variety}"
    try:
        variety, _ = extract_variety_and_date(symbol)
    except ValueError:
        return symbol
    return variety


def _canonical_contract_symbol(symbol: str, product: str) -> str:
    cfe = _CFE_CONTRACT_RE.fullmatch(symbol)
    if cfe is not None:
        return f"CFFEX.{cfe.group(1)}{cfe.group(2)}"
    if "." in symbol:
        return symbol
    if "." in product:
        return f"{product.split('.', 1)[0]}.{symbol}"
    return symbol


def _is_canonical_product_cell_symbol(symbol: str | None) -> bool:
    return symbol is not None and "." in symbol and not _is_physical_contract_symbol(symbol)


def _needs_auto_binding(
    capability: str,
    context: AdmissionContext,
    cells: Iterable[CoverageCell],
    *,
    pinned: bool,
    manifest: Mapping[str, Any] | None,
) -> bool:
    if context.contract_binding is not None or pinned or manifest is not None:
        return False
    if capability in _BINDING_BAR_CAPABILITIES and any(
        _is_canonical_product_cell_symbol(c.symbol) for c in cells
    ):
        return True
    return capability == "execution-terms" and any(
        c.symbol is None and c.day is not None for c in cells
    )


def _binding_products(
    capability: str,
    context: AdmissionContext,
    requested: frozenset[CoverageCell],
    normalized_demands: Mapping[str, set[CoverageCell]],
) -> set[str]:
    products: set[str] = set()

    def collect(symbol: str | None) -> None:
        if symbol:
            product = _product_for_symbol(symbol)
            if product:
                products.add(product)

    for cell in requested:
        collect(cell.symbol)
    for cell in context.scope or ():
        if cell.capability_id == capability:
            collect(cell.symbol)
    for cell in normalized_demands.get(_BINDING_CATALOG_CAPABILITY, ()):
        collect(cell.symbol)
    if context.selector is not None and is_selector(context.selector):
        products.add(parse_selector(context.selector)[0])
    products.update(context.catalog_products or ())
    return {product for product in products if product}


def validate_request(
    capability_id: str, *, instrument_kind: str | None, version: str | None
) -> None:
    """Validate capability schema version and declarative instrument kind for V2."""
    if capability_id == "contract-observation":
        raise ValueError("retired capability 'contract-observation'; use 'future-bar'")
    if capability_id == "execution-costs" and instrument_kind not in (
        "tradable_spot",
        "etf",
        "index",
    ):
        raise ValueError(
            "execution-costs requires explicit securities instrument_kind "
            "(tradable_spot, etf or index), use execution-terms for futures"
        )
    if capability_id == "execution-terms" and instrument_kind not in (None, "futures"):
        raise ValueError("execution-terms requires futures")
    for schema in FUTURES_V2_SCHEMAS:
        if capability_id == schema.capability_id and version != schema.schema_version:
            raise ValueError(
                f"{capability_id} requires schema {schema.schema_version}, got {version}; "
                "legacy schema replay uses the original lock"
            )


def _day(value: Any) -> date:
    if isinstance(value, str):
        return date.fromisoformat(value)
    if type(value) is date:
        return value
    raise ValueError("expected calendar date")


def _numeric_validation_fields(*, terms: bool) -> tuple[str, ...]:
    return EXECUTION_TERMS.fields[2:] if terms else ("multiplier", "tick_size")


def safe_validation_reason(error: BaseException) -> str | None:
    """Return only bounded archive and futures validation diagnostics."""
    if type(error) is ArchiveAcquisitionError:
        return str(error)
    if type(error) is not RowProviderError:
        return None
    message = str(error)
    if message in (
        "invalid catalog completeness evidence",
        "catalog completeness evidence missing for covered empty cells",
    ):
        return message
    match = re.fullmatch(
        r"(execution-terms|future-contract-catalog) "
        r"([A-Z0-9]{1,12}\.[A-Z0-9]{1,16}) "
        r"([0-9]{4}-[0-9]{2}-[0-9]{2}): invalid ([a-z][a-z0-9_]{0,63})",
        message,
    )
    if match is None:
        return None
    capability, symbol, day, field = match.groups()
    fields = _numeric_validation_fields(terms=capability == EXECUTION_TERMS.capability_id)
    try:
        valid_day = date.fromisoformat(day).isoformat() == day
    except ValueError:
        return None
    if field not in fields or not valid_day or not _is_physical_contract_symbol(symbol):
        return None
    return message


def validate_trading_row(
    row: Mapping[str, Any], day: date | None, *, terms: bool, research_membership: bool = False
) -> None:
    """Reject out-of-period rows, invalid ratios and ambiguous physical identities."""
    symbol = row.get("symbol")
    schema = EXECUTION_TERMS if terms else CONTRACT_CATALOG_V2
    owner = f"{schema.capability_id} {symbol} {day}"
    if not isinstance(symbol, str) or "." not in symbol or not _is_physical_contract_symbol(symbol):
        raise RowProviderError(f"{owner}: expected physical symbol")
    if not terms and row.get("product") != _product_for_symbol(symbol):
        raise RowProviderError(f"{owner}: product mismatch")
    first, last = ("effective_from", "effective_to") if terms else ("listing_date", "maturity_date")
    try:
        if (
            day is None
            or _day(row.get("day")) != day
            or not (
                (
                    not terms
                    and research_membership
                    and row.get(first) is None
                    and "listing_date" in row.get("missing", ())
                )
                or _day(row.get(first)) <= day
            )
            or not day <= _day(row.get(last))
        ):
            raise ValueError
    except ValueError:
        raise RowProviderError(f"{owner}: invalid day or {first}/{last}") from None
    for name in _numeric_validation_fields(terms=terms):
        value = row.get(name)
        if value is None and terms and name in EXECUTION_TERMS.optional_fields:
            continue
        if (
            not isinstance(value, (int, float))
            or isinstance(value, bool)
            or not isfinite(value)
            or value < 0
            or (not terms and value == 0)
            or ("rate" in name and value > 1)
        ):
            raise RowProviderError(f"{owner}: invalid {name}")


def trading_inputs(
    catalog: Iterable[Mapping[str, Any]],
    terms: Iterable[Mapping[str, Any]],
    *,
    symbol: str,
    day: date,
    cutoff: datetime,
    account: str,
    member_proof: PhysicalMemberProof | None = None,
) -> dict[str, Any]:
    """Match a visible catalog proof or row and terms for the held physical contract."""
    if account not in ("speculative", "hedge") or cutoff.utcoffset() is None:
        raise ValueError("expected speculative or hedge account and timezone-aware cutoff")
    margins = MARGIN_FIELDS[2:] if account == "hedge" else MARGIN_FIELDS[:2]
    result: dict[str, Any] = {}
    checks = [
        (CONTRACT_CATALOG_V2, catalog, CONTRACT_CATALOG_V2.required_fields),
        (EXECUTION_TERMS, terms, (*EXECUTION_TERMS.required_fields, *margins)),
    ]
    if member_proof is not None:
        from joseph_dal.physical_member import PhysicalMemberProof, _clock

        if type(member_proof) is not PhysicalMemberProof or tuple(catalog):
            raise ValueError("member proof requires an empty catalog and PhysicalMemberProof")
        proof = member_proof
        if (
            proof.day != day
            or proof.symbol != symbol
            or proof.product != _product_for_symbol(symbol)
            or proof.catalog_role != "future-contract-catalog"
            or not isinstance(proof.source, str)
            or not proof.source.strip()
            or not isinstance(proof.revision_id, str)
            or not proof.revision_id.strip()
            or not isinstance(proof.content_digest, str)
            or re.fullmatch(r"[0-9a-f]{64}", proof.content_digest) is None
            or type(proof.research_membership) is not bool
        ):
            raise ValueError("physical member proof identity mismatch")
        _clock(proof.decision_cutoff, "decision_cutoff", cutoff)
        _clock(proof.known_at, "known_at", cutoff)
        proof_row = {
            "day": proof.day,
            "symbol": proof.symbol,
            "product": proof.product,
            "listing_date": proof.listing_date,
            "maturity_date": proof.maturity_date,
            "multiplier": proof.multiplier,
            "tick_size": proof.tick_size,
            "missing": ["listing_date"] if proof.listing_date is None else [],
        }
        validate_trading_row(
            proof_row, day, terms=False, research_membership=proof.research_membership
        )
        proof_fields: tuple[str, ...] = (
            "symbol",
            "product",
            "maturity_date",
            "multiplier",
            "tick_size",
        )
        if proof.listing_date is not None:
            proof_fields += ("listing_date",)
        for name in proof_fields:
            _clock(proof.field_clocks.get(name), name, cutoff)
        result.update({name: proof_row[name] for name in CONTRACT_CATALOG_V2.required_fields})
        checks = checks[1:]
    for schema, rows, fields in checks:
        owner = f"{schema.capability_id} {symbol} {day} {account}"
        eligible = []
        reasons = []
        for row in rows:
            if row.get("symbol") != symbol or _day(row.get("day")) != day:
                continue
            try:
                validate_trading_row(row, day, terms=schema is EXECUTION_TERMS)
                for name in fields:
                    if (
                        row.get(name) is None
                        or name in (row.get("missing") or ())
                        or name in (row.get("_dal_missing") or ())
                    ):
                        raise ValueError(f"missing {name}")
                    try:
                        _clocked_fields(dict(row), cutoff, (name,))
                    except (TypeError, ValueError) as exc:
                        raise ValueError(f"{name}: {exc}") from None
            except ValueError as exc:
                reasons.append(str(exc))
                continue
            eligible.append(row)
        if len(eligible) != 1:
            raise ValueError(f"{owner}: expected one eligible row, got {len(eligible)} {reasons}")
        result.update({name: eligible[0][name] for name in fields})
        if schema is EXECUTION_TERMS:
            selected = eligible[0]
            for name in INTRADAY_OPEN_FIELDS:
                if selected.get(name) is None or any(
                    name in (selected.get(k) or ()) for k in ("missing", "_dal_missing")
                ):
                    continue
                _clocked_fields(dict(selected), cutoff, (name,))
                result[name] = selected[name]
    return result
