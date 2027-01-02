"""Fixed-manifest positive evidence for explicitly requested futures contracts."""

from __future__ import annotations

from collections.abc import Mapping
from dataclasses import dataclass, replace
from datetime import date, datetime
from pathlib import Path
from types import MappingProxyType
from typing import Any

from joseph_dal.contract_binding import (
    ContractBinding,
    contract_binding_scope,
    is_canonical_product_name,
)
from joseph_dal.coverage import CoverageCell
from joseph_dal.futures_schema import (
    _canonical_contract_symbol,
    _is_physical_contract_symbol,
    _product_for_symbol,
    validate_trading_row,
)
from joseph_dal.row_provider import _clocked_fields

_FIELDS = ("product", "symbol", "listing_date", "maturity_date", "multiplier", "tick_size")
_CATALOG = "future-contract-catalog"


@dataclass(frozen=True)
class PhysicalMemberDemand:
    """A physical member and its actual, timezone-aware decision cutoff."""

    day: date
    product: str
    symbol: str
    cutoff: datetime

    def __post_init__(self) -> None:
        if type(self.day) is not date:
            raise ValueError("physical member day must be a date")
        if not is_canonical_product_name(self.product):
            raise ValueError("physical member product must be canonical")
        if (
            not isinstance(self.symbol, str)
            or not _is_physical_contract_symbol(self.symbol)
            or _product_for_symbol(self.symbol) != self.product
            or _canonical_contract_symbol(self.symbol, self.product) != self.symbol
        ):
            raise ValueError("physical member symbol must be a canonical contract of its product")
        if not isinstance(self.cutoff, datetime) or self.cutoff.utcoffset() is None:
            raise ValueError("physical member cutoff must be timezone-aware")


@dataclass(frozen=True)
class PhysicalMemberProof:
    """The requested member only, with its source identity and effective field clocks."""

    day: date
    product: str
    symbol: str
    listing_date: date | None
    maturity_date: date
    multiplier: float
    tick_size: float
    known_at: datetime
    catalog_role: str
    source: str
    revision_id: str
    content_digest: str
    field_clocks: Mapping[str, datetime]
    research_membership: bool = False
    decision_cutoff: datetime | None = None

    def __post_init__(self) -> None:
        object.__setattr__(self, "field_clocks", MappingProxyType(dict(self.field_clocks)))


def _clock(value: Any, field: str, cutoff: datetime) -> datetime:
    if isinstance(value, str):
        try:
            value = datetime.fromisoformat(value)
        except ValueError:
            raise ValueError(f"physical member {field} clock is invalid") from None
    if not isinstance(value, datetime) or value.utcoffset() is None or value > cutoff:
        raise ValueError(f"physical member {field} clock missing, naive or late")
    return value


def _date(value: Any) -> date:
    if isinstance(value, str):
        return date.fromisoformat(value)
    if type(value) is date:
        return value
    raise ValueError("physical member listing/maturity date is invalid")


def _proof(
    demand: PhysicalMemberDemand,
    row: Mapping[str, Any],
    source: str,
    revision: str,
    digest: str,
    *,
    research: bool = False,
) -> PhysicalMemberProof:
    validate_trading_row(row, demand.day, terms=False, research_membership=research)
    if (
        row.get("product") != demand.product
        or _canonical_contract_symbol(row["symbol"], demand.product) != demand.symbol
    ):
        raise ValueError("physical member identity mismatch")
    known_at = _clock(row.get("known_at"), "known_at", demand.cutoff)
    fields = tuple(name for name in _FIELDS if name != "listing_date" or row.get(name) is not None)
    effective = _clocked_fields(dict(row), demand.cutoff, fields)
    clocks = {name: _clock(effective["availability"][name], name, demand.cutoff) for name in fields}
    return PhysicalMemberProof(
        demand.day,
        demand.product,
        demand.symbol,
        _date(row["listing_date"]) if row.get("listing_date") is not None else None,
        _date(row["maturity_date"]),
        float(row["multiplier"]),
        float(row["tick_size"]),
        known_at,
        _CATALOG,
        source,
        revision,
        digest,
        clocks,
        research,
        demand.cutoff,
    )


def validate_member_request(request: Any) -> None:
    from joseph_dal.admission import AdmissionError

    demands = request.physical_member_demands
    if not isinstance(demands, tuple) or any(
        not isinstance(item, PhysicalMemberDemand) for item in demands
    ):
        raise AdmissionError("physical_member_demands must be a tuple of PhysicalMemberDemand")
    if not demands:
        return
    if request.manifest is None or "execution-terms" not in request.demands:
        raise AdmissionError("physical member proof requires manifest and execution-terms demand")
    if request.context.contract_binding is not None or any(
        context.contract_binding is not None for context in request.capability_contexts.values()
    ):
        raise AdmissionError("caller contract_binding cannot prove physical membership")
    cutoffs = [request.context.cutoff]
    terms_context = request.capability_contexts.get("execution-terms")
    if terms_context is not None:
        cutoffs.append(terms_context.cutoff)
    if any(
        cutoff is not None and member.cutoff > cutoff for member in demands for cutoff in cutoffs
    ):
        raise AdmissionError("physical member cutoff cannot exceed admission cutoff")


def _catalog_days(
    request: Any, role: Any, provider: Any, revisions: list[Any]
) -> dict[PhysicalMemberDemand, date]:
    """Use only the adjacent session's still-effective facts before current publication."""
    from joseph_dal.admission import _context_for
    from joseph_dal.row_store import verify_research_catalog_integrity

    days = {d: d.day for d in request.physical_member_demands}
    if not role.research_catalog or request.research_catalog_cutoff is None:
        return days
    previous = _context_for(request, _CATALOG).previous_session
    terms_previous = _context_for(request, "execution-terms").previous_session
    if previous != terms_previous:
        raise ValueError("conflicting capability previous_session values")
    if previous is None:
        return days
    clocks = {}
    for revision, _, scope in revisions:
        coverage = verify_research_catalog_integrity(revision, spec=provider.row_spec)
        for item in coverage.catalog_completeness:
            if item.cell in scope:
                if item.cell in clocks:
                    raise ValueError("ambiguous research catalog completeness")
                clocks[item.cell] = item.known_at
    for demand in days:
        cell = CoverageCell(_CATALOG, demand.day, demand.product)
        if cell not in clocks or clocks[cell] <= demand.cutoff:
            continue
        latest = max(
            (
                c.day
                for c in role.covered
                if c.symbol == demand.product and c.day is not None and c.day < demand.day
            ),
            default=None,
        )
        if latest != previous:
            raise ValueError(f"missing adjacent catalog for {demand.symbol} on {demand.day}")
        days[demand] = previous
    return days


def verify_physical_members(
    request: Any, bundle: Any, sources: Mapping[str, tuple[str, ...]]
) -> tuple[dict[tuple[date, str, str, datetime], PhysicalMemberProof], ContractBinding]:
    """Verify full pinned catalog storage and project only the explicit members."""
    from joseph_api import RevisionRecord

    from joseph_dal.admission import AdmissionError
    from joseph_dal.exceptions import DalHostError
    from joseph_dal.lake_snapshot import _snapshot_inputs
    from joseph_dal.streaming import _decode_scoped
    from joseph_dal.verify import admit_receipt_file

    demands = request.physical_member_demands
    if (
        not isinstance(demands, tuple)
        or not demands
        or any(not isinstance(item, PhysicalMemberDemand) for item in demands)
    ):
        raise AdmissionError(
            "physical_member_demands must be a nonempty tuple of PhysicalMemberDemand"
        )
    keys = [(d.day, d.product, d.symbol, d.cutoff) for d in demands]
    if len(set(keys)) != len(keys):
        raise AdmissionError("duplicate physical member demand")
    if bundle is None:
        raise AdmissionError("physical member proof requires a fixed manifest")
    role = bundle.roles.get(_CATALOG)
    if role is None or _CATALOG not in sources:
        raise AdmissionError("physical member proof requires a manifest catalog role and source")
    needed = frozenset(CoverageCell(_CATALOG, d.day, d.product) for d in demands)
    if not needed <= role.covered:
        raise AdmissionError("physical member catalog cell outside manifest scope")
    days = {d: d.day for d in demands}
    rows: list[tuple[Any, str, str, datetime | None]] = []
    try:
        with contract_binding_scope(None):
            if role.kind == "snapshot":
                if request.research_catalog_cutoff is not None:
                    for cutoff in {d.cutoff for d in demands}:
                        wanted = frozenset(
                            CoverageCell(_CATALOG, d.day, d.product)
                            for d in demands
                            if d.cutoff == cutoff
                        )
                        snapshot_rows, _, _ = _snapshot_inputs(
                            role.lake_pin.root,
                            role.lake_pin.digest,
                            wanted,
                            research_catalog_cutoff=cutoff,
                        )
                        rows.extend(
                            (row, role.lake_pin.digest, role.lake_pin.digest, cutoff)
                            for row in snapshot_rows
                        )
                else:
                    snapshot_rows, _, _ = _snapshot_inputs(
                        role.lake_pin.root, role.lake_pin.digest, role.covered
                    )
                    rows = [
                        (row, role.lake_pin.digest, role.lake_pin.digest, None)
                        for row in snapshot_rows
                    ]
            else:
                registration = request.providers[sources[_CATALOG][0]]
                receipt_name = getattr(registration.provider, "receipt_name", "receipt.json")
                revisions = []
                for root, record_json, scope in role.entries:
                    record = RevisionRecord.model_validate(record_json)
                    revision = admit_receipt_file(Path(root), receipt_name, record)
                    revision._verify_files()
                    revisions.append((revision, record, scope))
                from joseph_dal.row_registration import is_research_catalog_provider

                research_catalog = is_research_catalog_provider(registration.provider)
                if research_catalog:
                    days = _catalog_days(request, role, registration.provider, revisions)
                for revision, record, scope in revisions:
                    if research_catalog:
                        for cutoff in {d.cutoff for d in demands}:
                            wanted = (
                                frozenset(
                                    CoverageCell(_CATALOG, days[d], d.product)
                                    for d in demands
                                    if d.cutoff == cutoff
                                )
                                & scope
                            )
                            if not wanted:
                                continue
                            events = registration.provider.iter_research_catalog(
                                revision, cells=wanted, cutoff=cutoff
                            )
                            for cell, _, row in events:
                                if cell not in wanted:
                                    raise ValueError("catalog row outside fixed scope")
                                rows.append(
                                    (row, record.revision_id, record.content_digest, cutoff)
                                )
                    else:
                        for cell, _, row in _decode_scoped(
                            registration.provider, revision, _CATALOG, scope
                        ):
                            if cell not in scope:
                                raise ValueError("catalog row outside fixed scope")
                            rows.append((row, record.revision_id, record.content_digest, None))
        proofs = {}
        binding: dict[tuple[str, date], list[str]] = {}
        for demand, key in zip(demands, keys, strict=True):
            candidates = []
            for row, revision_id, digest, research_cutoff in rows:
                if research_cutoff is not None and research_cutoff != demand.cutoff:
                    continue
                if not isinstance(row, Mapping) or row.get("product") != demand.product:
                    continue
                if _date(row.get("day")) != days[demand]:
                    continue
                symbol = row.get("symbol")
                if (
                    isinstance(symbol, str)
                    and _canonical_contract_symbol(symbol, demand.product) == demand.symbol
                ):
                    candidates.append((row, revision_id, digest, research_cutoff is not None))
            if len(candidates) != 1:
                raise ValueError(
                    f"physical member {demand.symbol} on {demand.day} missing or duplicated"
                )
            row, revision_id, digest, research = candidates[0]
            evidence_day = days[demand]
            proof = _proof(
                replace(demand, day=evidence_day),
                row,
                role.source,
                revision_id,
                digest,
                research=research,
            )
            if evidence_day != demand.day:
                if (
                    not research
                    or proof.listing_date is None
                    or not proof.listing_date <= demand.day <= proof.maturity_date
                ):
                    raise ValueError(
                        f"no valid membership interval for {demand.symbol} on {demand.day}"
                    )
                # Keep the source revision and its actual clocks. Only the proven
                # execution date changes, never the catalog observation itself.
                proof = replace(proof, day=demand.day)
            proofs[key] = proof
            binding.setdefault((demand.product, demand.day), []).append(demand.symbol)
        return proofs, ContractBinding({k: tuple(dict.fromkeys(v)) for k, v in binding.items()})
    except (DalHostError, ValueError, TypeError, KeyError, OSError) as exc:
        raise AdmissionError(f"physical member proof failed: {exc}") from exc


def prepare_member_proofs(
    request: Any, bundle: Any, sources: Mapping[str, tuple[str, ...]]
) -> tuple[dict[tuple[date, str, str, datetime], PhysicalMemberProof], ContractBinding | None]:
    if not request.physical_member_demands:
        return {}, None
    return verify_physical_members(request, bundle, sources)


def _research_terms(
    request: Any,
    bundle: Any,
    capability: str,
    proofs: Mapping[Any, PhysicalMemberProof],
    context: Any,
) -> bool:
    return bool(
        capability == "execution-terms"
        and bundle is not None
        and capability in bundle.roles
        and bundle.roles[capability].kind == "receipt"
        and request.read_policy == "strict_local"
        and request.research_catalog_cutoff is not None
        and context.instrument_kind == "futures"
        and context.cutoff is not None
        and proofs
        and all(proof.research_membership for proof in proofs.values())
    )


def verify_member_terms(window: Any, demands: tuple[PhysicalMemberDemand, ...]) -> None:
    """Require usable terms for every proved member at its own cutoff."""
    if not demands:
        return
    from joseph_dal._member_terms import _ResearchTermsWindow
    from joseph_dal.admission import AdmissionError
    from joseph_dal.schemas import EXECUTION_TERMS

    try:
        term_days = {cell.day for cell in window.demand}
        member_days = {demand.day for demand in demands}
        if term_days != member_days:
            raise ValueError("execution-terms days must match proved physical member days")
        rows = list(window.events())
        if isinstance(window, _ResearchTermsWindow):
            # The member projection already requires exactly one applicable row per leg
            # and checks the original clocks at its recorded event, not at the trade.
            return
        for demand in demands:
            matches = [
                row
                for row in rows
                if isinstance(row, Mapping)
                and _date(row.get("day")) == demand.day
                and isinstance(row.get("symbol"), str)
                and _canonical_contract_symbol(row["symbol"], demand.product) == demand.symbol
            ]
            visible = []
            for row in matches:
                validate_trading_row(row, demand.day, terms=True)
                try:
                    _clocked_fields(dict(row), demand.cutoff, EXECUTION_TERMS.pit_fields)
                except ValueError as exc:
                    raise ValueError(
                        f"execution-terms for {demand.symbol} on {demand.day} "
                        "missing, ambiguous or late"
                    ) from exc
                visible.append(row)
            if len(visible) != 1:
                raise ValueError(
                    f"execution-terms for {demand.symbol} on {demand.day} missing, ambiguous or late"
                )
    except (ValueError, TypeError, KeyError) as exc:
        raise AdmissionError(f"physical member terms verification failed: {exc}") from exc
