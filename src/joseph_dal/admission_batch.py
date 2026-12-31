"""Batch roster admission: per-item day/product/cutoff demands over one pinned catalog."""

from __future__ import annotations

import json
from collections.abc import Iterable, Mapping
from dataclasses import dataclass, replace
from datetime import date, datetime
from pathlib import Path
from typing import TYPE_CHECKING, Any

from joseph_dal.capability_ids import FUTURE_CONTRACT_CATALOG
from joseph_dal.contract_binding import is_canonical_product_name
from joseph_dal.coverage import CoverageCell
from joseph_dal.lake_admission import LakePin
from joseph_dal.preflight import GapError

if TYPE_CHECKING:
    from joseph_dal.admission import (
        AdmissionContext,
        AdmissionRequest,
        AdmissionResult,
        AdmittedWindow,
    )

CATALOG = FUTURE_CONTRACT_CATALOG


@dataclass(frozen=True)
class AdmitItem:
    """One batch roster demand: a product-day read at its own timezone-aware cutoff."""

    day: date
    product: str
    cutoff: datetime
    context: AdmissionContext

    def __post_init__(self) -> None:
        from joseph_dal.admission import AdmissionContext

        if type(self.day) is not date:
            raise ValueError("admit item day must be a date")
        if not is_canonical_product_name(self.product):
            raise ValueError("admit item product must be canonical")
        if not isinstance(self.cutoff, datetime) or self.cutoff.utcoffset() is None:
            raise ValueError("admit item cutoff must be timezone-aware")
        if not isinstance(self.context, AdmissionContext):
            raise TypeError("admit item context must be an AdmissionContext")


@dataclass(frozen=True)
class CatalogRosterProof:
    """The members visible for one product-day at its cutoff, or a proven empty set."""

    day: date
    product: str
    cutoff: datetime
    members: tuple[str, ...]
    empty: bool
    revision_id: str
    content_digest: str


@dataclass(frozen=True)
class CatalogRosterGap:
    """The pinned store holds no data for this product-day."""

    day: date
    product: str
    cutoff: datetime
    gaps: frozenset[CoverageCell]
    message: str


@dataclass(frozen=True)
class CatalogRosterRefusal:
    """Admission refused this product-day, with the pinned revision identity when known."""

    day: date
    product: str
    cutoff: datetime
    reason: str
    revision_id: str | None


AdmitItemResult = CatalogRosterProof | CatalogRosterGap | CatalogRosterRefusal


def validate_request(request: AdmissionRequest) -> None:
    """Validate item batches and manifest pins at AdmissionRequest construction."""
    from joseph_dal.admission import AdmissionError
    from joseph_dal.contract_binding import check_manifest_pin

    items = request.items
    if items is not None:
        if (
            isinstance(items, (str, bytes))
            or not isinstance(items, tuple)
            or not items
            or any(not isinstance(item, AdmitItem) for item in items)
        ):
            raise AdmissionError("admission request items must be a nonempty tuple of AdmitItem")
        if request.research_catalog_cutoff is not None:
            raise AdmissionError(
                "admission request cannot combine items with research_catalog_cutoff"
            )
        if request.capability_contexts:
            raise AdmissionError("admission request cannot combine items with capability contexts")
    if request.manifest is not None:
        pins = (
            request.revisions,
            request.replay_manifests,
            request.lake_snapshots,
            request.expected_records,
        )
        object.__setattr__(request, "manifest", check_manifest_pin(request.manifest, pins))


def admit_batch_items(request: AdmissionRequest) -> AdmissionResult:
    """Admit each item through the single-request path and return per-item outcomes."""
    from joseph_dal.admission import AdmissionError, AdmissionResult

    items = request.items
    if items is None:
        raise AdmissionError("batch admission requires request items")
    if request.physical_member_demands:
        raise AdmissionError("batch admission items cannot carry physical member demands")
    expected = frozenset(CoverageCell(CATALOG, item.day, item.product) for item in items)
    if request.demands:
        demands = request.demands
        cells = demands.get(CATALOG) if isinstance(demands, Mapping) else None
        valid = (
            isinstance(demands, Mapping)
            and set(demands) == {CATALOG}
            and isinstance(cells, Iterable)
            and not isinstance(cells, (str, bytes))
            and frozenset(cells) == expected
        )
        if not valid:
            raise AdmissionError("batch admission demands must match the item cells")
    if request.read_policy != "strict_local" or not (
        CATALOG in request.revisions
        or CATALOG in request.replay_manifests
        or CATALOG in request.lake_snapshots
        or request.manifest is not None
    ):
        raise AdmissionError("batch admission items require strict_local pinned catalog replay")
    return AdmissionResult(
        capabilities={},
        windows={},
        items=tuple(_admit_item(request, item) for item in items),
    )


def _admit_item(request: AdmissionRequest, item: AdmitItem) -> AdmitItemResult:
    from joseph_dal.admission import admit_capabilities

    try:
        admitted = admit_capabilities(_item_request(request, item))
        return _item_proof(request, item, admitted)
    except GapError as exc:
        return CatalogRosterGap(item.day, item.product, item.cutoff, frozenset(exc.gaps), str(exc))
    except ValueError as exc:
        cell = CoverageCell(CATALOG, item.day, item.product)
        if _carries_gap(exc):
            return CatalogRosterGap(
                item.day,
                item.product,
                item.cutoff,
                frozenset({cell}),
                str(exc),
            )
        return CatalogRosterRefusal(
            item.day,
            item.product,
            item.cutoff,
            str(exc),
            _pinned_revision_id(request, cell),
        )


def _carries_gap(exc: Exception) -> bool:
    cause = exc.__cause__
    while cause is not None:
        if isinstance(cause, GapError):
            return True
        cause = cause.__cause__
    return False


def _item_request(request: AdmissionRequest, item: AdmitItem) -> AdmissionRequest:
    from joseph_dal.admission import _merge_context

    return replace(
        request,
        items=None,
        demands={CATALOG: frozenset({CoverageCell(CATALOG, item.day, item.product)})},
        required_demands=None,
        capability_contexts={},
        context=replace(_merge_context(request.context, item.context), cutoff=item.cutoff),
        research_catalog_cutoff=item.cutoff,
        physical_member_demands=(),
    )


def _item_proof(
    request: AdmissionRequest, item: AdmitItem, admitted: AdmissionResult
) -> AdmitItemResult:
    cell = CoverageCell(CATALOG, item.day, item.product)
    window = admitted.window(CATALOG)
    if cell not in window.scope:
        return CatalogRosterGap(
            item.day,
            item.product,
            item.cutoff,
            window.gaps or frozenset({cell}),
            "cell not admitted",
        )
    members = tuple(
        str(row["symbol"])
        for row in admitted.events(CATALOG)
        if isinstance(row, Mapping) and row.get("symbol") is not None
    )
    identity = _catalog_revision_identity(request, cell)
    if identity is None:
        return CatalogRosterRefusal(
            item.day, item.product, item.cutoff, "catalog revision identity unavailable", None
        )
    revision_id, content_digest = identity
    if not members:
        if cell not in _covered_empty(window, cell):
            return CatalogRosterRefusal(
                item.day, item.product, item.cutoff, "unproven empty roster", revision_id
            )
        return CatalogRosterProof(
            item.day, item.product, item.cutoff, (), True, revision_id, content_digest
        )
    return CatalogRosterProof(
        item.day, item.product, item.cutoff, members, False, revision_id, content_digest
    )


def _covered_empty(window: AdmittedWindow, cell: CoverageCell) -> frozenset[CoverageCell]:
    for scoped in window.result.revisions:
        if cell not in scoped.scope:
            continue
        covered = getattr(scoped.provider, "covered_empty", None)
        if callable(covered):
            cells = covered(scoped.revision)
            if isinstance(cells, frozenset):
                return cells
    return frozenset()


def _pinned_revision_id(request: AdmissionRequest, cell: CoverageCell) -> str | None:
    identity = _catalog_revision_identity(request, cell)
    return None if identity is None else identity[0]


def _catalog_revision_identity(
    request: AdmissionRequest, cell: CoverageCell
) -> tuple[str, str] | None:
    if request.manifest is not None:
        identity = _manifest_role_identity(request.manifest, cell)
        if identity is not None:
            return identity
    pin = (
        request.lake_snapshots.get(CATALOG) if isinstance(request.lake_snapshots, Mapping) else None
    )
    if isinstance(pin, LakePin):
        return pin.digest, pin.digest
    values = request.revisions.get(CATALOG) if isinstance(request.revisions, Mapping) else None
    paths = values if isinstance(values, (list, tuple)) else ([] if values is None else [values])
    for value in paths:
        if not isinstance(value, (str, Path)):
            continue
        identity = _revision_receipt_identity(Path(value))
        if identity is not None:
            return identity
    return None


def _manifest_role_identity(manifest: Any, cell: CoverageCell) -> tuple[str, str] | None:
    try:
        doc = json.loads(Path(manifest.path).read_text(encoding="utf-8"))
    except (OSError, ValueError, AttributeError):
        return None
    roles = doc.get("roles") if isinstance(doc, Mapping) else None
    role = roles.get(CATALOG) if isinstance(roles, Mapping) else None
    if not isinstance(role, Mapping):
        return None
    if isinstance(role.get("pin"), str):
        return role["pin"], role["pin"]
    for entry in role.get("revisions", ()) or ():
        if not isinstance(entry, Mapping) or not _entry_covers(entry, cell):
            continue
        revision_id = entry.get("revision_id")
        content_digest = entry.get("content_digest")
        if isinstance(revision_id, str) and isinstance(content_digest, str):
            return revision_id, content_digest
    return None


def _entry_covers(entry: Mapping[str, Any], cell: CoverageCell) -> bool:
    scope = entry.get("scope")
    if not isinstance(scope, list):
        return False
    expected_day = cell.day.isoformat() if cell.day is not None else None
    for item in scope:
        if not isinstance(item, Mapping) or item.get("capability_id") != CATALOG:
            continue
        day = item.get("day")
        if day in (None, expected_day) and item.get("symbol") == cell.symbol:
            return True
    return False


def _revision_receipt_identity(root: Path) -> tuple[str, str] | None:
    from joseph_dal.exceptions import DalHostError
    from joseph_dal.verify import admit_receipt_file

    try:
        record = admit_receipt_file(root, "receipt.json").record
    except (DalHostError, ValueError, OSError, TypeError, KeyError):
        return None
    return record.revision_id, record.content_digest
