"""Read-only registration of decoders for already pinned revision layouts.

Callbacks are trusted local code. DAL admits the complete caller-pinned receipt before
calling them; decoders must read through the supplied AdmittedRevision interface.
"""

from __future__ import annotations

from collections.abc import Callable, Iterable, Iterator
from dataclasses import dataclass, replace
from datetime import date, datetime
from pathlib import Path
from types import ModuleType
from typing import Any, ClassVar

from joseph_dal.batch import BatchProviderRegistration, discover_batch_providers
from joseph_dal.capability_ids import (
    CANONICAL_CAPABILITY_IDS,
    LEGACY_EXPLICIT_MINUTE_IDS,
    LEGACY_MINUTE_INTERVALS,
)
from joseph_dal.coverage import Coverage, CoverageCell
from joseph_dal.protocols import CapabilityDeclaration
from joseph_dal.row_provider import _clocked_fields
from joseph_dal.verify import AdmittedRevision

LegacyEvent = tuple[CoverageCell, datetime, dict[str, Any]]


@dataclass(frozen=True)
class LegacyAdapter:
    adapter_id: str
    provider_id: str
    source: str
    schema_version: str
    capability_id: str
    coverage: Callable[[AdmittedRevision], Coverage]
    decode: Callable[[AdmittedRevision, frozenset[CoverageCell]], Iterable[LegacyEvent]]
    receipt_name: str = "receipt.json"
    covered_empty: Callable[[AdmittedRevision], frozenset[CoverageCell]] | None = None
    closed_week_before_for_revision: Callable[[AdmittedRevision], date] | None = None

    def __post_init__(self) -> None:
        if any(
            not isinstance(value, str) or not value.strip()
            for value in (
                self.adapter_id,
                self.provider_id,
                self.source,
                self.schema_version,
                self.capability_id,
                self.receipt_name,
            )
        ):
            raise ValueError("legacy adapter requires nonempty identities")
        if not callable(self.coverage) or not callable(self.decode):
            raise TypeError("legacy adapter requires coverage and decode callbacks")
        if any(
            callback is not None and not callable(callback)
            for callback in (self.covered_empty, self.closed_week_before_for_revision)
        ):
            raise TypeError("legacy adapter optional callbacks must be callable")


def _index_daily_row(row: dict[str, Any], stamp: datetime) -> dict[str, Any]:
    """Preserve verified index identity and prevent fields arriving before their clocks."""
    if row.get("asset_type", "INDEX") != "INDEX" or row.get("tradable", False) is not False:
        raise ValueError("contradictory legacy index identity")
    if {"adj_close", "dividend", "split", "payment"} & row.keys():
        raise ValueError("legacy index row contains fields outside its contract")
    result = _clocked_fields(row, stamp, ("open", "high", "low", "close", "volume", "amount"))
    return {**result, "asset_type": "INDEX", "tradable": False}


def register_legacy_adapter(adapter: LegacyAdapter) -> BatchProviderRegistration:
    """Register a pinned, file-only decoder; no publication method is supplied."""

    target = CANONICAL_CAPABILITY_IDS.get(adapter.capability_id, adapter.capability_id)
    implied_interval = LEGACY_MINUTE_INTERVALS.get(adapter.capability_id)

    def translate(cell: CoverageCell) -> CoverageCell:
        if cell.capability_id != adapter.capability_id:
            raise ValueError("legacy adapter returned wrong capability")
        interval = (
            cell.interval
            if adapter.capability_id in LEGACY_EXPLICIT_MINUTE_IDS
            else implied_interval
        )
        return CoverageCell(target, cell.day, cell.symbol, interval)

    def original(cell: CoverageCell) -> CoverageCell:
        explicit = adapter.capability_id in LEGACY_EXPLICIT_MINUTE_IDS
        if cell.capability_id != target or (not explicit and cell.interval != implied_interval):
            raise ValueError("legacy adapter interval or capability mismatch")
        return CoverageCell(
            adapter.capability_id, cell.day, cell.symbol, cell.interval if explicit else None
        )

    class Provider:
        provider_id = adapter.provider_id
        source = adapter.source
        schema_version = adapter.schema_version
        capability_id = target
        legacy_capability_id = adapter.capability_id
        receipt_name = adapter.receipt_name
        transports = ("file",)
        read_policy = "strict_local"
        requires_expected_record = True
        legacy_adapter: ClassVar[dict[str, str]] = {"id": adapter.adapter_id}
        capabilities = (
            CapabilityDeclaration(
                capability_id=target,
                schema_version=adapter.schema_version,
                source=adapter.source,
                history_mode="by_date",
            ),
        )

        @staticmethod
        def compatible(revision: AdmittedRevision) -> bool:
            record = revision.record
            return (record.source, record.schema_version, record.capability_id) == (
                adapter.source,
                adapter.schema_version,
                adapter.capability_id,
            )

        @staticmethod
        def coverage(revision: AdmittedRevision) -> Coverage:
            value = adapter.coverage(revision)
            return Coverage(
                value.source,
                value.schema_version,
                frozenset(map(translate, value.cells)),
                value.supported,
                value.complete,
                tuple(
                    replace(evidence, cell=translate(evidence.cell))
                    for evidence in value.catalog_completeness
                ),
            )

        @staticmethod
        def iter_events_scoped(
            revision: AdmittedRevision, capability: str, *, cells: frozenset[CoverageCell]
        ) -> Iterator[LegacyEvent]:
            if capability != target or any(cell.capability_id != capability for cell in cells):
                raise ValueError("legacy adapter capability mismatch")
            originals = frozenset(map(original, cells))
            if adapter.capability_id in ("index_bars", "index-bar") and not Provider.compatible(
                revision
            ):
                raise ValueError("legacy index revision identity mismatch")
            for cell, stamp, row in adapter.decode(revision, originals):
                if cell not in originals:
                    raise ValueError("legacy adapter decoded an unrequested cell")
                if adapter.capability_id in ("index_bars", "index-bar"):
                    row = _index_daily_row(row, stamp)
                yield translate(cell), stamp, row

        @staticmethod
        def iter_events(revision: AdmittedRevision, capability: str) -> Iterator[LegacyEvent]:
            return Provider.iter_events_scoped(
                revision, capability, cells=Provider.coverage(revision).cells
            )

        def acquire(self, demand: frozenset[CoverageCell], *, target_dir: Path) -> Iterator[Path]:
            raise ValueError("legacy adapter is read-only and cannot publish")
            yield target_dir  # pragma: no cover

    if adapter.covered_empty is not None:

        def covered_empty(revision: AdmittedRevision) -> frozenset[CoverageCell]:
            assert adapter.covered_empty is not None
            value = adapter.covered_empty(revision)
            if not isinstance(value, frozenset) or any(
                not isinstance(cell, CoverageCell) or cell.capability_id != adapter.capability_id
                for cell in value
            ):
                raise ValueError("legacy adapter returned invalid empty coverage")
            return frozenset(map(translate, value))

        Provider.covered_empty = staticmethod(covered_empty)  # type: ignore[attr-defined]

    if adapter.closed_week_before_for_revision is not None:

        def closed_week_before_for_revision(revision: AdmittedRevision) -> date:
            assert adapter.closed_week_before_for_revision is not None
            value = adapter.closed_week_before_for_revision(revision)
            if type(value) is not date:
                raise ValueError("legacy adapter returned invalid closed week boundary")
            return value

        Provider.closed_week_before_for_revision = staticmethod(  # type: ignore[attr-defined]
            closed_week_before_for_revision
        )

    module = ModuleType("legacy_adapter_registration")
    vars(module)["DAL_PROVIDERS"] = {adapter.provider_id: Provider}
    return discover_batch_providers(
        [module], trusted_local_providers={adapter.provider_id: Provider}
    )[adapter.provider_id]
