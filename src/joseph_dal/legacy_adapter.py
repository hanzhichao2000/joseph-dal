"""Read-only registration of decoders for already pinned revision layouts.

Callbacks are trusted local code. DAL admits the complete caller-pinned receipt before
calling them; decoders must read through the supplied AdmittedRevision interface.
"""

from __future__ import annotations

from collections.abc import Callable, Iterable, Iterator
from dataclasses import dataclass
from datetime import datetime
from pathlib import Path
from types import ModuleType
from typing import Any, ClassVar

from joseph_dal.batch import BatchProviderRegistration, discover_batch_providers
from joseph_dal.coverage import Coverage, CoverageCell
from joseph_dal.protocols import CapabilityDeclaration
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


def register_legacy_adapter(adapter: LegacyAdapter) -> BatchProviderRegistration:
    """Register a pinned, file-only decoder; no publication method is supplied."""

    class Provider:
        provider_id = adapter.provider_id
        source = adapter.source
        schema_version = adapter.schema_version
        capability_id = adapter.capability_id
        receipt_name = adapter.receipt_name
        transports = ("file",)
        read_policy = "strict_local"
        requires_expected_record = True
        legacy_adapter: ClassVar[dict[str, str]] = {"id": adapter.adapter_id}
        capabilities = (
            CapabilityDeclaration(
                capability_id=adapter.capability_id,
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
            return adapter.coverage(revision)

        @staticmethod
        def iter_events_scoped(
            revision: AdmittedRevision, capability: str, *, cells: frozenset[CoverageCell]
        ) -> Iterator[LegacyEvent]:
            if capability != adapter.capability_id or any(
                cell.capability_id != capability for cell in cells
            ):
                raise ValueError("legacy adapter capability mismatch")
            for cell, stamp, row in adapter.decode(revision, cells):
                if cell not in cells:
                    raise ValueError("legacy adapter decoded an unrequested cell")
                yield cell, stamp, row

        @staticmethod
        def iter_events(revision: AdmittedRevision, capability: str) -> Iterator[LegacyEvent]:
            return Provider.iter_events_scoped(
                revision, capability, cells=adapter.coverage(revision).cells
            )

        def acquire(self, demand: frozenset[CoverageCell], *, target_dir: Path) -> Iterator[Path]:
            raise ValueError("legacy adapter is read-only and cannot publish")
            yield target_dir  # pragma: no cover

    module = ModuleType("legacy_adapter_registration")
    vars(module)["DAL_PROVIDERS"] = {adapter.provider_id: Provider}
    return discover_batch_providers(
        [module], trusted_local_providers={adapter.provider_id: Provider}
    )[adapter.provider_id]
