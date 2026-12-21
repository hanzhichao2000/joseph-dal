"""Register a row provider as a DAL batch provider: DAL packages and reads.

The wrapper is the public form of ``function_source._registration``: the provider
supplies rows, and this module owns admission, the partitioned layout, digests,
receipts and every read method the batch source calls.
"""

from __future__ import annotations

import hashlib
import json
from collections.abc import Callable, Iterator, Mapping
from datetime import UTC, date, datetime, timedelta
from pathlib import Path
from types import ModuleType

from joseph_api import RevisionRecord

from joseph_dal.batch import BatchProviderRegistration, discover_batch_providers
from joseph_dal.coverage import Coverage, CoverageCell
from joseph_dal.protocols import CapabilityDeclaration, Transport, Window
from joseph_dal.publish import publish_revision
from joseph_dal.row_provider import (
    Row,
    RowProviderError,
    RowProviderSpec,
    SchemaRegistry,
    iter_cells,
)
from joseph_dal.row_store import (
    BOUNDARY_PATH,
    _timestamp,
    coverage_from_manifest,
    iter_rows,
    write_rows,
)
from joseph_dal.verify import AdmittedRevision


def _week() -> date:
    today = datetime.now(UTC).date()
    return today - timedelta(days=today.weekday())


class _Export:
    def __init__(
        self,
        spec: RowProviderSpec,
        schema_version: str,
        pairs: list[tuple[CoverageCell, Row]],
        boundary: date,
    ) -> None:
        self.spec, self.schema_version, self.pairs, self.boundary = (
            spec,
            schema_version,
            pairs,
            boundary,
        )

    def export(self, capability: str, window: Window | None, out_dir: Path) -> RevisionRecord:
        return write_rows(
            self.pairs,
            spec=self.spec,
            schema_version=self.schema_version,
            out_dir=out_dir,
            boundary=self.boundary,
        )


class RowMemorySource:
    """Serve a row provider's fetched rows for one run, shaped like a stored revision's rows."""

    availability = "fetched_rows_unreceipted"

    def __init__(self, spec: RowProviderSpec, declaration: CapabilityDeclaration) -> None:
        self.spec, self.declaration = spec, declaration

    @property
    def provider_id(self) -> str:
        return self.spec.provider_id

    def rows(self, demand: frozenset[CoverageCell]) -> Iterator[tuple[CoverageCell, datetime, Row]]:
        spec = self.spec
        for cell, row in iter_cells(spec, spec.fetch(demand)):
            if cell not in demand:
                raise RowProviderError(
                    f"row provider {spec.provider_id!r} returned an unrequested cell {cell}"
                )
            missing = [name for name in spec.fields if name not in row]
            if missing:
                raise RowProviderError(
                    f"row provider {spec.provider_id!r} row for {cell} "
                    f"is missing declared fields: {missing}"
                )
            shaped = {"day": cell.day, "symbol": cell.symbol, "known_at": row.get("known_at")}
            shaped.update((name, row[name]) for name in spec.fields)
            yield cell, _timestamp(cell), shaped


def register_row_provider(
    spec: RowProviderSpec,
    *,
    registry: SchemaRegistry,
    controlled: bool = True,
    offline_config: Mapping[str, str] | None = None,
    transports: tuple[Transport, ...] = ("live", "file"),
    published_only: bool = False,
    week: Callable[[], date] = _week,
) -> BatchProviderRegistration:
    """Wrap a validated row-provider specification into a batch provider registration.

    ``published_only`` selects the boundary per revision instead of the clock, as a
    file-only replay registration does; ``week`` supplies the current closed-week boundary.
    """
    registry.validate(spec)
    schema_version = registry.for_capability(spec.capability_id).schema_version

    declared_transports, replay_only = transports, published_only

    class Provider:
        provider_id = spec.provider_id
        source = spec.source
        transports = declared_transports
        published_only = replay_only
        receipt_name = "receipt.json"
        cache_default = spec.cache_default
        row_spec = spec

        capabilities = (
            CapabilityDeclaration(
                capability_id=spec.capability_id,
                schema_version=schema_version,
                source=spec.source,
                history_mode=spec.history_mode,
                derived_from=spec.derived_from or None,
            ),
        )

        if spec.auth_source is not None:
            auth_source = staticmethod(spec.auth_source)

        @staticmethod
        def compatible(revision: AdmittedRevision) -> bool:
            record = revision.record
            return (
                record.capability_id == spec.capability_id
                and record.source == spec.source
                and record.schema_version == schema_version
            )

        @staticmethod
        def closed_week_before() -> date:
            return week()

        @staticmethod
        def closed_week_before_for_revision(revision: AdmittedRevision) -> date:
            # Unstamped snapshots remain replayable but never become automatic hits.
            if not any(f.path == BOUNDARY_PATH for f in revision.record.files):
                return date.min
            raw = revision.read_bytes(BOUNDARY_PATH)
            return min(week(), date.fromisoformat(raw.decode()))

        @staticmethod
        def coverage(revision: AdmittedRevision) -> Coverage:
            from joseph_dal.partitioned import read_partition_manifest

            return coverage_from_manifest(
                read_partition_manifest(revision), spec=spec, schema_version=schema_version
            )

        @staticmethod
        def iter_events(
            revision: AdmittedRevision, capability: str
        ) -> Iterator[tuple[CoverageCell, datetime, Row]]:
            return iter_rows(revision, spec=spec)

        @staticmethod
        def iter_events_scoped(
            revision: AdmittedRevision, capability: str, *, cells: frozenset[CoverageCell]
        ) -> Iterator[tuple[CoverageCell, datetime, Row]]:
            return iter_rows(revision, spec=spec, cells=cells)

        def acquire(self, gaps: frozenset[CoverageCell], *, target_dir: Path) -> Iterator[Path]:
            pairs = list(iter_cells(spec, spec.fetch(gaps)))
            seen: set[CoverageCell] = set()
            for cell, _ in pairs:
                if cell not in gaps:
                    raise RowProviderError(
                        f"row provider {spec.provider_id!r} returned an unrequested cell {cell}"
                    )
                if cell in seen:
                    raise RowProviderError(
                        f"row provider {spec.provider_id!r} returned a duplicate cell {cell}"
                    )
                seen.add(cell)
            if not pairs:
                return
            boundary = week()
            canonical = json.dumps(
                {
                    "boundary": boundary.isoformat(),
                    "rows": [
                        [cell.day.isoformat() if cell.day else None, cell.symbol, row]
                        for cell, row in pairs
                    ],
                },
                sort_keys=True,
                default=str,
            ).encode()
            destination = target_dir / hashlib.sha256(canonical).hexdigest()
            publish_revision(
                _Export(spec, schema_version, pairs, boundary),
                spec.capability_id,
                None,
                destination,
                receipt_name="receipt.json",
            )
            yield destination

    module = ModuleType("row_provider_registration")
    vars(module)["DAL_PROVIDERS"] = {spec.provider_id: Provider}
    return discover_batch_providers([module], controlled=controlled, offline_config=offline_config)[
        spec.provider_id
    ]
