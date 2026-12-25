"""Register a row provider as a DAL batch provider: DAL packages and reads.

The wrapper is the public form of ``function_source._registration``: the provider
supplies rows, and this module owns admission, the partitioned layout, digests,
receipts and every read method the batch source calls.
"""

from __future__ import annotations

import hashlib
import json
from collections.abc import Callable, Iterable, Iterator, Mapping
from datetime import UTC, date, datetime, timedelta
from functools import cache
from pathlib import Path
from types import ModuleType
from typing import Any, cast

from joseph_api import RevisionRecord

from joseph_dal.batch import BatchProviderRegistration, _BatchSource, discover_batch_providers
from joseph_dal.capability_ids import CANONICAL_CAPABILITY_IDS, MINUTE_CAPABILITY_IDS
from joseph_dal.coverage import Coverage, CoverageCell
from joseph_dal.protocols import CapabilityDeclaration, Transport, Window
from joseph_dal.publish import publish_revision
from joseph_dal.row_provider import (
    Row,
    RowFetchResult,
    RowProviderError,
    RowProviderSpec,
    SchemaReaderMissing,
    SchemaRegistry,
    _clocked_fields,
    _schema_clocked_fields,
    check_missing,
    iter_cells,
)
from joseph_dal.row_store import (
    BOUNDARY_PATH,
    _pack,
    _timestamp,
    coverage_from_manifest,
    iter_rows,
    supplies_fields,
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
        conditional_fields: tuple[str, ...],
        empty: frozenset[CoverageCell],
        completeness: Mapping[CoverageCell, datetime] | None = None,
    ) -> None:
        self.conditional_fields = conditional_fields
        self.empty = empty
        self.completeness = completeness or {}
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
            conditional_fields=self.conditional_fields,
            empty_cells=self.empty,
            completeness=self.completeness,
        )


def validate_intervals(spec: RowProviderSpec, demand: frozenset[CoverageCell]) -> None:
    if spec.capability_id in MINUTE_CAPABILITY_IDS:
        intervals = {cell.interval for cell in demand}
        from joseph_dal.schemas import capability_descriptor

        capability_descriptor(spec.capability_id).interval_rule.reject_undeclared(
            spec.capability_id, intervals
        )
        if len(intervals) != 1 or not intervals <= set(spec.supported_intervals):
            raise RowProviderError(f"unsupported minute interval: {sorted(intervals, key=str)!r}")


def _fetch(
    spec: RowProviderSpec,
    demand: frozenset[CoverageCell],
    attestation: Callable[[frozenset[CoverageCell], tuple[Row, ...]], Iterable[CoverageCell]]
    | None = None,
    *,
    optional_pit_fields: tuple[str, ...] = (),
    schema_fields: tuple[str, ...] = (),
    schema_pit_fields: tuple[str, ...] = (),
) -> tuple[list[tuple[CoverageCell, Row]], frozenset[CoverageCell], dict[CoverageCell, datetime]]:
    validate_intervals(spec, demand)
    result = spec.fetch(demand)
    completeness: dict[CoverageCell, datetime] = {}
    if isinstance(result, RowFetchResult):
        rows, empty = result.rows, frozenset(result.covered_empty)
        completeness = dict(result.completeness)
    else:
        rows, empty = result, frozenset()
    pairs = list(iter_cells(spec, rows))
    from joseph_dal.schemas import (
        CONTRACT_DAY,
        CONTRACT_DAY_V2,
        FUTURES_V2_SCHEMAS,
        default_registry,
    )

    try:
        clock_schema = default_registry().for_capability(spec.capability_id)
    except ValueError:
        clock_schema = None
    if clock_schema is not None and clock_schema.fields != schema_fields:
        clock_schema = None

    current = next(
        (
            schema
            for schema in FUTURES_V2_SCHEMAS
            if schema.capability_id == spec.capability_id and schema.fields == schema_fields
        ),
        None,
    )
    optional_enabled = bool(set(spec.pit_fields) & set(optional_pit_fields))
    checked = []
    for cell, row in pairs:
        is_index = row.get("asset_type") == "INDEX"
        if is_index:
            if not schema_fields:
                raise RowProviderError("index observations require a validated schema")
            undeclared = (
                (set(row) & set(schema_fields)) - set(spec.fields) - {"asset_type", "tradable"}
            )
            if undeclared:
                raise RowProviderError(
                    f"index observation contains undeclared fields: {sorted(undeclared)}"
                )
            if row.get("tradable", False) is not False:
                raise RowProviderError("index observations cannot be tradable")
            row = {**row, "tradable": False}
        fields = (
            set(spec.pit_fields) if optional_enabled or spec.capability_id == "spot-bar" else set()
        )
        if not spec.pit_fields and spec.capability_id in (
            "future-bar",
            "future-contract-catalog",
            "execution-terms",
        ):
            fields.update(set(schema_pit_fields) & set(spec.fields))
        if current is not None:
            fields.update(set(current.pit_fields) & set(spec.fields))
            if current is CONTRACT_DAY_V2:
                misplaced = set(CONTRACT_DAY.optional_fields).intersection(row)
                if misplaced:
                    raise RowProviderError(
                        f"future-bar v2 rejects legacy fields {sorted(misplaced)}"
                    )
        if is_index:
            fields.update(set(spec.fields) - {"asset_type", "tradable"})
        if clock_schema is not None and clock_schema.require_field_clocks:
            fields.update(set(schema_pit_fields) & set(spec.fields))
        if fields:
            if row.get("availability_basis") == "assumed":
                raise RowProviderError("assumed availability cannot support point-in-time fields")
            if (
                (
                    spec.capability_id == "spot-bar"
                    or (clock_schema is not None and clock_schema.require_field_clocks)
                )
                and row.get("timestamp") is None
                and row.get("known_at") is not None
            ):
                row = {**row, "timestamp": row["known_at"]}
            _schema_clocked_fields(spec.capability_id, row, _timestamp(cell, row))
            validated = _clocked_fields(row, _timestamp(cell, row), fields)
            if clock_schema is None or not (
                clock_schema.require_field_clocks or (clock_schema.index_field_clocks and is_index)
            ):
                row = validated
        checked.append((cell, row))
    pairs = checked
    if spec.capability_id == "security-status" and len({cell for cell, _ in pairs}) != len(pairs):
        raise RowProviderError("duplicate security-status coverage cell")
    if spec.capability_id == "corporate-action":
        identities = [(cell, row.get("event_id")) for cell, row in pairs]
        if any(not isinstance(event_id, str) or not event_id.strip() for _, event_id in identities):
            raise RowProviderError("corporate-action requires a nonempty event_id")
        if len(set(identities)) != len(identities):
            raise RowProviderError("duplicate corporate-action event_id in coverage cell")
    if any(cell not in demand for cell, _ in pairs):
        raise RowProviderError(f"row provider {spec.provider_id!r} returned an unrequested cell")
    if attestation is not None:
        empty |= frozenset(attestation(demand, tuple(row for _, row in pairs)))
    if spec.capability_id == "security-status" and empty:
        raise RowProviderError("security-status requires a row for every covered cell")
    if (
        any(not isinstance(cell, CoverageCell) for cell in empty)
        or not empty <= demand
        or empty & {cell for cell, _ in pairs}
    ):
        raise RowProviderError("invalid covered empty cells")
    if completeness and (
        spec.capability_id != "future-contract-catalog"
        or any(not isinstance(cell, CoverageCell) or cell not in demand for cell in completeness)
        or any(
            not isinstance(stamp, datetime) or stamp.utcoffset() is None
            for stamp in completeness.values()
        )
    ):
        raise RowProviderError("invalid catalog completeness evidence")
    if spec.capability_id == "future-contract-catalog" and not empty <= set(completeness):
        raise RowProviderError("catalog completeness evidence missing for covered empty cells")
    return pairs, empty, completeness


class RowMemorySource:
    """Serve a row provider's fetched rows for one run, shaped like a stored revision's rows."""

    availability = "fetched_rows_unreceipted"
    allow_multiple_rows = True

    def __init__(
        self,
        spec: RowProviderSpec,
        declaration: CapabilityDeclaration,
        conditional_fields: tuple[str, ...] = (),
        covered_empty: Callable[[frozenset[CoverageCell], tuple[Row, ...]], Iterable[CoverageCell]]
        | None = None,
        optional_pit_fields: tuple[str, ...] = (),
        schema_fields: tuple[str, ...] = (),
        schema_pit_fields: tuple[str, ...] = (),
    ) -> None:
        self.schema_pit_fields = schema_pit_fields
        self.schema_fields = schema_fields
        self.optional_pit_fields = optional_pit_fields
        self.spec, self.declaration = spec, declaration
        self.conditional_fields = conditional_fields
        self.attestation = covered_empty
        self.empty: frozenset[CoverageCell] = frozenset()

    @property
    def provider_id(self) -> str:
        return self.spec.provider_id

    def rows(self, demand: frozenset[CoverageCell]) -> Iterator[tuple[CoverageCell, datetime, Row]]:
        spec = self.spec
        pairs, self.empty, _ = _fetch(
            spec,
            demand,
            self.attestation,
            optional_pit_fields=self.optional_pit_fields,
            schema_fields=self.schema_fields,
            schema_pit_fields=self.schema_pit_fields,
        )
        for cell, row in pairs:
            missing = check_missing(spec, cell, row, conditional_fields=self.conditional_fields)
            shaped = dict(row)
            shaped["day"] = cell.day
            shaped.setdefault("symbol", cell.symbol)
            shaped.setdefault("known_at", None)
            if missing:
                shaped["missing"] = list(missing)
            yield cell, _timestamp(cell, row), shaped


def register_row_provider(
    spec: RowProviderSpec,
    *,
    registry: SchemaRegistry,
    controlled: bool = True,
    offline_config: Mapping[str, str] | None = None,
    transports: tuple[Transport, ...] | None = None,
    published_only: bool = False,
    week: Callable[[], date] = _week,
    previous_reader: BatchProviderRegistration | None = None,
    covered_empty: Callable[[frozenset[CoverageCell], tuple[Row, ...]], Iterable[CoverageCell]]
    | None = None,
) -> BatchProviderRegistration:
    """Wrap a validated row-provider specification into a batch provider registration.

    ``published_only`` selects the boundary per revision instead of the clock, as a
    file-only replay registration does; ``week`` supplies the current closed-week boundary.
    """
    canonical = CANONICAL_CAPABILITY_IDS.get(spec.capability_id, spec.capability_id)
    if canonical != spec.capability_id:
        raise RowProviderError(f"retired capability {spec.capability_id!r}; use {canonical!r}")
    registry.validate(spec)
    schema = registry.for_capability(spec.capability_id)
    schema_version = schema.schema_version
    if previous_reader is not None:
        previous = previous_reader.capabilities.get(spec.capability_id)
        if (
            previous is None
            or previous.schema_version != schema.previous_version
            or previous.source != spec.source
        ):
            raise RowProviderError(
                f"previous reader for {spec.capability_id!r} does not match {schema.previous_version!r}"
            )

    @cache
    def previous_offline() -> Any:
        if previous_reader is None:
            raise SchemaReaderMissing(
                f"capability {spec.capability_id!r} schema version {schema.previous_version!r} has no registered compatible reader"
            )
        declaration = previous_reader.capabilities[spec.capability_id]
        source = _BatchSource(previous_reader, declaration, "strict_local", Path(), Path())
        source._check_offline_methods(cached=False)
        return source.offline

    declared_transports = spec.transports if transports is None else transports
    replay_only = published_only
    empty_attestation = covered_empty

    class Provider:
        provider_id = spec.provider_id
        source = spec.source
        transports = declared_transports
        published_only = replay_only
        receipt_name = "receipt.json"
        cache_default = spec.cache_default
        row_spec = spec
        evidence_type = spec.evidence_type
        evidence_ref = spec.evidence_ref
        row_covered_empty = (
            staticmethod(empty_attestation) if empty_attestation is not None else None
        )
        row_conditional_fields = schema.conditional_fields
        row_optional_pit_fields = schema.optional_pit_fields
        row_schema_fields = schema.fields
        row_schema_pit_fields = schema.pit_fields

        capabilities = (
            CapabilityDeclaration(
                capability_id=spec.capability_id,
                schema_version=schema_version,
                previous_schema_version=schema.previous_version,
                source=spec.source,
                history_mode=spec.history_mode,
                derived_from=spec.derived_from or None,
                projected_from=spec.projected_from or None,
            ),
        )

        if spec.auth_source is not None:
            auth_source = staticmethod(spec.auth_source)

        @staticmethod
        def admit_schema_version(version: str) -> None:
            registry.admit_version(spec.capability_id, version)

        @staticmethod
        def compatible(revision: AdmittedRevision) -> bool:
            record = revision.record
            if record.capability_id != spec.capability_id or record.source != spec.source:
                return False
            registry.admit_version(spec.capability_id, record.schema_version)
            if record.schema_version == schema_version:
                return supplies_fields(revision, spec.fields)
            return cast(bool, previous_offline().compatible(revision))

        @staticmethod
        def closed_week_before() -> date:
            return week()

        @staticmethod
        def closed_week_before_for_revision(revision: AdmittedRevision) -> date:
            registry.admit_version(spec.capability_id, revision.record.schema_version)
            if revision.record.schema_version != schema_version:
                return cast(date, previous_offline().closed_week_before_for_revision(revision))
            # Unstamped snapshots remain replayable but never become automatic hits.
            if not any(f.path == BOUNDARY_PATH for f in revision.record.files):
                return date.min
            raw = revision.read_bytes(BOUNDARY_PATH)
            return min(week(), date.fromisoformat(raw.decode()))

        @staticmethod
        def coverage(revision: AdmittedRevision) -> Coverage:
            from joseph_dal.partitioned import read_partition_manifest

            if revision.record.schema_version != schema_version:
                return cast(Coverage, previous_offline().coverage(revision))
            return coverage_from_manifest(
                read_partition_manifest(revision),
                spec=spec,
                schema_version=schema_version,
                revision=revision,
            )

        @staticmethod
        def covered_empty(revision: AdmittedRevision) -> frozenset[CoverageCell]:
            from joseph_dal.partitioned import read_partition_manifest

            declared = {f.path for f in revision.record.files}
            if "partitions.json" not in declared and "row-format.json" not in declared:
                return frozenset()
            return read_partition_manifest(revision).empty_cells

        @staticmethod
        def iter_events(
            revision: AdmittedRevision, capability: str
        ) -> Iterator[tuple[CoverageCell, datetime, Row]]:
            if revision.record.schema_version != schema_version:
                return cast(
                    Iterator[tuple[CoverageCell, datetime, Row]],
                    previous_offline().iter_events(revision, capability),
                )
            return iter_rows(revision, spec=spec)

        @staticmethod
        def iter_events_scoped(
            revision: AdmittedRevision, capability: str, *, cells: frozenset[CoverageCell]
        ) -> Iterator[tuple[CoverageCell, datetime, Row]]:
            if revision.record.schema_version != schema_version:
                return (
                    event
                    for event in previous_offline().iter_events(revision, capability)
                    if event[0] in cells
                )
            return iter_rows(revision, spec=spec, cells=cells)

        def acquire(self, gaps: frozenset[CoverageCell], *, target_dir: Path) -> Iterator[Path]:
            pairs, empty, completeness = _fetch(
                spec,
                gaps,
                covered_empty,
                optional_pit_fields=schema.optional_pit_fields,
                schema_fields=schema.fields,
                schema_pit_fields=schema.pit_fields,
            )
            if not pairs and not empty:
                return
            boundary = week()
            canonical = json.dumps(
                _pack(
                    {
                        "source": spec.source,
                        "capability": spec.capability_id,
                        "interval": next(iter(gaps)).interval if gaps else None,
                        "schema_version": schema_version,
                        "fields": spec.fields,
                        "boundary": boundary.isoformat(),
                        **(
                            {
                                "empty": [
                                    (cell.day.isoformat() if cell.day else None, cell.symbol)
                                    for cell in sorted(
                                        empty,
                                        key=lambda c: (
                                            c.day is not None,
                                            c.day or date.min,
                                            c.symbol is not None,
                                            c.symbol or "",
                                        ),
                                    )
                                ]
                            }
                            if empty
                            else {}
                        ),
                        **(
                            {
                                "completeness": [
                                    [
                                        cell.day.isoformat() if cell.day else None,
                                        cell.symbol,
                                        at.isoformat(),
                                    ]
                                    for cell, at in sorted(
                                        completeness.items(),
                                        key=lambda item: (
                                            item[0].day or date.min,
                                            item[0].symbol or "",
                                        ),
                                    )
                                ]
                            }
                            if completeness
                            else {}
                        ),
                        "rows": [
                            [cell.day.isoformat() if cell.day else None, cell.symbol, row]
                            for cell, row in pairs
                        ],
                    }
                ),
                sort_keys=True,
                separators=(",", ":"),
                allow_nan=False,
            ).encode()
            destination = target_dir / hashlib.sha256(canonical).hexdigest()
            publish_revision(
                _Export(
                    spec,
                    schema_version,
                    pairs,
                    boundary,
                    schema.conditional_fields,
                    empty,
                    completeness,
                ),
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
