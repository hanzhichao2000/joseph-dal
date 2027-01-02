"""Register a row provider as a DAL batch provider: DAL packages and reads.

The wrapper is the public form of ``function_source._registration``: the provider
supplies rows, and this module owns admission, the partitioned layout, digests,
receipts and every read method the batch source calls.
"""

from __future__ import annotations

import hashlib
import json
import os
from collections.abc import Callable, Iterable, Iterator, Mapping
from datetime import UTC, date, datetime, timedelta
from functools import cache
from pathlib import Path
from types import ModuleType
from typing import TYPE_CHECKING, Any, cast

from joseph_api import RevisionRecord

from joseph_dal.batch import BatchProviderRegistration, _BatchSource, discover_batch_providers
from joseph_dal.capability_ids import (
    CANONICAL_CAPABILITY_IDS,
    CRYPTO_HISTORY_IDS,
    MINUTE_CAPABILITY_IDS,
)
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
    _historical_daily,
    _schema_clocked_fields,
    check_missing,
    iter_cells,
)
from joseph_dal.row_store import (
    BOUNDARY_PATH,
    _cell_day,
    _pack,
    _partition_path,
    _timestamp,
    coverage_from_manifest,
    iter_rows,
    supplies_fields,
    write_rows,
)
from joseph_dal.schemas import _row_policy
from joseph_dal.verify import AdmittedRevision, _full_verification, admit_receipt_file
from joseph_dal.verify_cache import personal_namespace

if TYPE_CHECKING:
    from joseph_dal.crypto_history import FundingZeroEventDay


class _RegisteredRows:
    """DAL-owned registration identity, independent of provider naming."""

    _snapshot_registration: tuple[object, ...] | None = None

    @classmethod
    def _snapshot_methods(cls) -> tuple[object, ...]:
        names = (
            "row_spec",
            "acquire",
            "iter_events_scoped",
            "iter_events",
            "coverage",
            "compatible",
        )
        return (cls, *(vars(cls)[name] for name in names))


def native_snapshot_provider(provider: Any) -> bool:
    """Require the exact host adapter and unmodified decoding and acquisition methods."""
    return (
        isinstance(provider, type)
        and issubclass(provider, _RegisteredRows)
        and provider._snapshot_registration is not None
        and provider._snapshot_registration[0] is provider
        and provider._snapshot_registration == provider._snapshot_methods()
    )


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
        catalog_members: Mapping[CoverageCell, tuple[str, ...]] | None = None,
        catalog_evidence: Mapping[CoverageCell, Mapping[str, Any]] | None = None,
        funding_zero_days: bytes | None = None,
    ) -> None:
        self.conditional_fields = conditional_fields
        self.empty = empty
        self.completeness = completeness or {}
        self.catalog_members = catalog_members or {}
        self.catalog_evidence = catalog_evidence or {}
        self.funding_zero_days = funding_zero_days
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
            catalog_members=self.catalog_members,
            catalog_evidence=self.catalog_evidence,
            funding_zero_days=self.funding_zero_days,
        )


def validate_intervals(spec: RowProviderSpec, demand: frozenset[CoverageCell]) -> None:
    if spec.capability_id in CRYPTO_HISTORY_IDS:
        from joseph_dal.crypto_history import validate_crypto_cells

        validate_crypto_cells(spec.capability_id, demand)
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
    research_members_out: dict[CoverageCell, tuple[str, ...]] | None = None,
    research_evidence_out: dict[CoverageCell, Mapping[str, Any]] | None = None,
    funding_zero_days_out: dict[CoverageCell, FundingZeroEventDay] | None = None,
) -> tuple[list[tuple[CoverageCell, Row]], frozenset[CoverageCell], dict[CoverageCell, datetime]]:
    validate_intervals(spec, demand)
    policy = _row_policy(spec.capability_id)
    if policy.paired_archive:
        raise RowProviderError(
            f"{spec.capability_id} acquisition requires explicit paired dispatch"
        )
    result = spec.fetch(demand)
    completeness: dict[CoverageCell, datetime] = {}
    catalog_members: Mapping[CoverageCell, tuple[str, ...]] = {}
    catalog_evidence: Mapping[CoverageCell, Mapping[str, Any]] = {}
    funding_zero_days: Mapping[CoverageCell, FundingZeroEventDay] = {}
    if isinstance(result, RowFetchResult):
        rows, empty = result.rows, frozenset(result.covered_empty)
        completeness = dict(result.completeness)
        catalog_members = result.catalog_members
        catalog_evidence = result.catalog_evidence
        funding_zero_days = dict(result.funding_zero_days)
        if bool(catalog_members) != (result.research_mode is True):
            raise RowProviderError("catalog members require explicit research mode")
    else:
        rows, empty = result, frozenset()
    if policy.exact_archive_replay:
        if (
            attestation is not None
            or completeness
            or catalog_members
            or catalog_evidence
            or set(funding_zero_days) != empty
        ):
            raise RowProviderError(f"{spec.capability_id} requires explicit archive records")
        # Reuse demand cells throughout packaging. A raw trade day can carry millions of rows.
        requested_cells = {cell: cell for cell in demand}
        pairs = [(requested_cells.get(cell, cell), row) for cell, row in iter_cells(spec, rows)]
        if spec.capability_id in CRYPTO_HISTORY_IDS:
            from joseph_dal.crypto_history import validate_crypto_history

            validate_crypto_history(
                demand,
                pairs,
                archive_binding=spec.archive_binding,
                funding_zero_days=funding_zero_days,
            )
        elif {cell for cell, _ in pairs} != demand:
            raise RowProviderError("archive rows must cover exactly the requested cells")
        if funding_zero_days_out is not None:
            funding_zero_days_out.update(funding_zero_days)
        return pairs, empty, {}
    if funding_zero_days:
        raise RowProviderError("funding zero-day evidence requires an exact archive")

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
        historical = (
            _historical_daily(spec.capability_id, row, _timestamp(cell, row))
            if row.get("research_convention") == "china-daily-18-v1"
            else False
        )
        if fields:
            if (
                not historical
                and row.get("availability_basis") == "assumed"
                and not (catalog_members and spec.capability_id == "future-contract-catalog")
            ):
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
    if catalog_members:
        _validate_catalog_members(spec, demand, pairs, empty, completeness, catalog_members)
        _validate_catalog_evidence(catalog_members, catalog_evidence, pairs)
        if research_members_out is None or research_evidence_out is None:
            raise RowProviderError("research catalog requires pinned replay")
        research_members_out.update(catalog_members)
        research_evidence_out.update(catalog_evidence)
    elif catalog_evidence:
        raise RowProviderError("catalog evidence requires research members")
    return pairs, empty, completeness


def _validate_catalog_members(
    spec: RowProviderSpec,
    demand: frozenset[CoverageCell],
    pairs: list[tuple[CoverageCell, Row]],
    empty: frozenset[CoverageCell],
    completeness: Mapping[CoverageCell, datetime],
    members: Mapping[CoverageCell, tuple[str, ...]],
) -> None:
    """Check independent roster evidence at acquisition; it is not yet a replay proof."""
    from joseph_dal.contract_binding import is_canonical_product_name
    from joseph_dal.futures_schema import _canonical_contract_symbol, _product_for_symbol

    if (
        spec.capability_id != "future-contract-catalog"
        or set(members) != ({cell for cell, _ in pairs} | set(empty))
        or not set(members) <= (set(demand) & set(completeness))
    ):
        raise RowProviderError("catalog members require complete matching product-day coverage")
    for cell, expected in members.items():
        if (
            type(cell.day) is not date
            or not is_canonical_product_name(cell.symbol)
            or not isinstance(expected, tuple)
            or any(not isinstance(symbol, str) for symbol in expected)
            or len(set(expected)) != len(expected)
        ):
            raise RowProviderError("invalid catalog members evidence")
        actual = []
        for row_cell, row in pairs:
            if row_cell != cell:
                continue
            symbol = row.get("symbol")
            if (
                not isinstance(symbol, str)
                or row.get("day") != cell.day
                or row.get("product") != cell.symbol
            ):
                raise RowProviderError("catalog member row scope mismatch")
            actual.append(symbol)
        try:
            valid_symbols = all(
                _product_for_symbol(symbol) == cell.symbol
                and _canonical_contract_symbol(symbol, cell.symbol) == symbol
                for symbol in expected
            )
        except (TypeError, ValueError, IndexError):
            valid_symbols = False
        if (
            not valid_symbols
            or len(actual) != len(set(actual))
            or set(actual) != set(expected)
            or (not expected) != (cell in empty)
        ):
            raise RowProviderError("catalog members do not match rows")


def _validate_catalog_evidence(
    members: Mapping[CoverageCell, tuple[str, ...]],
    evidence: Mapping[CoverageCell, Mapping[str, Any]],
    pairs: list[tuple[CoverageCell, Row]],
) -> None:
    import re

    if set(members) != set(evidence):
        raise RowProviderError("catalog evidence must cover the same product-day cells")
    for cell, item in evidence.items():
        if not isinstance(item, Mapping) or set(item) != {
            "source",
            "receipt_sha256",
            "contracts",
            "fetched_at",
            "availability_convention",
        }:
            raise RowProviderError("invalid catalog evidence fields")
        source, digest, contracts, fetched, convention = (
            item["source"],
            item["receipt_sha256"],
            item["contracts"],
            item["fetched_at"],
            item["availability_convention"],
        )
        if (
            not isinstance(source, str)
            or not source.strip()
            or not isinstance(digest, str)
            or re.fullmatch(r"[0-9a-f]{64}", digest) is None
            or not isinstance(contracts, tuple)
            or contracts != tuple(sorted(members[cell]))
            or not isinstance(convention, str)
            or not convention.strip()
            or (
                fetched is not None
                and (not isinstance(fetched, datetime) or fetched.utcoffset() != timedelta(0))
            )
        ):
            raise RowProviderError("invalid catalog source evidence")
        for row_cell, row in pairs:
            if row_cell == cell and (
                ("fetched_at" in row and row["fetched_at"] != fetched)
                or (
                    "availability_convention" in row
                    and row["availability_convention"] != convention
                )
            ):
                raise RowProviderError("catalog source evidence conflicts with row provenance")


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


def _calendar_runs(
    pairs: list[tuple[CoverageCell, Row]], empty: frozenset[CoverageCell]
) -> Iterator[tuple[list[tuple[CoverageCell, Row]], frozenset[CoverageCell]]]:
    """Keep whole civil months together, including months with only empty cells."""
    months: dict[str, list[tuple[CoverageCell, Row]]] = {}
    empty_months: dict[str, set[CoverageCell]] = {}
    for pair in pairs:
        months.setdefault(_partition_path(_cell_day(pair[0])), []).append(pair)
    for cell in empty:
        empty_months.setdefault(_partition_path(_cell_day(cell)), set()).add(cell)

    run: list[tuple[CoverageCell, Row]] = []
    run_empty: set[CoverageCell] = set()
    last: datetime | None = None
    for path in sorted(months.keys() | empty_months.keys()):
        if path in months:
            stamps = [_timestamp(*pair) for pair in months[path]]
            if last is not None and min(stamps) < last:
                yield run, frozenset(run_empty)
                run, run_empty = [], set()
            last = max(stamps)
            run.extend(months[path])
        run_empty.update(empty_months.get(path, ()))
    # The destination hash includes fetch order. Preserve it for unsplit snapshots.
    yield (pairs, empty) if len(run) == len(pairs) else (run, frozenset(run_empty))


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
    policy = _row_policy(spec.capability_id)

    from joseph_dal.lake_admission import LakeRows

    # The registration fixes the snapshot pin, schema, transform and research cutoff.
    # Remember only records compared against our own export by publish_revision.
    snapshot = (
        spec.evidence_type == "snapshot"
        and type(spec.fetch) is LakeRows
        and spec.transports == declared_transports == ("file",)
        and spec.auth_source is None
        and covered_empty is None
    )
    published: dict[
        tuple[int, tuple[Path, str] | None, Path, frozenset[CoverageCell]], RevisionRecord
    ] = {}

    class Provider(_RegisteredRows):
        provider_id = spec.provider_id
        source = spec.source
        transports = declared_transports
        published_only = replay_only
        single_revision = policy.exact_archive_replay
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
            from joseph_dal.row_store import CATALOG_MEMBERS_PATH, PAIR_SOURCE_PATH

            if any(f.path == CATALOG_MEMBERS_PATH for f in revision.record.files):
                raise RowProviderError("research catalog requires explicit research replay")
            if revision.record.schema_version != schema_version:
                return cast(Coverage, previous_offline().coverage(revision))
            manifest = read_partition_manifest(revision)
            if policy.paired_archive:
                if not any(item.path == PAIR_SOURCE_PATH for item in revision.record.files):
                    raise RowProviderError("archive revision has no paired dispatch evidence")
                pair_source = json.loads(revision.read_bytes(PAIR_SOURCE_PATH))
                value = (
                    pair_source.get("source_identity") if isinstance(pair_source, dict) else None
                )
                if (
                    not isinstance(value, str)
                    or not value.strip()
                    or (
                        spec.pair_source_identity is not None and spec.pair_source_identity != value
                    )
                ):
                    raise RowProviderError("archive revision pair source identity mismatch")
            funding_zero_days = {}
            if policy.exact_archive_replay:
                from joseph_dal.crypto_history import _read_funding_zero_days

                funding_zero_days = _read_funding_zero_days(revision, manifest.empty_cells)
            if spec.capability_id in CRYPTO_HISTORY_IDS:
                from joseph_dal.crypto_history import validate_crypto_history

                validate_crypto_history(
                    manifest.coverage.cells,
                    ((cell, row) for cell, _, row in iter_rows(revision, spec=spec)),
                    archive_binding=spec.archive_binding,
                    revision=revision,
                    funding_zero_days=funding_zero_days,
                )
            return coverage_from_manifest(
                manifest,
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
            empty = read_partition_manifest(revision).empty_cells
            if policy.exact_archive_replay:
                from joseph_dal.crypto_history import _read_funding_zero_days

                for cell, proof in _read_funding_zero_days(revision, empty).items():
                    proof.validate(cell, spec.archive_binding)
            return empty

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

        @staticmethod
        def iter_research_catalog(
            revision: AdmittedRevision, *, cells: frozenset[CoverageCell], cutoff: datetime
        ) -> Iterator[tuple[CoverageCell, datetime, Row]]:
            from joseph_dal.row_store import iter_research_catalog

            return iter_research_catalog(revision, spec=spec, cells=cells, cutoff=cutoff)

        def acquire(self, gaps: frozenset[CoverageCell], *, target_dir: Path) -> Iterator[Path]:
            catalog_members: dict[CoverageCell, tuple[str, ...]] = {}
            catalog_evidence: dict[CoverageCell, Mapping[str, Any]] = {}
            funding_zero_days: dict[CoverageCell, FundingZeroEventDay] = {}
            pairs, empty, completeness = _fetch(
                spec,
                gaps,
                covered_empty,
                optional_pit_fields=schema.optional_pit_fields,
                schema_fields=schema.fields,
                schema_pit_fields=schema.pit_fields,
                research_members_out=catalog_members,
                research_evidence_out=catalog_evidence,
                funding_zero_days_out=funding_zero_days,
            )
            if not pairs and not empty:
                return
            funding_zero_payload = None
            if funding_zero_days:
                from joseph_dal.crypto_history import _encode_funding_zero_days

                funding_zero_payload = _encode_funding_zero_days(funding_zero_days)
            boundary = date.max if self.single_revision else week()
            runs = (
                _calendar_runs(pairs, empty)
                if snapshot and spec.capability_id == "trading-calendar"
                else iter([(pairs, empty)])
            )
            for rows, run_empty in runs:
                scope = gaps
                if len(rows) != len(pairs):
                    scope = frozenset(cell for cell, _ in rows) | run_empty
                export = _Export(
                    spec,
                    schema_version,
                    rows,
                    boundary,
                    schema.conditional_fields,
                    run_empty,
                    completeness,
                    catalog_members,
                    catalog_evidence,
                    funding_zero_payload,
                )
                yield self._publish(target_dir, scope, export)

        def _publish(
            self, target_dir: Path, gaps: frozenset[CoverageCell], export: _Export
        ) -> Path:
            pairs, empty, boundary = export.pairs, export.empty, export.boundary
            completeness = export.completeness
            catalog_members, catalog_evidence = export.catalog_members, export.catalog_evidence
            funding_zero_payload = export.funding_zero_days
            row_identity: Any = None
            if self.single_revision:
                digest = hashlib.sha256()
                for _, row in pairs:
                    digest.update(
                        json.dumps(_pack(row), sort_keys=True, separators=(",", ":")).encode()
                    )
                    digest.update(b"\n")
                row_identity = digest.hexdigest()
            else:
                row_identity = [
                    [cell.day.isoformat() if cell.day else None, cell.symbol, row]
                    for cell, row in pairs
                ]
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
                        **(
                            {
                                "catalog_members": [
                                    [
                                        cell.day.isoformat() if cell.day else None,
                                        cell.symbol,
                                        sorted(symbols),
                                    ]
                                    for cell, symbols in sorted(
                                        catalog_members.items(),
                                        key=lambda x: (x[0].day, x[0].symbol),
                                    )
                                ]
                            }
                            if catalog_members
                            else {}
                        ),
                        **(
                            {
                                "catalog_evidence": [
                                    [
                                        cell.day.isoformat() if cell.day else None,
                                        cell.symbol,
                                        dict(item),
                                    ]
                                    for cell, item in sorted(
                                        catalog_evidence.items(),
                                        key=lambda x: (x[0].day, x[0].symbol),
                                    )
                                ]
                            }
                            if catalog_evidence
                            else {}
                        ),
                        **(
                            {"funding_zero_days": hashlib.sha256(funding_zero_payload).hexdigest()}
                            if funding_zero_payload is not None
                            else {}
                        ),
                        "rows": row_identity,
                    }
                ),
                sort_keys=True,
                separators=(",", ":"),
                allow_nan=False,
            ).encode()
            destination = target_dir / hashlib.sha256(canonical).hexdigest()
            # The destination hashes the freshly fetched rows, evidence, fields and boundary.
            key = None
            if snapshot and not _full_verification():
                key = os.getpid(), personal_namespace(), destination.absolute(), frozenset(gaps)
                expected = published.get(key)
                if expected is not None and destination.exists():
                    admit_receipt_file(destination, "receipt.json", expected)
                    return destination
            record = publish_revision(
                export,
                spec.capability_id,
                None,
                destination,
                receipt_name="receipt.json",
            )
            if key is not None:
                if len(published) >= 128:
                    published.clear()
                published[key] = record
            return destination

    if snapshot:
        Provider._snapshot_registration = Provider._snapshot_methods()
    module = ModuleType("row_provider_registration")
    vars(module)["DAL_PROVIDERS"] = {spec.provider_id: Provider}
    return discover_batch_providers([module], controlled=controlled, offline_config=offline_config)[
        spec.provider_id
    ]


class _VerifiedResearchCatalog:
    """Internal marker for a cutoff-bound, proof-verifying row reader."""


def _research_catalog_reader(provider: Any) -> Any:
    from joseph_dal.batch import _BatchSource

    return provider.registration.provider if isinstance(provider, _BatchSource) else provider


def is_research_catalog_provider(provider: Any) -> bool:
    actual = _research_catalog_reader(provider)
    return (
        isinstance(actual, type) and issubclass(actual, _VerifiedResearchCatalog)
    ) or isinstance(actual, _VerifiedResearchCatalog)


def _research_catalog_registration(
    registration: BatchProviderRegistration, cutoff: datetime
) -> BatchProviderRegistration:
    """Wrap a pinned row catalog with mandatory research evidence verification."""
    from dataclasses import replace

    original = registration.provider
    spec = getattr(original, "row_spec", None)
    if not isinstance(spec, RowProviderSpec) or spec.capability_id != "future-contract-catalog":
        raise RowProviderError("research replay requires a row catalog provider")
    if not isinstance(cutoff, datetime) or cutoff.utcoffset() is None:
        raise RowProviderError("research replay requires an aware cutoff")

    from joseph_dal.lake_admission import LakeRows

    if isinstance(spec.fetch, LakeRows):
        from joseph_dal.schemas import default_registry

        updated = replace(spec, fetch=replace(spec.fetch, research_catalog_cutoff=cutoff))
        rebuilt = register_row_provider(
            updated,
            registry=default_registry(),
            transports=registration.transports,
            published_only=getattr(original, "published_only", False) is True,
        )
        original = rebuilt.provider
        spec = updated
    catalog_spec: RowProviderSpec = spec

    class ResearchProvider(original, _VerifiedResearchCatalog):  # type: ignore[valid-type,misc]
        research_catalog_cutoff = cutoff

        @staticmethod
        def coverage(revision: AdmittedRevision) -> Coverage:
            from joseph_dal.row_store import verify_research_catalog_integrity

            coverage = verify_research_catalog_integrity(revision, spec=catalog_spec)
            visible = frozenset(
                item.cell for item in coverage.catalog_completeness if item.known_at <= cutoff
            )
            return replace(
                coverage,
                cells=coverage.cells & visible,
                catalog_completeness=tuple(
                    item for item in coverage.catalog_completeness if item.cell in visible
                ),
            )

        @staticmethod
        def iter_events_scoped(
            revision: AdmittedRevision, capability: str, *, cells: frozenset[CoverageCell]
        ) -> Iterator[tuple[CoverageCell, datetime, Row]]:
            from joseph_dal.row_store import iter_research_catalog

            if capability != catalog_spec.capability_id:
                raise RowProviderError("research catalog capability mismatch")
            return iter_research_catalog(revision, spec=catalog_spec, cells=cells, cutoff=cutoff)

        @staticmethod
        def iter_events(
            revision: AdmittedRevision, capability: str
        ) -> Iterator[tuple[CoverageCell, datetime, Row]]:
            from joseph_dal.partitioned import read_partition_manifest

            cells = read_partition_manifest(revision).coverage.cells
            return ResearchProvider.iter_events_scoped(revision, capability, cells=cells)

    return replace(registration, provider=ResearchProvider)


def _research_catalog_provenance(revisions: Iterable[Any]) -> dict[str, Any]:
    research = [item for item in revisions if is_research_catalog_provider(item.provider)]
    if not research:
        return {}
    return {
        "research_catalog": {
            "cutoff": _research_catalog_reader(
                research[0].provider
            ).research_catalog_cutoff.isoformat(),
            "historical_availability": "unknown",
            "warning": "research clock does not prove historical publication",
        }
    }


def _prepare_research_request(request: Any) -> Any:
    from dataclasses import replace

    from joseph_dal.admission import AdmissionError

    cutoff = request.research_catalog_cutoff
    if cutoff is None:
        return request
    if not isinstance(cutoff, datetime) or cutoff.utcoffset() is None:
        raise AdmissionError("research catalog cutoff must be timezone-aware")
    cutoffs = [
        request.context.cutoff,
        *(context.cutoff for context in request.capability_contexts.values()),
    ]
    cutoffs.extend(demand.cutoff for demand in request.physical_member_demands)
    if any(value is not None and value < cutoff for value in cutoffs):
        raise AdmissionError("research catalog cutoff exceeds a consumer cutoff")
    cap = "future-contract-catalog"
    if "execution-terms" in request.demands and not request.physical_member_demands:
        raise AdmissionError("research execution terms require fixed physical member proof")
    if request.read_policy != "strict_local" or not (
        cap in request.revisions
        or cap in request.replay_manifests
        or cap in request.lake_snapshots
        or request.manifest is not None
    ):
        raise AdmissionError("research catalog requires fixed strict_local replay")
    ids = request.sources.get(cap, ())
    if isinstance(ids, (str, bytes)) or len(ids) != 1 or ids[0] not in request.providers:
        raise AdmissionError("research catalog requires exactly one configured provider")
    providers = dict(request.providers)
    try:
        providers[ids[0]] = _research_catalog_registration(providers[ids[0]], cutoff)
    except (ValueError, TypeError) as exc:
        raise AdmissionError(f"invalid research catalog provider: {exc}") from exc
    return replace(request, providers=providers)
