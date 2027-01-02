"""Month-partitioned Parquet row store for DAL-packaged row providers.

The layout is the one ``joseph_dal.partitioned`` already reads: one
``partitions/YYYY-MM.parquet`` per month and a ``partitions.json`` manifest whose
partition bounds match the coverage each partition carries. Publishing here means a
window read can select partitions instead of decoding a whole revision.
"""

from __future__ import annotations

import hashlib
import json
import math
import re
from collections.abc import Iterable, Iterator, Mapping
from contextlib import ExitStack, contextmanager
from contextvars import ContextVar
from datetime import UTC, date, datetime, time
from importlib import import_module
from pathlib import Path
from typing import Any

from joseph_api import RevisionFile, RevisionRecord

from joseph_dal.capability_ids import MINUTE_CAPABILITY_IDS
from joseph_dal.coverage import CatalogCompleteness, Coverage, CoverageCell
from joseph_dal.partitioned import (
    Partition,
    PartitionManifest,
    _read_partition_manifest,
    iter_partitioned_rows,
)
from joseph_dal.row_provider import (
    MISSING_KEY,
    CapabilitySchema,
    Row,
    RowProviderError,
    RowProviderSpec,
    check_missing,
    normalize_row,
)
from joseph_dal.schemas import _row_policy
from joseph_dal.verify import AdmittedRevision

_EXACT_CLOCK: Any
try:
    _EXACT_CLOCK = import_module("joseph_api.clock").EpochNanosecond
except ImportError:
    _EXACT_CLOCK = None

MANIFEST_PATH = "partitions.json"
BOUNDARY_PATH = "boundary.txt"
# Written only when a row names a missing field, so revisions without diagnostics keep their ids.
MISSING_PATH = "missing.json"
PAYLOAD_PATH = "row-metadata.json"
ROW_FORMAT_PATH = "row-format.json"
ROW_METADATA_COLUMN = "_dal_metadata"
ROW_MISSING_COLUMN = "_dal_missing"
FIELDS_PATH = "row-fields.json"
PAIR_SOURCE_PATH = "pair-source.json"
# Written only when a catalog revision carries completeness evidence, so other revision ids hold.
COMPLETENESS_PATH = "catalog-completeness.json"
CATALOG_MEMBERS_PATH = "catalog-members.json"
_FORMAT_VERSION = 2


def _partition_path(day: date) -> str:
    return f"partitions/{day.year:04d}-{day.month:02d}.parquet"


def _digest(data: bytes) -> str:
    return hashlib.sha256(data).hexdigest()


def _cell_day(cell: CoverageCell) -> date:
    if cell.day is None:
        raise RowProviderError(f"cell {cell.symbol!r} has no day; row storage is by date")
    return cell.day


def _coarse_timestamp(value: Any) -> Any:
    if (isinstance(value, datetime) and type(value) is not datetime) or (
        isinstance(value, str) and re.search(r"[.,][0-9]{7,}", value)
    ):
        raise RowProviderError("partitioned row clocks require microsecond precision")
    return datetime.fromisoformat(value) if isinstance(value, str) else value


def _stored_timestamp(value: Any) -> datetime:
    if not isinstance(value, str):
        raise RowProviderError("expected an ISO row clock")
    clock: datetime = _coarse_timestamp(value)
    return clock


def _timestamp(cell: CoverageCell, row: Row | None = None) -> datetime:
    value = None if row is None else row.get("timestamp")
    known = None if row is None else row.get("known_at")
    minute = cell.capability_id in MINUTE_CAPABILITY_IDS
    if value is None and minute:
        value = known
        if value is None:
            raise RowProviderError("minute row requires explicit availability time")
    if value is None:
        return datetime.combine(_cell_day(cell), time.min, UTC)
    try:
        stamp = _coarse_timestamp(value)
        if not isinstance(stamp, datetime) or stamp.utcoffset() is None:
            raise ValueError
        if minute and known is not None:
            available = _coarse_timestamp(known)
            if (
                not isinstance(available, datetime)
                or available.utcoffset() is None
                or stamp < available
            ):
                raise ValueError
        if minute and row is not None and row.get("bar_timestamp") is not None:
            bar = _coarse_timestamp(row["bar_timestamp"])
            if not isinstance(bar, datetime) or bar.utcoffset() is None or stamp < bar:
                raise ValueError
        return stamp.astimezone(UTC)
    except RowProviderError:
        raise
    except (ValueError, TypeError):
        raise RowProviderError(
            "row timestamp or availability must be timezone-aware and not early"
        ) from None


def _pack(value: Any) -> Any:
    if type(value) is _EXACT_CLOCK:
        return ["utc-epoch-nanosecond-decimal-v1", str(value.epoch_ns)]
    if isinstance(value, datetime):
        if type(value) is not datetime:
            raise RowProviderError("unrecognized exact row clock type")
        return ["datetime", value.isoformat()]
    if isinstance(value, date):
        return ["date", value.isoformat()]
    if type(value) is float and math.isnan(value):
        return ["nan", None]
    if value is None or type(value) in (bool, int, float, str):
        return ["scalar", value]
    if isinstance(value, (list, tuple)):
        return ["tuple" if isinstance(value, tuple) else "list", [_pack(v) for v in value]]
    if isinstance(value, dict) and all(isinstance(k, str) for k in value):
        return ["dict", {k: _pack(v) for k, v in value.items()}]
    raise RowProviderError(f"unsupported row metadata type: {type(value).__name__}")


def _needs_tagged_column(value: Any) -> bool:
    return (
        (isinstance(value, datetime) and type(value) is not datetime)
        or isinstance(value, dict)
        or (isinstance(value, (list, tuple)) and any(_needs_tagged_column(item) for item in value))
    )


def _unpack(value: Any) -> Any:
    tag, payload = value
    if tag in ("utc-epoch-nanosecond-v1", "utc-epoch-nanosecond-decimal-v1"):
        if _EXACT_CLOCK is None:
            raise RowProviderError("exact row clocks require Joseph API nanosecond support")
        if tag == "utc-epoch-nanosecond-decimal-v1":
            if not isinstance(payload, str) or not re.fullmatch(r"0|-?[1-9][0-9]{0,18}", payload):
                raise RowProviderError("invalid exact row clock encoding")
            payload = int(payload)
        try:
            return _EXACT_CLOCK(payload)
        except (TypeError, ValueError) as exc:
            raise RowProviderError("invalid exact row clock value") from exc
    if tag == "datetime":
        return _stored_timestamp(payload)
    if tag == "date":
        return date.fromisoformat(payload)
    if tag == "nan" and payload is None:
        return float("nan")
    if tag == "scalar":
        return payload
    if tag in ("list", "tuple"):
        values = [_unpack(item) for item in payload]
        return tuple(values) if tag == "tuple" else values
    if tag == "dict":
        return {k: _unpack(v) for k, v in payload.items()}
    raise RowProviderError("invalid row metadata type")


def write_rows(
    pairs: Iterable[tuple[CoverageCell, Row]],
    *,
    spec: RowProviderSpec,
    schema_version: str,
    out_dir: Path,
    boundary: date | None = None,
    conditional_fields: tuple[str, ...] = (),
    empty_cells: frozenset[CoverageCell] = frozenset(),
    completeness: Mapping[CoverageCell, datetime] | None = None,
    catalog_members: Mapping[CoverageCell, tuple[str, ...]] | None = None,
    catalog_evidence: Mapping[CoverageCell, Mapping[str, Any]] | None = None,
    funding_zero_days: bytes | None = None,
) -> RevisionRecord:
    """Write ``(cell, row)`` pairs as one partitioned revision and return its record."""
    pairs = list(pairs)
    if catalog_members:
        from joseph_dal.row_registration import (
            _validate_catalog_evidence,
            _validate_catalog_members,
        )

        _validate_catalog_members(
            spec,
            frozenset(catalog_members),
            pairs,
            empty_cells,
            completeness or {},
            catalog_members,
        )
        _validate_catalog_evidence(catalog_members, catalog_evidence or {}, pairs)
        for entry in (catalog_evidence or {}).values():
            _coarse_timestamp(entry["fetched_at"])
    elif catalog_evidence:
        raise RowProviderError("catalog evidence requires research members")
    by_partition: dict[str, list[tuple[CoverageCell, Row]]] = {}
    ordinals: dict[CoverageCell, int] = {}
    for cell, row in pairs:
        row = normalize_row(spec, row)
        if cell.capability_id != spec.capability_id:
            raise RowProviderError(
                f"row provider {spec.provider_id!r} produced {cell.capability_id!r}"
            )
        check_missing(
            spec,
            cell,
            row,
            conditional_fields=conditional_fields,
            research_membership=cell in (catalog_members or {}),
        )
        _timestamp(cell, row)
        _coarse_timestamp(row.get("known_at"))
        ordinals[cell] = ordinals.get(cell, 0) + 1
        if spec.capability_id == "security-status" and ordinals[cell] > 1:
            raise RowProviderError("duplicate security-status coverage cell")
        by_partition.setdefault(_partition_path(_cell_day(cell)), []).append((cell, row))
    for cell in empty_cells:
        if spec.capability_id == "security-status":
            raise RowProviderError("security-status requires a row for every covered cell")
        if cell.capability_id != spec.capability_id or cell in ordinals:
            raise RowProviderError("invalid covered empty cells")
        by_partition.setdefault(_partition_path(_cell_day(cell)), [])
    if not by_partition:
        raise RowProviderError(f"row provider {spec.provider_id!r} returned no rows")
    encoded_fields = {
        name
        for entries in by_partition.values()
        for _, row in entries
        for name in spec.fields
        if _needs_tagged_column(row.get(name))
    }

    for clock in (completeness or {}).values():
        _coarse_timestamp(clock)

    files: list[RevisionFile] = []
    manifest_partitions: list[dict[str, Any]] = []
    out_dir.mkdir(parents=True, exist_ok=True)
    try:
        import pyarrow as pa
        import pyarrow.parquet as pq
    except ImportError as exc:
        raise RowProviderError("row storage needs pyarrow; install the parquet extra") from exc

    archive = _row_policy(spec.capability_id).exact_archive_replay
    last_stamp: datetime | None = None
    for path in sorted(by_partition):
        entries = sorted(
            by_partition[path], key=lambda item: (_timestamp(*item), item[0].symbol or "")
        )
        if entries:
            first_stamp = _timestamp(*entries[0])
            if last_stamp is not None and first_stamp < last_stamp:
                raise RowProviderError("row timestamps overlap partition order")
            last_stamp = _timestamp(*entries[-1])

        def column(name: str, values: list[Any], arrow_type: Any = None, *, at: str = path) -> Any:
            try:
                return pa.array(values, type=arrow_type)
            except (pa.ArrowException, TypeError, ValueError) as exc:
                raise RowProviderError(
                    f"row provider {spec.provider_id!r} field {name!r} in {at} has "
                    f"inconsistent or unsupported value types: {exc}"
                ) from exc

        target = out_dir / path
        target.parent.mkdir(parents=True, exist_ok=True)
        batch_size = 32_768 if archive else max(1, len(entries))
        with ExitStack() as writers:
            writer = None
            for start in range(0, max(1, len(entries)), batch_size):
                batch = entries[start : start + batch_size]
                columns: dict[str, Any] = {
                    "symbol": column("symbol", [cell.symbol for cell, _ in batch], pa.string()),
                    "day": column("day", [_cell_day(cell) for cell, _ in batch], pa.date32()),
                    "timestamp": column(
                        "timestamp",
                        [_timestamp(cell, row) for cell, row in batch],
                        pa.timestamp("us", tz="UTC"),
                    ),
                    "known_at": column("known_at", [row.get("known_at") for _, row in batch]),
                }
                columns[ROW_METADATA_COLUMN] = column(
                    ROW_METADATA_COLUMN,
                    [
                        json.dumps(
                            _pack(
                                {
                                    k: v
                                    for k, v in row.items()
                                    if k not in (*spec.fields, "day", "known_at", MISSING_KEY)
                                    and (k != "symbol" or v != cell.symbol)
                                }
                            ),
                            sort_keys=True,
                            separators=(",", ":"),
                            allow_nan=False,
                        )
                        for cell, row in batch
                    ],
                    pa.string(),
                )
                columns[ROW_MISSING_COLUMN] = column(
                    ROW_MISSING_COLUMN,
                    [
                        json.dumps(
                            check_missing(
                                spec,
                                cell,
                                row,
                                conditional_fields=conditional_fields,
                                research_membership=cell in (catalog_members or {}),
                            ),
                            separators=(",", ":"),
                        )
                        for cell, row in batch
                    ],
                    pa.string(),
                )
                for name in spec.fields:
                    values = [row.get(name) for _, row in batch]
                    if name in encoded_fields:
                        values = [
                            json.dumps(
                                _pack(value), sort_keys=True, separators=(",", ":"), allow_nan=False
                            )
                            if value is not None
                            else None
                            for value in values
                        ]
                        columns[name] = column(name, values, pa.string())
                    else:
                        # One month partition can exceed the 32-bit string offset with raw trades.
                        record_type = pa.large_string() if archive else None
                        columns[name] = column(name, values, record_type)
                table = pa.table(columns)
                if archive:
                    if writer is None:
                        writer = writers.enter_context(
                            pq.ParquetWriter(target, table.schema, compression="zstd")
                        )
                    writer.write_table(table)
                else:
                    pq.write_table(table, target, compression="zstd")
        data = target.read_bytes()
        files.append(RevisionFile(path=path, size=len(data), digest=_digest(data)))
        month_empty = {cell for cell in empty_cells if _partition_path(_cell_day(cell)) == path}
        covered = {cell for cell, _ in entries} | month_empty
        days = sorted(_cell_day(cell) for cell in covered)
        manifest_partitions.append(
            {
                "start": days[0].isoformat(),
                "end": days[-1].isoformat(),
                "path": path,
                "digest": _digest(data),
                "cells": [
                    [_cell_day(cell).isoformat(), cell.symbol, cell.interval]
                    if cell.interval is not None
                    else [_cell_day(cell).isoformat(), cell.symbol]
                    for cell in sorted(
                        covered,
                        key=lambda cell: (
                            _cell_day(cell),
                            cell.symbol is not None,
                            cell.symbol or "",
                        ),
                    )
                ],
            }
        )
    payload = json.dumps(
        {"version": 1, "encoded_fields": sorted(encoded_fields)},
        sort_keys=True,
        separators=(",", ":"),
    ).encode()
    (out_dir / ROW_FORMAT_PATH).write_bytes(payload)
    files.append(RevisionFile(path=ROW_FORMAT_PATH, size=len(payload), digest=_digest(payload)))
    auxiliary = [ROW_FORMAT_PATH]
    payload = json.dumps(spec.fields, separators=(",", ":")).encode()
    (out_dir / FIELDS_PATH).write_bytes(payload)
    files.append(RevisionFile(path=FIELDS_PATH, size=len(payload), digest=_digest(payload)))
    auxiliary.append(FIELDS_PATH)
    if boundary is not None:
        payload = boundary.isoformat().encode()
        (out_dir / BOUNDARY_PATH).write_bytes(payload)
        files.append(RevisionFile(path=BOUNDARY_PATH, size=len(payload), digest=_digest(payload)))
        auxiliary.append(BOUNDARY_PATH)
    if completeness:
        if any(cell not in ordinals and cell not in empty_cells for cell in completeness):
            raise RowProviderError("completeness evidence names an uncovered cell")
        payload = json.dumps(
            [
                [_cell_day(cell).isoformat(), cell.symbol, at.isoformat()]
                for cell, at in sorted(
                    completeness.items(),
                    key=lambda item: (_cell_day(item[0]), item[0].symbol or ""),
                )
            ],
            separators=(",", ":"),
        ).encode()
        (out_dir / COMPLETENESS_PATH).write_bytes(payload)
        files.append(
            RevisionFile(path=COMPLETENESS_PATH, size=len(payload), digest=_digest(payload))
        )
        auxiliary.append(COMPLETENESS_PATH)
    if catalog_members:
        assert catalog_evidence is not None and completeness is not None
        payload = json.dumps(
            {
                "version": 2,
                "entries": [
                    {
                        "day": _cell_day(cell).isoformat(),
                        "product": cell.symbol,
                        "contracts": list(catalog_evidence[cell]["contracts"]),
                        "source": catalog_evidence[cell]["source"],
                        "receipt_sha256": catalog_evidence[cell]["receipt_sha256"],
                        "fetched_at": (
                            catalog_evidence[cell]["fetched_at"].isoformat()
                            if catalog_evidence[cell]["fetched_at"] is not None
                            else None
                        ),
                        "availability_convention": catalog_evidence[cell][
                            "availability_convention"
                        ],
                        "known_at": completeness[cell].isoformat(),
                    }
                    for cell in sorted(
                        catalog_members, key=lambda item: (_cell_day(item), item.symbol or "")
                    )
                ],
            },
            sort_keys=True,
            separators=(",", ":"),
        ).encode()
        (out_dir / CATALOG_MEMBERS_PATH).write_bytes(payload)
        files.append(
            RevisionFile(path=CATALOG_MEMBERS_PATH, size=len(payload), digest=_digest(payload))
        )
        auxiliary.append(CATALOG_MEMBERS_PATH)
    if spec.pair_source_identity is not None:
        data = json.dumps(
            {"source_identity": spec.pair_source_identity}, separators=(",", ":")
        ).encode()
        (out_dir / PAIR_SOURCE_PATH).write_bytes(data)
        files.append(RevisionFile(path=PAIR_SOURCE_PATH, size=len(data), digest=_digest(data)))
        auxiliary.append(PAIR_SOURCE_PATH)
    if funding_zero_days is not None:
        from joseph_dal.crypto_history import FUNDING_ZERO_DAYS_PATH

        (out_dir / FUNDING_ZERO_DAYS_PATH).write_bytes(funding_zero_days)
        files.append(
            RevisionFile(
                path=FUNDING_ZERO_DAYS_PATH,
                size=len(funding_zero_days),
                digest=_digest(funding_zero_days),
            )
        )
        auxiliary.append(FUNDING_ZERO_DAYS_PATH)
    manifest = json.dumps(
        {
            "format_version": _FORMAT_VERSION,
            "partitions": manifest_partitions,
            "auxiliary_files": auxiliary,
            **(
                {
                    "empty_cells": [
                        [_cell_day(cell).isoformat(), cell.symbol, cell.interval]
                        if cell.interval is not None
                        else [_cell_day(cell).isoformat(), cell.symbol]
                        for cell in sorted(
                            empty_cells,
                            key=lambda c: (_cell_day(c), c.symbol is not None, c.symbol or ""),
                        )
                    ]
                }
                if empty_cells
                else {}
            ),
        },
        sort_keys=True,
        separators=(",", ":"),
    ).encode()
    (out_dir / MANIFEST_PATH).write_bytes(manifest)
    files.append(RevisionFile(path=MANIFEST_PATH, size=len(manifest), digest=_digest(manifest)))
    files.sort(key=lambda entry: entry.path)
    digest = RevisionRecord.compute_content_digest(
        spec.capability_id, schema_version, spec.source, files
    )
    return RevisionRecord(
        capability_id=spec.capability_id,
        schema_version=schema_version,
        source=spec.source,
        revision_id=digest,
        content_digest=digest,
        files=tuple(files),
    )


def supplies_fields(revision: AdmittedRevision, fields: tuple[str, ...]) -> bool:
    """Check the pinned column list without opening unrelated partitions."""
    if any(item.path == FIELDS_PATH for item in revision.record.files):
        names = json.loads(revision.read_bytes(FIELDS_PATH))
        return isinstance(names, list) and set(fields).issubset(names)

    # Older revisions only record column names in the Parquet footers.
    import pyarrow.parquet as pq

    for part in _read_partition_manifest(revision, verify_empty=False).partitions:
        with revision.open_verified(part.path) as stream:
            if not set(fields).issubset(pq.read_schema(stream).names):
                return False
    return True


def coverage_from_manifest(
    manifest: PartitionManifest,
    *,
    spec: RowProviderSpec,
    schema_version: str,
    revision: AdmittedRevision | None = None,
) -> Coverage:
    cells = frozenset(cell for part in manifest.partitions for cell in part.cells)
    is_catalog = spec.capability_id == "future-contract-catalog"
    if revision is None or not any(f.path == COMPLETENESS_PATH for f in revision.record.files):
        return Coverage(spec.source, schema_version, cells, True)
    evidence = tuple(
        CatalogCompleteness(
            CoverageCell(spec.capability_id, date.fromisoformat(day), symbol),
            revision.record.revision_id,
            revision.record.content_digest,
            _stored_timestamp(at),
        )
        for day, symbol, at in json.loads(revision.read_bytes(COMPLETENESS_PATH))
    )
    # Partial evidence keeps the revision incomplete and unadmittable as a catalog.
    complete = {item.cell for item in evidence} == cells
    if is_catalog and manifest.empty_cells:
        clock_cells = {
            item.cell
            for item in evidence
            if isinstance(item.known_at, datetime) and item.known_at.utcoffset() is not None
        }
        complete = clock_cells == (cells | manifest.empty_cells) and len(evidence) == len(
            clock_cells
        )
    return Coverage(
        spec.source,
        schema_version,
        cells,
        True,
        complete=complete,
        catalog_completeness=evidence if complete else (),
    )


def select_partitions(
    manifest: PartitionManifest, cells: frozenset[CoverageCell] | None
) -> tuple[Partition, ...]:
    """Partitions overlapping the requested cells; all of them when cells is None."""
    if cells is None:
        return manifest.partitions
    return tuple(part for part in manifest.partitions if part.cells & cells)


def _utc_timestamp(row: Row, stamp: datetime) -> None:
    _coarse_timestamp(stamp)
    _coarse_timestamp(row.get("known_at"))
    if row.get("timestamp") is not None:
        _coarse_timestamp(row["timestamp"])
        row["timestamp"] = stamp.isoformat()


def iter_rows(
    revision: AdmittedRevision,
    *,
    spec: RowProviderSpec | CapabilitySchema,
    cells: frozenset[CoverageCell] | None = None,
) -> Iterator[tuple[CoverageCell, datetime, Row]]:
    """Decode ordinary revisions without admitting research evidence."""
    if any(f.path == CATALOG_MEMBERS_PATH for f in revision.record.files):
        raise RowProviderError("research catalog requires explicit research replay")
    yield from _decode_rows(revision, spec=spec, cells=cells)


def _decode_rows(
    revision: AdmittedRevision,
    *,
    spec: RowProviderSpec | CapabilitySchema,
    cells: frozenset[CoverageCell] | None = None,
) -> Iterator[tuple[CoverageCell, datetime, Row]]:
    manifest = _read_partition_manifest(revision, verify_empty=False)
    wanted = manifest.coverage.cells if cells is None else cells
    fields = spec.fields
    if isinstance(spec, CapabilitySchema) and manifest.partitions:
        # A provider may supply only a subset of the capability columns.
        import pyarrow.parquet as pq

        supplied = None
        for part in manifest.partitions:
            if part.cells.isdisjoint(wanted):
                continue
            with revision.open_verified(part.path) as stream:
                names = pq.read_schema(stream).names
            present = tuple(field for field in spec.fields if field in names)
            if supplied is not None and present != supplied:
                raise RowProviderError("inconsistent capability fields across partitions")
            supplied = present
        if supplied is not None:
            fields = supplied
    columns = tuple(dict.fromkeys(("day", "symbol", "known_at", *fields)))
    if any(entry.path == ROW_FORMAT_PATH for entry in revision.record.files):
        format_info = json.loads(revision.read_bytes(ROW_FORMAT_PATH))
        if format_info.get("version") != 1:
            raise RowProviderError("unsupported row format")
        encoded_fields = format_info["encoded_fields"]
        projection = (*columns, ROW_METADATA_COLUMN, ROW_MISSING_COLUMN)
        for cell, stamp, row in iter_partitioned_rows(revision, cells=wanted, columns=projection):
            metadata = _unpack(json.loads(row.pop(ROW_METADATA_COLUMN)))
            missing_names = json.loads(row.pop(ROW_MISSING_COLUMN))
            for field in encoded_fields:
                if row.get(field) is not None:
                    row[field] = _unpack(json.loads(row[field]))
            metadata.pop("day", None)
            row.update(metadata)
            _utc_timestamp(row, stamp)
            if missing_names:
                row[MISSING_KEY] = missing_names
            yield cell, stamp, normalize_row(spec, row)
        return
    if (
        cells is not None
        and cells != manifest.coverage.cells
        and any(entry.path in (PAYLOAD_PATH, MISSING_PATH) for entry in revision.record.files)
    ):
        raise RowProviderError("legacy global metadata cannot be read with bounded scope")
    missing = read_missing(revision, spec=spec)
    metadata = {}
    encoded_fields = []
    if any(entry.path == PAYLOAD_PATH for entry in revision.record.files):
        raw = json.loads(revision.read_bytes(PAYLOAD_PATH))
        encoded_fields = raw.get("encoded_fields", [])
        metadata = {
            (CoverageCell(spec.capability_id, date.fromisoformat(day), symbol), ordinal): _unpack(
                payload
            )
            for day, symbol, ordinal, payload in raw["rows"]
        }
    ordinals: dict[CoverageCell, int] = {}
    for cell, stamp, row in iter_partitioned_rows(revision, cells=wanted, columns=columns):
        ordinal = ordinals.get(cell, 0)
        ordinals[cell] = ordinal + 1
        for field in encoded_fields:
            if row.get(field) is not None:
                row[field] = _unpack(json.loads(row[field]))
        extra = dict(metadata.get((cell, ordinal), {}))
        extra.pop("day", None)
        row.update(extra)
        _utc_timestamp(row, stamp)
        named = missing.get((cell, ordinal))
        if named:
            row[MISSING_KEY] = list(named)
        yield cell, stamp, normalize_row(spec, row)


_CatalogEvidence = tuple[
    dict[CoverageCell, tuple[str, ...]],
    dict[CoverageCell, dict[str, Any]],
    dict[CoverageCell, datetime],
]
_CatalogInput = tuple[Path, tuple[int, int], RevisionRecord, bytes]
_CATALOG_PARSE: ContextVar[tuple[_CatalogInput, _CatalogEvidence] | tuple[()] | None] = ContextVar(
    "catalog_parse", default=None
)


@contextmanager
def _catalog_parse_scope() -> Iterator[None]:
    """Keep only the most recent parse within one snapshot read, never its authorization."""
    token = _CATALOG_PARSE.set(())
    try:
        yield
    finally:
        _CATALOG_PARSE.reset(token)


def _read_research_catalog_evidence(revision: AdmittedRevision) -> _CatalogEvidence:
    if not any(f.path == CATALOG_MEMBERS_PATH for f in revision.record.files):
        raise RowProviderError("missing research catalog evidence")
    # Always use the current reader, including its file checks and personal slice guard.
    data = revision.read_bytes(CATALOG_MEMBERS_PATH)
    previous = _CATALOG_PARSE.get()
    if previous is None:
        return _parse_catalog_evidence(revision, data)
    key = revision._root, revision._root_identity, revision.record, data
    if previous and previous[0] == key:
        return previous[1]
    result = _parse_catalog_evidence(revision, data)
    _CATALOG_PARSE.set((key, result))
    return result


def _parse_catalog_evidence(revision: AdmittedRevision, data: bytes) -> _CatalogEvidence:
    raw = json.loads(data)
    if not isinstance(raw, dict) or set(raw) != {"version", "entries"} or raw["version"] != 2:
        raise RowProviderError("research catalog requires source evidence")
    members = {}
    evidence = {}
    evidence_clocks = {}
    for entry in raw["entries"]:
        if (
            not isinstance(entry, dict)
            or set(entry)
            != {
                "day",
                "product",
                "contracts",
                "source",
                "receipt_sha256",
                "fetched_at",
                "availability_convention",
                "known_at",
            }
            or not isinstance(entry["contracts"], list)
        ):
            raise RowProviderError("invalid research catalog evidence")
        cell = CoverageCell(
            revision.record.capability_id, date.fromisoformat(entry["day"]), entry["product"]
        )
        if cell in members:
            raise RowProviderError("duplicate research catalog evidence")
        members[cell] = tuple(entry["contracts"])
        evidence[cell] = {
            "source": entry["source"],
            "receipt_sha256": entry["receipt_sha256"],
            "contracts": members[cell],
            "fetched_at": _stored_timestamp(entry["fetched_at"])
            if entry["fetched_at"] is not None
            else None,
            "availability_convention": entry["availability_convention"],
        }
        evidence_clocks[cell] = _stored_timestamp(entry["known_at"])
    return members, evidence, evidence_clocks


def _read_verified_research_catalog(
    revision: AdmittedRevision,
    *,
    spec: RowProviderSpec,
    cells: frozenset[CoverageCell],
    cutoff: datetime | None,
) -> Iterator[tuple[CoverageCell, datetime, Row]]:
    """Verify full revision integrity and enforce the cutoff on requested cells."""
    from joseph_dal.row_provider import _clocked_fields, _schema_clocked_fields
    from joseph_dal.row_registration import _validate_catalog_evidence, _validate_catalog_members

    if cells and (not isinstance(cutoff, datetime) or cutoff.utcoffset() is None):
        raise RowProviderError("research cutoff must be timezone-aware")
    members, evidence, evidence_clocks = _read_research_catalog_evidence(revision)
    manifest = _read_partition_manifest(revision, verify_empty=False)
    coverage = coverage_from_manifest(
        manifest, spec=spec, schema_version=revision.record.schema_version, revision=revision
    )
    clocks = {item.cell: item.known_at for item in coverage.catalog_completeness}
    if (
        not coverage.complete
        or evidence_clocks != clocks
        or not cells <= set(members)
        or any(
            cell not in clocks or (cutoff is not None and clocks[cell] > cutoff) for cell in cells
        )
    ):
        raise RowProviderError("missing or late research catalog completeness")
    events = list(_decode_rows(revision, spec=spec))
    pairs = [(cell, row) for cell, _, row in events]
    _validate_catalog_members(
        spec, frozenset(members), pairs, manifest.empty_cells, clocks, members
    )
    _validate_catalog_evidence(members, evidence, pairs)
    for cell, stamp, row in events:
        check_missing(spec, cell, row, research_membership=True)
        if cell in cells:
            assert cutoff is not None
            known = row.get("known_at")
            if not isinstance(known, datetime) or known.utcoffset() is None or known > cutoff:
                raise RowProviderError("research catalog known_at missing or late")
            if stamp > cutoff:
                raise RowProviderError("research catalog row is late")
            _schema_clocked_fields(spec.capability_id, row, cutoff)
            _clocked_fields(row, cutoff, spec.pit_fields)
    yield from (event for event in events if event[0] in cells)


def verify_research_catalog_integrity(
    revision: AdmittedRevision, *, spec: RowProviderSpec
) -> Coverage:
    """Verify a full research revision without authorizing any catalog rows."""
    list(_read_verified_research_catalog(revision, spec=spec, cells=frozenset(), cutoff=None))
    return coverage_from_manifest(
        _read_partition_manifest(revision, verify_empty=False),
        spec=spec,
        schema_version=revision.record.schema_version,
        revision=revision,
    )


def iter_research_catalog(
    revision: AdmittedRevision,
    *,
    spec: RowProviderSpec,
    cells: frozenset[CoverageCell],
    cutoff: datetime,
) -> Iterator[tuple[CoverageCell, datetime, Row]]:
    """Read explicitly authorized research rows at their consumer cutoff."""
    if not isinstance(cutoff, datetime) or cutoff.utcoffset() is None:
        raise RowProviderError("research cutoff must be timezone-aware")
    return _read_verified_research_catalog(revision, spec=spec, cells=cells, cutoff=cutoff)


def read_missing(
    revision: AdmittedRevision, *, spec: RowProviderSpec | CapabilitySchema
) -> dict[tuple[CoverageCell, int], tuple[str, ...]]:
    """The admitted revision's missing diagnostics by cell and row ordinal."""
    if not any(entry.path == MISSING_PATH for entry in revision.record.files):
        return {}
    raw = json.loads(revision.read_bytes(MISSING_PATH))
    result = {}
    for entry in raw["missing"]:
        if len(entry) == 3:
            day, symbol, names = entry
            ordinal = 0
        else:
            day, symbol, ordinal, names = entry
        result[(CoverageCell(spec.capability_id, date.fromisoformat(day), symbol), ordinal)] = (
            tuple(names)
        )
    return result
