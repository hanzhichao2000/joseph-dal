"""Month-partitioned Parquet row store for DAL-packaged row providers.

The layout is the one ``joseph_dal.partitioned`` already reads: one
``partitions/YYYY-MM.parquet`` per month and a ``partitions.json`` manifest whose
partition bounds match the coverage each partition carries. Publishing here means a
window read can select partitions instead of decoding a whole revision.
"""

from __future__ import annotations

import hashlib
import json
from collections.abc import Iterable, Iterator
from datetime import UTC, date, datetime, time
from pathlib import Path
from typing import Any

from joseph_api import RevisionFile, RevisionRecord

from joseph_dal.coverage import Coverage, CoverageCell
from joseph_dal.partitioned import (
    Partition,
    PartitionManifest,
    iter_partitioned_rows,
    read_partition_manifest,
)
from joseph_dal.row_provider import (
    MISSING_KEY,
    Row,
    RowProviderError,
    RowProviderSpec,
    check_missing,
)
from joseph_dal.verify import AdmittedRevision

MANIFEST_PATH = "partitions.json"
BOUNDARY_PATH = "boundary.txt"
# Written only when a row names a missing field, so revisions without diagnostics keep their ids.
MISSING_PATH = "missing.json"
_FORMAT_VERSION = 2


def _partition_path(day: date) -> str:
    return f"partitions/{day.year:04d}-{day.month:02d}.parquet"


def _digest(data: bytes) -> str:
    return hashlib.sha256(data).hexdigest()


def _cell_day(cell: CoverageCell) -> date:
    if cell.day is None:
        raise RowProviderError(f"cell {cell.symbol!r} has no day; row storage is by date")
    return cell.day


def _timestamp(cell: CoverageCell) -> datetime:
    # Daily stream order is (day, symbol); known_at is availability evidence, never the stamp.
    return datetime.combine(_cell_day(cell), time.min, UTC)


def write_rows(
    pairs: Iterable[tuple[CoverageCell, Row]],
    *,
    spec: RowProviderSpec,
    schema_version: str,
    out_dir: Path,
    boundary: date | None = None,
    conditional_fields: tuple[str, ...] = (),
    empty_cells: frozenset[CoverageCell] = frozenset(),
) -> RevisionRecord:
    """Write ``(cell, row)`` pairs as one partitioned revision and return its record."""
    by_partition: dict[str, list[tuple[CoverageCell, Row]]] = {}
    diagnostics: list[list[Any]] = []
    ordinals: dict[CoverageCell, int] = {}
    for cell, row in pairs:
        if cell.capability_id != spec.capability_id:
            raise RowProviderError(
                f"row provider {spec.provider_id!r} produced {cell.capability_id!r}"
            )
        named = check_missing(spec, cell, row, conditional_fields=conditional_fields)
        ordinal = ordinals.get(cell, 0)
        ordinals[cell] = ordinal + 1
        if named:
            diagnostics.append([_cell_day(cell).isoformat(), cell.symbol, ordinal, list(named)])
        by_partition.setdefault(_partition_path(_cell_day(cell)), []).append((cell, row))
    for cell in empty_cells:
        if cell.capability_id != spec.capability_id or cell in ordinals:
            raise RowProviderError("invalid covered empty cells")
        by_partition.setdefault(_partition_path(_cell_day(cell)), [])
    if not by_partition:
        raise RowProviderError(f"row provider {spec.provider_id!r} returned no rows")

    files: list[RevisionFile] = []
    manifest_partitions: list[dict[str, Any]] = []
    out_dir.mkdir(parents=True, exist_ok=True)
    try:
        import pyarrow as pa
        import pyarrow.parquet as pq
    except ImportError as exc:
        raise RowProviderError("row storage needs pyarrow; install the parquet extra") from exc

    for path in sorted(by_partition):
        entries = sorted(
            by_partition[path], key=lambda item: (_cell_day(item[0]), item[0].symbol or "")
        )

        def column(name: str, values: list[Any], arrow_type: Any = None, *, at: str = path) -> Any:
            try:
                return pa.array(values, type=arrow_type)
            except (pa.ArrowException, TypeError, ValueError) as exc:
                raise RowProviderError(
                    f"row provider {spec.provider_id!r} field {name!r} in {at} has "
                    f"inconsistent or unsupported value types: {exc}"
                ) from exc

        columns: dict[str, Any] = {
            "symbol": column("symbol", [cell.symbol for cell, _ in entries], pa.string()),
            "day": column("day", [_cell_day(cell) for cell, _ in entries], pa.date32()),
            "timestamp": column(
                "timestamp",
                [_timestamp(cell) for cell, _ in entries],
                pa.timestamp("us", tz="UTC"),
            ),
            "known_at": column("known_at", [row.get("known_at") for _, row in entries]),
        }
        for name in spec.fields:
            columns[name] = column(name, [row.get(name) for _, row in entries])
        table = pa.table(columns)
        target = out_dir / path
        target.parent.mkdir(parents=True, exist_ok=True)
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
                    [_cell_day(cell).isoformat(), cell.symbol]
                    for cell in sorted(
                        covered,
                        key=lambda cell: (_cell_day(cell), cell.symbol or ""),
                    )
                ],
            }
        )
    auxiliary: list[str] = []
    if diagnostics:
        if all(count == 1 for count in ordinals.values()):
            diagnostics = [[day, symbol, names] for day, symbol, _, names in diagnostics]
        payload = json.dumps(
            {"missing": sorted(diagnostics, key=lambda item: (item[0], item[1] or ""))},
            sort_keys=True,
            separators=(",", ":"),
        ).encode()
        (out_dir / MISSING_PATH).write_bytes(payload)
        files.append(RevisionFile(path=MISSING_PATH, size=len(payload), digest=_digest(payload)))
        auxiliary.append(MISSING_PATH)
    if boundary is not None:
        payload = boundary.isoformat().encode()
        (out_dir / BOUNDARY_PATH).write_bytes(payload)
        files.append(RevisionFile(path=BOUNDARY_PATH, size=len(payload), digest=_digest(payload)))
        auxiliary.append(BOUNDARY_PATH)
    manifest = json.dumps(
        {
            "format_version": _FORMAT_VERSION,
            "partitions": manifest_partitions,
            "auxiliary_files": auxiliary,
            **(
                {
                    "empty_cells": [
                        [_cell_day(cell).isoformat(), cell.symbol]
                        for cell in sorted(
                            empty_cells, key=lambda c: (_cell_day(c), c.symbol or "")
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


def coverage_from_manifest(
    manifest: PartitionManifest, *, spec: RowProviderSpec, schema_version: str
) -> Coverage:
    cells = frozenset(cell for part in manifest.partitions for cell in part.cells)
    return Coverage(spec.source, schema_version, cells, True)


def select_partitions(
    manifest: PartitionManifest, cells: frozenset[CoverageCell] | None
) -> tuple[Partition, ...]:
    """Partitions overlapping the requested cells; all of them when cells is None."""
    if cells is None:
        return manifest.partitions
    return tuple(part for part in manifest.partitions if part.cells & cells)


def iter_rows(
    revision: AdmittedRevision,
    *,
    spec: RowProviderSpec,
    cells: frozenset[CoverageCell] | None = None,
) -> Iterator[tuple[CoverageCell, datetime, Row]]:
    """Decode only the partitions that overlap ``cells`` and yield ``(cell, stamp, row)``."""
    manifest = read_partition_manifest(revision)
    wanted = manifest.coverage.cells if cells is None else cells
    columns = tuple(dict.fromkeys(("day", "symbol", "known_at", *spec.fields)))
    missing = read_missing(revision, spec=spec)
    ordinals: dict[CoverageCell, int] = {}
    for cell, stamp, row in iter_partitioned_rows(revision, cells=wanted, columns=columns):
        ordinal = ordinals.get(cell, 0)
        ordinals[cell] = ordinal + 1
        named = missing.get((cell, ordinal))
        if named:
            row[MISSING_KEY] = list(named)
        yield cell, stamp, row


def read_missing(
    revision: AdmittedRevision, *, spec: RowProviderSpec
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
