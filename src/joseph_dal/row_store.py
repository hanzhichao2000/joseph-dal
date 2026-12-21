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
from joseph_dal.partitioned import Partition, PartitionManifest, read_partition_manifest
from joseph_dal.row_provider import Row, RowProviderError, RowProviderSpec
from joseph_dal.verify import AdmittedRevision

MANIFEST_PATH = "partitions.json"
BOUNDARY_PATH = "boundary.txt"
_FORMAT_VERSION = 2


def _partition_path(day: date) -> str:
    return f"partitions/{day.year:04d}-{day.month:02d}.parquet"


def _digest(data: bytes) -> str:
    return hashlib.sha256(data).hexdigest()


def _cell_day(cell: CoverageCell) -> date:
    if cell.day is None:
        raise RowProviderError(f"cell {cell.symbol!r} has no day; row storage is by date")
    return cell.day


def write_rows(
    pairs: Iterable[tuple[CoverageCell, Row]],
    *,
    spec: RowProviderSpec,
    schema_version: str,
    out_dir: Path,
    boundary: date | None = None,
) -> RevisionRecord:
    """Write ``(cell, row)`` pairs as one partitioned revision and return its record."""
    by_partition: dict[str, list[tuple[CoverageCell, Row]]] = {}
    for cell, row in pairs:
        if cell.capability_id != spec.capability_id:
            raise RowProviderError(
                f"row provider {spec.provider_id!r} produced {cell.capability_id!r}"
            )
        by_partition.setdefault(_partition_path(_cell_day(cell)), []).append((cell, row))
    if not by_partition:
        raise RowProviderError(f"row provider {spec.provider_id!r} returned no rows")

    files: list[RevisionFile] = []
    manifest_partitions: list[dict[str, Any]] = []
    out_dir.mkdir(parents=True, exist_ok=True)
    for path in sorted(by_partition):
        entries = by_partition[path]
        columns: dict[str, list[Any]] = {
            "symbol": [cell.symbol for cell, _ in entries],
            "day": [_cell_day(cell).isoformat() for cell, _ in entries],
            "known_at": [row.get("known_at") for _, row in entries],
        }
        for name in spec.fields:
            columns[name] = [row.get(name) for _, row in entries]
        import pyarrow as pa
        import pyarrow.parquet as pq

        table = pa.table(columns)
        target = out_dir / path
        target.parent.mkdir(parents=True, exist_ok=True)
        pq.write_table(table, target, compression="zstd")
        data = target.read_bytes()
        files.append(RevisionFile(path=path, size=len(data), digest=_digest(data)))
        days = sorted(_cell_day(cell) for cell, _ in entries)
        manifest_partitions.append(
            {
                "start": days[0].isoformat(),
                "end": days[-1].isoformat(),
                "path": path,
                "digest": _digest(data),
                "cells": [
                    [_cell_day(cell).isoformat(), cell.symbol]
                    for cell, _ in sorted(
                        entries, key=lambda item: (_cell_day(item[0]), item[0].symbol or "")
                    )
                ],
            }
        )
    auxiliary: list[str] = []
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
    days = {_cell_day(cell) for cell in cells}
    return tuple(
        part
        for part in manifest.partitions
        if any(part.start.year == day.year and part.start.month == day.month for day in days)
    )


def iter_rows(
    revision: AdmittedRevision,
    *,
    spec: RowProviderSpec,
    cells: frozenset[CoverageCell] | None = None,
) -> Iterator[tuple[CoverageCell, datetime, Row]]:
    """Decode only the partitions that overlap ``cells`` and yield ``(cell, stamp, row)``."""
    import pyarrow.parquet as pq

    manifest = read_partition_manifest(revision)
    wanted = cells
    for part in select_partitions(manifest, cells):
        with revision.open_verified(part.path) as stream:
            table = pq.read_table(stream)
        for row in table.to_pylist():
            cell = CoverageCell(spec.capability_id, date.fromisoformat(row["day"]), row["symbol"])
            if wanted is not None and cell not in wanted:
                continue
            known = row.get("known_at")
            stamp = (
                datetime.fromisoformat(known)
                if isinstance(known, str)
                else datetime.combine(_cell_day(cell), time.min, UTC)
            )
            yield cell, stamp, row
