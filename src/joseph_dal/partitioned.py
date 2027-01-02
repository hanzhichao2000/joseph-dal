"""Month-partitioned, receipt-pinned Parquet for offline revision providers."""

from __future__ import annotations

import hashlib
import json
import os
from collections.abc import Generator, Iterable, Iterator, Mapping
from contextlib import closing, contextmanager
from contextvars import ContextVar
from copy import deepcopy
from dataclasses import dataclass
from datetime import date, datetime
from decimal import Decimal
from itertools import pairwise
from pathlib import Path
from typing import TYPE_CHECKING, Any

from joseph_api import RevisionFile, RevisionRecord, RevisionWindow

from joseph_dal.coverage import Coverage, CoverageCell
from joseph_dal.exceptions import RevisionVerificationError
from joseph_dal.protocols import Window
from joseph_dal.schemas import _row_policy
from joseph_dal.verify import AdmittedRevision, _safe_path

if TYPE_CHECKING:
    import pyarrow as pa
    import pyarrow.parquet as pq

_MANIFEST_PATH = "partitions.json"
_FORMAT_VERSION = 2


@dataclass(frozen=True)
class Partition:
    start: date
    end: date
    path: str
    digest: str
    cells: frozenset[CoverageCell]


@dataclass(frozen=True)
class PartitionManifest:
    coverage: Coverage
    partitions: tuple[Partition, ...]
    empty_cells: frozenset[CoverageCell] = frozenset()
    first_observed: tuple[tuple[str, date, str, date | None], ...] | None = None
    _first_observed_witnesses: tuple[tuple[str, str], ...] = ()


def _partition_path(day: date) -> str:
    return f"partitions/{day.year:04d}-{day.month:02d}.parquet"


def _date(text: object) -> date:
    if not isinstance(text, str):
        raise TypeError("expected an ISO date")
    result = date.fromisoformat(text)
    if result.isoformat() != text:
        raise ValueError("expected a canonical ISO date")
    return result


def _unique_object(pairs: list[tuple[str, Any]]) -> dict[str, Any]:
    result: dict[str, Any] = {}
    for key, value in pairs:
        if key in result:
            raise ValueError(f"duplicate key {key!r}")
        result[key] = value
    return result


def _in_window(day: date, window: Window | RevisionWindow | None) -> bool:
    return window is None or window.start <= day <= window.end


def _read_partition(raw: Any, record: RevisionRecord, files: dict[str, RevisionFile]) -> Partition:
    if not isinstance(raw, dict) or raw.keys() != {"start", "end", "path", "digest", "cells"}:
        raise ValueError("invalid partition entry")
    start, end = _date(raw["start"]), _date(raw["end"])
    path = _partition_path(start)
    if (
        path != _partition_path(end)
        or start > end
        or not _in_window(start, record.window)
        or not _in_window(end, record.window)
    ):
        raise ValueError("invalid partition bounds")
    entry = files.pop(path, None)
    if raw["path"] != path or entry is None or raw["digest"] != entry.digest:
        raise ValueError("partition path or digest does not match receipt")
    if not isinstance(raw["cells"], list):
        raise TypeError("invalid partition coverage")
    cells: set[CoverageCell] = set()
    days: set[date] = set()
    for pair in raw["cells"]:
        if not isinstance(pair, list) or len(pair) not in (2, 3):
            raise ValueError("invalid coverage cell")
        day, symbol = _date(pair[0]), pair[1]
        if not start <= day <= end or (symbol is not None and not isinstance(symbol, str)):
            raise ValueError("invalid coverage cell")
        cell = CoverageCell(record.capability_id, day, symbol, pair[2] if len(pair) == 3 else None)
        if cell in cells:
            raise ValueError("duplicate coverage cell")
        cells.add(cell)
        days.add(day)
    if start not in days or end not in days:
        raise ValueError("partition bounds must match its coverage")
    return Partition(start, end, path, entry.digest, frozenset(cells))


def _parse_partition_manifest(data: bytes, record: RevisionRecord) -> PartitionManifest:
    raw = json.loads(data, object_pairs_hook=_unique_object)
    if (
        not isinstance(raw, dict)
        or not {"format_version", "partitions"} <= raw.keys()
        or not raw.keys()
        <= {"format_version", "partitions", "empty_cells", "first_observed", "auxiliary_files"}
        or type(raw["format_version"]) is not int
        or raw["format_version"] != _FORMAT_VERSION
        or not isinstance(raw["partitions"], list)
    ):
        raise ValueError("unsupported manifest format")
    files = {entry.path: entry for entry in record.files if entry.path != _MANIFEST_PATH}
    parts = tuple(_read_partition(item, record, files) for item in raw["partitions"])
    auxiliary = raw.get("auxiliary_files", [])
    if not isinstance(auxiliary, list):
        raise TypeError("invalid auxiliary files")
    for path in auxiliary:
        if (
            not isinstance(path, str)
            or not _safe_path(path)
            or path == _MANIFEST_PATH
            or path == "partitions"
            or path.startswith("partitions/")
            or files.pop(path, None) is None
        ):
            raise ValueError("invalid or undeclared auxiliary file")
    if files or any(left.end >= right.start for left, right in pairwise(parts)):
        raise ValueError("partition list does not match receipt or is out of order")
    cells = frozenset(cell for part in parts for cell in part.cells)
    empty: set[CoverageCell] = set()
    entries = raw.get("empty_cells", [])
    if not isinstance(entries, list):
        raise TypeError("invalid empty coverage")
    for pair in entries:
        if not isinstance(pair, list) or len(pair) not in (2, 3):
            raise ValueError("invalid empty cell")
        day, symbol = _date(pair[0]), pair[1]
        if symbol is not None and not isinstance(symbol, str):
            raise ValueError("invalid empty cell symbol")
        cell = CoverageCell(record.capability_id, day, symbol, pair[2] if len(pair) == 3 else None)
        if cell in empty or cell not in cells:
            raise ValueError("duplicate or uncovered empty cell")
        empty.add(cell)
    observed = None
    if "first_observed" in raw:
        block = raw["first_observed"]
        if (
            record.window is None
            or not isinstance(block, dict)
            or block.keys() != {"start", "end", "records"}
            or _date(block["start"]) != record.window.start
            or _date(block["end"]) != record.window.end
            or not isinstance(block["records"], list)
        ):
            raise ValueError("invalid first observed window")
        observed_list: list[tuple[str, date, str, date | None]] = []
        for entry in block["records"]:
            if (
                not isinstance(entry, list)
                or len(entry) != 4
                or not isinstance(entry[0], str)
                or not entry[0]
                or not isinstance(entry[2], str)
                or not entry[2]
            ):
                raise ValueError("invalid first observed record")
            day = _date(entry[1])
            within = _date(entry[3]) if entry[3] is not None else None
            if within is not None and (
                day >= record.window.start or not _in_window(within, record.window)
            ):
                raise ValueError("invalid window first observed day")
            observed_list.append((entry[0], day, entry[2], within))
        if [entry[0] for entry in observed_list] != sorted({entry[0] for entry in observed_list}):
            raise ValueError("first observed products must be unique and sorted")
        observed = tuple(observed_list)
    return PartitionManifest(
        Coverage(record.source, record.schema_version, cells, True),
        parts,
        frozenset(empty),
        observed,
    )


def read_partition_manifest(revision: AdmittedRevision) -> PartitionManifest:
    """Return the manifest with all empty proofs reverified against the pinned files."""
    return _read_partition_manifest(revision, verify_empty=True)


def _read_partition_manifest(
    revision: AdmittedRevision, *, verify_empty: bool
) -> PartitionManifest:
    try:
        with revision._partition_manifest_lock:
            record = revision.record
            cached = revision._partition_manifest
            if cached is not None and cached[0] is record:
                revision.verify_file(_MANIFEST_PATH)
                if verify_empty:
                    for part in cached[1].partitions:
                        if (
                            cached[1].first_observed is not None
                            or part.cells & cached[1].empty_cells
                        ):
                            revision.verify_file(part.path)
                return cached[1]
            manifest = _parse_partition_manifest(revision.read_bytes(_MANIFEST_PATH), record)
            for part in manifest.partitions:
                empty = part.cells & manifest.empty_cells
                if empty:
                    with closing(_iter_partition_rows(revision, part, empty, (), 4096)) as rows:
                        if next(rows, None) is not None:
                            raise ValueError("empty coverage cell has rows")
            if manifest.first_observed is not None:
                manifest = _verify_first_observed(revision, manifest)
            revision._partition_manifest = record, manifest
            return manifest
    except (RevisionVerificationError, ValueError, TypeError, RecursionError) as exc:
        raise RevisionVerificationError(f"invalid partition manifest: {exc}") from exc


def _verify_first_observed(
    revision: AdmittedRevision, manifest: PartitionManifest
) -> PartitionManifest:
    import pyarrow as pa
    import pyarrow.parquet as pq

    try:
        actual: dict[str, tuple[date, str]] = {}
        for part in manifest.partitions:
            with revision.open_verified(part.path) as stream:
                table = pq.read_table(stream, columns=["symbol", "day"], use_threads=False)
            grouped = table.group_by("symbol", use_threads=False).aggregate([("day", "min")])
            for symbol, day in zip(
                grouped.column("symbol").to_pylist(),
                grouped.column("day_min").to_pylist(),
                strict=True,
            ):
                if (
                    symbol is not None
                    and day is not None
                    and (symbol not in actual or day < actual[symbol][0])
                ):
                    actual[symbol] = day, part.path
        assert revision.record.window is not None
        records = manifest.first_observed
        assert records is not None
        verified: dict[str, date] = {}
        witnesses = []
        for symbol, day, _clock, within in records:
            expected = within if day < revision.record.window.start else day
            found = actual.get(symbol)
            if expected is not None and found is not None and found[0] == expected:
                verified[symbol] = day
                witnesses.append((symbol, found[1]))
        cells = frozenset(
            cell
            for cell in manifest.coverage.cells
            if cell.symbol in verified
            and (
                cell not in manifest.empty_cells
                or (cell.day is not None and cell.day < verified[cell.symbol])
            )
        )
        return PartitionManifest(
            Coverage(manifest.coverage.source, manifest.coverage.schema_version, cells, True),
            manifest.partitions,
            manifest.empty_cells & cells,
            records,
            tuple(witnesses),
        )
    except (pa.ArrowException, OSError, KeyError, ValueError) as exc:
        raise RevisionVerificationError(f"cannot verify first observed records: {exc}") from exc


def _proved_overlap_cells(
    left: AdmittedRevision, right: AdmittedRevision, overlap: frozenset[CoverageCell]
) -> frozenset[CoverageCell]:
    lhs, rhs = left.record, right.record
    if (lhs.source, lhs.schema_version, lhs.capability_id) != (
        rhs.source,
        rhs.schema_version,
        rhs.capability_id,
    ):
        return frozenset()
    left_sizes = {entry.path: entry.size for entry in lhs.files}
    right_sizes = {entry.path: entry.size for entry in rhs.files}
    if _MANIFEST_PATH not in left_sizes or _MANIFEST_PATH not in right_sizes:
        return frozenset()

    left_parts = read_partition_manifest(left).partitions
    right_parts = {part.path: part for part in read_partition_manifest(right).partitions}
    proved: set[CoverageCell] = set()
    for part in left_parts:
        if part.cells <= overlap and part == right_parts.get(part.path):
            if left_sizes[part.path] != right_sizes[part.path]:
                continue
            left.verify_file(part.path)
            right.verify_file(part.path)
            proved.update(part.cells)
    return frozenset(proved)


def _file_entry(out_dir: Path, path: str) -> RevisionFile:
    with (out_dir / path).open("rb") as stream:
        digest = hashlib.file_digest(stream, "sha256").hexdigest()
        size = os.fstat(stream.fileno()).st_size
    return RevisionFile(path=path, size=size, digest=digest)


def _check_schema(schema: pa.Schema) -> None:
    import pyarrow as pa

    if len(set(schema.names)) != len(schema.names):
        raise ValueError("duplicate Arrow column names")
    for name, kind in (
        ("day", pa.date32()),
        ("symbol", pa.string()),
        ("timestamp", pa.timestamp("us", tz="UTC")),
    ):
        if name not in schema.names or schema.field(name).type != kind:
            raise ValueError(f"partitioned revisions require {name}: {kind}")


class _MonthWriter:
    def __init__(self, out_dir: Path, start: date, schema: pa.Schema) -> None:
        import pyarrow.parquet as pq

        self.path = _partition_path(start)
        self.start = start
        self.end = start
        self.cells: set[tuple[date, str | None]] = set()
        self.writer = pq.ParquetWriter(out_dir / self.path, schema)

    def include(self, day: date, symbol: str | None) -> None:
        self.start = min(self.start, day)
        self.end = max(self.end, day)
        self.cells.add((day, symbol))

    def manifest_entry(self, entry: RevisionFile) -> dict[str, object]:
        cells = sorted(self.cells, key=lambda cell: (cell[0], cell[1] is not None, cell[1] or ""))
        return {
            "path": entry.path,
            "digest": entry.digest,
            "start": self.start.isoformat(),
            "end": self.end.isoformat(),
            "cells": [[day.isoformat(), symbol] for day, symbol in cells],
        }


def _write_partitions(
    out_dir: Path,
    window: Window | None,
    schema: pa.Schema,
    batches: Iterable[pa.RecordBatch],
    covered_empty: Iterable[tuple[date, str | None]],
    first_observed: Mapping[str, tuple[date, str, date | None]] | None,
) -> tuple[RevisionFile, ...]:
    (out_dir / "partitions").mkdir()
    writer: _MonthWriter | None = None
    last_stamp: datetime | None = None
    files: list[RevisionFile] = []
    parts: list[dict[str, object]] = []
    empty: set[tuple[date, str | None]] = set()
    for day, symbol in covered_empty:
        if (
            type(day) is not date
            or not _in_window(day, window)
            or (symbol is not None and not isinstance(symbol, str))
        ):
            raise ValueError("invalid empty coverage cell")
        if (day, symbol) in empty:
            raise ValueError("duplicate empty coverage cell")
        empty.add((day, symbol))
    by_path: dict[str, list[tuple[date, str | None]]] = {}
    for day, symbol in empty:
        by_path.setdefault(_partition_path(day), []).append((day, symbol))

    def finish_month(month: _MonthWriter) -> None:
        month.writer.close()
        entry = _file_entry(out_dir, month.path)
        parts.append(month.manifest_entry(entry))
        files.append(entry)

    try:
        for batch in batches:
            if not schema.equals(batch.schema, check_metadata=True):
                raise ValueError("partitioned batch does not match the declared Arrow schema")
            start = 0
            for i, (day, symbol, stamp) in enumerate(
                zip(
                    batch.column("day"),
                    batch.column("symbol"),
                    batch.column("timestamp"),
                    strict=True,
                )
            ):
                day, symbol, stamp = day.as_py(), symbol.as_py(), stamp.as_py()
                if day is None or not _in_window(day, window) or stamp is None:
                    raise ValueError("missing key or trading day outside the requested window")
                if (day, symbol) in empty:
                    raise ValueError("empty coverage cell has rows")
                path = _partition_path(day)
                if writer is None or writer.path != path:
                    if writer is not None:
                        if writer.path > path:
                            raise ValueError("partitioned rows must be in trading month order")
                        if i > start:
                            writer.writer.write_batch(batch.slice(start, i - start))
                        previous, writer = writer, None
                        finish_month(previous)
                    writer = _MonthWriter(out_dir, day, schema)
                    for empty_day, empty_symbol in by_path.pop(path, []):
                        writer.include(empty_day, empty_symbol)
                    start = i
                if last_stamp is not None and stamp < last_stamp:
                    raise ValueError("partitioned event timestamps must be nondecreasing")
                writer.include(day, symbol)
                last_stamp = stamp
            if writer is not None and batch.num_rows > start:
                writer.writer.write_batch(batch.slice(start))
        if writer is not None:
            previous, writer = writer, None
            finish_month(previous)
        for remaining in by_path.values():
            month = _MonthWriter(out_dir, remaining[0][0], schema)
            for day, symbol in remaining:
                month.include(day, symbol)
            finish_month(month)
    finally:
        if writer is not None:
            writer.writer.close()
    parts.sort(key=lambda part: str(part["path"]))
    manifest: dict[str, Any] = {"format_version": _FORMAT_VERSION, "partitions": parts}
    if empty:
        manifest["empty_cells"] = [
            [day.isoformat(), symbol]
            for day, symbol in sorted(
                empty, key=lambda item: (item[0], item[1] is not None, item[1] or "")
            )
        ]
    if first_observed is not None:
        if window is None:
            raise ValueError("first observed records require a window")
        entries = []
        for product, (day, clock_mode, within) in sorted(first_observed.items()):
            if (
                not isinstance(product, str)
                or not product
                or type(day) is not date
                or not isinstance(clock_mode, str)
                or not clock_mode
                or (
                    within is not None
                    and (
                        type(within) is not date
                        or day >= window.start
                        or not _in_window(within, window)
                    )
                )
            ):
                raise ValueError("invalid first observed record")
            entries.append(
                [product, day.isoformat(), clock_mode, within.isoformat() if within else None]
            )
        manifest["first_observed"] = {
            "start": window.start.isoformat(),
            "end": window.end.isoformat(),
            "records": entries,
        }
    (out_dir / _MANIFEST_PATH).write_text(
        json.dumps(manifest, separators=(",", ":")),
        encoding="utf-8",
    )
    files.append(_file_entry(out_dir, _MANIFEST_PATH))
    return tuple(sorted(files, key=lambda entry: entry.path))


@dataclass(frozen=True)
class PartitionedExport:
    """A staging writer for typed Arrow batches in trading month and event clock order."""

    source: str
    schema_version: str
    schema: pa.Schema
    batches: Iterable[pa.RecordBatch]
    covered_empty: Iterable[tuple[date, str | None]] = ()
    first_observed: Mapping[str, tuple[date, str, date | None]] | None = None

    def export(self, capability: str, window: Window | None, out_dir: Path) -> RevisionRecord:
        _check_schema(self.schema)
        files = _write_partitions(
            out_dir, window, self.schema, self.batches, self.covered_empty, self.first_observed
        )
        digest = RevisionRecord.compute_content_digest(
            capability, self.schema_version, self.source, files
        )
        return RevisionRecord(
            revision_id=digest,
            capability_id=capability,
            source=self.source,
            schema_version=self.schema_version,
            content_digest=digest,
            files=files,
            window=RevisionWindow(start=window.start, end=window.end)
            if window is not None
            else None,
        )


_KEY_COLUMNS = ("day", "symbol", "timestamp")


@dataclass(frozen=True)
class PartitionPushdown:
    """A decoded-row filter expression together with the cells it covers."""

    expression: Any
    cells: frozenset[CoverageCell]


_PREDICATE: ContextVar[PartitionPushdown | None] = ContextVar(
    "joseph_dal_partition_predicate", default=None
)

_DECODED_ROWS = 0


def decoded_rows() -> int:
    """Count rows decoded from partitioned revisions since process start."""
    return _DECODED_ROWS


@contextmanager
def partition_predicate_scope(
    pushdown: PartitionPushdown | None,
) -> Iterator[PartitionPushdown | None]:
    """Push ``pushdown`` into partition decodes for the enclosed block."""
    token = _PREDICATE.set(pushdown)
    try:
        yield pushdown
    finally:
        _PREDICATE.reset(token)


def _day_may_match(day: date, stats: pq.Statistics | None) -> bool:
    return stats is None or not stats.has_min_max or stats.min <= day <= stats.max


def _symbol_may_match(symbol: str | None, stats: pq.Statistics | None, rows: int) -> bool:
    if stats is None:
        return True
    if symbol is None:
        return not stats.has_null_count or stats.null_count > 0
    if stats.has_null_count and stats.null_count == rows:
        return False
    return not stats.has_min_max or stats.min <= symbol <= stats.max


def _row_groups(file: pq.ParquetFile, cells: frozenset[CoverageCell]) -> list[int]:
    metadata = file.metadata
    indices = {metadata.schema.column(i).path: i for i in range(metadata.num_columns)}
    groups = []
    for i in range(metadata.num_row_groups):
        group = metadata.row_group(i)
        days = group.column(indices["day"]).statistics
        symbols = group.column(indices["symbol"]).statistics
        if any(
            cell.day is not None
            and _day_may_match(cell.day, days)
            and _symbol_may_match(cell.symbol, symbols, group.num_rows)
            for cell in cells
        ):
            groups.append(i)
    return groups


def _isolate_payload(payload: dict[str, Any]) -> dict[str, Any]:
    immutable = (type(None), bool, int, float, str, bytes, date, datetime, Decimal)
    return {
        name: value if type(value) in immutable else deepcopy(value)
        for name, value in payload.items()
    }


def _iter_partition_rows(
    revision: AdmittedRevision,
    part: Partition,
    cells: frozenset[CoverageCell],
    columns: tuple[str, ...],
    batch_size: int,
) -> Generator[tuple[CoverageCell, datetime, dict[str, Any]], None, None]:
    import pyarrow as pa
    import pyarrow.parquet as pq

    global _DECODED_ROWS
    pushdown = _PREDICATE.get()
    predicate = None if pushdown is None else pushdown.expression
    wanted = cells if pushdown is None else cells & pushdown.cells
    key = (
        revision.record.revision_id,
        revision.record.content_digest,
        part.path,
        part.digest,
        columns,
        None if pushdown is None else pushdown.cells,
    )
    # Archive event sequences can contain millions of rows in one cell.
    keep_decoded_rows = not _row_policy(revision.record.capability_id).exact_archive_replay
    cached = None
    if keep_decoded_rows:
        with revision._partition_rows_lock:
            cached = revision._partition_rows.get(key)
            if cached is not None:
                revision._partition_rows.move_to_end(key)
    if cached is not None and wanted <= cached[0]:
        revision.verify_file(part.path)
        selected = sorted(
            (ordinal, cell, stamp, payload)
            for cell in wanted
            for ordinal, stamp, payload in cached[1].get(cell, ())
        )
        for _, cell, stamp, payload in selected:
            if not isinstance(stamp, datetime):
                raise RevisionVerificationError(
                    f"cannot decode partition {part.path!r}: decoded row has no event timestamp"
                )
            yield cell, stamp, _isolate_payload(payload)
        return

    try:
        with revision.open_verified(part.path) as stream, pq.ParquetFile(stream) as file:
            schema = file.schema_arrow
            _check_schema(schema)
            if not set(columns).issubset(schema.names):
                raise ValueError("projected column is absent from the partition schema")
            projection = list(dict.fromkeys((*_KEY_COLUMNS, *columns)))
            groups = _row_groups(file, cells)
            if not groups:
                return
            if predicate is not None:
                try:
                    schema.empty_table().select(projection).filter(predicate)
                except (pa.ArrowException, AttributeError, KeyError, TypeError, ValueError):
                    predicate = None
            rows: dict[CoverageCell, list[tuple[int, Any, dict[str, Any]]]] = {}
            # Rows carry no interval. Preserve ambiguity even for a subset request,
            # but reject it only when that coordinate is actually decoded.
            by_coordinate: dict[tuple[date | None, str | None], CoverageCell | None] = {}
            for declared in part.cells:
                coordinate = (declared.day, declared.symbol)
                by_coordinate[coordinate] = None if coordinate in by_coordinate else declared
            ordinal = 0
            for batch in file.iter_batches(
                batch_size=batch_size, row_groups=groups, columns=projection, use_threads=False
            ):
                if predicate is not None:
                    batch = batch.filter(predicate)
                # Convert once per projected column in this bounded record batch.
                # Day and symbol also occur in the payload; reuse their decoded values.
                decoded = batch.to_pydict()
                days, symbols, stamps = (decoded[name] for name in _KEY_COLUMNS)
                payload = tuple((name, decoded[name]) for name in columns)
                for i, coordinate in enumerate(zip(days, symbols, strict=True)):
                    if coordinate not in by_coordinate:
                        raise ValueError("decoded row is outside manifest coverage")
                    matched = by_coordinate[coordinate]
                    if matched is None:
                        raise ValueError("ambiguous interval in partition coverage")
                    cell = matched
                    stamp = stamps[i]
                    row = {name: values[i] for name, values in payload}
                    _DECODED_ROWS += 1
                    if keep_decoded_rows:
                        rows.setdefault(cell, []).append((ordinal, stamp, row))
                        ordinal += 1
                    if cell in cells:
                        if not isinstance(stamp, datetime):
                            raise ValueError("decoded row has no event timestamp")
                        yield cell, stamp, _isolate_payload(row)
            if keep_decoded_rows:
                coverage_candidates = (
                    part.cells if pushdown is None else part.cells & pushdown.cells
                )
                if len(groups) == file.metadata.num_row_groups:
                    covered = coverage_candidates
                else:
                    selected_groups = set(groups)
                    covered = frozenset(
                        cell
                        for cell in coverage_candidates
                        if selected_groups.issuperset(_row_groups(file, frozenset({cell})))
                    )
                with revision._partition_rows_lock:
                    revision._partition_rows[key] = (covered, rows)
                    revision._partition_rows.move_to_end(key)
                    while len(revision._partition_rows) > 4:
                        revision._partition_rows.popitem(last=False)
    except (pa.ArrowException, ValueError, OSError, KeyError) as exc:
        raise RevisionVerificationError(f"cannot decode partition {part.path!r}: {exc}") from exc


def iter_partitioned_rows(
    revision: AdmittedRevision,
    *,
    cells: frozenset[CoverageCell],
    columns: tuple[str, ...],
    batch_size: int = 4096,
) -> Generator[tuple[CoverageCell, datetime, dict[str, Any]], None, None]:
    """Yield exact scoped rows in storage order, decoding one selected partition at a time.

    The payload contains only requested columns. Close the generator when stopping early.
    Cells not covered by this revision produce no rows; ``None`` never acts as a wildcard.
    """
    if batch_size <= 0:
        raise ValueError("batch_size must be positive")
    if not cells:
        return
    manifest = _read_partition_manifest(revision, verify_empty=False)
    subjects = {cell.symbol for cell in cells & manifest.coverage.cells}
    for path in {path for symbol, path in manifest._first_observed_witnesses if symbol in subjects}:
        revision.verify_file(path)
    for part in manifest.partitions:
        matching = part.cells & cells & manifest.coverage.cells
        if matching:
            yield from _iter_partition_rows(revision, part, matching, columns, batch_size)
