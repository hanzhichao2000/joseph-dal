"""Conservative coverage extraction from admitted cnequity revisions."""

from __future__ import annotations

import json
from datetime import date, datetime

import pyarrow as pa
import pyarrow.parquet as pq

from joseph_dal.coverage import Coverage, CoverageCell
from joseph_dal.verify import AdmittedRevision


def extract_coverage(revision: AdmittedRevision) -> Coverage:
    record = revision.record
    empty = Coverage(record.source, record.schema_version, frozenset(), False)
    if (
        record.capability_id != "trading_calendar"
        or record.schema_version != "cne-contract-0.25.0"
        or not record.source.startswith("cnequity@")
    ):
        return empty
    prefix = None
    declaration = f"{record.capability_id}.coverage.json"
    if any(entry.path == declaration for entry in record.files):
        raw = json.loads(revision.read_bytes(declaration))
        bounds = raw["calendar_unverified"]
        prefix = (date.fromisoformat(bounds["start"]), date.fromisoformat(bounds["end"]))
        if prefix[0] > prefix[1]:
            raise ValueError("invalid calendar-unverified prefix")
    days: dict[date, bool] = {}
    parquet_files = [entry.path for entry in record.files if entry.path.endswith(".parquet")]
    if not parquet_files:
        return empty
    for path in parquet_files:
        with revision.open_verified(path) as source:
            parquet = pq.ParquetFile(source)
            for field in parquet.schema_arrow:
                if pa.types.is_nested(field.type):
                    raise ValueError(f"calendar fields must be scalar: {field.name}")
            for batch in parquet.iter_batches(columns=["trade_date", "is_trading"]):
                for day, flag in zip(
                    batch.column(0).to_pylist(), batch.column(1).to_pylist(), strict=True
                ):
                    if (
                        not isinstance(day, date)
                        or isinstance(day, datetime)
                        or not isinstance(flag, bool)
                    ):
                        raise TypeError("invalid calendar row")
                    if day in days and days[day] != flag:
                        raise ValueError("conflicting calendar rows")
                    days[day] = flag
    cells = frozenset(
        CoverageCell(record.capability_id, day, None)
        for day in days
        if prefix is None or not prefix[0] <= day <= prefix[1]
    )
    return Coverage(record.source, record.schema_version, cells, True)
