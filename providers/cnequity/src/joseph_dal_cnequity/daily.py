"""Exact symbol/session requests against the current published CNE lake."""

import hashlib
import json
import math
import subprocess
from collections.abc import Iterator
from datetime import UTC, date, datetime, timedelta
from pathlib import Path
from typing import Any
from uuid import uuid4

import pyarrow.parquet as pq

from joseph_dal.coverage import Coverage, CoverageCell
from joseph_dal.protocols import Window
from joseph_dal.verify import AdmittedRevision

from . import _SCHEMA_VERSION, CnequityProvider


class DailySource:
    read_policy = "local_first"
    on_gap = "dispatch"
    receipt_name = "daily_bars.revision.json"
    schema_version = _SCHEMA_VERSION

    def __init__(self, provider: CnequityProvider, cache: Path, command: str, days: set[date]):
        self.provider = provider
        self.sessions = sorted(days)
        self.source = f"cnequity@{provider._version()}"
        raw = subprocess.run(
            [command, "storage", "inspect"], check=True, capture_output=True, text=True
        )
        catalog = json.loads(raw.stdout)
        (current,) = [
            r["revision_id"]
            for r in catalog["objects"]
            if r["dataset"] == "daily_bars" and r["current"]
        ]
        if not current:
            raise ValueError("Missing daily lake revision")
        self.revision_id = f"daily_bars@lake:{current}"
        key = hashlib.sha256(
            json.dumps([catalog["meta_root"], current, self.source]).encode()
        ).hexdigest()
        self.work_dir = cache / "cnequity" / key
        self.revisions = self.work_dir / "revisions"

    def closed_week_before(self) -> date:
        today = datetime.now(UTC).date()
        return today - timedelta(days=today.weekday())

    def compatible(self, revision: AdmittedRevision) -> bool:
        return revision.record.revision_id == self.revision_id

    def rows(self, revision: AdmittedRevision) -> Iterator[tuple[CoverageCell, dict[str, Any]]]:
        seen = set()
        for entry in revision.record.files:
            if not entry.path.endswith(".parquet"):
                continue
            with revision.open_verified(entry.path) as stream:
                for batch in pq.ParquetFile(stream).iter_batches(
                    columns=["trade_date", "symbol", "close", "volume"]
                ):
                    for row in batch.to_pylist():
                        day = row.pop("trade_date")
                        cell = CoverageCell("daily_bars", day, row["symbol"])
                        if type(day) is not date or cell in seen:
                            raise ValueError("Invalid or duplicate CNE daily row")
                        seen.add(cell)
                        close, volume = row["close"], row["volume"]
                        if (
                            type(close) not in (int, float)
                            or not math.isfinite(close)
                            or close <= 0
                            or type(volume) not in (int, float)
                            or not math.isfinite(volume)
                            or volume < 0
                        ):
                            # A lake export may also contain unrelated or excluded cells.
                            # Only a requested cell missing from coverage creates a gap.
                            continue
                        row["date"] = day.isoformat()
                        row["revision_id"] = self.revision_id
                        yield cell, row

    def iter_events(
        self, revision: AdmittedRevision, capability: str
    ) -> Iterator[tuple[CoverageCell, datetime, dict[str, Any]]]:
        """Use a date key for cache overlap comparisons, never a publication timestamp."""
        for cell, row in self.rows(revision):
            if cell.day is not None:
                yield cell, datetime.combine(cell.day, datetime.min.time(), UTC), row

    def coverage(self, revision: AdmittedRevision) -> Coverage:
        return Coverage(
            self.source,
            self.schema_version,
            frozenset(cell for cell, _ in self.rows(revision)),
            True,
        )

    def acquire(self, cells: frozenset[CoverageCell]) -> Iterator[Path]:
        missing = {cell.day for cell in cells}
        groups: list[tuple[date, date]] = []
        previous_missing = False
        for day in self.sessions:
            if day in missing:
                if previous_missing:
                    groups[-1] = (groups[-1][0], day)
                else:
                    groups.append((day, day))
            previous_missing = day in missing
        for start, end in groups:
            root = self.revisions / uuid4().hex
            pin = self.provider.export("daily_bars", Window(start=start, end=end), root)
            if pin.revision_id != self.revision_id:
                raise ValueError("CNE daily revision changed during export")
            yield root
