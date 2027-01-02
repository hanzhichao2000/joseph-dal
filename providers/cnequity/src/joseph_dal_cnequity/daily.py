"""Exact symbol/session requests against the current published CNE lake."""

import hashlib
import json
import math
import subprocess
from collections.abc import Iterator
from datetime import date
from pathlib import Path
from tempfile import TemporaryDirectory
from typing import Any

import pyarrow.parquet as pq

from joseph_dal.coverage import CoverageCell
from joseph_dal.protocols import Window
from joseph_dal.row_provider import RowProviderSpec

from . import CnequityProvider
from .daily_batch import DAILY_CLOCK_FIELDS
from .rows import _historical_clocks


class DailySource:
    def __init__(self, provider: CnequityProvider, cache: Path, command: str, days: set[date]):
        self.provider = provider
        self.sessions = sorted(days)
        source = f"cnequity@{provider._version()}"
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
            json.dumps([catalog["meta_root"], current, source]).encode()
        ).hexdigest()
        self.work_dir = cache / "cnequity" / key
        self.cache_dir = self.work_dir / "canonical-rows-v2"
        self.source_identity = f"cnequity-daily-historical-18-v2-current:{key}"

    def row_spec(self) -> RowProviderSpec:
        return RowProviderSpec(
            provider_id="cnequity_daily_live",
            capability_id="spot-bar",
            fields=("close", "volume"),
            pit_fields=("close",),
            cell_key=lambda row: CoverageCell("spot-bar", row["day"], row["symbol"]),
            fetch=self.fetch,
            source_identity=self.source_identity,
        )

    def fetch(self, cells: frozenset[CoverageCell]) -> Iterator[dict[str, Any]]:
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
        seen: set[CoverageCell] = set()
        for start, end in groups:
            with TemporaryDirectory(prefix="cne-daily-source-") as temporary:
                root = Path(temporary)
                report = self.provider._export_raw(
                    root, Window(start=start, end=end), ["daily_bars"]
                )
                exports = [row for row in report["exported"] if row["dataset"] == "daily_bars"]
                if (
                    len(exports) != 1
                    or f"daily_bars@lake:{exports[0]['revision_id']}" != self.revision_id
                ):
                    raise ValueError("CNE daily revision changed during export")
                paths = sorted((root / "daily_bars").rglob("*.parquet"))
                if not paths:
                    raise ValueError("CNE daily export has no data files")
                for path in paths:
                    with path.open("rb") as stream:
                        for batch in pq.ParquetFile(stream).iter_batches(
                            columns=["trade_date", "symbol", "close", "volume", *DAILY_CLOCK_FIELDS]
                        ):
                            for row in batch.to_pylist():
                                day = row["trade_date"]
                                cell = CoverageCell("spot-bar", day, row["symbol"])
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
                                    continue
                                if cell in cells:
                                    yield {
                                        "day": day,
                                        **_historical_clocks(None, day, row, False, set()),
                                        "symbol": row["symbol"],
                                        "close": close,
                                        "volume": volume,
                                    }
