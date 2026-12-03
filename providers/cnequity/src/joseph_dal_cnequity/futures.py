"""Read verified cnequity futures revisions as shared daily bars."""

from __future__ import annotations

import math
from collections.abc import Callable, Iterator
from datetime import UTC, date, datetime
from typing import Any

import pyarrow.parquet as pq
from joseph_api import Bar
from joseph_api.symbol_utils import exchange_from_code, format_internal_symbol

from joseph_dal.coverage import Coverage, CoverageCell
from joseph_dal.verify import AdmittedRevision

_CAPABILITY = "futures_bars"
_SCHEMA = "cne-contract-0.25.0"


class CnequityFuturesReader:
    """File-only reader; callers supply the time boundaries appropriate to their data use.

    Input revisions contain trading dates, not session timestamps. Rows are sorted in memory
    by the supplied end time before streaming.
    """

    schema_version = _SCHEMA
    capability_id = _CAPABILITY
    receipt_name = "futures_bars.revision.json"
    read_policy = "strict_local"
    on_gap = "reject"
    transports = ("file",)

    def __init__(self, source: str, bar_times: Callable[[date], tuple[datetime, datetime]]) -> None:
        if not source.startswith("cnequity@"):
            raise ValueError("expected a cnequity source version")
        self.source = source
        self._bar_times = bar_times

    def iter_events(
        self, revision: AdmittedRevision, capability: str
    ) -> Iterator[tuple[CoverageCell, datetime, Bar]]:
        record = revision.record
        if (capability, record.capability_id, record.schema_version, record.source) != (
            _CAPABILITY,
            _CAPABILITY,
            self.schema_version,
            self.source,
        ):
            raise ValueError("incompatible futures revision")
        files = [entry.path for entry in record.files if entry.path.endswith(".parquet")]
        if not files:
            raise ValueError("futures revision has no Parquet files")
        events: list[tuple[CoverageCell, datetime, Bar]] = []
        seen: set[CoverageCell] = set()
        for path in files:
            with revision.open_verified(path) as data:
                for batch in pq.ParquetFile(data).iter_batches():
                    for row in batch.to_pylist():
                        day = row["trade_date"]
                        if type(day) is not date:
                            raise ValueError("invalid trade date")
                        start, end = self._bar_times(day)
                        if (
                            not isinstance(start, datetime)
                            or not isinstance(end, datetime)
                            or start.utcoffset() != UTC.utcoffset(start)
                            or end.utcoffset() != UTC.utcoffset(end)
                            or end < start
                        ):
                            raise ValueError("bar boundaries must be ordered UTC datetimes")
                        exchange = exchange_from_code(row["exchange"])
                        symbol = format_internal_symbol(exchange, row["exchange_code"])
                        cell = CoverageCell(_CAPABILITY, day, symbol)
                        if cell in seen:
                            raise ValueError("duplicate futures bar")
                        seen.add(cell)
                        extra: dict[str, Any] = {}
                        for name in ("settle", "pre_settle"):
                            value = row.get(name)
                            if value is None or math.isnan(float(value)):
                                continue
                            number = float(value)
                            if not math.isfinite(number):
                                raise ValueError(f"invalid {name}")
                            extra[name] = number
                        bar = Bar(
                            symbol=symbol,
                            exchange=exchange,
                            start=start,
                            end=end,
                            open=math.nan if row["open"] is None else row["open"],
                            high=math.nan if row["high"] is None else row["high"],
                            low=math.nan if row["low"] is None else row["low"],
                            close=math.nan if row["close"] is None else row["close"],
                            volume=row.get("volume"),
                            open_interest=row.get("open_interest"),
                            extra=extra,
                        )
                        events.append((cell, end, bar))
        yield from sorted(events, key=lambda event: event[1])

    def coverage(self, revision: AdmittedRevision) -> Coverage:
        return Coverage(
            self.source,
            self.schema_version,
            frozenset(cell for cell, _, _ in self.iter_events(revision, _CAPABILITY)),
            True,
        )
