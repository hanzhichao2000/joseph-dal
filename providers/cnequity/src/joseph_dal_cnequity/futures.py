"""Read verified cnequity futures revisions as shared daily bars."""

from __future__ import annotations

import json
import math
from collections.abc import Callable, Iterator, Mapping
from dataclasses import dataclass
from datetime import UTC, date, datetime
from hashlib import sha256
from pathlib import Path
from types import MappingProxyType, ModuleType
from typing import Any

import pyarrow.parquet as pq
from joseph_api import Bar, RevisionRecord
from joseph_api.env import Declaration
from joseph_api.symbol_utils import exchange_from_code, format_internal_symbol

from joseph_dal.coverage import Coverage, CoverageCell
from joseph_dal.preflight import GapError
from joseph_dal.protocols import CapabilityDeclaration, Window
from joseph_dal.publish import publish_revision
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
        yield from self._iter_events(revision, capability, None)

    def _iter_events(
        self, revision: AdmittedRevision, capability: str, cells: frozenset[CoverageCell] | None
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
                        exchange = exchange_from_code(row["exchange"])
                        symbol = format_internal_symbol(exchange, row["exchange_code"])
                        cell = CoverageCell(_CAPABILITY, day, symbol)
                        if cells is not None and cell not in cells:
                            continue
                        start, end = self._bar_times(day)
                        if (
                            not isinstance(start, datetime)
                            or not isinstance(end, datetime)
                            or start.utcoffset() != UTC.utcoffset(start)
                            or end.utcoffset() != UTC.utcoffset(end)
                            or end < start
                        ):
                            raise ValueError("bar boundaries must be ordered UTC datetimes")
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


def _day_key(day: date) -> tuple[datetime, datetime]:
    """Label a trading date for sorting, not as a session or availability time."""
    stamp = datetime.combine(day, datetime.min.time(), UTC)
    return stamp, stamp


@dataclass(frozen=True)
class _FuturesSession:
    record: RevisionRecord
    _source: Callable[[], AdmittedRevision]
    boundary: date
    times: Mapping[date, tuple[datetime, datetime]]

    def compatible(self, revision: AdmittedRevision) -> bool:
        r = revision.record
        if (r.capability_id, r.source, r.schema_version) != (
            _CAPABILITY,
            "cnequity@0.25.0",
            _SCHEMA,
        ):
            return False
        return r == self.record

    def closed_week_before(self) -> date:
        return self.boundary

    def coverage(self, revision: AdmittedRevision) -> Coverage:
        if not self.compatible(revision):
            raise ValueError("incompatible futures revision")
        return CnequityFuturesReader("cnequity@0.25.0", _day_key).coverage(revision)

    def iter_events(
        self, revision: AdmittedRevision, capability: str
    ) -> Iterator[tuple[CoverageCell, datetime, Any]]:
        return CnequityFuturesReader("cnequity@0.25.0", self.times.__getitem__).iter_events(
            revision, capability
        )

    def iter_events_scoped(
        self, revision: AdmittedRevision, capability: str, *, cells: frozenset[CoverageCell]
    ) -> Iterator[tuple[CoverageCell, datetime, Any]]:
        return CnequityFuturesReader("cnequity@0.25.0", self.times.__getitem__)._iter_events(
            revision, capability, cells
        )

    def acquire(self, demand: frozenset[CoverageCell], *, target_dir: Path) -> Iterator[Path]:
        revision = self._source()
        if not self.compatible(revision):
            raise ValueError("incompatible futures revision")
        missing = demand - self.coverage(revision).cells
        if missing:
            raise GapError(missing)
        record = revision.record

        class Export:
            def export(self, capability: str, window: Window | None, out_dir: Path) -> Any:
                for item in record.files:
                    destination = out_dir / item.path
                    destination.parent.mkdir(parents=True, exist_ok=True)
                    with revision.open_verified(item.path) as source:
                        destination.write_bytes(source.read())
                return record

        destination = target_dir / sha256(record.to_json().encode()).hexdigest()
        window = (
            None
            if record.window is None
            else Window(start=record.window.start, end=record.window.end)
        )
        publish_revision(
            Export(),
            _CAPABILITY,
            window,
            destination,
            receipt_name=CnequityFuturesReader.receipt_name,
        )
        yield destination


class CnequityFuturesBatchProvider:
    """Use futures_module(revision) to bind an admitted source before discovery.

    A shared cache may contain many revisions, but only the admitted source's exact
    record is eligible. Supply UTC bar boundaries per requested date using the
    required JSON mapping JOSEPH_CNEQUITY_FUTURES_BAR_TIMES; no market clock is inferred.
    Use select_preflight(expected_record=...) to additionally pin that record.

    JOSEPH_CNEQUITY_FUTURES_CLOSED_WEEK_BEFORE is an ISO date,
    and JOSEPH_CNEQUITY_FUTURES_BAR_TIMES maps each requested ISO date to its UTC
    start and end, for example::

        {"2024-01-02": ["2024-01-02T01:00:00+00:00", "2024-01-02T07:00:00+00:00"]}

    These timestamps are supplied by the caller, not inferred market hours;
    stream peek returns the supplied end boundary. A request spanning the
    closed-week boundary reacquires the entire local revision. Requests
    confined to closed days can reuse the cache.
    """

    single_revision = True
    rejected_environment_names = (
        "CNEQUITY_FUTURES_CLOSED_WEEK_BEFORE",
        "CNEQUITY_FUTURES_BAR_TIMES",
    )
    provider_id = "cnequity_futures"
    transports = ("file",)
    receipt_name = CnequityFuturesReader.receipt_name
    capabilities = (
        CapabilityDeclaration(
            capability_id=_CAPABILITY,
            source="cnequity@0.25.0",
            schema_version=_SCHEMA,
            history_mode="by_date",
        ),
    )
    offline_declarations = (
        Declaration(
            owner=provider_id, name="JOSEPH_CNEQUITY_FUTURES_CLOSED_WEEK_BEFORE", required=True
        ),
        Declaration(owner=provider_id, name="JOSEPH_CNEQUITY_FUTURES_BAR_TIMES", required=True),
    )

    @staticmethod
    def offline_session(values: Mapping[str, str]) -> _FuturesSession:
        raise ValueError("bind an admitted revision with futures_module before discovery")


def futures_module(revision: AdmittedRevision) -> ModuleType:
    """Return a discoverable batch module bound to one caller-admitted revision."""
    if not isinstance(revision, AdmittedRevision):
        raise TypeError("expected an admitted revision")
    record = revision.record

    class BoundProvider(CnequityFuturesBatchProvider):
        @staticmethod
        def offline_session(values: Mapping[str, str]) -> _FuturesSession:
            times = {
                date.fromisoformat(day): (
                    datetime.fromisoformat(pair[0]),
                    datetime.fromisoformat(pair[1]),
                )
                for day, pair in json.loads(values["JOSEPH_CNEQUITY_FUTURES_BAR_TIMES"]).items()
            }
            return _FuturesSession(
                record,
                lambda: revision,
                date.fromisoformat(values["JOSEPH_CNEQUITY_FUTURES_CLOSED_WEEK_BEFORE"]),
                MappingProxyType(times),
            )

    module = ModuleType(__name__)
    vars(module)["DAL_PROVIDERS"] = {BoundProvider.provider_id: BoundProvider}
    return module
