"""cnequity provider: shells out to the lake CLI (never imports cnequity) and returns a revision.

Every dataset declares its history mode, data start, and derivation. A window before its data
start is refused. A prefix before the actual calendar start is calendar_unverified: it is not
calendar checked and carries no coverage promise. The remaining window is fail-closed on missing
calendar dates or trading dates. Sparse datasets carry no coverage start or completeness claim.
A receipt's window records the request, not a completeness guarantee.
"""

from __future__ import annotations

import ctypes
import errno
import hashlib
import json
import math
import os
import subprocess
import tempfile
from collections.abc import Iterator
from contextlib import contextmanager
from dataclasses import dataclass
from datetime import date, datetime, timedelta
from pathlib import Path
from typing import Any, Literal, cast

import pyarrow.parquet as pq
from joseph_api import RevisionFile, RevisionRecord, RevisionWindow

from joseph_dal import verify_revision
from joseph_dal.capability_ids import CANONICAL_CAPABILITY_IDS
from joseph_dal.protocols import CapabilityDeclaration, ReplayPolicy, Transport, Window
from joseph_dal.verify import admit_receipt_file

from .coverage import extract_coverage
from .daily_batch import CnequityDailyBatchProvider as CnequityDailyBatchProvider
from .derived_file import DerivedDailyBarsProvider as DerivedDailyBarsProvider
from .derived_file import ExperimentalExecutionCostsProvider
from .etf import ETF_CAPABILITY, ETF_SCHEMA, EtfBundleConfig, stage_etf_bundle
from .etf_replay import CnequityEtfDecoder
from .futures import CnequityFuturesBatchProvider
from .index_constituents import (
    CnequityIndexConstituentsProvider as CnequityIndexConstituentsProvider,
)

HistoryMode = Literal["by_date", "snapshot_with_backfill", "snapshot_only"]
_CALENDAR = "trading_calendar"
_DATE_COLUMN = "trade_date"


@dataclass(frozen=True)
class DatasetSpec:
    """What the export path really does for one dataset, and where its coverage can be verified."""

    mode: HistoryMode
    coverage_start: date | None = None
    derived_from: tuple[str, ...] | None = None


# dataset -> (history mode, coverage start, derived from). `coverage_start` is the first date
# the lake actually holds for that dataset. Calendar coverage is determined from each revision.
_DATASETS: dict[str, DatasetSpec] = {
    "instruments": DatasetSpec("snapshot_only"),
    "index_constituents": DatasetSpec("snapshot_with_backfill"),
    # Industry mapping: only a single EastMoney snapshot in the lake; no month-end history claim.
    "industry_members": DatasetSpec("snapshot_with_backfill"),
    "index_bars": DatasetSpec("by_date"),
    "daily_bars": DatasetSpec("by_date"),
    "futures_bars": DatasetSpec("by_date"),
    "futures_contracts": DatasetSpec("snapshot_only"),
    "option_contracts": DatasetSpec("snapshot_only"),
    "option_bars": DatasetSpec("by_date", coverage_start=date(2023, 11, 1)),
    "option_greeks": DatasetSpec(
        "by_date",
        coverage_start=date(2023, 11, 1),
        derived_from=("option_bars", "option_contracts"),
    ),
    _CALENDAR: DatasetSpec("by_date"),
}
_SCHEMA_VERSION = "cne-contract-0.25.0"


class CoverageError(ValueError):
    """A window the source cannot vouch for: before the coverage start, outside its calendar, or
    with a trading day missing from the written files. Nothing partial is returned."""


class CnequityEtfBatchProvider(CnequityEtfDecoder):
    provider_id = "cnequity_etf"
    requires_expected_record = True
    single_revision = True
    transports: tuple[Transport, ...] = ("file",)
    receipt_name = f"{ETF_CAPABILITY}.revision.json"
    capabilities = (
        CapabilityDeclaration(
            capability_id=ETF_CAPABILITY,
            schema_version=ETF_SCHEMA,
            source="cnequity@0.25.0",
            history_mode="by_date",
        ),
    )


class CnequityCalendarBatchProvider:
    provider_id = "cnequity_calendar"
    requires_expected_record = True
    single_revision = True
    transports: tuple[Transport, ...] = ("file",)
    receipt_name = "trading_calendar.revision.json"
    capabilities = (
        CapabilityDeclaration(
            capability_id=_CALENDAR,
            schema_version=_SCHEMA_VERSION,
            source="cnequity@0.25.0",
            history_mode="by_date",
        ),
    )
    coverage = staticmethod(extract_coverage)
    closed_week_before = staticmethod(CnequityEtfDecoder.closed_week_before)

    @staticmethod
    def compatible(revision: Any) -> bool:
        record = revision.record
        return (record.capability_id, record.schema_version, record.source) == (
            _CALENDAR,
            _SCHEMA_VERSION,
            "cnequity@0.25.0",
        )

    @staticmethod
    def iter_events(revision: Any, capability: str) -> Any:
        yield from CnequityCalendarBatchProvider.iter_events_scoped(
            revision, capability, cells=extract_coverage(revision).cells
        )

    @staticmethod
    def iter_events_scoped(revision: Any, capability: str, *, cells: Any) -> Any:
        from datetime import UTC, time

        from joseph_dal.coverage import CoverageCell

        if capability != _CALENDAR:
            raise ValueError("calendar capability mismatch")
        allowed = cells & extract_coverage(revision).cells
        rows: dict[date, dict[str, Any]] = {}
        for entry in revision.record.files:
            if entry.path.endswith(".parquet"):
                with revision.open_verified(entry.path) as source:
                    for row in pq.read_table(source).to_pylist():
                        day = row["trade_date"]
                        if CoverageCell(capability, day, None) in allowed:
                            if day in rows:
                                previous = rows[day]
                                if previous.keys() != row.keys() or any(
                                    type(previous[key]) is not type(value)
                                    or not (
                                        previous[key] == value
                                        or (
                                            isinstance(value, float)
                                            and math.isnan(value)
                                            and math.isnan(previous[key])
                                        )
                                    )
                                    for key, value in row.items()
                                ):
                                    raise ValueError("conflicting calendar rows")
                            rows[day] = row
        for day, row in sorted(rows.items()):
            timestamp = datetime.combine(day, time.min, UTC)
            yield (
                CoverageCell(capability, day, None),
                timestamp,
                {**row, "day": day, "timestamp": timestamp, "availability_basis": "assumed"},
            )


class CnequityProvider:
    provider_id = "cnequity"
    transports: tuple[Transport, ...] = ("live", "file")
    replay_policy: ReplayPolicy = "idempotent_refetch"

    def __init__(
        self,
        cne_bin: str = "cne",
        source_version: str | None = None,
        *,
        etf_bundle: EtfBundleConfig | None = None,
    ) -> None:
        self._cne_bin = cne_bin
        self._source_version = source_version
        self._etf_bundle = etf_bundle

    def daily(
        self,
        *,
        symbols: list[str],
        days: set[date],
        cache_dir: Path,
        excluded: set[tuple[str, date]] | None = None,
    ) -> list[dict[str, Any]]:
        """Read exact sessions. Exclude only caller-verified listing gaps and halts."""
        from joseph_dal.batch import select_preflight
        from joseph_dal.coverage import CoverageCell
        from joseph_dal.row_registration import register_row_provider
        from joseph_dal.schemas import default_registry

        from .daily import DailySource

        if (
            not symbols
            or len(set(symbols)) != len(symbols)
            or not days
            or any(type(d) is not date for d in days)
        ):
            raise ValueError("Expected distinct symbols and explicit trading dates")
        demand = {
            CoverageCell("spot-bar", day, symbol)
            for symbol in symbols
            for day in days
            if not excluded or (symbol, day) not in excluded
        }
        if not demand:
            raise ValueError("Empty daily demand")
        reader = DailySource(self, Path(cache_dir), self._cne_bin, days)
        registration = register_row_provider(reader.row_spec(), registry=default_registry())
        _, result = select_preflight(
            demand,
            [registration.provider_id],
            {registration.provider_id: registration},
            work_dir=reader.work_dir / "work",
            cache_dir=reader.cache_dir,
            persist_manifest=False,
        )
        rows = [
            {
                "symbol": cell.symbol,
                "date": cell.day.isoformat(),
                "close": row["close"],
                "volume": row["volume"],
                "revision_id": reader.revision_id,
            }
            for part in result.revisions
            for cell, _, row in registration.provider.iter_events_scoped(
                part.revision, "spot-bar", cells=part.scope
            )
        ]
        return sorted(rows, key=lambda row: (row["symbol"], row["date"]))

    def _version(self) -> str:
        if self._source_version is None:
            out = subprocess.run(
                [self._cne_bin, "--version"], capture_output=True, text=True, check=True
            )
            self._source_version = out.stdout.strip().split()[-1]
        return self._source_version

    @property
    def capabilities(self) -> tuple[CapabilityDeclaration, ...]:
        source = f"cnequity@{self._version()}"
        legacy = tuple(
            CapabilityDeclaration(
                capability_id=name,
                schema_version=_SCHEMA_VERSION,
                source=source,
                history_mode=spec.mode,
                coverage_start=spec.coverage_start,
                derived_from=spec.derived_from,
            )
            for name, spec in _DATASETS.items()
            if CANONICAL_CAPABILITY_IDS.get(name, name) == name
        )
        if self._etf_bundle is None:
            return legacy
        return (
            *legacy,
            CapabilityDeclaration(
                capability_id=ETF_CAPABILITY,
                schema_version=ETF_SCHEMA,
                source=f"cnequity@{self._etf_bundle.source_version}",
                history_mode="by_date",
            ),
        )

    def _check_window(self, capability: str, spec: DatasetSpec, window: Window | None) -> None:
        """Refuse what the export path cannot honour, before any lake call."""
        if spec.mode == "by_date" and window is None:
            raise ValueError(f"{capability!r} is dated; a window is required")
        if spec.mode == "snapshot_only" and window is not None:
            raise ValueError(f"{capability!r} exports only as a whole; a window is not accepted")
        if window is not None:
            if window.end < window.start:
                raise ValueError(f"{capability!r}: window end {window.end} precedes its start")
            if spec.coverage_start is not None and window.start < spec.coverage_start:
                raise CoverageError(
                    f"{capability!r}: window start {window.start} precedes the coverage start "
                    f"{spec.coverage_start}; request from {spec.coverage_start} on"
                )

    def _export_raw(
        self, out_dir: Path, window: Window | None, datasets: list[str]
    ) -> dict[str, Any]:
        """Run `cne storage export` and return the receipt JSON it prints on stdout."""
        cmd = [self._cne_bin, "storage", "export", "--out", str(out_dir)]
        if window is not None:
            cmd += ["--start", window.start.isoformat(), "--end", window.end.isoformat()]
        cmd += datasets
        proc = subprocess.run(cmd, capture_output=True, text=True, check=True)
        return cast(dict[str, Any], json.loads(proc.stdout[proc.stdout.index("{") :]))

    def export(
        self,
        capability: str,
        window: Window | None,
        out_dir: Path,
        *,
        exact_calendar: bool = False,
        allow_partial: bool = False,
    ) -> RevisionRecord:
        if (exact_calendar and capability != _CALENDAR) or (allow_partial and not exact_calendar):
            raise ValueError("exact calendar options require trading_calendar")
        spec = _DATASETS.get(capability)
        bundle = self._etf_bundle if capability == ETF_CAPABILITY else None
        if bundle is None and spec is None:
            raise ValueError(f"unknown cnequity dataset {capability!r}")
        self._check_window(capability, spec or DatasetSpec("by_date"), window)
        out_dir = Path(out_dir)
        out_dir.parent.mkdir(parents=True, exist_ok=True)
        with tempfile.TemporaryDirectory(
            prefix=f".{out_dir.name}.staging-", dir=out_dir.parent
        ) as tmp:
            staging = Path(tmp) / "revision"
            staging.mkdir()
            if bundle is not None:
                assert window is not None
                stage_etf_bundle(bundle, window, staging)
                record = _etf_receipt(staging, window, bundle.source_version)
            else:
                assert spec is not None
                record = self._export_staged(
                    capability, window, staging, spec, exact_calendar, allow_partial
                )
            verify_revision(staging, record)
            try:
                _publish_no_replace(staging, out_dir)
            except FileExistsError:
                admit_receipt_file(out_dir, f"{capability}.revision.json", record)
            return record

    def _export_staged(
        self,
        capability: str,
        window: Window | None,
        out_dir: Path,
        spec: DatasetSpec,
        exact_calendar: bool,
        allow_partial: bool,
    ) -> RevisionRecord:
        report = self._export_raw(out_dir, window, [capability])
        exported = next(e for e in report["exported"] if e["dataset"] == capability)
        dataset_dir = out_dir / capability
        files = tuple(
            RevisionFile(
                path=p.relative_to(out_dir).as_posix(),
                digest=_hash_file(p),
                size=p.stat().st_size,
            )
            for p in sorted(dataset_dir.rglob("*"))
            if p.is_file()
        )
        if not files:
            raise RuntimeError(f"cne storage export wrote no files for {capability!r}")
        unverified = None
        if capability == _CALENDAR and window is not None:
            _check_exact_calendar(window, files, out_dir, allow_partial or not exact_calendar)
        elif window is not None and spec.coverage_start is not None:
            unverified = self._check_coverage(capability, window, files, out_dir)
        if unverified is not None:
            declaration = out_dir / f"{capability}.coverage.json"
            declaration.write_text(
                json.dumps(
                    {
                        "calendar_unverified": {
                            "start": unverified.start.isoformat(),
                            "end": unverified.end.isoformat(),
                        }
                    },
                    sort_keys=True,
                ),
                encoding="utf-8",
            )
            files += (
                RevisionFile(
                    path=declaration.relative_to(out_dir).as_posix(),
                    digest=_hash_file(declaration),
                    size=declaration.stat().st_size,
                ),
            )
        source = f"cnequity@{self._version()}"
        digest = RevisionRecord.compute_content_digest(capability, _SCHEMA_VERSION, source, files)
        record = RevisionRecord(
            capability_id=capability,
            schema_version=_SCHEMA_VERSION,
            source=source,
            revision_id=f"{capability}@lake:{exported['revision_id']}",
            content_digest=digest,
            files=files,
            window=RevisionWindow(start=window.start, end=window.end) if window else None,
        )
        (out_dir / f"{capability}.revision.json").write_text(record.to_json(), encoding="utf-8")
        return record

    def _check_coverage(
        self, capability: str, window: Window, files: tuple[RevisionFile, ...], out_dir: Path
    ) -> Window | None:
        """The prefix before the actual calendar start is unverified and makes no coverage claim.

        Fail closed for missing calendar or trading dates in the remaining window. Read distinct
        dates, since footer bounds cannot reveal a missing day in the middle.
        """
        with self._temporary_calendar() as calendar_dir:
            calendar = _read_calendar(calendar_dir)
        if not calendar:
            raise CoverageError(f"{capability}: the source calendar is empty")
        calendar_start = min(calendar)
        checked_start = max(window.start, calendar_start)
        unverified = (
            Window(start=window.start, end=min(window.end, calendar_start - timedelta(days=1)))
            if window.start < calendar_start
            else None
        )
        if checked_start > window.end:
            return unverified
        calendar_days = set(calendar)
        uncovered = sorted(_dates_between(checked_start, window.end) - calendar_days)
        if uncovered:
            last = max(calendar_days) if calendar_days else None
            raise CoverageError(
                f"{capability}: the source calendar does not cover the window: first missing day "
                f"{uncovered[0]}, calendar last date {last}"
            )
        trading_days = {
            day for day in calendar if calendar[day] and window.start <= day <= window.end
        }
        present: set[date] = set()
        for entry in files:
            path = out_dir / entry.path
            _bounds_precheck(capability, entry.path, path, window)
            present |= set(pq.read_table(path, columns=[_DATE_COLUMN]).column(0).to_pylist())
        missing = sorted(trading_days - present)
        if missing:
            last = max(present) if present else None
            raise CoverageError(
                f"{capability}: the export does not cover the window: first missing trading day "
                f"{missing[0]}, last date in the files {last}"
            )
        return unverified

    @contextmanager
    def _temporary_calendar(self) -> Iterator[Path]:
        """Export the lake's full calendar to determine its actual bounds."""
        with tempfile.TemporaryDirectory() as tmp:
            self._export_raw(Path(tmp), None, [_CALENDAR])
            yield Path(tmp) / _CALENDAR

    def locate(self, record: RevisionRecord, root: Path) -> Path:
        return root / record.files[0].path


def _etf_receipt(root: Path, window: Window, source_version: str) -> RevisionRecord:
    files = tuple(
        RevisionFile(path=path.name, digest=_hash_file(path), size=path.stat().st_size)
        for path in sorted(root.iterdir())
    )
    source = f"cnequity@{source_version}"
    digest = RevisionRecord.compute_content_digest(ETF_CAPABILITY, ETF_SCHEMA, source, files)
    record = RevisionRecord(
        capability_id=ETF_CAPABILITY,
        schema_version=ETF_SCHEMA,
        source=source,
        revision_id=f"{ETF_CAPABILITY}:{digest}",
        content_digest=digest,
        files=files,
        window=RevisionWindow(start=window.start, end=window.end),
    )
    (root / f"{ETF_CAPABILITY}.revision.json").write_text(record.to_json(), encoding="utf-8")
    return record


def _check_exact_calendar(
    window: Window, files: tuple[RevisionFile, ...], root: Path, allow_partial: bool
) -> None:
    days: dict[date, bool] = {}
    for entry in files:
        if not entry.path.endswith(".parquet"):
            raise CoverageError("calendar export contains a non-Parquet file")
        table = pq.read_table(root / entry.path, columns=[_DATE_COLUMN, "is_trading"])
        for day, flag in zip(table.column(0).to_pylist(), table.column(1).to_pylist(), strict=True):
            if not isinstance(day, date) or isinstance(day, datetime) or not isinstance(flag, bool):
                raise CoverageError("invalid calendar row")
            if not window.start <= day <= window.end:
                raise CoverageError("calendar row outside requested window")
            if day in days and days[day] != flag:
                raise CoverageError("conflicting calendar rows")
            days[day] = flag
    if not days:
        raise CoverageError("calendar export is empty")
    if not allow_partial and set(days) != _dates_between(window.start, window.end):
        raise CoverageError("calendar export does not cover requested window")


def _hash_file(path: Path) -> str:
    with path.open("rb") as fh:
        return hashlib.file_digest(fh, "sha256").hexdigest()


def _publish_no_replace(staging: Path, destination: Path) -> None:
    libc = ctypes.CDLL(None, use_errno=True)
    try:
        renameat2 = libc.renameat2
    except AttributeError as exc:
        raise OSError(errno.ENOSYS, "atomic no-replace rename is unavailable") from exc
    renameat2.argtypes = [
        ctypes.c_int,
        ctypes.c_char_p,
        ctypes.c_int,
        ctypes.c_char_p,
        ctypes.c_uint,
    ]
    renameat2.restype = ctypes.c_int
    if renameat2(-100, os.fsencode(staging), -100, os.fsencode(destination), 1) != 0:
        error = ctypes.get_errno()
        if error == errno.EEXIST:
            raise FileExistsError(error, os.strerror(error), str(destination))
        raise OSError(error, os.strerror(error), str(destination))


def _dates_between(start: date, end: date) -> set[date]:
    days: set[date] = set()
    day = start
    while day <= end:
        days.add(day)
        day += timedelta(days=1)
    return days


def _bounds_precheck(capability: str, name: str, path: Path, window: Window) -> None:
    """Cheap check from the Parquet footer: the file's date range must touch the window."""
    parquet = pq.ParquetFile(path)
    column = parquet.schema_arrow.names.index(_DATE_COLUMN)
    lows: list[date] = []
    highs: list[date] = []
    for group in range(parquet.metadata.num_row_groups):
        stats = parquet.metadata.row_group(group).column(column).statistics
        if stats is not None and stats.min is not None and stats.max is not None:
            lows.append(stats.min)
            highs.append(stats.max)
    if lows and (max(highs) < window.start or min(lows) > window.end):
        raise CoverageError(
            f"{capability}: {name} holds {_DATE_COLUMN} {min(lows)}..{max(highs)}, outside the window"
        )


def _read_calendar(parquet_dir: Path) -> dict[date, bool]:
    """`trade_date -> is_trading` from every Parquet file of an exported calendar."""
    flags: dict[date, bool] = {}
    for path in sorted(parquet_dir.rglob("*.parquet")):
        table = pq.read_table(path, columns=[_DATE_COLUMN, "is_trading"])
        days = table.column(0).to_pylist()
        flags.update(zip(days, table.column(1).to_pylist(), strict=True))
    return flags


def load_receipt(path: Path) -> RevisionRecord:
    data = json.loads(path.read_text(encoding="utf-8"))
    return RevisionRecord.model_validate(data)


__all__ = ["CnequityProvider", "CoverageError", "DatasetSpec", "EtfBundleConfig", "load_receipt"]


# Historical provider IDs resolve to pin-verified, read-only canonical adapters.
from .legacy_adapter import (
    calendar_adapter,
    daily_adapter,
    derived_daily_adapter,
    index_constituents_adapter,
)

DAL_PROVIDERS = {
    "derived_daily_bars": derived_daily_adapter().provider,
    "experimental_execution_costs": ExperimentalExecutionCostsProvider,
    "cnequity_calendar": calendar_adapter().provider,
    "cnequity_daily": daily_adapter().provider,
    "cnequity_etf": CnequityEtfBatchProvider,
    "cnequity_futures": CnequityFuturesBatchProvider,
    "cnequity_index_constituents": index_constituents_adapter().provider,
}
