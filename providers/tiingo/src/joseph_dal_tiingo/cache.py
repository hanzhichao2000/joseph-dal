"""Explicitly opted-in retained revisions and file-only Tiingo replay."""

from __future__ import annotations

import hashlib
import heapq
import json
import math
from collections.abc import Iterable, Iterator
from datetime import UTC, date, datetime
from pathlib import Path
from typing import Any, cast

from joseph_api import RevisionFile, RevisionRecord, RevisionWindow

from joseph_dal.coverage import Coverage, CoverageCell
from joseph_dal.protocols import Window
from joseph_dal.row_provider import RowProviderSpec
from joseph_dal.streaming import ScopedRevision, Stream, open_stream
from joseph_dal.verify import AdmittedRevision
from joseph_dal_tiingo import InstrumentMapping, TiingoProvider

SOURCE = "tiingo"
SCHEMA = "tiingo-daily-raw-adjusted-v2"
LEGACY_SCHEMA = "tiingo-daily-raw-v1"
CAPABILITY = "daily_bars"


class TiingoLocalReader:
    """Read pinned revisions without credentials or a network-capable provider."""

    source = SOURCE
    schema_version = SCHEMA
    capability_id = "spot-bar"
    receipt_name = "receipt.json"
    read_policy = "strict_local"
    on_gap = "reject"
    transports = ("file",)

    def __init__(self, mappings: Iterable[InstrumentMapping]) -> None:
        self.mappings = tuple(mappings)
        if not self.mappings or any(
            not isinstance(item, InstrumentMapping) for item in self.mappings
        ):
            raise ValueError("explicit mappings are required")

    def _mapping(self, symbol: str, day: date) -> InstrumentMapping:
        return _mapping_for(self.mappings, symbol, day)

    def _rows(
        self, revision: AdmittedRevision
    ) -> Iterator[tuple[CoverageCell, datetime, dict[str, Any]]]:
        if (
            revision.record.source,
            revision.record.schema_version,
            revision.record.capability_id,
        ) != (SOURCE, self.schema_version, self.capability_id):
            raise ValueError("revision identity mismatch")
        if len(revision.record.files) != 1 or revision.record.files[0].path != "bars.jsonl":
            raise ValueError("unsupported revision files")
        seen: set[CoverageCell] = set()
        previous: datetime | None = None
        with revision.open_verified("bars.jsonl") as stream:
            for line in stream:
                row = json.loads(line)
                if (
                    not isinstance(row, dict)
                    or row.get("source") != SOURCE
                    or row.get("price_basis") != "unadjusted"
                ):
                    raise ValueError("invalid daily row")
                symbol = row.get("symbol")
                if not isinstance(symbol, str):
                    raise TypeError("invalid symbol")
                day = date.fromisoformat(row["date"])
                mapping = self._mapping(symbol, day)
                expected_mapping = {
                    "ticker": mapping.ticker,
                    "start": mapping.start.isoformat(),
                    "end": mapping.end.isoformat(),
                }
                if row.get("mapping") != expected_mapping:
                    raise ValueError("incompatible mapping")
                values = [
                    cast("int | float", row.get(name))
                    for name in ("open", "high", "low", "close", "volume")
                ]
                if any(
                    type(value) not in (int, float) or not math.isfinite(value) or value < 0
                    for value in values
                ):
                    raise ValueError("invalid price")
                o, h, l, c, _ = values
                if h == 0 or not l <= min(o, c) <= max(o, c) <= h:
                    raise ValueError("invalid price range")
                if self.schema_version == LEGACY_SCHEMA and "adj_close" in row:
                    raise ValueError("legacy schema cannot attest adjusted close")
                for name in ("adj_close", "open_interest"):
                    value = row.get(name)
                    if value is None:
                        row[name] = math.nan
                    elif type(value) not in (int, float) or not math.isfinite(value) or value < 0:
                        raise ValueError("invalid optional daily value")
                extra = row.get("extra", {})
                if not isinstance(extra, dict):
                    raise TypeError("extra must be an object")
                row["extra"] = extra
                stamp = datetime.combine(day, datetime.min.time(), tzinfo=UTC)
                cell = CoverageCell(self.capability_id, day, symbol)
                if cell in seen or (previous is not None and stamp < previous):
                    raise ValueError("duplicate or unordered row")
                seen.add(cell)
                previous = stamp
                yield cell, stamp, row

    def compatible(self, revision: AdmittedRevision) -> bool:
        try:
            list(self._rows(revision))
            return True
        except (KeyError, TypeError, ValueError, OSError):
            return False

    def coverage(self, revision: AdmittedRevision) -> Coverage:
        return Coverage(
            SOURCE,
            self.schema_version,
            frozenset(cell for cell, _, _ in self._rows(revision)),
            True,
        )

    def iter_events(
        self, revision: AdmittedRevision, capability: str
    ) -> Iterator[tuple[CoverageCell, datetime, dict[str, Any]]]:
        if capability != self.capability_id:
            raise ValueError("unsupported capability")
        return self._rows(revision)


class TiingoLegacyLocalReader(TiingoLocalReader):
    """Read existing raw-v1 snapshots without rewriting or claiming adjusted prices."""

    schema_version = LEGACY_SCHEMA
    capability_id = CAPABILITY
    requires_expected_record = True


class _Batch:
    def __init__(self, rows: list[dict[str, object]]) -> None:
        self.data = "".join(
            json.dumps(
                {
                    key: None
                    if key in {"adj_close", "open_interest"}
                    and isinstance(value, float)
                    and math.isnan(value)
                    else value
                    for key, value in row.items()
                },
                sort_keys=True,
                allow_nan=False,
            )
            + "\n"
            for row in rows
        ).encode()

    def export(self, capability: str, window: Window | None, out_dir: Path) -> RevisionRecord:
        if capability != "spot-bar":
            raise ValueError("unsupported batch")
        (out_dir / "bars.jsonl").write_bytes(self.data)
        files = (
            RevisionFile(
                path="bars.jsonl", size=len(self.data), digest=hashlib.sha256(self.data).hexdigest()
            ),
        )
        digest = RevisionRecord.compute_content_digest("spot-bar", SCHEMA, SOURCE, files)
        return RevisionRecord(
            capability_id="spot-bar",
            schema_version=SCHEMA,
            source=SOURCE,
            revision_id=digest,
            content_digest=digest,
            files=files,
            window=RevisionWindow(start=window.start, end=window.end)
            if window is not None
            else None,
        )


def _mapping_for(
    mappings: tuple[InstrumentMapping, ...], symbol: str, day: date
) -> InstrumentMapping:
    matches = [m for m in mappings if m.symbol == symbol and m.start <= day <= m.end]
    if len(matches) != 1:
        raise ValueError("unmapped or ambiguous instrument")
    return matches[0]


class TiingoRows:
    """Row provider for cached daily bars: DAL packages, admits and reads what ``fetch`` returns."""

    provider_id = SOURCE
    capability_id = "spot-bar"
    fields = ("open", "high", "low", "close", "adj_close", "volume")
    pit_fields: tuple[str, ...] = ()
    cache_default = False

    def __init__(
        self,
        provider: TiingoProvider,
        mappings: Iterable[InstrumentMapping],
        *,
        enable_persistent_cache: bool = False,
        interval: float = 1.0,
    ) -> None:
        if enable_persistent_cache is not True:
            raise ValueError(
                "persistent Tiingo cache requires explicit opt-in and appropriate source rights"
            )
        self.provider = provider
        self.mappings = tuple(mappings)
        if not self.mappings or any(
            not isinstance(item, InstrumentMapping) for item in self.mappings
        ):
            raise ValueError("explicit mappings are required")
        self.interval = interval

    @property
    def mapping_digest(self) -> str:
        """Cached rows are valid only for the mapping that chose their tickers."""
        canonical = json.dumps(
            sorted(
                (m.symbol, m.ticker, m.start.isoformat(), m.end.isoformat()) for m in self.mappings
            )
        )
        return hashlib.sha256(canonical.encode()).hexdigest()[:16]

    @staticmethod
    def cell_key(row: dict[str, Any]) -> CoverageCell:
        return CoverageCell("spot-bar", date.fromisoformat(row["day"]), row["symbol"])

    def fetch(self, cells: frozenset[CoverageCell]) -> list[dict[str, Any]]:
        groups: dict[InstrumentMapping, set[date]] = {}
        for cell in cells:
            if (
                cell.capability_id != self.capability_id
                or type(cell.day) is not date
                or not isinstance(cell.symbol, str)
            ):
                raise ValueError("invalid daily demand")
            groups.setdefault(_mapping_for(self.mappings, cell.symbol, cell.day), set()).add(
                cell.day
            )
        if not groups:
            raise ValueError("empty daily demand")
        rows: list[dict[str, Any]] = []
        for mapping, days in groups.items():
            for raw in self.provider._daily(
                mapping, days, interval=self.interval, warn_no_cache=False
            ):
                rows.append(
                    {
                        "day": raw["date"],
                        "availability_basis": "assumed",
                        "symbol": raw["symbol"],
                        "adj_close": raw.get("adj_close", math.nan),
                        **{name: raw[name] for name in ("open", "high", "low", "close", "volume")},
                    }
                )
        return rows


def row_provider(
    provider: TiingoProvider,
    mappings: Iterable[InstrumentMapping],
    *,
    enable_persistent_cache: bool = False,
    interval: float = 1.0,
) -> RowProviderSpec:
    """Declare Tiingo daily bars as a row provider for ``register_row_provider``."""
    rows = TiingoRows(
        provider,
        mappings,
        enable_persistent_cache=enable_persistent_cache,
        interval=interval,
    )
    return RowProviderSpec(
        provider_id=rows.provider_id,
        capability_id=rows.capability_id,
        fields=rows.fields,
        pit_fields=rows.pit_fields,
        cell_key=rows.cell_key,
        fetch=rows.fetch,
        cache_default=rows.cache_default,
        source_identity=f"{SOURCE}-assumed-{rows.mapping_digest}",
        auth_source=lambda: provider._credentials.auth_source.as_dict(),
    )


def merged_rows(revisions: Iterable[ScopedRevision[AdmittedRevision]]) -> Iterator[dict[str, Any]]:
    """Merge individually ordered scoped revisions (by day) without repeating cached cells."""
    streams: list[Stream[AdmittedRevision, dict[str, Any]]] = [
        open_stream((revision,), next(iter(revision.scope)).capability_id) for revision in revisions
    ]
    pending: list[tuple[datetime, int]] = []
    seen: set[tuple[str, str]] = set()
    try:
        for index, stream in enumerate(streams):
            stamp = stream.peek()
            if stamp is not None:
                heapq.heappush(pending, (stamp, index))
        while pending:
            _, index = heapq.heappop(pending)
            stream = streams[index]
            row = stream.next()
            key = (row["symbol"], str(row.get("day", row.get("date"))))
            if key in seen:
                raise ValueError("overlapping revision scopes")
            seen.add(key)
            yield row
            stamp = stream.peek()
            if stamp is not None:
                heapq.heappush(pending, (stamp, index))
    finally:
        for stream in streams:
            stream.close()
