"""Explicitly opted-in retained revisions and file-only Tiingo replay."""

from __future__ import annotations

import hashlib
import heapq
import json
import math
from collections.abc import Callable, Iterable, Iterator
from datetime import UTC, date, datetime
from pathlib import Path
from typing import Any, cast
from uuid import uuid4

from joseph_api import RevisionFile, RevisionRecord, RevisionWindow

from joseph_dal.coverage import Coverage, CoverageCell
from joseph_dal.protocols import Window
from joseph_dal.publish import publish_revision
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
    capability_id = CAPABILITY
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
        matches = [m for m in self.mappings if m.symbol == symbol and m.start <= day <= m.end]
        if len(matches) != 1:
            raise ValueError("unmapped or ambiguous instrument")
        return matches[0]

    def _rows(
        self, revision: AdmittedRevision
    ) -> Iterator[tuple[CoverageCell, datetime, dict[str, Any]]]:
        if (
            revision.record.source,
            revision.record.schema_version,
            revision.record.capability_id,
        ) != (SOURCE, self.schema_version, CAPABILITY):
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
                cell = CoverageCell(CAPABILITY, day, symbol)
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
        if capability != CAPABILITY:
            raise ValueError("unsupported capability")
        return self._rows(revision)


class TiingoLegacyLocalReader(TiingoLocalReader):
    """Read existing raw-v1 snapshots without rewriting or claiming adjusted prices."""

    schema_version = LEGACY_SCHEMA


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
        if capability != CAPABILITY:
            raise ValueError("unsupported batch")
        (out_dir / "bars.jsonl").write_bytes(self.data)
        files = (
            RevisionFile(
                path="bars.jsonl", size=len(self.data), digest=hashlib.sha256(self.data).hexdigest()
            ),
        )
        digest = RevisionRecord.compute_content_digest(CAPABILITY, SCHEMA, SOURCE, files)
        return RevisionRecord(
            capability_id=CAPABILITY,
            schema_version=SCHEMA,
            source=SOURCE,
            revision_id=digest,
            content_digest=digest,
            files=files,
            window=RevisionWindow(start=window.start, end=window.end)
            if window is not None
            else None,
        )


class TiingoAcquisition(TiingoLocalReader):
    read_policy = "local_first"
    on_gap = "dispatch"

    def __init__(
        self,
        provider: TiingoProvider,
        mappings: Iterable[InstrumentMapping],
        revision_dir: Path,
        work_dir: Path,
        closed_week_before: Callable[[], date],
        *,
        enable_persistent_cache: bool = False,
        interval: float = 1.0,
    ) -> None:
        if enable_persistent_cache is not True:
            raise ValueError(
                "persistent Tiingo cache requires explicit opt-in and appropriate source rights"
            )
        super().__init__(mappings)
        self.provider = provider
        self.revision_dir = Path(revision_dir)
        self.work_dir = Path(work_dir)
        self.closed_week_before = closed_week_before
        self.interval = interval

    @property
    def auth_source(self) -> dict[str, Any]:
        """Expose credential provenance without the credential value."""
        return cast("dict[str, Any]", self.provider._credentials.auth_source.as_dict())

    def acquire(self, cells: frozenset[CoverageCell]) -> Iterable[Path]:
        groups: dict[InstrumentMapping, set[date]] = {}
        for cell in cells:
            if (
                cell.capability_id != CAPABILITY
                or type(cell.day) is not date
                or not isinstance(cell.symbol, str)
            ):
                raise ValueError("invalid daily demand")
            mapping = self._mapping(cell.symbol, cell.day)
            groups.setdefault(mapping, set()).add(cell.day)
        if not groups:
            raise ValueError("empty daily demand")
        for mapping, days in groups.items():
            rows = self.provider._daily(mapping, days, interval=self.interval, warn_no_cache=False)
            for row in rows:
                row["mapping"] = {
                    "ticker": mapping.ticker,
                    "start": mapping.start.isoformat(),
                    "end": mapping.end.isoformat(),
                }
            self.revision_dir.mkdir(parents=True, exist_ok=True)
            destination = self.revision_dir / uuid4().hex
            publish_revision(
                _Batch(rows), CAPABILITY, None, destination, receipt_name=self.receipt_name
            )
            yield destination


def merged_rows(revisions: Iterable[ScopedRevision[AdmittedRevision]]) -> Iterator[dict[str, Any]]:
    """Merge individually ordered scoped revisions without repeating cached cells."""
    streams: list[Stream[AdmittedRevision, dict[str, Any]]] = [
        open_stream((revision,), CAPABILITY) for revision in revisions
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
            key = (row["symbol"], row["date"])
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
