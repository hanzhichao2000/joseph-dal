"""Point-in-time availability markers counted from admitted rows.

Preflight counts the markers per revision and cell from rows it already decodes for the
field scan and writes them to the manifest; it never decodes rows only to count markers.
The markers are data-quality labels: they never form field gaps and never trigger a
re-query.
"""

from __future__ import annotations

from collections.abc import Iterable, Mapping
from dataclasses import dataclass, field
from datetime import UTC, date, datetime
from typing import TYPE_CHECKING, Any

from joseph_dal.coverage import CoverageCell

if TYPE_CHECKING:
    from joseph_dal.preflight import PreflightResult

ACQUISITION_CLOCK = "actual_acquisition_clock"
"""Label for rows without a convention: their arrival is the actual acquisition clock."""

_CLOCK_FIELDS = ("known_at", "field_known_at", "observed_at")

_PairKey = tuple[str, tuple[Any, ...]]


def _cell_json(cell: CoverageCell) -> dict[str, str | int | None]:
    return {
        "capability_id": cell.capability_id,
        "day": cell.day.isoformat() if cell.day else None,
        "symbol": cell.symbol,
        **({"interval": cell.interval} if cell.interval is not None else {}),
    }


def _cell_key(cell: Mapping[str, Any]) -> tuple[Any, ...]:
    return (cell.get("capability_id"), cell.get("day"), cell.get("symbol"), cell.get("interval"))


def _instant(value: Any) -> tuple[datetime, str] | None:
    if isinstance(value, datetime):
        text = value.isoformat()
    elif isinstance(value, date):
        text = value.isoformat()
        value = datetime(value.year, value.month, value.day)
    elif isinstance(value, str):
        text = value
        try:
            value = datetime.fromisoformat(value)
        except ValueError:
            return None
    else:
        return None
    return (value if value.tzinfo is not None else value.replace(tzinfo=UTC)), text


@dataclass
class _ClockRange:
    rows: int = 0
    low: tuple[datetime, str] | None = None
    high: tuple[datetime, str] | None = None

    def add(self, instant: tuple[datetime, str]) -> None:
        if self.low is None or instant[0] < self.low[0]:
            self.low = instant
        if self.high is None or instant[0] > self.high[0]:
            self.high = instant

    def merge(self, other: Mapping[str, Any]) -> None:
        self.rows += int(other.get("rows", 0))
        for key in ("min", "max"):
            instant = _instant(other.get(key))
            if instant is not None:
                self.add(instant)

    def to_json(self) -> dict[str, Any]:
        return {
            "rows": self.rows,
            "min": self.low[1] if self.low else None,
            "max": self.high[1] if self.high else None,
        }


@dataclass
class _PairCount:
    rows: int = 0
    conventions: dict[str | None, int] = field(default_factory=dict)
    clocks: dict[str, _ClockRange] = field(default_factory=dict)

    def add(self, row: Mapping[str, Any]) -> None:
        self.rows += 1
        if "availability_convention" in row:
            value = row["availability_convention"]
            label = None if value is None else str(value)
            self.conventions[label] = self.conventions.get(label, 0) + 1
        for name in _CLOCK_FIELDS:
            if name not in row:
                continue
            raw = row[name]
            values = raw.values() if isinstance(raw, Mapping) else (raw,)
            instants = [instant for instant in map(_instant, values) if instant is not None]
            if not instants:
                continue
            clock = self.clocks.setdefault(name, _ClockRange())
            clock.rows += 1
            for instant in instants:
                clock.add(instant)


class PitTally:
    """Per (revision, cell) marker counts; a pair is counted once from complete rows."""

    def __init__(self) -> None:
        self._pairs: dict[tuple[str, CoverageCell], _PairCount] = {}

    def __contains__(self, key: tuple[str, CoverageCell]) -> bool:
        return key in self._pairs

    def add(self, revision_id: str, cell: CoverageCell, row: Mapping[str, Any]) -> None:
        self._pairs.setdefault((revision_id, cell), _PairCount()).add(row)

    def touch(self, revision_id: str, cell: CoverageCell) -> None:
        self._pairs.setdefault((revision_id, cell), _PairCount())

    def update(self, other: PitTally) -> None:
        for key, count in other._pairs.items():
            self._pairs.setdefault(key, count)

    def entries(self, pairs: Iterable[tuple[str, CoverageCell]]) -> list[dict[str, Any]]:
        result: list[dict[str, Any]] = []
        for revision_id, cell in sorted(
            set(pairs),
            key=lambda pair: (pair[0], repr(_cell_key(_cell_json(pair[1])))),
        ):
            count = self._pairs.get((revision_id, cell))
            if count is None:
                continue
            entry: dict[str, Any] = {
                "revision_id": revision_id,
                "cell": _cell_json(cell),
                "rows": count.rows,
            }
            if count.conventions:
                entry["availability_convention"] = [
                    {"value": label, "rows": rows}
                    for label, rows in sorted(
                        count.conventions.items(), key=lambda item: (item[0] is None, item[0])
                    )
                ]
            for name in _CLOCK_FIELDS:
                if name in count.clocks:
                    entry[name] = count.clocks[name].to_json()
            result.append(entry)
        return result


def summarize_pit_availability(
    capability: str, results: Iterable[PreflightResult], *, decode_missing: bool = True
) -> dict[str, Any] | None:
    """Summarize PIT markers over admitted results, counting each (revision, cell) once.

    Counts come from the ``pit_availability`` manifest entries preflight wrote. Scoped
    pairs without an entry are decoded when ``decode_missing`` is true and skipped
    otherwise. Returns ``None`` when no counted row carries a PIT marker. Otherwise the
    ``availability_convention`` counts (``None`` labelled ``ACQUISITION_CLOCK``) are
    present when any row carries that key, and clock ranges are present per field.
    """
    from joseph_dal.streaming import ScopedRevision, Stream, open_stream

    total = _PairCount()
    seen: set[_PairKey] = set()
    found = False
    for result in results:
        manifest = result.manifest
        recorded: dict[_PairKey, Mapping[str, Any]] = {}
        for entry in manifest.get("pit_availability") or ():
            if isinstance(entry, Mapping) and isinstance(entry.get("cell"), Mapping):
                recorded[(str(entry.get("revision_id")), _cell_key(entry["cell"]))] = entry
        if not recorded and not decode_missing:
            continue
        for scoped in result.revisions:
            revision_id = scoped.revision.record.revision_id
            missing: set[CoverageCell] = set()
            for cell in scoped.scope:
                key = (revision_id, _cell_key(_cell_json(cell)))
                if key in seen:
                    continue
                entry = recorded.get(key)
                if entry is None:
                    if decode_missing:
                        missing.add(cell)
                    continue
                seen.add(key)
                total.rows += int(entry.get("rows", 0))
                for item in entry.get("availability_convention") or ():
                    found = True
                    label = item.get("value")
                    total.conventions[label] = total.conventions.get(label, 0) + int(
                        item.get("rows", 0)
                    )
                for name in _CLOCK_FIELDS:
                    if isinstance(entry.get(name), Mapping):
                        total.clocks.setdefault(name, _ClockRange()).merge(entry[name])
            if not missing:
                continue
            seen.update((revision_id, _cell_key(_cell_json(cell))) for cell in missing)
            stream: Stream[Any, Any] = open_stream(
                (ScopedRevision(scoped.revision, frozenset(missing), scoped.provider),),
                capability,
            )
            try:
                while stream.peek() is not None:
                    row = stream.next()
                    if isinstance(row, Mapping):
                        found = found or "availability_convention" in row
                        total.add(row)
            finally:
                stream.close()
    if not found and not total.clocks:
        return None
    summary: dict[str, Any] = {}
    if found:
        labelled = sum(rows for label, rows in total.conventions.items() if label is not None)
        counts = {
            str(label): rows for label, rows in total.conventions.items() if label is not None
        }
        if total.rows - labelled:
            counts[ACQUISITION_CLOCK] = counts.get(ACQUISITION_CLOCK, 0) + total.rows - labelled
        summary["availability_convention"] = dict(sorted(counts.items()))
    for name in _CLOCK_FIELDS:
        if name in total.clocks:
            summary[name] = total.clocks[name].to_json()
    return summary


__all__ = ["ACQUISITION_CLOCK", "PitTally", "summarize_pit_availability"]
