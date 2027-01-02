"""Column-wise validation of lake snapshot rows.

The snapshot stream validates every row through a row-wise reference path.
Large minute exports pay that cost twice per cold admission, so
`validate_batch` recomputes the same rules with pyarrow kernels over a staged
batch and `first_invalid` replays the row-wise check on the first rejected row,
keeping messages byte-identical. The row-wise path stays the comparison path
and the fallback when pyarrow is missing or ``JOSEPH_DAL_ROW_VALIDATE`` is set.
"""

from __future__ import annotations

import copy
import os
from collections.abc import Mapping, Sequence
from datetime import UTC, date, datetime, timedelta
from threading import local as _ThreadLocal
from typing import Any
from zoneinfo import ZoneInfo

from joseph_dal.coverage import CoverageCell
from joseph_dal.row_provider import _historical_daily
from joseph_dal.schemas import capability_descriptor

try:
    import pyarrow as pa
    import pyarrow.compute as pc
except ImportError:  # pragma: no cover - pyarrow is an optional extra
    pa = None
    pc = None

ROW_VALIDATE_ENV = "JOSEPH_DAL_ROW_VALIDATE"
NULL_TEXT = "\x00null"
_PROVENANCE_KEYS = ("data_provider", "source_revision", "fetched_at")
_EPOCH = datetime(1970, 1, 1, tzinfo=UTC)

_LOCAL = _ThreadLocal()


class ValidationIssue(ValueError):
    """A row-level snapshot failure, byte-identical to the row-wise path."""


def row_validate_requested() -> bool:
    return bool(os.environ.get(ROW_VALIDATE_ENV))


def vector_ready() -> bool:
    return pa is not None and not row_validate_requested()


def stamp_array(events: Sequence[datetime] | Any) -> Any:
    if pa is None:
        raise RuntimeError("vector validation needs the pyarrow extra")
    if isinstance(events, (list, tuple)):
        return pa.array(events, type=pa.timestamp("us", tz="UTC"))
    return events


def row_table(rows: Sequence[Mapping[str, Any]]) -> Any:
    """Stage decoded rows for column validation.

    A present ``None`` provenance value becomes ``NULL_TEXT`` so the mask can
    tell a conflicting value from an absent key, matching ``k in row``.
    """
    if pa is None:
        raise RuntimeError("vector validation needs the pyarrow extra")
    names: dict[str, None] = {}
    for row in rows:
        names.update(dict.fromkeys(row))
    columns = {}
    for name in names:
        if name in _PROVENANCE_KEYS:
            values = [
                NULL_TEXT if name in row and row[name] is None else row.get(name) for row in rows
            ]
        else:
            values = [row.get(name) for row in rows]
        columns[name] = pa.array(values)
    return pa.table(columns)


class ValidationScope:
    """Batch context shared by the vector path and the row-wise reference."""

    __slots__ = (
        "_catalog",
        "_cell_objects",
        "_cell_of",
        "_distinct_rid_values",
        "_distinct_when_values",
        "_meta_objects",
        "_openings",
        "_rid_values",
        "_rids",
        "_symbol_scoped",
        "_when_values",
        "_whens",
        "capability_id",
        "cells",
        "events",
        "interval",
        "minutes",
        "research",
        "session_open",
        "source",
        "zone",
    )

    def __init__(
        self,
        capability_id: str,
        cells: Mapping[CoverageCell, tuple[str, datetime]],
        source: str,
        timezone: str | ZoneInfo,
        session_open: str | None,
        interval: int | None,
        research: bool,
        events: Sequence[datetime] | Any | None = None,
    ) -> None:
        self.capability_id = capability_id
        self.cells = dict(cells)
        self.source = source
        self.zone = timezone if isinstance(timezone, ZoneInfo) else ZoneInfo(timezone)
        self.session_open = session_open
        self.minutes = interval
        self.interval = timedelta(minutes=interval) if interval else None
        self.research = research
        self.events = stamp_array(events) if events is not None else None
        shape = capability_descriptor(capability_id).demand_shape
        self._symbol_scoped = shape.symbol_scoped
        self._catalog = capability_id == "future-contract-catalog"
        self._rids: list[str] = []
        self._whens: list[datetime] = []
        for rid, when in self.cells.values():
            self._rids.append(rid)
            self._whens.append(when)
        self._cell_objects = list(self.cells)
        self._meta_objects: list[dict[str, Any] | None] = [None] * len(self.cells)
        self._rid_values: Any = None
        self._when_values: Any = None
        self._distinct_when_values: Any = None
        self._distinct_rid_values: Any = None
        self._openings: dict[date, datetime] = {}
        self._cell_of: Any = None

    def with_events(self, events: Sequence[datetime] | Any) -> ValidationScope:
        clone = copy.copy(self)
        clone.events = stamp_array(events)
        return clone

    def opening(self, day: date) -> datetime:
        opening = self._openings.get(day)
        if opening is None:
            if not self.session_open:
                raise ValueError("minute bars require a local session open")
            opening = datetime.combine(
                day, datetime.strptime(self.session_open, "%H:%M").time(), self.zone
            )
            self._openings[day] = opening
        return opening

    def cell_of(self, row: Mapping[str, Any]) -> CoverageCell:
        if self._cell_of is None:
            from joseph_dal.lake_snapshot import snapshot_cell

            self._cell_of = snapshot_cell
        cell: CoverageCell = self._cell_of(self.capability_id, row)
        return cell

    def rid_values(self) -> Any:
        if self._rid_values is None:
            self._rid_values = pa.array(self._rids, type=pa.string())
        return self._rid_values

    def when_values(self) -> Any:
        if self._when_values is None:
            self._when_values = pa.array(self._whens, type=pa.timestamp("us", tz="UTC"))
        return self._when_values

    def distinct_whens(self) -> list[datetime]:
        return sorted(set(self._whens))

    def distinct_when_values(self) -> Any:
        if self._distinct_when_values is None:
            self._distinct_when_values = pa.array(
                self.distinct_whens(), type=pa.timestamp("us", tz="UTC")
            )
        return self._distinct_when_values

    def distinct_rids(self) -> list[str]:
        return sorted(set(self._rids))

    def distinct_rid_values(self) -> Any:
        if self._distinct_rid_values is None:
            self._distinct_rid_values = pa.array(self.distinct_rids(), type=pa.string())
        return self._distinct_rid_values

    def meta_of(self, index: int) -> dict[str, Any]:
        meta = self._meta_objects[index]
        if meta is None:
            rid, when = self.cells[self._cell_objects[index]]
            meta = {
                "data_provider": self.source,
                "source_revision": rid,
                "fetched_at": when,
            }
            self._meta_objects[index] = meta
        return meta

    def check(self, event: Any, row: Mapping[str, Any]) -> tuple[CoverageCell, Any, dict[str, Any]]:
        """Row-wise reference for one row; raises exactly like the stream path."""
        cell = self.cell_of(row)
        if cell not in self.cells:
            raise ValueError(f"row outside scope {cell}")
        if self.interval is not None:
            if not row.get("bar_timestamp"):
                raise ValueError("minute bars require explicit bar_timestamp")
            bar = datetime.fromisoformat(str(row["bar_timestamp"]))
            if bar.utcoffset() is None or bar > event:
                raise ValueError("invalid bar_timestamp")
            local = bar.astimezone(self.zone)
            if not self.session_open:
                raise ValueError("minute bars require a local session open")
            opening = self.opening(local.date())
            if local <= opening or (local - opening) % self.interval:
                raise ValueError("ambiguous minute opening observation")
            event = bar.astimezone(UTC)
        if self.capability_id != "trading-calendar" and (
            (
                not _historical_daily(self.capability_id, row, event)
                and row.get("availability_basis") == "assumed"
                and not self.research
            )
            or not row.get("known_at")
            or datetime.fromisoformat(str(row["known_at"])).utcoffset() is None
        ):
            raise ValueError(f"unproven known_at {cell}")
        rid, when = self.cells[cell]
        meta = {
            "data_provider": self.source,
            "source_revision": rid,
            "fetched_at": when,
        }
        if any(k in row and row[k] != v for k, v in meta.items()):
            raise ValueError(f"conflicting provenance {cell}")
        return cell, event, meta


def make_scope(
    capability_id: str,
    cells: Mapping[CoverageCell, tuple[str, datetime]],
    source: str,
    timezone: str | ZoneInfo,
    session_open: str | None,
    interval: int | None,
    research: bool,
    events: Sequence[datetime] | Any | None = None,
) -> ValidationScope:
    return ValidationScope(
        capability_id, cells, source, timezone, session_open, interval, research, events
    )


def _index_in(values: Any, value_set: Any) -> Any:
    # pyarrow 26 returns null, not -1, for values absent from the value set.
    return pc.fill_null(pc.index_in(values, value_set=value_set), -1)


def validate_batch(scope: ValidationScope, table: Any) -> Any:
    """Boolean mask of valid rows, aligned with ``table``."""
    if pa is None or pc is None:
        raise RuntimeError("vector validation needs the pyarrow extra")
    _LOCAL.scope = scope
    rows = table.num_rows
    if rows == 0:
        return pa.array([], type=pa.bool_())
    index = _row_index(scope, table)
    mask = pc.greater(index, pa.scalar(-1, pa.int32()))
    if not scope.cells:
        return mask
    if scope.interval is not None:
        mask = pc.and_(mask, _bar_mask(scope, table))
    if scope.capability_id != "trading-calendar":
        mask = pc.and_(mask, _known_mask(scope, table))
    return pc.and_(mask, _provenance_mask(scope, table, index))


def index_of_invalid(mask: Any) -> int:
    return int(pc.index(mask, pa.scalar(False)).as_py())


def first_invalid(table: Any, mask: Any) -> ValidationIssue | None:
    """Replay the row-wise check on the first rejected row of ``mask``."""
    scope: ValidationScope | None = getattr(_LOCAL, "scope", None)
    if scope is None:
        raise RuntimeError("first_invalid requires validate_batch on the same thread")
    position = index_of_invalid(mask)
    if position < 0:
        return None
    row = table.slice(position, 1).to_pylist()[0]
    for key in _PROVENANCE_KEYS:
        if row.get(key) == NULL_TEXT:
            row[key] = None
    event: Any = None
    if scope.events is not None and position < len(scope.events):
        event = scope.events.slice(position, 1).to_pylist()[0]
    try:
        scope.check(event, row)
    except ValueError as exc:
        return ValidationIssue(*exc.args)
    raise AssertionError("vector mask rejected a row the row-wise path accepts")


_SAMPLE_REPLAY_ROWS = 4


def sample_replay(scope: ValidationScope, table: Any) -> None:
    """Replay the row-wise check on a few rows the mask accepted.

    The mask decides admission, so a kernel that wrongly accepts diverges
    without ever reaching ``first_invalid``. Sampling evenly spaced accepted
    rows per staged batch turns such a systematic divergence into a loud
    assertion while costing a handful of row replays per batch.
    """
    total = table.num_rows
    if total == 0:
        return
    positions: range | list[int]
    if total <= _SAMPLE_REPLAY_ROWS:
        positions = range(total)
    else:
        positions = sorted(
            {(total * offset) // _SAMPLE_REPLAY_ROWS for offset in range(_SAMPLE_REPLAY_ROWS)}
        )
    for position in positions:
        row = table.slice(position, 1).to_pylist()[0]
        for key in _PROVENANCE_KEYS:
            if row.get(key) == NULL_TEXT:
                row[key] = None
        event: Any = None
        if scope.events is not None and position < len(scope.events):
            event = scope.events.slice(position, 1).to_pylist()[0]
        try:
            scope.check(event, row)
        except ValueError as exc:
            raise AssertionError(
                f"vector mask accepted a row the row-wise path rejects: {exc}"
            ) from exc


def project(
    scope: ValidationScope, table: Any
) -> tuple[list[CoverageCell], list[Any], list[dict[str, Any]]]:
    """Row-aligned cells, events and provenance for rows the mask accepted."""
    index = _row_index(scope, table)
    safe = pc.if_else(pc.greater(index, pa.scalar(-1, pa.int32())), index, pa.scalar(0, pa.int32()))
    positions = safe.to_pylist()
    cells = [scope._cell_objects[position] for position in positions]
    metas = [scope.meta_of(position) for position in positions]
    if scope.interval is None:
        events = scope.events.to_pylist() if scope.events is not None else [None] * len(cells)
        return cells, events, metas
    values, indices = _distinct(_column(table, "bar_timestamp"))
    stamps = [_bar_event(scope, value) for value in values]
    return cells, [stamps[position] for position in indices.to_pylist()], metas


def _row_index(scope: ValidationScope, table: Any) -> Any:
    """Per-row position in the scope cell list, -1 outside scope.

    Cells match on the (day, symbol, interval) tuple through per-column
    dictionary ids instead of one joined key string: rows hash three small
    integers rather than a long string, and each column keeps its raw values
    so equality follows the row-wise cell comparison.
    """
    _require_string_identity_columns(scope, table)
    day_vals, day_ids = _distinct(_column(table, "day"))
    symbol_vals, symbol_ids = _symbol_part(scope, table)
    interval_vals, interval_ids = _distinct(_column(table, "interval"))
    _nd, ns, ni = len(day_vals), len(symbol_vals), len(interval_vals)
    combined = pc.add(
        pc.add(
            pc.multiply(_as_int64(day_ids), pa.scalar(ns * ni, type=pa.int64())),
            pc.multiply(_as_int64(symbol_ids), pa.scalar(ni, type=pa.int64())),
        ),
        _as_int64(interval_ids),
    )
    scope_ids = _scope_ids(scope, day_vals, symbol_vals, interval_vals, ns, ni)
    return pc.cast(_index_in(combined, scope_ids), pa.int32())


def _require_string_identity_columns(scope: ValidationScope, table: Any) -> None:
    """Refuse identity columns the kernels would have to coerce.

    The row-wise path compares raw values, so a numeric ``subject`` matches a
    differently-typed scope cell only if this path casts it to text. That
    coercion widened scope membership silently, so non-string identity
    columns fail the batch with an explicit error instead.
    """
    names: tuple[str, ...]
    if scope._catalog:
        names = ("product",)
    elif scope._symbol_scoped:
        names = ("subject", "symbol")
    else:
        return
    for name in names:
        column = _column(table, name)
        if pa.types.is_null(column.type):
            continue
        if not (pa.types.is_string(column.type) or pa.types.is_large_string(column.type)):
            raise ValueError(
                f"{name} column must be string for scope matching, got {column.type}; "
                "vector validation compares identity values without coercion while "
                "the row-wise path compares raw values"
            )


def _as_int64(ids: Any) -> Any:
    return pc.cast(ids, pa.int64())


def _scope_ids(
    scope: ValidationScope,
    day_vals: list[Any],
    symbol_vals: list[Any],
    interval_vals: list[Any],
    ns: int,
    ni: int,
) -> Any:
    """Combined id per scope cell; -1 marks a cell no row value can match."""
    ids: list[int] = []
    for cell in scope._cell_objects:
        try:
            day = day_vals.index(cell.day)
            symbol = symbol_vals.index(cell.symbol)
            interval = interval_vals.index(cell.interval)
        except ValueError:
            ids.append(-1)
            continue
        ids.append(day * ns * ni + symbol * ni + interval)
    return pa.array(ids, type=pa.int64())


def _symbol_part(scope: ValidationScope, table: Any) -> tuple[list[Any], Any]:
    """Distinct symbol-part values and, per row, the slot they map to."""
    if not scope._symbol_scoped:
        width = table.num_rows
        return [None], pc.fill_null(pa.nulls(width, type=pa.int32()), 0)
    if scope._catalog:
        return _distinct(_column(table, "product"))
    # A nonempty subject overrides the symbol, mirroring snapshot_cell.
    subject = _column(table, "subject")
    chosen = pc.if_else(_truthy_text(subject), subject, _column(table, "symbol"))
    return _distinct(chosen)


def _column(table: Any, name: str) -> Any:
    if name in table.column_names:
        return table.column(name)
    return pa.nulls(table.num_rows)


def _truthy_text(column: Any) -> Any:
    if pa.types.is_null(column.type):
        return pc.is_valid(column)
    # Kleene AND: a null text with a valid false anchor stays false instead
    # of leaking nulls into the row choice.
    return pc.and_kleene(pc.is_valid(column), pc.not_equal(column, ""))


def _distinct(column: Any) -> tuple[list[Any], Any]:
    """Distinct values plus, per row, the slot it maps to.

    Null rows and values Arrow cannot match (NaN) collapse onto the explicit
    ``None`` slot so downstream ``take`` masks stay boolean and treat such
    rows as failing the row-wise rule.
    """
    if isinstance(column, pa.ChunkedArray):
        column = column.combine_chunks()
    if pa.types.is_null(column.type):
        return [None], pc.fill_null(pa.nulls(len(column), type=pa.int32()), 0)
    values_list = pc.unique(column).to_pylist()
    if None not in values_list:
        values_list.append(None)
    none_id = values_list.index(None)
    values = pa.array(values_list)
    indices = pc.index_in(column, value_set=values)
    indices = pc.if_else(
        pc.greater_equal(indices, pa.scalar(0, type=pa.int32())),
        indices,
        pa.scalar(none_id, type=pa.int32()),
    )
    return values_list, pc.fill_null(indices, none_id)


def _bar_mask(scope: ValidationScope, table: Any) -> Any:
    values, indices = _distinct(_column(table, "bar_timestamp"))
    info = [_bar_info(scope, value) for value in values]
    parsed_mask = pc.take(pa.array([item[3] for item in info], type=pa.bool_()), indices)
    if not scope.session_open:
        return pc.and_(parsed_mask, pa.scalar(False))
    if scope.events is None:
        raise RuntimeError("minute validation needs event stamps in the scope")
    days: dict[date, int] = {}
    for item in info:
        local_day = item[2]
        if item[3] and local_day is not None and local_day not in days:
            days[local_day] = len(days)
    openings = pa.array([_epoch(scope.opening(day)) for day in days] or [0], type=pa.int64())
    keys: list[int] = []
    for item in info:
        local_day = item[2]
        if item[3] and local_day is not None:
            keys.append(days.get(local_day, 0))
        else:
            keys.append(0)
    day_ids = pa.array(keys, type=pa.int32())
    epoch = pc.take(pa.array([item[1] for item in info], type=pa.int64()), indices)
    opening = pc.take(openings, pc.take(day_ids, indices))
    delta = pc.subtract(epoch, opening)
    step = pa.scalar((scope.minutes or 0) * 60 * 1_000_000, type=pa.int64())
    grid = pc.and_(
        pc.greater(delta, pa.scalar(0, type=pa.int64())),
        pc.equal(pc.remainder(delta, step), pa.scalar(0, type=pa.int64())),
    )
    event_epoch = pc.cast(scope.events, pa.int64())
    event_ok = pc.less_equal(epoch, event_epoch)
    return pc.and_(pc.and_(parsed_mask, grid), event_ok)


def _bar_info(scope: ValidationScope, value: Any) -> tuple[bool, int, date | None, bool]:
    if not value:
        return (False, 0, None, False)
    try:
        bar = datetime.fromisoformat(str(value))
    except ValueError:
        return (False, 0, None, False)
    if bar.utcoffset() is None:
        return (False, 0, None, False)
    return (True, _epoch(bar), bar.astimezone(scope.zone).date(), True)


def _bar_event(scope: ValidationScope, value: Any) -> Any:
    info = _bar_info(scope, value)
    if not info[3]:
        return None
    return datetime.fromisoformat(str(value)).astimezone(UTC)


def _known_mask(scope: ValidationScope, table: Any) -> Any:
    values, indices = _distinct(_column(table, "availability_basis"))
    assumed = pa.array([value == "assumed" for value in values], type=pa.bool_())
    unproven = pc.and_(pc.take(assumed, indices), pa.scalar(not scope.research, type=pa.bool_()))
    stamps, known_indices = _distinct(_column(table, "known_at"))
    aware = pa.array([_known_ok(value) for value in stamps], type=pa.bool_())
    valid = pc.and_(pc.invert(unproven), pc.take(aware, known_indices))
    if "research_convention" not in table.column_names:
        return valid
    tagged = pc.fill_null(pc.equal(table["research_convention"], "china-daily-18-v1"), False)
    checked = []
    for position in pc.indices_nonzero(tagged).to_pylist():
        row = table.slice(position, 1).to_pylist()[0]
        event = scope.events[position].as_py() if scope.events is not None else None
        try:
            checked.append(_historical_daily(scope.capability_id, row, event))
        except ValueError:
            checked.append(False)
    return pc.replace_with_mask(valid, tagged.combine_chunks(), pa.array(checked, type=pa.bool_()))


def _known_ok(value: Any) -> bool:
    if not value:
        return False
    try:
        parsed = datetime.fromisoformat(str(value))
    except ValueError:
        return False
    return parsed.utcoffset() is not None


def _provenance_mask(scope: ValidationScope, table: Any, index: Any) -> Any:
    in_scope = pc.greater(index, pa.scalar(-1, pa.int32()))
    safe = pc.if_else(in_scope, index, pa.scalar(0, pa.int32()))
    rid_row = pc.take(scope.rid_values(), safe)
    when_row = pc.take(scope.when_values(), safe)
    conflict: Any = None
    for key in _PROVENANCE_KEYS:
        column = _column(table, key)
        present = pc.is_valid(column)
        if key == "data_provider":
            mismatch = _constant_mismatch(column, scope.source)
        elif key == "source_revision" and pa.types.is_string(column.type):
            mismatch = pc.not_equal(column, rid_row)
        elif key == "source_revision":
            mismatch = _meta_mismatch(
                column,
                scope.distinct_rids(),
                _index_in(rid_row, scope.distinct_rid_values()),
            )
        else:
            mismatch = _meta_mismatch(
                column,
                scope.distinct_whens(),
                _index_in(when_row, scope.distinct_when_values()),
            )
        local = pc.and_(present, pc.fill_null(mismatch, False))
        conflict = local if conflict is None else pc.or_(conflict, local)
    return pc.invert(conflict)


def _constant_mismatch(column: Any, value: Any) -> Any:
    values, indices = _distinct(column)
    flags = pa.array([item != value for item in values], type=pa.bool_())
    return pc.take(flags, indices)


def _meta_mismatch(column: Any, meta_values: Sequence[Any], meta_ids: Any) -> Any:
    values, indices = _distinct(column)
    width = len(meta_values)
    flags = pa.array([item != meta for item in values for meta in meta_values], type=pa.bool_())
    cell = pc.add(
        pc.multiply(pc.cast(indices, pa.int64()), pa.scalar(width, type=pa.int64())),
        pc.cast(meta_ids, pa.int64()),
    )
    return pc.take(flags, cell)


def _epoch(moment: datetime) -> int:
    return (moment - _EPOCH) // timedelta(microseconds=1)
