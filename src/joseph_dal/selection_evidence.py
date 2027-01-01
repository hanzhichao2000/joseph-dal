"""Pinned original facts admitted solely for one futures selection context."""

from __future__ import annotations

import hashlib
import json
import math
from dataclasses import dataclass
from datetime import date, datetime, time, timedelta
from pathlib import Path
from typing import Any
from zoneinfo import ZoneInfo

from joseph_api import RevisionRecord

from joseph_dal.coverage import Coverage, CoverageCell
from joseph_dal.daily_selection import daily_catalog
from joseph_dal.preflight import PreflightResult
from joseph_dal.streaming import _decode_scoped
from joseph_dal.universe_filter import revision_identity
from joseph_dal.verify import AdmittedRevision, _object, admit_revision

_FIELDS = frozenset({"close", "volume", "open_interest"})
_SCHEMA = "selection-original-1"
_DEFINITIONS = {
    "close": "session-close",
    "volume": "session-volume",
    "open_interest": "session-open-interest",
}


@dataclass(frozen=True)
class SelectionEvidencePolicy:
    """Explicit source authorization and field meanings for a pinned original."""

    source: str
    source_version: str
    units: tuple[tuple[str, str], ...]
    timezone: str
    calendar_source: str
    clock: str = "research-18"
    version: str = "1"

    def __post_init__(self) -> None:
        if (
            self.version != "1"
            or self.clock not in {"research-18", "actual"}
            or not isinstance(self.source, str)
            or not self.source
            or not isinstance(self.source_version, str)
            or not self.source_version
            or not isinstance(self.timezone, str)
            or not self.timezone
            or not isinstance(self.calendar_source, str)
            or not self.calendar_source
            or len(self.units) != len(_FIELDS)
            or {key for key, value in self.units if isinstance(value, str) and value} != _FIELDS
        ):
            raise ValueError("unsupported selection evidence policy")

    def identity(self) -> str:
        content = json.dumps(
            [
                self.version,
                self.source,
                self.source_version,
                sorted(self.units),
                self.timezone,
                self.calendar_source,
                self.clock,
            ],
            separators=(",", ":"),
        ).encode()
        return "selection-policy:" + hashlib.sha256(content).hexdigest()


def _clock(value: Any) -> datetime:
    try:
        result = datetime.fromisoformat(value)
    except (ValueError, TypeError) as exc:
        raise ValueError("missing or invalid evidence clock") from exc
    if result.utcoffset() is None:
        raise ValueError("missing or invalid evidence clock")
    return result


def _previous_session(
    calendar: PreflightResult, previous: date, day: date, cutoff: datetime, source: str
) -> tuple[str, ...]:
    if not isinstance(calendar, PreflightResult) or (day - previous).days > 366:
        raise ValueError("invalid calendar evidence")
    if calendar.manifest and (
        calendar.manifest.get("status") != "success"
        or calendar.manifest.get("capability_id") != "trading-calendar"
    ):
        raise ValueError("invalid calendar preflight manifest")
    cells = frozenset(
        CoverageCell("trading-calendar", previous + timedelta(days=n), None)
        for n in range((day - previous).days + 1)
    )
    seen: dict[CoverageCell, bool] = {}
    identities = set()
    for scoped in calendar.revisions:
        revision = scoped.revision
        if not isinstance(revision, AdmittedRevision):
            raise TypeError("invalid calendar revision")
        record = revision.record
        coverage = scoped.provider.coverage(revision)
        if (
            not isinstance(coverage, Coverage)
            or record.capability_id != "trading-calendar"
            or record.schema_version != "1"
            or record.source != source
            or coverage.source != source
            or coverage.schema_version != "1"
            or not coverage.supported
        ):
            raise ValueError("calendar source or schema mismatch")
        scope = cells & scoped.scope & coverage.cells
        if not scope:
            continue
        identities.add(revision_identity(record))
        for cell, timestamp, row in _decode_scoped(
            scoped.provider, revision, "trading-calendar", scope
        ):
            if cell not in scope:
                continue
            if cell.day is None or cell in seen or not isinstance(row, dict):
                raise ValueError("invalid calendar rows")
            known = row.get("known_at")
            clocks = row.get("field_known_at")
            availability = row.get("availability")
            if (
                row.get("day") not in (cell.day, cell.day.isoformat())
                or type(row.get("is_trading")) is not bool
                or not isinstance(timestamp, datetime)
                or timestamp.utcoffset() is None
                or timestamp > cutoff
                or not isinstance(known, datetime)
                or known.utcoffset() is None
                or known > cutoff
                or not isinstance(clocks, dict)
                or not isinstance(clocks.get("is_trading"), datetime)
                or clocks["is_trading"].utcoffset() is None
                or clocks["is_trading"] > cutoff
                or (
                    availability is not None
                    and (
                        not isinstance(availability, dict)
                        or availability.get("is_trading") != clocks["is_trading"]
                    )
                )
            ):
                raise ValueError("invalid or late calendar evidence")
            seen[cell] = row["is_trading"]
    if cells != seen.keys() or cells.intersection(calendar.gaps):
        raise ValueError("incomplete calendar evidence")
    if (
        not seen[CoverageCell("trading-calendar", previous, None)]
        or not seen[CoverageCell("trading-calendar", day, None)]
        or any(seen[cell] for cell in cells if cell.day not in (previous, day))
    ):
        raise ValueError("not the immediately preceding session")
    return tuple(sorted(identities))


@dataclass(frozen=True, init=False)
class SelectionEvidence:
    """A sealed request binding, not a full daily bar or a capability publication."""

    _root: Path
    _receipt: str
    _pin: RevisionRecord
    _catalog: PreflightResult
    _calendar: PreflightResult
    _context: tuple[Any, ...]
    _policy: SelectionEvidencePolicy
    _identities: tuple[str, ...]
    _cells: frozenset[CoverageCell]

    def __init__(
        self,
        root: Path,
        receipt: str,
        pin: RevisionRecord,
        catalog: PreflightResult,
        calendar: PreflightResult,
        day: date,
        previous_day: date,
        cutoff: datetime,
        selector: str,
        instance: str,
        config: dict[str, Any],
        policy: SelectionEvidencePolicy,
    ) -> None:
        if type(policy) is not SelectionEvidencePolicy:
            raise TypeError("explicit selection evidence policy required")
        object.__setattr__(self, "_root", root)
        object.__setattr__(self, "_receipt", receipt)
        object.__setattr__(self, "_pin", pin.model_copy(deep=True))
        object.__setattr__(self, "_catalog", catalog)
        object.__setattr__(self, "_calendar", calendar)
        object.__setattr__(
            self,
            "_context",
            (day, previous_day, cutoff, selector, instance, tuple(sorted(config.items()))),
        )
        object.__setattr__(self, "_policy", policy)
        _, identities, cells = self._read()  # Fail before returning an admitted object.
        object.__setattr__(self, "_identities", identities)
        object.__setattr__(self, "_cells", cells)

    def _read(self) -> tuple[list[dict[str, Any]], tuple[str, ...], frozenset[CoverageCell]]:
        # Import here to keep the normal Universe module independent of the evidence parser.
        from joseph_dal._selection import parse_selector
        from joseph_dal.futures_universe import (
            FuturesUniverseFilter,
            _required_fields,
            _valid_config,
        )

        day, previous_day, cutoff, selector, instance, config_items = self._context
        config = dict(config_items)
        if (
            type(day) is not date
            or type(previous_day) is not date
            or previous_day >= day
            or not isinstance(cutoff, datetime)
            or cutoff.utcoffset() is None
            or not isinstance(instance, str)
            or not instance
            or not _valid_config(config)
        ):
            raise ValueError("invalid selection context")
        product, marker, _ = parse_selector(selector)
        required = _required_fields(marker, config)
        if not required:
            raise ValueError("selection evidence has no required fields")
        catalog_cell = CoverageCell("future-contract-catalog", previous_day, product)
        _, catalog_ids = daily_catalog(self._catalog, catalog_cell, cutoff)
        calendar_ids = _previous_session(
            self._calendar, previous_day, day, cutoff, self._policy.calendar_source
        )
        demand = FuturesUniverseFilter().observation_demand(
            day, previous_day, self._catalog, cutoff, selector, config=config
        )
        if (
            self._pin.capability_id != "future-bar"
            or self._pin.schema_version != _SCHEMA
            or self._pin.source != self._policy.source
            or len(self._pin.files) != 1
            or self._pin.files[0].path != "original.json"
        ):
            raise ValueError("selection evidence source or schema mismatch")
        revision = admit_revision(self._root, self._receipt, self._pin)
        if revision.record != self._pin:
            raise ValueError("revision receipt differs from expected record")
        if revision.record.window is not None and not (
            revision.record.window.start <= previous_day <= revision.record.window.end
        ):
            raise ValueError("original evidence window does not cover session")
        try:
            raw = json.loads(revision.read_bytes("original.json"), object_pairs_hook=_object)
            if not isinstance(raw, dict) or set(raw) != {
                "schema",
                "source",
                "source_version",
                "product",
                "day",
                "timezone",
                "ordinary",
                "event_at",
                "viewpoint",
                "observed_at",
                "actual_known_at",
                "units",
                "definitions",
                "rows",
            }:
                raise ValueError("invalid original evidence structure")
            if (
                raw["schema"] != _SCHEMA
                or raw["source"] != self._policy.source
                or raw["source_version"] != self._policy.source_version
                or raw["product"] != product
                or raw["day"] != previous_day.isoformat()
                or raw["ordinary"] is not True
                or raw["units"] != dict(self._policy.units)
                or raw["definitions"] != _DEFINITIONS
                or raw["timezone"] != self._policy.timezone
            ):
                raise ValueError("original evidence identity or units mismatch")
            zone = ZoneInfo(raw["timezone"])
            event = _clock(raw["event_at"])
            viewpoint = _clock(raw["viewpoint"])
            observed = _clock(raw["observed_at"])
            actual = None if raw["actual_known_at"] is None else _clock(raw["actual_known_at"])
            if (
                event > viewpoint
                or viewpoint > observed
                or (actual is not None and (actual < event or actual > observed))
            ):
                raise ValueError("inconsistent original clocks")
            if self._policy.clock == "research-18":
                if viewpoint.astimezone(zone) != datetime.combine(previous_day, time(18), zone):
                    raise ValueError("invalid research viewpoint")
                if actual is not None and actual > cutoff:
                    raise ValueError("known actual arrival after cutoff")
                visible = viewpoint
            else:
                if viewpoint > cutoff:
                    raise ValueError("viewpoint after cutoff")
                visible = _clock(raw["actual_known_at"])
            if event > visible or visible > cutoff or observed < event:
                raise ValueError("original event or viewpoint after cutoff")
            if not isinstance(raw["rows"], list):
                raise TypeError("invalid original rows")
            rows = []
            seen = set()
            for row in raw["rows"]:
                if not isinstance(row, dict) or set(row) != {"symbol", "fields"}:
                    raise ValueError("invalid original row")
                symbol, fields = row["symbol"], row["fields"]
                cell = CoverageCell("future-bar", previous_day, symbol)
                if cell not in demand.items or cell in seen:
                    raise ValueError("unexpected or duplicate candidate")
                seen.add(cell)
                if not isinstance(fields, dict) or set(fields) - _FIELDS:
                    raise ValueError("invalid original fields")
                output: dict[str, Any] = {"symbol": symbol}
                for field in required:
                    fact = fields.get(field)
                    if not isinstance(fact, dict) or set(fact) != {
                        "value",
                        "availability",
                        "known_at",
                    }:
                        raise ValueError("missing required " + field)
                    available, known = _clock(fact["availability"]), _clock(fact["known_at"])
                    if available != known:
                        raise ValueError("conflicting field clocks: " + field)
                    if known > cutoff or known > observed or known < event or known < visible:
                        raise ValueError("field outside permitted clock: " + field)
                    value = fact["value"]
                    if (
                        type(value) not in (int, float)
                        or (isinstance(value, float) and not math.isfinite(value))
                        or value < 0
                        or (field == "close" and value == 0)
                    ):
                        raise ValueError("invalid " + field)
                    output[field] = {"value": value, "known_at": known}
                rows.append(output)
            if seen != demand.items:
                raise ValueError("missing candidate evidence")
        except (KeyError, TypeError, UnicodeDecodeError, json.JSONDecodeError) as exc:
            raise ValueError("invalid original evidence") from exc
        identity = revision_identity(revision.record)
        visible_bytes = json.dumps(
            sorted(rows, key=lambda row: row["symbol"]),
            default=lambda value: value.isoformat(),
            sort_keys=True,
            separators=(",", ":"),
        ).encode()
        visible_identity = "selection-facts:" + hashlib.sha256(visible_bytes).hexdigest()
        return (
            rows,
            (identity, self._policy.identity(), visible_identity, *calendar_ids, *catalog_ids),
            frozenset(seen),
        )

    def observations(
        self,
        cells: frozenset[CoverageCell],
        catalog_identities: tuple[str, ...],
        *,
        context: tuple[Any, ...],
    ) -> tuple[list[dict[str, Any]], tuple[str, ...]]:
        if context != self._context:
            raise ValueError("selection evidence context mismatch")
        rows, identities, admitted = self._read()
        if (
            identities != self._identities
            or admitted != self._cells
            or cells != admitted
            or identities[-len(catalog_identities) :] != catalog_identities
        ):
            raise ValueError("selection evidence catalog mismatch")
        return rows, identities[1 : -len(catalog_identities)]


def admit_selection_evidence(
    root: Path,
    receipt: str,
    pin: RevisionRecord,
    *,
    catalog: PreflightResult,
    calendar: PreflightResult,
    day: date,
    previous_day: date,
    cutoff: datetime,
    selector: str,
    instance: str,
    config: dict[str, Any],
    policy: SelectionEvidencePolicy,
) -> SelectionEvidence:
    """Verify a pinned original and bind it to exactly one selection request."""
    if type(policy) is not SelectionEvidencePolicy:
        raise TypeError("explicit selection evidence policy required")
    return SelectionEvidence(
        root,
        receipt,
        pin,
        catalog,
        calendar,
        day,
        previous_day,
        cutoff,
        selector,
        instance,
        config,
        policy,
    )
