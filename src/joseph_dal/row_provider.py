"""Row-provider specifications: providers deliver rows, DAL owns the layout.

A row provider references a capability whose schema DAL registers, declares the
fields it supplies and which of them carry point-in-time evidence, and hands DAL a
``fetch`` over coverage cells. It never publishes, digests or reads a revision.
"""

from __future__ import annotations

from collections.abc import Callable, Iterable, Iterator, Mapping
from dataclasses import dataclass, field, replace
from datetime import date, datetime
from math import isnan
from types import MappingProxyType
from typing import Any, Literal

from joseph_api import AuthDeclaration

from joseph_dal.capability_ids import MINUTE_CAPABILITY_IDS
from joseph_dal.coverage import CoverageCell
from joseph_dal.protocols import Transport

Row = dict[str, Any]
CellKey = Callable[[Row], CoverageCell]


@dataclass(frozen=True)
class RowFetchResult:
    """Rows and explicitly attested empty cells from the same acquisition."""

    rows: Iterable[Row]
    covered_empty: frozenset[CoverageCell] = frozenset()


FetchRows = Callable[[frozenset[CoverageCell]], Iterable[Row] | RowFetchResult]
HistoryMode = Literal["by_date", "snapshot_with_backfill", "snapshot_only"]


MISSING_KEY = "missing"
RESERVED_ROW_KEYS = frozenset(
    {"symbol", "day", "timestamp", "known_at", MISSING_KEY, "_dal_metadata", "_dal_missing"}
)
# Capabilities DAL registered before the review gate existed; every other id needs a review.
ESTABLISHED_CAPABILITIES = frozenset({"spot-bar", "customized-data"})


class RowProviderError(ValueError):
    """A row-provider specification or its capability schema reference is invalid."""


def _clocked_fields(row: Row, stamp: datetime, fields: Iterable[str]) -> Row:
    """Require each present field to be available no later than its emitted event."""
    if not isinstance(stamp, datetime) or stamp.utcoffset() is None:
        raise ValueError("event needs a timezone-aware timestamp")

    def clock(value: Any) -> datetime:
        if isinstance(value, str):
            value = datetime.fromisoformat(value)
        if not isinstance(value, datetime) or value.utcoffset() is None:
            raise ValueError("field lacks an explicit timezone-aware clock")
        return value

    if row.get("known_at") is not None and clock(row["known_at"]) > stamp:
        raise ValueError("row unavailable at event time")
    availability = row.get("availability", {})
    field_clocks = row.get("field_known_at", {})
    if not isinstance(availability, Mapping) or not isinstance(field_clocks, Mapping):
        raise TypeError("invalid field clocks")
    effective = dict(availability)
    for name in fields:
        if name not in row or row[name] is None:
            continue
        if (
            name in availability
            and name in field_clocks
            and clock(availability[name]) != clock(field_clocks[name])
        ):
            raise ValueError("contradictory field clocks")
        if name in availability:
            value = availability[name]
        elif name in field_clocks:
            value = field_clocks[name]
        else:
            value = row.get("known_at")
        if clock(value) > stamp:
            raise ValueError("field unavailable at event time")
        effective[name] = value
    return {**row, "availability": effective}


class SchemaReaderMissing(RowProviderError):
    """An admitted previous schema has no registered compatible reader."""


class SchemaVersionRefused(RowProviderError):
    """A revision's schema version is outside its capability's N / N-1 acceptance window."""

    def __init__(self, capability_id: str, found: str, current: str, previous: str | None):
        window = repr(current) if previous is None else f"{current!r} or {previous!r}"
        super().__init__(
            f"capability {capability_id!r} schema version {found!r} is outside the "
            f"acceptance window ({window})"
        )
        self.capability_id, self.found = capability_id, found


class ViewRoutedToProjection(RowProviderError):
    """A view-only need was proposed as a new data capability; it must be a projection."""

    def __init__(self, capability_id: str, projected_from: tuple[str, ...]) -> None:
        upstream = list(projected_from) or "its upstream capabilities"
        super().__init__(
            f"capability {capability_id!r} is a view-only need and is not registered as a data "
            f"capability; route it to a projection with projected_from naming {upstream}"
        )
        self.capability_id, self.projected_from = capability_id, projected_from


def _check_names(values: tuple[str, ...], *, owner: str, label: str) -> None:
    if not values:
        raise RowProviderError(f"{owner} requires a non-empty {label}")
    if any(not isinstance(name, str) or not name.strip() for name in values):
        raise RowProviderError(f"{owner} has a blank {label} entry")
    if len(set(values)) != len(values):
        raise RowProviderError(f"{owner} has duplicate {label} entries")


@dataclass(frozen=True)
class SchemaBump:
    """The record of one version bump: the version it replaces and the fields it changed."""

    previous_version: str
    changed_fields: tuple[str, ...]


@dataclass(frozen=True)
class CapabilitySchema:
    """DAL's single row schema for one capability id.

    ``bump`` records the version this one replaced and the fields that changed; the
    previous version stays admissible (N / N-1) and older versions are refused.
    """

    capability_id: str
    schema_version: str
    fields: tuple[str, ...]
    pit_fields: tuple[str, ...] = ()
    bump: SchemaBump | None = None
    conditional_fields: tuple[str, ...] = ()
    optional_pit_fields: tuple[str, ...] = ()

    def __post_init__(self) -> None:
        if not self.capability_id.strip() or not self.schema_version.strip():
            raise RowProviderError("capability schema requires an id and a schema version")
        _check_names(self.fields, owner=self.capability_id, label="fields")
        unknown_conditional = set(self.conditional_fields) - set(self.fields)
        if unknown_conditional:
            raise RowProviderError(
                f"conditional fields outside schema: {sorted(unknown_conditional)}"
            )
        if self.conditional_fields:
            _check_names(
                self.conditional_fields, owner=self.capability_id, label="conditional fields"
            )
        if set(self.optional_pit_fields) - set(self.fields) or set(self.optional_pit_fields) & set(
            self.pit_fields
        ):
            raise RowProviderError("optional point-in-time fields must be distinct schema fields")
        if self.optional_pit_fields:
            _check_names(
                self.optional_pit_fields, owner=self.capability_id, label="optional_pit_fields"
            )
        unknown = set(self.pit_fields) - set(self.fields)
        if unknown:
            raise RowProviderError(
                f"capability {self.capability_id!r} point-in-time fields outside schema: "
                f"{sorted(unknown)}"
            )
        if self.bump is not None:
            owner = f"capability {self.capability_id!r} bump"
            if self.bump.previous_version in ("", self.schema_version):
                raise RowProviderError(f"{owner} must name a distinct previous version")
            _check_names(self.bump.changed_fields, owner=owner, label="changed fields")

    @property
    def previous_version(self) -> str | None:
        return None if self.bump is None else self.bump.previous_version


FactOrView = Literal["fact", "view"]


@dataclass(frozen=True)
class CapabilityReview:
    """The recorded review a new capability id or field passes before it exists.

    ``projected_from`` names the existing capabilities the need can be projected from
    (empty when it cannot), ``kind`` says whether it is a new fact or a view over existing
    facts, and ``field_pit`` gives each field's point-in-time semantics: its ``known_at``
    or availability rule. A view, or anything projectable, is routed to a projection.
    """

    capability_id: str
    projected_from: tuple[str, ...]
    kind: FactOrView
    field_pit: Mapping[str, str]

    def __post_init__(self) -> None:
        object.__setattr__(self, "field_pit", MappingProxyType(dict(self.field_pit)))
        if self.kind not in ("fact", "view"):
            raise RowProviderError(
                f"review of {self.capability_id!r} must record kind 'fact' or 'view'"
            )
        if any(not isinstance(name, str) or not name.strip() for name in self.projected_from):
            raise RowProviderError(f"review of {self.capability_id!r} has a blank projected_from")

    def check(self, schema: CapabilitySchema, fields: Iterable[str]) -> None:
        """Accept ``fields`` of ``schema`` or refuse naming the first unreviewed one."""
        owner = f"review of capability {schema.capability_id!r}"
        if self.capability_id != schema.capability_id:
            raise RowProviderError(f"{owner} is recorded for {self.capability_id!r}")
        if self.kind == "view" or self.projected_from:
            raise ViewRoutedToProjection(schema.capability_id, self.projected_from)
        outside = set(self.field_pit) - set(schema.fields)
        if outside:
            raise RowProviderError(f"{owner} names fields outside the schema: {sorted(outside)}")
        for name in fields:
            rule = self.field_pit.get(name)
            if not isinstance(rule, str) or not rule.strip():
                raise RowProviderError(
                    f"{owner} rejects field {name!r}: it has no known_at or availability rule"
                )


@dataclass(frozen=True)
class SchemaAdmission:
    """Provenance of an admitted schema version or projection."""

    capability_id: str
    schema_version: str | None
    current: bool
    changed_fields: tuple[str, ...] = ()
    projected_from: tuple[str, ...] = ()


@dataclass(frozen=True)
class RowProviderSpec:
    """What a provider declares; DAL derives admission, packaging and reading from it."""

    provider_id: str
    capability_id: str
    fields: tuple[str, ...]
    pit_fields: tuple[str, ...]
    cell_key: CellKey
    fetch: FetchRows
    cache_default: bool = True
    history_mode: HistoryMode = "by_date"
    derived_from: tuple[str, ...] = ()
    projected_from: tuple[str, ...] = ()
    source_identity: str | None = None
    auth_source: Callable[[], Mapping[str, Any]] | None = None
    transports: tuple[Transport, ...] = ("live", "file")
    supported_intervals: tuple[int, ...] = ()

    @property
    def source(self) -> str:
        """Revision source identity: the provider id unless the provider pins more into it.

        Revisions are reused only under an equal source, so a provider whose rows depend on
        configuration (for example an instrument mapping) folds that into ``source_identity``.
        """
        return self.source_identity or self.provider_id


@dataclass(frozen=True)
class RowProviderFactory:
    """Provider-owned factory for a single source and capability."""

    provider_id: str
    capability_id: str
    create: Callable[..., RowProviderSpec]
    rejected_environment_names: tuple[str, ...] = ()
    credential_declaration: AuthDeclaration | None = None


@dataclass
class SchemaRegistry:
    """One row schema per capability id; a second registration for an id is refused."""

    _schemas: dict[str, CapabilitySchema] = field(default_factory=dict)

    def register(
        self, schema: CapabilitySchema, *, review: CapabilityReview | None = None
    ) -> CapabilitySchema:
        """Register a capability's first schema; a new capability id needs an accepted review."""
        existing = self._schemas.get(schema.capability_id)
        if existing is not None:
            raise RowProviderError(
                f"capability {schema.capability_id!r} already has a DAL schema "
                f"({existing.schema_version}); a provider may not declare another"
            )
        if review is not None:
            review.check(schema, schema.fields)
        elif schema.capability_id not in ESTABLISHED_CAPABILITIES or schema.conditional_fields:
            raise RowProviderError(
                f"capability {schema.capability_id!r} requires an accepted review record "
                "(projected_from, fact or view, per-field point-in-time semantics)"
            )
        self._schemas[schema.capability_id] = schema
        return schema

    def bump(self, schema: CapabilitySchema, *, review: CapabilityReview) -> CapabilitySchema:
        """Replace a capability's schema with the next version; its fields must be reviewed."""
        existing = self.for_capability(schema.capability_id)
        owner = f"capability {schema.capability_id!r} bump"
        if schema.bump is None or schema.bump.previous_version != existing.schema_version:
            raise RowProviderError(
                f"{owner} must record the previous version {existing.schema_version!r}"
            )
        changed = set(schema.bump.changed_fields)
        unknown = changed - set(schema.fields) - set(existing.fields)
        if unknown:
            raise RowProviderError(
                f"{owner} names changed fields in neither version: {sorted(unknown)}"
            )
        unrecorded = (set(schema.fields) ^ set(existing.fields)) - changed
        if unrecorded:
            raise RowProviderError(f"{owner} does not record changed fields {sorted(unrecorded)}")
        review.check(
            schema,
            [
                name
                for name in schema.fields
                if name in changed or name in schema.conditional_fields
            ],
        )
        self._schemas[schema.capability_id] = schema
        return schema

    def admit_version(self, capability_id: str, schema_version: str) -> SchemaAdmission:
        """Admit the current or the previous version of a capability; refuse any other."""
        schema = self.for_capability(capability_id)
        if schema_version == schema.schema_version:
            return SchemaAdmission(capability_id, schema_version, True)
        if schema.bump is not None and schema_version == schema.bump.previous_version:
            return SchemaAdmission(capability_id, schema_version, False, schema.bump.changed_fields)
        raise SchemaVersionRefused(
            capability_id, schema_version, schema.schema_version, schema.previous_version
        )

    def admit_projection(
        self,
        capability_id: str,
        projected_from: tuple[str, ...],
        *,
        schema_version: str | None = None,
    ) -> SchemaAdmission:
        """Admit a projection provider or revision; its provenance names the upstream.

        A projection into a registered data capability (a derived or bridged revision)
        is also held to that capability's acceptance window; a view needs no data schema.
        """
        if not projected_from or any(
            not isinstance(name, str) or not name.strip() for name in projected_from
        ):
            raise RowProviderError(
                f"projection {capability_id!r} requires projected_from naming its upstream"
            )
        if capability_id in self._schemas:
            version = self.for_capability(capability_id).schema_version
            admitted = self.admit_version(capability_id, schema_version or version)
            return replace(admitted, projected_from=tuple(projected_from))
        return SchemaAdmission(capability_id, None, False, projected_from=tuple(projected_from))

    def for_capability(self, capability_id: str) -> CapabilitySchema:
        try:
            return self._schemas[capability_id]
        except KeyError:
            raise RowProviderError(f"capability {capability_id!r} has no DAL schema") from None

    def schemas(self) -> tuple[CapabilitySchema, ...]:
        """Return registered schemas in capability order."""
        return tuple(self._schemas[key] for key in sorted(self._schemas))

    def __contains__(self, capability_id: str) -> bool:
        return capability_id in self._schemas

    def validate(self, spec: RowProviderSpec) -> RowProviderSpec:
        owner = f"row provider {spec.provider_id!r}"
        if (
            not isinstance(spec.supported_intervals, tuple)
            or any(type(value) is not int or value <= 0 for value in spec.supported_intervals)
            or len(set(spec.supported_intervals)) != len(spec.supported_intervals)
        ):
            raise RowProviderError(f"{owner} has invalid supported intervals")
        if spec.capability_id in MINUTE_CAPABILITY_IDS:
            if not spec.supported_intervals:
                raise RowProviderError(f"{owner} requires supported intervals")
        elif spec.supported_intervals:
            raise RowProviderError(f"{owner} declares intervals for a non-minute capability")
        if not isinstance(spec.provider_id, str) or not spec.provider_id.strip():
            raise RowProviderError("row provider requires a non-empty provider_id")
        schema = self.for_capability(spec.capability_id)
        _check_names(spec.fields, owner=owner, label="fields")
        reserved = RESERVED_ROW_KEYS & set(spec.fields)
        if reserved:
            raise RowProviderError(
                f"{owner} declares reserved row key names as fields: {sorted(reserved)}"
            )
        if spec.capability_id == "corporate-action":
            required = {"event_id", "event_type", "publication_date"}
            if not required <= set(spec.fields):
                raise RowProviderError(
                    f"{owner} requires corporate-action fields {sorted(required)}"
                )
        undeclared = set(spec.fields) - set(schema.fields)
        if undeclared:
            raise RowProviderError(
                f"{owner} declares fields outside capability {spec.capability_id!r}: "
                f"{sorted(undeclared)}"
            )
        if spec.capability_id == "corporate-action":
            required_pit = set(spec.fields) & set(schema.pit_fields)
            if not required_pit <= set(spec.pit_fields):
                raise RowProviderError(
                    f"{owner} must declare corporate-action point-in-time fields {sorted(required_pit)}"
                )
        if spec.pit_fields:
            _check_names(spec.pit_fields, owner=owner, label="pit_fields")
        outside = set(spec.pit_fields) - set(spec.fields)
        if outside:
            raise RowProviderError(f"{owner} point-in-time fields not supplied: {sorted(outside)}")
        unsupported = (
            set(spec.pit_fields) - set(schema.pit_fields) - set(schema.optional_pit_fields)
        )
        if unsupported:
            raise RowProviderError(
                f"{owner} point-in-time fields the capability schema does not define: "
                f"{sorted(unsupported)}"
            )
        if not callable(spec.cell_key):
            raise RowProviderError(f"{owner} requires a callable cell_key")
        if not callable(spec.fetch):
            raise RowProviderError(f"{owner} requires a callable fetch")
        if spec.auth_source is not None and not callable(spec.auth_source):
            raise RowProviderError(f"{owner} auth_source must be a callable")
        if type(spec.cache_default) is not bool:
            raise RowProviderError(f"{owner} cache_default must be a bool")
        if spec.history_mode not in ("by_date", "snapshot_with_backfill", "snapshot_only"):
            raise RowProviderError(f"{owner} has an invalid history_mode")
        if spec.projected_from:
            self.admit_projection(spec.capability_id, spec.projected_from)
        return spec


def check_missing(
    spec: RowProviderSpec, cell: CoverageCell, row: Row, *, conditional_fields: tuple[str, ...] = ()
) -> tuple[str, ...]:
    """Return the row's missing diagnostic; refuse an absent field the diagnostic does not name.

    A field is absent when its key is missing or its value is ``None``.
    """
    row = normalize_row(spec, row)
    owner = f"row provider {spec.provider_id!r} row for {cell}"
    if spec.capability_id == "corporate-action":
        for name in ("event_id", "event_type"):
            if not isinstance(row.get(name), str) or not row[name].strip():
                raise RowProviderError(f"{owner} requires a nonempty {name}")
        try:
            publication = row.get("publication_date")
            publication = (
                date.fromisoformat(publication) if isinstance(publication, str) else publication
            )
            if type(publication) is not date or publication != cell.day:
                raise ValueError
            clocks = []
            for name in ("timestamp", "known_at"):
                value = row.get(name)
                stamp = datetime.fromisoformat(value) if isinstance(value, str) else value
                if not isinstance(stamp, datetime) or stamp.utcoffset() is None:
                    raise ValueError
                clocks.append(stamp)
            if clocks[0] != clocks[1] or clocks[1].date() < publication:
                raise ValueError
            for name in ("record_date", "ex_date", "payment_date"):
                value = row.get(name)
                if value is not None:
                    parsed = date.fromisoformat(value) if isinstance(value, str) else value
                    if type(parsed) is not date:
                        raise ValueError
        except (TypeError, ValueError):
            raise RowProviderError(
                f"{owner} requires publication_date matching the cell and explicit equal timezone-aware timestamp and known_at"
            ) from None
    if spec.capability_id == "future-bar" and "amount" in spec.fields:
        from joseph_dal.schemas import (
            AMOUNT_ESTIMATOR_ID,
            AMOUNT_ESTIMATOR_INPUTS,
            AMOUNT_ESTIMATOR_VERSION,
        )

        amount = row.get("amount")
        absent_amount = amount is None or (isinstance(amount, float) and isnan(amount))
        basis = row.get("amount_basis")
        if not absent_amount:
            if basis not in ("vendor_reported", "estimated"):
                raise RowProviderError(f"{owner} amount requires amount_basis")
            if basis == "estimated" and (
                row.get("amount_estimator") != AMOUNT_ESTIMATOR_ID
                or row.get("amount_estimator_version") != AMOUNT_ESTIMATOR_VERSION
                or row.get("amount_derived_from")
                not in (list(AMOUNT_ESTIMATOR_INPUTS), AMOUNT_ESTIMATOR_INPUTS)
                or row.get("amount_exact") is not False
            ):
                raise RowProviderError(f"{owner} estimated amount requires estimator metadata")
        elif basis is not None:
            raise RowProviderError(f"{owner} missing amount cannot have an amount_basis")
        if basis != "estimated" and any(
            row.get(name) is not None
            for name in (
                "amount_derived_from",
                "amount_estimator",
                "amount_estimator_version",
                "amount_exact",
            )
        ):
            raise RowProviderError(f"{owner} non-estimated amount has stale estimator metadata")
    raw = row.get(MISSING_KEY, ())
    if not isinstance(raw, (list, tuple)) or any(not isinstance(n, str) for n in raw):
        raise RowProviderError(f"{owner} missing diagnostic must be a list of field names")
    named = tuple(dict.fromkeys(raw))
    undeclared = set(named) - set(spec.fields)
    if undeclared:
        raise RowProviderError(
            f"{owner} missing diagnostic names an undeclared field: {sorted(undeclared)}"
        )
    present = [name for name in named if row.get(name) is not None]
    if present:
        raise RowProviderError(
            f"{owner} missing diagnostic names a field that carries a value: {present}"
        )
    silent = [
        name
        for name in spec.fields
        if row.get(name) is None
        and name not in named
        and not (
            spec.capability_id == "future-bar"
            and name
            in {
                "amount_basis",
                "amount_derived_from",
                "amount_estimator",
                "amount_estimator_version",
                "amount_exact",
            }
            and name in conditional_fields
            and name in row
        )
    ]
    if silent:
        raise RowProviderError(f"{owner} has absent fields without a missing diagnostic: {silent}")
    return tuple(sorted(named))


def normalize_row(spec: RowProviderSpec, row: Row) -> Row:
    """Normalize contract-day NaN amount before either storage or memory admission."""
    amount = row.get("amount")
    if spec.capability_id == "future-bar" and isinstance(amount, float) and isnan(amount):
        return {**row, "amount": None}
    return row


def iter_cells(spec: RowProviderSpec, rows: Iterable[Row]) -> Iterator[tuple[CoverageCell, Row]]:
    """Pair each row with its declared cell, refusing rows outside the capability."""
    for row in rows:
        row = normalize_row(spec, row)
        cell = spec.cell_key(row)
        if not isinstance(cell, CoverageCell) or cell.capability_id != spec.capability_id:
            raise RowProviderError(
                f"row provider {spec.provider_id!r} produced a cell outside {spec.capability_id!r}"
            )
        yield cell, row
