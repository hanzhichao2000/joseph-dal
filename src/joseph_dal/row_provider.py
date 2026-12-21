"""Row-provider specifications: providers deliver rows, DAL owns the layout.

A row provider references a capability whose schema DAL registers, declares the
fields it supplies and which of them carry point-in-time evidence, and hands DAL a
``fetch`` over coverage cells. It never publishes, digests or reads a revision.
"""

from __future__ import annotations

from collections.abc import Callable, Iterable, Iterator, Mapping
from dataclasses import dataclass, field
from typing import Any, Literal

from joseph_dal.coverage import CoverageCell

Row = dict[str, Any]
CellKey = Callable[[Row], CoverageCell]
FetchRows = Callable[[frozenset[CoverageCell]], Iterable[Row]]
HistoryMode = Literal["by_date", "snapshot_with_backfill", "snapshot_only"]


RESERVED_ROW_KEYS = frozenset({"symbol", "day", "timestamp", "known_at"})


class RowProviderError(ValueError):
    """A row-provider specification or its capability schema reference is invalid."""


def _check_names(values: tuple[str, ...], *, owner: str, label: str) -> None:
    if not values:
        raise RowProviderError(f"{owner} requires a non-empty {label}")
    if any(not isinstance(name, str) or not name.strip() for name in values):
        raise RowProviderError(f"{owner} has a blank {label} entry")
    if len(set(values)) != len(values):
        raise RowProviderError(f"{owner} has duplicate {label} entries")


@dataclass(frozen=True)
class CapabilitySchema:
    """DAL's single row schema for one capability id."""

    capability_id: str
    schema_version: str
    fields: tuple[str, ...]
    pit_fields: tuple[str, ...] = ()

    def __post_init__(self) -> None:
        if not self.capability_id.strip() or not self.schema_version.strip():
            raise RowProviderError("capability schema requires an id and a schema version")
        _check_names(self.fields, owner=self.capability_id, label="fields")
        unknown = set(self.pit_fields) - set(self.fields)
        if unknown:
            raise RowProviderError(
                f"capability {self.capability_id!r} point-in-time fields outside schema: "
                f"{sorted(unknown)}"
            )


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
    source_identity: str | None = None
    auth_source: Callable[[], Mapping[str, Any]] | None = None

    @property
    def source(self) -> str:
        """Revision source identity: the provider id unless the provider pins more into it.

        Revisions are reused only under an equal source, so a provider whose rows depend on
        configuration (for example an instrument mapping) folds that into ``source_identity``.
        """
        return self.source_identity or self.provider_id


@dataclass
class SchemaRegistry:
    """One row schema per capability id; a second registration for an id is refused."""

    _schemas: dict[str, CapabilitySchema] = field(default_factory=dict)

    def register(self, schema: CapabilitySchema) -> CapabilitySchema:
        existing = self._schemas.get(schema.capability_id)
        if existing is not None:
            raise RowProviderError(
                f"capability {schema.capability_id!r} already has a DAL schema "
                f"({existing.schema_version}); a provider may not declare another"
            )
        self._schemas[schema.capability_id] = schema
        return schema

    def for_capability(self, capability_id: str) -> CapabilitySchema:
        try:
            return self._schemas[capability_id]
        except KeyError:
            raise RowProviderError(f"capability {capability_id!r} has no DAL schema") from None

    def __contains__(self, capability_id: str) -> bool:
        return capability_id in self._schemas

    def validate(self, spec: RowProviderSpec) -> RowProviderSpec:
        owner = f"row provider {spec.provider_id!r}"
        if not isinstance(spec.provider_id, str) or not spec.provider_id.strip():
            raise RowProviderError("row provider requires a non-empty provider_id")
        schema = self.for_capability(spec.capability_id)
        _check_names(spec.fields, owner=owner, label="fields")
        reserved = RESERVED_ROW_KEYS & set(spec.fields)
        if reserved:
            raise RowProviderError(
                f"{owner} declares reserved row key names as fields: {sorted(reserved)}"
            )
        undeclared = set(spec.fields) - set(schema.fields)
        if undeclared:
            raise RowProviderError(
                f"{owner} declares fields outside capability {spec.capability_id!r}: "
                f"{sorted(undeclared)}"
            )
        if spec.pit_fields:
            _check_names(spec.pit_fields, owner=owner, label="pit_fields")
        outside = set(spec.pit_fields) - set(spec.fields)
        if outside:
            raise RowProviderError(f"{owner} point-in-time fields not supplied: {sorted(outside)}")
        unsupported = set(spec.pit_fields) - set(schema.pit_fields)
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
        return spec


def iter_cells(spec: RowProviderSpec, rows: Iterable[Row]) -> Iterator[tuple[CoverageCell, Row]]:
    """Pair each row with its declared cell, refusing rows outside the capability."""
    for row in rows:
        cell = spec.cell_key(row)
        if not isinstance(cell, CoverageCell) or cell.capability_id != spec.capability_id:
            raise RowProviderError(
                f"row provider {spec.provider_id!r} produced a cell outside {spec.capability_id!r}"
            )
        yield cell, row
