"""Row-provider specifications: providers deliver rows, DAL owns the layout.

A row provider references a capability whose schema DAL registers, declares the
fields it supplies and which of them carry point-in-time evidence, and hands DAL a
``fetch`` over coverage cells. It never publishes, digests or reads a revision.
"""

from __future__ import annotations

from collections.abc import Callable, Iterable, Iterator, Mapping
from dataclasses import dataclass, field, replace
from datetime import UTC, date, datetime, time, timedelta
from math import isnan
from types import MappingProxyType
from typing import TYPE_CHECKING, Any, Literal

from joseph_api import AuthDeclaration

from joseph_dal.capability_ids import (
    CANONICAL_CAPABILITY_IDS,
    CRYPTO_HISTORY_IDS,
    RETIRED_CAPABILITY_IDS,
    retired_capability_error,
    retired_replacement,
)
from joseph_dal.coverage import CoverageCell
from joseph_dal.protocols import Transport

if TYPE_CHECKING:
    from joseph_dal.crypto_history import FundingZeroEventDay

Row = dict[str, Any]
CellKey = Callable[[Row], CoverageCell]


@dataclass(frozen=True)
class IntervalRule:
    """Declarative minute-interval contract for one capability and its legacy identities."""

    minute: bool = False
    requires_explicit_positive: bool = False
    minute_interval: int | None = None
    implied_interval: int | None = None
    legacy_implied_intervals: Mapping[str, int] = field(default_factory=dict)
    legacy_explicit_interval_ids: tuple[str, ...] = ()
    additional_intervals: tuple[int, ...] = ()
    exact: bool = False

    def __post_init__(self) -> None:
        object.__setattr__(
            self, "legacy_implied_intervals", MappingProxyType(dict(self.legacy_implied_intervals))
        )
        if self.implied_interval is not None and (
            type(self.implied_interval) is not int or self.implied_interval <= 0
        ):
            raise RowProviderError("implied minute interval must be a positive integer")
        if self.minute_interval is not None and (
            type(self.minute_interval) is not int or self.minute_interval <= 0
        ):
            raise RowProviderError("minute interval must be a positive integer")
        if any(
            not isinstance(value, str)
            or not value.strip()
            or type(interval) is not int
            or interval <= 0
            for value, interval in self.legacy_implied_intervals.items()
        ):
            raise RowProviderError("legacy implied minute intervals must name positive integers")
        if not isinstance(self.additional_intervals, tuple) or any(
            type(value) is not int or value <= 0 or value == self.minute_interval
            for value in self.additional_intervals
        ):
            raise RowProviderError("additional minute intervals must be positive integers")
        if len(set(self.additional_intervals)) != len(self.additional_intervals):
            raise RowProviderError("additional minute intervals must be unique")
        if self.additional_intervals and (not self.minute or self.minute_interval is None):
            raise RowProviderError("additional minute intervals require a framework interval")
        if any(
            not isinstance(value, str) or not value.strip()
            for value in self.legacy_explicit_interval_ids
        ):
            raise RowProviderError("legacy explicit interval IDs must be nonempty strings")
        if not self.minute and (
            self.requires_explicit_positive
            or self.implied_interval is not None
            or self.legacy_implied_intervals
            or self.legacy_explicit_interval_ids
        ):
            raise RowProviderError("a non-minute capability cannot declare minute interval rules")
        if (
            self.minute
            and self.implied_interval is not None
            and not self.requires_explicit_positive
        ):
            raise RowProviderError("a minute capability must require an explicit positive interval")

    def reject_undeclared(self, capability_id: str, intervals: Iterable[object]) -> None:
        """Reject intervals outside the framework and additional set when the rule lists any."""
        if self.minute_interval is None or not (self.exact or self.additional_intervals):
            return
        declared = {self.minute_interval, *self.additional_intervals}
        bad = sorted({value for value in intervals if value not in declared}, key=str)
        if bad:
            raise ValueError(
                f"unsupported minute interval for {capability_id!r}: {bad!r}; "
                f"declared intervals {sorted(declared)!r}"
            )

    def implied_interval_for(self, capability_id: str) -> int | None:
        return self.legacy_implied_intervals.get(capability_id)

    def declared_interval(self, capability_id: str) -> int | None:
        """Return the declared canonical/framework interval or legacy implied interval."""
        if capability_id in self.legacy_implied_intervals:
            return self.legacy_implied_intervals[capability_id]
        if capability_id in self.legacy_explicit_interval_ids:
            return None
        if self.minute:
            return self.minute_interval
        return None

    def validate(
        self,
        capability_id: str,
        interval: int | None,
        *,
        canonical_capability_id: str,
    ) -> int | None:
        """Validate one demand interval against this rule; name the offending interval."""
        if capability_id == canonical_capability_id:
            if self.minute:
                if type(interval) is not int or interval <= 0:
                    raise ValueError(
                        f"capability {capability_id!r} requires an explicit positive minute "
                        f"interval, got {interval!r}"
                    )
                if self.exact:
                    self.reject_undeclared(capability_id, (interval,))
                return interval
            if interval is not None:
                raise ValueError(
                    f"capability {capability_id!r} is not a minute capability; "
                    f"interval {interval!r} is invalid"
                )
            return None
        implied = self.legacy_implied_intervals.get(capability_id)
        if implied is not None:
            if interval is None:
                raise ValueError(
                    f"legacy capability {capability_id!r} requires implied minute interval "
                    f"{implied}; got missing interval"
                )
            if type(interval) is not int or interval <= 0 or interval != implied:
                raise ValueError(
                    f"legacy capability {capability_id!r} requires implied minute interval "
                    f"{implied}; got {interval!r}"
                )
            return implied
        if capability_id in self.legacy_explicit_interval_ids:
            if type(interval) is not int or interval <= 0:
                raise ValueError(
                    f"legacy capability {capability_id!r} requires an explicit positive minute "
                    f"interval, got {interval!r}"
                )
            return interval
        raise ValueError(
            f"capability {capability_id!r} is not a described legacy identity of "
            f"{canonical_capability_id!r}"
        )


@dataclass(frozen=True)
class DemandShape:
    """Declarative coverage-cell shape for a capability."""

    dimensions: tuple[str, ...]
    dated: bool = True
    symbol_scoped: bool = True
    interval_scoped: bool = False
    event_scoped: bool = False
    snapshot: bool = False

    def __post_init__(self) -> None:
        if not self.dimensions or any(
            name not in ("day", "symbol", "interval") for name in self.dimensions
        ):
            raise RowProviderError("demand shape dimensions must name coverage fields")
        if ("interval" in self.dimensions) != self.interval_scoped:
            raise RowProviderError("demand shape interval dimension must match interval_scoped")
        if self.dated != ("day" in self.dimensions) or self.symbol_scoped != (
            "symbol" in self.dimensions
        ):
            raise RowProviderError("demand shape flags must match its dimensions")


@dataclass(frozen=True)
class ProviderPolicyFlags:
    """Declarative provider policy flags applied by DAL admission."""

    requires_published_revision: bool = False
    corporate_action_verification: bool = False
    authority_receipt: bool = False
    declared: Mapping[str, bool] = field(default_factory=dict)

    def __post_init__(self) -> None:
        object.__setattr__(self, "declared", MappingProxyType(dict(self.declared)))
        if any(
            not isinstance(name, str) or not name.strip() or type(value) is not bool
            for name, value in self.declared.items()
        ):
            raise RowProviderError("provider policy flags must map nonempty names to bools")

    def enabled(self, name: str) -> bool:
        if name in {
            "requires_published_revision",
            "corporate_action_verification",
            "authority_receipt",
        }:
            return bool(getattr(self, name)) or self.declared.get(name, False)
        return self.declared.get(name, False)

    def merged(self, other: ProviderPolicyFlags | Mapping[str, bool] | None) -> ProviderPolicyFlags:
        if other is None:
            return self
        if not isinstance(other, ProviderPolicyFlags):
            if not isinstance(other, Mapping):
                raise RowProviderError("provider policy flags must be a mapping or flags object")
            other = ProviderPolicyFlags(declared=other)
        declared = dict(self.declared)
        for name, value in other.declared.items():
            declared[name] = declared.get(name, False) or value
        return ProviderPolicyFlags(
            requires_published_revision=self.requires_published_revision
            or other.requires_published_revision,
            corporate_action_verification=self.corporate_action_verification
            or other.corporate_action_verification,
            authority_receipt=self.authority_receipt or other.authority_receipt,
            declared=declared,
        )


@dataclass(frozen=True)
class DerivedDemandRule:
    """A descriptor-declared projection from admitted source rows to target demand cells."""

    target_capability_id: str
    relation: str = "catalog_to_observation"
    day_field: str = "day"
    symbol_field: str = "symbol"
    product_field: str = "product"

    def __post_init__(self) -> None:
        if any(
            not isinstance(value, str) or not value.strip()
            for value in (
                self.target_capability_id,
                self.relation,
                self.day_field,
                self.symbol_field,
                self.product_field,
            )
        ):
            raise RowProviderError("derived demand rule requires nonempty names")


@dataclass(frozen=True)
class PolicyPredicate:
    """Predicate selecting a policy rule by admission context and receipt identity."""

    instrument_kind: str | tuple[str, ...] | None = None
    authority_binding: str | tuple[str, ...] | None = None
    legacy_capability_id: str | tuple[str, ...] | None = None
    exclude_legacy_capability_ids: tuple[str, ...] = ()

    @staticmethod
    def _matches(expected: str | tuple[str, ...] | None, actual: str | None) -> bool:
        if expected is None:
            return True
        allowed = (expected,) if isinstance(expected, str) else tuple(expected)
        return actual in allowed

    def matches(
        self,
        *,
        instrument_kind: str | None = None,
        authority_binding: str | None = None,
        legacy_capability_id: str | None = None,
    ) -> bool:
        if (
            legacy_capability_id is not None
            and legacy_capability_id in self.exclude_legacy_capability_ids
        ):
            return False
        return (
            self._matches(self.instrument_kind, instrument_kind)
            and self._matches(self.authority_binding, authority_binding)
            and self._matches(self.legacy_capability_id, legacy_capability_id)
        )


@dataclass(frozen=True)
class PolicyRule:
    predicate: PolicyPredicate
    role: str = ""
    authority_governed: bool | None = None
    requires_authority_lineage: bool | None = None
    published_only_requires_pin: bool | None = None
    requires_expected_record: bool | None = None
    exact_expected_record: bool | None = None
    expected_record_capability_ids: tuple[str, ...] | None = None

    def __post_init__(self) -> None:
        if not isinstance(self.predicate, PolicyPredicate):
            raise RowProviderError("policy rule requires a predicate")
        if self.expected_record_capability_ids is not None and any(
            not isinstance(value, str) or not value.strip()
            for value in self.expected_record_capability_ids
        ):
            raise RowProviderError("expected record identities must be nonempty strings")


@dataclass(frozen=True)
class ResolvedPolicy:
    authority_governed: bool
    requires_authority_lineage: bool
    published_only_requires_pin: bool
    requires_expected_record: bool
    exact_expected_record: bool
    expected_record_capability_ids: tuple[str, ...] = ()
    roles: tuple[str, ...] = ()


@dataclass(frozen=True)
class CapabilityPolicy:
    """Declarative policy roles for one capability; admission consumes no name branches."""

    authority_governed: bool = False
    minute: bool = False
    derived_demands: tuple[DerivedDemandRule, ...] = ()
    provider_flags: ProviderPolicyFlags = field(default_factory=ProviderPolicyFlags)
    policy_rules: tuple[PolicyRule, ...] = ()
    legacy_receipt_roles: Mapping[str, str] = field(default_factory=dict)
    exact_archive_replay: bool = False
    check_observation_clocks: bool = False
    paired_archive: bool = False

    def __post_init__(self) -> None:
        object.__setattr__(
            self, "legacy_receipt_roles", MappingProxyType(dict(self.legacy_receipt_roles))
        )
        if any(
            not isinstance(name, str)
            or not name.strip()
            or not isinstance(role, str)
            or not role.strip()
            for name, role in self.legacy_receipt_roles.items()
        ):
            raise RowProviderError("legacy receipt roles must map nonempty names")
        if any(not isinstance(rule, PolicyRule) for rule in self.policy_rules):
            raise RowProviderError("capability policy rules must be PolicyRule values")

    def resolve(
        self,
        *,
        instrument_kind: str | None = None,
        authority_binding: str | None = None,
        legacy_capability_id: str | None = None,
    ) -> ResolvedPolicy:
        governed = self.authority_governed
        lineage = self.authority_governed
        published_pin = False
        expected_required = False
        exact = False
        identities: tuple[str, ...] = ()
        roles: list[str] = []
        for rule in self.policy_rules:
            if not rule.predicate.matches(
                instrument_kind=instrument_kind,
                authority_binding=authority_binding,
                legacy_capability_id=legacy_capability_id,
            ):
                continue
            if rule.role:
                roles.append(rule.role)
            if rule.authority_governed is not None:
                governed = rule.authority_governed
            if rule.requires_authority_lineage is not None:
                lineage = rule.requires_authority_lineage
            if rule.published_only_requires_pin is not None:
                published_pin = rule.published_only_requires_pin
            if rule.requires_expected_record is not None:
                expected_required = rule.requires_expected_record
            if rule.exact_expected_record is not None:
                exact = rule.exact_expected_record
            if rule.expected_record_capability_ids is not None:
                identities = rule.expected_record_capability_ids
        return ResolvedPolicy(
            governed,
            lineage,
            published_pin,
            expected_required,
            exact,
            identities,
            tuple(roles),
        )

    def receipt_role(self, capability_id: str) -> str | None:
        return self.legacy_receipt_roles.get(capability_id)

    def receipt_ids_for_role(self, role: str) -> tuple[str, ...]:
        return tuple(
            sorted(name for name, value in self.legacy_receipt_roles.items() if value == role)
        )


@dataclass(frozen=True)
class CapabilityDescriptor:
    """The single registry record describing one built-in or declared capability."""

    capability_id: str
    schema: CapabilitySchema | None
    interval_rule: IntervalRule
    demand_shape: DemandShape
    policy: CapabilityPolicy
    legacy_capability_ids: tuple[str, ...] = ()
    derived_from: tuple[str, ...] = ()
    declared_schema_version: str | None = None
    declared_source: str | None = None
    declared_history_mode: str | None = None

    def __post_init__(self) -> None:
        if not isinstance(self.capability_id, str) or not self.capability_id.strip():
            raise RowProviderError("capability descriptor requires a nonempty capability ID")
        if self.schema is not None and self.capability_id != self.schema.capability_id:
            raise RowProviderError("capability descriptor schema identity mismatch")
        if self.schema is None and (
            not isinstance(self.declared_schema_version, str)
            or not self.declared_schema_version.strip()
        ):
            raise RowProviderError("declared capability descriptor requires a schema version")
        if self.interval_rule.minute != self.policy.minute:
            raise RowProviderError("capability descriptor minute role must match interval rule")
        if self.demand_shape.interval_scoped != self.interval_rule.minute:
            raise RowProviderError("capability descriptor interval shape must match minute role")
        if len(set(self.legacy_capability_ids)) != len(self.legacy_capability_ids):
            raise RowProviderError("capability descriptor repeats a legacy capability ID")

    @property
    def schema_version(self) -> str:
        if self.schema is not None:
            return self.schema.schema_version
        assert self.declared_schema_version is not None
        return self.declared_schema_version

    @property
    def fields(self) -> tuple[str, ...]:
        return self.schema.fields if self.schema is not None else ()

    @property
    def pit_fields(self) -> tuple[str, ...]:
        return self.schema.pit_fields if self.schema is not None else ()

    @property
    def declared(self) -> bool:
        return self.schema is None

    @property
    def minute(self) -> bool:
        return self.interval_rule.minute

    @property
    def authority_governed(self) -> bool:
        return self.policy.authority_governed

    @property
    def derived_demands(self) -> tuple[DerivedDemandRule, ...]:
        return self.policy.derived_demands

    @property
    def provider_flags(self) -> ProviderPolicyFlags:
        return self.policy.provider_flags

    @property
    def minute_interval(self) -> int | None:
        return self.interval_rule.minute_interval

    @property
    def legacy_minute_intervals(self) -> Mapping[str, int]:
        return self.interval_rule.legacy_implied_intervals

    def declared_interval(self, capability_id: str | None = None) -> int | None:
        return self.interval_rule.declared_interval(capability_id or self.capability_id)

    def validate_interval(self, capability_id: str, interval: int | None) -> int | None:
        return self.interval_rule.validate(
            capability_id, interval, canonical_capability_id=self.capability_id
        )


def _capability_items(capabilities: Any, *, legacy: bool) -> list[tuple[str, Any]]:
    entries: list[tuple[str, Any]] = []
    if isinstance(capabilities, Mapping):
        items = list(capabilities.items())
    elif isinstance(capabilities, Iterable) and not isinstance(capabilities, (str, bytes)):
        items = []
        for declaration in capabilities:
            identifier = getattr(declaration, "capability_id", None)
            if not isinstance(identifier, str):
                raise RowProviderError("provider capability declaration has no capability_id")
            items.append((identifier, declaration))
    else:
        raise RowProviderError("provider capabilities must be a mapping or iterable")
    for identifier, declaration in items:
        if not isinstance(identifier, str) or not identifier.strip():
            raise RowProviderError("declared capability IDs must be nonempty strings")
        if legacy and retired_replacement(identifier) is not None:
            # Legacy adapters keep their original receipt identity and declaration exemption.
            continue
        entries.append((identifier, declaration))
    return entries


def _declaration_entries(declarations: Any) -> list[tuple[str, Any]]:
    entries: list[tuple[str, Any]] = []
    seen: set[int] = set()
    if declarations is None:
        return entries

    def visit(value: Any, *, key: str | None = None) -> None:
        if value is None:
            return
        marker = id(value)
        if not isinstance(value, (str, bytes)) and marker in seen:
            return
        if not isinstance(value, (str, bytes)):
            seen.add(marker)
        if isinstance(value, CapabilityDescriptor):
            entries.append((value.capability_id, value))
            return
        if isinstance(value, str):
            entries.append((value if key is None else key, None))
            return
        dal_providers = getattr(value, "DAL_PROVIDERS", None)
        if isinstance(dal_providers, Mapping):
            visit(dal_providers)
            return
        capabilities = getattr(value, "capabilities", None)
        if capabilities is not None and not callable(capabilities):
            provider = getattr(value, "provider", None)
            legacy = (
                getattr(value, "legacy_adapter", None) is not None
                or getattr(provider, "legacy_adapter", None) is not None
            )
            entries.extend(_capability_items(capabilities, legacy=legacy))
            return
        if isinstance(value, Mapping):
            for name, item in value.items():
                if not isinstance(name, str):
                    raise RowProviderError("declared capability IDs must be strings")
                if isinstance(item, (str, bytes)) or item is None:
                    entries.append((name, item))
                elif isinstance(item, CapabilityDescriptor):
                    entries.append((item.capability_id, item))
                elif hasattr(item, "DAL_PROVIDERS") or hasattr(item, "capabilities"):
                    visit(item)
                elif hasattr(item, "capability_id") and getattr(item, "provider_id", None) == name:
                    identifier = item.capability_id
                    if not isinstance(identifier, str):
                        raise RowProviderError(
                            "provider capability declaration has no capability_id"
                        )
                    entries.append((identifier, item))
                else:
                    entries.append((name, item))
            return
        identifier = getattr(value, "capability_id", None)
        if isinstance(identifier, str):
            entries.append((identifier, value))
            return
        if isinstance(value, Iterable) and not isinstance(value, bytes):
            for item in value:
                visit(item)
            return
        raise RowProviderError("provider capability declaration has no capability_id")

    if isinstance(declarations, Mapping) or (
        isinstance(declarations, (str, CapabilityDescriptor))
        or hasattr(declarations, "DAL_PROVIDERS")
        or hasattr(declarations, "capabilities")
        or hasattr(declarations, "capability_id")
    ):
        visit(declarations)
    elif isinstance(declarations, Iterable) and not isinstance(declarations, bytes):
        for item in declarations:
            visit(item)
    else:
        raise RowProviderError("invalid capability declaration source")
    return entries


def collect_capability_declarations(source: Any) -> dict[str, Any]:
    """Flatten provider registrations, specs, modules and declarations into a mapping."""
    result: dict[str, Any] = {}
    for capability_id, declaration in _declaration_entries(source):
        result.setdefault(capability_id, declaration)
    return result


def _declared_descriptor(capability_id: str, declaration: Any) -> CapabilityDescriptor:
    schema_version = getattr(declaration, "schema_version", None)
    if not isinstance(schema_version, str) or not schema_version.strip():
        schema_version = "1"
    source = getattr(declaration, "source", None)
    history_mode = getattr(declaration, "history_mode", None)
    derived = getattr(declaration, "derived_from", None)
    if derived is None:
        derived = getattr(declaration, "projected_from", None)
    return CapabilityDescriptor(
        capability_id=capability_id,
        schema=None,
        interval_rule=IntervalRule(),
        demand_shape=DemandShape(("day", "symbol")),
        policy=CapabilityPolicy(),
        derived_from=tuple(derived or ()),
        declared_schema_version=schema_version,
        declared_source=source if isinstance(source, str) and source.strip() else None,
        declared_history_mode=(
            history_mode if isinstance(history_mode, str) and history_mode.strip() else None
        ),
    )


@dataclass(frozen=True)
class CapabilityDescriptorRegistry:
    """Built-in canonical plus explicitly declared capability descriptors."""

    descriptors_by_id: Mapping[str, CapabilityDescriptor]

    def __post_init__(self) -> None:
        object.__setattr__(
            self, "descriptors_by_id", MappingProxyType(dict(self.descriptors_by_id))
        )

    def validate(self, capability_id: object) -> str:
        """Validate a new configuration, demand or admission capability ID."""
        if not isinstance(capability_id, str) or not capability_id.strip():
            raise ValueError(f"invalid capability ID {capability_id!r}")
        retired = retired_capability_error(capability_id)
        if retired is not None:
            raise ValueError(retired)
        if capability_id in self.descriptors_by_id:
            return capability_id
        if capability_id == "contract-observation":
            raise ValueError(
                "retired capability 'contract-observation'; use 'future-bar' "
                "(legacy replay in the original lock)"
            )
        raise ValueError(f"unknown capability {capability_id!r}")

    def with_declarations(
        self, declarations: Mapping[str, Any] | Iterable[Any] | None
    ) -> CapabilityDescriptorRegistry:
        """Return a registry extended with provider-declared capability IDs."""
        if declarations is None:
            return self
        merged = dict(self.descriptors_by_id)
        for capability_id, declaration in _declaration_entries(declarations):
            if not isinstance(capability_id, str) or not capability_id.strip():
                raise ValueError(f"invalid capability ID {capability_id!r}")
            retired = retired_capability_error(capability_id)
            if retired is not None:
                raise ValueError(retired)
            if capability_id in merged:
                continue
            if isinstance(declaration, CapabilityDescriptor):
                if declaration.capability_id != capability_id:
                    raise RowProviderError("declared capability descriptor identity mismatch")
                merged[capability_id] = declaration
            elif declaration is None:
                merged[capability_id] = _declared_descriptor(capability_id, None)
            else:
                merged[capability_id] = _declared_descriptor(capability_id, declaration)
        return CapabilityDescriptorRegistry(merged)

    def resolve(self, capability_id: str) -> str:
        """Validate and return a canonical or declared capability ID."""
        return self.validate(capability_id)

    def for_capability(self, capability_id: str) -> CapabilityDescriptor:
        canonical = self.validate(capability_id)
        return self.descriptors_by_id[canonical]

    def for_receipt(self, capability_id: object) -> CapabilityDescriptor:
        """Resolve a historical or canonical receipt identity without rejecting history."""
        if not isinstance(capability_id, str) or not capability_id.strip():
            raise ValueError(f"invalid capability ID {capability_id!r}")
        if capability_id in RETIRED_CAPABILITY_IDS:
            raise ValueError(f"retired capability {capability_id!r} is unsupported")
        canonical = CANONICAL_CAPABILITY_IDS.get(capability_id, capability_id)
        try:
            return self.descriptors_by_id[canonical]
        except KeyError:
            raise ValueError(f"unknown capability {capability_id!r}") from None

    def descriptors(self) -> tuple[CapabilityDescriptor, ...]:
        return tuple(self.descriptors_by_id[key] for key in sorted(self.descriptors_by_id))

    def __contains__(self, capability_id: object) -> bool:
        return capability_id in self.descriptors_by_id


@dataclass(frozen=True)
class RowFetchResult:
    """Rows and explicitly attested empty cells from the same acquisition."""

    rows: Iterable[Row]
    covered_empty: frozenset[CoverageCell] = frozenset()
    # future-contract-catalog only: aware time at which each fetched cell's enumeration was complete.
    completeness: Mapping[CoverageCell, datetime] = field(default_factory=dict)
    # Independent source-side roster, keyed by catalog product and session.
    catalog_members: Mapping[CoverageCell, tuple[str, ...]] = field(default_factory=dict)
    research_mode: bool = False
    catalog_evidence: Mapping[CoverageCell, Mapping[str, Any]] = field(default_factory=dict)
    funding_zero_days: Mapping[CoverageCell, FundingZeroEventDay] = field(default_factory=dict)


FetchRows = Callable[[frozenset[CoverageCell]], Iterable[Row] | RowFetchResult]
FetchRowPair = Callable[
    [frozenset[CoverageCell], frozenset[CoverageCell]],
    tuple[Iterable[Row], Iterable[Row]],
]
HistoryMode = Literal["by_date", "snapshot_with_backfill", "snapshot_only"]


MISSING_KEY = "missing"
RESERVED_ROW_KEYS = frozenset(
    {"symbol", "day", "timestamp", "known_at", MISSING_KEY, "_dal_metadata", "_dal_missing"}
)
# Capabilities DAL registered before the review gate existed; every other id needs a review.
ESTABLISHED_CAPABILITIES = frozenset({"spot-bar", "customized-data"})


class RowProviderError(ValueError):
    """A row-provider specification or its capability schema reference is invalid."""


def _daily_time(value: Any, name: str) -> datetime:
    if isinstance(value, str):
        try:
            value = datetime.fromisoformat(value)
        except ValueError:
            raise ValueError(f"{name} must be a timezone-aware timestamp") from None
    if not isinstance(value, datetime) or value.utcoffset() is None:
        raise ValueError(f"{name} must be a timezone-aware timestamp")
    return value


def china_daily_availability(row: Mapping[str, Any]) -> tuple[datetime, str]:
    """Resolve a historical China close from source evidence, independently of ingestion."""
    day = row.get("day")
    if isinstance(day, str):
        day = date.fromisoformat(day)
    if type(day) is not date:
        raise ValueError("invalid historical day")
    close = datetime.combine(day, time(7), UTC)
    if _daily_time(row.get("bar_timestamp"), "bar timestamp") != close:
        raise ValueError("invalid historical bar timestamp")
    known = row.get("source_known_at")
    if known is not None:
        known = _daily_time(known, "source known_at")
        if known < close:
            raise ValueError("known_at precedes the daily bar")
    status = row.get("source_publication_status")
    publication = row.get("source_publication_at")
    proof = row.get("source_publication_evidence")
    if status == "verified":
        if not isinstance(proof, str) or not proof.strip():
            raise ValueError("publication evidence path is required")
    elif status == "unknown":
        if publication is not None or proof is not None:
            raise ValueError("unknown publication cannot carry evidence")
    elif status != "reported" or proof is not None:
        raise ValueError("invalid historical publication evidence")
    if status != "unknown":
        publication = _daily_time(publication, "publication")
        if publication < close:
            raise ValueError("publication precedes the daily bar")
    observed = row.get("source_observed_at")
    observation_status = row.get("source_observation_status")
    if observation_status == "recorded":
        observed = _daily_time(observed, "observation")
        if observed < close or (publication is not None and observed < publication):
            raise ValueError("observation precedes publication or close")
        if observed != _daily_time(row.get("observed_at"), "observed_at"):
            raise ValueError("conflicting observation evidence")
    elif (
        observation_status != "unknown"
        or observed is not None
        or row.get("observed_at") is not None
    ):
        raise ValueError("invalid historical observation evidence")
    fallback = datetime.combine(day, time(10), UTC)
    if known is not None:
        visible, basis = known, "source-known-at"
    elif status == "verified" and publication is not None:
        visible = publication
        basis = "source-publication-later" if publication > fallback else "source-publication"
    else:
        visible, basis = fallback, "assumed-shanghai-18"
    if publication is not None and publication > visible:
        visible, basis = publication, "source-publication-later"
    return visible.astimezone(UTC), basis


def _historical_daily(capability: str, row: Mapping[str, Any], event: datetime | None) -> bool:
    """Allow only consistent tagged daily bars through the ordinary assumed-time guard."""
    if row.get("research_convention") != "china-daily-18-v1":
        return False
    if capability != "spot-bar":
        raise ValueError("historical close convention requires daily spot bars")
    visible, basis = china_daily_availability(row)
    if (
        row.get("availability_basis") != ("assumed" if basis == "assumed-shanghai-18" else basis)
        or row.get("availability_convention") != basis
        or row.get("research_available_basis") != basis
        or _daily_time(row.get("research_available_at"), "research availability") != visible
        or _daily_time(row.get("known_at"), "known_at") != visible
        or _daily_time(row.get("timestamp"), "timestamp") != visible
        or event != visible
    ):
        raise ValueError("inconsistent research availability")
    return True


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


def _observation_after_cutoff(capability_id: str, timestamp: datetime, cutoff: datetime) -> bool:
    """Use the exclusive window end for clock-checked bars and event time otherwise."""
    from joseph_dal.schemas import default_capability_registry

    descriptor = default_capability_registry().descriptors_by_id.get(capability_id)
    if descriptor is not None and descriptor.policy.check_observation_clocks and descriptor.minute:
        if descriptor.minute_interval is None:
            raise RowProviderError("clock-checked bars require a declared minute interval")
        return cutoff - timestamp < timedelta(minutes=descriptor.minute_interval)
    return timestamp > cutoff


def _schema_clocked_fields(
    capability: str, row: Row, cutoff: datetime, *, index_context: bool = False
) -> None:
    """Validate schema-required clocks against the actual consumer cutoff."""
    if capability in CRYPTO_HISTORY_IDS:
        from joseph_dal.crypto_history import validate_crypto_cutoff

        validate_crypto_cutoff(capability, row, cutoff)
        return

    from joseph_dal.schemas import default_registry

    try:
        schema = default_registry().for_capability(capability)
    except ValueError:
        return
    if not schema.require_field_clocks and not (
        schema.index_field_clocks and (index_context or row.get("asset_type") == "INDEX")
    ):
        return
    fields = set(schema.pit_fields) & set(row)
    if schema.explicit_field_clocks:
        clocks = row.get("field_known_at")
        if not isinstance(clocks, Mapping):
            raise ValueError(f"{capability}: field_known_at required")
        for name in fields:
            if row[name] is not None and name not in clocks:
                raise ValueError(f"{capability}: field_known_at missing for {name}")
    _clocked_fields(row, cutoff, fields)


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
    optional_fields: tuple[str, ...] = ()
    require_field_clocks: bool = False
    index_field_clocks: bool = False
    explicit_field_clocks: bool = False
    row_validator: Callable[[CoverageCell, Mapping[str, Any]], None] | None = None
    unique_per_cell: bool = False

    def __post_init__(self) -> None:
        if self.row_validator is not None and not callable(self.row_validator):
            raise RowProviderError("schema row_validator must be callable")
        if type(self.unique_per_cell) is not bool:
            raise RowProviderError("schema unique_per_cell must be a bool")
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
        unknown_optional = set(self.optional_fields) - set(self.fields)
        if unknown_optional:
            raise RowProviderError(f"optional fields outside schema: {sorted(unknown_optional)}")
        if self.optional_fields:
            _check_names(self.optional_fields, owner=self.capability_id, label="optional fields")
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

    @property
    def required_fields(self) -> tuple[str, ...]:
        """Schema fields minus optional and conditional fields; optional PIT stays required."""
        excluded = set(self.optional_fields) | set(self.conditional_fields)
        return tuple(name for name in self.fields if name not in excluded)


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
class CryptoArchiveBinding:
    """Declare the embedded source, dataset and partition expected for each archive cell."""

    source: str
    dataset: str
    partition: Callable[[CoverageCell], str]
    funding_inventory_sources: tuple[str, ...] = ()

    def __post_init__(self) -> None:
        if (
            not isinstance(self.source, str)
            or not self.source.strip()
            or not isinstance(self.dataset, str)
            or not self.dataset.strip()
            or not callable(self.partition)
            or not isinstance(self.funding_inventory_sources, tuple)
            or any(
                not isinstance(value, str) or not value.strip() or value == self.source
                for value in self.funding_inventory_sources
            )
        ):
            raise RowProviderError(
                "archive binding requires a source, dataset and partition resolver"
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
    projected_from: tuple[str, ...] = ()
    source_identity: str | None = None
    auth_source: Callable[[], Mapping[str, Any]] | None = None
    transports: tuple[Transport, ...] = ("live", "file")
    supported_intervals: tuple[int, ...] = ()
    evidence_type: str = "receipt"
    evidence_ref: Mapping[str, Any] = field(default_factory=dict)
    pair_source_identity: str | None = None
    fetch_pair: FetchRowPair | None = None
    archive_binding: CryptoArchiveBinding | None = None

    def __post_init__(self) -> None:
        from joseph_dal.schemas import _row_policy

        if (self.pair_source_identity is not None or self.fetch_pair is not None) and (
            not _row_policy(self.capability_id).paired_archive
            or not isinstance(self.pair_source_identity, str)
            or not self.pair_source_identity.strip()
            or not callable(self.fetch_pair)
        ):
            raise RowProviderError(
                "paired archive acquisition requires a versioned source and callback"
            )
        if self.archive_binding is not None and not isinstance(
            self.archive_binding, CryptoArchiveBinding
        ):
            raise RowProviderError("archive binding must be a CryptoArchiveBinding")
        if self.evidence_type not in ("receipt", "snapshot"):
            raise RowProviderError(f"unsupported provider evidence_type {self.evidence_type!r}")
        if not isinstance(self.evidence_ref, Mapping) or any(
            not isinstance(key, str) for key in self.evidence_ref
        ):
            raise RowProviderError("provider evidence_ref must be a string-keyed mapping")
        object.__setattr__(self, "evidence_ref", MappingProxyType(dict(self.evidence_ref)))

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
        from joseph_dal.schemas import default_capability_registry

        owner = f"row provider {spec.provider_id!r}"
        if (
            not isinstance(spec.supported_intervals, tuple)
            or any(type(value) is not int or value <= 0 for value in spec.supported_intervals)
            or len(set(spec.supported_intervals)) != len(spec.supported_intervals)
        ):
            raise RowProviderError(f"{owner} has invalid supported intervals")
        descriptor = default_capability_registry().descriptors_by_id.get(spec.capability_id)
        if descriptor is not None and descriptor.minute:
            if not spec.supported_intervals:
                raise RowProviderError(f"{owner} requires supported intervals")
        elif spec.supported_intervals:
            raise RowProviderError(f"{owner} declares intervals for a non-minute capability")
        if not isinstance(spec.provider_id, str) or not spec.provider_id.strip():
            raise RowProviderError("row provider requires a non-empty provider_id")
        schema = self.for_capability(spec.capability_id)
        if descriptor is not None and descriptor.policy.exact_archive_replay:
            if spec.archive_binding is None:
                raise RowProviderError(f"{owner} requires a registered archive binding")
            required_intervals = (descriptor.minute_interval,) if descriptor.minute else ()
            if (
                spec.supported_intervals != required_intervals
                or spec.fields != ("record",)
                or not spec.cache_default
                or "file" not in spec.transports
            ):
                raise RowProviderError(
                    f"{owner} requires the archive record field, declared intervals and file replay"
                )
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
        if spec.capability_id == "security-status" and set(spec.fields) != set(schema.fields):
            raise RowProviderError(f"{owner} requires all security-status fields")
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


def validate_security_status(
    cell: CoverageCell, row: Mapping[str, Any], *, owner: str = "security-status"
) -> None:
    """Validate the typed state for one security and session."""
    listing = row.get("listing_date")
    if type(listing) is not date:
        raise RowProviderError(f"{owner} requires listing_date as date")
    if type(row.get("listed")) is not bool or type(row.get("tradable")) is not bool:
        raise RowProviderError(f"{owner} requires listed and tradable as bool")
    if cell.day is None or (cell.day < listing and (row["listed"] or row["tradable"])):
        raise RowProviderError(f"{owner} requires explicit unlisted, untradable pre-listing status")
    if not row["listed"] and row["tradable"]:
        raise RowProviderError(f"{owner} cannot be tradable while unlisted")


def check_missing(
    spec: RowProviderSpec,
    cell: CoverageCell,
    row: Row,
    *,
    conditional_fields: tuple[str, ...] = (),
    research_membership: bool = False,
) -> tuple[str, ...]:
    """Return the row's missing diagnostic; refuse an absent field the diagnostic does not name.

    A field is absent when its key is missing or its value is ``None``.
    """
    row = normalize_row(spec, row)
    owner = f"row provider {spec.provider_id!r} row for {cell}"
    if spec.capability_id == "security-status":
        validate_security_status(cell, row, owner=owner)
    if spec.capability_id == "execution-terms" or (
        spec.capability_id == "future-contract-catalog" and "tick_size" in spec.fields
    ):
        from joseph_dal.futures_schema import validate_trading_row

        validate_trading_row(
            row,
            cell.day,
            terms=spec.capability_id == "execution-terms",
            research_membership=research_membership,
        )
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


def missing_required_fields(
    schema: CapabilitySchema,
    row: Row,
    supplied_fields: Iterable[str] | None = None,
) -> tuple[str, ...]:
    """Required schema fields absent or named missing on one row, in schema order.

    File-preflight helper bounding fields by ``supplied_fields`` (``None`` checks all
    schema-required fields); absent keys and ``None`` or NaN values count as absent.
    Uncached memory admission does not apply this check and keeps ``missing`` rows.
    """
    required = schema.required_fields
    if supplied_fields is not None:
        supplied = set(supplied_fields)
        required = tuple(name for name in required if name in supplied)
    return _missing_fields(schema.capability_id, row, required)


def _absent_action_term(value: object) -> bool:
    return value is None or (isinstance(value, float) and isnan(value))


def _missing_fields(capability_id: str, row: Row, required: tuple[str, ...]) -> tuple[str, ...]:
    """Check a precomputed projection in schema order."""
    raw_named = row.get(MISSING_KEY, ()) or ()
    named = set(raw_named) if isinstance(raw_named, (list, tuple)) else set()
    if capability_id == "corporate-action" and "event_type" not in named:
        # Preserve checks for mixed events even when only the currency or payment date
        # identifies a cash leg. A zero amount is still a supplied term.
        kind = row.get("event_type")
        if kind == "dividend" and _absent_action_term(row.get("conversion_ratio")):
            required = tuple(name for name in required if name != "conversion_ratio")
        elif kind == "conversion" and all(
            _absent_action_term(row.get(name))
            for name in ("cash_dividend", "currency", "payment_date")
        ):
            required = tuple(name for name in required if name not in {"cash_dividend", "currency"})
    gaps = []
    for name in required:
        value = row.get(name)
        absent = value is None or (isinstance(value, float) and isnan(value))
        if name in named or absent:
            gaps.append(name)
    return tuple(gaps)


def normalize_row(spec: RowProviderSpec | CapabilitySchema, row: Row) -> Row:
    """Normalize supported values before either storage or memory admission."""
    if spec.capability_id in CRYPTO_HISTORY_IDS and row.get("availability_convention") is None:
        # Older pinned rows predate the explicit caveat. Leave the stored revision untouched.
        from joseph_dal.crypto_history import _archive_convention

        return {**row, "availability_convention": _archive_convention(spec.capability_id)}
    if spec.capability_id == "execution-terms":
        from joseph_dal.schemas import INTRADAY_OPEN_FIELDS

        # Providers using the registry projection before the optional pair existed
        # can omit both keys. Explicit nulls still require a missing diagnostic.
        if not any(name in row for name in INTRADAY_OPEN_FIELDS):
            absent = [name for name in INTRADAY_OPEN_FIELDS if name in spec.fields]
            missing = row.get(MISSING_KEY, ())
            if absent and isinstance(missing, (tuple, list)) and not set(absent).issubset(missing):
                return {**row, MISSING_KEY: [*missing, *absent]}
    if spec.capability_id == "corporate-action":
        result = dict(row)
        for name in ("publication_date", "record_date", "ex_date", "payment_date"):
            value = result.get(name)
            if isinstance(value, str):
                try:
                    result[name] = date.fromisoformat(value)
                except ValueError:
                    pass  # The existing event validator reports invalid dates.
        return result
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
