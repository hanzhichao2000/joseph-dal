"""DAL supplies the schema version for each capability referenced by a provider."""

from __future__ import annotations

from collections.abc import Mapping
from dataclasses import replace
from functools import cache
from typing import TYPE_CHECKING, Any

from joseph_dal.capability_ids import (
    CANONICAL_CAPABILITY_IDS,
    CRYPTO_HISTORY_IDS,
    CRYPTO_MINUTE_IDS,
    CRYPTO_SPOT_PAIR_IDS,
    FUTURES_OPEN,
)

if TYPE_CHECKING:
    from joseph_dal.batch import BatchProviderRegistration

from joseph_dal.row_provider import (
    CapabilityDescriptor,
    CapabilityDescriptorRegistry,
    CapabilityPolicy,
    CapabilityReview,
    CapabilitySchema,
    DemandShape,
    DerivedDemandRule,
    IntervalRule,
    PolicyPredicate,
    PolicyRule,
    ProviderPolicyFlags,
    RowProviderError,
    SchemaBump,
    SchemaRegistry,
    validate_security_status,
)
from joseph_dal.row_provider import (
    collect_capability_declarations as _collect_row_declarations,
)

DAILY_BARS = CapabilitySchema(
    capability_id="spot-bar",
    schema_version="1",
    fields=(
        "open",
        "high",
        "low",
        "close",
        "adj_close",
        "volume",
        "amount",
        "dividend",
        "split",
        "payment",
        "tradable",
        "asset_type",
    ),
    pit_fields=("close", "adj_close", "amount"),
    optional_pit_fields=("open", "high", "low", "volume"),
    optional_fields=("adj_close", "dividend", "split", "payment"),
)


SECURITY_STATUS = CapabilitySchema(
    capability_id="security-status",
    schema_version="1",
    fields=("listing_date", "listed", "tradable"),
    pit_fields=("listing_date", "listed", "tradable"),
    row_validator=validate_security_status,
    unique_per_cell=True,
    require_field_clocks=True,
    explicit_field_clocks=True,
)

CORPORATE_ACTION = CapabilitySchema(
    capability_id="corporate-action",
    schema_version="1",
    fields=(
        "event_id",
        "event_type",
        "publication_date",
        "record_date",
        "ex_date",
        "payment_date",
        "cash_dividend",
        "currency",
        "conversion_ratio",
    ),
    pit_fields=(
        "event_type",
        "publication_date",
        "record_date",
        "ex_date",
        "payment_date",
        "cash_dividend",
        "currency",
        "conversion_ratio",
    ),
    optional_fields=("record_date", "ex_date", "payment_date"),
)


LOCAL_DAILY = CapabilitySchema(
    capability_id="customized-data",
    # v2 stores rows in DAL's partitioned layout; v1 revisions used a whole-file JSON layout.
    schema_version="local-daily-v2",
    # A researcher function chooses its own value columns, so they travel as one
    # canonical JSON object; the cell keys (symbol, day) stay typed columns.
    fields=("payload",),
    pit_fields=(),
    # v1 stored the function's columns flat; v2 carries them as the one ``payload`` field.
    bump=SchemaBump(previous_version="local-daily-v1", changed_fields=("payload",)),
)


AMOUNT_BASES = ("vendor_reported", "estimated")
# Estimated amount = volume (lots) x multiplier x (high + low + close) / 3.
AMOUNT_ESTIMATOR_ID = "typical_price_notional"
AMOUNT_ESTIMATOR_VERSION = "1"
AMOUNT_ESTIMATOR_INPUTS = ("volume", "multiplier", "high", "low", "close")

CONTRACT_DAY = CapabilitySchema(
    capability_id="future-bar",
    schema_version="1",
    fields=(
        "product",
        "open",
        "high",
        "low",
        "close",
        "volume",
        "open_interest",
        "settle",
        "amount",
        # Basis of amount: one of AMOUNT_BASES; an estimate also names its inputs,
        # estimator id and version, and is marked inexact.
        "amount_basis",
        "amount_derived_from",
        "amount_estimator",
        "amount_estimator_version",
        "amount_exact",
        "listing_date",
        "maturity_date",
        "multiplier",
        "margin_rate",
        "margin_rate_long",
        "margin_rate_short",
        "hedge_margin_rate_long",
        "hedge_margin_rate_short",
    ),
    conditional_fields=(
        "amount_basis",
        "amount_derived_from",
        "amount_estimator",
        "amount_estimator_version",
        "amount_exact",
    ),
    pit_fields=(
        "open",
        "high",
        "low",
        "close",
        "volume",
        "open_interest",
        "settle",
        "amount",
        "listing_date",
        "maturity_date",
        "multiplier",
        "margin_rate",
        "margin_rate_long",
        "margin_rate_short",
        "hedge_margin_rate_long",
        "hedge_margin_rate_short",
    ),
    optional_fields=(
        "listing_date",
        "maturity_date",
        "multiplier",
        "margin_rate",
        "margin_rate_long",
        "margin_rate_short",
        "hedge_margin_rate_long",
        "hedge_margin_rate_short",
    ),
)

CONTRACT_CATALOG = CapabilitySchema(
    capability_id="future-contract-catalog",
    schema_version="1",
    fields=("product", "listing_date", "maturity_date"),
    pit_fields=("product", "listing_date", "maturity_date"),
)

TRADING_CALENDAR = CapabilitySchema(
    capability_id="trading-calendar",
    schema_version="1",
    fields=("is_trading",),
    pit_fields=("is_trading",),
)

EXECUTION_COSTS = CapabilitySchema(
    capability_id="execution-costs",
    schema_version="1",
    fields=(
        "rate",
        "fixed_per_lot",
        "multiplier",
        "close_rate",
        "close_today_rate",
        "close_fixed_per_lot",
        "close_today_fixed_per_lot",
    ),
    pit_fields=(
        "rate",
        "fixed_per_lot",
        "multiplier",
        "close_rate",
        "close_today_rate",
        "close_fixed_per_lot",
        "close_today_fixed_per_lot",
    ),
)

# Opt-in schemas are independently registered. The legacy registry remains the
# reader for v1 pins. They cannot satisfy current coverage via an N-1 reader.
CONTRACT_DAY_V2 = replace(
    CONTRACT_DAY,
    schema_version="2",
    fields=tuple(name for name in CONTRACT_DAY.fields if name not in CONTRACT_DAY.optional_fields),
    pit_fields=tuple(
        name for name in CONTRACT_DAY.pit_fields if name not in CONTRACT_DAY.optional_fields
    ),
    optional_fields=(),
    require_field_clocks=True,
)
_CATALOG_FIELDS = (*CONTRACT_CATALOG.fields, "multiplier", "tick_size")
CONTRACT_CATALOG_V2 = CapabilitySchema(
    capability_id="future-contract-catalog",
    schema_version="2",
    fields=_CATALOG_FIELDS,
    pit_fields=_CATALOG_FIELDS,
    require_field_clocks=True,
)
MARGIN_FIELDS = (
    "margin_rate_long",
    "margin_rate_short",
    "hedge_margin_rate_long",
    "hedge_margin_rate_short",
)
INTRADAY_OPEN_FIELDS = ("intraday_open_rate", "intraday_open_fixed_per_lot")
_TERMS_FIELDS = (
    "effective_from",
    "effective_to",
    *(name for name in EXECUTION_COSTS.fields if name != "multiplier"),
    *MARGIN_FIELDS,
    *INTRADAY_OPEN_FIELDS,
)
EXECUTION_TERMS = CapabilitySchema(
    capability_id="execution-terms",
    schema_version="1",
    fields=_TERMS_FIELDS,
    pit_fields=_TERMS_FIELDS,
    optional_fields=(*MARGIN_FIELDS, *INTRADAY_OPEN_FIELDS),
    require_field_clocks=True,
)
FUTURES_V2_SCHEMAS = (CONTRACT_DAY_V2, CONTRACT_CATALOG_V2, EXECUTION_TERMS)


CONTRACT_OBSERVATION = CapabilitySchema(
    capability_id="contract-observation",
    schema_version="1",
    fields=("open_interest", "volume", "close"),
    pit_fields=("open_interest", "volume", "close"),
)

_BAR_FIELDS = ("bar_timestamp", "instrument", "open", "high", "low", "close", "volume")

CONTRACT_BARS_5M = CapabilitySchema(
    capability_id="future-bar-minute",
    schema_version="1",
    require_field_clocks=True,
    fields=_BAR_FIELDS,
    pit_fields=("open", "high", "low", "close", "volume"),
)

SPOT_BAR_MINUTE = CapabilitySchema(
    capability_id="spot-bar-minute",
    schema_version="1",
    index_field_clocks=True,
    fields=_BAR_FIELDS,
    pit_fields=("open", "high", "low", "close", "volume"),
)


# Authority rows retain per-field value, known-at and source evidence in ``fields``.
CONTRACT_AUTHORITY = CapabilitySchema(
    capability_id="future-contract-authority",
    schema_version="1",
    fields=("observed_at", "fields"),
    pit_fields=("observed_at", "fields"),
)

# Membership is the existing snapshot/change-series observation; absent weights need a diagnostic.
INDEX_CONSTITUENTS = CapabilitySchema(
    capability_id="index-constituents",
    schema_version="1",
    fields=("provider_code", "membership", "weights"),
    pit_fields=("membership", "weights"),
    optional_fields=("weights",),
)


MEMBER_POSITIONS = CapabilitySchema(
    capability_id="future-member-positions",
    schema_version="1",
    fields=(
        "observed_at",
        "report_at",
        "available_at",
        "availability_evidence_sha256",
        "evidence_sha256",
        "long",
        "short",
    ),
    pit_fields=(
        "observed_at",
        "report_at",
        "available_at",
        "availability_evidence_sha256",
        "evidence_sha256",
        "long",
        "short",
    ),
    optional_fields=("report_at", "available_at", "availability_evidence_sha256"),
)

FUTURES_OPEN_SCHEMA = CapabilitySchema(
    capability_id=FUTURES_OPEN,
    schema_version="1",
    fields=(
        "day",
        "subject",
        "symbol",
        "timestamp",
        "known_at",
        "session_open",
        "tradable",
        "capacity",
        "price",
    ),
    pit_fields=(
        "session_open",
        "known_at",
        "price",
        "tradable",
        "capacity",
        "timestamp",
    ),
)


_NON_MINUTE = IntervalRule()
_DAY_SYMBOL = DemandShape(("day", "symbol"))
_DAY_SYMBOL_INTERVAL = DemandShape(("day", "symbol", "interval"), interval_scoped=True)
_DAY_ONLY = DemandShape(("day",), symbol_scoped=False)
_DAY_SYMBOL_EVENT = DemandShape(("day", "symbol"), event_scoped=True)
_DAY_SYMBOL_SNAPSHOT = DemandShape(("day", "symbol"), snapshot=True)

_INDEX_LEGACY_MINUTE_IDS = ("index-bars-5m", "index-bar-minute")

_CAPABILITY_POLICY: Mapping[str, CapabilityPolicy] = {
    "spot-bar": CapabilityPolicy(
        minute=False,
        provider_flags=ProviderPolicyFlags(corporate_action_verification=True),
        policy_rules=(
            PolicyRule(PolicyPredicate(instrument_kind="index"), role="index_identity"),
            PolicyRule(
                PolicyPredicate(legacy_capability_id=("index_bars", "index-bar")),
                role="index_identity",
            ),
        ),
        legacy_receipt_roles={
            "daily_bars": "legacy_daily",
            "index_bars": "index",
            "index-bar": "index",
        },
    ),
    "future-bar": CapabilityPolicy(
        authority_governed=True,
        legacy_receipt_roles={"contract-day": "legacy_day"},
    ),
    "future-bar-minute": CapabilityPolicy(
        authority_governed=True,
        minute=True,
        legacy_receipt_roles={"contract-bars-5m": "legacy_implied_minute"},
    ),
    "spot-bar-minute": CapabilityPolicy(
        minute=True,
        policy_rules=(
            PolicyRule(
                PolicyPredicate(instrument_kind="index"),
                role="index_authority",
                authority_governed=True,
                requires_authority_lineage=True,
                published_only_requires_pin=True,
                expected_record_capability_ids=_INDEX_LEGACY_MINUTE_IDS,
            ),
            PolicyRule(
                PolicyPredicate(legacy_capability_id=_INDEX_LEGACY_MINUTE_IDS),
                role="legacy_index_authority",
                authority_governed=True,
                requires_authority_lineage=True,
                published_only_requires_pin=True,
                expected_record_capability_ids=_INDEX_LEGACY_MINUTE_IDS,
            ),
            PolicyRule(
                PolicyPredicate(authority_binding="futures"),
                role="futures_window",
                requires_authority_lineage=True,
                published_only_requires_pin=True,
                expected_record_capability_ids=_INDEX_LEGACY_MINUTE_IDS,
            ),
            PolicyRule(
                PolicyPredicate(
                    instrument_kind=("tradable_spot", "etf"),
                    authority_binding="standalone",
                    exclude_legacy_capability_ids=_INDEX_LEGACY_MINUTE_IDS,
                ),
                role="standalone_spot",
                authority_governed=False,
                requires_authority_lineage=False,
                published_only_requires_pin=False,
                requires_expected_record=False,
            ),
        ),
        legacy_receipt_roles={
            "index-bars-5m": "index",
            "index-bar-minute": "index",
        },
    ),
    "future-contract-catalog": CapabilityPolicy(
        authority_governed=True,
        derived_demands=(
            DerivedDemandRule(
                target_capability_id="contract-observation",
                relation="catalog_to_observation",
            ),
            DerivedDemandRule(
                target_capability_id="future-bar",
                relation="catalog_to_future_bar",
            ),
        ),
        legacy_receipt_roles={"contract-catalog": "legacy_catalog"},
    ),
    "contract-observation": CapabilityPolicy(authority_governed=True),
    "execution-costs": CapabilityPolicy(
        provider_flags=ProviderPolicyFlags(requires_published_revision=True)
    ),
    "future-contract-authority": CapabilityPolicy(
        provider_flags=ProviderPolicyFlags(authority_receipt=True),
        policy_rules=(
            PolicyRule(
                PolicyPredicate(legacy_capability_id="contract-authority"),
                role="historical_exact_expected_record",
                exact_expected_record=True,
                requires_expected_record=True,
            ),
            PolicyRule(
                PolicyPredicate(legacy_capability_id="future-contract-authority"),
                role="canonical_authority",
                exact_expected_record=False,
                requires_expected_record=False,
            ),
        ),
        legacy_receipt_roles={"contract-authority": "historical_exact_expected_record"},
    ),
    "index-constituents": CapabilityPolicy(
        legacy_receipt_roles={"index_constituents": "legacy_snapshot"}
    ),
    "future-member-positions": CapabilityPolicy(
        legacy_receipt_roles={"futures-member-positions": "legacy_snapshot"}
    ),
    FUTURES_OPEN: CapabilityPolicy(),
    "trading-calendar": CapabilityPolicy(
        legacy_receipt_roles={"trading_calendar": "legacy_calendar"}
    ),
    "customized-data": CapabilityPolicy(legacy_receipt_roles={"local-daily": "legacy_local"}),
    "corporate-action": CapabilityPolicy(),
    "security-status": CapabilityPolicy(),
    **{
        cap: CapabilityPolicy(
            minute=cap in CRYPTO_MINUTE_IDS,
            exact_archive_replay=True,
            paired_archive=cap in CRYPTO_SPOT_PAIR_IDS,
            check_observation_clocks=True,
        )
        for cap in CRYPTO_HISTORY_IDS
    },
}

_CAPABILITY_INTERVALS: Mapping[str, IntervalRule] = {
    **{
        cap: IntervalRule(
            minute=True, requires_explicit_positive=True, minute_interval=1, exact=True
        )
        for cap in CRYPTO_MINUTE_IDS
    },
    "future-bar-minute": IntervalRule(
        minute=True,
        requires_explicit_positive=True,
        minute_interval=5,
        additional_intervals=(1,),
        legacy_implied_intervals={"contract-bars-5m": 5},
    ),
    "spot-bar-minute": IntervalRule(
        minute=True,
        requires_explicit_positive=True,
        minute_interval=5,
        legacy_implied_intervals={"index-bars-5m": 5},
        legacy_explicit_interval_ids=("index-bar-minute",),
    ),
}

_CAPABILITY_SHAPES: Mapping[str, DemandShape] = {
    **{
        cap: _DAY_SYMBOL_INTERVAL if cap in CRYPTO_MINUTE_IDS else _DAY_SYMBOL_EVENT
        for cap in CRYPTO_HISTORY_IDS
    },
    "spot-bar": _DAY_SYMBOL,
    "future-bar": _DAY_SYMBOL,
    "future-bar-minute": _DAY_SYMBOL_INTERVAL,
    "spot-bar-minute": _DAY_SYMBOL_INTERVAL,
    "future-contract-catalog": _DAY_SYMBOL,
    "contract-observation": _DAY_SYMBOL,
    "execution-costs": _DAY_ONLY,
    "future-contract-authority": _DAY_ONLY,
    "trading-calendar": _DAY_ONLY,
    "customized-data": _DAY_SYMBOL,
    "corporate-action": _DAY_SYMBOL_EVENT,
    "security-status": _DAY_SYMBOL,
    "index-constituents": _DAY_SYMBOL_SNAPSHOT,
    "future-member-positions": _DAY_SYMBOL_SNAPSHOT,
    FUTURES_OPEN: _DAY_SYMBOL,
}

_CAPABILITY_DERIVED_FROM: Mapping[str, tuple[str, ...]] = {
    "contract-observation": ("future-contract-catalog",),
}


def _legacy_ids_for(capability_id: str) -> tuple[str, ...]:
    return tuple(
        sorted(
            alias
            for alias, target in CANONICAL_CAPABILITY_IDS.items()
            if target == capability_id and alias != capability_id
        )
    )


def _build_capability_registry() -> CapabilityDescriptorRegistry:
    schemas = {schema.capability_id: schema for schema in default_registry().schemas()}
    policies = dict(_CAPABILITY_POLICY)
    shapes = dict(_CAPABILITY_SHAPES)
    derived = dict(_CAPABILITY_DERIVED_FROM)
    for table in (policies, shapes, derived):
        table.pop("contract-observation")
    policies["future-contract-catalog"] = CapabilityPolicy(
        authority_governed=True,
        derived_demands=(DerivedDemandRule("future-bar", relation="catalog_to_future_bar"),),
    )
    policies["execution-terms"] = CapabilityPolicy(
        authority_governed=True,
        provider_flags=ProviderPolicyFlags(requires_published_revision=True),
        policy_rules=(
            PolicyRule(PolicyPredicate(instrument_kind="futures"), role="futures_terms"),
        ),
    )
    shapes["execution-terms"] = _DAY_ONLY
    derived["future-bar"] = ("future-contract-catalog",)
    expected = set(schemas)
    for name, table in (
        ("policy", policies),
        ("shape", shapes),
    ):
        if set(table) != expected:
            missing = sorted(expected - set(table))
            extra = sorted(set(table) - expected)
            raise RowProviderError(
                f"capability descriptor {name} table mismatch: missing={missing}, extra={extra}"
            )
    if set(_CAPABILITY_INTERVALS) - expected or set(derived) - expected:
        raise RowProviderError("capability descriptor names an unknown capability")
    descriptors = {}
    for capability_id, schema in schemas.items():
        policy = policies[capability_id]
        interval = _CAPABILITY_INTERVALS.get(capability_id, _NON_MINUTE)
        if policy.minute != interval.minute:
            raise RowProviderError(
                f"capability {capability_id!r} minute policy and interval rule disagree"
            )
        descriptors[capability_id] = CapabilityDescriptor(
            capability_id=capability_id,
            schema=schema,
            interval_rule=interval,
            demand_shape=shapes[capability_id],
            policy=policy,
            legacy_capability_ids=_legacy_ids_for(capability_id),
            derived_from=derived.get(capability_id, ()),
        )
    return CapabilityDescriptorRegistry(descriptors)


def default_registry() -> SchemaRegistry:
    """The registry DAL supplies: one schema per capability id it owns."""
    registry = SchemaRegistry()
    registry.register(DAILY_BARS)
    registry.register(LOCAL_DAILY)
    for schema in (
        *FUTURES_V2_SCHEMAS,
        CORPORATE_ACTION,
        SECURITY_STATUS,
        TRADING_CALENDAR,
        EXECUTION_COSTS,
        CONTRACT_BARS_5M,
        SPOT_BAR_MINUTE,
        CONTRACT_AUTHORITY,
        INDEX_CONSTITUENTS,
        MEMBER_POSITIONS,
        FUTURES_OPEN_SCHEMA,
    ):
        registry.register(
            schema,
            review=CapabilityReview(
                capability_id=schema.capability_id,
                projected_from=(),
                kind="fact",
                field_pit={
                    name: (
                        "required when amount is present; otherwise not applicable"
                        if schema.capability_id == "future-bar" and name == "amount_basis"
                        else "required for estimated amount; otherwise not applicable"
                        if schema.capability_id == "future-bar"
                        and name in CONTRACT_DAY.conditional_fields
                        else "known_at: actual provider-evidenced availability of this event field"
                        if schema is CORPORATE_ACTION and name in schema.pit_fields
                        else "known_at: provider publication time for this observation"
                        if name in schema.pit_fields
                        else "availability: provided with the row at its publication time"
                    )
                    for name in schema.fields
                },
            ),
        )
    for capability in sorted(CRYPTO_HISTORY_IDS):
        registry.register(
            CapabilitySchema(capability, "1", fields=("record",)),
            review=CapabilityReview(
                capability_id=capability,
                projected_from=(),
                kind="fact",
                field_pit={"record": "requires independent source, row and field clocks"},
            ),
        )
    return registry


@cache
def _capability_registry() -> CapabilityDescriptorRegistry:
    return _build_capability_registry()


def default_capability_registry(
    *, declared: Mapping[str, Any] | Any | None = None
) -> CapabilityDescriptorRegistry:
    """The public descriptor registry: built-ins plus optional provider declarations."""
    registry = _capability_registry()
    if declared is None:
        return registry
    return registry.with_declarations(declared)


_DEFAULT_ROW_POLICY = CapabilityPolicy()


def _row_policy(capability_id: str) -> CapabilityPolicy:
    """Schema-only extensions retain ordinary row handling unless a descriptor opts in."""
    descriptor = default_capability_registry().descriptors_by_id.get(capability_id)
    return descriptor.policy if descriptor is not None else _DEFAULT_ROW_POLICY


def capability_descriptor(
    capability_id: str, *, declared: Mapping[str, Any] | Any | None = None
) -> CapabilityDescriptor:
    """Look up one capability descriptor; reject retired and undeclared unknown IDs."""
    return default_capability_registry(declared=declared).for_capability(capability_id)


def capability_descriptor_for_receipt(
    capability_id: str, *, declared: Mapping[str, Any] | Any | None = None
) -> CapabilityDescriptor:
    """Resolve a historical or canonical receipt identity to its descriptor for reads."""
    return default_capability_registry(declared=declared).for_receipt(capability_id)


def capability_descriptors(
    *, declared: Mapping[str, Any] | Any | None = None
) -> tuple[CapabilityDescriptor, ...]:
    """Return every canonical capability descriptor in ID order."""
    return default_capability_registry(declared=declared).descriptors()


def validate_capability_id(capability_id: object, *, declared: Any | None = None) -> str:
    """Validate a new configuration, demand or admission capability ID."""
    return default_capability_registry(declared=declared).validate(capability_id)


def resolve_capability_id(capability_id: object, *, declared: Any | None = None) -> str:
    """Resolve a canonical or declared capability ID, rejecting retired and unknown values."""
    return validate_capability_id(capability_id, declared=declared)


def validate_capability_keys(
    keys: Mapping[str, Any] | Any,
    *,
    declared: Any | None = None,
    label: str | None = None,
) -> tuple[str, ...]:
    """Validate each capability key in a mapping or iterable of IDs."""
    registry = default_capability_registry(declared=declared)
    values: Any
    if isinstance(keys, Mapping):
        values = keys.keys()
    elif isinstance(keys, (str, bytes)):
        values = (keys,)
    else:
        values = keys
    result: list[str] = []
    for value in values:
        try:
            result.append(registry.validate(value))
        except ValueError as exc:
            if label is not None:
                raise ValueError(f"{exc} in {label}") from None
            raise
    return tuple(result)


def collect_capability_declarations(source: Any) -> dict[str, Any]:
    """Collect capability declarations from registrations, specs, modules or mappings."""
    return _collect_row_declarations(source)


def render_directory() -> str:
    """Render the official capability table from the default registry."""
    lines = ["| Capability | Version | Fields and point-in-time rules |", "| --- | --- | --- |"]
    for schema in default_registry().schemas():
        fields = ", ".join(
            f"`{name}`"
            + (
                " (independent source, row and field clocks)"
                if schema.capability_id in CRYPTO_HISTORY_IDS
                else " (known_at)"
                if name in schema.pit_fields
                else " (with row)"
            )
            for name in schema.fields
        )
        lines.append(f"| `{schema.capability_id}` | `{schema.schema_version}` | {fields} |")
    return "\n".join(lines)


def installed_support(
    registrations: Mapping[str, BatchProviderRegistration],
) -> dict[str, list[dict[str, object]]]:
    """Describe only capability declarations in the supplied discovery result."""
    result: dict[str, list[dict[str, object]]] = {
        schema.capability_id: [] for schema in default_registry().schemas()
    }
    for name, registration in sorted(registrations.items()):
        if getattr(registration.provider, "legacy_adapter", None):
            continue
        row_spec = getattr(registration.provider, "row_spec", None)
        for capability in registration.capabilities:
            if capability not in result:
                continue
            if any(
                schema.capability_id == capability
                and schema.schema_version != registration.capabilities[capability].schema_version
                for schema in FUTURES_V2_SCHEMAS
            ):
                continue
            item: dict[str, object] = {"provider": name}
            intervals = getattr(row_spec, "supported_intervals", None)
            if intervals is None:
                intervals = getattr(registration.provider, "supported_intervals", None)
            if intervals:
                item["intervals"] = list(intervals)
            result[capability].append(item)
    return result
