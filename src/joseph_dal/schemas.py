"""DAL-owned capability schemas: one row schema per capability id.

Schemas live here, not in providers. A provider references a capability id; DAL
supplies the schema version. The registry is the single place new capabilities
enter: ``SchemaRegistry.register`` requires a ``CapabilityReview`` for any id not in
``ESTABLISHED_CAPABILITIES``, and ``SchemaRegistry.bump`` records the changed fields.
Shared schemas are added here once, with their review, and referenced by providers.
"""

from __future__ import annotations

from joseph_dal.row_provider import CapabilityReview, CapabilitySchema, SchemaBump, SchemaRegistry

DAILY_BARS = CapabilitySchema(
    capability_id="daily_bars",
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
)


LOCAL_DAILY = CapabilitySchema(
    capability_id="local-daily",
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
    capability_id="contract-day",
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
    ),
)

CONTRACT_CATALOG = CapabilitySchema(
    capability_id="contract-catalog",
    schema_version="1",
    fields=("product", "listing_date", "maturity_date"),
    pit_fields=("product", "listing_date", "maturity_date"),
)

TRADING_CALENDAR = CapabilitySchema(
    capability_id="trading_calendar",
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

CONTRACT_OBSERVATION = CapabilitySchema(
    capability_id="contract-observation",
    schema_version="1",
    fields=("open_interest", "volume", "close"),
    pit_fields=("open_interest", "volume", "close"),
)

_BAR_FIELDS = ("bar_timestamp", "instrument", "open", "high", "low", "close", "volume")

CONTRACT_BARS_5M = CapabilitySchema(
    capability_id="contract-bars-5m",
    schema_version="1",
    fields=_BAR_FIELDS,
    pit_fields=("open", "high", "low", "close", "volume"),
)

INDEX_BARS_5M = CapabilitySchema(
    capability_id="index-bars-5m",
    schema_version="1",
    fields=_BAR_FIELDS,
    pit_fields=("open", "high", "low", "close", "volume"),
)


# Authority rows retain per-field value, known-at and source evidence in ``fields``.
CONTRACT_AUTHORITY = CapabilitySchema(
    capability_id="contract-authority",
    schema_version="1",
    fields=("observed_at", "fields"),
    pit_fields=("observed_at", "fields"),
)

# Membership is the existing snapshot/change-series observation; weights are optional.
INDEX_CONSTITUENTS = CapabilitySchema(
    capability_id="index_constituents",
    schema_version="1",
    fields=("provider_code", "membership", "weights"),
    pit_fields=("membership", "weights"),
    conditional_fields=("weights",),
)


INDEX_BARS = CapabilitySchema(
    capability_id="index_bars",
    schema_version="1",
    fields=("open", "high", "low", "close", "volume", "amount"),
    pit_fields=("open", "high", "low", "close", "volume", "amount"),
)

MEMBER_POSITIONS = CapabilitySchema(
    capability_id="futures-member-positions",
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
    conditional_fields=("report_at", "available_at", "availability_evidence_sha256"),
)


def default_registry() -> SchemaRegistry:
    """The registry DAL supplies: one schema per capability id it owns."""
    registry = SchemaRegistry()
    registry.register(DAILY_BARS)
    registry.register(LOCAL_DAILY)
    for schema in (
        CONTRACT_DAY,
        CONTRACT_CATALOG,
        TRADING_CALENDAR,
        EXECUTION_COSTS,
        CONTRACT_OBSERVATION,
        CONTRACT_BARS_5M,
        INDEX_BARS_5M,
        CONTRACT_AUTHORITY,
        INDEX_CONSTITUENTS,
        INDEX_BARS,
        MEMBER_POSITIONS,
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
                        if schema is CONTRACT_DAY and name == "amount_basis"
                        else "required for estimated amount; otherwise not applicable"
                        if schema is CONTRACT_DAY and name in CONTRACT_DAY.conditional_fields
                        else "known_at: provider publication time for this observation"
                        if name in schema.pit_fields
                        else "availability: provided with the row at its publication time"
                    )
                    for name in schema.fields
                },
            ),
        )
    return registry
