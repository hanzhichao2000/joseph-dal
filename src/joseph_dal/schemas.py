"""DAL supplies the schema version for each capability referenced by a provider."""

from __future__ import annotations

from collections.abc import Mapping
from typing import TYPE_CHECKING

if TYPE_CHECKING:
    from joseph_dal.batch import BatchProviderRegistration

from joseph_dal.row_provider import CapabilityReview, CapabilitySchema, SchemaBump, SchemaRegistry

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
    fields=_BAR_FIELDS,
    pit_fields=("open", "high", "low", "close", "volume"),
)

SPOT_BAR_MINUTE = CapabilitySchema(
    capability_id="spot-bar-minute",
    schema_version="1",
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
)


def default_registry() -> SchemaRegistry:
    """The registry DAL supplies: one schema per capability id it owns."""
    registry = SchemaRegistry()
    registry.register(DAILY_BARS)
    registry.register(LOCAL_DAILY)
    for schema in (
        CONTRACT_DAY,
        CORPORATE_ACTION,
        CONTRACT_CATALOG,
        TRADING_CALENDAR,
        EXECUTION_COSTS,
        CONTRACT_OBSERVATION,
        CONTRACT_BARS_5M,
        SPOT_BAR_MINUTE,
        CONTRACT_AUTHORITY,
        INDEX_CONSTITUENTS,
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
    return registry


def render_directory() -> str:
    """Render the official capability table from the default registry."""
    lines = ["| Capability | Version | Fields and point-in-time rules |", "| --- | --- | --- |"]
    for schema in default_registry().schemas():
        fields = ", ".join(
            f"`{name}`" + (" (known_at)" if name in schema.pit_fields else " (with row)")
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
            item: dict[str, object] = {"provider": name}
            intervals = getattr(row_spec, "supported_intervals", None)
            if intervals is None:
                intervals = getattr(registration.provider, "supported_intervals", None)
            if intervals:
                item["intervals"] = list(intervals)
            result[capability].append(item)
    return result
