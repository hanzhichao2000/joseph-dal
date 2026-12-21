"""DAL-owned capability schemas: one row schema per capability id.

Schemas live here, not in providers. A provider references a capability id; DAL
supplies the schema version. The registry is the single place new capabilities
enter — adding one requires the recorded review the schema-gate spec describes.
"""

from __future__ import annotations

import json
from collections.abc import Mapping

from joseph_dal.row_provider import CapabilitySchema, SchemaRegistry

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
)


AMOUNT_BASES = ("vendor_reported", "estimated")
# Estimated amount = volume (lots) x multiplier x (high + low + close) / 3.
AMOUNT_ESTIMATOR_ID = "typical_price_notional"
AMOUNT_ESTIMATOR_VERSION = "1"
AMOUNT_ESTIMATOR_INPUTS = ("volume", "multiplier", "high", "low", "close")

MISSING_REASONS = ("missing", "unsupported")


def encode_missing(diagnostics: Mapping[str, str] | None) -> str | None:
    """Encode missing-field diagnostics as the ``missing`` value; None when none are missing."""
    if not diagnostics:
        return None
    bad = {name: reason for name, reason in diagnostics.items() if reason not in MISSING_REASONS}
    if bad:
        raise ValueError(f"missing reasons must be one of {MISSING_REASONS}: {bad}")
    return json.dumps(dict(diagnostics), sort_keys=True, separators=(",", ":"))


def decode_missing(value: str | None) -> dict[str, str]:
    """Decode a ``missing`` value; absent diagnostics decode to an empty mapping."""
    return {} if value is None else dict(json.loads(value))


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
        # Canonical JSON text of {field: "missing" | "unsupported"} for fields the provider
        # cannot supply, or None when nothing is missing. Never an empty mapping: Parquet
        # cannot store one and per-partition struct types would differ.
        "missing",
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
    ):
        registry.register(schema)
    return registry
