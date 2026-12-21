"""DAL-owned capability schemas: one row schema per capability id.

Schemas live here, not in providers. A provider references a capability id; DAL
supplies the schema version. The registry is the single place new capabilities
enter — adding one requires the recorded review the schema-gate spec describes.
"""

from __future__ import annotations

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
    schema_version="local-daily-v1",
    # The function-backed source is open-field: a researcher function declares its own
    # value columns. Only the cell keys are fixed. Re-expressing it on the partitioned
    # store is deferred until the registry supports open-field schemas.
    fields=("value",),
    pit_fields=(),
)


def default_registry() -> SchemaRegistry:
    """The registry DAL supplies: one schema per capability id it owns."""
    registry = SchemaRegistry()
    registry.register(DAILY_BARS)
    registry.register(LOCAL_DAILY)
    return registry
