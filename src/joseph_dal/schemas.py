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
    # v2 stores rows in DAL's partitioned layout; v1 revisions used a whole-file JSON layout.
    schema_version="local-daily-v2",
    # A researcher function chooses its own value columns, so they travel as one
    # canonical JSON object; the cell keys (symbol, day) stay typed columns.
    fields=("payload",),
    pit_fields=(),
)


def default_registry() -> SchemaRegistry:
    """The registry DAL supplies: one schema per capability id it owns."""
    registry = SchemaRegistry()
    registry.register(DAILY_BARS)
    registry.register(LOCAL_DAILY)
    return registry
