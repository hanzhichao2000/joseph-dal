"""File-only batch factories over a caller-supplied immutable snapshot pin."""

from pathlib import Path

from joseph_dal.coverage import CoverageCell
from joseph_dal.lake_admission import LakeRows
from joseph_dal.lake_snapshot import snapshot_cell, snapshot_layout
from joseph_dal.row_provider import Row, RowProviderFactory, RowProviderSpec
from joseph_dal.schemas import default_registry


def _factory(capability: str) -> RowProviderFactory:
    name = "lake_" + capability.replace("-", "_")

    def create(*, root: str, pin: str, futures_v2: bool = False) -> RowProviderSpec:
        if not isinstance(root, str) or not root.strip() or not isinstance(pin, str):
            raise ValueError("lake requires a root and digest")
        if type(futures_v2) is not bool:
            raise ValueError("futures_v2 must be boolean")
        path = Path(root).resolve(strict=True)
        fields, interval = snapshot_layout(path, pin, capability, futures_v2=futures_v2)
        schema = default_registry(futures_v2=futures_v2).for_capability(capability)

        def key(row: Row) -> CoverageCell:
            return snapshot_cell(capability, row, futures_v2=futures_v2)

        return RowProviderSpec(
            provider_id=name,
            capability_id=capability,
            fields=fields,
            pit_fields=tuple(f for f in schema.pit_fields if f in fields),
            source_identity=f"{name}.{pin}",
            transports=("file",),
            supported_intervals=(interval,) if interval is not None else (),
            cell_key=key,
            fetch=LakeRows(path, pin),
        )

    return RowProviderFactory(name, capability, create)


lake_spot_bar = _factory("spot-bar")
lake_spot_bar_minute = _factory("spot-bar-minute")
lake_future_bar = _factory("future-bar")
lake_future_bar_minute = _factory("future-bar-minute")
lake_future_contract_catalog = _factory("future-contract-catalog")
lake_execution_terms = _factory("execution-terms")
lake_trading_calendar = _factory("trading-calendar")

DAL_PROVIDERS = {
    provider.provider_id: provider
    for provider in (
        lake_spot_bar,
        lake_spot_bar_minute,
        lake_future_bar,
        lake_future_bar_minute,
        lake_future_contract_catalog,
        lake_execution_terms,
        lake_trading_calendar,
    )
}
