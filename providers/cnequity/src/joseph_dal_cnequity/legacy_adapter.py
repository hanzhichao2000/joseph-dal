"""Read an independently pinned ETF bundle through DAL’s legacy adapter."""

from joseph_dal.batch import BatchProviderRegistration
from joseph_dal.legacy_adapter import LegacyAdapter, register_legacy_adapter

from .etf import ETF_CAPABILITY, ETF_SCHEMA
from .etf_replay import CnequityEtfDecoder


def register_etf_bundle_adapter() -> BatchProviderRegistration:
    """Register the existing ETF bundle decoder as a read-only legacy source."""
    return register_legacy_adapter(
        LegacyAdapter(
            adapter_id="cnequity-etf-parquet",
            provider_id="cnequity_etf_legacy",
            source="cnequity@0.25.0",
            schema_version=ETF_SCHEMA,
            capability_id=ETF_CAPABILITY,
            coverage=CnequityEtfDecoder.coverage,
            decode=lambda revision, cells: CnequityEtfDecoder.iter_events_scoped(
                revision, ETF_CAPABILITY, cells=cells
            ),
            receipt_name=f"{ETF_CAPABILITY}.revision.json",
        )
    )
