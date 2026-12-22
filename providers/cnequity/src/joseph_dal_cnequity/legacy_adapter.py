"""Read original CNE pins through DAL's read-only legacy adapter."""

from collections.abc import Mapping
from dataclasses import replace
from functools import cache
from types import MappingProxyType
from typing import Any, cast

from joseph_dal.batch import BatchProviderRegistration
from joseph_dal.legacy_adapter import LegacyAdapter, register_legacy_adapter

from .daily_batch import CAPABILITY, RECEIPT, SCHEMA, SOURCE, CnequityDailyBatchProvider
from .derived_file import DerivedDailyBarsProvider
from .index_constituents import CnequityIndexConstituentsProvider


def _preserve(
    registration: BatchProviderRegistration, original: type[Any], *methods: str
) -> BatchProviderRegistration:
    provider = registration.provider
    if getattr(original, "single_revision", False):
        provider.single_revision = True
    if getattr(original, "published_only", False):
        provider.published_only = True
    original_declaration = original.capabilities[0]
    declaration = provider.capabilities[0].model_copy(
        update={"history_mode": original_declaration.history_mode}
    )
    provider.capabilities = (declaration,)
    for method in methods:
        setattr(provider, method, staticmethod(getattr(original, method)))
    return replace(
        registration, capabilities=MappingProxyType({declaration.capability_id: declaration})
    )


def _daily_configuration(config: Mapping[str, Any]) -> dict[str, Any]:
    """Translate canonical configuration keys without changing the original pin."""
    if not isinstance(config, Mapping):
        raise TypeError("daily configuration must be a mapping")
    dal = config.get("dal", {})
    if not isinstance(dal, Mapping):
        raise TypeError("daily DAL configuration must be a mapping")
    translated = dict(dal)
    for name in ("revisions", "expected_records"):
        values = dal.get(name, {})
        if not isinstance(values, Mapping):
            raise TypeError(f"daily {name} must be a mapping")
        copied = dict(values)
        if "spot-bar" in values:
            if CAPABILITY in values and values[CAPABILITY] != values["spot-bar"]:
                raise ValueError(f"conflicting daily {name} capability keys")
            copied[CAPABILITY] = values["spot-bar"]
        translated[name] = copied
    return {**config, "dal": translated}


def _validate_daily_universe(config: Mapping[str, Any]) -> bool:
    try:
        translated = _daily_configuration(config)
    except (TypeError, ValueError):
        return False
    return CnequityDailyBatchProvider.validate_daily_universe(translated)


def _verified_daily_terms(config: Mapping[str, Any]) -> Any:
    return CnequityDailyBatchProvider.verified_daily_terms(_daily_configuration(config))


def _daily_terms(config: Mapping[str, Any]) -> Any:
    listings, terms, _ = _verified_daily_terms(config)
    return listings, terms


@cache
def daily_adapter() -> BatchProviderRegistration:
    original = CnequityDailyBatchProvider
    registration = register_legacy_adapter(
        LegacyAdapter(
            adapter_id="cnequity-daily-source",
            provider_id=original.provider_id,
            source=SOURCE,
            schema_version=SCHEMA,
            capability_id=CAPABILITY,
            coverage=original.coverage,
            decode=lambda revision, cells: original.iter_events_scoped(
                revision, CAPABILITY, cells=cells
            ),
            receipt_name=RECEIPT,
        )
    )
    registration = _preserve(registration, original)
    registration.provider.validate_daily_universe = staticmethod(_validate_daily_universe)
    registration.provider.daily_terms = staticmethod(_daily_terms)
    registration.provider.verified_daily_terms = staticmethod(_verified_daily_terms)
    return registration


@cache
def calendar_adapter() -> BatchProviderRegistration:
    from . import CnequityCalendarBatchProvider

    original = CnequityCalendarBatchProvider
    registration = register_legacy_adapter(
        LegacyAdapter(
            adapter_id="cnequity-calendar-source",
            provider_id=original.provider_id,
            source="cnequity@0.25.0",
            schema_version="cne-contract-0.25.0",
            capability_id="trading_calendar",
            coverage=original.coverage,
            decode=lambda revision, cells: original.iter_events_scoped(
                revision, "trading_calendar", cells=cells
            ),
            receipt_name=original.receipt_name,
        )
    )
    return _preserve(registration, original)


@cache
def derived_daily_adapter() -> BatchProviderRegistration:
    original = DerivedDailyBarsProvider
    registration = register_legacy_adapter(
        LegacyAdapter(
            adapter_id="derived-daily-source",
            provider_id=original.provider_id,
            source=original.source,
            schema_version="1",
            capability_id=original.capability,
            coverage=original.coverage,
            decode=lambda revision, cells: original.iter_events_scoped(
                revision, original.capability, cells=cells
            ),
            receipt_name=original.receipt_name,
        )
    )
    return _preserve(registration, original, "validate_cash_universe")


@cache
def index_constituents_adapter() -> BatchProviderRegistration:
    original = CnequityIndexConstituentsProvider
    declaration = original.capabilities[0]
    registration = register_legacy_adapter(
        LegacyAdapter(
            adapter_id="cnequity-index-constituents-source",
            provider_id=original.provider_id,
            source=declaration.source,
            schema_version=declaration.schema_version,
            capability_id=declaration.capability_id,
            coverage=original.coverage,
            decode=lambda revision, cells: (
                event
                for event in cast(Any, original.iter_events(revision, declaration.capability_id))
                if event[0] in cells
            ),
            receipt_name=original.receipt_name,
        )
    )
    return _preserve(registration, original)
