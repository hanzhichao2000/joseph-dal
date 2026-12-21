from dataclasses import replace
from datetime import date
from types import ModuleType

import pytest

from joseph_dal.batch import discover_batch_providers
from joseph_dal.coverage import CoverageCell
from joseph_dal.exceptions import ProviderDiscoveryError
from joseph_dal.row_provider import CapabilitySchema, RowProviderSpec, SchemaRegistry


def spec():
    return RowProviderSpec(
        provider_id="rows",
        capability_id="daily_bars",
        fields=("close",),
        pit_fields=("close",),
        cell_key=lambda row: CoverageCell("daily_bars", date.fromisoformat(row["day"]), "X"),
        fetch=lambda cells: (),
    )


def schemas():
    registry = SchemaRegistry()
    registry.register(
        CapabilitySchema(
            capability_id="daily_bars", schema_version="1", fields=("close",), pit_fields=("close",)
        )
    )
    return registry


def module_with(entries):
    module = ModuleType("discovery_fixture")
    vars(module)["DAL_PROVIDERS"] = entries
    return module


def test_row_provider_spec_is_discovered_and_wrapped():
    registrations = discover_batch_providers(
        [module_with({"rows": spec()})], controlled=True, schemas=schemas()
    )
    registration = registrations["rows"]
    declaration = registration.capabilities["daily_bars"]
    assert declaration.schema_version == "1"
    assert declaration.source == "rows"
    assert registration.provider.provider_id == "rows"


def test_row_provider_spec_requires_a_schema_registry():
    with pytest.raises(ProviderDiscoveryError, match="schema registry"):
        discover_batch_providers([module_with({"rows": spec()})], controlled=True)


def test_class_with_both_fetch_and_acquire_is_refused():
    class Both:
        provider_id = "planted"
        transports = ("live",)
        capabilities = ()

        def fetch(self, cells):
            return ()

        def acquire(self, cells, *, target_dir):
            return ()

    with pytest.raises(ProviderDiscoveryError, match="'planted' exposes both fetch and acquire"):
        discover_batch_providers([module_with({"planted": Both})], controlled=True)


def test_name_collision_between_class_and_spec_is_refused():
    class Full:
        provider_id = "rows"
        transports = ("file",)
        capabilities = ()

    with pytest.raises(ProviderDiscoveryError, match="conflicting"):
        discover_batch_providers(
            [module_with({"rows": Full}), module_with({"rows": spec()})],
            controlled=True,
            schemas=schemas(),
        )


def test_registration_carries_cache_default():
    registration = discover_batch_providers(
        [module_with({"rows": spec()})], controlled=True, schemas=schemas()
    )["rows"]
    assert registration.cache_default is True
    off = discover_batch_providers(
        [module_with({"rows": replace(spec(), cache_default=False)})],
        controlled=True,
        schemas=schemas(),
    )["rows"]
    assert off.cache_default is False
