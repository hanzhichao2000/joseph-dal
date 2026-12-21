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


def test_factory_keeps_typed_inputs_and_rejects_invalid_identity():
    from dataclasses import replace
    from types import ModuleType

    from test_row_registration import make_spec, registry

    from joseph_dal.batch import discover_batch_providers
    from joseph_dal.row_provider import RowProviderFactory

    spec, calls = make_spec()
    admitted_revision = object()
    verifier = lambda value: value is admitted_revision

    def build(*, revision, verify):
        if revision is not admitted_revision or not verify(revision):
            raise ValueError("invalid revision")
        return replace(spec, source_identity="verified-source", cache_default=False)

    module = ModuleType("factory_fixture")
    module.DAL_PROVIDERS = {"fixture": RowProviderFactory("fixture", "daily_bars", build)}
    regs = discover_batch_providers(
        [module],
        schemas=registry(),
        provider_settings={"fixture": {"revision": admitted_revision, "verify": verifier}},
    )
    assert regs["fixture"].provider.row_spec.source == "verified-source"
    assert regs["fixture"].cache_default is False
    assert calls == []
    with pytest.raises(Exception, match="conflicting batch provider"):
        discover_batch_providers(
            [module, module],
            schemas=registry(),
            provider_settings={"fixture": {"revision": admitted_revision, "verify": verifier}},
        )
    module.DAL_PROVIDERS = {"fixture": RowProviderFactory("fixture", "contract-day", build)}
    with pytest.raises(Exception, match="fixture.*contract-day.*invalid spec"):
        discover_batch_providers(
            [module],
            schemas=registry(),
            provider_settings={"fixture": {"revision": admitted_revision, "verify": verifier}},
        )


@pytest.mark.parametrize("method", ["acquire", "export"])
def test_mixed_row_spec_rejected(method, monkeypatch):
    monkeypatch.setattr(RowProviderSpec, method, lambda *args: (), raising=False)
    with pytest.raises(ProviderDiscoveryError, match=f"both fetch and {method}"):
        discover_batch_providers([module_with({"rows": spec()})], schemas=schemas())


def test_factory_credentials_are_lazy_controlled_and_reserved(monkeypatch):
    from unittest.mock import Mock

    from joseph_api import AuthDeclaration

    from joseph_dal.row_provider import RowProviderFactory

    declaration = AuthDeclaration(provider="fixture", fields=("key",))
    resolver = Mock()
    monkeypatch.setattr("joseph_api.resolve_auth", resolver)

    def build(*, credentials):
        return replace(spec(), auth_source=lambda: credentials().auth_source.as_dict())

    factory = RowProviderFactory("rows", "daily_bars", build, credential_declaration=declaration)
    module = module_with({"rows": factory})
    with pytest.raises(ProviderDiscoveryError, match="host-managed"):
        discover_batch_providers(
            [module], schemas=schemas(), provider_settings={"rows": {"credentials": {}}}
        )
    reg = discover_batch_providers([module], schemas=schemas(), explicit={}, controlled=True)[
        "rows"
    ]
    resolver.assert_not_called()
    reg.provider.auth_source()
    reg.provider.auth_source()
    resolver.assert_called_once_with(declaration, registry=None, explicit={}, controlled=True)


def test_rejects_storage_before_factory_or_returned_spec_activation(monkeypatch):
    from joseph_dal.row_provider import RowProviderFactory

    def build():
        pytest.fail("factory called before validating selected providers")

    factory = RowProviderFactory("rows", "daily_bars", build)
    monkeypatch.setattr(RowProviderSpec, "storage_location_required", True, raising=False)
    other = replace(spec(), provider_id="other")
    for entries in ({"rows": factory, "other": other}, {"rows": replace(factory, create=spec)}):
        with pytest.raises(ProviderDiscoveryError, match="storage declaration"):
            discover_batch_providers([module_with(entries)], schemas=schemas())


def test_factory_cannot_resolve_credentials_at_discovery(monkeypatch):
    from joseph_api import AuthDeclaration

    from joseph_dal.row_provider import RowProviderFactory

    monkeypatch.setattr(
        "joseph_api.resolve_auth", lambda *a, **kw: pytest.fail("early credentials")
    )

    def build(*, credentials):
        credentials()
        return spec()

    factory = RowProviderFactory(
        "rows",
        "daily_bars",
        build,
        credential_declaration=AuthDeclaration(provider="fixture", fields=("key",)),
    )
    with pytest.raises(ProviderDiscoveryError, match="unavailable during discovery"):
        discover_batch_providers([module_with({"rows": factory})], schemas=schemas())
