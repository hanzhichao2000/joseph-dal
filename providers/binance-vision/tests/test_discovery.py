"""All registrations remain independently discoverable without live transport."""

import socket
from types import ModuleType

import joseph_dal_binance_vision as plugin
import pytest

from joseph_dal.batch import discover_batch_providers
from joseph_dal.host import ProviderDiscoveryError
from joseph_dal.schemas import default_registry


def test_joint_discovery_and_selected_discovery(monkeypatch):
    def denied(*args, **kwargs):
        raise AssertionError("discovery attempted a network call")

    monkeypatch.setattr(socket, "create_connection", denied)
    registrations = discover_batch_providers([plugin], schemas=default_registry())
    assert set(registrations) == set(plugin.DAL_PROVIDERS)
    assert len(registrations) == 6
    assert len({x.capability_id for x in plugin.DAL_PROVIDERS.values()}) == 6
    assert set(
        discover_batch_providers(
            [plugin], schemas=default_registry(), provider_ids={"binance-vision-spot-minute"}
        )
    ) == {"binance-vision-spot-minute"}


def test_duplicate_ids_are_rejected():
    duplicate = ModuleType("duplicate")
    duplicate.DAL_PROVIDERS = plugin.DAL_PROVIDERS
    with pytest.raises(ProviderDiscoveryError, match="conflicting"):
        discover_batch_providers([plugin, duplicate])


def test_shared_pair_callback_can_be_injected_through_settings():
    from functools import partial

    from joseph_dal_binance_vision.spot import fetch_paired_spot

    pair = partial(fetch_paired_spot, fetch=lambda url: b"")
    ids = {"binance-vision-spot-minute", "binance-vision-spot-trades"}
    registrations = discover_batch_providers(
        [plugin],
        schemas=default_registry(),
        provider_ids=ids,
        provider_settings={name: {"fetch_pair": pair} for name in ids},
    )
    assert all(reg.provider.row_spec.fetch_pair is pair for reg in registrations.values())
