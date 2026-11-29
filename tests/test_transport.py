from __future__ import annotations

from importlib.metadata import EntryPoint

import pytest

from joseph_dal import host
from joseph_dal.exceptions import LiveTransportRefused


class Distribution:
    def __init__(self):
        self.metadata = {"Name": "example-provider"}
        self.version = "1.0"


class Entry:
    def __init__(self, name, value, events):
        self.name = name
        self.value = value
        self.group = "joseph_dal.providers"
        self.dist = Distribution()
        self.events = events

    def load(self):
        self.events.append("load")
        return self.events.append


@pytest.mark.parametrize("policy, gap", [("bad", "dispatch"), ("live", "bad")])
def test_invalid_policy_rejected_before_entry_point_enumeration(monkeypatch, policy, gap):
    def forbidden(**kwargs):
        pytest.fail("entry points enumerated before policy validation")

    monkeypatch.setattr(host, "entry_points", forbidden)
    with pytest.raises(ValueError):
        host.discover_providers(read_policy=policy, on_gap=gap)


@pytest.mark.parametrize("transport", [None, ("live",), ("live", "file"), ()])
def test_strict_local_rejects_untrusted_or_non_file_before_load(monkeypatch, transport):
    events = []
    ep = Entry("example", "example:Provider", events)
    monkeypatch.setattr(host, "entry_points", lambda group: [ep])
    key = ("example-provider", "1.0", ep.group, ep.name, ep.value)
    registrations = {} if transport is None else {key: transport}
    with pytest.raises(LiveTransportRefused):
        host.discover_providers(read_policy="strict_local", transport_registry=registrations)
    assert events == []


def test_strict_local_loads_only_exact_registered_file_provider(monkeypatch, fake_provider):
    events = []
    ep = Entry("example", "example:Provider", events)
    ep.load = lambda: (events.append("load"), fake_provider)[1]
    monkeypatch.setattr(host, "entry_points", lambda group: [ep])
    key = ("example-provider", "1.0", ep.group, ep.name, ep.value)
    assert host.discover_providers(
        read_policy="strict_local", transport_registry={key: ("file",)}
    ) == {"example": fake_provider}
    assert events == ["load"]


def test_strict_local_prechecks_all_entries_before_any_load(monkeypatch, fake_provider):
    events = []
    first = Entry("file", "example:File", events)
    first.load = lambda: (events.append("load"), fake_provider)[1]
    second = Entry("unknown", "example:Unknown", events)
    monkeypatch.setattr(host, "entry_points", lambda group: [first, second])
    key = ("example-provider", "1.0", first.group, first.name, first.value)
    with pytest.raises(LiveTransportRefused):
        host.discover_providers(read_policy="strict_local", transport_registry={key: ("file",)})
    assert events == []


def test_real_entry_point_without_distribution_is_untrusted(monkeypatch):
    ep = EntryPoint(name="example", value="missing:Provider", group="joseph_dal.providers")
    monkeypatch.setattr(host, "entry_points", lambda group: [ep])
    with pytest.raises(LiveTransportRefused):
        host.discover_providers(read_policy="strict_local", transport_registry={})


def test_admit_rejects_unknown_transports(fake_provider):
    fake_provider.transports = ()
    with pytest.raises(LiveTransportRefused):
        host.admit(fake_provider, "strict_local")
