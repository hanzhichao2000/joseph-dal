from __future__ import annotations

import json
from datetime import UTC, date, datetime, time
from hashlib import sha256
from importlib.metadata import EntryPoint, EntryPoints, PackageNotFoundError
from types import SimpleNamespace

import pytest
from joseph_api import AuthDeclaration
from test_preflight import CELL, OTHER, revision

from joseph_dal import (
    PROVIDER_ENTRY_POINT_GROUP,
    CapabilityDeclaration,
    CoverageCell,
    DalHostError,
    LiveTransportRefused,
    ProviderDiscoveryError,
    UnsupportedDemand,
    discover_batch_providers,
    host,
    select_preflight,
)
from joseph_dal.coverage import Coverage
from joseph_dal.preflight import GapError
from joseph_dal.streaming import open_stream


def _namespace(cache, provider):
    return cache / f"provider-{sha256(provider.encode('ascii')).hexdigest()}"


def _publish(directory, source, cells):
    directory.mkdir(parents=True, exist_ok=True)
    days = sorted(cell.day.isoformat() for cell in cells)
    pin = revision(directory / f"{source}-{'-'.join(days)}", days, source=source)
    (pin.root / "receipt.json").write_text(pin.receipt)
    return pin.root


@pytest.fixture
def plugins(monkeypatch):
    calls = []

    class Preferred:
        provider_id = "preferred"
        transports = ("live",)
        capabilities = (
            CapabilityDeclaration(
                capability_id="daily",
                source="preferred",
                schema_version="1",
                history_mode="by_date",
            ),
        )
        auth = AuthDeclaration("preferred", ("token",))

        def __init__(self, credentials):
            calls.append((self.provider_id, "constructor"))
            calls.append((self.provider_id, "authentication"))

        @staticmethod
        def compatible(revision):
            return True

        @staticmethod
        def closed_week_before():
            return date(2024, 1, 8)

        @classmethod
        def coverage(cls, revision):
            cells = (cell for cell, _, _ in cls.iter_events(revision, "daily"))
            return Coverage(cls.capabilities[0].source, "1", frozenset(cells), True)

        @staticmethod
        def iter_events(revision, capability):
            with revision.open_verified("data") as payload:
                for value in json.load(payload):
                    day = date.fromisoformat(value)
                    yield (
                        CoverageCell(capability, day, "A"),
                        datetime.combine(day, time(), UTC),
                        value,
                    )

        def acquire(self, demand, *, target_dir):
            calls.append((self.provider_id, demand))
            return [_publish(target_dir, self.capabilities[0].source, demand)]

    class Secondary(Preferred):
        provider_id = "secondary"
        capabilities = (Preferred.capabilities[0].model_copy(update={"source": "secondary"}),)

    def _distribute(name):
        by_package = {"preferred": Preferred, "secondary": Secondary, "duplicate": Preferred}
        if name == "malformed":
            entry = EntryPoint("../escape", "fixture:malformed", PROVIDER_ENTRY_POINT_GROUP)
            return SimpleNamespace(entry_points=EntryPoints([entry]))
        if name not in by_package:
            raise PackageNotFoundError(name)
        cls = by_package[name]
        entry = EntryPoint(cls.provider_id, f"fixture:{name}", PROVIDER_ENTRY_POINT_GROUP)
        return SimpleNamespace(entry_points=EntryPoints([entry]))

    def _load(entry):
        calls.append((entry.name, "load"))
        return Preferred if entry.name == "preferred" else Secondary

    def _resolve_auth(*args, **kwargs):
        calls.append(("preferred", "credentials"))
        return object()

    monkeypatch.setattr(host, "distribution", _distribute)
    monkeypatch.setattr(EntryPoint, "load", _load)
    monkeypatch.setattr(host, "resolve_auth", _resolve_auth)
    return Preferred, calls


def test_scope_selection_validates_metadata_before_loading(plugins):
    _, calls = plugins
    with pytest.raises(ProviderDiscoveryError, match="not installed"):
        discover_batch_providers(["preferred", "missing"])
    with pytest.raises(ProviderDiscoveryError, match="conflicting registration"):
        discover_batch_providers(["preferred", "duplicate"])
    with pytest.raises(ProviderDiscoveryError, match="invalid batch provider ID"):
        discover_batch_providers(["preferred", "malformed"])
    assert calls == []
    assert set(discover_batch_providers(["preferred"])) == {"preferred"}
    assert calls == [("preferred", "load")]


def test_preferred_gap_wins_over_secondary_cache_and_warm_stays_offline(plugins, tmp_path):
    _, calls = plugins
    cache = tmp_path / "cache"
    cache.mkdir()
    _publish(_namespace(cache, "preferred"), "preferred", {CELL})
    _publish(_namespace(cache, "secondary"), "secondary", {CELL, OTHER})
    providers = discover_batch_providers(["preferred", "secondary"])
    calls.clear()

    def run(directory):
        source, result = select_preflight(
            {CELL, OTHER},
            ["preferred", "secondary"],
            providers,
            cache_dir=cache,
            work_dir=tmp_path / directory,
        )
        assert source == "preferred"
        return result

    cold = run("cold")
    assert calls == [
        ("preferred", "credentials"),
        ("preferred", "constructor"),
        ("preferred", "authentication"),
        ("preferred", frozenset({OTHER})),
    ]
    calls.clear()
    warm = run("warm")
    stream = open_stream(warm.revisions, "daily")
    try:
        assert list(iter(stream.next, None)) == ["2024-01-02", "2024-01-03"]
    finally:
        stream.close()
    assert calls == []
    assert cold.manifest["revisions"] == warm.manifest["revisions"]

    source, replay = select_preflight(
        {CELL, OTHER},
        ["preferred"],
        providers,
        work_dir=tmp_path / "replay",
        manifest=cold.manifest,
    )
    assert source == "preferred"
    assert replay.manifest["revisions"] == warm.manifest["revisions"]
    assert calls == []
    with pytest.raises(LiveTransportRefused):
        providers["preferred"].activate("strict_local")
    with pytest.raises(ValueError, match="explicit replay"):
        select_preflight(
            {CELL, OTHER},
            ["preferred"],
            providers,
            work_dir=tmp_path / "ambiguous",
            manifest=cold.manifest,
            cache_dir=cache,
        )
    assert calls == []


@pytest.mark.parametrize("failure", [UnsupportedDemand, GapError, TimeoutError, PermissionError])
def test_fallback_only_on_explicit_unavailability(plugins, tmp_path, monkeypatch, failure):
    preferred, calls = plugins
    cache = tmp_path / "cache"
    cache.mkdir()
    _publish(_namespace(cache, "preferred"), "preferred", {CELL})
    _publish(_namespace(cache, "secondary"), "secondary", {CELL, OTHER})

    def unavailable(self, demand, **kwargs):
        calls.append((self.provider_id, demand))
        raise failure(demand)

    monkeypatch.setattr(preferred, "acquire", unavailable)
    providers = discover_batch_providers(["preferred", "secondary"])

    def run():
        return select_preflight(
            {CELL, OTHER},
            ["preferred", "secondary"],
            providers,
            cache_dir=cache,
            work_dir=tmp_path / "run",
        )

    if failure in (UnsupportedDemand, GapError):
        source, result = run()
        assert source == "secondary"
        assert {revision.revision.record.source for revision in result.revisions} == {"secondary"}
    else:
        with pytest.raises(DalHostError, match=f"failed acquisition \\({failure.__name__}\\)"):
            run()
    assert calls[-1] == ("preferred", frozenset({OTHER}))


def test_invalid_cached_provider_payload_does_not_fall_through(plugins, tmp_path, monkeypatch):
    preferred, calls = plugins

    def invalid(revision):
        raise ValueError("sensitive input details")

    monkeypatch.setattr(preferred, "coverage", staticmethod(invalid))
    cache = tmp_path / "cache"
    cache.mkdir()
    _publish(_namespace(cache, "preferred"), "preferred", {CELL})
    providers = discover_batch_providers(["preferred", "secondary"])
    calls.clear()
    with pytest.raises(DalHostError, match="failed coverage check") as error:
        select_preflight(
            {CELL},
            ["preferred", "secondary"],
            providers,
            cache_dir=cache,
            work_dir=tmp_path / "run",
        )
    assert "sensitive input details" not in str(error.value)
    assert calls == []


def test_provider_ids_cannot_claim_other_providers_cache(plugins, tmp_path, monkeypatch):
    preferred, calls = plugins
    monkeypatch.setattr(preferred, "acquire", lambda *args, **kwargs: [])
    providers = discover_batch_providers(["preferred", "secondary"])
    secondary = providers["secondary"].provider
    monkeypatch.setattr(secondary, "capabilities", preferred.capabilities)
    providers = discover_batch_providers(["preferred", "secondary"])
    calls.clear()
    cache = tmp_path / "cache"
    secondary_revision = _publish(_namespace(cache, "secondary"), "preferred", {CELL})

    source, result = select_preflight(
        {CELL}, ["preferred", "secondary"], providers, work_dir=tmp_path / "run", cache_dir=cache
    )

    assert source == "secondary"
    assert result.manifest["revisions"][0]["root"] == str(secondary_revision)
    assert calls == [
        ("preferred", "credentials"),
        ("preferred", "constructor"),
        ("preferred", "authentication"),
    ]


def test_cache_namespace_refuses_symlink_before_activation(plugins, tmp_path):
    _, calls = plugins
    cache = tmp_path / "cache"
    cache.mkdir()
    target = tmp_path / "other-namespace"
    _publish(target, "preferred", {CELL})
    _namespace(cache, "preferred").symlink_to(target, target_is_directory=True)
    providers = discover_batch_providers(["preferred"])
    calls.clear()

    with pytest.raises(DalHostError, match="cache namespace must be a real directory"):
        select_preflight(
            {CELL}, ["preferred"], providers, work_dir=tmp_path / "run", cache_dir=cache
        )
    assert calls == []


def test_acquired_revision_order_matches_warm_cache(plugins, tmp_path, monkeypatch):
    preferred, _ = plugins

    def reversed_revisions(self, demand, *, target_dir):
        return [_publish(target_dir, "preferred", {cell}) for cell in (OTHER, CELL)]

    monkeypatch.setattr(preferred, "acquire", reversed_revisions)
    providers = discover_batch_providers(["preferred"])
    cache = tmp_path / "cache"
    results = [
        select_preflight(
            {CELL, OTHER}, ["preferred"], providers, work_dir=tmp_path / run, cache_dir=cache
        )[1]
        for run in ("cold", "warm")
    ]
    assert results[0].manifest["revisions"] == results[1].manifest["revisions"]


def test_acquisition_cannot_replace_retained_cells(plugins, tmp_path, monkeypatch):
    preferred, _ = plugins
    cache = tmp_path / "cache"
    _publish(_namespace(cache, "preferred"), "preferred", {CELL})

    def overlapping_revision(self, demand, *, target_dir):
        return [_publish(target_dir, "preferred", {CELL, OTHER})]

    monkeypatch.setattr(preferred, "acquire", overlapping_revision)
    providers = discover_batch_providers(["preferred"])
    with pytest.raises(ValueError, match="acquired revision overlaps retained coverage"):
        select_preflight(
            {CELL, OTHER}, ["preferred"], providers, work_dir=tmp_path / "run", cache_dir=cache
        )
