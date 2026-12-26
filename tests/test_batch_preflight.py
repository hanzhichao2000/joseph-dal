from __future__ import annotations

import json
from datetime import UTC, date, datetime, time
from hashlib import sha256
from types import ModuleType

import pytest
from joseph_api import AuthDeclaration
from test_preflight import CELL, OTHER, revision

from joseph_dal import (
    CapabilityDeclaration,
    CoverageCell,
    DalHostError,
    LiveTransportRefused,
    ProviderDiscoveryError,
    UnsupportedDemand,
    cache_publication_hook,
    discover_batch_providers,
    host,
    resolve_cache_root,
    select_preflight,
)
from joseph_dal.coverage import Coverage
from joseph_dal.preflight import GapError
from joseph_dal.streaming import open_stream


def _module(name, providers):
    module = ModuleType(name)
    module.DAL_PROVIDERS = providers
    return module


def _namespace(cache, provider):
    return cache / f"provider-{sha256(provider.encode('ascii')).hexdigest()}"


def _publish(directory, source, cells):
    directory.mkdir(parents=True, exist_ok=True)
    days = sorted(cell.day.isoformat() for cell in cells)
    pin = revision(directory / f"{source}-{'-'.join(days)}", days, source=source)
    (pin.root / "receipt.json").write_text(pin.receipt)
    return pin.root


def test_cache_root_default_and_override(tmp_path, monkeypatch):
    monkeypatch.setenv("HOME", str(tmp_path / "home"))
    monkeypatch.delenv("XDG_CACHE_HOME", raising=False)
    assert resolve_cache_root() == tmp_path / "home" / ".cache" / "joseph-dal"
    monkeypatch.setenv("XDG_CACHE_HOME", str(tmp_path / "xdg"))
    assert resolve_cache_root() == tmp_path / "xdg" / "joseph-dal"
    assert resolve_cache_root(tmp_path / "custom") == tmp_path / "custom"
    monkeypatch.setenv("XDG_CACHE_HOME", "relative")
    assert resolve_cache_root() == tmp_path / "home" / ".cache" / "joseph-dal"


def test_automatic_batch_uses_default_cache(tmp_path, monkeypatch, plugins):
    monkeypatch.setenv("XDG_CACHE_HOME", str(tmp_path / "xdg"))
    modules, calls = plugins
    cache = resolve_cache_root()
    _publish(_namespace(cache, "preferred"), "preferred", {CELL})
    providers = discover_batch_providers(modules)
    calls.clear()
    _, result = select_preflight({CELL}, ["preferred"], providers, work_dir=tmp_path / "run")
    assert result.manifest["status"] == "success"
    assert not calls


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

    def _resolve_auth(*args, **kwargs):
        calls.append(("preferred", "credentials"))
        return object()

    monkeypatch.setattr(host, "resolve_auth", _resolve_auth)
    modules = (
        _module("preferred_plugin", {"preferred": Preferred}),
        _module("secondary_plugin", {"secondary": Secondary}),
    )
    return modules, calls


def test_cache_index_respects_changing_expected_record(plugins, tmp_path):
    from joseph_dal.exceptions import RevisionVerificationError

    modules, _ = plugins
    cache = tmp_path / "cache"
    namespace = _namespace(cache, "preferred")
    namespace.mkdir(parents=True)
    first = revision(namespace / "first", [CELL.day.isoformat()], source="preferred")
    second = revision(namespace / "second", [CELL.day.isoformat()], source="preferred")
    for pin in (first, second):
        (pin.root / "receipt.json").write_text(pin.receipt)
    providers = discover_batch_providers(modules)

    def run(pin, **kwargs):
        return select_preflight(
            {CELL},
            ["preferred"],
            providers,
            work_dir=tmp_path / "run",
            expected_record=pin,
            persist_manifest=False,
            **kwargs,
        )[1]

    assert run(first.pin, revisions=(first.root,)).revisions[0].revision.record == first.pin
    assert run(first.pin, cache_dir=cache).revisions[0].revision.record == first.pin
    assert run(second.pin, cache_dir=cache).revisions[0].revision.record == second.pin
    with pytest.raises(RevisionVerificationError):
        run(second.pin, revisions=(first.root,))
    wrong = first.pin.model_copy(update={"source": "wrong"})
    with pytest.raises((GapError, RevisionVerificationError)):
        run(wrong, cache_dir=cache)


@pytest.mark.parametrize("order", [("irrelevant", "preferred"), ("preferred", "irrelevant")])
def test_irrelevant_provider_does_not_require_pin(plugins, tmp_path, order):
    modules, _ = plugins
    base = modules[0].DAL_PROVIDERS["preferred"]

    class Irrelevant(base):
        provider_id = "irrelevant"
        requires_expected_record = True
        capabilities = (base.capabilities[0].model_copy(update={"capability_id": "other"}),)

    cache = tmp_path / "cache"
    _publish(_namespace(cache, "preferred"), "preferred", {CELL})
    providers = discover_batch_providers(
        [modules[0], _module("irrelevant", {"irrelevant": Irrelevant})]
    )
    selected, result = select_preflight(
        {CELL}, order, providers, work_dir=tmp_path / "run", cache_dir=cache
    )
    assert selected == "preferred"
    assert result.revisions


def test_scope_selection_validates_module_metadata_without_activation(plugins):
    modules, calls = plugins
    preferred = modules[0].DAL_PROVIDERS["preferred"]
    duplicate = _module("duplicate_plugin", {"preferred": preferred})
    with pytest.raises(ProviderDiscoveryError, match="conflicting batch provider registration"):
        discover_batch_providers([modules[0], duplicate])
    malformed = _module("malformed_plugin", {"../escape": preferred})
    with pytest.raises(ProviderDiscoveryError, match="invalid batch provider ID"):
        discover_batch_providers([modules[0], malformed])
    with pytest.raises(ProviderDiscoveryError, match="DAL_PROVIDERS must be a mapping"):
        discover_batch_providers([modules[0], _module("invalid_export", None)])
    with pytest.raises(ProviderDiscoveryError, match="must register a class with"):
        discover_batch_providers([_module("invalid_class", {"preferred": object()})])
    assert set(discover_batch_providers([modules[0], ModuleType("strategy_only")])) == {"preferred"}
    assert calls == []


def test_strict_local_trust_is_tied_to_the_provider_class():
    class LocalProvider:
        provider_id = "local"
        capabilities = ()
        transports = ("file",)

    module = _module("local_plugin", {"local": LocalProvider})
    registrations = discover_batch_providers([module], trusted_local_providers={"local": object})
    with pytest.raises(LiveTransportRefused):
        registrations["local"].activate("strict_local")
    registrations = discover_batch_providers(
        [module], trusted_local_providers={"local": LocalProvider}
    )
    assert isinstance(registrations["local"].activate("strict_local"), LocalProvider)


def test_preferred_gap_wins_over_secondary_cache_and_warm_stays_offline(plugins, tmp_path):
    modules, calls = plugins
    cache = tmp_path / "cache"
    cache.mkdir()
    _publish(_namespace(cache, "preferred"), "preferred", {CELL})
    _publish(_namespace(cache, "secondary"), "secondary", {CELL, OTHER})
    providers = discover_batch_providers(modules)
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
    modules, calls = plugins
    preferred = modules[0].DAL_PROVIDERS["preferred"]
    cache = tmp_path / "cache"
    cache.mkdir()
    _publish(_namespace(cache, "preferred"), "preferred", {CELL})
    _publish(_namespace(cache, "secondary"), "secondary", {CELL, OTHER})

    def unavailable(self, demand, **kwargs):
        calls.append((self.provider_id, demand))
        raise failure(demand)

    monkeypatch.setattr(preferred, "acquire", unavailable)
    providers = discover_batch_providers(modules)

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
    modules, calls = plugins
    preferred = modules[0].DAL_PROVIDERS["preferred"]

    def invalid(revision):
        raise ValueError("sensitive input details")

    monkeypatch.setattr(preferred, "coverage", staticmethod(invalid))
    cache = tmp_path / "cache"
    cache.mkdir()
    _publish(_namespace(cache, "preferred"), "preferred", {CELL})
    providers = discover_batch_providers(modules)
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
    modules, calls = plugins
    preferred = modules[0].DAL_PROVIDERS["preferred"]
    monkeypatch.setattr(preferred, "acquire", lambda *args, **kwargs: [])
    secondary = modules[1].DAL_PROVIDERS["secondary"]
    monkeypatch.setattr(secondary, "capabilities", preferred.capabilities)
    providers = discover_batch_providers(modules)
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
    modules, calls = plugins
    cache = tmp_path / "cache"
    cache.mkdir()
    target = tmp_path / "other-namespace"
    _publish(target, "preferred", {CELL})
    _namespace(cache, "preferred").symlink_to(target, target_is_directory=True)
    providers = discover_batch_providers(modules[:1])
    calls.clear()

    with pytest.raises(DalHostError, match="cache namespace must be a real directory"):
        select_preflight(
            {CELL}, ["preferred"], providers, work_dir=tmp_path / "run", cache_dir=cache
        )
    assert calls == []


def test_acquired_revision_order_matches_warm_cache(plugins, tmp_path, monkeypatch):
    modules, _ = plugins
    preferred = modules[0].DAL_PROVIDERS["preferred"]

    def reversed_revisions(self, demand, *, target_dir):
        return [_publish(target_dir, "preferred", {cell}) for cell in (OTHER, CELL)]

    monkeypatch.setattr(preferred, "acquire", reversed_revisions)
    providers = discover_batch_providers(modules[:1])
    cache = tmp_path / "cache"
    results = [
        select_preflight(
            {CELL, OTHER}, ["preferred"], providers, work_dir=tmp_path / run, cache_dir=cache
        )[1]
        for run in ("cold", "warm")
    ]
    assert results[0].manifest["revisions"] == results[1].manifest["revisions"]


def test_acquisition_cannot_replace_retained_cells(plugins, tmp_path, monkeypatch):
    modules, _ = plugins
    preferred = modules[0].DAL_PROVIDERS["preferred"]
    cache = tmp_path / "cache"
    _publish(_namespace(cache, "preferred"), "preferred", {CELL})

    def overlapping_revision(self, demand, *, target_dir):
        return [_publish(target_dir, "preferred", {CELL, OTHER})]

    monkeypatch.setattr(preferred, "acquire", overlapping_revision)
    providers = discover_batch_providers(modules[:1])
    with pytest.raises(ValueError, match="acquired revision overlaps retained coverage"):
        select_preflight(
            {CELL, OTHER}, ["preferred"], providers, work_dir=tmp_path / "run", cache_dir=cache
        )


def test_legacy_batch_overlap_decodes_each_candidate_once(plugins, tmp_path, monkeypatch):
    modules, calls = plugins
    preferred = modules[0].DAL_PROVIDERS["preferred"]
    namespace = _namespace(tmp_path / "cache", "preferred")
    left = _publish(namespace, "preferred", {CELL, OTHER})
    extra = CoverageCell("daily", date(2024, 1, 4), "A")
    right = _publish(namespace, "preferred", {CELL, OTHER, extra})
    decode_calls = []
    original_decode = preferred.iter_events

    def coverage(reader):
        cells = frozenset(cell for cell, _, _ in original_decode(reader, "daily"))
        return Coverage("preferred", "1", cells, True)

    def decode(reader, capability):
        decode_calls.append(reader.record.revision_id)
        yield from original_decode(reader, capability)

    monkeypatch.setattr(preferred, "coverage", staticmethod(coverage))
    monkeypatch.setattr(preferred, "iter_events", staticmethod(decode))
    providers = discover_batch_providers(modules)

    source, result = select_preflight(
        {CELL, OTHER}, ["preferred"], providers, work_dir=tmp_path, cache_dir=tmp_path / "cache"
    )

    assert source == "preferred"
    assert [scope.scope for scope in result.revisions] == [frozenset({CELL, OTHER})]
    assert decode_calls == [left.name, right.name]
    assert calls == []


def test_scoped_decode_wraps_type_error_without_retrying_legacy(plugins, tmp_path, monkeypatch):
    modules, calls = plugins
    preferred = modules[0].DAL_PROVIDERS["preferred"]
    root = _publish(tmp_path, "preferred", {CELL})
    decoded = []

    def fail(revision, capability, *, cells):
        decoded.append(cells)
        raise TypeError("sensitive decoder detail")

    monkeypatch.setattr(preferred, "iter_events_scoped", staticmethod(fail), raising=False)
    providers = discover_batch_providers(modules[:1])
    _, result = select_preflight(
        {CELL}, ["preferred"], providers, work_dir=tmp_path / "run", revisions=(root,)
    )
    cursor = open_stream(result.revisions, "daily")
    with pytest.raises(DalHostError, match=r"failed revision decoding \(TypeError\)") as error:
        cursor.peek()
    assert "sensitive decoder detail" not in str(error.value)
    assert decoded == [frozenset({CELL})]
    assert calls == []


def test_instance_scoped_decoder_is_not_an_offline_method(plugins, tmp_path, monkeypatch):
    modules, calls = plugins
    preferred = modules[0].DAL_PROVIDERS["preferred"]
    root = _publish(tmp_path, "preferred", {CELL})

    def scoped(self, revision, capability, *, cells):
        pytest.fail("instance method must never run for offline replay")

    monkeypatch.setattr(preferred, "iter_events_scoped", scoped, raising=False)
    providers = discover_batch_providers(modules[:1])
    with pytest.raises(ProviderDiscoveryError, match="offline iter_events_scoped method"):
        select_preflight(
            {CELL}, ["preferred"], providers, work_dir=tmp_path / "run", revisions=(root,)
        )
    assert calls == []


def test_universe_demand_runs_real_select_preflight(plugins, tmp_path):
    from joseph_dal.universe_filter import DataDemand, preflight_demands

    modules, _ = plugins
    root = _publish(tmp_path / "pins", "preferred", {CELL, OTHER})
    providers = discover_batch_providers(modules)
    results = preflight_demands(
        DataDemand(frozenset({CELL, OTHER})),
        {"daily": (["preferred"], {"revisions": (root,)})},
        providers,
        work_dir=tmp_path / "work",
    )
    assert results["daily"][0] == "preferred"
    assert results["daily"][1].revisions


def test_discovery_owns_candidate_memo_for_run(plugins, tmp_path):
    modules, _ = plugins
    cache = tmp_path / "cache"
    _publish(_namespace(cache, "preferred"), "preferred", {CELL})
    registrations = discover_batch_providers(modules)

    def run(providers, name):
        return select_preflight(
            {CELL}, ["preferred"], providers, work_dir=tmp_path / name, cache_dir=cache
        )[1].manifest["host_counters"]

    first = run(registrations, "first")
    second = run(registrations, "second")
    independent = run(discover_batch_providers(modules), "independent")
    assert first["hash_bytes_admission"] > 0
    assert second["hash_bytes_admission"] == 0
    assert independent["hash_bytes_admission"] == first["hash_bytes_admission"]


def test_batch_index_avoids_rescan_and_detects_external_publication(plugins, tmp_path, monkeypatch):
    import subprocess
    import sys
    from pathlib import Path

    modules, calls = plugins
    cache = tmp_path / "cache"
    namespace = _namespace(cache, "preferred")
    _publish(namespace, "preferred", {CELL})
    registrations = discover_batch_providers(modules)

    def run(demand):
        return select_preflight(
            demand, ["preferred"], registrations, work_dir=tmp_path / "run", cache_dir=cache
        )[1]

    run({CELL})
    original = Path.iterdir
    scans = []

    def counted(path):
        if path == namespace:
            scans.append(path)
        return original(path)

    monkeypatch.setattr(Path, "iterdir", counted)
    run({CELL})
    assert not scans
    staged = _publish(tmp_path / "external", "preferred", {OTHER})
    subprocess.run(
        [
            sys.executable,
            "-c",
            "import os,sys; os.rename(sys.argv[1],sys.argv[2])",
            str(staged),
            str(namespace / staged.name),
        ],
        check=True,
    )
    calls.clear()
    result = run({OTHER})
    assert result.manifest["status"] == "success"
    assert calls == []
    assert scans == [namespace]


def test_batch_index_detects_in_place_receipt_change(plugins, tmp_path, monkeypatch):
    import subprocess
    import sys

    modules, _ = plugins
    cache = tmp_path / "cache"
    root = _publish(_namespace(cache, "preferred"), "preferred", {CELL})
    registrations = discover_batch_providers(modules)
    select_preflight({CELL}, ["preferred"], registrations, work_dir=tmp_path / "a", cache_dir=cache)
    subprocess.run(
        [
            sys.executable,
            "-c",
            "from pathlib import Path; Path(__import__('sys').argv[1]).write_text('invalid')",
            str(root / "receipt.json"),
        ],
        check=True,
    )

    def reject(self, demand, *, target_dir):
        raise GapError(demand)

    monkeypatch.setattr(modules[0].DAL_PROVIDERS["preferred"], "acquire", reject)
    with pytest.raises(GapError):
        select_preflight(
            {CELL}, ["preferred"], registrations, work_dir=tmp_path / "b", cache_dir=cache
        )


def test_publication_hook_registers_without_rescan(plugins, tmp_path, monkeypatch):
    from pathlib import Path

    modules, calls = plugins
    cache = tmp_path / "cache"
    namespace = _namespace(cache, "preferred")
    _publish(namespace, "preferred", {CELL})
    registrations = discover_batch_providers(modules)
    select_preflight({CELL}, ["preferred"], registrations, work_dir=tmp_path / "a", cache_dir=cache)
    root = _publish(namespace, "preferred", {OTHER})
    from joseph_dal.verify import admit_receipt_file

    record = admit_receipt_file(root, "receipt.json").record
    cache_publication_hook(registrations["preferred"], "daily", cache)(root, record)
    original = Path.iterdir

    def no_scan(path):
        assert path != namespace
        return original(path)

    monkeypatch.setattr(Path, "iterdir", no_scan)
    calls.clear()
    select_preflight(
        {OTHER}, ["preferred"], registrations, work_dir=tmp_path / "b", cache_dir=cache
    )
    assert not calls


def test_publication_hook_preserves_unrelated_notifications(plugins, tmp_path):
    modules, calls = plugins
    cache = tmp_path / "cache"
    namespace = _namespace(cache, "preferred")
    _publish(namespace, "preferred", {CELL})
    registrations = discover_batch_providers(modules)
    select_preflight({CELL}, ["preferred"], registrations, work_dir=tmp_path / "a", cache_dir=cache)
    _publish(namespace, "preferred", {OTHER})
    extra = CoverageCell("daily", date(2024, 1, 4), "A")
    root = _publish(namespace, "preferred", {extra})
    from joseph_dal.verify import admit_receipt_file

    record = admit_receipt_file(root, "receipt.json").record
    cache_publication_hook(registrations["preferred"], "daily", cache)(root, record)
    calls.clear()
    _, result = select_preflight(
        {OTHER}, ["preferred"], registrations, work_dir=tmp_path / "b", cache_dir=cache
    )
    assert not calls
    assert result.manifest["host_counters"]["index_entries_read"] == 3


def test_publication_hook_does_not_ignore_unknown_hidden_file(plugins, tmp_path):
    modules, _ = plugins
    cache = tmp_path / "cache"
    namespace = _namespace(cache, "preferred")
    _publish(namespace, "preferred", {CELL})
    registrations = discover_batch_providers(modules)
    select_preflight({CELL}, ["preferred"], registrations, work_dir=tmp_path / "a", cache_dir=cache)
    (namespace / ".other").write_text("unrelated")
    root = _publish(namespace, "preferred", {OTHER})
    from joseph_dal.verify import admit_receipt_file

    record = admit_receipt_file(root, "receipt.json").record
    cache_publication_hook(registrations["preferred"], "daily", cache)(root, record)
    _, result = select_preflight(
        {OTHER}, ["preferred"], registrations, work_dir=tmp_path / "b", cache_dir=cache
    )
    assert result.manifest["host_counters"]["index_entries_read"] == 3


def test_index_registration_invalidates_on_notification_overflow(plugins, tmp_path, monkeypatch):
    modules, _ = plugins
    cache = tmp_path / "cache"
    namespace = _namespace(cache, "preferred")
    root = _publish(namespace, "preferred", {CELL})
    registrations = discover_batch_providers(modules)
    select_preflight({CELL}, ["preferred"], registrations, work_dir=tmp_path / "a", cache_dir=cache)
    index = next(iter(registrations["preferred"]._cache_indexes.values()))
    monkeypatch.setattr(index, "_events", lambda: [(None, 0x4000, "")])
    index.register(root, frozenset({CELL}), (root / "receipt.json").stat())
    assert not index.ready


def test_explicit_replay_shares_run_memo_and_new_run_reverifies(plugins, tmp_path):
    modules, _ = plugins
    cache = tmp_path / "cache"
    root = _publish(_namespace(cache, "preferred"), "preferred", {CELL})
    registrations = discover_batch_providers(modules)

    def run(providers, name, **options):
        return select_preflight(
            {CELL}, ["preferred"], providers, work_dir=tmp_path / name, **options
        )[1]

    automatic = run(registrations, "auto", cache_dir=cache).manifest["host_counters"]
    replay = run(registrations, "replay", revisions=(root,)).manifest["host_counters"]
    recorded = run(registrations, "recorded", revisions=(root,))
    via_manifest = run(registrations, "manifest", manifest=recorded.manifest)
    fresh = run(discover_batch_providers(modules), "fresh", revisions=(root,))
    assert automatic["admissions"] == 1 and automatic["hash_bytes_admission"] > 0
    for counters in (replay, via_manifest.manifest["host_counters"]):
        assert counters["admissions"] == counters["hash_bytes_admission"] == 0
    assert via_manifest.manifest["revisions"] == recorded.manifest["revisions"]
    fresh_counters = fresh.manifest["host_counters"]
    assert fresh_counters["admissions"] == 1
    assert fresh_counters["hash_bytes_admission"] == automatic["hash_bytes_admission"]
    # Same-day reads check identity instead of hashing, so no arm hashes for
    # coverage; the evidence of verification is each arm's admission.
    evidence = automatic["hash_bytes_coverage"]
    assert evidence == 0
    for counters in (replay, via_manifest.manifest["host_counters"], fresh_counters):
        assert counters["hash_bytes_coverage"] == evidence


def test_published_only_selects_verified_fragments_and_never_acquires(tmp_path, plugins):
    modules, calls = plugins
    base = modules[0].DAL_PROVIDERS["preferred"]
    seen = []

    class Published(base):
        transports = ("file",)
        published_only = True

        @staticmethod
        def closed_week_before_for_revision(revision):
            seen.append(revision.record.revision_id)
            return date(2024, 1, 8)

        def acquire(self, demand, *, target_dir):
            pytest.fail("published-only provider acquired")

    module = _module("published", {"preferred": Published})
    cache = tmp_path / "cache"
    _publish(_namespace(cache, "preferred"), "preferred", {CELL})
    _publish(_namespace(cache, "preferred"), "preferred", {OTHER})
    regs = discover_batch_providers([module])
    _, result = select_preflight(
        {CELL, OTHER}, ["preferred"], regs, work_dir=tmp_path / "run", cache_dir=cache
    )
    assert len(result.revisions) == 2
    assert len(seen) == 2
    assert not calls
    with pytest.raises(GapError):
        select_preflight(
            {CoverageCell("daily", date(2024, 1, 4), "A")},
            ["preferred"],
            regs,
            work_dir=tmp_path / "missing",
            cache_dir=cache,
        )
    assert not calls


@pytest.mark.parametrize("boundary", [None, "2024-01-08", datetime(2024, 1, 8)])
def test_published_only_invalid_boundary_fails_closed(tmp_path, plugins, boundary):
    base = plugins[0][0].DAL_PROVIDERS["preferred"]

    class Published(base):
        transports = ("file",)
        published_only = True

        @staticmethod
        def closed_week_before_for_revision(revision):
            return boundary

    cache = tmp_path / "cache"
    _publish(_namespace(cache, "preferred"), "preferred", {CELL})
    regs = discover_batch_providers([_module("published", {"preferred": Published})])
    with pytest.raises(ValueError, match="reliable closed week"):
        select_preflight({CELL}, ["preferred"], regs, work_dir=tmp_path / "run", cache_dir=cache)


def test_rejected_environment_names_before_activation(tmp_path, plugins, monkeypatch):
    from joseph_dal import batch

    sweeps = []
    monkeypatch.setattr(batch, "maintain_cache_root", lambda root: sweeps.append(root))
    base = plugins[0][0].DAL_PROVIDERS["preferred"]

    class Rejected(base):
        rejected_environment_names = ("OLD_SETTING",)

    module = _module("rejected", {"preferred": Rejected})
    monkeypatch.setenv("OLD_SETTING", "secret-canary")
    with pytest.raises(ProviderDiscoveryError, match="OLD_SETTING") as exc:
        discover_batch_providers([module])
    assert "secret-canary" not in str(exc.value)
    monkeypatch.delenv("OLD_SETTING")
    with pytest.raises(ProviderDiscoveryError, match="OLD_SETTING") as exc:
        discover_batch_providers([module], offline_config={"OLD_SETTING": "secret-canary"})
    assert "secret-canary" not in str(exc.value)
    assert not plugins[1]
    assert not sweeps


def test_invalid_cache_boundary_does_not_start_maintenance(tmp_path, plugins, monkeypatch):
    from joseph_dal import batch

    provider = plugins[0][0].DAL_PROVIDERS["preferred"]
    monkeypatch.setattr(provider, "closed_week_before", staticmethod(lambda: None))
    sweeps = []
    monkeypatch.setattr(batch, "maintain_cache_root", lambda root: sweeps.append(root))
    regs = discover_batch_providers(plugins[0])
    with pytest.raises(ValueError, match="reliable closed week boundary"):
        select_preflight(
            {CELL}, ["preferred"], regs, work_dir=tmp_path / "run", cache_dir=tmp_path / "cache"
        )
    assert not sweeps


def test_partial_preflight_is_verified_and_never_dispatches(tmp_path, plugins):
    base = plugins[0][0].DAL_PROVIDERS["preferred"]

    class FileProvider(base):
        transports = ("file",)

        def acquire(self, demand, *, target_dir):
            raise GapError(demand)

    module = _module("file", {"preferred": FileProvider})
    regs = discover_batch_providers([module])
    cache = tmp_path / "cache"
    _publish(_namespace(cache, "preferred"), "preferred", {CELL})
    _, result = select_preflight(
        {CELL, OTHER},
        ["preferred"],
        regs,
        work_dir=tmp_path / "partial",
        cache_dir=cache,
        allow_partial=True,
    )
    assert result.gaps == {OTHER}
    assert result.manifest["status"] == "partial"
    assert result.revisions[0].scope == {CELL}
    partial_manifest = json.loads((tmp_path / "partial" / "manifest.json").read_text())
    assert partial_manifest["status"] == "partial"
    assert partial_manifest["gaps"]
    _, empty = select_preflight(
        {OTHER},
        ["preferred"],
        regs,
        work_dir=tmp_path / "empty",
        cache_dir=cache,
        allow_partial=True,
    )
    assert empty.gaps == {OTHER}
    assert not empty.revisions
    with pytest.raises(GapError):
        select_preflight(
            {CELL, OTHER}, ["preferred"], regs, work_dir=tmp_path / "default", cache_dir=cache
        )


def test_partial_preflight_rejects_invalid_modes(tmp_path, plugins):
    modules, _ = plugins
    regs = discover_batch_providers(modules)
    with pytest.raises(ValueError, match="partial preflight"):
        select_preflight({CELL}, ["preferred"], regs, work_dir=tmp_path, allow_partial=True)
    with pytest.raises(ValueError, match="partial preflight"):
        select_preflight(
            {CELL}, ["preferred", "secondary"], regs, work_dir=tmp_path, allow_partial=True
        )

    class FileProvider(modules[0].DAL_PROVIDERS["preferred"]):
        transports = ("file",)

    regs = discover_batch_providers([_module("file", {"preferred": FileProvider})])
    with pytest.raises(ValueError, match="partial preflight"):
        select_preflight(
            {CELL},
            ["preferred"],
            regs,
            work_dir=tmp_path,
            revisions=(tmp_path,),
            allow_partial=True,
        )


def test_published_only_requires_revision_boundary_method(tmp_path, plugins):
    class Published(plugins[0][0].DAL_PROVIDERS["preferred"]):
        transports = ("file",)
        published_only = True

    regs = discover_batch_providers([_module("published", {"preferred": Published})])
    with pytest.raises(ProviderDiscoveryError, match="closed_week_before_for_revision"):
        select_preflight({CELL}, ["preferred"], regs, work_dir=tmp_path, cache_dir=tmp_path / "c")


def test_partial_checks_overlapping_candidates(tmp_path, plugins):
    class FileProvider(plugins[0][0].DAL_PROVIDERS["preferred"]):
        transports = ("file",)

    cache = tmp_path / "cache"
    root = _namespace(cache, "preferred")
    _publish(root, "preferred", {CELL})
    pin = revision(root / "conflict", [CELL.day.isoformat()], source="preferred")
    (pin.root / "receipt.json").write_text(pin.receipt)

    # A different verified event for the same covered cell.
    class Conflict(FileProvider):
        @staticmethod
        def iter_events(revision, capability):
            for cell, timestamp, value in FileProvider.iter_events(revision, capability):
                yield cell, timestamp, (revision.record.revision_id, value)

    regs = discover_batch_providers([_module("file", {"preferred": Conflict})])
    with pytest.raises(ValueError, match="overlap conflict"):
        select_preflight(
            {CELL, OTHER},
            ["preferred"],
            regs,
            work_dir=tmp_path / "run",
            cache_dir=cache,
            allow_partial=True,
        )


def test_batch_sweeps_once_across_providers_capabilities_and_warm_lookups(
    plugins, tmp_path, monkeypatch
):
    from joseph_api import RevisionRecord

    from joseph_dal import batch

    modules, _ = plugins
    secondary = modules[1].DAL_PROVIDERS["secondary"]
    secondary.capabilities = (
        secondary.capabilities[0].model_copy(update={"capability_id": "other"}),
    )

    def other_events(revision, capability):
        with revision.open_verified("data") as payload:
            for value in json.load(payload):
                day = date.fromisoformat(value)
                yield CoverageCell(capability, day, "A"), datetime.combine(day, time(), UTC), value

    def other_coverage(revision):
        cells = frozenset(cell for cell, _, _ in other_events(revision, "other"))
        return Coverage("secondary", "1", cells, True)

    secondary.iter_events = staticmethod(other_events)
    secondary.coverage = staticmethod(other_coverage)
    cache = tmp_path / "cache"
    _publish(_namespace(cache, "preferred"), "preferred", {CELL})
    other_cell = CoverageCell("other", OTHER.day, OTHER.symbol)
    root = _publish(_namespace(cache, "secondary"), "secondary", {OTHER})
    from joseph_dal.verify import admit_receipt_file

    record = admit_receipt_file(root, "receipt.json").record
    fields = record.model_dump()
    fields["capability_id"] = "other"
    fields["content_digest"] = RevisionRecord.compute_content_digest(
        "other", record.schema_version, record.source, record.files
    )
    (root / "receipt.json").write_text(RevisionRecord.model_validate(fields).to_json())
    providers = discover_batch_providers(modules)
    calls = []
    original = batch.maintain_cache_root

    def sweep(path):
        calls.append(path)
        return original(path)

    monkeypatch.setattr(batch, "maintain_cache_root", sweep)
    for provider, cell in (("preferred", CELL), ("secondary", other_cell), ("preferred", CELL)):
        _, result = select_preflight(
            {cell}, [provider], providers, work_dir=tmp_path / "run", cache_dir=cache
        )
        assert result.manifest["status"] == "success"
    assert calls == [cache]
    assert result.manifest["host_counters"]["index_entries_read"] == 0


@pytest.mark.parametrize("missing", [False, True])
def test_pinned_ephemeral_preflight_preserves_evidence(plugins, tmp_path, monkeypatch, missing):
    import os

    modules, _ = plugins
    providers = discover_batch_providers(modules[:1])
    root = _publish(tmp_path / "pins", "preferred", {CELL})
    demand = {CELL, OTHER} if missing else {CELL}
    work = tmp_path / "run"
    calls = []
    fsync = os.fsync

    def record_fsync(fd):
        calls.append(fd)
        fsync(fd)

    monkeypatch.setattr(os, "fsync", record_fsync)
    kwargs = {"work_dir": work, "revisions": (root,)}
    if missing:
        with pytest.raises(GapError) as durable:
            select_preflight(demand, ["preferred"], providers, **kwargs)
        baseline = durable.value.manifest
    else:
        _, original = select_preflight(demand, ["preferred"], providers, **kwargs)
        baseline = original.manifest
    assert len(calls) == 2
    (work / "manifest.json").unlink()
    calls.clear()
    providers = discover_batch_providers(modules[:1])
    if missing:
        with pytest.raises(GapError) as ephemeral:
            select_preflight(demand, ["preferred"], providers, persist_manifest=False, **kwargs)
        assert ephemeral.value.gaps == frozenset({OTHER})
        assert ephemeral.value.manifest == baseline
        assert ephemeral.value.manifest["status"] == "failure"
        assert ephemeral.value.manifest["gaps"] == [
            {"capability_id": "daily", "day": "2024-01-03", "symbol": "A"}
        ]
        assert ephemeral.value.journal == []
    else:
        _, result = select_preflight(
            demand, ["preferred"], providers, persist_manifest=False, **kwargs
        )
        assert result.manifest == baseline
        assert result.gaps == original.gaps
        assert [(r.revision.record, r.scope) for r in result.revisions] == [
            (r.revision.record, r.scope) for r in original.revisions
        ]
    assert calls == []
    assert not (work / "manifest.json").exists()


def test_cached_ephemeral_preflight_reuses_verified_revision(plugins, tmp_path, monkeypatch):
    import joseph_dal.preflight as preflight_module

    modules, calls = plugins
    providers = discover_batch_providers(modules[:1])
    cache = tmp_path / "cache"
    root = _publish(_namespace(cache, "preferred"), "preferred", {CELL})
    persisted = []
    original = preflight_module._persist

    def track_persist(path, manifest):
        persisted.append(path)
        original(path, manifest)

    monkeypatch.setattr(preflight_module, "_persist", track_persist)
    for index in range(2):
        work = tmp_path / f"run-{index}"
        _, result = select_preflight(
            {CELL},
            ["preferred"],
            providers,
            work_dir=work,
            cache_dir=cache,
            persist_manifest=False,
        )
        assert result.revisions[0].revision.record.source == "preferred"
        assert result.manifest["revisions"][0]["root"] == str(root)
        assert not (work / "manifest.json").exists()
    assert persisted == []
    assert calls == []
    (root / "data").write_text("corrupt")
    monkeypatch.setattr(
        modules[0].DAL_PROVIDERS["preferred"], "acquire", lambda *args, **kwargs: []
    )
    with pytest.raises(GapError):
        select_preflight(
            {CELL},
            ["preferred"],
            providers,
            work_dir=tmp_path / "bad",
            cache_dir=cache,
            persist_manifest=False,
        )


@pytest.mark.parametrize("value", [1, "false"])
def test_select_preflight_rejects_non_bool_persist_manifest_without_matching_provider(
    plugins, tmp_path, value
):
    modules, _ = plugins
    providers = discover_batch_providers(modules)
    missing_capability = CoverageCell("missing", date(2024, 1, 2), "A")
    with pytest.raises(TypeError, match="persist_manifest"):
        select_preflight(
            {missing_capability},
            ["preferred"],
            providers,
            work_dir=tmp_path,
            persist_manifest=value,
        )


@pytest.mark.parametrize(
    "detail, safe",
    [
        ("execution-terms CFFEX.IF2611 2026-11-02: invalid fixed_per_lot", True),
        ("execution-terms CFFEX.IF2611 2026-11-02: invalid fixed_per_lot token=secret", False),
        ("execution-terms CFFEX.IF2611 2026-11-02: invalid secret", False),
        ("execution-terms CFFEX.IF2611 2026-99-02: invalid fixed_per_lot", False),
        ("future-contract-catalog CFFEX.IF2611 2026-11-02: invalid fixed_per_lot", False),
    ],
)
def test_acquisition_diagnostic_is_bounded(plugins, tmp_path, monkeypatch, detail, safe):
    from joseph_dal.row_provider import RowProviderError

    modules, _ = plugins
    preferred = modules[0].DAL_PROVIDERS["preferred"]

    def invalid(self, demand, **kwargs):
        raise RowProviderError(detail)

    monkeypatch.setattr(preferred, "acquire", invalid)
    with pytest.raises(DalHostError) as caught:
        select_preflight(
            {CELL},
            ["preferred"],
            discover_batch_providers(modules),
            work_dir=tmp_path / "work",
            cache_dir=tmp_path / "cache",
        )
    manifest = json.loads((tmp_path / "work" / "manifest.json").read_text())
    assert (detail in str(caught.value)) is safe
    assert manifest.get("error_reason") == (detail if safe else None)
    assert "secret" not in str(caught.value)
    if safe:
        assert type(caught.value.__cause__) is RowProviderError
        assert str(caught.value.__cause__) == detail
    else:
        assert caught.value.__cause__ is None
