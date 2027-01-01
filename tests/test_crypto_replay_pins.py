import json
from contextlib import closing
from dataclasses import replace
from hashlib import sha256
from shutil import copytree

import pytest
from test_crypto_history import DAY, _cell, _publish, _rows
from test_crypto_history import api as api_fixture

from joseph_dal import (
    CRYPTO_PERPETUAL_FUNDING,
    CRYPTO_SPOT_MINUTE,
    AdmissionRequest,
    admit_capabilities,
    role_from_preflight_manifest,
    select_preflight,
    validate_admission_config,
    write_bundle_manifest,
)
from joseph_dal.batch import _BatchSource
from joseph_dal.capability_ids import CRYPTO_HISTORY_IDS
from joseph_dal.coverage import CoverageCell
from joseph_dal.preflight import GapError, SourceSpec, preflight
from joseph_dal.preflight_cache import cached_preflight
from joseph_dal.streaming import open_stream

api = api_fixture


def _forbid_call(*args, **kwargs):
    pytest.fail("exact archive replay attempted provider construction, network or week lookup")


@pytest.fixture
def funding_pin(api, tmp_path):
    capability = CRYPTO_PERPETUAL_FUNDING
    calls = []
    registration, root, pin = _publish(
        api, capability, _rows(api, capability), calls, tmp_path / "data"
    )
    expected = tmp_path / "expected.json"
    expected.write_text(pin.to_json())
    request = AdmissionRequest(
        demands={capability: {_cell(capability)}},
        sources={capability: [registration.provider_id]},
        providers={registration.provider_id: registration},
        revisions={capability: [root]},
        expected_records={capability: expected},
        read_policy="strict_local",
        work_dir=tmp_path / "work",
    )
    manifest = admit_capabilities(request).capability(capability).result.manifest
    return request, manifest, root, pin, calls


def test_bundle_validates_complete_receipt_against_independent_bytes(funding_pin, tmp_path):
    request, manifest, root, pin, calls = funding_pin
    capability = CRYPTO_PERPETUAL_FUNDING
    role = role_from_preflight_manifest(manifest)
    assert role["revisions"][0]["record"] == json.loads(pin.to_json())
    bundle = write_bundle_manifest(tmp_path / "bundle.json", {capability: role})
    bundled = replace(request, revisions={}, expected_records={}, manifest=bundle)
    assert admit_capabilities(bundled).capability(capability).expected_record == pin

    receipt = root / "receipt.json"
    edited = json.loads(receipt.read_bytes())
    assert edited["revision_id"] == pin.revision_id
    assert edited["content_digest"] == pin.content_digest
    edited["window"] = {"start": "2024-12-31", "end": "2025-01-02"}
    receipt.write_text(json.dumps(edited))
    assert sha256(bundle.path.read_bytes()).hexdigest() == bundle.sha256
    for fixed in (request, bundled):
        with pytest.raises(ValueError, match="receipt differs from expected record"):
            admit_capabilities(fixed)
    assert len(calls) == 1


def test_bundle_rejects_missing_record_and_internal_expectation(funding_pin, tmp_path):
    request, manifest, root, _, calls = funding_pin
    capability = CRYPTO_PERPETUAL_FUNDING
    bundled = replace(request, revisions={}, expected_records={})
    role = role_from_preflight_manifest(manifest)
    inside = write_bundle_manifest(root / "inside.json", {capability: role})
    with pytest.raises(ValueError, match="outside its revision"):
        admit_capabilities(replace(bundled, manifest=inside))

    outside = write_bundle_manifest(tmp_path / "outside.json", {capability: role})
    alias = root / "aliased-bundle.json"
    alias.symlink_to(outside.path)
    with pytest.raises(ValueError, match="outside its revision"):
        admit_capabilities(replace(bundled, manifest=replace(outside, path=alias)))

    del role["revisions"][0]["record"]["window"]
    missing_field = write_bundle_manifest(tmp_path / "missing-field.json", {capability: role})
    with pytest.raises(ValueError, match="complete expected record"):
        admit_capabilities(replace(bundled, manifest=missing_field))

    del role["revisions"][0]["record"]
    missing_record = write_bundle_manifest(tmp_path / "missing-record.json", {capability: role})
    with pytest.raises(ValueError, match="complete expected record"):
        admit_capabilities(replace(bundled, manifest=missing_record))
    assert len(calls) == 1


def test_config_and_runtime_reject_cache_with_crypto_bundle(funding_pin, tmp_path):
    request, manifest, _, _, calls = funding_pin
    capability = CRYPTO_PERPETUAL_FUNDING
    bundle = write_bundle_manifest(
        tmp_path / "bundle.json", {capability: role_from_preflight_manifest(manifest)}
    )
    cache = tmp_path / "unused-cache"
    with pytest.raises(ValueError, match="cannot combine with cache_dir"):
        validate_admission_config(sources=request.sources, manifest=bundle, cache_dir=cache)
    with pytest.raises(ValueError, match="cannot combine with cache_dir"):
        validate_admission_config(manifest=bundle, cache_dir=cache)
    with pytest.raises(ValueError, match="cannot combine with cache_dir"):
        admit_capabilities(
            replace(request, revisions={}, expected_records={}, manifest=bundle, cache_dir=cache)
        )
    assert not cache.exists()
    assert len(calls) == 1


def test_expected_requires_explicit_revision_before_manifest_io(funding_pin, tmp_path):
    request, manifest, _, _, calls = funding_pin
    capability = CRYPTO_PERPETUAL_FUNDING
    for value in (
        manifest,
        tmp_path / "unreadable.json",
        dict(manifest, revisions=[]),
        dict(manifest, revisions=manifest["revisions"] * 2),
    ):
        manifests = {capability: value}
        with pytest.raises(ValueError, match="exactly one pinned revision"):
            validate_admission_config(
                sources=request.sources,
                replay_manifests=manifests,
                expected_records=request.expected_records,
            )
        with pytest.raises(ValueError, match="exactly one pinned revision"):
            admit_capabilities(replace(request, revisions={}, replay_manifests=manifests))
        with pytest.raises(ValueError, match="independent expected record"):
            validate_admission_config(sources=request.sources, replay_manifests=manifests)
        with pytest.raises(ValueError, match="independent expected record"):
            admit_capabilities(
                replace(request, revisions={}, expected_records={}, replay_manifests=manifests)
            )
    assert len(calls) == 1


def test_explicit_expected_cannot_alias_receipt(funding_pin, tmp_path):
    request, _, root, _, calls = funding_pin
    alias = tmp_path / "expected-hardlink.json"
    alias.hardlink_to(root / "receipt.json")
    with pytest.raises(ValueError, match="independent of the receipt"):
        admit_capabilities(replace(request, expected_records={CRYPTO_PERPETUAL_FUNDING: alias}))
    assert len(calls) == 1


@pytest.mark.parametrize("published_only", [False, True])
def test_exact_cache_does_not_filter_verified_scope_by_week(
    funding_pin, tmp_path, monkeypatch, published_only
):
    request, _, root, pin, calls = funding_pin
    capability = CRYPTO_PERPETUAL_FUNDING
    registration = next(iter(request.providers.values()))
    source = _BatchSource(
        registration, registration.capabilities[capability], "local_first", tmp_path, root.parent
    )
    monkeypatch.setattr(registration.provider, "published_only", published_only, raising=False)
    monkeypatch.setattr(registration.provider, "__init__", _forbid_call)
    monkeypatch.setattr(source, "closed_week_before", _forbid_call)
    monkeypatch.setattr(source, "closed_week_before_for_revision", _forbid_call)
    monkeypatch.setattr("socket.create_connection", _forbid_call)

    demand = request.demands[capability]
    result = cached_preflight(demand, source, root.parent, expected_record=pin)
    (revision,) = result.revisions
    assert revision.scope == demand
    assert revision.revision.record == pin

    missing = json.loads(pin.to_json())
    missing["window"] = {"start": "2024-12-31", "end": "2025-01-02"}
    different_pin = type(pin).model_validate(missing)
    with pytest.raises(GapError) as gap:
        cached_preflight(demand, source, root.parent, expected_record=different_pin)
    assert gap.value.gaps == demand

    provider_key = sha256(registration.provider_id.encode("ascii")).hexdigest()
    batch_cache = tmp_path / "batch-cache"
    copytree(root, batch_cache / f"provider-{provider_key}" / root.name)
    week_method = "closed_week_before_for_revision" if published_only else "closed_week_before"
    monkeypatch.setattr(registration.provider, week_method, _forbid_call)
    _, selected = select_preflight(
        demand,
        [registration.provider_id],
        request.providers,
        work_dir=tmp_path / "batch-work",
        cache_dir=batch_cache,
        expected_record=pin,
        maintain=False,
    )
    assert selected.revisions[0].revision.record == pin
    assert len(calls) == 1


def test_spot_minute_interval_across_pinned_cached_and_manifest_reads(api, tmp_path, monkeypatch):
    capability = CRYPTO_SPOT_MINUTE
    calls = []
    rows = _rows(api, capability)
    registration, root, pin = _publish(api, capability, rows, calls, tmp_path / "data")
    source = _BatchSource(
        registration, registration.capabilities[capability], "local_first", tmp_path, root.parent
    )
    monkeypatch.setattr(registration.provider, "__init__", _forbid_call)
    monkeypatch.setattr(source, "closed_week_before", _forbid_call)
    monkeypatch.setattr("socket.create_connection", _forbid_call)

    demand = {_cell(capability)}
    fixed = SourceSpec(source, revisions=(root,))
    pinned = preflight(demand, fixed, expected_record=pin)
    replay = SourceSpec(source, manifest=pinned.manifest)

    def cached(cells):
        return cached_preflight(cells, source, root.parent, expected_record=pin)

    for result in (pinned, cached(demand), preflight(demand, replay, expected_record=pin)):
        (revision,) = result.revisions
        assert revision.revision.record == pin
        assert revision.scope == demand
        with closing(open_stream(result.revisions, capability)) as stream:
            records = []
            while stream.peek() is not None:
                records.append(stream.next()["record"])
        assert len(records) == 1440
        assert records == [row["record"] for row in rows]

    wrong = {replace(_cell(capability), interval=5)}
    with pytest.raises(ValueError, match="interval"):
        preflight(wrong, fixed, expected_record=pin)
    with pytest.raises(ValueError, match="interval"):
        cached(wrong)
    with pytest.raises(ValueError, match="interval"):
        preflight(wrong, replay, expected_record=pin)
    with pytest.raises(ValueError, match="interval"):
        CoverageCell(capability, DAY, _cell(capability).symbol)
    assert len(calls) == 1


@pytest.mark.parametrize("cap", sorted(CRYPTO_HISTORY_IDS))
def test_archive_availability_is_separate_from_acquisition_clock(api, cap):
    from types import SimpleNamespace

    from test_crypto_history import _record

    from joseph_dal.crypto_history import encode_crypto_row
    from joseph_dal.pit_availability import ACQUISITION_CLOCK, PitTally, summarize_pit_availability

    cell = _cell(cap)
    row = encode_crypto_row(cap, _record(api, cap, 0))
    convention = (
        "historical-viewpoint-bar-end-not-real-time-arrival"
        if cell.interval
        else "database-post-eod-not-real-time-arrival"
    )
    assert row.get("known_at") is None and "missing" not in row
    tally = PitTally()
    tally.add("fixture", cell, row)
    scoped = SimpleNamespace(
        revision=SimpleNamespace(record=SimpleNamespace(revision_id="fixture")), scope={cell}
    )

    def summary():
        result = SimpleNamespace(
            manifest={"pit_availability": tally.entries([("fixture", cell)])},
            revisions=[scoped],
        )
        return summarize_pit_availability(cap, [result])

    assert summary() == {"availability_convention": {convention: 1}}
    tally.add("fixture", cell, {"availability_convention": None})
    assert summary() == {"availability_convention": {convention: 1, ACQUISITION_CLOCK: 1}}


def test_unlabelled_pin_replays_with_historical_caveat(api, tmp_path, monkeypatch):
    from joseph_dal import row_store
    from joseph_dal.pit_availability import summarize_pit_availability
    from joseph_dal.verify import admit_receipt_file

    cap = CRYPTO_PERPETUAL_FUNDING
    calls = []
    rows = _rows(api, cap)
    # Reproduce the original v1 writer, which stored no convention on the row.
    with monkeypatch.context() as patch:
        patch.setattr(
            row_store,
            "normalize_row",
            lambda spec, row: {
                key: value for key, value in row.items() if key != "availability_convention"
            },
        )
        registration, root, pin = _publish(api, cap, rows, calls, tmp_path / "data")
    expected = tmp_path / "expected.json"
    expected.write_text(pin.to_json())
    request = AdmissionRequest(
        demands={cap: {_cell(cap)}},
        sources={cap: [registration.provider_id]},
        providers={registration.provider_id: registration},
        revisions={cap: [root]},
        expected_records={cap: expected},
        read_policy="strict_local",
        work_dir=tmp_path / "work",
    )
    admitted = admit_capabilities(request).capability(cap)
    ((_, row),) = admitted.iter_events()
    convention = "database-post-eod-not-real-time-arrival"
    assert row["availability_convention"] == convention and row["known_at"] is None
    assert summarize_pit_availability(cap, [admitted.result]) == {
        "availability_convention": {convention: 1}
    }
    assert len(calls) == 1 and admit_receipt_file(root, "receipt.json").record == pin
