import json
from datetime import date

import pytest
from test_preflight import revision

from joseph_dal.coverage import Coverage, CoverageCell
from joseph_dal.preflight import SourceSpec, _preflight, preflight

CELL = CoverageCell("daily", date(2024, 1, 2), "A")


def test_source_spec_only_contains_source_and_optional_pins():
    from dataclasses import fields

    assert [field.name for field in fields(SourceSpec)] == ["source", "revisions", "manifest"]


def test_two_argument_open_uses_revision_provider(tmp_path):
    from datetime import UTC, datetime

    from joseph_dal.streaming import open_stream

    item = revision(tmp_path / "revision", ["2024-01-02"])
    (item.root / "receipt.json").write_text(item.receipt)

    class Provider(OfflineProvider):
        source = "source"
        read_policy = "strict_local"

        def iter_events(self, reader, capability):
            yield CELL, datetime(2024, 1, 2, tzinfo=UTC), "bar"

    result = preflight({CELL}, SourceSpec(Provider(), revisions=(item.root,)))
    assert result.manifest["strict_local_zero_host_live"] is True
    stream = open_stream(result.revisions, "daily")
    assert stream.peek() == datetime(2024, 1, 2, tzinfo=UTC)
    assert stream.next() == "bar"
    assert stream.peek() is None


class OfflineProvider:
    source = "source"
    transports = ("file",)

    def coverage(self, reader):
        with reader.open_verified("data") as data:
            days = json.load(data)
        return Coverage(
            "source",
            "1",
            frozenset(CoverageCell("daily", date.fromisoformat(day), "A") for day in days),
            True,
        )


def configured(provider, **options):
    for name, value in options.items():
        setattr(provider, name, value)
    return provider


def test_explicit_revision_returns_scoped_manifest_and_evidence(tmp_path):
    item = revision(tmp_path / "revision", ["2024-01-02"])
    (item.root / "receipt.json").write_text(item.receipt)
    result = preflight(
        {CELL},
        SourceSpec(configured(OfflineProvider(), read_policy="live"), revisions=(item.root,)),
    )
    assert result.revisions[0].revision.record == item.pin
    assert result.revisions[0].scope == frozenset({CELL})
    assert result.manifest["revisions"][0]["record"]["content_digest"] == item.pin.content_digest
    assert result.journal == []


def test_strict_local_failure_attaches_evidence(tmp_path):
    with pytest.raises(ValueError) as failure:
        preflight(
            {CELL},
            SourceSpec(configured(OfflineProvider(), read_policy="strict_local")),
        )
    assert failure.value.manifest["status"] == "failure"
    assert failure.value.journal == []


def test_manifest_replay_preserves_scope_and_rejects_changed_file(tmp_path):
    from joseph_dal.exceptions import RevisionVerificationError

    item = revision(tmp_path / "revision", ["2024-01-02", "2024-01-03"])
    (item.root / "receipt.json").write_text(item.receipt)
    provider = OfflineProvider()
    original = preflight(
        {CELL},
        SourceSpec(configured(provider, read_policy="live"), revisions=(item.root,)),
    )
    replay = preflight(
        {CELL},
        SourceSpec(configured(provider, read_policy="live"), manifest=original.manifest),
    )
    assert replay.manifest["revisions"] == original.manifest["revisions"]
    (item.root / "data").write_text("tampered")
    with pytest.raises(RevisionVerificationError):
        preflight(
            {CELL},
            SourceSpec(configured(provider, read_policy="live"), manifest=original.manifest),
        )


def test_dispatches_exact_gaps_once_and_returns_durable_journal(tmp_path):
    other = CoverageCell("daily", date(2024, 1, 3), "A")
    old = revision(tmp_path / "old", ["2024-01-02"])
    new = revision(tmp_path / "new", ["2024-01-03"])
    for item in (old, new):
        (item.root / "receipt.json").write_text(item.receipt)

    class Provider(OfflineProvider):
        def __init__(self):
            self.requests = []

        def acquire(self, gaps):
            self.requests.append(gaps)
            return [new.root]

    provider = Provider()
    result = preflight(
        {CELL, other},
        SourceSpec(
            configured(provider, read_policy="local_first", work_dir=tmp_path / "run"),
            revisions=(old.root,),
        ),
    )
    assert provider.requests == [frozenset({other})]
    assert [event["type"] for event in result.journal] == ["asked", "received"]
    assert [scoped.scope for scoped in result.revisions] == [frozenset({CELL}), frozenset({other})]


def test_cache_reuses_only_closed_cells_and_dispatches_tail(tmp_path):
    other = CoverageCell("daily", date(2024, 1, 3), "A")
    retained = tmp_path / "retained"
    retained.mkdir()
    old = revision(retained / "old", ["2024-01-02", "2024-01-03"])
    new = revision(tmp_path / "new", ["2024-01-03"])
    for item in (old, new):
        (item.root / "receipt.json").write_text(item.receipt)

    class Provider(OfflineProvider):
        def closed_week_before(self):
            return date(2024, 1, 3)

        def compatible(self, reader):
            return True

        def acquire(self, gaps):
            assert gaps == frozenset({other})
            return [new.root]

    result = _preflight(
        {CELL, other},
        SourceSpec(configured(Provider(), read_policy="local_first", work_dir=tmp_path / "run")),
        cache_dir=retained,
    )
    assert [item.scope for item in result.revisions] == [frozenset({CELL}), frozenset({other})]


def test_cache_fails_without_closed_week_authority(tmp_path):
    with pytest.raises(ValueError, match="closed week"):
        _preflight(
            {CELL},
            SourceSpec(configured(OfflineProvider(), read_policy="local_first")),
            cache_dir=tmp_path,
        )


def test_stream_checks_hash_even_if_provider_skips_safe_open(tmp_path):
    from datetime import UTC, datetime

    from joseph_dal.exceptions import RevisionVerificationError
    from joseph_dal.streaming import open_stream

    item = revision(tmp_path / "revision", ["2024-01-02"])
    (item.root / "receipt.json").write_text(item.receipt)
    result = preflight(
        {CELL},
        SourceSpec(configured(OfflineProvider(), read_policy="live"), revisions=(item.root,)),
    )

    class UnsafeDecoder:
        def iter_events(self, reader, capability):
            yield CELL, datetime(2024, 1, 2, tzinfo=UTC), "event"

    (item.root / "data").write_text("tampered")
    cursor = open_stream(result.revisions, "daily", UnsafeDecoder())
    with pytest.raises(RevisionVerificationError):
        cursor.next()


def test_replay_incomplete_manifest_never_dispatches(tmp_path):
    class Provider(OfflineProvider):
        def acquire(self, gaps):
            pytest.fail("replay must not acquire")

    with pytest.raises(ValueError):
        preflight(
            {CELL},
            SourceSpec(
                configured(Provider(), work_dir=tmp_path / "run"),
                manifest={"status": "success", "revisions": []},
            ),
        )


def test_dispatch_can_reuse_work_directory(tmp_path):
    item = revision(tmp_path / "revision", ["2024-01-02"])
    (item.root / "receipt.json").write_text(item.receipt)

    class Provider(OfflineProvider):
        def acquire(self, gaps):
            return [item.root]

    spec = SourceSpec(configured(Provider(), work_dir=tmp_path / "run"))
    preflight({CELL}, spec)
    preflight({CELL}, spec)


def test_corrupt_cache_candidate_is_skipped(tmp_path):
    retained = tmp_path / "retained"
    retained.mkdir()
    bad = revision(retained / "bad", ["2024-01-02"])
    (bad.root / "receipt.json").write_text(bad.receipt)
    (bad.root / "data").write_text("corrupt")
    good = revision(tmp_path / "good", ["2024-01-02"])
    (good.root / "receipt.json").write_text(good.receipt)

    class Provider(OfflineProvider):
        def closed_week_before(self):
            return date(2024, 1, 8)

        def compatible(self, reader):
            return True

        def acquire(self, gaps):
            return [good.root]

    result = _preflight(
        {CELL},
        SourceSpec(configured(Provider(), read_policy="local_first", work_dir=tmp_path / "run")),
        cache_dir=retained,
    )
    assert result.revisions[0].revision.record == good.pin


def test_explicit_revision_does_not_discover_cache(tmp_path):
    item = revision(tmp_path / "revision", ["2024-01-02"])
    (item.root / "receipt.json").write_text(item.receipt)
    result = _preflight(
        {CELL},
        SourceSpec(
            configured(OfflineProvider(), read_policy="local_first"), revisions=(item.root,)
        ),
        cache_dir=tmp_path / "cache",
    )
    assert len(result.revisions) == 1


def test_cache_scan_reuses_verified_revision_and_reports_progress(tmp_path, capsys):
    retained = tmp_path / "retained"
    retained.mkdir()
    item = revision(retained / "r", ["2024-01-02"])
    (item.root / "receipt.json").write_text(item.receipt)

    class Provider(OfflineProvider):
        def closed_week_before(self):
            return date(2024, 1, 8)

        def compatible(self, reader):
            return True

    result = _preflight(
        {CELL}, SourceSpec(configured(Provider(), read_policy="local_first")), cache_dir=retained
    )
    assert result.revisions[0].revision.record == item.pin
    assert result.revisions[0].scope == frozenset({CELL})
    assert not (retained / "preflight-coverage-index.json").exists()
    assert "verified=" in capsys.readouterr().err


def test_manifest_scope_duplicates_rejected(tmp_path):
    item = revision(tmp_path / "revision", ["2024-01-02"])
    (item.root / "receipt.json").write_text(item.receipt)
    spec = SourceSpec(configured(OfflineProvider(), read_policy="live"), revisions=(item.root,))
    manifest = preflight({CELL}, spec).manifest
    manifest["revisions"][0]["scope"] *= 2
    with pytest.raises(ValueError):
        preflight(
            {CELL},
            SourceSpec(configured(OfflineProvider(), read_policy="live"), manifest=manifest),
        )


def test_cache_scan_reuses_revision_on_repeated_calls_without_index(tmp_path):
    retained = tmp_path / "retained"
    retained.mkdir()
    item = revision(retained / "r", ["2024-01-02"])
    (item.root / "receipt.json").write_text(item.receipt)
    index = retained / "preflight-coverage-index.json"

    class Provider(OfflineProvider):
        def closed_week_before(self):
            return date(2024, 1, 8)

        def compatible(self, reader):
            return True

    spec = SourceSpec(configured(Provider(), read_policy="local_first"))
    for _ in range(2):
        result = _preflight({CELL}, spec, cache_dir=retained)
        assert result.revisions[0].revision.record == item.pin
        assert result.revisions[0].scope == frozenset({CELL})
        assert not index.exists()


def test_failed_dispatch_persists_original_error_and_journal(tmp_path):
    class Provider(OfflineProvider):
        def acquire(self, gaps):
            raise RuntimeError("provider failed")

    work = tmp_path / "run"
    with pytest.raises(RuntimeError, match="provider failed") as failure:
        preflight({CELL}, SourceSpec(configured(Provider(), work_dir=work)))
    assert failure.value.journal[0]["type"] == "asked"
    manifest = json.loads((work / "manifest.json").read_text())
    assert manifest["status"] == "failure" and manifest["gaps"]


def test_persistence_failure_attaches_failure_manifest(tmp_path, monkeypatch):
    import importlib

    module = importlib.import_module("joseph_dal.preflight")
    item = revision(tmp_path / "revision", ["2024-01-02"])
    (item.root / "receipt.json").write_text(item.receipt)

    def fail_persist(*args):
        raise OSError("persistence failed")

    monkeypatch.setattr(module, "_persist", fail_persist)
    with pytest.raises(OSError, match="persistence failed") as failure:
        preflight(
            {CELL},
            SourceSpec(
                configured(OfflineProvider(), read_policy="live", work_dir=tmp_path / "run"),
                revisions=(item.root,),
            ),
        )
    assert failure.value.manifest["status"] == "failure"


def test_partial_acquisition_failure_reports_verified_progress(tmp_path, capsys):
    other = CoverageCell("daily", date(2024, 1, 3), "A")
    item = revision(tmp_path / "revision", ["2024-01-02"])
    (item.root / "receipt.json").write_text(item.receipt)

    class Provider(OfflineProvider):
        def acquire(self, gaps):
            yield item.root
            raise RuntimeError("acquisition failed")

    with pytest.raises(RuntimeError, match="acquisition failed") as failure:
        preflight({CELL, other}, SourceSpec(configured(Provider(), work_dir=tmp_path / "run")))
    manifest = failure.value.manifest
    assert manifest["host_counters"]["dispatch_successes"] == 0
    assert len(manifest["revisions"]) == 1
    assert len(manifest["gaps"]) == 1
    assert "verified=1" in capsys.readouterr().err


def test_replay_rejects_malformed_later_row_before_coverage(tmp_path):
    item = revision(tmp_path / "revision", ["2024-01-02"])
    (item.root / "receipt.json").write_text(item.receipt)
    original = preflight({CELL}, SourceSpec(OfflineProvider(), revisions=(item.root,)))
    original.manifest["revisions"].append({"root": str(item.root)})

    class Provider(OfflineProvider):
        def coverage(self, reader):
            pytest.fail("malformed manifest must be rejected before provider callbacks")

    with pytest.raises(ValueError):
        preflight({CELL}, SourceSpec(Provider(), manifest=original.manifest))


def test_strict_local_host_observes_no_dispatch_for_network_capable_provider(tmp_path):
    item = revision(tmp_path / "revision", ["2024-01-02"])
    (item.root / "receipt.json").write_text(item.receipt)

    class Provider(OfflineProvider):
        transports = ("network",)

        def acquire(self, gaps):
            pytest.fail("strict-local must not dispatch")

    result = preflight(
        {CELL},
        SourceSpec(configured(Provider(), read_policy="strict_local"), revisions=(item.root,)),
    )
    assert result.revisions[0].scope == frozenset({CELL})
    assert result.manifest["strict_local_zero_host_live"] is True
    assert result.manifest["nested_live_transport"] is None
    assert result.manifest["strict_local_zero_live"] is None
    assert result.manifest["host_counters"]["dispatch_attempts"] == 0


def test_replay_rejects_invalid_later_scope_before_provider_callback(tmp_path):
    import copy

    item = revision(tmp_path / "revision", ["2024-01-02"])
    (item.root / "receipt.json").write_text(item.receipt)
    original = preflight({CELL}, SourceSpec(OfflineProvider(), revisions=(item.root,)))
    row = copy.deepcopy(original.manifest["revisions"][0])
    row["scope"][0]["day"] = "not-a-date"
    original.manifest["revisions"].append(row)

    class Provider(OfflineProvider):
        def coverage(self, reader):
            pytest.fail("invalid scope must be rejected before provider callbacks")

    with pytest.raises(ValueError):
        preflight({CELL}, SourceSpec(Provider(), manifest=original.manifest))


def test_success_reports_final_progress(tmp_path, capsys):
    item = revision(tmp_path / "revision", ["2024-01-02"])
    (item.root / "receipt.json").write_text(item.receipt)
    preflight({CELL}, SourceSpec(OfflineProvider(), revisions=(item.root,)))
    progress = capsys.readouterr().err
    assert "verified=1" in progress
    assert "remaining=0" in progress


def test_failure_evidence_survives_unavailable_stderr(tmp_path, monkeypatch):
    import sys

    class BrokenStderr:
        def write(self, text):
            raise OSError("stderr unavailable")

    monkeypatch.setattr(sys, "stderr", BrokenStderr())
    with pytest.raises(ValueError) as failure:
        preflight(
            {CELL},
            SourceSpec(configured(OfflineProvider(), read_policy="invalid", work_dir=tmp_path)),
        )
    assert failure.value.manifest["error"] == "ValueError"
    assert json.loads((tmp_path / "manifest.json").read_text())["status"] == "failure"


def test_revision_reverified_after_provider_coverage(tmp_path):
    from joseph_dal.exceptions import RevisionVerificationError

    item = revision(tmp_path / "revision", ["2024-01-02"])
    (item.root / "receipt.json").write_text(item.receipt)

    class Provider(OfflineProvider):
        def coverage(self, reader):
            result = super().coverage(reader)
            (item.root / "data").write_text("changed")
            return result

    with pytest.raises(RevisionVerificationError):
        preflight({CELL}, SourceSpec(Provider(), revisions=(item.root,)))


def test_partial_acquisition_failure_records_journal_outcome(tmp_path):
    other = CoverageCell("daily", date(2024, 1, 3), "A")
    item = revision(tmp_path / "revision", ["2024-01-02"])
    (item.root / "receipt.json").write_text(item.receipt)

    class Provider(OfflineProvider):
        def acquire(self, gaps):
            yield item.root
            raise RuntimeError("acquisition failed")

    with pytest.raises(RuntimeError, match="acquisition failed") as failure:
        preflight({CELL, other}, SourceSpec(configured(Provider(), work_dir=tmp_path / "run")))
    assert [event["type"] for event in failure.value.journal] == ["asked", "partial"]
    assert failure.value.journal[-1]["observed_cells"] == [
        {"capability_id": "daily", "day": "2024-01-02", "symbol": "A"}
    ]


@pytest.mark.parametrize("mode", ["explicit", "replay", "acquire"])
def test_incompatible_revision_rejected_for_all_input_modes(tmp_path, mode):
    item = revision(tmp_path / "revision", ["2024-01-02"])
    (item.root / "receipt.json").write_text(item.receipt)
    manifest = preflight({CELL}, SourceSpec(OfflineProvider(), revisions=(item.root,))).manifest

    class Provider(OfflineProvider):
        def compatible(self, reader):
            return False

        def acquire(self, gaps):
            return [item.root]

    options = (
        {"revisions": (item.root,)}
        if mode == "explicit"
        else {"manifest": manifest}
        if mode == "replay"
        else {}
    )
    with pytest.raises(ValueError, match="incompatible"):
        preflight({CELL}, SourceSpec(configured(Provider(), work_dir=tmp_path / "run"), **options))


def test_strict_local_counts_only_host_construction_and_dispatch(tmp_path):
    item = revision(tmp_path / "revision", ["2024-01-02"])
    (item.root / "receipt.json").write_text(item.receipt)

    class Provider(OfflineProvider):
        def acquire(self, gaps):
            pytest.fail("strict-local must not dispatch")

    result = preflight(
        {CELL},
        SourceSpec(configured(Provider(), read_policy="strict_local"), revisions=(item.root,)),
    )
    assert result.manifest["status"] == "success"
    assert (
        result.manifest["host_counters"].items()
        >= {
            "constructor_attempts": 0,
            "constructor_successes": 0,
            "dispatch_attempts": 0,
            "dispatch_successes": 0,
        }.items()
    )
    assert result.manifest["nested_live_transport"] is None
    assert result.manifest["strict_local_zero_live"] is None


def test_acquisition_final_hash_failure_never_records_received(tmp_path):
    from joseph_dal.exceptions import RevisionVerificationError
    from joseph_dal.preflight import RequestJournal

    item = revision(tmp_path / "revision", ["2024-01-02"])
    (item.root / "receipt.json").write_text(item.receipt)

    class Provider(OfflineProvider):
        def acquire(self, gaps):
            return [item.root]

        def coverage(self, reader):
            result = super().coverage(reader)
            (item.root / "data").write_text("corrupt")
            return result

    work = tmp_path / "run"
    with pytest.raises(RevisionVerificationError) as failure:
        preflight({CELL}, SourceSpec(configured(Provider(), work_dir=work)))
    assert [event["type"] for event in failure.value.journal] == ["asked"]
    assert [event["type"] for event in RequestJournal(work / "journal.jsonl").events()] == ["asked"]


@pytest.mark.parametrize("bad_first", [False, True])
def test_partial_failure_preserves_valid_revision_when_another_is_corrupt(tmp_path, bad_first):
    other = CoverageCell("daily", date(2024, 1, 3), "A")
    good = revision(tmp_path / "good", ["2024-01-02"])
    bad = revision(tmp_path / "bad", ["2024-01-03"])
    for item in (good, bad):
        (item.root / "receipt.json").write_text(item.receipt)

    class Provider(OfflineProvider):
        def acquire(self, gaps):
            for item in (bad, good) if bad_first else (good, bad):
                yield item.root
            (bad.root / "data").write_text("corrupt")
            raise RuntimeError("acquisition failed")

    with pytest.raises(RuntimeError, match="acquisition failed") as failure:
        preflight({CELL, other}, SourceSpec(configured(Provider(), work_dir=tmp_path / "run")))
    assert [event["type"] for event in failure.value.journal] == ["asked", "partial"]
    assert failure.value.journal[-1]["observed_cells"] == [
        {"capability_id": "daily", "day": "2024-01-02", "symbol": "A"}
    ]


@pytest.mark.parametrize("missing", [False, True])
def test_ephemeral_manifest_matches_durable_and_skips_fsync(tmp_path, monkeypatch, missing):
    import os

    from joseph_dal.preflight import GapError

    item = revision(tmp_path / "revision", ["2024-01-02"])
    (item.root / "receipt.json").write_text(item.receipt)
    work = tmp_path / "run"
    provider = configured(OfflineProvider(), read_policy="strict_local", work_dir=work)
    spec = SourceSpec(provider, revisions=() if missing else (item.root,))
    calls = []
    fsync = os.fsync

    def record_fsync(fd):
        calls.append(fd)
        fsync(fd)

    monkeypatch.setattr(os, "fsync", record_fsync)
    if missing:
        with pytest.raises(GapError) as durable:
            preflight({CELL}, spec)
        baseline = durable.value.manifest
        assert durable.value.gaps == frozenset({CELL})
        assert durable.value.journal == []
    else:
        baseline_result = preflight({CELL}, spec)
        baseline = baseline_result.manifest
    assert len(calls) == 2
    assert json.loads((work / "manifest.json").read_text()) == baseline
    (work / "manifest.json").unlink()
    calls.clear()
    if missing:
        with pytest.raises(GapError) as ephemeral:
            preflight({CELL}, spec, persist_manifest=False)
        assert ephemeral.value.gaps == frozenset({CELL})
        assert ephemeral.value.manifest == baseline
        assert ephemeral.value.manifest["status"] == "failure"
        assert ephemeral.value.manifest["gaps"] == [
            {"capability_id": "daily", "day": "2024-01-02", "symbol": "A"}
        ]
        assert ephemeral.value.journal == []
    else:
        result = preflight({CELL}, spec, persist_manifest=False)
        assert result.manifest == baseline
        assert result.gaps == baseline_result.gaps
        assert [(r.revision.record, r.scope) for r in result.revisions] == [
            (r.revision.record, r.scope) for r in baseline_result.revisions
        ]
    assert calls == []
    assert not (work / "manifest.json").exists()


@pytest.mark.parametrize("value", [1, "false"])
def test_preflight_rejects_non_bool_persist_manifest(value):
    with pytest.raises(TypeError, match="persist_manifest"):
        preflight({CELL}, OfflineProvider(), persist_manifest=value)


def test_ephemeral_preflight_without_work_dir(tmp_path):
    item = revision(tmp_path / "revision", ["2024-01-02"])
    (item.root / "receipt.json").write_text(item.receipt)
    provider = configured(OfflineProvider(), read_policy="strict_local", work_dir=None)
    result = preflight({CELL}, SourceSpec(provider, revisions=(item.root,)), persist_manifest=False)
    assert result.gaps == frozenset()
    assert result.revisions[0].revision.record == item.pin
    assert result.manifest["status"] == "success"
