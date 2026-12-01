import hashlib
import json
from datetime import date
from pathlib import Path

import pytest
from joseph_api import RevisionFile, RevisionRecord

from joseph_dal.coverage import Coverage, CoverageCell
from joseph_dal.exceptions import RevisionVerificationError
from joseph_dal.journal import RequestJournal
from joseph_dal.preflight import GapError, PinInput, TrustedExtractors
from joseph_dal.preflight import _legacy_preflight as preflight

CELL = CoverageCell("daily", date(2024, 1, 2), "A")
OTHER = CoverageCell("daily", date(2024, 1, 3), "A")


def revision(root: Path, days: list[str], source: str = "source") -> PinInput:
    root.mkdir()
    data = json.dumps(days).encode()
    (root / "data").write_bytes(data)
    files = (RevisionFile(path="data", size=len(data), digest=hashlib.sha256(data).hexdigest()),)
    record = RevisionRecord(
        capability_id="daily",
        schema_version="1",
        source=source,
        revision_id=root.name,
        content_digest=RevisionRecord.compute_content_digest("daily", "1", source, files),
        files=files,
    )
    return PinInput(root, record.to_json(), record)


def extract(reader):
    days = json.loads(reader.read_bytes("data"))
    return Coverage(
        "source",
        "1",
        frozenset(CoverageCell("daily", date.fromisoformat(day), "A") for day in days),
        True,
    )


def test_local_first_dispatches_only_gaps_and_records_proven_outcome(tmp_path):
    old = revision(tmp_path / "old", ["2024-01-02"])
    new = revision(tmp_path / "new", ["2024-01-03"])
    journal = RequestJournal(tmp_path / "journal")
    requests = []

    def factory():
        def dispatch(gaps):
            requests.append(gaps)
            return [new]

        return dispatch

    result = preflight(
        demand={CELL, OTHER},
        source="source",
        schema_version="1",
        pins=[old],
        extractors=TrustedExtractors({("source", "1", "daily"): extract}),
        journal=journal,
        manifest_path=tmp_path / "manifest.json",
        run_id="r",
        request_id="q",
        read_policy="local_first",
        adapter_factory=factory,
    )
    assert requests == [frozenset({OTHER})]
    assert [reader.record for reader in result] == [old.pin, new.pin]
    assert json.loads(result[0].read_bytes("data")) == ["2024-01-02"]
    assert json.loads(result[1].read_bytes("data")) == ["2024-01-03"]
    assert [e["type"] for e in journal.events()] == ["asked", "received"]
    assert json.loads((tmp_path / "manifest.json").read_text())["status"] == "success"


def test_reject_and_strict_never_construct_adapter(tmp_path):
    def factory():
        pytest.fail("factory must not run")

    for policy, on_gap in [("strict_local", "dispatch"), ("local_first", "reject")]:
        with pytest.raises(GapError):
            preflight(
                demand={CELL},
                source="source",
                schema_version="1",
                pins=[],
                extractors=TrustedExtractors({}),
                journal=RequestJournal(tmp_path / "journal"),
                manifest_path=tmp_path / f"{policy}.json",
                run_id="r",
                request_id="q",
                read_policy=policy,
                on_gap=on_gap,
                adapter_factory=factory,
            )
        assert json.loads((tmp_path / f"{policy}.json").read_text())["status"] == "failure"
    assert not (tmp_path / "journal").exists()


def test_partial_response_refuses_replay_and_records_outcome(tmp_path):
    new = revision(tmp_path / "new", ["2024-01-02"])
    journal = RequestJournal(tmp_path / "journal")
    with pytest.raises(GapError):
        preflight(
            demand={CELL, OTHER},
            source="source",
            schema_version="1",
            pins=[],
            extractors=TrustedExtractors({("source", "1", "daily"): extract}),
            journal=journal,
            manifest_path=tmp_path / "manifest",
            run_id="r",
            request_id="q",
            read_policy="local_first",
            adapter_factory=lambda: lambda gaps: [new],
        )
    assert journal.events()[-1]["type"] == "partial"
    assert json.loads((tmp_path / "manifest").read_text())["status"] == "failure"


def test_unregistered_extractor_is_refused(tmp_path):
    pin = revision(tmp_path / "old", ["2024-01-02"])
    with pytest.raises(ValueError, match="extractor"):
        preflight(
            demand={CELL},
            source="source",
            schema_version="1",
            pins=[pin],
            extractors=TrustedExtractors({}),
            journal=RequestJournal(tmp_path / "journal"),
            manifest_path=tmp_path / "manifest",
            run_id="r",
            request_id="q",
            read_policy="strict_local",
        )


def test_invalid_policies_do_not_consume_inputs_or_write(tmp_path):
    def forbidden():
        pytest.fail("input was evaluated")
        yield CELL

    for policy, gap in [("invalid", "dispatch"), ("live", "invalid")]:
        with pytest.raises(ValueError, match="policy"):
            preflight(
                demand=forbidden(),
                source="source",
                schema_version="1",
                pins=forbidden(),
                extractors=TrustedExtractors({}),
                journal=RequestJournal(tmp_path / "journal"),
                manifest_path=tmp_path / "manifest",
                run_id="r",
                request_id="q",
                read_policy=policy,
                on_gap=gap,
            )
    assert not list(tmp_path.iterdir())


def test_asked_precedes_factory_and_duplicate_never_constructs(tmp_path):
    journal = RequestJournal(tmp_path / "journal")
    calls = []

    def factory():
        calls.append(journal.events())
        raise RuntimeError("secret /private/path")

    args = {
        "demand": {CELL},
        "source": "source",
        "schema_version": "1",
        "pins": [],
        "extractors": TrustedExtractors({}),
        "journal": journal,
        "manifest_path": tmp_path / "manifest",
        "run_id": "r",
        "request_id": "q",
        "adapter_factory": factory,
    }
    with pytest.raises(RuntimeError):
        preflight(**args)
    assert calls[0][0]["type"] == "asked"
    with pytest.raises(ValueError):
        preflight(**args)
    assert len(calls) == 1
    assert "secret" not in (tmp_path / "manifest").read_text()


def test_interrupted_request_recomputes_fresh_gaps(tmp_path):
    old = revision(tmp_path / "old", ["2024-01-02"])
    new = revision(tmp_path / "new", ["2024-01-03"])
    journal = RequestJournal(tmp_path / "journal")
    args = {
        "demand": {CELL, OTHER},
        "source": "source",
        "schema_version": "1",
        "extractors": TrustedExtractors({("source", "1", "daily"): extract}),
        "journal": journal,
        "manifest_path": tmp_path / "manifest",
        "run_id": "r",
    }

    def interrupted(gaps):
        raise RuntimeError("interrupted")

    with pytest.raises(RuntimeError):
        preflight(**args, pins=[], request_id="first", adapter_factory=lambda: interrupted)
    calls = []

    def dispatch(gaps):
        calls.append(gaps)
        return [new]

    result = preflight(**args, pins=[old], request_id="second", adapter_factory=lambda: dispatch)
    assert calls == [frozenset({OTHER})]
    assert [event["type"] for event in journal.events()] == ["asked", "asked", "received"]
    assert result[0].read_bytes("data") == b'["2024-01-02"]'


def test_replay_keeps_admitted_identity_and_checks_all_before_success(tmp_path):
    pin = revision(tmp_path / "old", ["2024-01-02"])

    def replacing_extractor(reader):
        value = extract(reader)
        original = pin.root / "data"
        original.rename(pin.root / "previous")
        original.write_bytes((pin.root / "previous").read_bytes())
        return value

    with pytest.raises(RevisionVerificationError):
        preflight(
            demand={CELL},
            source="source",
            schema_version="1",
            pins=[pin],
            extractors=TrustedExtractors({("source", "1", "daily"): replacing_extractor}),
            journal=RequestJournal(tmp_path / "journal"),
            manifest_path=tmp_path / "manifest",
            run_id="r",
            request_id="q",
            read_policy="strict_local",
        )
    assert json.loads((tmp_path / "manifest").read_text())["status"] == "failure"


def test_corrupt_revision_rejected_without_dispatch(tmp_path):
    pin = revision(tmp_path / "old", ["2024-01-02"])
    (pin.root / "data").write_bytes(b"corrupt")
    with pytest.raises(RevisionVerificationError):
        preflight(
            demand={CELL},
            source="source",
            schema_version="1",
            pins=[pin],
            extractors=TrustedExtractors({("source", "1", "daily"): extract}),
            journal=RequestJournal(tmp_path / "journal"),
            manifest_path=tmp_path / "manifest",
            run_id="r",
            request_id="q",
            read_policy="strict_local",
            adapter_factory=lambda: pytest.fail("unexpected construction"),
        )


def test_strict_local_manifest_distinguishes_host_and_external_counts(tmp_path):
    pin = revision(tmp_path / "old", ["2024-01-02"])
    callback_activity = []

    def unobserved_extractor(reader):
        callback_activity.append("unobserved nested activity")
        return extract(reader)

    readers = preflight(
        demand={CELL},
        source="source",
        schema_version="1",
        pins=[pin],
        extractors=TrustedExtractors({("source", "1", "daily"): unobserved_extractor}),
        journal=RequestJournal(tmp_path / "journal"),
        manifest_path=tmp_path / "manifest",
        run_id="r",
        request_id="q",
        read_policy="strict_local",
    )
    assert callback_activity == ["unobserved nested activity"]
    assert readers[0].read_bytes("data") == b'["2024-01-02"]'
    manifest = json.loads((tmp_path / "manifest").read_text())
    assert manifest["strict_local_zero_host_live"] is True
    assert manifest.get("strict_local_zero_live") is None
    assert manifest["host_counters"]["constructor_attempts"] == 0
    assert manifest["host_counters"]["dispatch_attempts"] == 0
    assert manifest["nested_live_transport"] is None


def test_counter_failure_never_claims_success(tmp_path, monkeypatch):
    import joseph_dal.preflight as module

    pin = revision(tmp_path / "old", ["2024-01-02"])
    monkeypatch.setattr(module, "_strict_local_counts_valid", lambda counters: False, raising=False)
    with pytest.raises(ValueError):
        preflight(
            demand={CELL},
            source="source",
            schema_version="1",
            pins=[pin],
            extractors=TrustedExtractors({("source", "1", "daily"): extract}),
            journal=RequestJournal(tmp_path / "journal"),
            manifest_path=tmp_path / "manifest",
            run_id="r",
            request_id="q",
            read_policy="strict_local",
        )
    manifest = json.loads((tmp_path / "manifest").read_text())
    assert manifest["status"] == "failure"
    assert manifest["strict_local_zero_host_live"] is None
    assert manifest["strict_local_zero_live"] is None


def test_returned_reader_rejects_identical_file_replacement(tmp_path):
    pin = revision(tmp_path / "old", ["2024-01-02"])
    readers = preflight(
        demand={CELL},
        source="source",
        schema_version="1",
        pins=[pin],
        extractors=TrustedExtractors({("source", "1", "daily"): extract}),
        journal=RequestJournal(tmp_path / "journal"),
        manifest_path=tmp_path / "manifest",
        run_id="r",
        request_id="q",
        read_policy="strict_local",
    )
    original = pin.root / "data"
    original.rename(pin.root / "previous")
    original.write_bytes((pin.root / "previous").read_bytes())
    with pytest.raises(RevisionVerificationError):
        readers[0].read_bytes("data")


def test_factory_failure_manifest_does_not_include_exception_message(tmp_path):
    def factory():
        raise RuntimeError("secret /private/path")

    with pytest.raises(RuntimeError):
        preflight(
            demand={CELL},
            source="source",
            schema_version="1",
            pins=[],
            extractors=TrustedExtractors({}),
            journal=RequestJournal(tmp_path / "journal"),
            manifest_path=tmp_path / "manifest",
            run_id="r",
            request_id="q",
            adapter_factory=factory,
        )
    manifest = (tmp_path / "manifest").read_text()
    assert "secret" not in manifest
    assert "/private/path" not in manifest
    assert json.loads(manifest)["error"] == "RuntimeError"


def test_default_live_dispatches_gaps_and_replays(tmp_path):
    new = revision(tmp_path / "new", ["2024-01-02"])
    journal = RequestJournal(tmp_path / "journal")
    requests = []

    def dispatch(gaps):
        requests.append(gaps)
        return [new]

    readers = preflight(
        demand={CELL},
        source="source",
        schema_version="1",
        pins=[],
        extractors=TrustedExtractors({("source", "1", "daily"): extract}),
        journal=journal,
        manifest_path=tmp_path / "manifest",
        run_id="r",
        request_id="q",
        adapter_factory=lambda: dispatch,
    )
    assert requests == [frozenset({CELL})]
    assert readers[0].read_bytes("data") == b'["2024-01-02"]'
    assert [event["type"] for event in journal.events()] == ["asked", "received"]
    manifest = json.loads((tmp_path / "manifest").read_text())
    assert (manifest["status"], manifest["read_policy"], manifest["on_gap"]) == (
        "success",
        "live",
        "dispatch",
    )


def test_local_first_publication_failure_blocks_replay(tmp_path):
    old = revision(tmp_path / "old", ["2024-01-02"])
    journal = RequestJournal(tmp_path / "journal")
    requests = []

    def dispatch(gaps):
        requests.append(gaps)
        raise RuntimeError("publication failed")

    with pytest.raises(RuntimeError, match="publication failed"):
        preflight(
            demand={CELL, OTHER},
            source="source",
            schema_version="1",
            pins=[old],
            extractors=TrustedExtractors({("source", "1", "daily"): extract}),
            journal=journal,
            manifest_path=tmp_path / "manifest",
            run_id="r",
            request_id="q",
            read_policy="local_first",
            adapter_factory=lambda: dispatch,
        )
    assert requests == [frozenset({OTHER})]
    assert (old.root / "data").read_bytes() == b'["2024-01-02"]'
    assert [event["type"] for event in journal.events()] == ["asked"]
    manifest = json.loads((tmp_path / "manifest").read_text())
    assert manifest["status"] == "failure"
    assert manifest["error"] == "RuntimeError"
    assert manifest["new_pins"] == []


@pytest.mark.parametrize("foreign_is_returned", [False, True])
def test_local_first_rejects_foreign_source_pins(tmp_path, foreign_is_returned):
    old = revision(tmp_path / "old", ["2024-01-02"])
    foreign = revision(tmp_path / "foreign", ["2024-01-03"], source="other-source")
    journal = RequestJournal(tmp_path / "journal")
    requests = []

    def dispatch(gaps):
        requests.append(gaps)
        return [foreign]

    with pytest.raises(ValueError, match="source or schema mismatch"):
        preflight(
            demand={CELL, OTHER},
            source="source",
            schema_version="1",
            pins=[old] if foreign_is_returned else [old, foreign],
            extractors=TrustedExtractors({("source", "1", "daily"): extract}),
            journal=journal,
            manifest_path=tmp_path / "manifest",
            run_id="r",
            request_id="q",
            read_policy="local_first",
            adapter_factory=lambda: dispatch,
        )
    assert requests == ([frozenset({OTHER})] if foreign_is_returned else [])
    assert [event["type"] for event in journal.events()] == (
        ["asked"] if foreign_is_returned else []
    )
    assert json.loads((tmp_path / "manifest").read_text())["status"] == "failure"
    assert (old.root / "data").read_bytes() == b'["2024-01-02"]'
    assert (foreign.root / "data").read_bytes() == b'["2024-01-03"]'


def public_revision(root, days):
    item = revision(root, days)
    (root / "receipt.json").write_text(item.receipt)
    return item


class PublicLocalProvider:
    source = "source"
    schema_version = "1"
    capability_id = "daily"
    read_policy = "strict_local"
    transports = ("file",)

    def coverage(self, reader):
        return extract(reader)

    def acquire(self, gaps):
        pytest.fail("strict local must not acquire")


def test_public_local_first_dispatches_only_gaps_and_records_outcome(tmp_path):
    from joseph_dal.preflight import SourceSpec
    from joseph_dal.preflight import preflight as public_preflight

    old = public_revision(tmp_path / "old", ["2024-01-02"])
    new = public_revision(tmp_path / "new", ["2024-01-03"])

    class Provider(PublicLocalProvider):
        read_policy = "local_first"
        work_dir = tmp_path / "run"

        def __init__(self):
            self.requests = []

        def acquire(self, gaps):
            self.requests.append(gaps)
            return [new.root]

    provider = Provider()
    result = public_preflight({CELL, OTHER}, SourceSpec(provider, revisions=(old.root,)))
    assert provider.requests == [frozenset({OTHER})]
    assert [item.revision.record for item in result.revisions] == [old.pin, new.pin]
    assert [json.loads(item.revision.read_bytes("data")) for item in result.revisions] == [
        ["2024-01-02"],
        ["2024-01-03"],
    ]
    assert [event["type"] for event in result.journal] == ["asked", "received"]
    assert json.loads((provider.work_dir / "manifest.json").read_text())["status"] == "success"


@pytest.mark.parametrize("policy,on_gap", [("strict_local", "dispatch"), ("local_first", "reject")])
def test_public_reject_and_strict_never_acquire(tmp_path, policy, on_gap):
    from joseph_dal.preflight import preflight as public_preflight

    provider = PublicLocalProvider()
    provider.read_policy = policy
    provider.on_gap = on_gap
    provider.work_dir = tmp_path / "run"
    with pytest.raises(GapError) as exc:
        public_preflight({CELL}, provider)
    assert exc.value.gaps == {CELL}
    assert exc.value.journal == []
    assert exc.value.manifest["status"] == "failure"
    assert not (provider.work_dir / "journal.jsonl").exists()


@pytest.mark.parametrize("foreign_is_returned", [False, True])
def test_public_local_first_rejects_foreign_source(tmp_path, foreign_is_returned):
    from joseph_dal.preflight import SourceSpec
    from joseph_dal.preflight import preflight as public_preflight

    old = public_revision(tmp_path / "old", ["2024-01-02"])
    foreign = revision(tmp_path / "foreign", ["2024-01-03"], source="other-source")
    (foreign.root / "receipt.json").write_text(foreign.receipt)

    class Provider(PublicLocalProvider):
        read_policy = "local_first"
        work_dir = tmp_path / "run"

        def __init__(self):
            self.requests = []

        def acquire(self, gaps):
            self.requests.append(gaps)
            return [foreign.root]

    provider = Provider()
    roots = (old.root,) if foreign_is_returned else (old.root, foreign.root)
    with pytest.raises(ValueError, match="identity mismatch") as exc:
        public_preflight({CELL, OTHER}, SourceSpec(provider, revisions=roots))
    assert provider.requests == ([frozenset({OTHER})] if foreign_is_returned else [])
    assert [event["type"] for event in exc.value.journal] == (
        ["asked"] if foreign_is_returned else []
    )
    assert exc.value.manifest["status"] == "failure"
    assert (old.root / "data").read_bytes() == b'["2024-01-02"]'
    assert (foreign.root / "data").read_bytes() == b'["2024-01-03"]'


def test_public_partial_response_records_outcome(tmp_path):
    from joseph_dal.preflight import preflight as public_preflight

    item = public_revision(tmp_path / "new", ["2024-01-02"])

    class Provider(PublicLocalProvider):
        read_policy = "local_first"
        work_dir = tmp_path / "run"

        def acquire(self, gaps):
            return [item.root]

    with pytest.raises(GapError) as exc:
        public_preflight({CELL, OTHER}, Provider())
    assert exc.value.gaps == {OTHER}
    assert [event["type"] for event in exc.value.journal] == ["asked", "partial"]
    assert exc.value.manifest["status"] == "failure"


def test_public_local_first_publication_failure_blocks_replay(tmp_path):
    from joseph_dal.preflight import SourceSpec
    from joseph_dal.preflight import preflight as public_preflight

    old = public_revision(tmp_path / "old", ["2024-01-02"])

    class Provider(PublicLocalProvider):
        read_policy = "local_first"
        work_dir = tmp_path / "run"

        def __init__(self):
            self.requests = []

        def acquire(self, gaps):
            self.requests.append(gaps)
            raise RuntimeError("publication failed")

    provider = Provider()
    with pytest.raises(RuntimeError, match="publication failed") as exc:
        public_preflight({CELL, OTHER}, SourceSpec(provider, revisions=(old.root,)))
    assert provider.requests == [frozenset({OTHER})]
    assert (old.root / "data").read_bytes() == b'["2024-01-02"]'
    assert [event["type"] for event in exc.value.journal] == ["asked"]
    assert exc.value.manifest["status"] == "failure"
    assert exc.value.manifest["error"] == "RuntimeError"
    assert len(exc.value.manifest["revisions"]) == 1


def test_public_strict_local_gap_refuses_acquisition_and_records_failure(tmp_path):
    from joseph_dal.preflight import preflight as public_preflight

    provider = PublicLocalProvider()
    provider.work_dir = tmp_path / "run"
    with pytest.raises(GapError) as failure:
        public_preflight({CELL}, provider)
    assert failure.value.gaps == frozenset({CELL})
    assert failure.value.journal == []
    assert json.loads((provider.work_dir / "manifest.json").read_text())["status"] == "failure"
    assert not (provider.work_dir / "journal.jsonl").exists()


def test_public_strict_local_reports_only_host_live_counts(tmp_path):
    from joseph_dal.preflight import SourceSpec
    from joseph_dal.preflight import preflight as public_preflight

    item = public_revision(tmp_path / "old", ["2024-01-02"])
    activity = []

    class Provider(PublicLocalProvider):
        def coverage(self, reader):
            activity.append("unobserved nested activity")
            return super().coverage(reader)

    result = public_preflight({CELL}, SourceSpec(Provider(), revisions=(item.root,)))
    assert activity == ["unobserved nested activity"]
    assert result.revisions[0].revision.read_bytes("data") == b'["2024-01-02"]'
    assert result.manifest["strict_local_zero_host_live"] is True
    assert result.manifest.get("strict_local_zero_live") is None
    assert result.manifest["host_counters"]["constructor_attempts"] == 0
    assert result.manifest["host_counters"]["dispatch_attempts"] == 0
    assert result.manifest["nested_live_transport"] is None


def test_public_strict_local_rejects_replacement_during_coverage(tmp_path):
    from joseph_dal.preflight import SourceSpec
    from joseph_dal.preflight import preflight as public_preflight

    item = public_revision(tmp_path / "old", ["2024-01-02"])

    class Provider(PublicLocalProvider):
        def coverage(self, reader):
            value = super().coverage(reader)
            original = item.root / "data"
            original.rename(item.root / "previous")
            original.write_bytes((item.root / "previous").read_bytes())
            return value

    provider = Provider()
    provider.work_dir = tmp_path / "run"
    with pytest.raises(RevisionVerificationError):
        public_preflight({CELL}, SourceSpec(provider, revisions=(item.root,)))
    assert json.loads((provider.work_dir / "manifest.json").read_text())["status"] == "failure"


def test_public_strict_local_rejects_corrupt_revision_without_acquisition(tmp_path):
    from joseph_dal.preflight import SourceSpec
    from joseph_dal.preflight import preflight as public_preflight

    item = public_revision(tmp_path / "old", ["2024-01-02"])
    (item.root / "data").write_bytes(b"corrupt")
    with pytest.raises(RevisionVerificationError):
        public_preflight({CELL}, SourceSpec(PublicLocalProvider(), revisions=(item.root,)))


def test_public_strict_local_reader_rejects_identical_replacement(tmp_path):
    from joseph_dal.preflight import SourceSpec
    from joseph_dal.preflight import preflight as public_preflight

    item = public_revision(tmp_path / "old", ["2024-01-02"])
    result = public_preflight({CELL}, SourceSpec(PublicLocalProvider(), revisions=(item.root,)))
    original = item.root / "data"
    original.rename(item.root / "previous")
    original.write_bytes((item.root / "previous").read_bytes())
    with pytest.raises(RevisionVerificationError):
        result.revisions[0].revision.read_bytes("data")


def test_public_strict_local_counter_failure_never_claims_success(tmp_path, monkeypatch):
    import importlib

    from joseph_dal.preflight import SourceSpec
    from joseph_dal.preflight import preflight as public_preflight

    module = importlib.import_module("joseph_dal.preflight")
    item = public_revision(tmp_path / "old", ["2024-01-02"])
    monkeypatch.setattr(module, "_strict_local_counts_valid", lambda counters: False)
    provider = PublicLocalProvider()
    provider.work_dir = tmp_path / "run"
    with pytest.raises(ValueError):
        public_preflight({CELL}, SourceSpec(provider, revisions=(item.root,)))
    manifest = json.loads((provider.work_dir / "manifest.json").read_text())
    assert manifest["status"] == "failure"
    assert manifest["strict_local_zero_host_live"] is None
    assert manifest["strict_local_zero_live"] is None
