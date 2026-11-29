import hashlib
import json
from datetime import date
from pathlib import Path

import pytest
from joseph_api import RevisionFile, RevisionRecord

from joseph_dal.coverage import Coverage, CoverageCell
from joseph_dal.exceptions import RevisionVerificationError
from joseph_dal.journal import RequestJournal
from joseph_dal.preflight import GapError, PinInput, TrustedExtractors, preflight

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
