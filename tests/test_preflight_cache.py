import json
from datetime import date

import pytest
from test_preflight import revision

from joseph_dal.coverage import Coverage, CoverageCell
from joseph_dal.preflight import GapError, SourceSpec, preflight
from joseph_dal.preflight_cache import cached_preflight


def cell(day):
    return CoverageCell("daily", date(2024, 1, day), "A")


class Provider:
    transports = ("file",)
    source = "source"
    schema_version = "1"
    read_policy = "local_first"

    def __init__(self, acquired=()):
        self.acquired = acquired
        self.requests = []
        self.work_dir = None

    def closed_week_before(self):
        return date(2024, 1, 8)

    def compatible(self, reader):
        return True

    def coverage(self, reader):
        with reader.open_verified("data") as stream:
            days = json.load(stream)
        return Coverage(
            "source", "1", frozenset(cell(date.fromisoformat(d).day) for d in days), True
        )

    def acquire(self, gaps):
        self.requests.append(gaps)
        return self.acquired


def test_cached_preflight_requires_explicit_cache():
    with pytest.raises(TypeError):
        cached_preflight([cell(2)], Provider())


def test_cache_is_opt_in_and_dispatches_only_missing_cells(tmp_path):
    retained = tmp_path / "retained"
    retained.mkdir()
    old = revision(retained / "old", ["2024-01-02"])
    fresh = revision(tmp_path / "fresh", ["2024-01-03"])
    for item in (old, fresh):
        (item.root / "receipt.json").write_text(item.receipt)
    provider = Provider([fresh.root])
    provider.work_dir = tmp_path / "run"
    result = cached_preflight([cell(2), cell(3)], SourceSpec(provider), retained)
    assert provider.requests == [frozenset({cell(3)})]
    assert [r.scope for r in result.revisions] == [frozenset({cell(2)}), frozenset({cell(3)})]
    assert [event["type"] for event in result.journal] == ["asked", "received"]
    assert old.root.joinpath("data").exists()
    provider.read_policy = "strict_local"
    with pytest.raises(ValueError, match="uncovered"):
        preflight([cell(2)], SourceSpec(provider))


def test_cache_rejects_inactive_or_ambiguous_configuration(tmp_path):
    provider = Provider()
    provider.read_policy = "strict_local"
    with pytest.raises(ValueError, match="local_first"):
        cached_preflight([cell(2)], SourceSpec(provider), tmp_path)
    provider.read_policy = "local_first"
    for spec in (SourceSpec(provider, revisions=(tmp_path,)), SourceSpec(provider, manifest={})):
        with pytest.raises(ValueError, match="cannot combine"):
            cached_preflight([cell(2)], spec, tmp_path)


def test_oversized_receipt_is_rejected(tmp_path):
    from joseph_dal.exceptions import RevisionVerificationError
    from joseph_dal.verify import admit_receipt_file

    item = revision(tmp_path / "revision", ["2024-01-02"])
    (item.root / "receipt.json").write_bytes(item.receipt.encode() + b" " * (8 * 1024 * 1024))
    with pytest.raises(RevisionVerificationError, match="receipt"):
        admit_receipt_file(item.root, "receipt.json")


def test_cached_preflight_ephemeral_reuses_verified_pin(tmp_path, monkeypatch):
    import os

    retained = tmp_path / "cache"
    retained.mkdir()
    item = revision(retained / "revision", ["2024-01-02"])
    (item.root / "receipt.json").write_text(item.receipt)
    provider = Provider()
    provider.work_dir = tmp_path / "run"
    calls = []
    monkeypatch.setattr(os, "fsync", lambda fd: calls.append(fd))
    for _ in range(2):
        result = cached_preflight([cell(2)], provider, retained, persist_manifest=False)
        assert result.revisions[0].revision.record == item.pin
        assert result.revisions[0].scope == frozenset({cell(2)})
        assert result.gaps == frozenset()
    assert provider.requests == []
    assert calls == []
    assert not (provider.work_dir / "manifest.json").exists()
    (item.root / "data").write_text("corrupt")
    provider.work_dir = tmp_path / "failure"
    with pytest.raises(GapError) as failure:
        cached_preflight([cell(2)], provider, retained, persist_manifest=False)
    assert failure.value.gaps == frozenset({cell(2)})
    assert provider.requests == [frozenset({cell(2)})]
