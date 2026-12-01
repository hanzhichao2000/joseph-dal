from datetime import date

import pytest
from test_preflight import revision

from joseph_dal.coverage import Coverage, CoverageCell
from joseph_dal.preflight import GapError, SourceSpec, _preflight, preflight

CELL = CoverageCell("daily", date(2024, 1, 2), "A")


class Provider:
    source = "source"
    schema_version = "1"
    read_policy = "strict_local"

    def compatible(self, reader):
        return True

    def coverage(self, reader):
        return Coverage("source", "1", frozenset({CELL}), True)


def test_explicit_revision_rejects_schema_mismatch_even_if_compatible(tmp_path):
    item = revision(tmp_path / "revision", ["2024-01-02"])
    (item.root / "receipt.json").write_text(item.receipt)
    provider = Provider()
    provider.schema_version = "2"
    with pytest.raises(ValueError, match="revision identity mismatch"):
        preflight({CELL}, SourceSpec(provider, revisions=(item.root,)))


def test_acquired_revision_rejects_schema_mismatch_even_if_compatible(tmp_path):
    item = revision(tmp_path / "revision", ["2024-01-02"])
    (item.root / "receipt.json").write_text(item.receipt)
    provider = Provider()
    provider.schema_version = "2"
    provider.read_policy = "live"
    provider.work_dir = tmp_path / "run"
    provider.acquire = lambda gaps: [item.root]
    with pytest.raises(ValueError, match="revision identity mismatch"):
        preflight({CELL}, provider)


def test_cache_does_not_reuse_schema_mismatch_even_if_compatible(tmp_path):
    cache = tmp_path / "cache"
    cache.mkdir()
    item = revision(cache / "revision", ["2024-01-02"])
    (item.root / "receipt.json").write_text(item.receipt)
    provider = Provider()
    provider.schema_version = "2"
    provider.read_policy = "local_first"
    provider.on_gap = "reject"
    provider.closed_week_before = lambda: date(2024, 1, 8)
    with pytest.raises(GapError):
        _preflight({CELL}, provider, cache_dir=cache)


def test_manifest_replay_rejects_schema_mismatch(tmp_path):
    item = revision(tmp_path / "revision", ["2024-01-02"])
    (item.root / "receipt.json").write_text(item.receipt)
    provider = Provider()
    result = preflight({CELL}, SourceSpec(provider, revisions=(item.root,)))
    provider.schema_version = "2"
    with pytest.raises(ValueError, match="manifest identity or demand mismatch"):
        preflight({CELL}, SourceSpec(provider, manifest=result.manifest))
    result.manifest["schema_version"] = "2"
    with pytest.raises(ValueError, match="revision identity mismatch"):
        preflight({CELL}, SourceSpec(provider, manifest=result.manifest))
