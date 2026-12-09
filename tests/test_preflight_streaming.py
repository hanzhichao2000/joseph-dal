from datetime import date

from test_preflight import revision

from joseph_dal.coverage import CoverageCell
from joseph_dal.preflight import GapError, SourceSpec, preflight
from joseph_dal.verify import AdmittedRevision


def test_preflight_verifies_files_without_materializing_bytes(tmp_path, monkeypatch):
    cell = CoverageCell("daily", date(2024, 1, 2), "A")
    pin = revision(tmp_path / "revision", ["2024-01-02"])

    def reject_read_bytes(self, path):
        raise AssertionError("whole-file materialization")

    monkeypatch.setattr(AdmittedRevision, "read_bytes", reject_read_bytes)
    from test_preflight_cache import Provider

    (pin.root / "receipt.json").write_text(pin.receipt)
    provider = Provider()
    provider.read_policy = "strict_local"
    result = preflight({cell}, SourceSpec(provider, revisions=(pin.root,)))
    assert result.revisions[0].revision.record == pin.pin
    assert (
        result.manifest["host_counters"].items()
        >= {
            "constructor_attempts": 0,
            "constructor_successes": 0,
            "dispatch_attempts": 0,
            "dispatch_successes": 0,
        }.items()
    )
    assert result.manifest["strict_local_zero_host_live"] is True
    assert result.manifest["strict_local_zero_live"] is None


def test_cache_verification_does_not_materialize_bytes(tmp_path, monkeypatch):
    from test_preflight_cache import Provider

    from joseph_dal.preflight import SourceSpec
    from joseph_dal.preflight_cache import cached_preflight

    cell = CoverageCell("daily", date(2024, 1, 2), "A")
    retained = tmp_path / "retained"
    retained.mkdir()
    pin = revision(retained / "revision", ["2024-01-02"])
    (pin.root / "receipt.json").write_text(pin.receipt)

    def reject_read_bytes(self, path):
        raise AssertionError("whole-file materialization")

    monkeypatch.setattr(AdmittedRevision, "read_bytes", reject_read_bytes)
    result = cached_preflight(
        {cell},
        SourceSpec(Provider()),
        retained,
    )
    assert result.revisions[0].revision.record == pin.pin
    assert result.revisions[0].scope == frozenset({cell})


def test_failure_to_persist_evidence_does_not_mask_original_error(tmp_path, monkeypatch):
    import pytest

    def fail_persist(*args):
        raise OSError("evidence unavailable")

    monkeypatch.setattr("joseph_dal.preflight._persist", fail_persist)
    from test_preflight_cache import Provider

    provider = Provider()
    provider.read_policy = "strict_local"
    provider.work_dir = tmp_path / "run"
    with pytest.raises(GapError) as error:
        preflight({CoverageCell("daily", date(2024, 1, 2), "A")}, SourceSpec(provider))
    assert any("evidence unavailable" in note for note in error.value.__notes__)
