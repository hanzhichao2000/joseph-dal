import json
import shutil
from datetime import date

import pytest
from test_preflight import extract, revision

from joseph_dal.coverage import CoverageCell
from joseph_dal.exceptions import RevisionVerificationError
from joseph_dal.journal import RequestJournal
from joseph_dal.preflight import TrustedExtractors
from joseph_dal.preflight_cache import CoverageCache, cached_preflight


def cell(day):
    return CoverageCell("daily", date(2024, 1, day), "A")


def setup(tmp_path, *pins):
    retained = tmp_path / "retained"
    retained.mkdir()
    records = {}
    for pin in pins:
        root = retained / pin.root.name
        shutil.copytree(pin.root, root)
        (root / "receipt.json").write_text(pin.receipt)
        records[root] = pin.pin
    cache = CoverageCache(
        tmp_path / "cache", retained, receipt_name="receipt.json", trusted_pin=records.get
    )
    args = {"cache": cache, "today": date(2024, 1, 15), "week_start": lambda day: date(2024, 1, 15)}
    args.update(demand=[cell(2)], source="source", schema_version="1", capability_id="daily")
    args.update(extractors=TrustedExtractors({("source", "1", "daily"): extract}))
    args.update(compatible=lambda reader: True, journal=RequestJournal(tmp_path / "journal"))
    args.update(manifest_path=tmp_path / "manifest", run_id="r", request_id="q")
    return args


def test_failure_reports_stderr_and_preserves_pin(tmp_path, capsys):
    old = revision(tmp_path / "old", ["2024-01-02"])
    args = setup(tmp_path, old)
    args["demand"] = [cell(2), cell(3)]

    def fail(gaps):
        raise RuntimeError("failure")

    args["adapter_factory"] = lambda: fail
    with pytest.raises(RuntimeError, match="failure"):
        cached_preflight(**args)
    output = capsys.readouterr()
    assert output.out == ""
    assert "reused=1 remaining=1 verified=1" in output.err.splitlines()[-1]
    assert (tmp_path / "retained" / "old" / "data").exists()
    assert json.loads((tmp_path / "manifest").read_text())["status"] == "failure"


def test_partial_new_pin_reports_verified_coverage(tmp_path, capsys):
    fresh = revision(tmp_path / "fresh", ["2024-01-02"])
    args = setup(tmp_path)
    args["demand"] = [cell(2), cell(3)]
    args["adapter_factory"] = lambda: lambda gaps: [fresh]
    with pytest.raises(ValueError, match="uncovered"):
        cached_preflight(**args)
    assert "reused=0 remaining=1 verified=1" in capsys.readouterr().err.splitlines()[-1]


def test_final_validation_failure_does_not_claim_verified(tmp_path, capsys):
    fresh = revision(tmp_path / "fresh", ["2024-01-02"])
    old = revision(tmp_path / "old", ["2024-01-03"])
    args = setup(tmp_path, old)
    args["demand"] = [cell(2), cell(3)]

    def corrupt(reader):
        value = extract(reader)
        (fresh.root / "data").write_bytes(b"corrupt")
        return value

    args["extractors"] = TrustedExtractors({("source", "1", "daily"): corrupt})
    args["adapter_factory"] = lambda: lambda gaps: [fresh]
    with pytest.raises(RevisionVerificationError):
        cached_preflight(**args)
    assert "reused=1 remaining=1 verified=1" in capsys.readouterr().err.splitlines()[-1]


def test_index_runtime_failure_reports_finished(tmp_path, capsys, monkeypatch):
    args = setup(tmp_path)

    def fail(rows):
        raise RuntimeError("index failure")

    monkeypatch.setattr(args["cache"], "write_index", fail)
    with pytest.raises(RuntimeError, match="index failure"):
        cached_preflight(**args)
    assert "reused=0 remaining=1 verified=0" in capsys.readouterr().err.splitlines()[-1]


def test_corrupt_candidate_dispatches(tmp_path):
    bad = revision(tmp_path / "bad", ["2024-01-02"])
    fresh = revision(tmp_path / "fresh", ["2024-01-02"])
    (bad.root / "data").write_bytes(b"corrupt")
    args = setup(tmp_path, bad)
    calls = []
    args["adapter_factory"] = lambda: lambda gaps: calls.append(gaps) or [fresh]
    assert [r.record.revision_id for r in cached_preflight(**args)] == ["fresh"]
    assert calls == [frozenset({cell(2)})]
    args["compatible"] = lambda reader: False
    args["request_id"] = "second"
    with pytest.raises(ValueError, match="semantic"):
        cached_preflight(**args)


def test_index_wire_format_and_corruption(tmp_path):
    cache = CoverageCache(tmp_path / "cache", tmp_path / "retained")
    rows = [{"revision_id": "a", "cells": []}]
    cache.write_index(rows)
    index = cache.index / "preflight-coverage-index.json"
    assert json.loads(index.read_text()) == {
        "format": "joseph-dal.preflight-coverage-index",
        "version": 1,
        "rows": rows,
    }
    assert cache.read_index() == rows
    corrupt = b"{broken\xff"
    index.write_bytes(corrupt)
    assert cache.read_index() is None
    cache.write_index(rows)
    assert index.read_bytes() == corrupt
    assert cache.read_index() is None
    index.unlink()
    cache.write_index(rows)
    assert cache.read_index() == rows


def test_foreign_files_and_link_targets_are_not_touched(tmp_path):
    cache = CoverageCache(tmp_path / "cache", tmp_path / "retained")
    cache.write_index([])
    foreign = cache.index / "foreign.json"
    foreign.write_text("keep")
    index = cache.index / "preflight-coverage-index.json"
    index.unlink()
    victim = tmp_path / "victim"
    victim.write_text("keep")
    index.symlink_to(victim)
    cache.write_index([{"revision_id": "new"}])
    assert index.is_symlink()
    assert victim.read_text() == foreign.read_text() == "keep"


def test_index_write_failure_does_not_block_discovery(tmp_path):
    old = revision(tmp_path / "old", ["2024-01-02"])
    args = setup(tmp_path, old)
    args["cache"].index.mkdir()
    (args["cache"].index / "preflight-coverage-index.json").mkdir()
    assert [r.record.revision_id for r in cached_preflight(**args)] == ["old"]
    assert (args["cache"].index / "preflight-coverage-index.json").is_dir()
