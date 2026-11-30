import pytest
from test_preflight import extract, revision
from test_preflight_cache import cell, setup

from joseph_dal.preflight import TrustedExtractors
from joseph_dal.preflight_cache import CoverageCache, cached_preflight


def test_index_cells_prioritize_requested_candidate_but_not_conflict_detection(tmp_path):
    a = revision(tmp_path / "a", ["2024-01-02"])
    b = revision(tmp_path / "b", ["2024-01-02"])
    args = setup(tmp_path, a, b)
    args["cache"].write_index(
        [
            {"revision_id": "a", "cells": []},
            {
                "revision_id": "b",
                "cells": [{"capability_id": "daily", "day": "2024-01-02", "symbol": "A"}],
            },
        ]
    )
    seen = []

    def tracked(reader):
        seen.append(reader.record.revision_id)
        return extract(reader)

    args["extractors"] = TrustedExtractors({("source", "1", "daily"): tracked})
    with pytest.raises(ValueError, match="equality"):
        cached_preflight(**args)
    assert seen == ["b", "a"]


def test_existing_joseph_cache_user_file_is_preserved(tmp_path):
    directory = tmp_path / "cache"
    directory.mkdir(mode=0o700)
    target = directory / ".joseph-cache"
    target.write_text("user data")
    cache = CoverageCache(directory, tmp_path / "retained")
    cache.write_index([{"revision_id": "new"}])
    assert target.read_text() == "user data"


def test_index_coordinates_are_sorted(tmp_path):
    pin = revision(tmp_path / "pin", ["2024-01-03", "2024-01-02"])
    args = setup(tmp_path, pin)
    args["demand"] = [cell(3), cell(2)]
    cached_preflight(**args)
    rows = args["cache"].read_index()
    assert rows[0]["cells"] == [
        {"capability_id": "daily", "day": "2024-01-02", "symbol": "A"},
        {"capability_id": "daily", "day": "2024-01-03", "symbol": "A"},
    ]
