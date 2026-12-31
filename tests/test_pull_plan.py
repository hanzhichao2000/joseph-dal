from datetime import date

import pytest

from joseph_dal.pull_plan import eligibility, gaps, roster_evidence, window


def plan(dataset, today=date(2024, 2, 29), previous=None, update=False, start=None, end=None):
    return window(dataset, today, "latest", start, end, previous, update)


def test_window_leap_update_pending_and_identity():
    dataset = {"id": "sample", "entry": "default", "location": "main", "generation": 1}
    first = plan(dataset)
    assert (first["start"], first["end"]) == ("2023-02-28", "2024-02-29")
    updated = plan(dataset, date(2025, 3, 1), first, True)
    assert (updated["start"], updated["end"]) == ("2023-02-28", "2025-03-01")
    pending = dict(first, pending=True)
    assert plan(dataset, date(2025, 3, 1), pending, True) == pending
    with pytest.raises(ValueError):
        plan(dict(dataset, generation=2), previous=first, update=True)
    with pytest.raises(ValueError):
        plan(dataset, previous=first, update=True, start="2024-01-01")


def test_semantics_change_and_temporary_overrides():
    dataset = {"id": "x", "sources": {"daily": "a"}, "start": "2020-01-01"}
    first = plan(dataset)
    assert plan(dict(dataset, progress=True), start="2021-01-01")["semantic"] == first["semantic"]
    with pytest.raises(ValueError):
        plan(dict(dataset, sources={"daily": "b"}), previous=first, update=True)
    assert (
        plan(dict(dataset, sources={"daily": "b"}), previous=first)["semantic"] != first["semantic"]
    )


def test_gaps_compare_individual_revisions_and_sealed_rows():
    assert gaps(
        {"a": "1", "b": "2", "c": "3", "d": "4"}, {"a": "1", "b": "old", "d": "4"}, {"d"}
    ) == {"missing": ["c"], "revised": ["b"], "unknown": ["d"]}


def test_publication_requires_session_and_verified_clock():
    session = {
        "status": "open",
        "evidence": [{"pin": "p"}],
        "spans": [
            {
                "start": "2024-01-02T09:00:00+08:00",
                "end": "2024-01-02T09:05:00+08:00",
                "label": "end",
            }
        ],
    }
    now = "2024-01-02T09:05:00+08:00"
    assert eligibility("closed", session, None, now) == "closed"
    assert eligibility("unknown", session, None, now) == "unknown"
    assert eligibility("open", session, now, now) == "unknown"
    assert eligibility("open", session, now, now, clock="verified") == "available"
    assert (
        eligibility("open", session, "2024-01-02T09:06:00+08:00", now, clock="verified")
        == "pending"
    )


def test_roster_needs_every_applicable_evidence():
    evidence = {
        "manifest_pin": "p",
        "expected_digest": "d",
        "actual_digest": "d",
        "sessions_match": True,
        "breaker_members_verified": True,
        "extension_requested": True,
        "extension_sample_verified": False,
        "calendars_agree": True,
        "calendar_published_readback": True,
        "lifecycle_agrees": True,
        "universe_all": True,
        "all_listings_verified": False,
    }
    assert roster_evidence(**evidence) == {
        "eligible": False,
        "missing": ["extension_sample", "all_listings"],
    }
    evidence.update(extension_sample_verified=True, all_listings_verified=True)
    assert roster_evidence(**evidence)["eligible"]
