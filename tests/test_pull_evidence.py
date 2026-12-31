"""Synthetic futures evidence examples; no external data or provider access."""

from copy import deepcopy
from datetime import date, timedelta

import pytest

from joseph_dal.pull_evidence import _pin, validate

PRODUCTS = ["IF", "IH", "IC", "IM"]
FIXED_DAYS = ["2024-02-27", "2024-02-28", "2024-02-29"]


def pinned(data):
    return {"pin": _pin(data), "data": data}


def fixture(start: str, end: str) -> dict:
    """Synthetic evidence for 2024-02-28..29 or a closed subrange."""
    first, last = date.fromisoformat(start), date.fromisoformat(end)
    if not date(2024, 2, 28) <= first <= last <= date(2024, 2, 29):
        raise ValueError("fixture range must be within 2024-02-28..29")
    days = [(first + timedelta(days=i)).isoformat() for i in range((last - first).days + 1)]
    roster = {p: [p + "-SYN"] for p in PRODUCTS}
    manifest = {
        "start": FIXED_DAYS[0],
        "end": FIXED_DAYS[-1],
        "products": PRODUCTS,
        "breaker_days": FIXED_DAYS[:2],
        "sessions": {d: deepcopy(roster) for d in FIXED_DAYS},
        "published_5m_days": FIXED_DAYS,
    }
    calendar = {f"2024-02-{i:02d}": i in (28, 29) for i in range(1, 30)}
    members = {day: deepcopy(roster) for day in days}
    spans = {
        day: {p: [[day + "T09:00:00+08:00", day + "T09:10:00+08:00"]] for p in PRODUCTS}
        for day in days
    }
    five = {
        day: {p + "-SYN": [day + "T09:00:00+08:00", day + "T09:05:00+08:00"] for p in PRODUCTS}
        for day in days
    }
    return {
        "manifest": pinned(manifest),
        "calendar": pinned(calendar),
        "comparison_calendar": pinned(deepcopy(calendar)),
        "calendar_readback": pinned(deepcopy(calendar)),
        "members": pinned(members),
        "breaker_members": pinned(deepcopy(members)),
        "lifecycle": pinned({p + "-SYN": ["2024-01-01", "2024-12-31"] for p in PRODUCTS}),
        "session_spans": pinned(spans),
        "five_minute": pinned(five),
    }


def dataset(evidence):
    return {
        "asset": "futures",
        "timezone": "Asia/Shanghai",
        "universe": "verified-index-roster",
        "products": PRODUCTS,
        "frequency": ["1d", "1m", "5m"],
        "manifest_pin": evidence["manifest"]["pin"],
    }


def repin(evidence, name):
    evidence[name]["pin"] = _pin(evidence[name]["data"])


def test_fixture_full_and_subset_all_roles():
    for start, end in [("2024-02-28", "2024-02-29"), ("2024-02-29", "2024-02-29")]:
        evidence = fixture(start, end)
        for role in ("daily", "minute", "terms"):
            validate(dataset(evidence), role, evidence, start, end)


def test_manifest_and_independent_breaker_are_checked():
    evidence = fixture("2024-02-28", "2024-02-29")
    ds = dataset(evidence)
    evidence["manifest"]["data"]["products"].append("BAD")
    with pytest.raises(ValueError, match="pin"):
        validate(ds, "daily", evidence, "2024-02-28", "2024-02-29")
    repin(evidence, "manifest")
    with pytest.raises(ValueError, match="trusted"):
        validate(ds, "daily", evidence, "2024-02-28", "2024-02-29")
    evidence = fixture("2024-02-28", "2024-02-29")
    evidence["breaker_members"]["data"]["2024-02-28"]["IF"] = ["OTHER"]
    repin(evidence, "breaker_members")
    with pytest.raises(ValueError, match="breaker"):
        validate(dataset(evidence), "daily", evidence, "2024-02-28", "2024-02-29")


def test_calendar_conflict_readback_and_lifecycle_block():
    for name, modify, message in [
        ("comparison_calendar", lambda x: x.update({"2024-02-28": False}), "calendar"),
        ("calendar_readback", lambda x: x.update({"2024-02-28": False}), "readback"),
        ("lifecycle", lambda x: x.update({"IF-SYN": ["2024-03-01", "2024-12-31"]}), "lifecycle"),
    ]:
        evidence = fixture("2024-02-28", "2024-02-29")
        modify(evidence[name]["data"])
        repin(evidence, name)
        with pytest.raises(ValueError, match=message):
            validate(dataset(evidence), "daily", evidence, "2024-02-28", "2024-02-29")


def test_minute_grid_and_breaker_exception():
    evidence = fixture("2024-02-28", "2024-02-29")
    evidence["five_minute"]["data"]["2024-02-28"]["IF-SYN"] = []
    repin(evidence, "five_minute")
    validate(dataset(evidence), "minute", evidence, "2024-02-28", "2024-02-29")
    evidence["five_minute"]["data"]["2024-02-29"]["IF-SYN"] = []
    repin(evidence, "five_minute")
    with pytest.raises(ValueError, match="grid"):
        validate(dataset(evidence), "minute", evidence, "2024-02-28", "2024-02-29")
    evidence["session_spans"]["data"]["2024-02-28"].pop("IF")
    repin(evidence, "session_spans")
    with pytest.raises(ValueError, match="sessions"):
        validate(dataset(evidence), "minute", evidence, "2024-02-28", "2024-02-29")


def test_extension_requires_in_index_comparison_and_all_requires_roster():
    evidence = fixture("2024-02-28", "2024-02-29")
    evidence["manifest"]["data"]["end"] = "2024-02-28"
    repin(evidence, "manifest")
    ds = dataset(evidence)
    with pytest.raises(ValueError, match="extension_samples"):
        validate(ds, "daily", evidence, "2024-02-28", "2024-02-29")
    evidence["extension_samples"] = pinned(
        {"2024-02-28": deepcopy(evidence["members"]["data"]["2024-02-28"])}
    )
    validate(ds, "daily", evidence, "2024-02-28", "2024-02-29")
    evidence["extension_samples"]["data"]["2024-02-28"]["IF"] = ["OTHER"]
    repin(evidence, "extension_samples")
    with pytest.raises(ValueError, match="sample mismatch"):
        validate(ds, "daily", evidence, "2024-02-28", "2024-02-29")
    evidence = fixture("2024-02-28", "2024-02-29")
    ds = dict(dataset(evidence), universe="all")
    with pytest.raises(ValueError, match="all_listings"):
        validate(ds, "daily", evidence, "2024-02-28", "2024-02-29")
    evidence["all_listings"] = pinned(deepcopy(evidence["members"]["data"]))
    validate(ds, "daily", evidence, "2024-02-28", "2024-02-29")


def test_full_month_and_session_timezone_are_required():
    evidence = fixture("2024-02-29", "2024-02-29")
    del evidence["comparison_calendar"]["data"]["2024-02-01"]
    repin(evidence, "comparison_calendar")
    with pytest.raises(ValueError, match="calendar"):
        validate(dataset(evidence), "daily", evidence, "2024-02-29", "2024-02-29")
    evidence = fixture("2024-02-29", "2024-02-29")
    evidence["session_spans"]["data"]["2024-02-29"]["IF"] = [
        ["2024-02-29T09:00:00+00:00", "2024-02-29T09:10:00+00:00"]
    ]
    repin(evidence, "session_spans")
    with pytest.raises(ValueError, match="timezone"):
        validate(dataset(evidence), "minute", evidence, "2024-02-29", "2024-02-29")


def test_prelisting_needs_pinned_explicit_empty_membership():
    d = "2024-02-28"
    ev = fixture(d, d)
    ev["manifest"]["data"]["first_listing"] = {"IM": "2024-02-29"}
    ev["manifest"]["data"]["sessions"][d]["IM"] = []
    repin(ev, "manifest")
    for name in ("members", "breaker_members"):
        ev[name]["data"][d]["IM"] = []
        repin(ev, name)
    validate(dataset(ev), "daily", ev, d, d)
    del ev["breaker_members"]["data"][d]["IM"]
    repin(ev, "breaker_members")
    with pytest.raises(ValueError, match="pre-listing"):
        validate(dataset(ev), "daily", ev, d, d)
