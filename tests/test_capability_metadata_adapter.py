from __future__ import annotations

import copy
import importlib.util
from pathlib import Path

import pytest

from joseph_dal.schemas import render_directory, validate_capability_id

PATH = Path(__file__).resolve().parents[1] / "tools" / "capability_metadata.py"
spec = importlib.util.spec_from_file_location("capability_metadata_adapter", PATH)
assert spec and spec.loader
adapter = importlib.util.module_from_spec(spec)
spec.loader.exec_module(adapter)


def test_registry_adapter_and_directory() -> None:
    doc = adapter.build_document("https://example.invalid/dal", "a" * 40, "0.4.12")
    record = doc["records"][0]
    assert record["id"] == "spot-bar-minute"
    data = record["extensions"]["dal"]["data"]
    assert data["interval"] == {
        "framework_minutes": 5,
        "additional_minutes": [],
        "provider_minutes": None,
    }
    assert data["discovery"]["status"] == data["historical_visibility"]["status"] == "unknown"
    assert data["readable_window"]["status"] == "unknown"
    adapter.validate_extension(data)
    adapter.validate_record(record)
    bad = copy.deepcopy(record)
    bad["id"] = "dal.spot-bar-minute"
    with pytest.raises(ValueError):
        adapter.validate_record(bad)
    with pytest.raises(ValueError):
        validate_capability_id("dal.spot-bar-minute")
    assert "`spot-bar-minute`" in render_directory()


def test_readable_window_does_not_prove_terms_visibility() -> None:
    doc = adapter.build_document("https://example.invalid/dal", "a" * 40, "0.4.12")
    data = doc["records"][0]["extensions"]["dal"]["data"]
    data["readable_window"] = {
        "status": "supported",
        "start": "2022-07-20",
        "end": "2022-08-23",
        "reason": "Illustrative pinned read.",
    }
    data["policy_evidence"] = [
        {
            "policy": "execution-terms pre-decision availability",
            "status": "unknown",
            "reference": "No independent evidence.",
            "conditions": [],
        }
    ]
    adapter.validate_extension(data)
    assert data["historical_visibility"]["status"] == "unknown"
    assert data["policy_evidence"][0]["status"] == "unknown"


def test_extension_rejects_invalid_fields() -> None:
    data = adapter.build_document("https://example.invalid/dal", "a" * 40, "0.4.12")["records"][0][
        "extensions"
    ]["dal"]["data"]
    for change in ("extra", "interval", "window", "evidence"):
        bad = copy.deepcopy(data)
        if change == "extra":
            bad["unexpected"] = 1
        elif change == "interval":
            bad["interval"]["provider_minutes"] = [True]
        elif change == "window":
            bad["readable_window"]["start"] = "2022-01-01"
        else:
            bad["policy_evidence"] = [{"policy": "terms", "status": "supported"}]
        with pytest.raises(ValueError):
            adapter.validate_extension(bad)


@pytest.mark.parametrize("section", ["discovery", "historical_visibility", "policy_evidence"])
def test_conditional_requires_checkable_predicates(section: str) -> None:
    data = adapter.build_document("https://example.invalid/dal", "a" * 40, "0.4.12")["records"][0][
        "extensions"
    ]["dal"]["data"]
    if section == "policy_evidence":
        item = {
            "policy": "terms",
            "reference": "declaration",
            "status": "conditional",
            "conditions": [],
        }
        data[section] = [item]
    else:
        item = data[section]
        item["status"] = "conditional"
    with pytest.raises(ValueError):
        adapter.validate_extension(data)
    for bad in (
        "only when ready",
        {"field": "unknown", "operator": "equals", "value": "x"},
        {"field": "interval_minutes", "operator": "equals", "value": True},
    ):
        item["conditions"] = [bad]
        with pytest.raises(ValueError):
            adapter.validate_extension(data)
    item["conditions"] = [{"field": "interval_minutes", "operator": "equals", "value": 5}]
    adapter.validate_extension(data)


def test_unbound_provider_intervals_and_positive_record_rejected() -> None:
    record = adapter.build_document("https://example.invalid/dal", "a" * 40, "0.4.12")["records"][0]
    data = record["extensions"]["dal"]["data"]
    for values in ([1], [5], []):
        data["interval"]["provider_minutes"] = values
        with pytest.raises(ValueError):
            adapter.validate_record(record)
    data["interval"]["provider_minutes"] = None
    for status in ("supported", "conditional"):
        record["status"] = status
        with pytest.raises(ValueError):
            adapter.validate_record(record)


@pytest.mark.parametrize("section", ["discovery", "historical_visibility", "policy_evidence"])
@pytest.mark.parametrize(
    ("field", "value", "other"),
    [
        ("provider_id", "provider-a", "provider-b"),
        ("revision_id", "rev-a", "rev-b"),
        ("interval_minutes", 5, 1),
    ],
)
def test_conditions_are_and_with_no_repeated_field(
    section: str, field: str, value: object, other: object
) -> None:
    data = adapter.build_document("https://example.invalid/dal", "a" * 40, "0.4.12")["records"][0][
        "extensions"
    ]["dal"]["data"]
    if section == "policy_evidence":
        item = {
            "policy": "terms",
            "reference": "declaration",
            "status": "conditional",
            "conditions": [],
        }
        data[section] = [item]
    else:
        item = data[section]
        item["status"] = "conditional"
    first = {"field": field, "operator": "equals", "value": value}
    for second_value in (value, other):
        item["conditions"] = [first, {"field": field, "operator": "equals", "value": second_value}]
        with pytest.raises(ValueError, match="conditions"):
            adapter.validate_extension(data)
    item["conditions"] = [
        {"field": "provider_id", "operator": "equals", "value": "provider-a"},
        {"field": "revision_id", "operator": "equals", "value": "rev-a"},
        {"field": "interval_minutes", "operator": "equals", "value": 5},
    ]
    adapter.validate_extension(data)
