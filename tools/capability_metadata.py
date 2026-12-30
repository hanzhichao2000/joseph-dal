"""Offline DAL metadata adapter. This module does not participate in admission."""

from __future__ import annotations

import json
import subprocess
import sys
import tomllib
from pathlib import Path
from typing import Any

from joseph_dal.schemas import capability_descriptor, render_directory, validate_capability_id

ROOT = Path(__file__).resolve().parents[1]
STATES = {"supported", "conditional", "unsupported", "unknown", "not_applicable"}


def validate_conditions(item: dict[str, Any]) -> None:
    """Require machine-checkable predicates for conditional declarations."""
    conditions = item["conditions"]
    if not isinstance(conditions, list):
        raise TypeError("conditions")
    if bool(conditions) != (item["status"] == "conditional"):
        raise ValueError("conditions")
    seen: set[str] = set()
    for condition in conditions:
        if not isinstance(condition, dict) or set(condition) != {"field", "operator", "value"}:
            raise ValueError("conditions")
        field, value = condition["field"], condition["value"]
        if condition["operator"] != "equals":
            raise ValueError("conditions")
        if field in ("provider_id", "revision_id"):
            if not isinstance(value, str) or not value.strip():
                raise ValueError("conditions")
        elif field == "interval_minutes":
            if type(value) is not int or value <= 0:
                raise ValueError("conditions")
        else:
            raise ValueError("conditions")
        if field in seen:
            raise ValueError("conditions")
        seen.add(field)


def validate_extension(data: Any) -> None:
    """Validate the DAL 1.0 extension without coercion or implicit evidence."""
    if not isinstance(data, dict) or set(data) != {
        "interval",
        "discovery",
        "readable_window",
        "historical_visibility",
        "policy_evidence",
    }:
        raise ValueError("extension")
    interval = data["interval"]
    if not isinstance(interval, dict) or set(interval) != {
        "framework_minutes",
        "additional_minutes",
        "provider_minutes",
    }:
        raise ValueError("interval")
    if type(interval["framework_minutes"]) is not int or interval["framework_minutes"] <= 0:
        raise ValueError("interval")
    values = interval["additional_minutes"]
    if not isinstance(values, list) or any(type(v) is not int or v <= 0 for v in values):
        raise ValueError("interval")
    if len(set(values)) != len(values) or interval["provider_minutes"] is not None:
        raise ValueError("interval")
    for key in ("discovery", "historical_visibility"):
        item = data[key]
        if not isinstance(item, dict) or set(item) != {"status", "reason", "conditions"}:
            raise ValueError(key)
        validate_conditions(item)
        if (
            not isinstance(item["status"], str)
            or item["status"] not in STATES
            or not isinstance(item["reason"], str)
            or not item["reason"].strip()
        ):
            raise ValueError(key)
    window = data["readable_window"]
    if not isinstance(window, dict) or set(window) != {"status", "start", "end", "reason"}:
        raise ValueError("readable_window")
    if (
        not isinstance(window["status"], str)
        or window["status"] not in {"supported", "unknown"}
        or not isinstance(window["reason"], str)
        or not window["reason"].strip()
    ):
        raise ValueError("readable_window")
    from datetime import date

    if window["status"] == "unknown":
        if window["start"] is not None or window["end"] is not None:
            raise ValueError("readable_window")
    else:
        try:
            start, end = (date.fromisoformat(window[k]) for k in ("start", "end"))
            if (
                start.isoformat() != window["start"]
                or end.isoformat() != window["end"]
                or start > end
            ):
                raise ValueError("readable_window")
        except (TypeError, ValueError):
            raise ValueError("readable_window") from None
    evidence = data["policy_evidence"]
    if not isinstance(evidence, list):
        raise TypeError("policy_evidence")
    for item in evidence:
        if not isinstance(item, dict) or set(item) != {
            "policy",
            "status",
            "reference",
            "conditions",
        }:
            raise ValueError("policy_evidence")
        validate_conditions(item)
        if (
            not isinstance(item["status"], str)
            or item["status"] not in STATES
            or any(
                not isinstance(item[k], str) or not item[k].strip() for k in ("policy", "reference")
            )
        ):
            raise ValueError("policy_evidence")


def validate_record(record: Any) -> None:
    """Validate DAL-specific identity and extension independently of the envelope."""
    if not isinstance(record, dict) or record.get("domain") != "dal":
        raise ValueError("record")
    capability = record.get("id")
    if not isinstance(capability, str) or validate_capability_id(capability) != capability:
        raise ValueError("record")
    if capability != "spot-bar-minute":
        raise ValueError("record")
    extensions = record.get("extensions")
    if not isinstance(extensions, dict) or set(extensions) != {"dal"}:
        raise ValueError("extension")
    extension = extensions["dal"]
    if not isinstance(extension, dict) or set(extension) != {"version", "data"}:
        raise ValueError("extension")
    if extension["version"] != "1.0":
        raise ValueError("extension")
    validate_extension(extension["data"])
    if record.get("status") in ("supported", "conditional"):
        raise ValueError("record")
    rule = capability_descriptor(capability).interval_rule
    interval = extension["data"]["interval"]
    if interval["framework_minutes"] != rule.minute_interval or interval[
        "additional_minutes"
    ] != list(rule.additional_intervals):
        raise ValueError("interval")


def build_document(repository: str, commit: str, version: str) -> dict[str, Any]:
    """Adapt the registry declaration; unavailable provider observations remain unknown."""
    capability = "spot-bar-minute"
    if validate_capability_id(capability) != capability:
        raise ValueError("canonical id")
    rule = capability_descriptor(capability).interval_rule
    data = {
        "interval": {
            "framework_minutes": rule.minute_interval,
            "additional_minutes": list(rule.additional_intervals),
            "provider_minutes": None,
        },
        "discovery": {
            "status": "unknown",
            "reason": "No discovery result supplied.",
            "conditions": [],
        },
        "readable_window": {
            "status": "unknown",
            "start": None,
            "end": None,
            "reason": "No pinned read was supplied.",
        },
        "historical_visibility": {
            "status": "unknown",
            "reason": "No availability evidence supplied.",
            "conditions": [],
        },
        "policy_evidence": [],
    }
    validate_extension(data)
    source = {
        "domain": "dal",
        "repository": repository,
        "commit": commit,
        "version": version,
        "schema_version": "1.0",
    }
    record = {
        "id": capability,
        "domain": "dal",
        "source_ref": commit,
        "schema_version": "1.0",
        "status": "unknown",
        "conditions": [],
        "reason": "Provider coverage is not established.",
        "scope": {
            "asset": None,
            "frequency": "minute",
            "timing": None,
            "backend": None,
            "environment": None,
            "reason": "Provider and observation scope are unspecified.",
        },
        "limitations": [],
        "references": [],
        "evidence_refs": [],
        "visibility": "public",
        "extensions": {"dal": {"version": "1.0", "data": data}},
    }
    validate_record(record)
    return {
        "protocol": "1.0",
        "source": source,
        "records": [record],
        "evidence": [],
        "combinations": [],
    }


def main() -> None:
    # The adapter itself can be under review; the imported source and version must match HEAD.
    def git(*args: str) -> bytes:
        return subprocess.check_output(["git", "-C", str(ROOT), *args])

    paths = git("ls-files", "src/joseph_dal", "pyproject.toml", "uv.lock").decode().splitlines()
    commit = git("rev-parse", "HEAD").decode().strip()
    for path in paths:
        if (ROOT / path).read_bytes() != git("show", f"{commit}:{path}"):
            raise SystemExit("source files differ from HEAD")
    repository = git("config", "--get", "remote.origin.url").decode().strip()
    version = tomllib.loads((ROOT / "pyproject.toml").read_text())["project"]["version"]
    if sys.argv[1:] == ["directory"]:
        print(render_directory())
    elif not sys.argv[1:]:
        print(json.dumps(build_document(repository, commit, version), indent=2, sort_keys=True))
    else:
        raise SystemExit("usage: capability_metadata.py [directory]")


if __name__ == "__main__":
    main()
