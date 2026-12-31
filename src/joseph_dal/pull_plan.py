"""Pure target-window and evidence planning helpers."""

from __future__ import annotations

import hashlib
import json
from datetime import date
from typing import Any

from joseph_dal import market_calendar

_SEMANTIC_FIELDS = (
    "asset",
    "market",
    "timezone",
    "frequency",
    "exchanges",
    "universe",
    "products",
    "sources",
    "purpose",
    "start",
    "target",
    "target_domain",
    "fields",
)
_IDENTITY_FIELDS = ("entry", "location", "generation", "id")


def _date(value: str) -> date:
    parsed = date.fromisoformat(value)
    if parsed.isoformat() != value:
        raise ValueError("date must be canonical ISO format")
    return parsed


def window(
    dataset: dict[str, Any],
    today: date,
    end: str,
    start_override: str | None,
    end_override: str | None,
    previous: dict[str, Any] | None,
    update: bool,
) -> dict[str, Any]:
    """Plan a closed local-date window without mutating target history."""
    semantic_data = {key: dataset[key] for key in _SEMANTIC_FIELDS if key in dataset}
    encoded = json.dumps(semantic_data, sort_keys=True, separators=(",", ":"), ensure_ascii=True)
    semantic = hashlib.sha256(encoded.encode()).hexdigest()
    identity = {key: dataset[key] for key in _IDENTITY_FIELDS if key in dataset}
    if previous is not None and previous.get("identity", {}) != identity:
        raise ValueError("previous target identity does not match")
    if (
        previous is not None
        and (update or previous.get("pending", False))
        and previous.get("semantic") != semantic
    ):
        raise ValueError("target semantics changed; use all to establish a new target")
    if previous is not None and previous.get("pending", False):
        if start_override is not None or end_override is not None:
            raise ValueError("pending target must be resumed with its original window")
        first, last = _date(previous["start"]), _date(previous["end"])
        pending = True
    else:
        if update and previous is not None and start_override is None:
            first = _date(previous["start"])
        elif start_override is not None:
            first = _date(start_override)
        elif dataset.get("start") is not None:
            first = _date(dataset["start"])
        else:
            try:
                first = today.replace(year=today.year - 1)
            except ValueError:
                first = today.replace(year=today.year - 1, day=28)
        if (
            update
            and previous is not None
            and start_override is not None
            and first != _date(previous["start"])
        ):
            raise ValueError("target start changed; use all to establish a new target")
        last_text = end_override if end_override is not None else end
        last = today if last_text == "latest" else _date(last_text)
        pending = False
    if first > last:
        raise ValueError("inverted target window")
    return {
        "start": first.isoformat(),
        "end": last.isoformat(),
        "semantic": semantic,
        "identity": identity,
        "pending": pending,
    }


def gaps(
    expected: dict[str, str], verified: dict[str, str], sealed_missing: set[str]
) -> dict[str, list[str]]:
    """Classify field-level keys; sealed missing rows need reconciliation."""
    result: dict[str, list[str]] = {"missing": [], "revised": [], "unknown": []}
    for key, revision in sorted(expected.items()):
        if key in sealed_missing:
            result["unknown"].append(key)
        elif key not in verified:
            result["missing"].append(key)
        elif verified[key] != revision:
            result["revised"].append(key)
    return result


def eligibility(
    calendar_state: str,
    session: dict[str, Any],
    available_at: str | None,
    now: str,
    *,
    clock: str = "unknown",
) -> str:
    """Combine calendar, pinned session and publication gates conservatively."""
    if calendar_state not in ("open", "closed", "unknown", "conflict"):
        raise ValueError("invalid calendar state")
    if calendar_state != "open":
        return calendar_state
    state: str = session.get("status", "unknown")
    if state not in ("open", "closed", "unknown", "conflict"):
        raise ValueError("invalid session state")
    if state != "open":
        return state
    if not session.get("evidence") or not session.get("spans"):
        return "unknown"
    buckets = market_calendar.buckets(session, 1, now)
    if not buckets["buckets"]:
        return "unknown"
    publication = market_calendar.publication(available_at, now, clock=clock)
    if publication == "unknown":
        return "unknown"
    if publication == "pending" or any(b["status"] == "pending" for b in buckets["buckets"]):
        return "pending"
    return "available"


def roster_evidence(
    *,
    manifest_pin: str | None,
    expected_digest: str | None,
    actual_digest: str | None,
    sessions_match: bool,
    breaker_members_verified: bool,
    extension_requested: bool,
    extension_sample_verified: bool,
    calendars_agree: bool,
    calendar_published_readback: bool,
    lifecycle_agrees: bool,
    universe_all: bool,
    all_listings_verified: bool,
) -> dict[str, Any]:
    """Check supplied fixed-roster evidence; never infer evidence from candidates."""
    checks = {
        "manifest": bool(manifest_pin and expected_digest and actual_digest == expected_digest),
        "sessions": sessions_match,
        "breaker_members": breaker_members_verified,
        "extension_sample": not extension_requested or extension_sample_verified,
        "calendar_agreement": calendars_agree,
        "calendar_readback": calendar_published_readback,
        "lifecycle": lifecycle_agrees,
        "all_listings": not universe_all or all_listings_verified,
    }
    missing = [key for key, value in checks.items() if not value]
    return {"eligible": not missing, "missing": missing}
