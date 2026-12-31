"""Validate caller-supplied, pinned futures planning evidence.

This module performs no I/O and does not establish the authority of a pin.
"""

from __future__ import annotations

import calendar as month_calendar
import hashlib
import itertools
import json
from datetime import date, datetime, timedelta
from typing import Any
from zoneinfo import ZoneInfo


def _day(value: str) -> date:
    result = date.fromisoformat(value)
    if result.isoformat() != value:
        raise ValueError("noncanonical date")
    return result


def _pin(data: Any) -> str:
    try:
        encoded = json.dumps(data, sort_keys=True, separators=(",", ":"), ensure_ascii=True)
    except (TypeError, ValueError) as exc:
        raise ValueError("invalid pinned data") from exc
    return hashlib.sha256(encoded.encode()).hexdigest()


def _record(evidence: dict[str, Any], name: str) -> Any:
    record = evidence.get(name)
    if not isinstance(record, dict) or "data" not in record:
        raise ValueError(f"missing pinned {name}")
    if record.get("pin") != _pin(record["data"]):
        raise ValueError(f"invalid pin for {name}")
    return record["data"]


def _members(value: Any, label: str) -> set[str]:
    if (
        not isinstance(value, list)
        or not value
        or any(not isinstance(x, str) or not x for x in value)
    ):
        raise ValueError(f"missing {label} members")
    result = set(value)
    if len(result) != len(value):
        raise ValueError(f"duplicate {label} members")
    return result


def _interval(value: Any) -> tuple[datetime, datetime]:
    if not isinstance(value, list) or len(value) != 2:
        raise ValueError("invalid session span")
    start, end = (datetime.fromisoformat(x) for x in value)
    if start.utcoffset() is None or end.utcoffset() is None or start >= end:
        raise ValueError("invalid session span")
    return start, end


def _validate(
    dataset: dict[str, Any], role: str, evidence: dict[str, Any], start: str, end: str
) -> None:
    first, last = _day(start), _day(end)
    if first > last:
        raise ValueError("inverted evidence range")
    if dataset.get("asset") != "futures" or role not in {"daily", "minute", "terms"}:
        raise ValueError("validator requires a futures output role")
    if dataset.get("universe") not in {"verified-index-roster", "all"}:
        raise ValueError("unsupported futures universe")
    manifest = _record(evidence, "manifest")
    if evidence["manifest"]["pin"] != dataset.get("manifest_pin"):
        raise ValueError("manifest pin differs from trusted dataset pin")
    fixed_start, fixed_end = _day(manifest["start"]), _day(manifest["end"])
    if fixed_start > fixed_end:
        raise ValueError("inverted manifest")
    products = dataset["products"]
    if not isinstance(products, list) or not products or len(set(products)) != len(products):
        raise ValueError("invalid selected products")
    if not set(products) <= set(manifest["products"]):
        raise ValueError("products outside manifest")
    breaker_days = manifest["breaker_days"]
    if not isinstance(breaker_days, list) or len(set(breaker_days)) != 2:
        raise ValueError("manifest requires two distinct breaker days")
    for day in breaker_days:
        if not fixed_start <= _day(day) <= fixed_end:
            raise ValueError("breaker outside manifest")

    calendar = _record(evidence, "calendar")
    comparison = _record(evidence, "comparison_calendar")
    readback = _record(evidence, "calendar_readback")
    if evidence["calendar"]["pin"] != evidence["calendar_readback"]["pin"] or calendar != readback:
        raise ValueError("calendar readback differs from published calendar")
    members = _record(evidence, "members")
    lifecycle = _record(evidence, "lifecycle")
    breakers = _record(evidence, "breaker_members")
    if dataset.get("universe") == "all":
        all_listings = _record(evidence, "all_listings")
    else:
        all_listings = None
    days = [(first + timedelta(days=i)).isoformat() for i in range((last - first).days + 1)]
    months = {(date.fromisoformat(day).year, date.fromisoformat(day).month) for day in days}
    for year, month in months:
        for number in range(1, month_calendar.monthrange(year, month)[1] + 1):
            day = date(year, month, number).isoformat()
            if type(calendar.get(day)) is not bool or comparison.get(day) is not calendar[day]:
                raise ValueError(f"missing or conflicting calendar {day}")
    open_days = [day for day in days if calendar[day]]
    if any(not fixed_start <= _day(day) <= fixed_end for day in open_days):
        samples = _record(evidence, "extension_samples")
        if not isinstance(samples, dict) or not samples:
            raise ValueError("missing in-index extension samples")
        for day, rows in samples.items():
            if not fixed_start <= _day(day) <= fixed_end or day not in manifest["sessions"]:
                raise ValueError("extension sample outside manifest")
            for product in products:
                if _members(rows.get(product), "sample") != _members(
                    manifest["sessions"][day].get(product), "manifest"
                ):
                    raise ValueError("extension sample mismatch")
    if role == "minute":
        sessions = _record(evidence, "session_spans")
        five_minute = (
            _record(evidence, "five_minute") if "1m" in dataset.get("frequency", []) else None
        )
    else:
        sessions, five_minute = None, None
    for day in open_days:
        for product in products:
            listing = manifest.get("first_listing", {}).get(product)
            if listing is not None and _day(day) < _day(listing):
                sources = [members]
                if fixed_start <= _day(day) <= fixed_end:
                    sources.append(manifest["sessions"])
                if day in breaker_days:
                    sources.append(breakers)
                if all_listings is not None:
                    sources.append(all_listings)
                if any(source.get(day, {}).get(product) != [] for source in sources):
                    raise ValueError("unproven pre-listing absence")
                continue
            actual = _members(members.get(day, {}).get(product), "daily")
            if fixed_start <= _day(day) <= fixed_end:
                expected = _members(manifest["sessions"].get(day, {}).get(product), "manifest")
                if actual != expected:
                    raise ValueError(f"manifest membership mismatch {day}")
            if day in breaker_days and actual != _members(
                breakers.get(day, {}).get(product), "breaker"
            ):
                raise ValueError(f"breaker membership mismatch {day}")
            if all_listings is not None and actual != _members(
                all_listings.get(day, {}).get(product), "all listings"
            ):
                raise ValueError(f"all-listings membership mismatch {day}")
            for contract in actual:
                life = lifecycle.get(contract)
                if (
                    not isinstance(life, list)
                    or len(life) != 2
                    or not _day(life[0]) <= _day(day) <= _day(life[1])
                ):
                    raise ValueError(f"lifecycle mismatch {contract} {day}")
            if sessions is None:
                continue
            spans = sessions.get(day, {}).get(product)
            if not isinstance(spans, list) or not spans:
                raise ValueError(f"missing sessions {day} {product}")
            intervals = sorted(_interval(span) for span in spans)
            zone = ZoneInfo(dataset["timezone"])
            trading_day = _day(day)
            for begin, finish in intervals:
                if (
                    begin.utcoffset() != begin.astimezone(zone).utcoffset()
                    or finish.utcoffset() != finish.astimezone(zone).utcoffset()
                    or not trading_day - timedelta(days=1)
                    <= begin.astimezone(zone).date()
                    <= trading_day
                    or not trading_day - timedelta(days=1)
                    <= finish.astimezone(zone).date()
                    <= trading_day
                ):
                    raise ValueError("session outside trading day or timezone")
            if any(a[1] > b[0] for a, b in itertools.pairwise(intervals)):
                raise ValueError("overlapping sessions")
            if day not in manifest["published_5m_days"]:
                raise ValueError(f"day outside published 5m scope {day}")
            if five_minute is None:
                continue
            expected_buckets = set()
            for begin, finish in intervals:
                cursor = begin
                while cursor + timedelta(minutes=5) <= finish:
                    expected_buckets.add(cursor.isoformat())
                    cursor += timedelta(minutes=5)
            if not expected_buckets:
                raise ValueError("session has no complete 5m bucket")
            for contract in actual:
                grid = five_minute.get(day, {}).get(contract)
                if not isinstance(grid, list) or len(set(grid)) != len(grid):
                    raise ValueError("missing 5m publication")
                if day not in breaker_days and set(grid) != expected_buckets:
                    raise ValueError("incomplete 5m grid")
                if day in breaker_days and not set(grid) <= expected_buckets:
                    raise ValueError("invalid breaker 5m grid")


def validate(
    dataset: dict[str, Any], role: str, evidence: dict[str, Any], start: str, end: str
) -> None:
    """Reject missing, mismatched or inconsistent synthetic pinned evidence."""
    try:
        _validate(dataset, role, evidence, start, end)
    except (KeyError, TypeError, AttributeError, OverflowError) as exc:
        raise ValueError("malformed futures evidence") from exc
