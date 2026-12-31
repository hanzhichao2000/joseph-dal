"""Resolve pinned market calendar, session, and publication evidence.

Inputs are validated adapter records. Missing evidence remains unknown; callers
are responsible for verifying source authority and pin identity before use.
"""

from __future__ import annotations

import itertools
from datetime import date, datetime, timedelta
from typing import Any
from zoneinfo import ZoneInfo


def _day(value: str) -> date:
    result = date.fromisoformat(value)
    if result.isoformat() != value:
        raise ValueError("date must be canonical ISO format")
    return result


def _instant(value: str) -> datetime:
    result = datetime.fromisoformat(value)
    if result.tzinfo is None or result.utcoffset() is None:
        raise ValueError("timestamp must include a timezone")
    return result


def _eligible(record: dict[str, Any], cutoff: datetime | None) -> bool:
    clock = record["clock"]
    if clock not in ("verified", "observed", "unknown"):
        raise ValueError("invalid evidence clock")
    known = record["known_at"]
    timestamp = _instant(known) if known is not None else None
    return cutoff is None or (clock == "verified" and timestamp is not None and timestamp <= cutoff)


def _scope(record: dict[str, Any], market: str, exchange: str, product: str, timezone: str) -> bool:
    return all(
        record[k] == v
        for k, v in (
            ("market", market),
            ("exchange", exchange),
            ("product", product),
            ("timezone", timezone),
        )
    )


def resolve(
    records: list[dict[str, Any]],
    start: str,
    end: str,
    market: str,
    exchange: str,
    product: str,
    timezone: str,
    as_of: str | None = None,
) -> dict[str, str]:
    """Resolve each civil day to open, closed, unknown or conflict.

    Duplicate agreeing evidence is harmless; missing rows never imply closure.
    All scope components are exact matches. Non-null as_of admits only verified
    records known no later than the cutoff.
    """
    first, last = _day(start), _day(end)
    if first > last:
        raise ValueError("inverted calendar range")
    ZoneInfo(timezone)
    cutoff = _instant(as_of) if as_of is not None else None
    flags: dict[date, set[bool]] = {}
    for record in records:
        if not _scope(record, market, exchange, product, timezone):
            continue
        day = _day(record["day"])
        if not first <= day <= last or not _eligible(record, cutoff):
            continue
        value = record["is_trading"]
        if type(value) is not bool:
            raise ValueError("is_trading must be boolean")
        if not record["source"] or not record["pin"]:
            raise ValueError("missing evidence identity")
        flags.setdefault(day, set()).add(value)
    result = {}
    for i in range((last - first).days + 1):
        day = first + timedelta(days=i)
        values = flags.get(day, set())
        result[day.isoformat()] = (
            "conflict"
            if len(values) > 1
            else "open"
            if values == {True}
            else "closed"
            if values == {False}
            else "unknown"
        )
    return result


def sessions(
    records: list[dict[str, Any]],
    day: str,
    market: str,
    exchange: str,
    product: str,
    timezone: str,
    calendar_state: str,
    as_of: str | None = None,
) -> dict[str, Any]:
    """Resolve explicit, effective session evidence for one trading day.

    Each record has inclusive effective_start/effective_end, a trading_day,
    scope and clock fields, source/pin, and spans. Each span has aware start
    and end timestamps, start_inclusive, end_inclusive and label (start/end).
    A matching exception record supersedes ordinary records; an exception with
    unknown=true blocks fallback. Returned spans preserve their provenance.
    """
    trading_day = _day(day)
    zone = ZoneInfo(timezone)
    cutoff = _instant(as_of) if as_of is not None else None
    if calendar_state not in ("open", "closed", "unknown", "conflict"):
        raise ValueError("invalid calendar state")
    if calendar_state != "open":
        return {"status": calendar_state, "spans": [], "evidence": []}
    selected = []
    for rec in records:
        if not _scope(rec, market, exchange, product, timezone):
            continue
        if not _day(rec["effective_start"]) <= trading_day <= _day(rec["effective_end"]):
            continue
        if rec.get("trading_day") not in (None, day) or not _eligible(rec, cutoff):
            continue
        if not rec["source"] or not rec["pin"]:
            raise ValueError("missing evidence identity")
        selected.append(rec)
    exceptions = [r for r in selected if r.get("exception", False)]
    chosen = exceptions or [r for r in selected if not r.get("exception", False)]
    evidence = [{"source": r["source"], "pin": r["pin"]} for r in chosen]
    if not chosen or any(r.get("unknown", False) for r in chosen):
        return {"status": "unknown", "spans": [], "evidence": evidence}
    alternatives = []
    for rec in chosen:
        spans = rec["spans"]
        normalized = []
        for span in spans:
            start, end = _instant(span["start"]), _instant(span["end"])
            if (
                start >= end
                or start.utcoffset() != start.astimezone(zone).utcoffset()
                or end.utcoffset() != end.astimezone(zone).utcoffset()
            ):
                raise ValueError("invalid session interval or timezone")
            if (
                type(span["start_inclusive"]) is not bool
                or type(span["end_inclusive"]) is not bool
                or span["label"] not in ("start", "end")
            ):
                raise ValueError("invalid session boundary or label")
            normalized.append(
                (start, end, span["start_inclusive"], span["end_inclusive"], span["label"])
            )
        normalized.sort()
        if any(
            a[1] > b[0] or (a[1] == b[0] and a[3] and b[2])
            for a, b in itertools.pairwise(normalized)
        ):
            raise ValueError("overlapping session intervals")
        alternatives.append(tuple(normalized))
    if any(v != alternatives[0] for v in alternatives[1:]):
        return {"status": "conflict", "spans": [], "evidence": evidence}
    spans_out = [
        {
            "start": a.isoformat(),
            "end": b.isoformat(),
            "start_inclusive": si,
            "end_inclusive": ei,
            "label": label,
        }
        for a, b, si, ei, label in alternatives[0]
    ]
    return {"status": "open", "spans": spans_out, "evidence": evidence}


def publication(available_at: str | None, now: str, *, clock: str = "unknown") -> str:
    """Return available, pending, or unknown for a verified publication gate."""
    current = _instant(now)
    if clock not in ("verified", "observed", "unknown"):
        raise ValueError("invalid evidence clock")
    if available_at is None or clock != "verified":
        return "unknown"
    return "available" if _instant(available_at) <= current else "pending"


def buckets(session: dict[str, Any], minutes: int, now: str) -> dict[str, Any]:
    """Generate complete session-contained buckets and mark unfinished ones pending."""
    current = _instant(now)
    if type(minutes) is not int or minutes <= 0:
        raise ValueError("minutes must be positive")
    if session["status"] != "open":
        return {"status": session["status"], "buckets": []}
    result = []
    step = timedelta(minutes=minutes)
    for span in session["spans"]:
        start, end = _instant(span["start"]), _instant(span["end"])
        cursor = start
        while cursor + step <= end:
            finish = cursor + step
            result.append(
                {
                    "start": cursor.isoformat(),
                    "end": finish.isoformat(),
                    "label": (cursor if span["label"] == "start" else finish).isoformat(),
                    "status": "available" if finish <= current else "pending",
                }
            )
            cursor = finish
    return {"status": "open", "buckets": result}


def resolve_with_evidence(
    records: list[dict[str, Any]],
    start: str,
    end: str,
    market: str,
    exchange: str,
    product: str,
    timezone: str,
    as_of: str | None = None,
) -> dict[str, dict[str, Any]]:
    """Resolve days while retaining each eligible source and pinned revision."""
    states = resolve(records, start, end, market, exchange, product, timezone, as_of)
    cutoff = _instant(as_of) if as_of is not None else None
    result: dict[str, dict[str, Any]] = {
        day: {"status": state, "evidence": []} for day, state in states.items()
    }
    for record in records:
        if (
            _scope(record, market, exchange, product, timezone)
            and record["day"] in result
            and _eligible(record, cutoff)
        ):
            reference = {
                "source": record["source"],
                "pin": record["pin"],
                "is_trading": record["is_trading"],
                "known_at": record["known_at"],
                "clock": record["clock"],
            }
            if reference not in result[record["day"]]["evidence"]:
                result[record["day"]]["evidence"].append(reference)
    return result
