"""Verify a requested calendar against preserved local ETF revisions.

Preservation proves byte identity, not source authority or historical visibility.
"""

from __future__ import annotations

import hashlib
import json
from datetime import date, timedelta
from pathlib import Path

from joseph_api import RevisionRecord

from joseph_dal.protocols import Window
from joseph_dal.verify import admit_receipt_file

from .etf import ETF_CAPABILITY, _sessions
from .etf_replay import CnequityEtfDecoder
from .observations import _preservation, _verify

EVIDENCE = "verified_local_calendar; historical_visibility=unproven"


def _day(value: str) -> date:
    if not isinstance(value, str):
        raise TypeError("invalid calendar date")
    try:
        result = date.fromisoformat(value)
    except ValueError as exc:
        raise ValueError("invalid calendar date") from exc
    if result.isoformat() != value:
        raise ValueError("noncanonical calendar date")
    return result


def verify(roots: list[Path], start: str, end: str, days: list[str]) -> str:
    """Verify inclusive calendar coverage and the exact reported trading days.

    Every calendar date must be covered; overlapping revisions must agree.
    An exception indicates insufficient or contradictory evidence.
    """
    first, last = _day(start), _day(end)
    if last < first or not roots:
        raise ValueError("invalid range or missing calendar revisions")
    reported = [_day(day) for day in days]
    if reported != sorted(set(reported)) or any(day < first or day > last for day in reported):
        raise ValueError("invalid reported trading days")
    calendar: dict[date, bool] = {}
    preservation_hashes: list[str] = []
    for root in roots:
        raw, pins, preservation = _preservation(root)
        preservation_hashes.append(hashlib.sha256(raw).hexdigest())
        _verify(root, pins)
        receipt_name = ETF_CAPABILITY + ".revision.json"
        record = RevisionRecord.model_validate_json((root / receipt_name).read_bytes())
        if not record.revision_id or not record.revision_id.strip():
            raise ValueError("empty revision identifier")
        if record.window is None:
            raise ValueError("missing calendar revision window")
        saved = preservation.get("revision")
        actual = record.model_dump(mode="json")
        keys = (
            "capability_id",
            "schema_version",
            "source",
            "revision_id",
            "content_digest",
            "window",
        )
        if not isinstance(saved, dict) or any(saved.get(key) != actual[key] for key in keys):
            raise ValueError("preserved revision identity mismatch")
        admitted = admit_receipt_file(root, receipt_name, record)
        if not CnequityEtfDecoder.compatible(admitted):
            raise ValueError("unsupported CNE revision")
        rows = CnequityEtfDecoder.calendar(admitted)
        # Bind the decoder's validated source window to the revision window too.
        import pyarrow as pa

        _sessions(
            pa.Table.from_pylist(rows),
            Window(start=record.window.start, end=record.window.end),
        )
        for row in rows:
            day, flag = row["trade_date"], row["is_trading"]
            if first <= day <= last:
                if day in calendar and calendar[day] != flag:
                    raise ValueError("conflicting calendar revisions")
                calendar[day] = flag
        _verify(root, pins)
        if (root.parent / "preservation.json").read_bytes() != raw:
            raise ValueError("preservation record changed during read")
    expected = {first + timedelta(days=i) for i in range((last - first).days + 1)}
    if calendar.keys() != expected:
        raise ValueError("insufficient calendar coverage")
    if set(reported) != {day for day, trading in calendar.items() if trading}:
        raise ValueError("reported trading days do not match calendar")
    evidence = json.dumps(
        {
            "preservation_sha256": sorted(preservation_hashes),
            "start": start,
            "end": end,
            "days": days,
        },
        sort_keys=True,
        separators=(",", ":"),
    ).encode("utf-8")
    return f"{EVIDENCE}; sha256={hashlib.sha256(evidence).hexdigest()}"
