"""Enumerate ETF observations in one preserved DAL-native CNE revision.

``root`` is the absolute, resolved ``etf_daily_inputs`` directory beside
``preservation.json``. The date interval is inclusive. This reports only cells
actually preserved; it does not establish market-wide or historical completeness.
"""

from __future__ import annotations

from datetime import date
from pathlib import Path
from typing import Any

from joseph_api import RevisionRecord

from joseph_dal.verify import admit_receipt_file

from . import observations
from .etf import ETF_CAPABILITY
from .etf_replay import CnequityEtfDecoder


def load(root: Path, start: str, end: str, exchange: str) -> list[dict[str, Any]]:
    """Load all preserved ETF security-days for SSE or SZSE in the interval."""
    try:
        first, last = date.fromisoformat(start), date.fromisoformat(end)
        if first.isoformat() != start or last.isoformat() != end or first > last:
            raise ValueError
    except (TypeError, ValueError) as exc:
        raise ValueError("invalid date interval") from exc
    if exchange not in ("SSE", "SZSE"):
        raise ValueError("invalid exchange")
    raw, pins, _ = observations._preservation(root)
    observations._verify(root, pins)
    receipt = ETF_CAPABILITY + ".revision.json"
    record = RevisionRecord.model_validate_json((root / receipt).read_bytes())
    admitted = admit_receipt_file(root, receipt, record)
    if not CnequityEtfDecoder.compatible(admitted):
        raise ValueError("unsupported CNE revision")
    cells = CnequityEtfDecoder.coverage(admitted).cells
    suffix = ".SH" if exchange == "SSE" else ".SZ"
    scope = set()
    for cell in cells:
        if not isinstance(cell.symbol, str) or not observations._SYMBOL.fullmatch(cell.symbol):
            raise ValueError("invalid ETF symbol")
        if not isinstance(cell.day, date):
            raise TypeError("invalid ETF date")
        if cell.symbol.endswith(suffix) and first <= cell.day <= last:
            scope.add((cell.symbol, cell.day.isoformat()))
    # Even an empty scope must verify the archive and its preservation identity.
    if not scope:
        saved = observations._preservation(root)[2].get("revision")
        actual = record.model_dump(mode="json")
        if (
            not isinstance(saved, dict)
            or any(
                saved.get(key) != actual[key]
                for key in (
                    "capability_id",
                    "schema_version",
                    "source",
                    "revision_id",
                    "content_digest",
                    "window",
                )
            )
            or not record.revision_id
            or not record.revision_id.strip()
        ):
            raise ValueError("preserved revision identity mismatch")
        observations._verify(root, pins)
        if (root.parent / "preservation.json").read_bytes() != raw:
            raise ValueError("preservation record changed during read")
        return []
    result = observations.load([root], scope)
    if (root.parent / "preservation.json").read_bytes() != raw:
        raise ValueError("preservation record changed during read")
    observations._verify(root, pins)
    return result
