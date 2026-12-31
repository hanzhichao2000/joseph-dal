"""Read scoped ETF observations from preserved DAL-native CNE revisions.

Preservation hashes establish byte identity, not independent source authority or
point-in-time eligibility. This reader never acquires data or infers units.
"""

from __future__ import annotations

import hashlib
import json
import math
import re
from datetime import date, datetime
from pathlib import Path
from typing import Any

from joseph_api import RevisionRecord

from joseph_dal.verify import admit_receipt_file

from .etf import ETF_CAPABILITY
from .etf_replay import CnequityEtfDecoder

_SYMBOL = re.compile(r"[0-9]{6}\.(?:SH|SZ)\Z")
_HASH = re.compile(r"[0-9a-f]{64}\Z")
_FIELDS = ("open", "high", "low", "close", "volume", "amount")


def _validate_scope(scope: set[tuple[str, str]]) -> None:
    for symbol, day in scope:
        if not isinstance(symbol, str) or not _SYMBOL.fullmatch(symbol) or not isinstance(day, str):
            raise ValueError("invalid ETF scope")
        try:
            if date.fromisoformat(day).isoformat() != day:
                raise ValueError("noncanonical day")
        except ValueError as exc:
            raise ValueError("invalid ETF scope date") from exc


def _pairs(pairs: list[tuple[str, Any]]) -> dict[str, Any]:
    result: dict[str, Any] = {}
    for key, value in pairs:
        if key in result:
            raise ValueError("duplicate preservation key")
        result[key] = value
    return result


def _hash(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as stream:
        for data in iter(lambda: stream.read(1024 * 1024), b""):
            digest.update(data)
    return digest.hexdigest()


def _preservation(root: Path) -> tuple[bytes, dict[str, str], dict[str, Any]]:
    if not root.is_absolute() or root.name != ETF_CAPABILITY or root.resolve() != root:
        raise ValueError("invalid revision root")
    parent = root.parent / "preservation.json"
    if parent.is_symlink() or not parent.is_file():
        raise ValueError("missing preservation record")
    raw = parent.read_bytes()
    data = json.loads(raw, object_pairs_hook=_pairs)
    pins = data.get("files_sha256")
    if not isinstance(pins, dict) or not pins:
        raise ValueError("missing preservation hashes")
    for name, digest in pins.items():
        if (
            not isinstance(name, str)
            or Path(name).name != name
            or name in (".", "..")
            or not isinstance(digest, str)
            or not _HASH.fullmatch(digest)
        ):
            raise ValueError("invalid preservation hash entry")
    return raw, pins, data


def _verify(root: Path, pins: dict[str, str]) -> None:
    entries = list(root.iterdir())
    if {item.name for item in entries} != set(pins):
        raise ValueError("preserved file list mismatch")
    for item in entries:
        if item.is_symlink() or not item.is_file() or _hash(item) != pins[item.name]:
            raise ValueError("preserved file hash mismatch")


def _observation(row: dict[str, Any], revision: str) -> dict[str, Any]:
    clock = row.get("fetched_at")
    if not isinstance(clock, datetime) or clock.utcoffset() is None:
        raise ValueError("missing timezone-aware source receipt clock")

    def number(value: Any) -> int | float:
        if isinstance(value, bool) or not isinstance(value, (int, float)):
            raise TypeError("invalid observation number")
        if not math.isfinite(value):
            raise ValueError("invalid observation number")
        return value

    opening, high, low, close, volume = (number(row.get(name)) for name in _FIELDS[:5])
    amount = None if row.get("amount") is None else number(row["amount"])
    values = [opening, high, low, close, volume, amount]
    if not (
        0 < low <= min(opening, close) <= max(opening, close) <= high
        and volume >= 0
        and (amount is None or amount >= 0)
    ):
        raise ValueError("invalid observation price or volume")
    day = row.get("day")
    symbol = row.get("symbol")
    if not isinstance(day, date) or isinstance(day, datetime) or not isinstance(symbol, str):
        raise TypeError("invalid observation identity")
    return {
        "symbol": symbol,
        "day": day.isoformat(),
        **dict(zip(_FIELDS, values)),
        "received_at": clock.isoformat(),
        "revision": revision,
    }


def load(roots: list[Path], scope: set[tuple[str, str]]) -> list[dict[str, Any]]:
    """Return verified observations for requested cells from preserved revision roots.

    Missing cells are omitted; callers must track gaps. Any duplicate requested
    cell, including one repeated across roots, is rejected, even if values agree.
    """
    _validate_scope(scope)
    if not scope:
        return []
    output: dict[tuple[str, str], dict[str, Any]] = {}
    for root in roots:
        raw, pins, preservation = _preservation(root)
        _verify(root, pins)
        receipt_name = ETF_CAPABILITY + ".revision.json"
        record = RevisionRecord.model_validate_json((root / receipt_name).read_bytes())
        if not record.revision_id or not record.revision_id.strip():
            raise ValueError("empty revision identifier")
        saved = preservation.get("revision")
        if not isinstance(saved, dict):
            raise TypeError("missing preserved revision identity")
        actual = record.model_dump(mode="json")
        for identity_key in (
            "capability_id",
            "schema_version",
            "source",
            "revision_id",
            "content_digest",
            "window",
        ):
            if identity_key not in saved or saved[identity_key] != actual[identity_key]:
                raise ValueError("preserved revision identity mismatch")
        admitted = admit_receipt_file(root, receipt_name, record)
        if not CnequityEtfDecoder.compatible(admitted):
            raise ValueError("unsupported CNE revision")
        coverage = CnequityEtfDecoder.coverage(admitted)
        cells = frozenset(
            cell
            for cell in coverage.cells
            if cell.day is not None and (cell.symbol, cell.day.isoformat()) in scope
        )
        seen: set[tuple[str, str]] = set()
        for cell, _timestamp, row in CnequityEtfDecoder.iter_events_scoped(
            admitted, ETF_CAPABILITY, cells=cells
        ):
            if row.get("type") == "distribution":
                continue
            observation = _observation(row, record.revision_id)
            key = (observation["symbol"], observation["day"])
            if cell not in cells or key not in scope or key in seen or key in output:
                raise ValueError("duplicate or unexpected CNE observation")
            seen.add(key)
            output[key] = observation
        if seen != {(cell.symbol, cell.day.isoformat()) for cell in cells if cell.day is not None}:
            raise ValueError("incomplete CNE scoped read")
        _verify(root, pins)
        if (root.parent / "preservation.json").read_bytes() != raw:
            raise ValueError("preservation record changed during read")
    return [output[key] for key in sorted(output)]
