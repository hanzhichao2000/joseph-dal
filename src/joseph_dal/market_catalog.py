"""Resolve evidenced instrument facts without asserting market completeness.

Inputs are JSON-native records from independently verified local adapters. Intervals
are [start, end); an open end is evidenced only through the inclusive ``through``.
``as_of`` enforces verified record and, when provided, per-field clocks. An index
here is the index instrument, not its constituents; futures members are physical
contracts and product selection remains the caller's responsibility.
"""

from __future__ import annotations

import hashlib
import json
from datetime import date, datetime
from typing import Any

_ASSETS = {"etf", "index", "futures"}
_CLASSIFIED = _ASSETS | {"lof", "stock", "bond", "cdr"}
_FIELDS = ("identity", "symbol", "asset", "exchange", "start", "end", "through")


def _day(value: Any) -> date:
    if not isinstance(value, str):
        raise TypeError("date must be an ISO string")
    result = date.fromisoformat(value)
    if result.isoformat() != value:
        raise ValueError("date must be YYYY-MM-DD")
    return result


def _time(value: Any) -> datetime:
    if not isinstance(value, str):
        raise TypeError("clock must be an aware ISO timestamp")
    try:
        result = datetime.fromisoformat(value)
    except ValueError as exc:
        raise ValueError("clock must be an aware ISO timestamp") from exc
    if result.utcoffset() is None:
        raise ValueError("clock must be an aware ISO timestamp")
    return result


def _nonempty(value: Any) -> bool:
    return isinstance(value, str) and bool(value.strip())


def resolve(
    records: list[dict[str, Any]],
    day: str,
    asset: str,
    exchange: str,
    as_of: str | None = None,
) -> dict[str, list[dict[str, Any]]]:
    """Return members, unknown, conflicts and excluded; no completeness is implied.

    The optional ``field_known_at`` mapping makes each required field's verified
    timestamp mandatory at a strict cutoff. Records not yet known are excluded;
    unknown clocks or boundaries are reported rather than used as negatives.
    For a fixed identity/source/start the latest visible revision wins. Different
    starts for the same identity/source/symbol are ambiguous without a revision
    link and are quarantined, even if their intervals do not overlap. Equivalent
    cross-source facts have one deterministic member; extra rows are excluded.
    Same-identity/code presence or classification disagreements across visible
    sources, and conflicting active identity/symbol mappings, are isolated.
    """
    target = _day(day)
    if asset not in _ASSETS or not _nonempty(exchange):
        raise ValueError("unsupported asset or empty exchange")
    cutoff = _time(as_of) if as_of is not None else None
    result: dict[str, list[dict[str, Any]]] = {
        "members": [],
        "unknown": [],
        "conflicts": [],
        "excluded": [],
    }
    candidates: list[tuple[dict[str, Any], datetime | None]] = []
    foreign_unknown: list[dict[str, Any]] = []
    for original in records:
        if not isinstance(original, dict):
            raise TypeError("records must contain objects")
        row = dict(original)
        if not all(key in row for key in (*_FIELDS, "known_at", "clock", "source", "pin")):
            raise ValueError("missing catalog field")
        if row["clock"] not in ("verified", "observed", "unknown"):
            raise ValueError("invalid clock")
        known = _time(row["known_at"]) if row["known_at"] is not None else None
        if (
            cutoff is not None
            and row["clock"] == "verified"
            and known is not None
            and known > cutoff
        ):
            result["excluded"].append(row)
            continue
        if not _nonempty(row["exchange"]) or row["asset"] not in _CLASSIFIED:
            result["unknown"].append(row)
            continue
        if row["exchange"] != exchange:
            result["excluded"].append(row)
            continue
        is_target = row["asset"] == asset
        if not all(_nonempty(row[k]) for k in ("identity", "symbol", "source", "pin")):
            (result["unknown"] if is_target else result["excluded"]).append(row)
            continue
        if cutoff is not None:
            if row["clock"] != "verified" or known is None:
                (result["unknown"] if is_target else foreign_unknown).append(row)
                continue
            if "field_known_at" in row:
                clocks = row["field_known_at"]
                if not isinstance(clocks, dict) or any(clocks.get(k) is None for k in _FIELDS):
                    (result["unknown"] if is_target else foreign_unknown).append(row)
                    continue
                if any(_time(clocks[k]) > cutoff for k in _FIELDS):
                    result["excluded"].append(row)
                    continue
        candidates.append((row, known))

    # Revision replacement is scoped to a source, and only ordered by verified clocks.
    selected: list[dict[str, Any]] = []
    groups: dict[tuple[str, str, str | None], list[tuple[dict[str, Any], datetime | None]]] = {}
    for row, known in candidates:
        groups.setdefault((row["identity"], row["source"], row["start"]), []).append((row, known))
    for group in groups.values():
        if len(group) > 1 and all(t is not None and r["clock"] == "verified" for r, t in group):
            latest = max(t for _, t in group if t is not None)
            selected.extend(r for r, t in group if t == latest)
            result["excluded"].extend(r for r, t in group if t != latest)
        else:
            selected.extend(r for r, _ in group)

    # A start date is not a revision identifier: a changed start might be a
    # correction or another historical interval. Without explicit linkage, do
    # not allow either interpretation to assert membership.
    starts: dict[tuple[str, str, str], set[str | None]] = {}
    for row in selected:
        key = (row["identity"], row["source"], row["symbol"])
        starts.setdefault(key, set()).add(row["start"])
    active: list[dict[str, Any]] = []
    inactive: list[dict[str, Any]] = []
    other_active: list[dict[str, Any]] = []
    for row in selected:
        start = _day(row["start"]) if row["start"] is not None else None
        end = _day(row["end"]) if row["end"] is not None else None
        through = _day(row["through"]) if row["through"] is not None else None
        if start is not None and end is not None and end <= start:
            raise ValueError("invalid catalog interval")
        if start is not None and through is not None and through < start:
            raise ValueError("invalid through date")
        key = (row["identity"], row["source"], row["symbol"])
        is_target = row["asset"] == asset
        if len(starts[key]) > 1:
            (result["unknown"] if is_target else foreign_unknown).append(row)
        elif (start is not None and target < start) or (end is not None and target >= end):
            (inactive if is_target else result["excluded"]).append(row)
        elif start is None or (end is None and (through is None or target > through)):
            (result["unknown"] if is_target else foreign_unknown).append(row)
        else:
            (active if is_target else other_active).append(row)

    # Contradictory presence or classification for the same identity and code
    # must be compared before out-of-scope and inactive rows are discarded.
    active_keys = {(r["identity"], r["symbol"]) for r in active}
    active_ids = {r["identity"] for r in active}
    inactive_conflicts = {
        (r["identity"], r["symbol"])
        for r in inactive
        if (r["identity"], r["symbol"]) in active_keys
    }
    active_symbols = {r["symbol"] for r in active}
    classification_codes = {r["symbol"] for r in other_active if r["symbol"] in active_symbols}
    classification_conflicts = {r["identity"] for r in other_active if r["identity"] in active_ids}
    for row in inactive:
        destination = (
            "conflicts" if (row["identity"], row["symbol"]) in inactive_conflicts else "excluded"
        )
        result[destination].append(row)
    for row in other_active:
        destination = (
            "conflicts"
            if row["identity"] in classification_conflicts or row["symbol"] in classification_codes
            else "excluded"
        )
        result[destination].append(row)
    for row in foreign_unknown:
        destination = (
            "unknown"
            if row["identity"] in active_ids or row["symbol"] in active_symbols
            else "excluded"
        )
        result[destination].append(row)

    # Build indexes once, including unknown rows, instead of comparing every
    # active record with every other record.
    unknown_ids = {r.get("identity") for r in result["unknown"] if _nonempty(r.get("identity"))}
    unknown_symbols = {r.get("symbol") for r in result["unknown"] if _nonempty(r.get("symbol"))}
    signatures: dict[str, set[tuple[str, str | None, str | None, str | None]]] = {}
    symbol_ids: dict[str, set[str]] = {}
    for row in active:
        signatures.setdefault(row["identity"], set()).add(
            (row["symbol"], row["start"], row["end"], row["through"])
        )
        symbol_ids.setdefault(row["symbol"], set()).add(row["identity"])

    # Pick an input-order-independent representative while retaining redundant
    # evidence in excluded; callers count members, not raw observations.
    equivalent: dict[tuple[str, str], list[dict[str, Any]]] = {}
    for row in active:
        identity, symbol = row["identity"], row["symbol"]
        if (
            (identity, symbol) in inactive_conflicts
            or symbol in classification_codes
            or identity in classification_conflicts
            or len(signatures[identity]) > 1
            or len(symbol_ids[symbol]) > 1
        ):
            result["conflicts"].append(row)
        elif identity in unknown_ids or symbol in unknown_symbols:
            result["unknown"].append(row)
        else:
            equivalent.setdefault((identity, symbol), []).append(row)
    for duplicates in equivalent.values():
        representative = min(
            duplicates, key=lambda r: json.dumps(r, sort_keys=True, ensure_ascii=False)
        )
        result["members"].append(representative)
        used = False
        for row in duplicates:
            if row is representative and not used:
                used = True
            else:
                result["excluded"].append(row)
    return result


def member_digest(members: list[dict[str, Any]]) -> str:
    """Hash the canonical identity-symbol set for an independent receipt."""
    pairs = sorted({(row["identity"], row["symbol"]) for row in members})
    payload = json.dumps(pairs, ensure_ascii=False, separators=(",", ":"))
    return hashlib.sha256(payload.encode()).hexdigest()


def completeness(
    result: dict[str, list[dict[str, Any]]],
    evidence: dict[str, Any],
    *,
    day: str,
    asset: str,
    exchange: str,
    as_of: str | None = None,
) -> bool:
    """Check an independently verified scope receipt, including an explicit empty set.

    The adapter must authenticate the receipt and its independence; this function
    checks its declared attributes and binding, not the truth of those claims.
    """
    _day(day)
    cutoff = _time(as_of) if as_of is not None else None
    if asset not in _ASSETS or not _nonempty(exchange):
        raise ValueError("unsupported asset or empty exchange")
    if result["unknown"] or result["conflicts"]:
        return False
    if not (
        evidence.get("verified") is True
        and evidence.get("independent") is True
        and evidence.get("delisted_covered") is True
        and _nonempty(evidence.get("source"))
        and _nonempty(evidence.get("pin"))
        and evidence.get("day") == day
        and evidence.get("asset") == asset
        and evidence.get("exchange") == exchange
        and evidence.get("members_sha256") == member_digest(result["members"])
    ):
        return False
    if cutoff is not None:
        if evidence.get("clock") != "verified" or evidence.get("known_at") is None:
            return False
        if _time(evidence["known_at"]) > cutoff:
            return False
    return True
