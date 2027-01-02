"""Select one registered daily Lake snapshot without mixing sources or pins."""

from __future__ import annotations

from collections.abc import Callable, Iterable
from dataclasses import dataclass
from pathlib import Path
from typing import Any

from joseph_dal.coverage import CoverageCell
from joseph_dal.exceptions import DalHostError
from joseph_dal.lake_snapshot import read_snapshot, recheck_identity
from joseph_dal_lake.library import LakeLibrary, Registration, leaf_relative_path


@dataclass(frozen=True)
class Selection:
    status: str
    role: dict[str, Any] | None
    candidates: tuple[tuple[str, str, str], ...]


def _read_failure(reg: Registration) -> str:
    # Warm verification reports a changed identity without distinguishing a missing
    # file. Recheck only this failed pin, never a different source or CURRENT.
    try:
        recheck_identity(reg.root, reg.pin)
    except (ValueError, OSError) as exc:
        if isinstance(exc, FileNotFoundError) or isinstance(exc.__cause__, FileNotFoundError):
            return "missing_object"
    return "insufficient_evidence"


def select_snapshot(
    library: LakeLibrary,
    *,
    source_family: str,
    market: str,
    exchange: str,
    source: str,
    capability: str,
    cells: Iterable[CoverageCell],
    qualify: Callable[[Registration], bool | None],
    preferred: tuple[str, str] | None = None,
) -> Selection:
    """Select among discoverable registrations; caller supplies quality evidence.

    A discovery miss or suppressed invalid registration is not evidence of absence.
    A preferred root/pin is binding and never falls back to another candidate.
    """
    if any(
        not isinstance(v, str) or not v.strip()
        for v in (source_family, market, exchange, source, capability)
    ):
        raise ValueError("explicit source, family, market, exchange and capability required")
    demand = frozenset(cells)
    if not demand or capability not in {"spot-bar", "trading-calendar"}:
        raise ValueError("nonempty daily spot-bar or calendar demand required")
    if any(
        c.capability_id != capability
        or c.day is None
        or c.interval is not None
        or (c.symbol is not None if capability == "trading-calendar" else not c.symbol)
        for c in demand
    ):
        raise ValueError("invalid daily demand cells")
    if preferred is not None:
        if len(preferred) != 2 or not all(isinstance(v, str) and v for v in preferred):
            raise ValueError("preferred must contain root and pin")
        preferred = (str(Path(preferred[0]).resolve()), preferred[1])
    leaf = leaf_relative_path(source_family, market, exchange, capability)
    inventory_unknown = False
    if preferred is not None:
        if Path(preferred[0]) != library.root / leaf:
            registrations = []
        else:
            reg = library.registered_pin(leaf.as_posix(), preferred[1])
            registrations = [reg] if reg is not None and reg.source == source else []
    else:
        registrations = library.discover(
            source_family=source_family,
            market=market,
            exchange=exchange,
            source=source,
            capability=capability,
            interval=None,
            allow_record_fallback=False,
            start_day=min(c.day for c in demand if c.day),
            end_day=max(c.day for c in demand if c.day),
            symbols={c.symbol for c in demand if c.symbol} if capability == "spot-bar" else None,
        )
        # The index may omit registrations. Verify only this explicit leaf and add
        # any matching candidates that discovery suppressed; never scan the library.
        records, complete = library.registrations_in_leaf(
            leaf.as_posix(), frozenset(r.pin for r in registrations)
        )
        inventory_unknown = not complete
        discovered = {(str(r.root), r.pin): r for r in registrations}
        for reg in records:
            if reg.source == source and demand & reg.scope:
                discovered[(str(reg.root), reg.pin)] = reg
        registrations = list(discovered.values())
    candidates: list[tuple[str, str, str]] = []
    good: list[Registration] = []
    unknown = inventory_unknown
    missing = partial = False
    for reg in registrations:
        overlap = demand & reg.scope
        if not overlap:
            continue
        try:
            verdict = qualify(reg)
            if verdict is False:
                state = "rejected"
            elif verdict is not True:
                state = "insufficient_evidence"
            elif not demand <= reg.scope:
                state = "partial"
                partial = True
            else:
                read_snapshot(reg.root, reg.pin, demand)
                state = "qualified"
                good.append(reg)
        except (OSError, ValueError, DalHostError):
            state = _read_failure(reg)
        missing |= state == "missing_object"
        unknown |= state == "insufficient_evidence"
        candidates.append((str(reg.root), reg.pin, state))
    if len(good) > 1:
        status = "ambiguous"
    elif missing:
        status = "missing_object"
    elif unknown:
        status = "insufficient_evidence"
    elif len(good) == 1:
        status = "unique"
    elif partial:
        status = "partial"
    else:
        status = "insufficient_evidence"
    role = None
    if status == "unique":
        reg = good[0]
        scope = [
            {"capability_id": c.capability_id, "day": c.day.isoformat(), "symbol": c.symbol}
            for c in sorted(demand, key=lambda c: (c.day, c.symbol or ""))
        ]
        role = {"root": str(reg.root), "pin": reg.pin, "scope": scope}
    return Selection(status, role, tuple(candidates))
