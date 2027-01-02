"""Offline, advisory checks on already admitted one-minute physical futures rows."""

from __future__ import annotations

import itertools
from collections.abc import Iterable, Mapping, Sequence
from dataclasses import asdict, dataclass
from datetime import date, datetime, timedelta
from math import isfinite
from typing import Any, TypeGuard

Row = Mapping[str, Any]
Point = tuple[float, float]


@dataclass(frozen=True)
class Evidence:
    """External pin and verified bases. None means unproven."""

    pin: str | None
    close_basis: str | None = None
    volume_basis: str | None = None


def _number(value: Any) -> TypeGuard[int | float]:
    return (type(value) is int or (type(value) is float and isfinite(value))) and value >= 0


def _valid_grid(grid: Sequence[datetime], day: date) -> bool:
    return (
        bool(grid)
        and all(
            t.utcoffset() is not None and t.date() == day and not t.second and not t.microsecond
            for t in grid
        )
        and all(a < b and a.utcoffset() == b.utcoffset() for a, b in itertools.pairwise(grid))
    )


def _stalls(
    grid: Sequence[datetime], legs: dict[str, dict[datetime, Point]], minimum: int
) -> list[dict[str, Any]]:
    warnings: list[dict[str, Any]] = []
    previous: dict[str, float] = {}
    last_positive: dict[str, str] = {}
    before = None
    run = 0
    for i, end in enumerate(grid):
        if i and end - grid[i - 1] != timedelta(minutes=1):
            previous = {}
            last_positive.clear()
            run = 0
        if any(end not in points for points in legs.values()):
            previous = {}
            last_positive.clear()
            run = 0
            continue
        closes = {s: points[end][0] for s, points in legs.items()}
        active = [s for s, points in legs.items() if points[end][1] > 0]
        if active:
            run = 0
            for symbol in active:
                last_positive[symbol] = end.isoformat()
        elif run and closes == previous:
            run += 1
        else:
            # The first quiet bar counts once the next closes establish a plateau.
            run = 1
            before = grid[i - 1].isoformat() if previous else None
        if run == minimum:
            warnings.append(
                {
                    "code": "synchronous_zero_volume_flat_close",
                    "start": grid[i - run + 1].isoformat(),
                    "previous": before,
                    "closes": closes,
                    "last_positive": {s: last_positive.get(s) for s in legs},
                }
            )
        if run >= minimum:
            warnings[-1].update(end=end.isoformat(), minutes=run)
        previous = closes
    return warnings


def diagnose(
    rows: Iterable[Row],
    *,
    day: date,
    contracts: Sequence[str],
    grid: Sequence[datetime],
    minutes: Evidence,
    min_minutes: int,
    daily_rows: Iterable[Row] = (),
    daily: Evidence = Evidence(None),
    day_grid: Sequence[datetime] = (),
    calendar_pin: str | None = None,
) -> dict[str, Any]:
    """One day, one pinned source and four physical symbols. No admission or I/O."""
    symbols = sorted(set(contracts))
    warnings: list[dict[str, Any]] = []
    gaps: list[dict[str, Any]] = []
    report: dict[str, Any] = {
        "day": day.isoformat(),
        "contracts": symbols,
        "minutes": asdict(minutes),
        "daily": asdict(daily),
        "min_minutes": min_minutes,
        "calendar_pin": calendar_pin,
        "warnings": warnings,
        "gaps": gaps,
    }
    if (
        len(symbols) != 4
        or len(contracts) != 4
        or not all(symbols)
        or type(min_minutes) is not int
        or min_minutes < 2
        or not _valid_grid(grid, day)
    ):
        gaps.append({"reason": "invalid_scope"})
        return report
    report.update(start=grid[0].isoformat(), end=grid[-1].isoformat(), expected=len(grid))
    expected = set(grid)
    calendar = bool(calendar_pin) and _valid_grid(day_grid, day)
    if calendar and not expected.issubset(day_grid):
        gaps.append({"reason": "outside_calendar"})
        return report
    closing_end = day_grid[-1] if calendar else None
    full_day = calendar and len(grid) == len(day_grid)
    report.update(
        full_day=full_day,
        closing_end=closing_end.isoformat() if closing_end else None,
    )
    if not minutes.pin:
        gaps.append({"reason": "missing_minute_pin"})
    legs: dict[str, dict[datetime, Point]] = {s: {} for s in symbols}
    rejected: set[tuple[str, datetime]] = set()
    outside = 0
    provider = None
    for row in rows:
        symbol = row.get("symbol")
        try:
            stamp = datetime.fromisoformat(str(row.get("bar_timestamp")))
        except ValueError:
            outside += 1
            continue
        if (
            not isinstance(symbol, str)
            or symbol not in legs
            or row.get("day") not in (day, day.isoformat())
            or type(row.get("interval")) is not int
            or row["interval"] != 1
            or row.get("instrument", symbol) != symbol
            or stamp not in expected
        ):
            outside += 1
            continue
        if row.get("data_provider"):
            if provider and row["data_provider"] != provider:
                gaps.append({"reason": "mixed_minute_providers"})
                return report
            provider = row["data_provider"]
        points = legs[symbol]
        close, volume = row.get("close"), row.get("volume")
        key = (symbol, stamp)
        if (
            stamp in points
            or key in rejected
            or not _number(close)
            or not close
            or not _number(volume)
        ):
            points.pop(stamp, None)
            rejected.add(key)
        else:
            points[stamp] = close, volume
    if outside:
        gaps.append({"reason": "out_of_scope_or_bad_time", "count": outside})
    warnings.extend(_stalls(grid, legs, min_minutes))
    by_symbol: dict[str, list[Row]] = {s: [] for s in symbols}
    for row in daily_rows:
        symbol = row.get("symbol")
        if (
            isinstance(symbol, str)
            and symbol in by_symbol
            and row.get("instrument", symbol) == symbol
            and row.get("day") in (day, day.isoformat())
        ):
            by_symbol[symbol].append(row)
    for symbol, points in legs.items():
        missing = [t for t in grid if t not in points]
        if missing:
            gaps.append(
                {
                    "symbol": symbol,
                    "reason": "missing_or_invalid_minutes",
                    "count": len(missing),
                    "first": missing[0].isoformat(),
                    "rejected": sum((symbol, t) in rejected for t in missing),
                }
            )
        matches = by_symbol[symbol]
        if len(matches) != 1 or not daily.pin or not minutes.pin:
            gaps.append(
                {
                    "symbol": symbol,
                    "reason": "missing_or_ambiguous_daily_evidence",
                    "matching_rows": len(matches),
                }
            )
            continue
        for field, basis, other_basis, supported in (
            ("close", minutes.close_basis, daily.close_basis, "unadjusted_points"),
            ("volume", minutes.volume_basis, daily.volume_basis, "single_sided_lots"),
        ):
            value = matches[0].get(field)
            if basis != supported or basis != other_basis:
                reason = "unverified_or_different_basis"
            elif not _number(value) or (field == "close" and not value):
                reason = "missing_or_invalid_daily_value"
            elif closing_end != grid[-1] or closing_end not in points:
                reason = "unconfirmed_close"
            elif field == "volume" and (full_day is not True or missing or outside):
                reason = "incomplete_day"
            elif field == "volume" and (
                int(value) != value or any(int(v) != v for _, v in points.values())
            ):
                reason = "non_integral_lots"
            else:
                actual = (
                    points[grid[-1]][0]
                    if field == "close"
                    else sum(int(p[1]) for p in points.values())
                )
                if actual != value:
                    warnings.append(
                        {
                            "code": "daily_mismatch",
                            "symbol": symbol,
                            "field": field,
                            "minute_value": actual,
                            "daily_value": value,
                            "basis": basis,
                        }
                    )
                continue
            gaps.append({"symbol": symbol, "field": field, "reason": reason})
    return report


def summarize(reports: Iterable[dict[str, Any]], *, limit: int) -> dict[str, Any]:
    """Deduplicate retained reports. Count overflow occurrences separately."""
    details: list[dict[str, Any]] = []
    clean = 0
    duplicates = warnings = gaps = omitted = omitted_warnings = omitted_gaps = 0
    for report in reports:
        if not report["warnings"] and not report["gaps"]:
            clean += 1
        elif report in details:
            duplicates += 1
        elif len(details) < limit:
            details.append(report)
            warnings += len(report["warnings"])
            gaps += len(report["gaps"])
        else:
            omitted += 1
            omitted_warnings += len(report["warnings"])
            omitted_gaps += len(report["gaps"])
    return {
        "warnings": warnings,
        "gaps": gaps,
        "clean_reports": clean,
        "duplicates": duplicates,
        "omitted": omitted,
        "omitted_warnings": omitted_warnings,
        "omitted_gaps": omitted_gaps,
        "reports": details,
    }
