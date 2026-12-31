"""Offline ETF observation driver; no collection or research-readiness claim.

Calendar days and source revisions are supplied by the caller. Observations remain in
separate immutable source/exchange leaves; no cross-source field synthesis occurs.
"""

from __future__ import annotations

import importlib
import math
import re
from datetime import date, datetime, time
from pathlib import Path
from zoneinfo import ZoneInfo

from joseph_dal.sync import _digest, window

_FIELDS = ("open", "high", "low", "close", "volume", "amount")
_ROW_KEYS = {"symbol", "day", *_FIELDS, "received_at", "revision"}
_CONFIG = {
    "symbols",
    "days",
    "calendar_start",
    "calendar_end",
    "cne_roots",
    "ak_ledger",
}


def _date(value):
    if not isinstance(value, str):
        raise TypeError("invalid date")
    result = date.fromisoformat(value)
    if result.isoformat() != value:
        raise ValueError("noncanonical date")
    return result


def _path(value):
    if not isinstance(value, str) or not Path(value).is_absolute():
        raise ValueError("expected absolute path")
    return Path(value)


def _rows(rows, scope=None, exchange=None):
    if not isinstance(rows, list):
        raise TypeError("expected observation list")
    result = {}
    for row in rows:
        if not isinstance(row, dict) or set(row) != _ROW_KEYS:
            raise ValueError("invalid observation fields")
        symbol, day = row["symbol"], row["day"]
        if not isinstance(symbol, str) or not re.fullmatch(r"\d{6}\.(SH|SZ)", symbol):
            raise ValueError("invalid symbol")
        _date(day)
        key = (symbol, day)
        if key in result or (scope is not None and key not in scope):
            raise ValueError("duplicate or out of scope observation")
        if exchange is not None and _exchange(symbol) != exchange:
            raise ValueError("wrong exchange in leaf")
        clock = row["received_at"]
        if not isinstance(clock, str) or datetime.fromisoformat(clock).utcoffset() is None:
            raise ValueError("missing observation clock")
        if not isinstance(row["revision"], str) or not row["revision"].strip():
            raise ValueError("missing observation revision")
        for field in _FIELDS:
            value = row[field]
            if field == "amount" and value is None:
                continue
            if (
                isinstance(value, bool)
                or not isinstance(value, (int, float))
                or not math.isfinite(value)
            ):
                raise ValueError("invalid observation value")
            if value < 0 or (field in _FIELDS[:4] and value == 0):
                raise ValueError("invalid observation value")
        if (
            not row["low"]
            <= min(row["open"], row["close"])
            <= max(row["open"], row["close"])
            <= row["high"]
        ):
            raise ValueError("invalid OHLC relationship")
        result[key] = dict(row)
    return result


def _exchange(symbol):
    return "SSE" if symbol.endswith(".SH") else "SZSE"


def _sorted_rows(rows):
    return [rows[key] for key in sorted(rows)]


def _request(request):
    if (
        not isinstance(request, dict)
        or request.get("command") != "sync"
        or request.get("dataset") != "etf-local"
        or request.get("cohort") != "pilot"
        or request.get("mode") not in ("full", "update")
        or request.get("source") not in ("all", "cne", "akshare")
    ):
        raise ValueError("unsupported request")
    config = request.get("config")
    if (
        not isinstance(config, dict)
        or not _CONFIG <= set(config)
        or set(config) - _CONFIG - {"calendar_verification"}
        or (
            "calendar_verification" in config and config["calendar_verification"] != "cne-preserved"
        )
    ):
        raise ValueError("invalid configuration")
    symbols, days = config["symbols"], config["days"]
    if (
        not isinstance(symbols, list)
        or not 1 <= len(symbols) <= 20
        or any(not isinstance(s, str) or not re.fullmatch(r"\d{6}\.(SH|SZ)", s) for s in symbols)
        or len(set(symbols)) != len(symbols)
    ):
        raise ValueError("invalid pilot symbols")
    if not isinstance(days, list) or len(set(days)) != len(days):
        raise ValueError("invalid calendar days")
    parsed_days = [_date(d) for d in days]
    cal_start, cal_end = _date(config["calendar_start"]), _date(config["calendar_end"])
    if cal_start > cal_end or any(not cal_start <= d <= cal_end for d in parsed_days):
        raise ValueError("invalid calendar coverage")
    start, end = window(
        datetime.now(ZoneInfo("Asia/Shanghai")),
        time(15, 5),
        _date(request["start"]) if request.get("start") else None,
        _date(request["end"]) if request.get("end") else None,
    )
    if start < cal_start or end > cal_end:
        raise ValueError("requested window exceeds calendar coverage")
    roots = config["cne_roots"]
    if not isinstance(roots, list) or not roots:
        raise ValueError("cne_roots must be a nonempty list")
    roots = [_path(p) for p in roots]
    ledger, root = _path(config["ak_ledger"]), _path(request.get("root"))
    active_days = sorted(d.isoformat() for d in parsed_days if start <= d <= end)
    scope = {(s, d) for s in symbols for d in active_days}
    return root, roots, ledger, start.isoformat(), end.isoformat(), scope


def _load(name):
    return importlib.import_module(name)


def _build(request):
    root, roots, ledger, start, end, scope = _request(request)
    source, mode = request["source"], request["mode"]
    config = request["config"]
    calendar = "caller-supplied; not independently verified"
    if "calendar_verification" in config:
        calendar = _load("joseph_dal_cnequity.etf_calendar").verify(
            roots, config["calendar_start"], config["calendar_end"], config["days"]
        )
        if not isinstance(calendar, str) or not calendar:
            raise ValueError("invalid calendar verification summary")
    lake = _load("joseph_dal_lake.observations")
    sources = ("cne", "akshare") if source == "all" else (source,)
    exchanges = sorted({_exchange(s) for s in request["config"]["symbols"]})
    leaves = {}
    for src in sources:
        for exchange in exchanges:
            pin, rows = lake.read(root, src, exchange)
            if pin is not None and (not isinstance(pin, str) or not pin):
                raise ValueError("invalid leaf pin")
            previous = _rows(rows, exchange=exchange)
            if pin is None and previous:
                raise ValueError("unpinned leaf has rows")
            leaves[src, exchange] = {"pin": pin, "old": previous, "new": {}}
    old = {
        src: {
            key: row
            for (a, _), leaf in leaves.items()
            if a == src
            for key, row in leaf["old"].items()
            if key in scope
        }
        for src in sources
    }
    candidates = {}
    if source != "akshare":
        needed = scope - old["cne"].keys() if mode == "update" else scope
        found = (
            _rows(_load("joseph_dal_cnequity.observations").load(roots, needed), needed)
            if needed
            else {}
        )
        candidates["cne"] = (old["cne"] | found) if mode == "update" else found
        for key, row in found.items():
            if key in old["cne"] and old["cne"][key] != row:
                raise ValueError("same-key CNE revision requires separate reconciliation")
            if key not in old["cne"]:
                leaves["cne", _exchange(key[0])]["new"][key] = row
    if source != "cne":
        needed = scope - old["akshare"].keys() if mode == "update" else set(scope)
        if source == "all":
            needed -= {key for key, row in candidates["cne"].items() if row["amount"] is not None}
        found = (
            _rows(_load("joseph_dal_akshare.observations").load(ledger, needed), needed)
            if needed
            else {}
        )
        candidates["akshare"] = (old["akshare"] | found) if mode == "update" else found
        for key, row in found.items():
            if key in old["akshare"] and old["akshare"][key] != row:
                raise ValueError("same-key AK revision requires separate reconciliation")
            if key not in old["akshare"]:
                leaves["akshare", _exchange(key[0])]["new"][key] = row
    missing, coverage = [], []
    for symbol, day in sorted(scope):
        available = [
            candidates[src][symbol, day] for src in sources if (symbol, day) in candidates[src]
        ]
        coverage.append(
            {
                "symbol": symbol,
                "day": day,
                "sources": [
                    {
                        "source": src,
                        "amount": candidates[src][symbol, day]["amount"] is not None,
                    }
                    for src in sources
                    if (symbol, day) in candidates[src]
                ],
            }
        )
        if not available:
            missing.append({"symbol": symbol, "day": day, "field": "bar"})
        elif not any(r["amount"] is not None for r in available):
            missing.append({"symbol": symbol, "day": day, "field": "amount"})
    plan_leaves = []
    for (src, exchange), leaf in sorted(leaves.items()):
        candidate = leaf["old"] | leaf["new"]
        plan_leaves.append(
            {
                "source": src,
                "exchange": exchange,
                "parent": leaf["pin"],
                "old_digest": _digest(_sorted_rows(leaf["old"])),
                "candidate_digest": _digest(_sorted_rows(candidate)),
                "insert": len(leaf["new"]),
            }
        )
    return (
        {
            "ready": any(entry["sources"] for entry in coverage),
            "start": start,
            "end": end,
            "expected": len(scope),
            "gaps": missing,
            "coverage": coverage,
            "leaves": plan_leaves,
            "requests": 0,
            "calendar": calendar,
            "research_ready": False,
        },
        leaves,
    )


class Driver:
    """Plan and execute immutable offline leaf additions after revalidating a digest."""

    @staticmethod
    def summary(result, stage):
        bars = sum(g["field"] == "bar" for g in result["gaps"])
        amounts = len(result["gaps"]) - bars
        lines = [
            f"ETF  {result['start']} → {result['end']}  |  {stage}  |  requests 0",
            f"Bars {result['expected'] - bars}/{result['expected']}  |  missing bars {bars}  |  bars without amount {amounts}",
        ]
        for leaf in result["leaves"]:
            status = leaf.get("status", "planned")
            lines.append(
                f"{leaf['source']:8} {leaf['exchange']:4}  {status:8}  +{leaf.get('insert', '?')}  {leaf.get('pin', leaf.get('parent')) or '-'}"
            )
        if not result["ready"]:
            lines.append("No matching observations. Apply disabled.")
        if stage == "execution" and not result["complete"]:
            lines.append(
                "Incomplete (exit 2). Verified leaves are retained. Check gaps and failed leaves."
            )
        lines.append("Observations only. Use --json for details.")
        return "\n".join(lines)

    def preview(self, request):
        plan, _ = _build(request)
        plan["summary"] = self.summary(plan, "preview")
        return plan

    def execute(self, request, plan, digest):
        fresh, leaves = _build(request)
        fresh["summary"] = self.summary(fresh, "preview")
        if (
            not fresh["ready"]
            or fresh != plan
            or _digest({"request": request, "plan": fresh}) != digest
        ):
            raise ValueError("stale or invalid plan")
        lake = _load("joseph_dal_lake.observations")
        root = Path(request["root"])
        results = []
        for (source, exchange), leaf in sorted(leaves.items()):
            try:
                parent = leaf["pin"]
                current_pin, current_rows = lake.read(root, source, exchange)
                if current_pin != parent or _rows(current_rows, exchange=exchange) != leaf["old"]:
                    raise ValueError("leaf changed since planning")
                pin = (
                    lake.append(root, source, exchange, _sorted_rows(leaf["new"]), parent)
                    if leaf["new"] or parent is not None
                    else parent
                )
                read_pin, rows = lake.read(root, source, exchange, pin=pin)
                readback = _rows(rows, exchange=exchange)
                if read_pin != pin or readback != leaf["old"] | leaf["new"]:
                    raise ValueError("fixed pin readback mismatch")
                results.append(
                    {
                        "source": source,
                        "exchange": exchange,
                        "pin": pin,
                        "status": "verified" if pin else "unused",
                        "insert": len(leaf["new"]),
                    }
                )
            except Exception:  # noqa: BLE001
                results.append({"source": source, "exchange": exchange, "status": "failed"})
        verified = {
            (item["source"], item["exchange"]) for item in results if item["status"] == "verified"
        }
        gaps = []
        for item in fresh["coverage"]:
            key = (item["symbol"], item["day"])
            available = [
                row
                for leaf_key, leaf in leaves.items()
                if leaf_key in verified
                for row in [leaf["new"].get(key, leaf["old"].get(key))]
                if row is not None
            ]
            if not available:
                gaps.append({"symbol": item["symbol"], "day": item["day"], "field": "bar"})
            elif not any(row["amount"] is not None for row in available):
                gaps.append({"symbol": item["symbol"], "day": item["day"], "field": "amount"})
        outcome = {
            **fresh,
            "leaves": results,
            "gaps": gaps,
            "source_gaps": fresh["gaps"],
            "complete": not gaps and all(x["status"] != "failed" for x in results),
            "research_ready": False,
        }
        outcome["summary"] = self.summary(outcome, "execution")
        return outcome
