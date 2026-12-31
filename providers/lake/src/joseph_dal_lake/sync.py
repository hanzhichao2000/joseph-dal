"""Calendar-driven, single-source profile for the host sync command."""

from __future__ import annotations

from datetime import date, timedelta
from pathlib import Path
from typing import Any

from joseph_dal.export import _validate_target, discover_export_providers
from joseph_dal.lake_snapshot import read_snapshot
from joseph_dal_lake import LakeLibrary, backfill
from joseph_dal_lake.library import _read_verified_manifest, _scope_from_json, leaf_relative_path

CAL = "trading-calendar"


def _target(request: dict[str, Any]) -> Path:
    return leaf_relative_path(
        request["source_family"],
        request["market"],
        request["exchange"],
        request["capability"],
        request.get("interval"),
    )


def _apply(
    lib: LakeLibrary, request: dict[str, Any], live: bool, calendar_paths: list[str] | None = None
) -> list[dict[str, Any]] | None:
    target = lib.root / _target(request)
    planned = backfill.plan(lib, request)
    batches = planned["batches"]
    print(f"  {target} cells={len(request['cells'])} missing_batches={len(batches)}", flush=True)
    if batches and not live:
        print(f"  pending {batches[0]['start']} .. {batches[-1]['end']}", flush=True)
        return None
    if live:
        result = backfill.execute(lib, planned, authorize=True, authorized_target=target)
        if result["missing"]:
            raise ValueError("incomplete acquisition")
        pin = result["pin"]
    else:
        pin = planned["parent"]
    rows = read_snapshot(target, pin, _scope_from_json(request["cells"]))
    if calendar_paths is not None:
        doc = _read_verified_manifest(target, pin)
        calendar_paths.extend(
            str(target / r["root"])
            for b in doc["batches"]
            for chunk in b["manifest"]["chunks"]
            for r in chunk["revisions"]
        )
        if not calendar_paths:
            raise ValueError("no calendar evidence")
    print(f"  verified rows={len(rows)} pin={pin}", flush=True)
    return rows


def run(
    *, mode: str, start: date, end: date, live: bool, root: Path, settings: dict[str, Any]
) -> int:
    """Publish the calendar first, then only the requested sessions."""
    data = dict(settings)
    symbols = data.pop("symbols", None)
    calendar = data.pop("calendar")
    providers = data.pop("providers", {})
    if set(data) - {
        "source_family",
        "market",
        "exchange",
        "provider",
        "capability",
        "timezone",
        "units",
        "transform",
        "symbol_mapping",
        "interval",
        "instrument_kind",
        "session_open",
        "source_units",
        "catalog_binding",
    }:
        print("  unknown window setting")
        return 1
    if (
        not all(data.get(k) for k in ("timezone", "units", "transform", "symbol_mapping"))
        or data["capability"] == CAL
    ):
        print("  expected a data capability with explicit layout")
        return 1
    if symbols is not None and not isinstance(symbols, list):
        raise ValueError("expected symbols array")
    provider = data["provider"]
    sources = {CAL: [calendar]}
    print(f"  checking {provider} + {calendar}", flush=True)
    registered = discover_export_providers({provider, calendar}, provider_settings=providers)
    data["dal"] = {"providers": providers, "sources": sources}
    cal = {k: data[k] for k in ("source_family", "market", "exchange", "timezone", "dal")}
    cal.update(
        provider=calendar,
        capability=CAL,
        units="boolean",
        symbol_mapping="identity",
        transform="identity",
    )
    for req in (data, cal):
        pid, cap = req["provider"], req["capability"]
        _target(req)
        _validate_target(
            pid,
            cap,
            start,
            end,
            registered,
            providers,
            sources,
            symbols if req is data else None,
            req.get("interval"),
            req.get("instrument_kind"),
        )
        req["source"] = registered[pid].capabilities[cap].source
    if not root.exists() and not live:
        print(f"  new library {root}, pending calendar and data")
        return 0
    lib = LakeLibrary(root, create=live)
    days = [start + timedelta(days=i) for i in range((end - start).days + 1)]
    cal["cells"] = [
        {"capability_id": CAL, "day": d.isoformat(), "symbol": None, "interval": None} for d in days
    ]
    data["fixed_calendar"] = []
    rows = _apply(lib, cal, live, data["fixed_calendar"])
    if rows is None:
        print("  data pending verified calendar")
        return 0
    flags = {r["day"]: r["is_trading"] for r in rows}
    if (
        len(rows) != len(days)
        or flags.keys() != set(days)
        or any(type(x) is not bool for x in flags.values())
    ):
        raise ValueError("incomplete calendar")
    sessions = [d for d in days if flags[d]]
    if not sessions:
        print("  no trading sessions")
        return 0
    # An update checkpoints each month. A full run advances the data pin once.
    groups: dict[str, list[date]] = {}
    for d in sessions:
        groups.setdefault(d.isoformat()[:7] if mode == "update" else "full", []).append(d)
    for i, (label, dates) in enumerate(groups.items(), 1):
        print(f"  [{i}/{len(groups)}] {label} sessions={len(dates)}", flush=True)
        data["cells"] = [
            {
                "capability_id": data["capability"],
                "day": d.isoformat(),
                "symbol": s,
                "interval": data.get("interval"),
            }
            for d in dates
            for s in symbols or [None]
        ]
        _apply(lib, data, live)
    return 0
