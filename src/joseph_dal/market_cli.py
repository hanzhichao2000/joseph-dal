"""Resolve versioned operator intents without importing unapproved plugins."""

from __future__ import annotations

import argparse
import json
import re
import shlex
import sys
import tomllib
from collections.abc import Callable
from datetime import date, datetime, time, timedelta
from pathlib import Path
from typing import Any, Protocol, runtime_checkable
from zoneinfo import ZoneInfo

from joseph_dal.host import _entry_points, _load_entry_point
from joseph_dal.sync import _digest, _object, window


@runtime_checkable
class CombinedAcquisition(Protocol):
    """One account lock for importing prior receipts and submitting new requests."""

    def apply_with_local(
        self, report: dict[str, Any], guard: Callable[[], None], local: Any, as_json: bool
    ) -> dict[str, Any]: ...


ACTIONS = {
    "config": ("show", "validate"),
    "plugin": ("list", "capabilities"),
    "calendar": ("status", "update"),
    "universe": ("show",),
    "lake": ("status", "gaps"),
}
ASSETS = ("etf", "index", "futures")
KEYS = {
    "id",
    "asset",
    "market",
    "exchanges",
    "timezone",
    "frequency",
    "fields",
    "adjustment",
    "universe",
    "sources",
    "purpose",
    "enabled",
}
GROUP = "joseph_dal.discovery"


def add(parser: argparse.ArgumentParser, name: str) -> None:
    parser.add_argument("mode", choices=ACTIONS[name])
    if name == "config":
        parser.add_argument("--config", type=Path, help="Inspect a demand TOML file")
    parser.add_argument("--start", type=date.fromisoformat)
    parser.add_argument("--end", type=date.fromisoformat)
    parser.add_argument("--asset", choices=ASSETS)
    parser.add_argument("--source", default="all")
    parser.add_argument("--as-of")
    parser.add_argument("--json", action="store_true", dest="as_json")
    parser.add_argument("--live", action="store_true")
    parser.add_argument("--plan-digest")


def require(test: object, reason: str) -> None:
    if not test:
        raise ValueError(reason)


def load_policy() -> dict[str, Any]:
    path = Path(sys.prefix) / "etc/joseph-dal/discovery.json"
    require(path.is_file() and not path.is_symlink(), "No discovery profile installed")
    obj = json.loads(path.read_bytes(), object_pairs_hook=_object)
    require(type(obj) is dict and obj["version"] == 1, "Unsupported installation policy")
    return dict(obj)


def default_profile(args: argparse.Namespace) -> bool:
    path = Path(sys.prefix) / "etc/joseph-dal/discovery.json"
    return (
        not (args.dataset or args.config or args.root)
        and path.is_file()
        and load_policy().get("discover_default") is True
    )


def config(policy: dict[str, Any]) -> list[dict[str, Any]]:
    path = Path(policy["config"])
    require(path.is_absolute() and path.resolve(strict=True) == path, "Invalid demand file")
    try:
        cfg = tomllib.loads(path.read_text(encoding="utf-8"))
    except (UnicodeError, tomllib.TOMLDecodeError):
        raise ValueError("Invalid demand TOML") from None
    require(
        set(cfg) == {"version", "demand"} and type(cfg["version"]) is int and cfg["version"] == 1,
        "Unsupported demand schema",
    )
    items = cfg["demand"]
    require(isinstance(items, list) and items, "Expected demand array")
    ids = set()
    for row in items:
        require(
            isinstance(row, dict) and set(row) - {"local_imports", "online_imports"} == KEYS,
            "Unknown or missing demand field",
        )
        require(type(row["enabled"]) is bool and row["asset"] in ASSETS, "Invalid demand type")
        imports = row.get("local_imports", [])
        require(
            isinstance(imports, list)
            and all(isinstance(n, str) and n in policy.get("local_imports", {}) for n in imports)
            and len(set(imports)) == len(imports),
            "Unknown or duplicate local import",
        )
        online = row.get("online_imports", [])
        require(
            isinstance(online, list)
            and len(online) <= 1
            and all(n in imports and "online" in policy["local_imports"][n] for n in online),
            "Invalid online profile",
        )
        for key in ("exchanges", "sources", "fields"):
            values = row[key]
            require(
                isinstance(values, list) and values and len(set(values)) == len(values),
                "Empty or duplicate selection",
            )
        for value in (
            [row[k] for k in ("id", "market", "frequency", "adjustment", "purpose")]
            + row["exchanges"]
            + row["fields"]
            + row["sources"]
        ):
            require(
                isinstance(value, str) and re.fullmatch(r"[a-zA-Z0-9_.-]{1,64}", value),
                "Invalid identifier",
            )
        require(
            row["id"] not in ids and row["universe"] == "all", "Duplicate ID or unsupported scope"
        )
        ids.add(row["id"])
        require(
            row["purpose"] in policy["purposes"] and set(row["sources"]) <= set(policy["sources"]),
            "Source or purpose outside installation policy",
        )
        require(
            row["market"] in policy["markets"]
            and set(row["exchanges"]) <= set(policy["markets"][row["market"]]["exchanges"])
            and row["timezone"] == policy["markets"][row["market"]]["timezone"],
            "Invalid market scope",
        )
        ZoneInfo(row["timezone"])
    return list(items)


def entry(key: str, expected: dict[str, Any]) -> Any:
    hits = [ep for ep in _entry_points(GROUP) if ep.name == key]
    if len(hits) != 1 or hits[0].dist is None:
        return None
    ep = hits[0]
    assert ep.dist is not None
    if expected != {"entry": ep.value, "distribution": ep.dist.name, "version": ep.dist.version}:
        return None
    return ep


def run(args: argparse.Namespace) -> int:
    installed = load_policy()
    override = args.config if args.command in ("pull", "config") else None
    policy = installed
    if override is not None:
        require(override.suffix.lower() == ".toml", "Expected a demand TOML file")
        policy = {**installed, "config": str(override.expanduser().absolute())}
    command = args.command
    if command == "pull":
        print("Config |", Path(policy["config"]).absolute(), file=sys.stderr, flush=True)
    mode = args.mode
    live = args.live
    cutoff = args.as_of
    asset = mode if command == "pull" and mode in ASSETS else args.asset
    require(
        not live or (command == "calendar" and mode == "update"),
        "Discovery is read-only except for explicit calendar update",
    )
    require(live == (args.plan_digest is not None), "Use --live together with the preview digest")
    if cutoff is not None:
        require(
            not live and cutoff and datetime.fromisoformat(cutoff).utcoffset() is not None,
            "Expected timezone-aware read-only cutoff",
        )
    if command == "pull":
        require(
            not args.dataset and not args.root and args.cohort == "pilot",
            "Use the installed discovery profile",
        )
    entries = {name: entry(name, identity) for name, identity in policy["plugins"].items()}
    if command == "plugin":
        info = {
            name: {**identity, "installed": entries[name] is not None}
            for name, identity in policy["plugins"].items()
        }
        print(
            json.dumps(
                {
                    "plugins": info,
                    "sources": {
                        key: {
                            k: v
                            for k, v in value.items()
                            if k
                            in (
                                "capability",
                                "transport",
                                "rights",
                                "purpose",
                                "clock",
                                "enabled",
                                "semantics",
                                "persist_local",
                                "free_online",
                                "managed_online",
                                "online_status",
                            )
                        }
                        for key, value in policy["sources"].items()
                    },
                },
                indent=None if args.as_json else 2,
            )
        )
        return 0
    demands = config(policy)
    if override is not None or policy.get("strict_sources"):
        for demand in demands:
            for label in demand.get("local_imports", []):
                require(
                    policy["local_imports"][label]["source"] in demand["sources"],
                    "Import source not listed in demand sources",
                )
    routes = policy.get("pull_drivers", {})
    matches = [r for r in demands if r["id"] in routes]
    if matches:
        require(len(demands) == 1, "Use a dedicated demand for this driver")
        row = matches[0]
        route = routes[row["id"]]
        require(row["enabled"] and _digest(row) == route["demand_digest"], "Demand mismatch")
        ep = entries.get(route["plugin"])
        if ep is None:
            raise ValueError("Missing or untrusted pull driver")
        if command == "pull":
            require(
                mode in ("all", "update")
                and cutoff is None
                and args.max_requests is None
                and args.source in ["all", *row["sources"]],
                "Unsupported pull selection or controls",
            )
            require(
                all(policy["sources"][s].get("enabled") is True for s in row["sources"]),
                "Disabled source",
            )
            preview = args.preview or args.discover or args.offline
            require(preview or route.get("allow_apply") is True, "Driver is preview only")
            first = args.start or date.fromisoformat(route["start"])
            last = args.end or datetime.now(ZoneInfo(row["timezone"])).date() - timedelta(days=1)
            require(
                date.fromisoformat(route["start"])
                <= first
                <= last
                < datetime.now(ZoneInfo(row["timezone"])).date(),
                "Outside closed pull window",
            )
            driver: Any = _load_entry_point(ep)
            require(
                load_policy() == installed and config(policy) == demands,
                "Pull configuration changed",
            )
            return int(
                driver(
                    route=route,
                    automatic_end=args.end is None,
                    start=str(first),
                    end=str(last),
                    apply=not preview,
                    mode=mode,
                    as_json=args.as_json,
                )
            )
        require(command == "config", "Unsupported command for this driver")
    if command == "config":
        print(
            json.dumps(
                {"version": 1, "config": policy["config"], "demands": demands, "valid": True},
                indent=None if args.as_json else 2,
            )
        )
        return 0

    def factory(key: str) -> Any:
        ep = entries.get(key)
        if ep is None:
            raise ValueError("Missing or untrusted discovery adapter")
        return _load_entry_point(ep)

    selected = []
    for row in demands:
        imports = [
            n
            for n in row.get("local_imports", [])
            if args.source == "all" or policy["local_imports"][n]["source"] == args.source
        ]
        if (
            not row["enabled"]
            or (asset and row["asset"] != asset)
            or (args.source != "all" and args.source not in row["sources"] and not imports)
        ):
            continue
        now = datetime.now(ZoneInfo(row["timezone"]))
        windows_by_profile = policy.get("profile_windows", {})
        limits = [windows_by_profile[n] for n in imports if n in windows_by_profile]
        if command == "pull" and limits:
            require(len(imports) == len(limits) == 1, "Use a dedicated bounded profile")
            lower, upper = map(date.fromisoformat, limits[0])
            first, last = args.start or lower, args.end or upper
            require(lower <= first <= last <= upper, "Outside installed profile window")
        elif command == "pull" and policy.get("calendar_window") is True:
            (binding,) = [
                b
                for b in policy["bindings"]
                if b["market"] == row["market"]
                and b["asset"] == row["asset"]
                and set(row["exchanges"]) <= set(b["exchanges"])
                and row["purpose"] in b["purposes"]
                and row["timezone"] == b["timezone"]
            ]
            facts = factory(binding["plugin"])(Path(binding["root"]))
            first = args.start or date.fromisoformat(min(r["day"] for r in facts["calendar"]))
            last = args.end or now.date() - timedelta(days=1)
            require(first <= last and "pull_window" not in policy, "Invalid calendar window")
        else:
            first, last = window(now, time.min, args.start, args.end)
        if command == "pull" and "pull_window" in policy and not (args.start or args.end):
            first, last = map(date.fromisoformat, policy["pull_window"])
            require(first <= last, "Invalid installed pull window")
        require(
            last <= now.date() and last - first < timedelta(days=policy["max_days"]),
            "Window exceeds installed limits",
        )
        selected.append(
            {
                **row,
                "local_imports": imports if command == "pull" and cutoff is None else [],
                "start": first.isoformat(),
                "end": last.isoformat(),
                "sources": row["sources"] if args.source == "all" else [args.source],
            }
        )
    require(selected, "No enabled matching demand")
    if command == "pull" and override and not (args.discover or args.preview or cutoff):
        for row in selected:
            require(
                row["local_imports"],
                "No enabled import binding for "
                + ", ".join(row["sources"])
                + ". Check plugin capabilities or use --preview.",
            )

    def plan() -> tuple[dict[str, Any], Any]:
        require(
            load_policy() == installed and config(policy) == demands,
            "Discovery configuration changed",
        )
        call = factory(policy["planner"])()
        payload = call.preview(selected, policy, factory, cutoff, command, mode)
        if command == "pull" and not args.offline and cutoff is None:
            names = [
                n for r in selected for n in r.get("online_imports", []) if n in r["local_imports"]
            ]
            if names:
                require(
                    len(names) == 1 and policy.get("auto_local") is True, "Invalid online routing"
                )
                payload["online"] = call.plan_online(names[0], args.max_requests)
            elif args.max_requests is not None:
                raise ValueError("No enabled online profile for this selection")
        bound = {
            "command": command,
            "mode": mode,
            "asset": asset,
            "source": args.source,
            "cutoff": cutoff,
            "selected": selected,
            "policy": _digest(policy),
            "output": payload,
        }
        return {**payload, "plan_digest": _digest(bound)}, call

    report, driver = plan()
    if command == "pull":
        report["config"] = policy["config"]
    local = command == "pull" and report.get("observations") and cutoff is None
    apply_local = (
        local and policy.get("auto_local") is True and not args.preview and not args.discover
    )
    if (
        apply_local
        and args.offline
        and any(
            name in policy.get("profile_windows", {})
            for row in selected
            for name in row["local_imports"]
        )
    ):
        apply_local = False
    if local:
        windows = {(r["start"], r["end"]) for r in selected}
        require(len(windows) == 1, "Use explicit dates for multi-market pulls")
        first_s, last_s = next(iter(windows))
        report["resume"] = shlex.join(
            [
                str(Path(sys.prefix) / "bin/joseph-dal"),
                "pull",
                mode,
                "--start",
                first_s,
                "--end",
                last_s,
                "--source",
                args.source,
                *(["--config", policy["config"]] if override else []),
                *(["--offline"] if args.offline else []),
                *(
                    ["--max-requests", str(args.max_requests)]
                    if args.max_requests is not None
                    else []
                ),
            ]
        )
    if "online" in report and not args.as_json:
        online_info = report["online"]
        if "candidate_count" in online_info:
            print(
                f"Discovered {online_info['candidate_count']} ETF candidates | unknown listing dates {online_info['unknown_listings']} | observed catalog only",
                file=sys.stderr,
                flush=True,
            )
        print(
            f"Source | {online_info['profile']} | {online_info['start']} → {online_info['end']} | sealed {online_info['sealed']}/{online_info['expected']} | this run {online_info['planned']}/{online_info['needed']} batches",
            file=sys.stderr,
            flush=True,
        )
        if online_info.get("blocked_reason"):
            print("Paused |", online_info["blocked_reason"], file=sys.stderr)
        if "access" in online_info:
            print(
                f"Online access | {online_info['access']} | private observations only",
                file=sys.stderr,
                flush=True,
            )
        else:
            print(
                "Personal noncommercial use only. Adjusted observations, no redistribution or execution prices.",
                file=sys.stderr,
                flush=True,
            )
    if apply_local:

        def guard() -> None:
            require(
                load_policy() == installed and config(policy) == demands,
                "Installation or demand changed",
            )
            for key, expected in policy["plugins"].items():
                if entries[key] is not None:
                    require(entry(key, expected) is not None, "Discovery adapter changed")
            driver.verify_dependencies()

        if "online" in report and isinstance(driver.acquisition, CombinedAcquisition):
            report = driver.acquisition.apply_with_local(
                report, guard, driver.archive_jobs, args.as_json
            )
        else:
            report = driver.archive_jobs.execute(report, guard, args.as_json)
            if "online" in report:
                report = driver.acquisition.execute(report, guard)
    if live:
        require(
            report["ready"] and args.plan_digest == report["plan_digest"],
            "Blocked or stale dependency plan",
        )

        def recheck() -> None:
            require(plan()[0] == report, "Changed dependency plan")

        report = driver.execute(report, recheck)
    if not live and command == "calendar" and mode == "update" and report["ready"] and not cutoff:
        windows = {(r["start"], r["end"]) for r in selected}
        if len(windows) == 1:
            first_s, last_s = next(iter(windows))
            cmd = [
                str(Path(sys.prefix) / "bin/joseph-dal"),
                command,
                mode,
                "--start",
                first_s,
                "--end",
                last_s,
                "--source",
                args.source,
            ]
            if asset:
                cmd.extend(["--asset", asset])
            report["apply"] = shlex.join([*cmd, "--live", "--plan-digest", report["plan_digest"]])
    if not args.as_json and command != "universe":
        print(
            f"{report['operation']} | requests {report['requests']} | complete {report['complete']}"
        )
        for scope in report["scopes"]:
            print(
                f"{scope['id']} {scope['exchange']} {scope['start']} → {scope['end']} | {scope.get('reason', '')}"
            )
            if "calendar" in scope:
                print("  Calendar", scope["calendar"], "observations only")
                for gap in scope["calendar_gaps"][:8]:
                    print(f"  {gap['state']} {gap['start']} → {gap['end']}")
                print(
                    "  Candidate rows",
                    scope["directory"]["observed"],
                    "| historical keys",
                    scope["expected"] if scope["expected"] is not None else "unknown",
                )
                print(
                    "  Dependencies",
                    scope["dependency_plugins"],
                    "| disabled bar sources",
                    scope["disabled_sources"],
                )
        sample = report.get("separate_fixed_sample")
        if sample:
            print(f"Separate sample {sample['verified']}/{sample['expected']} | {sample['scope']}")
        if local:
            for r in report["observations"]:
                print(
                    f"  {r['profile']} {r['exchange']} | {r['semantics']} | {r['purpose']} | available {r['available']} | without amount {r['without_amount']}"
                )
            if apply_local and "online" in report:
                info = report["online"]
                print(
                    f"Online added {info['added']} | verified {info['verified']}/{info['expected']} | remaining {info['remaining']} batches | receipt gaps {info['gaps']}"
                )
                print(
                    f"Lake readback {report['total_verified']} | added {report['total_added']} | observations only, market incomplete (exit 2)"
                )
            elif apply_local:
                print(
                    f"Lake readback {report['local_verified']} | added {report['local_added']} | observations only, market incomplete (exit 2)"
                )
            else:
                print("Preview only. No writes.")
            print("Run with fixed dates:", report["resume"])
        elif live:
            print("Dependency delivery", report["delivery"])
        elif "apply" in report:
            print(report["apply"])
        else:
            print("Read only. Use --json for evidence. No market data order.")
        return 2 if (live or apply_local) and not report["complete"] else 0
    print(
        json.dumps(
            report,
            ensure_ascii=False,
            sort_keys=True,
            allow_nan=False,
            indent=None if args.as_json else 2,
        )
    )
    return 2 if (live or apply_local) and not report["complete"] else 0
