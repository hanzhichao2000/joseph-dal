"""Opt-in composition of operator profiles. No default is inferred from files."""

from __future__ import annotations

import argparse
import json
import sys
import tomllib
from collections.abc import Callable, Sequence
from pathlib import Path
from typing import Any

from . import pull_leases, pull_profiles
from .sync import _digest, _object


def policy_file() -> Path:
    return Path(sys.prefix) / "etc/joseph-dal/composition.json"


def read_policy() -> dict[str, Any]:
    path = policy_file()
    if not path.is_file() or path.is_symlink():
        raise ValueError("installation policy unavailable")
    p: dict[str, Any] = json.loads(path.read_bytes(), object_pairs_hook=_object)
    if p["version"] != 2 or not Path(p["state"]).is_absolute():
        raise ValueError("invalid installation policy")
    return p


def resolve(
    path: Path, p: dict[str, Any], selector: str = "all", source: str = "all"
) -> dict[str, Any]:
    if path.is_symlink() or path.resolve().parent not in [
        Path(x).resolve() for x in p["directories"]
    ]:
        raise ValueError("configuration outside approved directory")
    return pull_profiles.resolve(path, p, selector, source)


def legacy_snapshot() -> dict[str, Any]:
    directory = policy_file().parent
    files = {}
    summary: dict[str, Any] = {"datasets": []}
    for name in ("discovery.json", "sync-defaults.json", "datasets.json"):
        path = directory / name
        if not path.exists():
            continue
        data = json.loads(path.read_bytes(), object_pairs_hook=_object)
        files[name] = _digest(data)
        if name == "datasets.json" or not data.get("config"):
            continue
        profile = Path(data["config"]).expanduser()
        raw = profile.read_bytes()
        files[name + "-profile"] = _digest(raw.hex())
        if name == "sync-defaults.json" and not summary["datasets"]:
            cfg = json.loads(raw, object_pairs_hook=_object)
            summary["datasets"].append(
                {
                    "id": data["dataset"],
                    "start": cfg.get("start"),
                    "end": cfg.get("end"),
                    "target_digest": _digest(str(Path(data["root"]).expanduser().resolve())),
                }
            )
        if name == "discovery.json" and data.get("discover_default"):
            for row in tomllib.loads(raw.decode())["demand"]:
                if row.get("enabled") is True:
                    summary["datasets"].append(
                        {k: row[k] for k in ("id", "purpose", "asset", "sources") if k in row}
                    )
                    driver = data.get("pull_drivers", {}).get(row["id"], {})
                    summary["datasets"][-1].update(
                        start=driver.get("start"),
                        end=driver.get("end", "dynamic"),
                        plugin=driver.get("plugin"),
                        target_digest=_digest(
                            {
                                k: v
                                for k, v in driver.items()
                                if "root" in k or "lake" in k or "target" in k
                            }
                        ),
                    )
            summary["windows"] = {
                key: {f: v[f] for f in ("start", "end") if f in v}
                for key, v in data.get("profile_windows", {}).items()
            }
    return dict(summary, digest=_digest(files))


def legacy_route(argv: Sequence[str], invoke: Callable[[Sequence[str]], int]) -> int:
    if (
        not policy_file().exists()
        or not argv
        or argv[0] not in ("pull", "sync", "calendar", "ingest", "export")
        or any(x in argv for x in ("--help", "-h"))
    ):
        return invoke(argv)
    from .pull_runtime import exclusive, isolation

    try:
        p = read_policy()
        state = Path(p["state"])
        current = pull_leases.active(state)
        ref = (current or {}).get("current", {})
        implicit = argv[0] == "pull" and not any(
            x == "--config" or x.startswith("--config=") for x in argv
        )
        snapshot = legacy_snapshot()

        def check() -> None:
            if (
                p != read_policy()
                or current != pull_leases.active(state)
                or legacy_snapshot() != snapshot
            ):
                raise ValueError("legacy configuration changed")
            if implicit and (
                ref.get("path") or (ref.get("legacy") and ref["digest"] != snapshot["digest"])
            ):
                raise ValueError("changed default")

        check()
        if (
            argv[0] == "pull"
            and ("--preview" in argv or "--discover" in argv)
            and "--live" not in argv
        ):
            return invoke(argv)
        if "refresh" in p:
            raise ValueError("live legacy entry unavailable during staged refresh")
        if current is None and not isolation(p):
            # The legacy command remains operational before v2 admission.
            # Participate in the same gate even during a policy installation.
            with pull_leases.lease(
                state, list(p["limits"]), list(p["targets"].values()), True, check
            ):
                return invoke(argv)
        with exclusive(p, check):
            return invoke(argv)
    except (ValueError, RuntimeError, KeyError, OSError):
        print("Legacy operation blocked by configuration or lease", file=sys.stderr)
        return 1


def _describe(p: dict[str, Any], profile: dict[str, Any]) -> dict[str, Any]:
    from . import pull_runtime as rt

    return {
        ds["id"]: {"declaration": "datasets.d/" + ds["id"] + ".toml", "roles": rt.explain(p, ds)}
        for ds in profile["datasets"]
    }


def _run(args: argparse.Namespace) -> dict[str, Any] | None:
    config = args.config
    command, mode = args.command, args.mode
    switching = command == "config" and mode in ("activate", "rollback", "diff")
    if config is not None and not switching:
        if config.suffix.lower() == ".json":
            return None
        if config.is_file():
            with config.open("rb") as f:
                version = tomllib.load(f).get("version")
            if version == 1:
                return None
            if version != 2:
                raise ValueError("unsupported configuration")
        elif not policy_file().exists():
            return None
        else:
            raise ValueError("missing TOML configuration")
    if not policy_file().exists() and config is None and not switching:
        return None
    policy = read_policy()
    root = Path(policy["state"])
    current = pull_leases.active(root)
    ref = (current or {}).get("current", {})
    if not switching and config is None and not ref.get("path"):
        return None
    from . import pull_runtime as rt

    def check() -> None:
        if read_policy() != policy or pull_leases.active(root) != current:
            raise ValueError("policy or generation changed")

    if switching:
        if (mode == "rollback") != (config is None):
            raise ValueError("invalid switch arguments")
        original = legacy_snapshot()
        old = original
        if ref and ref.get("legacy_digest", ref.get("digest")) != original["digest"]:
            raise ValueError("legacy default changed")
        if ref.get("path"):
            old = resolve(Path(ref["path"]), policy)
            if old["digest"] != ref["digest"]:
                raise ValueError("active configuration changed")
        new = resolve(config, policy) if config else None
        if mode == "diff":
            return {
                "current": old,
                "current_details": _describe(policy, old) if ref.get("path") else {},
                "candidate": new,
                "candidate_details": _describe(policy, new or {}),
                "read_only": True,
                "exit": 0,
            }
        if new:
            rt.validate_activation(policy, new)
        candidate = (
            {
                "path": str(config.resolve()),
                "digest": new["digest"],
                "legacy_digest": original["digest"],
                "epoch": (current or {}).get("generation", 0) + 1,
            }
            if new
            else None
        )
        if not config and current and current["previous"] is None:
            candidate = {"legacy": True, "digest": original["digest"]}
        with rt.exclusive(policy, check) as revalidate:
            if ref.get("path") and resolve(Path(ref["path"]), policy) != old:
                raise ValueError("active configuration changed")
            if config and resolve(config, policy) != new:
                raise ValueError("candidate changed")
            if current and not config and current.get("previous"):
                previous = current["previous"]
                if (
                    previous.get("path")
                    and resolve(Path(previous["path"]), policy)["digest"] != previous["digest"]
                ):
                    raise ValueError("previous configuration changed")
                if previous.get("path"):
                    rt.validate_activation(policy, resolve(Path(previous["path"]), policy))
            if new:
                rt.validate_activation(policy, new)
            if legacy_snapshot() != original:
                raise ValueError("legacy input changed")
            revalidate()
            pull_leases.switch(root, candidate, current)
        return {"action": mode, "exit": 0}

    path = config or Path(ref["path"])
    args.effective_path = path
    selector = mode if command == "pull" else args.asset or "all"
    full = resolve(path, policy)
    if not config and current and full["digest"] != ref["digest"]:
        raise ValueError("active configuration changed")
    effective = resolve(path, policy, selector, args.source)
    origin = "explicit" if config else "default"
    entry = {
        "origin": origin,
        "location": _digest(str(path.resolve())),
        "generation": ref.get("epoch", 0),
    }

    def recheck() -> None:
        check()
        if (
            resolve(path, policy) != full
            or resolve(path, policy, selector, args.source)["digest"] != effective["digest"]
        ):
            raise ValueError("input changed")

    effective["details"] = _describe(policy, effective)
    recheck()
    if command == "config":
        return {"configuration": effective, "entry": entry, "read_only": True, "exit": 0}
    result = rt.run(args, policy, entry, effective, recheck)
    result.update(configuration=effective, entry=entry)
    return result


def route(argv: Sequence[str]) -> int | None:
    if (
        not argv
        or argv[0] not in ("pull", "config", "lake")
        or any(v in argv for v in ("--help", "-h"))
    ):
        return None
    parser = argparse.ArgumentParser(add_help=False, allow_abbrev=False)
    parser.add_argument("command")
    parser.add_argument("mode", nargs="?")
    parser.add_argument("--config", type=Path)
    parser.add_argument("--asset")
    parser.add_argument("--source", default="all")
    parser.add_argument("--start")
    parser.add_argument("--end")
    parser.add_argument("--max-requests", type=int)
    for option in ("json", "preview", "offline", "discover"):
        parser.add_argument("--" + option, action="store_true")
    args, extra = parser.parse_known_args(argv)
    if (
        args.config is None
        and not policy_file().exists()
        and args.mode not in ("diff", "activate", "rollback")
    ):
        return None
    try:
        if args.command == "config" and args.mode not in (
            "show",
            "validate",
            "diff",
            "activate",
            "rollback",
        ):
            raise ValueError("unknown command")
        if args.command == "lake" and args.mode not in ("status", "gaps"):
            raise ValueError("unknown command")
        if (
            not args.mode
            or extra
            or (args.command == "pull" and args.asset)
            or (
                args.command == "config"
                and (
                    args.start
                    or args.end
                    or args.max_requests is not None
                    or args.preview
                    or args.discover
                    or args.offline
                    or (
                        args.mode in ("diff", "activate", "rollback")
                        and (args.asset or args.source != "all")
                    )
                )
            )
        ):
            if args.config and args.config.suffix.lower() == ".json":
                return None
            if (
                args.config
                and args.config.is_file()
                and tomllib.loads(args.config.read_text()).get("version") == 1
            ):
                return None
            if (
                not args.config
                and args.mode not in ("diff", "activate", "rollback")
                and not (pull_leases.active(Path(read_policy()["state"])) or {})
                .get("current", {})
                .get("path")
            ):
                return None
            raise ValueError("unsupported options")
        report = _run(args)
        if report is None:
            return None
    except Exception:  # noqa: BLE001
        report = {"exit": 1, "error": "Invalid profile, unavailable policy or unsafe operation"}
    if not args.json and "datasets" in report:
        print("Config |", args.effective_path)
        if "refresh" in report:
            print("Refresh |", json.dumps(report["refresh"], allow_nan=False))
        for item in report["datasets"]:
            print(item["id"], item["window"]["start"], "through", item["window"]["end"])
            for role, part in item["roles"].items():
                print(
                    " ",
                    role,
                    part["source"],
                    "| requests",
                    part["requests"],
                    "| verified",
                    part.get("verified", 0),
                    "| remaining",
                    part.get("remaining", "unknown"),
                    "|",
                    part.get("error")
                    or part.get("blocked")
                    or ("covered" if part["satisfied"] else "incomplete"),
                )
        print("Exit", report["exit"])
        if report["exit"] and not report.get("read_only"):
            import shlex

            print("Resume |", shlex.join(["joseph-dal", *argv]))
    else:
        print(json.dumps(report, allow_nan=False, indent=None if args.json else 2))
    return int(report["exit"])
