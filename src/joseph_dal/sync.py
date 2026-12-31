"""Validate a dataset request, preview it offline and bind execution to that plan."""

from __future__ import annotations

import argparse
import hashlib
import json
import re
import shlex
import sys
from datetime import date, datetime, time, timedelta
from pathlib import Path
from typing import Any

from joseph_dal.host import _entry_points, _load_entry_point


def add_arguments(parser: argparse.ArgumentParser, command: str = "sync") -> None:
    if command == "pull":
        parser.add_argument(
            "--preview", action="store_true", help="Inspect a local pull without writing"
        )
        parser.add_argument(
            "--offline", action="store_true", help="Import local rows without fetching"
        )
        parser.add_argument(
            "--max-requests", type=int, help="Reduce the physical request cap for this invocation"
        )
        parser.add_argument("--as-of")
        parser.set_defaults(asset=None)
        parser.add_argument(
            "--discover",
            action="store_true",
            help="Resolve configured market demands instead of a legacy fixed dataset",
        )
    if command in ("sync", "pull"):
        parser.add_argument(
            "mode",
            choices=["all", "update", "etf", "index", "futures"]
            if command == "pull"
            else ["full", "update"],
        )
        parser.add_argument("--live", action="store_true", help="Apply the reviewed plan")
        parser.add_argument("--plan-digest", help="SHA-256 printed by the matching preview")
    else:
        parser.set_defaults(live=False, plan_digest=None, mode=None)
    parser.add_argument(
        "--config",
        type=Path,
        required=command == "inventory",
        help="Demand TOML for pull, or legacy dataset JSON",
    )
    parser.add_argument("--root", type=Path, required=command == "inventory")
    parser.add_argument("--dataset", required=command not in ("sync", "pull"))
    parser.add_argument("--source", default="all")
    parser.add_argument("--cohort", default="pilot")
    parser.add_argument("--start", type=date.fromisoformat)
    parser.add_argument("--end", type=date.fromisoformat)
    parser.add_argument("--json", action="store_true", dest="as_json")


def window(now: datetime, close: time, start: date | None, end: date | None) -> tuple[date, date]:
    today = now.date()
    if start is None:
        try:
            start = today.replace(year=today.year - 1)
        except ValueError:
            start = today.replace(year=today.year - 1, day=28)
    latest = today - timedelta(days=int(now.time() < close))
    end = end or latest
    if not start <= end <= latest:
        raise ValueError(f"expected start <= end <= {latest}")
    return start, end


def _object(pairs: list[tuple[str, Any]]) -> dict[str, Any]:
    result = dict(pairs)
    if len(pairs) != len(result):
        raise ValueError("duplicate configuration key")
    return result


def _digest(data: Any) -> str:
    return hashlib.sha256(
        json.dumps(data, sort_keys=True, separators=(",", ":"), allow_nan=False).encode()
    ).hexdigest()


def _driver(dataset: str) -> Any:
    """Only an installation policy may select trusted offline driver code."""
    path = Path(sys.prefix) / "etc" / "joseph-dal" / "datasets.json"
    if not path.is_file():
        raise ValueError("missing dataset driver policy in the installation")
    policy = json.loads(path.read_bytes(), object_pairs_hook=_object)
    if dataset not in policy:
        raise ValueError("dataset is not enabled in the installation")
    expected = policy[dataset]
    matches = [e for e in _entry_points("joseph_dal.datasets") if e.name == dataset]
    if len(matches) != 1:
        raise ValueError("expected one installed dataset driver")
    ep = matches[0]
    if ep.dist is None or expected != {
        "entry": ep.value,
        "distribution": ep.dist.name,
        "version": ep.dist.version,
    }:
        raise ValueError("dataset driver differs from installation policy")
    return _load_entry_point(ep)


def run(args: argparse.Namespace) -> int:
    """A trusted driver plans with JSON values and rechecks its dependencies on apply."""
    if args.command in ("sync", "pull"):
        if args.dataset is None:
            policy = Path(sys.prefix) / "etc" / "joseph-dal" / "sync-defaults.json"
            if not policy.is_file():
                raise ValueError("select --dataset, --config and --root or install sync defaults")
            settings = json.loads(policy.read_bytes(), object_pairs_hook=_object)
            if set(settings) != {"dataset", "config", "root"} or not all(
                isinstance(value, str) and value for value in settings.values()
            ):
                raise ValueError("invalid sync defaults")
            args.dataset = settings["dataset"]
            args.config = args.config or Path(settings["config"]).expanduser()
            args.root = args.root or Path(settings["root"]).expanduser()
            if not args.config.is_absolute() or not args.root.is_absolute():
                raise ValueError("expected absolute profile paths")
        if not args.config or not args.root:
            raise ValueError("explicit datasets require --config and --root")
    if not re.fullmatch("[a-z][a-z0-9_-]*", args.dataset):
        raise ValueError("invalid dataset")
    live = args.live
    supplied = args.plan_digest
    if live != (supplied is not None) or (
        supplied is not None and not re.fullmatch("[a-f0-9]{64}", supplied)
    ):
        raise ValueError("--live and a matching --plan-digest must be supplied together")
    config = json.loads(args.config.read_bytes(), object_pairs_hook=_object) if args.config else {}
    if not isinstance(config, dict):
        raise TypeError("invalid dataset configuration")
    request = {
        "command": "sync" if args.command == "pull" else args.command,
        "dataset": args.dataset,
        "mode": "full" if args.command == "pull" and args.mode == "all" else args.mode,
        "source": args.source,
        "cohort": args.cohort,
        "config": config,
        "config_path": str(args.config.resolve(strict=True)) if args.config else None,
        "root": str(args.root.expanduser().absolute()) if args.root else None,
        "start": args.start.isoformat() if args.start else None,
        "end": args.end.isoformat() if args.end else None,
    }
    _digest(request)
    factory = _driver(args.dataset)
    try:
        driver = factory()
        plan = driver.preview(request)
        if not isinstance(plan, dict) or type(plan.get("ready")) is not bool:
            raise TypeError("invalid dataset preview")
        digest = _digest({"request": request, "plan": plan})
        if live:
            if digest != supplied or not plan["ready"]:
                print("Blocked or stale plan. Review a fresh preview.", file=sys.stderr)
                return 1
            outcome = driver.execute(request, plan, digest)
            if not isinstance(outcome, dict) or type(outcome.get("complete")) is not bool:
                raise TypeError("invalid dataset result")
        else:
            outcome = plan
        result = {
            "stage": "execution" if live else "preview",
            "plan_digest": digest,
            "result": outcome,
        }
        summary = outcome.get("summary")
        if not args.as_json and isinstance(summary, str):
            print(summary)
            if not live and plan["ready"]:
                command = [
                    str(Path(sys.prefix) / "bin" / "joseph-dal"),
                    args.command,
                    args.mode,
                    "--dataset",
                    args.dataset,
                    "--config",
                    request["config_path"],
                    "--root",
                    request["root"],
                    "--source",
                    args.source,
                    "--cohort",
                    args.cohort,
                ]
                for key in ("start", "end"):
                    if request[key]:
                        command.extend(["--" + key, request[key]])
                print(shlex.join([*command, "--live", "--plan-digest", digest]))
            return 0 if not live or outcome["complete"] else 2
        print(
            json.dumps(
                result,
                ensure_ascii=False,
                sort_keys=True,
                allow_nan=False,
                indent=None if args.as_json else 2,
            )
        )
        return 0 if not live or outcome["complete"] else 2
    except Exception as exc:  # noqa: BLE001
        # Raw transport exceptions can include authentication material.
        print(
            f"Dataset operation failed ({type(exc).__name__}). Check the driver diagnostics.",
            file=sys.stderr,
        )
        return 1
