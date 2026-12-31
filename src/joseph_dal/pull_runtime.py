"""Serial execution of composed roles through pinned, installation-owned adapters."""

from __future__ import annotations

import argparse
import json
import os
import sys
import tempfile
from collections.abc import Callable, Iterator
from contextlib import contextmanager, nullcontext
from datetime import UTC, date, datetime, timedelta
from pathlib import Path
from typing import Any, Protocol
from zoneinfo import ZoneInfo

from . import market_cli, pull_journal, pull_leases, pull_plan
from ._locks import sync_directory
from .host import _load_entry_point
from .sync import _digest

Obj = dict[str, Any]
Guard = Callable[[], None]
OUTPUTS = ("daily", "minute", "terms")


class RoleAdapter(Protocol):
    """An admitted plugin. Inspection and pinned readback must be local only."""

    def inspect(self, scope: Obj) -> Obj: ...
    def guard(self, scope: Obj, part: Obj) -> None: ...
    def fetch(self, scope: Obj, part: Obj, request: Obj, guard: Guard) -> Obj:
        """Guard every send, including child processes. Close sessions before return."""
        ...

    def publish(self, scope: Obj, part: Obj, request: Obj, response: Obj, guard: Guard) -> None:
        """CAS write or reconcile the sealed response. Advance part.parent only on success."""
        ...

    def reconcile(self, scope: Obj, part: Obj, request: Obj, response: Obj) -> bool:
        """Prove the current child descends from request.parent with only sealed rows."""
        ...

    def verify(self, scope: Obj, part: Obj, request: Obj, response: Obj) -> None: ...
    def readback(self, scope: Obj, part: Obj) -> Obj:
        """Verify CURRENT, registration, index, field revisions and exact receipt rows."""
        ...


def _pin_guard(driver: RoleAdapter, scope: Obj, part: Obj, pin: str | None) -> Guard:
    def validate() -> None:
        if pin != part["parent"]:
            raise RuntimeError("changed readback version")
        driver.guard(scope, part)

    return validate


def _controls(p: Obj) -> dict[str, bytes | None]:
    if any(Path(x).exists() for x in p["pending_markers"]):
        raise RuntimeError("unresolved legacy request")
    return {x: Path(x).read_bytes() if Path(x).exists() else None for x in p["parents"]}


def isolation(p: Obj) -> bool:
    """Require a separately pinned installation audit for external entry points."""
    from .pull_cli import policy_file

    proof = policy_file().with_name("entry-isolation.json")
    if not proof.is_file() or proof.is_symlink():
        return False
    data = json.loads(proof.read_bytes())
    return bool(
        _digest(data) == p.get("isolation_digest")
        and data
        == {
            "protocol": "exclusive-v2",
            "external_entries": "isolated",
            "state": str(Path(p["state"]).resolve()),
            "targets": {k: str(Path(v).resolve()) for k, v in p["targets"].items()},
            "principals": sorted(p["limits"]),
            "plugins": p["plugins"],
        }
    )


@contextmanager
def exclusive(p: Obj, check: Guard, *, switching: bool = True) -> Iterator[Guard]:
    root = Path(p["state"])
    parents = _controls(p)
    accounts = list(p["limits"])

    def admit() -> None:
        check()
        if not isolation(p) or parents != _controls(p) or (root / "STOP").exists():
            raise RuntimeError("stopped or stale parent")
        if switching and any(
            e["status"] != "verified"
            for a in accounts
            for e in pull_journal.inspect(root / "journal", a)["entries"].values()
        ):
            raise RuntimeError("unresolved request")

    with pull_leases.lease(
        root,
        accounts,
        list(p["targets"].values()),
        p.get("entry_isolation") == "exclusive-v2"
        and p.get("legacy_isolated") is True
        and isolation(p),
        admit,
    ):
        yield admit


def _save(path: Path, obj: Obj) -> None:
    with tempfile.NamedTemporaryFile(dir=path.parent, delete=False) as file:
        file.write(json.dumps(obj, allow_nan=False).encode())
        file.flush()
        os.fsync(file.fileno())
    os.replace(file.name, path)
    sync_directory(path.parent)


def bindings(p: Obj, ds: Obj) -> Obj:
    return {r: p["bindings"][provider][ds["asset"]][r] for r, provider in ds["providers"].items()}


def explain(p: Obj, ds: Obj) -> Obj:
    info = {}
    for r, b in bindings(p, ds).items():
        key = b["plugin"]
        plugin = p["plugins"][key]
        if (
            plugin["version"] != b["version"]
            or b["target"] not in p["targets"]
            or b["account"] not in p["limits"]
        ):
            raise ValueError("unbound resource")
        info[r] = {
            "source_file": "sources.d/" + ds["sources"][r] + ".toml",
            "plugin": key,
            "installed": market_cli.entry(key, plugin) is not None,
            "version": b["version"],
            "fields": b["fields"],
            "target_alias": b["target"],
            "limit": p["limits"][b["account"]],
            "depends": b["depends"],
            "permission": b.get("grant", "unknown")
            if b.get("grant") in ("automatic", "digest")
            else "unknown",
            "start": b.get("start"),
            "end": b.get("end"),
            "units": b.get("units", "unknown"),
            "adjustment": b.get("adjustment", "unknown"),
            "clock": b.get("clock", "unknown"),
        }
    return info


def _ordered(bound: Obj) -> list[str]:
    result: list[str] = []

    def add(role: str) -> None:
        if role not in result:
            for dep in bound[role]["depends"]:
                add(dep)
            result.append(role)

    for role in sorted(bound, key=lambda key: key in OUTPUTS):
        add(role)
    return result


def _permitted(ds: Obj, b: Obj, win: Obj) -> bool:
    return (
        b.get("read") is True
        and ds["purpose"] in b["purposes"]
        and ds["market"] == b["market"]
        and ds["timezone"] == b["timezone"]
        and ds["universe"] in b["universes"]
        and all(set(ds[k]) <= set(b[k]) for k in ("products", "frequency", "exchanges"))
        and b["start"] <= win["start"] <= win["end"] <= b["end"]
    )


def _allowed(b: Obj, digest: str) -> bool:
    return bool(
        b.get("write") is True
        and b.get("online") is True
        and (
            b.get("grant") == "automatic" or (b.get("grant") == "digest" and digest in b["digests"])
        )
        and datetime.fromisoformat(b["expires"]) > datetime.now(UTC)
    )


def _progress(enabled: bool, label: str, i: int, n: int) -> None:
    if enabled:
        bar = ""
        if sys.stderr.isatty():
            width = i * 20 // n
            bar = " [" + "#" * width + "-" * (20 - width) + "]"
        print(f"{label}{bar} [{i}/{n}]", file=sys.stderr, flush=True)


def _availability(report: Obj, win: Obj, ds: Obj) -> dict[str, str]:
    """Every civil day and requested venue must be positively accounted for."""
    first = date.fromisoformat(win["start"])
    last = date.fromisoformat(win["end"])
    now = datetime.now(UTC).isoformat()
    groups = ds["products"] or ds["exchanges"]
    states = {}
    for index in range((last - first).days + 1):
        day = (first + timedelta(days=index)).isoformat()
        for group in groups:
            key = day + "/" + group
            cell = report["schedule"].get(key, {})
            states[key] = pull_plan.eligibility(
                cell.get("calendar", "unknown"),
                cell.get("session", {}),
                cell.get("published"),
                now,
                clock=cell.get("clock", "unknown"),
            )
    return states


def _role(
    p: Obj,
    ds: Obj,
    win: Obj,
    r: str,
    b: Obj,
    dependencies: Obj,
    read: bool,
    check: Guard,
    result: Obj,
    totals: Obj,
    progress: bool,
    guards: list[Guard],
    prior_pins: list[str | None] | None,
    checkpoint: Guard,
) -> None:
    if not _permitted(ds, b, win):
        result["blocked"] = "scope"
        return
    ep = market_cli.entry(b["plugin"], p["plugins"][b["plugin"]])
    if ep is None:
        result["blocked"] = "plugin"
        return
    factory: Any = _load_entry_point(ep)
    driver: RoleAdapter = factory(b, p["targets"][b["target"]])
    scope = {
        "dataset": ds,
        "role": r,
        "start": win["start"],
        "end": win["end"],
        "dependencies": dependencies,
        "fields": b["fields"],
    }
    report = driver.inspect(scope)
    result["expected"] = None
    if report["ready"] is not True:
        result["blocked"] = "evidence unavailable"
        return
    absent = False
    if ds["asset"] == "futures" and (r in OUTPUTS or report.get("pre_listing") is True):
        from .pull_evidence import validate

        validate(
            dict(ds, manifest_pin=b["manifest_pin"]),
            r if r in OUTPUTS else "daily",
            report["evidence"],
            win["start"],
            win["end"],
        )
        first_listing = report["evidence"]["manifest"]["data"].get("first_listing", {})
        absent = report.get("pre_listing") is True and all(
            win["end"] < first_listing.get(product, "") for product in ds["products"]
        )
    units = report.get("request_units", 1)
    if type(units) is not int or units < 1:
        raise ValueError("invalid request cost")
    parts = report["partitions"]
    if r in OUTPUTS:
        states = _availability(report, win, ds)
        result["effective_end"] = max(
            (k.split("/")[0] for k, v in states.items() if v == "available"), default=None
        )
        pending = {k: v for k, v in states.items() if v not in ("available", "closed")}
        if pending:
            result["blocked"] = "publication or calendar"
            result["unavailable"] = pending
        if not parts and not absent and any(v != "closed" for v in states.values()):
            result["blocked"] = "missing inventory"
            return
        for partition in parts:
            if set(partition["coordinates"]) != set(partition["expected"]):
                raise ValueError("unbound keys")
            for cell in partition["coordinates"].values():
                if not cell or not set(cell) <= states.keys():
                    raise ValueError("unexpected session")
                if any(states[k] != "available" for k in cell):
                    result["blocked"] = "unavailable session"
                    return

    if prior_pins and len(prior_pins) != len(parts):
        result["blocked"] = "resume parent changed"
        return
    if not parts and not absent and report.get("confirmed_closed") is not True:
        result["blocked"] = "empty inventory"
        return
    history = report["historical_complete"] is True
    result.update(
        historical_complete=history,
        expected=0 if history else None,
        remaining=0,
        verified=0,
        receipt_gaps=0,
        plans=[],
    )
    pins = []
    seen: set[str] = set()
    account = b["account"]
    root = Path(p["state"]) / "journal"
    state = pull_journal.inspect(root, account)

    if any(e["status"] == "sent" for e in state["entries"].values()):
        result["blocked"] = "unresolved request"
        return

    def dispatch(part: Obj, request: Obj, digest: str, label: str, i: int) -> None:
        def guard() -> None:
            check()
            if not _allowed(b, digest) or _controls_pending(p):
                raise RuntimeError("permission changed")
            for validate_pin in guards:
                validate_pin()
            driver.guard(scope, part)

        def fetch() -> Obj:
            _progress(progress, label + " Collection", i, len(parts))
            totals["requests"] += 1
            totals["left"] -= units
            result["requests"] += 1
            return dict(driver.fetch(scope, part, request, guard))

        def publish(response: Obj) -> None:
            _progress(progress, label + " Publication", i, len(parts))
            driver.publish(scope, part, request, response, guard)

        def verify(response: Obj) -> None:
            _progress(progress, label + " Readback", i, len(parts))
            driver.verify(scope, part, request, response)

        pull_journal.execute(
            root, account, request, p["limits"][account], guard, fetch, publish, verify
        )

    for i, part in enumerate(parts, 1):
        label = f"{ds['id']} {r} {part['partition']}"
        _progress(progress, label + " Inventory", i, len(parts))
        expected = part["expected"]
        if not expected or seen.intersection(expected):
            raise ValueError("ambiguous demand")
        seen.update(expected)
        if history:
            result["expected"] += len(expected)
        first_batch = True
        while True:
            diff = pull_plan.gaps(expected, part["verified"], set(part["sealed_missing"]))
            before = set(diff["missing"] + diff["revised"])
            keys = sorted(diff["missing"] + diff["revised"])
            if "next_keys" in part:
                subset = part["next_keys"]
                if (
                    (keys and not subset)
                    or len(set(subset)) != len(subset)
                    or not set(subset) <= set(keys)
                ):
                    raise ValueError("invalid bounded request")
                keys = sorted(subset)
            # Stable physical identity permits equivalent overlapping subscriptions to reuse receipts.
            request = {
                "partition": part["partition"],
                "parent": part["parent"],
                "role": r,
                "provider": ds["providers"][r],
                "asset": ds["asset"],
                "market": ds["market"],
                "purpose": ds["purpose"],
                "target": _digest(str(Path(p["targets"][b["target"]]).resolve())),
                "binding": _digest([b["plugin"], b["version"], b["fields"]]),
                "keys": {k: expected[k] for k in keys},
                "revision": part["revision"],
            }
            if units != 1:
                request["budget_units"] = units
            # A previous request may have published only a subset. Preserve the
            # original envelope and replay its seal before considering residual gaps.
            recover = []
            saved_parent = prior_pins[i - 1] if first_batch and prior_pins else part["parent"]
            reconciled = saved_parent == part["parent"]
            for old in state["entries"].values():
                prior = old["request"]
                if any(
                    prior.get(k) != v
                    for k, v in request.items()
                    if k
                    not in ("keys", "revision", "partition", "binding", "parent", "budget_units")
                ):
                    continue
                prior_keys = prior["keys"]
                overlap = set(prior_keys) & set(expected)
                if (
                    overlap
                    and prior.get("parent") == saved_parent
                    and not reconciled
                    and all(prior[k] == request[k] for k in ("revision", "partition", "binding"))
                ):
                    reconciled = driver.reconcile(scope, part, prior, old["result"]) is True
                if old["status"] == "sealed" and overlap:
                    if prior["parent"] != part["parent"] and not driver.reconcile(
                        scope, part, prior, old["result"]
                    ):
                        result["blocked"] = "unproven child"
                        return
                    if any(
                        prior[k] != request[k] for k in ("revision", "partition", "binding")
                    ) or any(expected.get(k) != v for k, v in prior_keys.items()):
                        result["blocked"] = "sealed scope requires reconciliation"
                        return
                    recover.append(prior)
                elif any(k in keys and prior_keys[k] == expected[k] for k in overlap):
                    result["blocked"] = (
                        "verified receipt requires reconciliation"
                        if reconciled
                        else "resume parent changed"
                    )
                    return
            if not reconciled:
                result["blocked"] = "resume parent changed"
                return
            if len(recover) > 1:
                result["blocked"] = "multiple sealed requests require reconciliation"
                return
            if recover:
                request = recover[0]
            digest = _digest(
                {
                    "request": request,
                    "scope": scope,
                    "parent": part["parent"],
                    "evidence": report["revision"],
                    "policy": _digest(
                        {k: v for k, v in b.items() if k not in ("digests", "grant")}
                    ),
                }
            )
            known = _digest(request) in state["entries"]
            plan = {
                "digest": digest,
                "partition": part["partition"],
                "missing": len(keys),
                "revised": len(diff["revised"]),
                "requests": int(bool(keys) and not known),
            }
            if read:
                plan["gaps"] = diff
            result["plans"].append(plan)
            if keys or recover:
                if not _allowed(b, digest):
                    result["blocked"] = "authorization"
                elif not known and (
                    state["spent"] + units > p["limits"][account] or 0 <= totals["left"] < units
                ):
                    result["blocked"] = "quota"
                elif not read:
                    dispatch(part, request, digest, label, i)
                    state = pull_journal.inspect(root, account)
            if not read:
                check()
                _progress(progress, label + " Pinned readback", i, len(parts))
                current = driver.readback(scope, part)
                diff = pull_plan.gaps(expected, current["verified"], set(current["sealed_missing"]))
            else:
                current = part
            if not read and current["parent"] != part["parent"]:
                raise ValueError("changed readback version")
            if not read and prior_pins and prior_pins[i - 1] != current["parent"]:
                check()
                driver.guard(scope, part)
                prior_pins[i - 1] = current["parent"]
                checkpoint()
            after = set(diff["missing"] + diff["revised"])
            if (
                read
                or result.get("blocked")
                or not (keys or recover)
                or not after
                or not before - after
                or "next_keys" not in current
            ):
                break
            for field in ("verified", "sealed_missing", "next_keys"):
                part[field] = current[field]
            first_batch = False
        if not read:
            guards.append(_pin_guard(driver, scope, part, current["parent"]))
        result["receipt_gaps"] += len(diff["unknown"])
        left = sum(map(len, diff.values()))
        result["remaining"] += left
        result["verified"] += len(expected) - left
        pins.append(current["parent"])
        if not left and not current["parent"]:
            raise ValueError("missing pin")
    result["pins"] = pins
    result["revision"] = _digest([pins, report["revision"]])
    covered = not result["remaining"] and not result.get("blocked")
    result["satisfied"] = covered and history
    if (
        covered
        and ds["asset"] == "etf"
        and ds["purpose"] == "research"
        and r in {"catalog", "calendar"}
        and report.get("observed_material_satisfied") is True
    ):
        result["observed_input"] = True


def _controls_pending(p: Obj) -> bool:
    return (Path(p["state"]) / "STOP").exists() or any(
        Path(x).exists() for x in p["pending_markers"]
    )


def _refresh_stage(
    args: argparse.Namespace, p: Obj, effective: Obj, planned: list[Any], check: Guard
) -> Obj:
    """Run the one policy-selected refresh outside the host writer lease."""
    stage = p["refresh"]
    required = {
        "plugin",
        "provider",
        "binding",
        "target",
        "dataset",
        "start",
        "end",
        "lookback_days",
    }
    if not isinstance(stage, dict) or set(stage) != required:
        raise ValueError("invalid refresh policy")
    if any(
        not isinstance(stage[k], str) or not stage[k]
        for k in required - {"binding", "lookback_days"}
    ):
        raise ValueError("invalid refresh policy")
    if (
        not isinstance(stage["binding"], dict)
        or type(stage["lookback_days"]) is not int
        or not 1 <= stage["lookback_days"] <= 31
    ):
        raise ValueError("invalid refresh policy")
    selected = [row for row in planned if row[0]["id"] == stage["dataset"]]
    if len(selected) != 1:
        raise ValueError("refresh dataset unavailable")
    ds, _, _, _, win = selected[0]
    if stage["provider"] not in ds["providers"].values():
        raise ValueError("refresh provider unavailable")
    start = date.fromisoformat(stage["start"])
    end = date.fromisoformat(stage["end"])
    last = datetime.now(ZoneInfo(ds["timezone"])).date() - timedelta(days=1)
    end = min(end, date.fromisoformat(win["end"]), last)
    start = max(
        start, date.fromisoformat(win["start"]), end - timedelta(days=stage["lookback_days"] - 1)
    )
    if start > end:
        raise ValueError("empty refresh window")
    ep = market_cli.entry(stage["plugin"], p["plugins"][stage["plugin"]])
    if ep is None:
        raise ValueError("refresh plugin unavailable")
    target = p["targets"][stage["target"]]
    parents = _controls(p)

    def revalidate() -> None:
        check()
        if not isolation(p) or parents != _controls(p) or _controls_pending(p):
            raise RuntimeError("stopped or stale refresh")

    revalidate()
    factory: Any = _load_entry_point(ep)
    driver = factory(stage["binding"], target)
    revalidate()
    result = driver.run(
        config=Path(args.effective_path),
        dataset=ds["id"],
        start=start.isoformat(),
        end=end.isoformat(),
        max_requests=args.max_requests,
        read=False,
        check=revalidate,
    )
    revalidate()
    if (
        not isinstance(result, dict)
        or type(result.get("requests")) is not int
        or result["requests"] < 0
    ):
        raise ValueError("invalid refresh result")
    if args.max_requests is not None and result["requests"] > args.max_requests:
        raise ValueError("refresh request limit exceeded")
    # A refresh is a complete stage, never an implicit authorization for another provider.
    return {
        "read_only": False,
        "requests": result["requests"],
        "refresh": result,
        "datasets": [],
        "complete": False,
        "exit": 2,
    }


def run(args: argparse.Namespace, p: Obj, entry: Obj, effective: Obj, check: Guard) -> Obj:
    read = args.command != "pull" or args.preview or args.offline or args.discover
    progress = not args.json and effective["progress"]
    if not read and "refresh" in p and (args.mode not in ("all", "update") or args.source != "all"):
        raise ValueError("refresh policy requires all sources")
    totals = {"requests": 0, "left": args.max_requests if args.max_requests is not None else -1}
    if args.max_requests is not None and args.max_requests < 0:
        raise ValueError("negative request limit")
    root = Path(p["state"])
    planned = []
    transient = args.source != "all" or args.start is not None or args.end is not None
    for ds in effective["datasets"]:
        identity = {**entry, "id": ds["id"]}
        path = root / ("target-" + _digest(identity) + ".json")
        previous = json.loads(path.read_bytes()) if path.exists() else None
        bound = bindings(p, ds)
        scoped = dict(
            ds,
            entry=entry["origin"],
            location=entry["location"],
            generation=entry["generation"],
            target_domain={
                r: [b["target"], ds["providers"][r], b["fields"]] for r, b in bound.items()
            },
        )
        today = datetime.now(ZoneInfo(ds["timezone"])).date()
        win = pull_plan.window(
            scoped,
            today,
            effective["end"],
            args.start,
            args.end,
            None if transient else previous,
            args.mode == "update",
        )
        if (
            win["end"] > today.isoformat()
            or (effective["end"] != "latest" and win["end"] > effective["end"])
            or (ds["start"] and win["start"] < ds["start"])
        ):
            raise ValueError("window exceeds profile")
        planned.append((ds, path, previous, bound, win))
    items = []

    def admit() -> None:
        check()
        for _, path, previous, _, _ in planned:
            if (json.loads(path.read_bytes()) if path.exists() else None) != previous:
                raise ValueError("target generation changed")

    if not read and "refresh" in p:
        return _refresh_stage(args, p, effective, planned, admit)

    with nullcontext(check) if read else exclusive(p, check, switching=False) as revalidate:
        admit()
        for ds, path, previous, bound, win in planned:
            saved = (previous or {}).get("pins", {}).copy() if win["pending"] else {}
            guards: list[Guard] = []
            roles: Obj = {}
            item: Obj = {"id": ds["id"], "window": win, "roles": roles, "complete": False}
            items.append(item)
            if not read and not transient:
                revalidate()
                _save(path, dict(win, pending=True, pins=saved))

            def checkpoint(path: Path = path, win: Obj = win, saved: Obj = saved) -> None:
                if not transient:
                    revalidate()
                    _save(path, dict(win, pending=True, pins=saved))

            for role in _ordered(bound):
                if not read:
                    for guard in guards:
                        guard()
                b = bound[role]
                res: Obj = {"satisfied": False, "requests": 0, "source": ds["sources"][role]}
                roles[role] = res
                if not all(
                    roles[k]["satisfied"]
                    or (
                        role == "daily"
                        and b.get("allow_observed_inputs") is True
                        and roles[k].get("observed_input") is True
                    )
                    for k in b["depends"]
                ):
                    res["blocked"] = "dependency"
                    continue
                deps = {k: roles[k]["revision"] for k in b["depends"]}
                try:
                    _role(
                        p,
                        ds,
                        win,
                        role,
                        b,
                        deps,
                        read,
                        revalidate,
                        res,
                        totals,
                        progress,
                        guards,
                        saved.get(role),
                        checkpoint,
                    )
                    if not read and not transient and "pins" in res:
                        revalidate()
                        for valid in guards:
                            valid()
                        saved[role] = res["pins"]
                        _save(path, dict(win, pending=True, pins=saved))
                except Exception:  # noqa: BLE001
                    res["error"] = "evidence, execution or readback failure"
                    item["error"] = True
                    break
            revalidate()
            for verify_parent in guards:
                verify_parent()
            item["complete"] = (
                not read and not item.get("error") and all(x["satisfied"] for x in roles.values())
            )
            observed_done = (
                ds["asset"] == "etf"
                and ds["purpose"] == "research"
                and bound.get("daily", {}).get("allow_observed_inputs") is True
                and all(
                    value["satisfied"]
                    or (
                        role == "daily"
                        and not value.get("blocked")
                        and "remaining" in value
                        and value["remaining"] == value["receipt_gaps"]
                    )
                    or (role in {"catalog", "calendar"} and value.get("observed_input") is True)
                    for role, value in roles.items()
                )
            )
            if not read and not transient and not item.get("error") and not _controls_pending(p):
                _save(
                    path,
                    dict(
                        win,
                        pending=not (item["complete"] or observed_done),
                        pins=saved,
                    ),
                )
    code = (
        1
        if any(i.get("error") for i in items)
        else 0
        if read or all(i["complete"] for i in items)
        else 2
    )
    return {
        "read_only": read,
        "isolation_verified": isolation(p),
        "requests": totals["requests"],
        "datasets": items,
        "complete": not read and code == 0,
        "plan_digest": _digest(items),
        "exit": code,
    }


def validate_activation(policy: Obj, profile: Obj) -> None:
    for ds in profile["datasets"]:
        info = explain(policy, ds)
        for role, b in bindings(policy, ds).items():
            win = {
                "start": ds["start"] or b["start"],
                "end": b["end"] if profile["end"] == "latest" else profile["end"],
            }
            if (
                not info[role]["installed"]
                or not _permitted(ds, b, win)
                or win["start"] > win["end"]
            ):
                raise ValueError("unavailable binding")
