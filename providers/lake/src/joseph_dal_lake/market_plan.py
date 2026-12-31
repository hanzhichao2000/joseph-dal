"""Local discovery. Directory observations cannot certify a historical denominator."""

from __future__ import annotations

from collections import Counter
from datetime import date, timedelta
from pathlib import Path

from joseph_dal import market_calendar, market_catalog
from joseph_dal.sync import _digest

from . import market_delivery, market_dependencies, observations


def _ranges(status):
    result = []
    for day, value in sorted(status.items()):
        if (
            result
            and value == result[-1]["state"]
            and date.fromisoformat(result[-1]["end"]) + timedelta(days=1) == date.fromisoformat(day)
        ):
            result[-1]["end"] = day
        else:
            result.append({"start": day, "end": day, "state": value})
    return result


def _history(demand, exchange, states, snapshot, as_of, details):
    """Only an authenticated adapter may supply independently verified daily sets."""
    if not snapshot.get("history"):
        return {
            "expected": None,
            "verified": None,
            "reason": "historical_catalog_unknown",
            "complete": False,
        }
    year = {}
    examples = []
    complete = True
    for day, state in states.items():
        if state == "closed":
            continue
        counts = year.setdefault(day[:4], Counter())
        if state != "open":
            counts[state + "_days"] += 1
            complete = False
            continue
        if not snapshot.get("history", {}).get(exchange, {}).get(day):
            counts["unknown_catalog_days"] += 1
            complete = False
            continue
        evidence = snapshot["history"][exchange][day]
        catalog = market_catalog.resolve(evidence["records"], day, demand["asset"], exchange, as_of)
        certified = market_catalog.completeness(
            catalog,
            evidence["proof"],
            day=day,
            asset=demand["asset"],
            exchange=exchange,
            as_of=as_of,
        )
        if not certified:
            counts["unknown_catalog_days"] += 1
            complete = False
            continue
        for member in catalog["members"]:
            counts["expected"] += 1
            status = "missing"
            fields = set(demand["fields"])
            for name in demand["sources"]:
                bar = evidence.get("verified_inventory", {}).get(name, {}).get(member["identity"])
                if not bar:
                    continue
                if (
                    bar["symbol"] != member["symbol"]
                    or bar["adjustment"] != demand["adjustment"]
                    or bar["frequency"] != demand["frequency"]
                    or bar["purpose"] != demand["purpose"]
                ):
                    continue
                if bar.get("invalidated") or bar.get("conflict"):
                    status = "conflict"
                    break
                if status == "verified":
                    continue
                if (
                    not bar.get("pin")
                    or bar.get("registered") is not True
                    or bar.get("readback") is not True
                ):
                    status = "unverified"
                    continue
                absent = fields - set(bar["verified_fields"])
                if absent:
                    status = "missing_fields"
                    continue
                if as_of and any(
                    market_calendar.publication(
                        bar.get("field_known_at", {}).get(f),
                        as_of,
                        clock=bar.get("clock", "unknown"),
                    )
                    != "available"
                    for f in fields
                ):
                    status = "unverified"
                    continue
                status = "verified"
            counts[status] += 1
            if status != "verified":
                complete = False
                if details and len(examples) < 100:
                    examples.append({"day": day, "identity": member["identity"], "state": status})
    unknown = any(any(k.endswith("_days") for k in c) for c in year.values())
    return {
        "expected": None if unknown else sum(c["expected"] for c in year.values()),
        "verified": sum(c["verified"] for c in year.values()),
        "years": year,
        "examples": examples,
        "complete": complete and bool(year),
    }


def _sample(policy, first, last):
    profile = policy.get("observation")
    if not profile:
        return None
    root = Path(profile["root"])
    dates = [day for day in profile["days"] if first <= day <= last]
    pool = set(profile["symbols"])
    verified = set()
    pins = {}
    for exchange in profile["exchanges"]:
        pin, rows = observations.read(root, profile["source"], exchange)
        if pin:
            path, _, leaf = observations._identity(root, profile["source"], exchange)
            lib = observations.LakeLibrary(path, create=False)
            rel = leaf.relative_to(path).as_posix()
            record = lib._check_record_path(rel, pin, must_exist=True)
            reg = observations._verify_registration_file(path, record)
            if reg.leaf != rel or reg.pin != pin or not observations._indexed(lib, reg):
                raise ValueError("sample registration mismatch")
        pins[exchange] = pin
        for row in rows:
            if row["symbol"] in pool and row["day"] in dates and row["amount"] is not None:
                verified.add((row["symbol"], row["day"]))
    return {
        "scope": "fixed observations only; personal noncommercial use; no redistribution or execution prices",
        "symbols": len(pool),
        "start": dates[0] if dates else None,
        "end": dates[-1] if dates else None,
        "adjustment": profile["adjustment"],
        "expected": len(pool) * len(dates),
        "verified": len(verified),
        "pins": pins,
        "missing_by_symbol": {s: sum((s, d) not in verified for d in dates) for s in sorted(pool)},
        "research_ready": False,
    }


class Driver:
    def plan_online(self, name, cap):
        from .market_online import OnlinePull

        self.acquisition = OnlinePull(self.archive_jobs, name, cap)
        return self.acquisition.summary()

    def verify_dependencies(self):
        if market_delivery.read(self.root) != self.head:
            raise ValueError("Dependency parent changed")
        for (plugin, root), snapshot in self.inputs.items():
            if self.loader(plugin)(Path(root))["revision"] != snapshot["revision"]:
                raise ValueError("Market facts changed")

    def preview(self, selected, policy, factory, cutoff, command, mode):
        root = Path(policy["dependency_root"])
        if not root.is_absolute() or root.resolve() != root:
            raise ValueError("Invalid dependency root")
        from .market_local import LocalPull

        self.archive_jobs = LocalPull(policy, factory)
        self.root = root
        self.parts = []
        self.head = market_delivery.read(root) if root.exists() else None
        prior_dates = {}
        if self.head and (command == "pull" or (command == "calendar" and mode == "update")):
            market_dependencies.read(root, self.head["pins"], dates=prior_dates)
        reports = []
        cache = {}
        self.inputs = cache
        self.loader = factory
        for query in selected:
            for ex in query["exchanges"]:
                first, last = query["start"], query["end"]
                item = {
                    "id": query["id"],
                    "asset": query["asset"],
                    "exchange": ex,
                    "start": first,
                    "end": last,
                    "sources": query["sources"],
                    "frequency": query["frequency"],
                    "fields": query["fields"],
                    "adjustment": query["adjustment"],
                }
                reports.append(item)
                bindings = [
                    b
                    for b in policy["bindings"]
                    if b["market"] == query["market"]
                    and b["asset"] == query["asset"]
                    and ex in b["exchanges"]
                    and b["timezone"] == query["timezone"]
                    and query["purpose"] in b["purposes"]
                ]
                if not bindings:
                    item.update(reason="unsupported_dependency", expected=None, complete=False)
                    continue
                item["dependency_plugins"] = [b["plugin"] for b in bindings]
                item["disabled_sources"] = [
                    s
                    for s in query["sources"]
                    if policy.get("sources", {}).get(s, {}).get("enabled") is not True
                ]
                facts = []
                for b in bindings:
                    key = b["plugin"], b["root"]
                    if key not in cache:
                        cache[key] = factory(b["plugin"])(Path(b["root"]))
                    facts.append(cache[key])
                item["revisions"] = [f["revision"] for f in facts]
                records = [
                    dict(
                        r,
                        market=query["market"],
                        exchange=ex,
                        product=query["asset"],
                        timezone=query["timezone"],
                        pin=f["revision"],
                        clock="observed",
                    )
                    for f in facts
                    for r in f["calendar"]
                    if first <= r["day"] <= last
                ]
                states = market_calendar.resolve(
                    records,
                    first,
                    last,
                    query["market"],
                    ex,
                    query["asset"],
                    query["timezone"],
                    cutoff,
                )
                for day, state in states.items():
                    if state in ("open", "closed") and prior_dates.get(
                        (ex, day), state == "open"
                    ) != (state == "open"):
                        states[day] = "conflict"
                if command == "pull" and not cutoff:
                    self.archive_jobs.add(query, ex, states)
                item["calendar"] = dict(Counter(states.values()))
                years = {}
                for day, state in states.items():
                    years.setdefault(day[:4], Counter())[state] += 1
                item["calendar_by_year"] = years
                item["calendar_gaps"] = _ranges(
                    {d: v for d, v in states.items() if v in ("unknown", "conflict")}
                )
                item["calendar_evidence"] = "local_observations_only"
                candidates = [
                    r
                    for f in facts
                    for r in f["candidates"]
                    if r["exchange"] == ex and r["asset"] == query["asset"]
                ]
                item["directory"] = {
                    "observed": len(candidates),
                    "missing_listing": sum(r["start"] is None for r in candidates),
                    "delist_dates": sum(r["end"] is not None for r in candidates),
                    "historical_complete": False,
                }
                if command == "universe" and not cutoff:
                    item["current_candidates"] = candidates
                if query["frequency"] != "1d":
                    item.update(expected=None, complete=False, reason="session_evidence_required")
                else:
                    item.update(
                        _history(
                            query,
                            ex,
                            states,
                            facts[0] if len(facts) == 1 else {},
                            cutoff,
                            command == "lake" and mode == "gaps",
                        )
                    )
                if (
                    command == "calendar"
                    and mode == "update"
                    and not cutoff
                    and len(facts) == 1
                    and bindings[0].get("allow_dependency_store") is True
                    and query["market"] == "CN"
                    and query["asset"] == "etf"
                    and records
                    and not item["calendar_gaps"]
                ):
                    days = [r for r in facts[0]["calendar"] if first <= r["day"] <= last]
                    for r in days:
                        if (
                            prior_dates.setdefault((ex, r["day"]), r["is_trading"])
                            != r["is_trading"]
                        ):
                            raise ValueError("conflicting update scopes")
                    self.parts.append((ex, facts[0]["revision"], days, candidates))
        ready = bool(reports) and len(self.parts) == len(reports)
        summary = {
            "scopes": reports,
            "ready": ready,
            "requests": 0,
            "research_ready": False,
            "complete": bool(reports) and all(i["complete"] for i in reports),
            "parent": self.head["digest"] if self.head else None,
            "dependency_digest": _digest(self.parts),
            "operation": "local_dependency_import" if ready else "read_only",
        }
        if self.archive_jobs.jobs:
            summary["observations"] = self.archive_jobs.preview()
            summary["operation"] = "local_observation_preview"
        if command == "lake" and any(r["asset"] == "etf" for r in selected) and not cutoff:
            summary["separate_fixed_sample"] = _sample(
                policy, min(r["start"] for r in selected), max(r["end"] for r in selected)
            )
        return summary

    def execute(self, report, recheck):
        if not report["ready"] or report["dependency_digest"] != _digest(self.parts):
            raise ValueError("No eligible dependency import")
        pins = dict(self.head["pins"]) if self.head else {}
        for part in self.parts:
            recheck()
            pins.update(market_dependencies.stage(self.root, *part, recheck=recheck))
        recheck()

        def verify():
            return market_dependencies.read(self.root, pins)

        receipt = market_delivery.commit(
            self.root,
            report["parent"],
            report["plan_digest"],
            pins,
            verify,
            recheck=recheck,
            reuse=True,
        )
        complete = all(not item["calendar_gaps"] for item in report["scopes"])
        return {
            "complete": complete,
            "requests": 0,
            "operation": "local_dependency_import",
            "market_complete": False,
            "delivery": receipt["digest"],
            "pins": pins,
            "scopes": report["scopes"],
        }
