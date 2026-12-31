"""Bounded opt-in acquisition with per-request observation checkpoints."""

import sys
from collections import Counter

from joseph_dal.sync import _digest

from . import market_import, observations
from .market_local import _rows


class OnlinePull:
    def __init__(self, jobs, name, cap):
        self.jobs = {job[1][2]: job for job in jobs.jobs if job[-1]["profile"] == name}
        if not self.jobs:
            raise ValueError("No eligible online observation targets")
        self.factory = jobs.factory
        b, coord, _, _, info = next(iter(self.jobs.values()))
        auth = b["online"]
        rights = jobs.policy["sources"][b["source"]]
        self.inventory_only = rights.get("managed_online") is True and auth.get("grant") is None
        if (
            auth.get("enabled") is not True
            or (
                not self.inventory_only
                and rights.get("free_online") is not True
                and not (
                    rights.get("managed_online") is True
                    and auth.get("grant")
                    and rights.get("approved_grant") == _digest(auth["grant"])
                )
            )
            or auth["purpose"] != b["purpose"]
            or auth["source"] != b["source"]
            or auth["semantics"] != b["semantics"]
            or auth["target"] != str(coord[0])
            or b["input"] != b["target"]
            or not set(self.jobs) <= set(auth["exchanges"])
        ):
            raise ValueError("Online access outside installed scope")
        self.scope = (coord[0], info["start"], info["end"], sorted(self.jobs))
        self.profile = name
        self.prepare = self.factory(auth["preview"])
        self.send = self.factory(auth["execute"])
        self.plan = self.prepare(*self.scope)
        if self.inventory_only and (self.plan["requests"] or self.plan["physical_limit"]):
            raise ValueError("Unapproved vendor requests")
        self.parents = {}
        self.bounds = jobs.open_days
        self.cap = auth["max_requests"]
        if type(self.cap) is not int or not 1 <= self.cap <= 64:
            raise ValueError("Invalid installed request bound")
        if cap is not None:
            if not 1 <= cap <= self.cap:
                raise ValueError("Requested limit outside installed policy")
            self.cap = cap
        p = self.plan
        if p["physical_limit"] != len(p["requests"]):
            raise ValueError("Inconsistent physical budget")
        self.queue = [] if p.get("receipt_gaps") else p["requests"][: self.cap]
        self.by_symbol = {}
        for ex, (binding, coordinate, rows, plan, scope) in self.jobs.items():
            if (
                binding != b
                or coordinate[:2] != coord[:2]
                or (scope["start"], scope["end"]) != self.scope[1:3]
            ):
                raise ValueError("Inconsistent online binding")
            self.parents[ex] = plan["parent"]
            for symbol in p["symbols"]:
                if symbol.endswith(auth["suffix"][ex]):
                    self.by_symbol[symbol] = ex
            prior = observations.read(*coordinate)[1]
            sealed = {(r["symbol"], r["day"]) for r in rows}
            if any(
                (r["symbol"], r["day"]) not in sealed
                for r in prior
                if r["symbol"] in p["symbols"] and r["day"] in p["days"]
            ):
                raise ValueError("Missing receipts for existing observations")
        if sum(len(j[2]) for j in self.jobs.values()) != p.get("observed", 0):
            raise ValueError("Receipt inventory changed")
        for req, days in self.queue:
            (symbol,) = req["symbols"]
            ex = self.by_symbol[symbol]
            if (
                not days
                or req["source"] != b["source"]
                or days != sorted(set(days))
                or not self.scope[1]
                <= req["start"]
                == days[0]
                <= days[-1]
                == req["end"]
                <= self.scope[2]
                or not set(days) <= self.bounds[(name, ex)]
                or not set(days) <= set(p["days"])
            ):
                raise ValueError("Unexpected online request scope")

    def summary(self):
        p = self.plan
        return {
            **{
                k: p[k]
                for k in (
                    "candidate_count",
                    "unknown_listings",
                    "catalog_revision",
                    "access",
                    "eligible_observed",
                )
                if k in p
            },
            "profile": self.profile,
            "expected": p["expected"],
            "sealed": p.get("observed", 0),
            "needed": p["needed"],
            "planned": len(self.queue),
            "gaps": len(p.get("receipt_gaps", [])),
            "start": p["approved_start"],
            "end": p["approved_end"],
            "digest": _digest(p),
        }

    def execute(self, report, guard):
        if self.inventory_only and self.queue:
            raise ValueError("Unapproved vendor requests")
        results = {r["exchange"]: r for r in report["observations"] if r["profile"] == self.profile}
        self.parents = {ex: r["pin"] for ex, r in results.items()}

        def recheck():
            guard()
            for ex, (_, coord, *_) in self.jobs.items():
                if observations.read(*coord)[0] != self.parents[ex]:
                    raise ValueError("Lake parent changed during acquisition")

        completed = 0
        for i, (req, days) in enumerate(self.queue, 1):
            plan = self.prepare(*self.scope)
            if plan.get("catalog_revision") != self.plan.get("catalog_revision"):
                raise ValueError("Catalog changed during run")
            if plan.get("receipt_gaps") or not plan["requests"]:
                break
            if (
                plan["requests"][0] != [req, days]
                or plan["observed"] != self.plan["observed"] + completed
            ):
                raise ValueError("Source changed, run a fresh preview")
            (symbol,) = req["symbols"]
            ex = self.by_symbol[symbol]
            b, coord, *_ = self.jobs[ex]
            print(
                f"[{i}/{len(self.queue)}] {symbol} {days[0]} → {days[-1]} · {self.profile} · {len(days)} rows",
                file=sys.stderr,
                flush=True,
            )
            recheck()
            self.send(*self.scope, plan, recheck)
            rows = self._batch(b, ex, symbol, days)
            stage = market_import.inspect_rows(*coord, rows)
            if stage["parent"] != self.parents[ex] or stage["incoming"] != len(days):
                raise ValueError("Observation destination changed")

            def verify(b=b, ex=ex, symbol=symbol, days=days, rows=rows):
                recheck()
                if self._batch(b, ex, symbol, days) != rows:
                    raise ValueError("Receipt changed")

            saved = market_import.apply_rows(*coord, rows, stage, verify)
            if saved["verified"] != len(days) or saved["added"] != len(days):
                raise ValueError("Incomplete Lake checkpoint")
            self.parents[ex] = saved["pin"]
            recheck()
            completed += len(days)
            r = results[ex]
            r["pin"] = saved["pin"]
            for field in ("added", "available", "verified"):
                r[field] += len(days)
            r["months"] = dict(Counter(r["months"]) + Counter(d[:7] for d in days))
            report["requests"] += 1
            print(
                f"  sealed and read back {len(days)} | added online {completed}",
                file=sys.stderr,
                flush=True,
            )
        latest = self.prepare(*self.scope)
        recheck()
        verified = sum(r["verified"] for r in results.values())
        if latest.get("observed", 0) != verified:
            raise ValueError("Receipt inventory changed after checkpoint")
        report["operation"] = "online_observations"
        report["online"].update(
            gaps=len(latest.get("receipt_gaps", [])),
            added=completed,
            remaining=latest["needed"],
            verified=verified,
        )
        report["total_verified"] = report["local_verified"] + completed
        report["total_added"] = report["local_added"] + completed
        return report

    def _batch(self, b, ex, symbol, days):
        rows = [r for r in _rows(b, days[0], days[-1], ex, self.factory) if r["symbol"] == symbol]
        if sorted(r["day"] for r in rows) != days or any(r["amount"] is None for r in rows):
            raise ValueError("Incomplete sealed response")
        return rows
