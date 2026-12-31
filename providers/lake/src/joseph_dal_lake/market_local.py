"""Import explicitly selected local observation archives without making market claims."""

import sys
from collections import Counter
from pathlib import Path

from joseph_dal.sync import _digest

from . import market_import


def _rows(binding, start, end, exchange, factory):
    root = Path(binding["input"])
    if not root.is_absolute() or root.resolve(strict=True) != root:
        raise ValueError("Invalid local archive")
    rows = factory(binding["plugin"])(root, start, end, exchange)
    if (
        not isinstance(rows, list)
        or len(rows) > binding["max_rows"]
        or any(not start <= row["day"] <= end for row in rows)
    ):
        raise ValueError("Observation outside approved window or row bound")
    return rows


class LocalPull:
    def __init__(self, policy, factory):
        self.policy = policy
        self.factory = factory
        self.jobs = []
        self.targets = set()
        self.open_days = {}

    def add(self, query, exchange, states):
        for name in query.get("local_imports", []):
            b = self.policy["local_imports"][name]
            source = b["source"]
            rights = self.policy["sources"][source]
            if (
                rights.get("enabled") is not True
                or rights.get("transport") != "file"
                or rights.get("persist_local") is not True
                or b.get("enabled") is not True
                or b["asset"] != query["asset"]
                or b["market"] != query["market"]
                or b["demand"] != query["id"]
                or b["frequency"] != query["frequency"]
                or exchange not in b["exchanges"]
                or b["purpose"] != rights.get("purpose")
                or b["semantics"] != rights.get("semantics")
            ):
                raise ValueError("Unapproved local observation scope")
            target = Path(b["target"])
            if not target.is_absolute() or target.resolve() != target:
                raise ValueError("Invalid observation destination")
            coordinate = (target, b["leaf_source"], exchange)
            if coordinate in self.targets:
                raise ValueError("Duplicate observation target")
            self.targets.add(coordinate)
            self.open_days[name, exchange] = {d for d, state in states.items() if state == "open"}
            start, end = query["start"], query["end"]
            rows = _rows(b, start, end, exchange, self.factory)
            if any(states.get(r["day"]) != "open" for r in rows):
                raise ValueError("Calendar does not support local observation")
            plan = market_import.inspect_rows(*coordinate, rows)
            self.jobs.append(
                (
                    b,
                    coordinate,
                    rows,
                    plan,
                    {
                        "profile": name,
                        "source": source,
                        "exchange": exchange,
                        "purpose": b["purpose"],
                        "semantics": b["semantics"],
                        "start": start,
                        "end": end,
                        "parent": plan["parent"],
                        "digest": plan["digest"],
                        "available": len(rows),
                        "present": plan["present"],
                        "incoming": plan["incoming"],
                        "without_amount": sum(r["amount"] is None for r in rows),
                        "months": dict(Counter(r["day"][:7] for r in rows)),
                        "market_credit": False,
                    },
                )
            )

    def preview(self):
        return [job[-1].copy() for job in self.jobs]

    def execute(self, report, guard, quiet):
        if report["observations"] != self.preview():
            raise ValueError("Observation plan changed")
        results = []
        for i, (b, coordinate, rows, plan, info) in enumerate(self.jobs, 1):

            def recheck(b=b, info=info, rows=rows):
                guard()
                fresh = _rows(b, info["start"], info["end"], info["exchange"], self.factory)
                if _digest(fresh) != _digest(rows):
                    raise ValueError("Archive changed during import")

            if not quiet:
                print(
                    f"[{i}/{len(self.jobs)}] {info['profile']} {info['exchange']} | existing {info['present']} | new {info['incoming']}",
                    file=sys.stderr,
                    flush=True,
                )
            recheck()
            result = market_import.apply_rows(*coordinate, rows, plan, recheck)
            if (
                result["verified"] != len(rows)
                or result["added"] + result.get("recovered", 0) != plan["incoming"]
            ):
                raise ValueError("Observation readback incomplete")
            results.append({**info, **result})
        return {
            **report,
            "operation": "local_observations",
            "observations": results,
            "local_verified": sum(r["verified"] for r in results),
            "local_added": sum(r["added"] for r in results),
            "complete": False,
            "research_ready": False,
            "ready": False,
        }
