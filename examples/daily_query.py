"""Read exact contract-day rows from a prepared batch cache using a trusted module."""

import argparse
import json
from contextlib import closing
from datetime import date
from importlib import import_module
from pathlib import Path
from tempfile import TemporaryDirectory

from joseph_dal import CoverageCell, DalHostError, discover_batch_providers, select_preflight
from joseph_dal.preflight import GapError
from joseph_dal.streaming import open_stream

CAPABILITY = "contract-day"
FIELDS = (
    "day",
    "product",
    "symbol",
    "open",
    "high",
    "low",
    "close",
    "settle",
    "volume",
    "open_interest",
    "timestamp",
    "known_at",
    "observed_at",
    "availability",
    "missing",
)


def lookup(args):
    registrations = discover_batch_providers([import_module(args.module)], controlled=True)
    eligible = {
        name: {"schema": declaration.schema_version, "source": declaration.source}
        for name, reg in registrations.items()
        if reg.transports == ("file",)
        and getattr(reg.provider, "published_only", False) is True
        and not getattr(reg.provider, "requires_expected_record", False)
        and (declaration := reg.capabilities.get(CAPABILITY)) is not None
    }
    if args.list:
        return {"status": "listed", "providers": eligible}
    if args.provider not in eligible:
        return {
            "status": "unsupported",
            "next_step": "Use --list to choose a published-only file provider.",
        }

    demand = {CoverageCell(CAPABILITY, day, args.product) for day in args.days}
    with TemporaryDirectory() as work:
        try:
            _, result = select_preflight(
                demand,
                [args.provider],
                registrations,
                work_dir=Path(work),
                cache_dir=args.cache_dir,
                persist_manifest=False,
            )
        except GapError as error:
            return gap([cell.day.isoformat() for cell in error.gaps], "product")

        # A product cell does not prove that this particular contract is present.
        rows = {}
        for scoped in result.revisions:
            days = {cell.day.isoformat() for cell in scoped.scope}
            with closing(open_stream([scoped], CAPABILITY)) as stream:
                while stream.peek() is not None:
                    row = stream.next()
                    if row["symbol"] != args.symbol:
                        continue
                    day = row["day"]
                    if row["product"] != args.product or day not in days:
                        raise ValueError("event outside declared scope")
                    if day in rows:
                        return conflict()
                    rows[day] = {key: row[key] for key in FIELDS if key in row}

        missing = {day.isoformat() for day in args.days} - rows.keys()
        if missing:
            return gap(missing, "contract")
        return {
            "status": "complete",
            "cache": "hit",
            "covered_days": sorted(rows),
            "receipts": [entry["record"] for entry in result.manifest["revisions"]],
            "rows": [rows[day] for day in sorted(rows)],
        }


def gap(days, level):
    next_step = "Publish verified revisions for the requested product and missing days, then retry."
    if level == "contract":
        next_step = (
            "Check the exact symbol emitted by the provider and retry. "
            "It may use an exchange prefix (EX.PRODUCT1) instead of a source suffix (PRODUCT1.EX). "
            "Publish verified inputs only if the requested contract is still missing."
        )
    return {
        "status": "gap",
        "cache": "incomplete",
        "coverage_level": level,
        "missing_days": sorted(days),
        "next_step": next_step,
    }


def conflict():
    return {
        "status": "conflict",
        "next_step": "Resolve overlapping revisions or duplicate rows in a separate verified cache, then retry.",
    }


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--module", required=True, help="Trusted installed batch plugin module")
    parser.add_argument("--list", action="store_true", help="List eligible contract-day providers")
    parser.add_argument("--provider")
    parser.add_argument("--product")
    parser.add_argument("--symbol", help="Exact symbol emitted by the provider")
    parser.add_argument(
        "--days", nargs="+", type=date.fromisoformat, help="Trading dates YYYY-MM-DD"
    )
    parser.add_argument("--cache-dir", type=Path)
    args = parser.parse_args()
    if not args.list and not all(
        (args.provider, args.product, args.symbol, args.days, args.cache_dir)
    ):
        parser.error("supply --list or --provider, --product, --symbol, --days and --cache-dir")
    context = {"capability": CAPABILITY}
    if not args.list:
        context.update(
            provider=args.provider,
            product=args.product,
            symbol=args.symbol,
            days=sorted({d.isoformat() for d in args.days}),
        )
    try:
        result = lookup(args)
        output = json.dumps(context | result, allow_nan=False)
    except (DalHostError, ImportError, KeyError, OSError, TypeError, ValueError) as exc:
        if isinstance(exc, ValueError) and str(exc).startswith("cache overlap conflict"):
            result = conflict()
        else:
            result = {
                "status": "error",
                "next_step": "Check the trusted module, row format and verified cache.",
            }
        output = json.dumps(context | result)
    print(output)
    return 0 if result["status"] in ("listed", "complete") else 1


if __name__ == "__main__":
    raise SystemExit(main())
