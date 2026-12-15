"""Inspect installed daily batch providers and query verified local contract rows."""

from __future__ import annotations

import argparse
import json
from contextlib import closing
from datetime import date
from importlib import import_module
from pathlib import Path
from tempfile import TemporaryDirectory
from typing import Any

from joseph_dal.batch import (
    BatchProviderRegistration,
    discover_batch_providers,
    resolve_cache_root,
    select_preflight,
)
from joseph_dal.coverage import CoverageCell
from joseph_dal.exceptions import ProviderDiscoveryError
from joseph_dal.host import _entry_points, _load_entry_point
from joseph_dal.preflight import GapError
from joseph_dal.protocols import PROVIDER_ENTRY_POINT_GROUP
from joseph_dal.streaming import Stream, open_stream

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


def add_arguments(parser: argparse.ArgumentParser) -> None:
    mode = parser.add_mutually_exclusive_group()
    mode.add_argument(
        "--list", action="store_true", help="List installed daily providers and projected fields"
    )
    mode.add_argument(
        "--preflight", action="store_true", help="Check exact coverage without returning rows"
    )
    parser.add_argument("--capability", default=CAPABILITY, help="Daily capability (contract-day)")
    parser.add_argument("--provider", help="Installed file provider ID from --list")
    parser.add_argument("--product", help="Product code, e.g. PRODUCT for EX.PRODUCT1")
    parser.add_argument("--symbol", help="Exact symbol emitted by the provider, e.g. EX.PRODUCT1")
    parser.add_argument(
        "--days", nargs="+", type=date.fromisoformat, help="Trading dates YYYY-MM-DD"
    )
    parser.add_argument(
        "--cache-dir", type=Path, help="Override the batch cache root shown by --list"
    )


def _registrations(args: argparse.Namespace) -> dict[str, BatchProviderRegistration]:
    # The checkout example also supports an explicitly selected local module.
    if getattr(args, "module", None):
        return discover_batch_providers([import_module(args.module)], controlled=True)
    entries = {}
    for ep in _entry_points(PROVIDER_ENTRY_POINT_GROUP):
        if not args.list and ep.name != args.provider:
            continue
        if ep.name in entries:
            raise ProviderDiscoveryError("duplicate installed provider")
        entries[ep.name] = ep
    modules = sorted({ep.module for ep in entries.values()})
    registrations = discover_batch_providers([import_module(m) for m in modules], controlled=True)
    selected = {}
    for name, ep in entries.items():
        reg = registrations.get(name)
        if reg is None:
            continue
        if reg.provider is not _load_entry_point(ep):
            raise ProviderDiscoveryError("entry point differs from batch registration")
        selected[name] = reg
    return selected


def _day(cell: CoverageCell) -> str:
    if cell.day is None:
        raise ValueError("contract-day coverage needs a day")
    return cell.day.isoformat()


def _lookup(args: argparse.Namespace, cache: Path) -> dict[str, Any]:
    registrations = _registrations(args)
    eligible = {
        name: {"schema": declaration.schema_version, "source": declaration.source}
        for name, reg in registrations.items()
        if reg.transports == ("file",)
        and getattr(reg.provider, "published_only", False) is True
        and not getattr(reg.provider, "requires_expected_record", False)
        and (declaration := reg.capabilities.get(CAPABILITY)) is not None
    }
    if args.list:
        result: dict[str, Any] = {"status": "listed", "providers": eligible, "fields": FIELDS}
        result["installed_capabilities"] = {
            name: sorted(reg.capabilities) for name, reg in sorted(registrations.items())
        }
        if not eligible:
            result["next_step"] = "Install a trusted published-only contract-day file provider."
        return result
    if args.provider not in eligible:
        return {
            "status": "unsupported",
            "next_step": "Use --list to choose a published-only file provider.",
        }

    demand = {CoverageCell(CAPABILITY, day, args.product) for day in args.days}
    with TemporaryDirectory() as work:
        try:
            _, selection = select_preflight(
                demand,
                [args.provider],
                registrations,
                work_dir=Path(work),
                cache_dir=cache,
                allow_partial=True,
                persist_manifest=False,
            )
        except GapError as exc:
            return _gap({_day(cell) for cell in exc.gaps}, set(), {})

        rows: dict[str, dict[str, Any]] = {}
        for scoped in selection.revisions:
            days = {_day(cell) for cell in scoped.scope}
            events: Stream[Any, dict[str, Any]] = open_stream([scoped], CAPABILITY)
            with closing(events) as stream:
                while stream.peek() is not None:
                    row = stream.next()
                    if row["symbol"] != args.symbol:
                        continue
                    day = row["day"]
                    if row["product"] != args.product or day not in days:
                        raise ValueError("event outside declared scope")
                    if day in rows:
                        return _conflict()
                    rows[day] = {key: row[key] for key in FIELDS if key in row}

        product_gaps = {_day(cell) for cell in selection.gaps}
        contract_gaps = {day.isoformat() for day in args.days} - rows.keys() - product_gaps
        result = {
            "covered_days": sorted(rows),
            "receipts": [entry["record"] for entry in selection.manifest["revisions"]],
        }
        if product_gaps or contract_gaps:
            return _gap(product_gaps, contract_gaps, result)
        result.update(status="complete", cache="hit")
        if not args.preflight:
            result["rows"] = [rows[day] for day in sorted(rows)]
        return result


def _gap(product: set[str], contract: set[str], evidence: dict[str, Any]) -> dict[str, Any]:
    advice = []
    if contract:
        advice.append(
            "Check the exact symbol emitted by the provider (EX.PRODUCT1 rather than PRODUCT1.EX)."
        )
    advice.append("Publish verified revisions only for confirmed missing inputs, then retry.")
    return {
        "covered_days": [],
        "receipts": [],
        **evidence,
        "status": "gap",
        "cache": "incomplete",
        "coverage_level": "mixed" if product and contract else "product" if product else "contract",
        "missing_days": sorted(product | contract),
        "product_missing_days": sorted(product),
        "contract_missing_days": sorted(contract),
        "next_step": " ".join(advice),
    }


def _conflict() -> dict[str, Any]:
    return {
        "status": "conflict",
        "next_step": "Resolve overlapping revisions or duplicate rows in a separate verified cache, then retry.",
    }


def run(args: argparse.Namespace) -> int:
    context: dict[str, Any] = {"capability": args.capability}
    if not args.list:
        context.update(
            provider=args.provider,
            product=args.product,
            symbol=args.symbol,
            days=sorted({d.isoformat() for d in args.days or ()}),
            point_in_time="unverified",
        )
    try:
        cache = resolve_cache_root(args.cache_dir)
        context["cache_dir"] = str(cache)
        if args.capability != CAPABILITY:
            result = {
                "status": "unsupported",
                "next_step": f"Use --capability {CAPABILITY} or --list.",
            }
        elif not args.list and not all((args.provider, args.product, args.symbol, args.days)):
            result = {
                "status": "error",
                "next_step": "Supply --list or --provider, --product, --symbol and --days.",
            }
        else:
            result = _lookup(args, cache)
        output = json.dumps(context | result, allow_nan=False)
    except Exception as exc:  # noqa: BLE001
        # Provider failures can include private configuration. Do not echo them.
        if isinstance(exc, ValueError) and str(exc).startswith("cache overlap conflict"):
            result = _conflict()
        else:
            result = {
                "status": "error",
                "next_step": "Check installed plugin declarations, row format and verified cache.",
            }
        output = json.dumps(context | result)
    print(output)
    return 0 if result["status"] in ("listed", "complete") else 1
