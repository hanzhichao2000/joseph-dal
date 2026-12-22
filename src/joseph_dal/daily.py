"""Inspect installed daily batch providers and query verified local contract rows."""

from __future__ import annotations

import argparse
import json
from contextlib import closing
from datetime import UTC, date, datetime, timedelta
from difflib import get_close_matches
from importlib import import_module
from pathlib import Path
from tempfile import TemporaryDirectory
from typing import Any

from joseph_api import resolve_auth
from joseph_api.env import Registry

from joseph_dal.batch import (
    BatchProviderRegistration,
    discover_batch_providers,
    resolve_cache_root,
    select_preflight,
)
from joseph_dal.capability_ids import MINUTE_CAPABILITY_IDS
from joseph_dal.coverage import CoverageCell
from joseph_dal.exceptions import ProviderDiscoveryError
from joseph_dal.host import _entry_points, _load_entry_point, _refuse_mixed_provider
from joseph_dal.preflight import GapError
from joseph_dal.protocols import PROVIDER_ENTRY_POINT_GROUP, AuthDeclaring
from joseph_dal.row_provider import RowProviderFactory, RowProviderSpec
from joseph_dal.schemas import default_registry
from joseph_dal.streaming import Stream, open_stream

CAPABILITY = "future-bar"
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
    parser.add_argument("--capability", default=CAPABILITY, help="Daily capability (future-bar)")
    parser.add_argument("--provider", help="Installed file provider ID from --list")
    parser.add_argument("--require-field", action="append", default=[])
    parser.add_argument("--provider-priority", action="append", default=[])

    parser.add_argument("--product", help="Product code, e.g. PRODUCT for EX.PRODUCT1")
    parser.add_argument("--symbol", help="Exact symbol emitted by the provider, e.g. EX.PRODUCT1")
    parser.add_argument(
        "--days", nargs="+", type=date.fromisoformat, help="Trading dates YYYY-MM-DD"
    )
    parser.add_argument(
        "--cache-dir", type=Path, help="Override the batch cache root shown by --list"
    )


def add_bars_arguments(parser: argparse.ArgumentParser) -> None:
    parser.add_argument("--capability", required=True)
    parser.add_argument("--provider", required=True)
    parser.add_argument("--product", help="Product code for futures bars")
    parser.add_argument("--symbol", required=True)
    parser.add_argument("--interval", required=True, type=int, help="Bar interval in minutes")
    parser.add_argument("--start", required=True, type=datetime.fromisoformat)
    parser.add_argument("--end", required=True, type=datetime.fromisoformat)
    parser.add_argument("--require-field", action="append", default=[])
    parser.add_argument("--cache-dir", type=Path)
    parser.set_defaults(list=False, preflight=False, bars=True)


def _registrations(
    args: argparse.Namespace, row_capabilities: dict[str, str] | None = None
) -> dict[str, BatchProviderRegistration]:
    # The checkout example also supports an explicitly selected local module.
    if getattr(args, "module", None):
        return discover_batch_providers([import_module(args.module)], controlled=True)
    entries = {}
    for ep in _entry_points(PROVIDER_ENTRY_POINT_GROUP):
        if not args.list and args.provider and ep.name != args.provider:
            continue
        if ep.name in entries:
            raise ProviderDiscoveryError("duplicate installed provider")
        entries[ep.name] = ep
    modules = sorted({ep.module for ep in entries.values()})
    loaded = {name: _load_entry_point(ep) for name, ep in entries.items()}
    full = set(loaded)
    for name, obj in loaded.items():
        _refuse_mixed_provider(name, obj)
        if isinstance(obj, (RowProviderFactory, RowProviderSpec)):
            if (
                obj.provider_id != name
                or vars(import_module(entries[name].module)).get("DAL_PROVIDERS", {}).get(name)
                is not obj
            ):
                raise ProviderDiscoveryError("entry point differs from batch registration")
            full.remove(name)
            if row_capabilities is not None:
                row_capabilities[name] = obj.capability_id
    registrations = discover_batch_providers(
        [import_module(m) for m in modules], controlled=True, provider_ids=full
    )
    selected = {}
    for name, ep in entries.items():
        reg = registrations.get(name)
        if reg is None:
            continue
        if reg.provider is not loaded[name]:
            raise ProviderDiscoveryError("entry point differs from batch registration")
        selected[name] = reg
    return selected


def _day(cell: CoverageCell) -> str:
    if cell.day is None:
        raise ValueError("future-bar coverage needs a day")
    return cell.day.isoformat()


def _auth_ready(provider: Any) -> bool:
    try:
        if not isinstance(provider, AuthDeclaring):
            return False
        declaration = provider.auth
        registry = Registry()
        registry.reserve(declaration.provider, declaration.prefix)
        registry.finalize()
        resolve_auth(declaration, registry=registry)
        return True
    except Exception:  # noqa: BLE001
        return False


def _lookup(
    args: argparse.Namespace,
    cache: Path,
    registrations: dict[str, BatchProviderRegistration] | None = None,
) -> dict[str, Any]:
    row_capabilities: dict[str, str] = {}
    if registrations is None:
        registrations = _registrations(args, row_capabilities)
    readable = {
        name
        for name, reg in registrations.items()
        if reg.transports == ("file",)
        and getattr(reg.provider, "published_only", False) is True
        and not getattr(reg.provider, "requires_expected_record", False)
    }
    eligible = {
        name: {"schema": declaration.schema_version, "source": declaration.source}
        for name, reg in registrations.items()
        if name in readable and (declaration := reg.capabilities.get(args.capability)) is not None
    }
    if args.list:
        result: dict[str, Any] = {"status": "listed", "providers": eligible, "fields": FIELDS}
        result["installed_capabilities"] = {
            name: sorted(reg.capabilities) for name, reg in sorted(registrations.items())
        }
        commands = {
            CAPABILITY: "daily",
            **{capability: "bars" for capability in sorted(MINUTE_CAPABILITY_IDS)},
        }
        result["symbol_example"] = "X.A1"
        result["capability_details"] = {
            name: {
                cap: {
                    "schema": declaration.schema_version,
                    "query": commands.get(cap) if name in readable else None,
                }
                for cap, declaration in sorted(reg.capabilities.items())
            }
            for name, reg in sorted(registrations.items())
        }
        for name, cap in sorted(row_capabilities.items()):
            result["installed_capabilities"][name] = [cap]
            result["capability_details"][name] = {
                cap: {
                    "schema": default_registry().for_capability(cap).schema_version,
                    "query": None,
                }
            }
        if not eligible:
            result["next_step"] = "Install a trusted published-only future-bar file provider."
        return result
    if not args.provider and args.preflight:
        candidates = {}
        for name in sorted(eligible):
            candidate = argparse.Namespace(**vars(args))
            candidate.provider = name
            try:
                candidates[name] = _lookup(candidate, cache, registrations)
            except Exception:  # noqa: BLE001
                candidates[name] = {
                    "status": "error",
                    "next_step": "Check this provider's verified cache.",
                }
        priority = getattr(args, "provider_priority", ())
        recommendations = sorted(
            (name for name, result in candidates.items() if result["status"] == "complete"),
            key=lambda name: (
                priority.index(name) if name in priority else len(priority),
                not _auth_ready(registrations[name].provider),
                name,
            ),
        )
        return {
            "status": "complete" if recommendations else "gap",
            "recommendations": recommendations,
            "candidates": candidates,
        }
    if args.provider not in eligible:
        return {
            "status": "unsupported",
            "next_step": (
                "Run joseph-dal daily --list and check installed_capabilities for a "
                f"published-only file provider declaring {args.capability}."
            ),
        }

    demand = {
        CoverageCell(
            args.capability,
            day,
            args.symbol if args.capability == "spot-bar-minute" else args.product,
            getattr(args, "interval", None),
        )
        for day in args.days
    }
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
        bars = getattr(args, "bars", False)
        for scoped in selection.revisions:
            days = {_day(cell) for cell in scoped.scope}
            events: Stream[Any, dict[str, Any]] = open_stream([scoped], args.capability)
            with closing(events) as stream:
                while (event_time := stream.peek()) is not None:
                    row = dict(stream.next())
                    if args.capability == "spot-bar-minute":
                        symbol = row.get("symbol", row.get("instrument"))
                        if symbol != args.symbol:
                            raise ValueError("event outside declared symbol scope")
                    elif row["symbol"] != args.symbol:
                        continue
                    day = row["day"]
                    if type(day) is date:
                        day = day.isoformat()
                        row["day"] = day
                    product = row.get("product", row.get("subject") if bars else None)
                    if bars and row.get("subject", product) != product:
                        raise ValueError("ambiguous bar product")
                    if args.capability == "spot-bar-minute":
                        if row.get("instrument", args.symbol) != args.symbol:
                            raise ValueError("ambiguous bar instrument")
                        if args.product is not None and product != args.product:
                            raise ValueError("event outside declared product scope")
                    elif product != args.product:
                        raise ValueError("event outside declared scope")
                    if day not in days:
                        raise ValueError("event outside declared scope")
                    key = day
                    if bars:
                        raw_timestamp = row.get("timestamp", event_time)
                        timestamp = (
                            datetime.fromisoformat(raw_timestamp)
                            if isinstance(raw_timestamp, str)
                            else raw_timestamp
                        )
                        if not isinstance(timestamp, datetime) or timestamp.utcoffset() is None:
                            raise ValueError("bar timestamp needs timezone")
                        if not args.start <= timestamp <= args.end:
                            continue
                        row.setdefault("timestamp", timestamp.isoformat())
                        key = timestamp.astimezone(UTC).isoformat()
                    if key in rows:
                        if bars:
                            return _conflict() | {"rows_verification": "verified"}
                        return {
                            "status": "conflict",
                            "next_step": (
                                "Found multiple rows for the same symbol and day. "
                                "Use a unique daily series or inspect the timed events separately."
                            ),
                        }
                    rows[key] = dict(row)

        product_gaps = {_day(cell) for cell in selection.gaps}
        covered_days = {row["day"] for row in rows.values()}
        contract_gaps = (
            ({day.isoformat() for day in args.days} - product_gaps if not rows else set())
            if bars
            else {day.isoformat() for day in args.days} - rows.keys() - product_gaps
        )
        result = {
            "covered_days": sorted(covered_days),
            "receipts": [entry["record"] for entry in selection.manifest["revisions"]],
        }
        if bars:
            result["rows_verification"] = "verified" if rows else "absent"
        field_gaps = {
            day: sorted(
                field for field in getattr(args, "require_field", ()) if row.get(field) is None
            )
            for day, row in rows.items()
        }
        field_gaps = {day: fields for day, fields in field_gaps.items() if fields}
        if product_gaps or contract_gaps or field_gaps:
            result["field_gaps"] = field_gaps
            gap = _gap(product_gaps, contract_gaps, result)
            if bars and contract_gaps:
                gap["next_step"] = gap["next_step"].replace(
                    "Publish verified revisions",
                    "Check the bounded time interval. Publish verified revisions",
                )
            if field_gaps:
                missing_days = {rows[key]["day"] for key in field_gaps}
                gap["missing_days"] = sorted(set(gap["missing_days"]) | missing_days)
                gap["coverage_level"] = "mixed" if product_gaps or contract_gaps else "field"
            return gap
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


def _json_value(value: Any) -> str:
    if isinstance(value, (date, datetime)):
        return value.isoformat()
    raise TypeError("unsupported query value")


def run(args: argparse.Namespace) -> int:
    context: dict[str, Any] = {"capability": args.capability}
    bars = getattr(args, "bars", False)
    if bars:
        context.update(
            rows_verification="unknown", interval_completeness="unknown", point_in_time="unverified"
        )
        if (
            args.start.utcoffset() is None
            or args.end.utcoffset() is None
            or args.start.utcoffset() != args.end.utcoffset()
            or args.start > args.end
        ):
            print(
                json.dumps(
                    context
                    | {
                        "status": "error",
                        "next_step": "Supply ordered timezone-aware bounds with the same offset.",
                    }
                )
            )
            return 1
        first, last = args.start.date(), args.end.date()
        if last < first or (last - first).days > 366:
            print(
                json.dumps(
                    context
                    | {"status": "error", "next_step": "Supply bounds spanning at most 367 dates."}
                )
            )
            return 1
        args.days = [first + timedelta(days=i) for i in range((last - first).days + 1)]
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
        if bars:
            supported = " or ".join(sorted(MINUTE_CAPABILITY_IDS))
            supported_ok = args.capability in MINUTE_CAPABILITY_IDS
        else:
            supported = CAPABILITY
            supported_ok = args.capability == CAPABILITY
        if not supported_ok:
            rows: dict[str, str] = {}
            registrations = _registrations(
                argparse.Namespace(list=True, module=getattr(args, "module", None)), rows
            )
            installed = {name for reg in registrations.values() for name in reg.capabilities} | set(
                rows.values()
            )
            result: dict[str, Any] = {
                "status": "unsupported",
                "reason": "unsupported_capability",
                "next_step": (
                    f"Use --capability {supported} for this command. "
                    "Run joseph-dal daily --list and check installed_capabilities."
                ),
            }
            if args.capability not in installed:
                result["reason"] = "unregistered_capability"
                result["suggestions"] = get_close_matches(args.capability, sorted(installed), n=1)
        elif not args.list and (
            not all((args.symbol, args.days))
            or (args.capability != "spot-bar-minute" and not args.product)
            or (not args.provider and not args.preflight)
        ):
            result = {
                "status": "error",
                "next_step": "Supply --list or --provider, --product, --symbol and --days.",
            }
        else:
            result = _lookup(args, cache)
        output = json.dumps(context | result, allow_nan=False, default=_json_value)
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
