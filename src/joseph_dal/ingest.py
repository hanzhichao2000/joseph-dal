"""Publish row-provider observations through DAL's revision layout."""

from __future__ import annotations

import argparse
import json
from datetime import date
from hashlib import sha256
from importlib import import_module
from pathlib import Path
from tempfile import TemporaryDirectory

from joseph_dal.batch import (
    BatchProviderRegistration,
    _BatchSource,
    _validate_provider_id,
    cache_publication_hook,
    discover_batch_providers,
    resolve_cache_root,
)
from joseph_dal.capability_ids import CANONICAL_CAPABILITY_IDS
from joseph_dal.coverage import CoverageCell
from joseph_dal.host import _entry_points, _load_entry_point
from joseph_dal.preflight import SourceSpec, preflight
from joseph_dal.protocols import PROVIDER_ENTRY_POINT_GROUP
from joseph_dal.row_provider import RowProviderSpec
from joseph_dal.schemas import default_registry
from joseph_dal.verify import admit_receipt_file


def add_arguments(parser: argparse.ArgumentParser) -> None:
    parser.add_argument("--provider", required=True)
    parser.add_argument("--capability", required=True)
    parser.add_argument(
        "--cells",
        required=True,
        help='JSON array of {"day": "YYYY-MM-DD", "symbol": "...", "interval": 5}; interval is required for minute capabilities',
    )
    parser.add_argument("--cache", action="store_true")
    parser.add_argument("--source-data", type=Path, help="JSON source-data configuration")


def parse_cells(capability: str, text: str) -> frozenset[CoverageCell]:
    raw = json.loads(text)
    if not isinstance(raw, list) or not raw:
        raise ValueError("cells must be a nonempty JSON array")
    result = set()
    for item in raw:
        if not isinstance(item, dict) or set(item) not in (
            {"day", "symbol"},
            {"day", "symbol", "interval"},
        ):
            raise ValueError("each cell requires day and symbol")
        day, symbol = item["day"], item["symbol"]
        if not isinstance(day, str) or (symbol is not None and not isinstance(symbol, str)):
            raise ValueError("invalid cell day or symbol")
        parsed = date.fromisoformat(day)
        if parsed.isoformat() != day:
            raise ValueError("cell day must be a canonical ISO date")
        cell = CoverageCell(capability, parsed, symbol, item.get("interval"))
        if cell in result:
            raise ValueError("duplicate requested cell")
        result.add(cell)
    return frozenset(result)


def discover(
    name: str, *, provider_settings: dict[str, dict[str, object]] | None = None
) -> BatchProviderRegistration:
    _validate_provider_id(name)
    entries = [ep for ep in _entry_points(PROVIDER_ENTRY_POINT_GROUP) if ep.name == name]
    if len(entries) != 1:
        raise ValueError(f"expected one installed provider {name!r}")
    ep = entries[0]
    declared = _load_entry_point(ep)
    module = import_module(ep.module)
    registered = vars(module).get("DAL_PROVIDERS", {}).get(name)
    if registered is not declared:
        raise ValueError("entry point differs from provider registration")
    registrations = discover_batch_providers(
        [module],
        provider_ids={name},
        schemas=default_registry(),
        controlled=True,
        provider_settings=provider_settings,
    )
    registration = registrations[name]
    if not isinstance(getattr(registration.provider, "row_spec", None), RowProviderSpec):
        raise TypeError("ingest requires a row provider")
    return registration


def run(args: argparse.Namespace) -> int:
    replacement = CANONICAL_CAPABILITY_IDS.get(args.capability, args.capability)
    if replacement != args.capability:
        raise ValueError(f"retired capability {args.capability!r}; use {replacement!r}")
    cells = parse_cells(args.capability, args.cells)
    if args.source_data is None:
        registration = discover(args.provider)
    else:
        config = json.loads(args.source_data.read_text())
        if not isinstance(config, dict) or not isinstance(config.get("dal"), dict):
            raise ValueError("source data requires dal.providers mapping")
        settings = config["dal"].get("providers")
        if not isinstance(settings, dict) or any(
            not isinstance(k, str) or not isinstance(v, dict) for k, v in settings.items()
        ):
            raise ValueError("source data requires dal.providers mapping")
        if args.cache and settings.get(args.provider, {}).get("cache") is False:
            raise ValueError(f"--cache conflicts with dal.providers.{args.provider}.cache=false")
        registration = discover(args.provider, provider_settings=settings)
    if args.capability not in registration.capabilities:
        raise ValueError("provider does not serve capability")
    if not isinstance(getattr(registration.provider, "row_spec", None), RowProviderSpec):
        raise TypeError("ingest requires a row provider")
    if args.cache:
        cache = resolve_cache_root()
        target = cache / f"provider-{sha256(args.provider.encode('ascii')).hexdigest()}"
    else:
        target = Path("dal-revisions") / args.provider
    with TemporaryDirectory(prefix="dal-ingest-") as work:
        source = _BatchSource(
            registration,
            registration.capabilities[args.capability],
            "local_first",
            Path(work),
            target,
            on_gap="reject",
        )
        roots = tuple(source.acquire(cells))
        if len(roots) != 1:
            raise ValueError("ingest requires exactly one published revision")
        root = roots[0]
        record = admit_receipt_file(root, "receipt.json").record
        preflight(
            cells,
            SourceSpec(source, revisions=(root,)),
            expected_record=record,
            persist_manifest=False,
        )
        if args.cache:
            cache_publication_hook(registration, args.capability, cache)(root, record)
        print(
            json.dumps({"root": str(root), "record": json.loads(record.to_json())}, sort_keys=True)
        )
    return 0
