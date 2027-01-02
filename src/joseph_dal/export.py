"""Export a capability window into a durable lake root using the cache layout."""

from __future__ import annotations

import argparse
import copy
import json
from collections.abc import Iterable, Iterator, Mapping, Sequence
from contextlib import contextmanager
from datetime import date, timedelta
from importlib import import_module
from pathlib import Path
from tempfile import TemporaryDirectory
from types import ModuleType
from typing import Any

from joseph_dal._cache_store import protect_revision
from joseph_dal.batch import (
    BatchProviderRegistration,
    _location_root,
    _validate_provider_id,
    discover_batch_providers,
    resolve_cache_root,
    select_preflight,
)
from joseph_dal.cache_policy import resolve_cache_policy
from joseph_dal.capability_ids import CANONICAL_CAPABILITY_IDS, TRADING_CALENDAR
from joseph_dal.contract_binding import ContractBinding, contract_binding_scope
from joseph_dal.counters import CounterSink
from joseph_dal.coverage import CoverageCell
from joseph_dal.exceptions import DalHostError, ProviderDiscoveryError
from joseph_dal.futures_schema import validate_request
from joseph_dal.host import TransportKey, _entry_points, _load_entry_point, _transport_key
from joseph_dal.preflight import _cells, _persist
from joseph_dal.protocols import PROVIDER_ENTRY_POINT_GROUP
from joseph_dal.row_provider import Row
from joseph_dal.schemas import capability_descriptor, default_registry
from joseph_dal.streaming import _decode_scoped

EXPORT_MANIFEST_NAME = "export-manifest.json"


class ExportIncompleteError(DalHostError, ValueError):
    """Raised when replaying an export manifest that is not a complete run."""


@contextmanager
def _chunk_work_dir(work_dir: Path | None) -> Iterator[Path]:
    if work_dir is not None:
        work_dir.mkdir(parents=True, exist_ok=True)
    with TemporaryDirectory(
        prefix="dal-export-",
        dir=str(work_dir) if work_dir is not None else None,
    ) as tmp:
        yield Path(tmp)


def _iso_date(value: Any, label: str) -> date:
    if not isinstance(value, str):
        raise TypeError(f"{label} must be an ISO date string")
    parsed = date.fromisoformat(value)
    if parsed.isoformat() != value:
        raise ValueError(f"{label} must be a canonical ISO date")
    return parsed


def _civil_days(start: date, end: date) -> list[date]:
    return [start + timedelta(days=i) for i in range((end - start).days + 1)]


def _month_windows(start: date, end: date) -> Iterator[tuple[date, date]]:
    cursor = start
    while cursor <= end:
        if cursor.month == 12:
            last = date(cursor.year, 12, 31)
        else:
            last = date(cursor.year, cursor.month + 1, 1) - timedelta(days=1)
        chunk_end = min(end, last)
        yield cursor, chunk_end
        cursor = chunk_end + timedelta(days=1)


def _demand_from_json(rows: Iterable[Mapping[str, Any]]) -> frozenset[CoverageCell]:
    return frozenset(
        CoverageCell(
            row["capability_id"],
            date.fromisoformat(row["day"]) if row.get("day") else None,
            row.get("symbol"),
            row.get("interval"),
        )
        for row in rows
    )


def _protect_revisions(preflight_manifest: Mapping[str, Any], receipt_name: str) -> None:
    for entry in preflight_manifest.get("revisions", ()):
        protect_revision(Path(entry["root"]), receipt_name)


def _merge_chunk(manifest_path: Path, doc: dict[str, Any], chunk_entry: dict[str, Any]) -> None:
    key = (chunk_entry["window"]["start"], chunk_entry["window"]["end"])
    chunks = [
        c
        for c in doc.get("chunks", [])
        if isinstance(c, dict)
        and (c.get("window", {}).get("start"), c.get("window", {}).get("end")) != key
    ]
    chunks.append(chunk_entry)
    chunks.sort(key=lambda c: (c["window"]["start"], c["window"]["end"]))
    doc["chunks"] = chunks
    manifest_path.parent.mkdir(parents=True, exist_ok=True)
    _persist(manifest_path, doc)


def _validate_target(
    provider_id: str,
    capability: str,
    start: date,
    end: date,
    providers: Mapping[str, BatchProviderRegistration],
    provider_settings: Mapping[str, Mapping[str, Any]] | None,
    sources: Mapping[str, Sequence[str]] | None,
    symbols: Sequence[str] | None,
    interval: int | None,
    instrument_kind: str | None,
) -> tuple[Any, tuple[str, ...], list[str]]:
    canonical = CANONICAL_CAPABILITY_IDS.get(capability, capability)
    if canonical != capability:
        raise ValueError(f"retired capability {capability!r}; use {canonical!r}")
    if type(start) is not date or type(end) is not date or start > end:
        raise ValueError("export requires a valid start <= end date window")
    registration = providers.get(provider_id)
    if registration is None:
        raise DalHostError(f"provider {provider_id!r} is not registered for export")
    declaration = registration.capabilities.get(capability)
    if declaration is None:
        raise DalHostError(f"provider {provider_id!r} does not serve capability {capability!r}")
    validate_request(
        capability,
        instrument_kind=instrument_kind,
        version=declaration.schema_version,
    )
    descriptor = capability_descriptor(capability)
    shape = descriptor.demand_shape
    if shape.event_scoped:
        raise DalHostError(
            f"capability {capability!r} is event-scoped and cannot be window-exported"
        )
    if shape.snapshot or declaration.history_mode != "by_date":
        raise DalHostError(
            f"capability {capability!r} is snapshot or non-by-date and cannot be window-exported"
        )
    if descriptor.provider_flags.enabled("authority_receipt"):
        raise DalHostError(
            f"capability {capability!r} carries an authority receipt and cannot be window-exported"
        )
    if not shape.dated:
        raise DalHostError(f"capability {capability!r} is not dated and cannot be window-exported")
    policy = resolve_cache_policy(registration, provider_settings)
    if not policy.effective:
        raise DalHostError(
            f"provider {provider_id!r} resolves cache: false from {policy.source}; "
            "export requires published revisions"
        )
    symbol_tuple = tuple(symbols) if symbols is not None else ()
    if shape.symbol_scoped and not symbol_tuple:
        raise DalHostError(f"symbols are required for symbol-scoped capability {capability!r}")
    if not shape.symbol_scoped and symbol_tuple:
        raise DalHostError(f"day-only capability {capability!r} does not take symbols")
    if any(not isinstance(s, str) or not s.strip() for s in symbol_tuple):
        raise DalHostError(f"symbols for capability {capability!r} must be nonempty strings")
    if len(set(symbol_tuple)) != len(symbol_tuple):
        raise DalHostError(f"duplicate symbols for capability {capability!r}")
    if shape.interval_scoped:
        if type(interval) is not int or interval <= 0:
            raise DalHostError(f"positive interval is required for capability {capability!r}")
        row_spec = getattr(registration.provider, "row_spec", None)
        supported = (
            getattr(row_spec, "supported_intervals", ())
            if row_spec is not None
            else getattr(registration.provider, "supported_intervals", ())
        )
        if supported and interval not in supported:
            raise DalHostError(
                f"unsupported interval {interval} for capability {capability!r}; "
                f"supported intervals: {sorted(supported)}"
            )
    elif interval is not None:
        raise DalHostError(f"interval is not valid for capability {capability!r}")

    calendar_raw = (sources or {}).get(TRADING_CALENDAR)
    if (
        not isinstance(calendar_raw, (list, tuple))
        or not calendar_raw
        or any(not isinstance(name, str) or not name.strip() for name in calendar_raw)
        or len(set(calendar_raw)) != len(calendar_raw)
    ):
        raise DalHostError(
            "source-data configuration requires a trading-calendar source "
            "in dal.sources['trading-calendar']"
        )
    for name in calendar_raw:
        _validate_provider_id(name)
        cal_reg = providers.get(name)
        if cal_reg is None or TRADING_CALENDAR not in cal_reg.capabilities:
            raise DalHostError(
                f"configured trading-calendar source provider {name!r} is not registered "
                f"serving {TRADING_CALENDAR!r}"
            )
        cal_policy = resolve_cache_policy(cal_reg, provider_settings)
        if not cal_policy.effective:
            raise DalHostError(
                f"calendar provider {name!r} resolves cache: false from {cal_policy.source}; "
                "export requires published revisions"
            )
    return shape, symbol_tuple, list(calendar_raw)


def export_window(
    provider_id: str,
    capability: str,
    *,
    start: date,
    end: date,
    providers: Mapping[str, BatchProviderRegistration],
    provider_settings: Mapping[str, Mapping[str, Any]] | None = None,
    sources: Mapping[str, Sequence[str]] | None = None,
    symbols: Sequence[str] | None = None,
    interval: int | None = None,
    lake_dir: str | Path | None = None,
    work_dir: Path | None = None,
    instrument_kind: str | None = None,
    contract_binding: ContractBinding | None = None,
    research_request: Any | None = None,
    fixed_calendar: tuple[Path, ...] = (),
) -> dict[str, Any]:
    """Admit one provider's window into the lake in calendar-month chunks.

    V2 bar and catalog providers use the registry schemas; execution terms use ``execution-terms``.
    For providers requiring a contract roster, pass the admitted session binding.

    Every revision referenced by a successful chunk receives a durable protection marker
    honored by ``maintain_cache_root`` in any process. The merged manifest is written
    atomically to ``<default_location>/export-manifest.json``.
    """
    if lake_dir is not None and (
        not isinstance(lake_dir, (str, Path))
        or (isinstance(lake_dir, str) and not lake_dir.strip())
    ):
        raise DalHostError("lake_dir must be a path")
    research_cutoff = None
    if research_request is not None:
        from joseph_dal.admission import AdmissionRequest

        if (
            not isinstance(research_request, AdmissionRequest)
            or capability != "future-contract-catalog"
            or research_request.read_policy != "strict_local"
            or research_request.research_catalog_cutoff is None
            or tuple(research_request.sources.get(capability, ())) != (provider_id,)
            or research_request.providers.get(provider_id) != providers.get(provider_id)
            or contract_binding is not None
        ):
            raise ValueError("research export requires a fixed catalog admission request")
        research_cutoff = research_request.research_catalog_cutoff
    default_location = (
        Path(lake_dir).expanduser().resolve() if lake_dir is not None else resolve_cache_root()
    )
    shape, symbol_tuple, calendar_ids = _validate_target(
        provider_id,
        capability,
        start,
        end,
        providers,
        provider_settings,
        sources,
        symbols,
        interval,
        instrument_kind,
    )
    effective_location = _location_root(provider_id, provider_settings, default_location)
    if fixed_calendar and (
        research_request is not None or capability == TRADING_CALENDAR or len(calendar_ids) != 1
    ):
        raise ValueError("fixed calendar requires one ordinary calendar dependency")
    calendar_pins = fixed_calendar
    if research_request is not None and capability != TRADING_CALENDAR:
        from joseph_dal.admission import _path_sequence

        configured = research_request.sources.get(TRADING_CALENDAR, ())
        raw_pin = research_request.revisions.get(TRADING_CALENDAR)
        if (
            len(calendar_ids) != 1
            or tuple(configured) != tuple(calendar_ids)
            or raw_pin is None
            or research_request.providers.get(calendar_ids[0]) != providers.get(calendar_ids[0])
        ):
            raise ValueError("research export requires one explicitly pinned offline calendar")
        calendar_pins = _path_sequence(
            raw_pin,
            capability=TRADING_CALENDAR,
            label="revision",
            base_dir=research_request.base_dir,
        )
        if not calendar_pins:
            raise ValueError("research export requires one explicitly pinned offline calendar")
    manifest_path = default_location / EXPORT_MANIFEST_NAME
    doc_window = {"start": start.isoformat(), "end": end.isoformat()}
    doc_symbols = list(symbol_tuple) if shape.symbol_scoped else None
    doc_interval = interval if shape.interval_scoped else None
    if manifest_path.exists():
        existing = json.loads(manifest_path.read_text())
        if (
            not isinstance(existing, dict)
            or existing.get("provider") != provider_id
            or existing.get("capability") != capability
        ):
            raise DalHostError(
                f"{manifest_path} belongs to another provider or capability; "
                "use a separate lake root"
            )
        mismatches = [
            field
            for field, expected in (
                ("window", doc_window),
                ("symbols", doc_symbols),
                ("interval", doc_interval),
                ("effective_location", str(effective_location)),
                (
                    "research_catalog_cutoff",
                    research_cutoff.isoformat() if research_cutoff is not None else None,
                ),
            )
            if existing.get(field) != expected
        ]
        if mismatches:
            raise DalHostError(
                f"export manifest request mismatch ({', '.join(mismatches)}): "
                f"{manifest_path} already belongs to a different export request; "
                "use a separate lake root"
            )
    target_receipt = getattr(providers[provider_id].provider, "receipt_name", "receipt.json")
    doc: dict[str, Any] = {
        "version": 1,
        "status": "incomplete",
        "provider": provider_id,
        "capability": capability,
        "default_location": str(default_location),
        "lake_dir": str(default_location),
        "effective_location": str(effective_location),
        "window": doc_window,
        "symbols": doc_symbols,
        "interval": doc_interval,
        "calendar_admission": None,
        "expected_chunks": [],
        "chunks": [],
    }
    if research_cutoff is not None:
        doc["research_catalog_cutoff"] = research_cutoff.isoformat()
    manifest_path.parent.mkdir(parents=True, exist_ok=True)
    _persist(manifest_path, doc)

    calendar_record: dict[str, Any] | None = None
    trading_days: set[date] = set()
    if capability != TRADING_CALENDAR:
        calendar_demand = frozenset(
            CoverageCell(TRADING_CALENDAR, day, None) for day in _civil_days(start, end)
        )
        try:
            with _chunk_work_dir(work_dir) as cal_work:
                cal_pid, cal_result = select_preflight(
                    calendar_demand,
                    calendar_ids,
                    providers,
                    work_dir=cal_work,
                    cache_dir=None if calendar_pins else default_location,
                    revisions=calendar_pins,
                    read_policy="strict_local" if calendar_pins else "local_first",
                    provider_settings=provider_settings,
                    persist_manifest=False,
                    maintain=False,
                )
        except Exception as exc:
            doc["calendar_admission"] = {
                "provider_ids": list(calendar_ids),
                "status": "failure",
                "error": f"{type(exc).__name__}: {exc}" if str(exc) else type(exc).__name__,
                "demand": _cells(calendar_demand),
                "revisions": [],
                "source_counters": _failure_counters(exc),
            }
            doc["status"] = "incomplete"
            _persist(manifest_path, doc)
            raise
        cal_receipt = getattr(providers[cal_pid].provider, "receipt_name", "receipt.json")
        _protect_revisions(cal_result.manifest, cal_receipt)
        for item in cal_result.revisions:
            for cell, _, row in _decode_scoped(
                item.provider, item.revision, TRADING_CALENDAR, item.scope
            ):
                if (
                    cell in item.scope
                    and cell.day is not None
                    and start <= cell.day <= end
                    and row.get("is_trading") is True
                ):
                    trading_days.add(cell.day)
        calendar_record = {
            "provider_ids": list(calendar_ids),
            "source_counters": copy.deepcopy(cal_result.manifest["source_counters"]),
            "demand": copy.deepcopy(cal_result.manifest["demand"]),
            "revisions": copy.deepcopy(cal_result.manifest["revisions"]),
        }
    doc["calendar_admission"] = calendar_record

    expected: list[tuple[dict[str, str], frozenset[CoverageCell]]] = []
    for cs, ce in _month_windows(start, end):
        if capability == TRADING_CALENDAR:
            days = _civil_days(cs, ce)
        else:
            days = [day for day in _civil_days(cs, ce) if day in trading_days]
        cells = frozenset(
            CoverageCell(
                capability,
                day,
                sym,
                interval if shape.interval_scoped else None,
            )
            for day in days
            for sym in (symbol_tuple if shape.symbol_scoped else (None,))
        )
        if not cells:
            continue
        expected.append(({"start": cs.isoformat(), "end": ce.isoformat()}, cells))
    doc["expected_chunks"] = [window_info for window_info, _ in expected]
    _persist(manifest_path, doc)

    for window_info, cells in expected:
        try:
            with _chunk_work_dir(work_dir) as chunk_work:
                if research_request is None:
                    _, result = select_preflight(
                        cells,
                        [provider_id],
                        providers,
                        work_dir=chunk_work,
                        contract_binding=contract_binding,
                        cache_dir=default_location,
                        provider_settings=provider_settings,
                        persist_manifest=False,
                        maintain=False,
                    )
                else:
                    from dataclasses import replace

                    from joseph_dal.admission import admit_capabilities

                    if not cells <= frozenset(research_request.demands.get(capability, ())):
                        raise ValueError("research export scope exceeds admission demand")
                    request = replace(
                        research_request, demands={capability: cells}, work_dir=chunk_work
                    )
                    result = admit_capabilities(request).capability(capability).result
        except Exception as exc:
            failure_entry: dict[str, Any] = {
                "window": window_info,
                "status": "failure",
                "demand": _cells(cells),
                "cells": _cells(cells),
                "source_counters": _failure_counters(exc),
                "error": f"{type(exc).__name__}: {exc}" if str(exc) else type(exc).__name__,
                "effective_location": str(effective_location),
            }
            _merge_chunk(manifest_path, doc, failure_entry)
            raise
        except BaseException:
            _persist(manifest_path, doc)
            raise
        _protect_revisions(result.manifest, target_receipt)
        chunk_entry = copy.deepcopy(result.manifest)
        chunk_entry.update(
            {
                "window": window_info,
                "cells": copy.deepcopy(result.manifest["demand"]),
                "effective_location": str(effective_location),
            }
        )
        _merge_chunk(manifest_path, doc, chunk_entry)
    doc["status"] = "complete"
    manifest_path.parent.mkdir(parents=True, exist_ok=True)
    _persist(manifest_path, doc)
    return doc


def _failure_counters(exc: Exception) -> dict[str, Any]:
    candidates: list[BaseException] = [exc]
    if isinstance(exc, DalHostError) and exc.__cause__ is not None:
        candidates.append(exc.__cause__)
    for err in candidates:
        attrs = vars(err)
        err_manifest = attrs.get("manifest", None)
        if isinstance(err_manifest, Mapping):
            counters = err_manifest.get("source_counters")
            if isinstance(counters, Mapping) and "measured" in counters:
                return copy.deepcopy(dict(counters))
    unmeasured = CounterSink().summary()
    unmeasured["measured"] = False
    return unmeasured


def read_export(
    manifest: Mapping[str, Any] | Path,
    providers: Mapping[str, BatchProviderRegistration],
    *,
    work_dir: Path | None = None,
) -> list[Row]:
    """Replay each saved chunk manifest offline under ``strict_local`` with no cache directory."""
    doc = (
        json.loads(Path(manifest).read_text())
        if isinstance(manifest, (str, Path))
        else dict(manifest)
    )
    if not isinstance(doc, dict) or doc.get("status") != "complete":
        raise ExportIncompleteError(
            "export manifest is incomplete; rerun export to completion before reading"
        )
    expected = doc.get("expected_chunks")
    chunks = doc.get("chunks")
    if not isinstance(expected, list) or not isinstance(chunks, list):
        raise ExportIncompleteError("export manifest lacks expected chunk records")
    expected_keys: list[tuple[str, str]] = []
    for item in expected:
        if (
            not isinstance(item, dict)
            or not isinstance(item.get("start"), str)
            or not isinstance(item.get("end"), str)
        ):
            raise ExportIncompleteError("invalid expected chunk window in export manifest")
        expected_keys.append((item["start"], item["end"]))
    chunk_keys: list[tuple[str, str]] = []
    for chunk in chunks:
        if (
            not isinstance(chunk, dict)
            or chunk.get("status") != "success"
            or not isinstance(chunk.get("window"), dict)
            or not isinstance(chunk["window"].get("start"), str)
            or not isinstance(chunk["window"].get("end"), str)
        ):
            raise ExportIncompleteError("export manifest contains an unsuccessful chunk")
        chunk_keys.append((chunk["window"]["start"], chunk["window"]["end"]))
    if sorted(expected_keys) != sorted(chunk_keys) or len(expected_keys) != len(chunk_keys):
        raise ExportIncompleteError("export manifest does not cover every expected chunk")
    provider_id = doc["provider"]
    capability = doc["capability"]
    rows: list[Row] = []
    for chunk in doc.get("chunks", []):
        demand = _demand_from_json(chunk["demand"])
        with _chunk_work_dir(work_dir) as replay_work, contract_binding_scope(None):
            _, result = select_preflight(
                demand,
                [provider_id],
                providers,
                work_dir=replay_work,
                manifest=chunk,
                read_policy="strict_local",
                persist_manifest=False,
                provider_settings={provider_id: {"cache": True}},
                contract_binding=None,
            )
        for item in result.revisions:
            for cell, _, row in _decode_scoped(
                item.provider, item.revision, capability, item.scope
            ):
                if cell in item.scope:
                    rows.append(row)
    rows.sort(key=lambda r: (str(r.get("day")), str(r.get("symbol")), str(r.get("interval") or "")))
    return rows


def discover_export_providers(
    names: Iterable[str],
    *,
    provider_settings: Mapping[str, Mapping[str, Any]] | None = None,
    _entry_keys: dict[str, TransportKey] | None = None,
) -> dict[str, BatchProviderRegistration]:
    wanted = sorted(set(names))
    entries = _entry_points(PROVIDER_ENTRY_POINT_GROUP)
    selected = []
    for name in wanted:
        _validate_provider_id(name)
        matches = [ep for ep in entries if ep.name == name]
        if len(matches) != 1:
            raise ProviderDiscoveryError(f"expected one installed provider {name!r}")
        selected.append(matches[0])

    modules: list[ModuleType] = []
    seen_modules: set[str] = set()
    loaded = [(ep, _load_entry_point(ep)) for ep in selected]
    for ep, declared in loaded:
        name = ep.name
        module = import_module(ep.module)
        if vars(module).get("DAL_PROVIDERS", {}).get(name) is not declared:
            raise ProviderDiscoveryError("entry point differs from provider registration")
        if ep.module not in seen_modules:
            seen_modules.add(ep.module)
            modules.append(module)
    registrations = discover_batch_providers(
        modules,
        provider_ids=set(wanted),
        schemas=default_registry(),
        controlled=True,
        provider_settings=provider_settings,
    )
    missing = set(wanted) - registrations.keys()
    if missing:
        raise ProviderDiscoveryError(f"providers not discovered: {sorted(missing)}")
    if _entry_keys is not None:
        for ep in selected:
            if ep.dist is not None and ep.dist.metadata.get("Version"):
                key = _transport_key(ep)
                if key and all(part.strip() for part in key):
                    _entry_keys[ep.name] = key
    return registrations


def add_arguments(parser: argparse.ArgumentParser) -> None:
    parser.add_argument("--provider", required=True)
    parser.add_argument("--capability", required=True)
    parser.add_argument("--source-data", type=Path, help="JSON source-data configuration")
    parser.add_argument("--start", required=True, help="Window start date YYYY-MM-DD (inclusive)")
    parser.add_argument("--end", required=True, help="Window end date YYYY-MM-DD (inclusive)")
    parser.add_argument(
        "--symbols", help="Comma-separated symbols (required for symbol-scoped shapes)"
    )
    parser.add_argument(
        "--interval", type=int, help="Bar interval in minutes for minute capabilities"
    )
    parser.add_argument("--instrument-kind", choices=("futures", "tradable_spot", "etf", "index"))
    parser.add_argument("--lake-dir", type=Path, help="Default lake location")


def run(args: argparse.Namespace) -> int:
    if args.source_data is None:
        raise ValueError("export requires --source-data with dal configuration")
    config = json.loads(args.source_data.read_text())
    if not isinstance(config, dict) or not isinstance(config.get("dal"), dict):
        raise TypeError("source data requires a dal mapping")
    dal = config["dal"]
    settings = dal.get("providers", {})
    if not isinstance(settings, dict) or any(
        not isinstance(k, str) or not isinstance(v, dict) for k, v in settings.items()
    ):
        raise ValueError("source data requires dal.providers mapping")
    sources = dal.get("sources")
    if sources is not None and not isinstance(sources, dict):
        raise ValueError("dal.sources must be a mapping")
    lake_dir = args.lake_dir if args.lake_dir is not None else dal.get("lake_dir")
    start = _iso_date(args.start, "--start")
    end = _iso_date(args.end, "--end")
    symbols = [s.strip() for s in args.symbols.split(",")] if args.symbols else None

    needed = {args.provider}
    cal_sources = (sources or {}).get(TRADING_CALENDAR)
    if isinstance(cal_sources, (list, tuple)):
        needed.update(s for s in cal_sources if isinstance(s, str))
    options = vars(args)
    providers = discover_export_providers(needed, provider_settings=settings)
    export_window(
        args.provider,
        args.capability,
        start=start,
        end=end,
        providers=providers,
        provider_settings=settings,
        sources=sources,
        symbols=symbols,
        interval=args.interval,
        lake_dir=lake_dir,
        instrument_kind=options.get("instrument_kind"),
    )
    return 0
