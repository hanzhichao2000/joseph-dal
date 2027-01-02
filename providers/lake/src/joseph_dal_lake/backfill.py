"""Explicit, resumable preparation of a single-source local lake leaf."""

from __future__ import annotations

import copy
import inspect
import json
import logging
import tempfile
from collections.abc import Callable
from contextlib import suppress
from datetime import date, datetime, timedelta
from hashlib import sha256
from pathlib import Path
from typing import Any
from zoneinfo import ZoneInfo

from joseph_dal import (
    AdmissionContext,
    AdmissionRequest,
    ContractBinding,
    admit_capabilities,
    canonical_futures_contract,
    contract_binding_scope,
    discover_batch_providers,
)
from joseph_dal.batch import BatchProviderRegistration, acquisition_observer
from joseph_dal.coverage import CoverageCell
from joseph_dal.export import _demand_from_json, discover_export_providers, export_window
from joseph_dal.host import TransportKey
from joseph_dal.lake_admission import LakePin
from joseph_dal.lake_snapshot import (
    Cutover,
    LakeExport,
    current_snapshot,
    publish_snapshot,
    read_snapshot,
)
from joseph_dal.partitioned import read_partition_manifest
from joseph_dal.preflight import _persist
from joseph_dal.protocols import CapabilityDeclaration
from joseph_dal.schemas import default_registry
from joseph_dal.universe_filter import admitted_catalog
from joseph_dal_lake.library import (
    LakeLibrary,
    _check_chain,
    _check_doc_source,
    _check_reader,
    _production_report,
    _read_verified_manifest,
    _scope_from_json,
    leaf_relative_path,
)


def _encoded(value: Any) -> bytes:
    return json.dumps(value, sort_keys=True, separators=(",", ":"), allow_nan=False).encode()


def _exports(root: Path, doc: dict[str, Any]) -> list[LakeExport]:
    result = []
    for batch in doc["batches"]:
        manifest = copy.deepcopy(batch["manifest"])
        manifest["effective_location"] = str(root)
        for chunk in manifest["chunks"]:
            for revision in chunk["revisions"]:
                revision["root"] = str(root / revision["root"])
        result.append(
            LakeExport(
                manifest,
                {k: datetime.fromisoformat(v) for k, v in batch["fetched_at"].items()},
                batch["timezone"],
                batch["units"],
                batch["transform"],
                batch["symbol_mapping"],
                batch.get("session_open"),
                batch.get("source_units"),
            )
        )
    return result


def _batches(cells: frozenset[CoverageCell]) -> list[dict[str, Any]]:
    by_day: dict[date, set[str | None]] = {}
    for cell in cells:
        assert cell.day is not None
        by_day.setdefault(cell.day, set()).add(cell.symbol)
    batches: list[dict[str, Any]] = []
    for day, symbols in sorted(by_day.items()):
        roster = sorted(symbols, key=lambda x: x or "")
        if (
            batches
            and date.fromisoformat(batches[-1]["end"]) + timedelta(days=1) == day
            and batches[-1]["start"][:7] == day.isoformat()[:7]
            and batches[-1]["symbols"] == roster
        ):
            batches[-1]["end"] = day.isoformat()
        else:
            batches.append({"start": day.isoformat(), "end": day.isoformat(), "symbols": roster})
    return batches


def _batch_cells(batch: dict[str, Any], request: dict[str, Any]) -> frozenset[CoverageCell]:
    start, end = date.fromisoformat(batch["start"]), date.fromisoformat(batch["end"])
    return frozenset(
        CoverageCell(
            request["capability"], start + timedelta(days=i), symbol, request.get("interval")
        )
        for i in range((end - start).days + 1)
        for symbol in batch["symbols"]
    )


def _acquisition_times(paths: list[Path], manifest: dict[str, Any]) -> dict[str, datetime]:
    try:
        values: dict[str, str] = {}
        for path in paths:
            if path.exists():
                data = json.loads(path.read_text())
                if not isinstance(data, dict):
                    raise ValueError("invalid acquisition log")
                for rid, stamp in data.items():
                    if rid in values and values[rid] != stamp:
                        raise ValueError("conflicting acquisition evidence")
                    values[rid] = stamp
        result = {}
        for chunk in manifest["chunks"]:
            for rev in chunk["revisions"]:
                rid = rev["record"]["revision_id"]
                stamp = datetime.fromisoformat(values[rid])
                if stamp.utcoffset() != timedelta(0):
                    raise ValueError("acquisition timestamp must be UTC")
                result[rid] = stamp
        return result
    except (OSError, KeyError, TypeError, ValueError) as exc:
        raise ValueError("missing or invalid UTC acquisition evidence") from exc


def _terms_rosters(
    request: dict[str, Any], scope: frozenset[CoverageCell]
) -> dict[date, tuple[str, ...]]:
    """Read an immutable catalog locally and validate every product/day before reuse."""
    import joseph_dal_lake

    binding = request.get("catalog_binding")
    required = {"product", "root", "digest", "cutoffs"}
    if (
        not isinstance(binding, dict)
        or not required <= set(binding)
        or set(binding) - required - {"research_mode"}
        or ("research_mode" in binding and type(binding["research_mode"]) is not bool)
    ):
        raise ValueError(
            "execution-terms requires catalog_binding product, root, digest and cutoffs"
        )
    research = binding.get("research_mode", False)
    product, root, digest, cutoffs = (binding[k] for k in ("product", "root", "digest", "cutoffs"))
    if not isinstance(product, str) or not product.startswith(request["exchange"] + "."):
        raise ValueError("catalog_binding product and exchange mismatch")
    if any(cell.symbol is not None or cell.day is None for cell in scope):
        raise ValueError("execution-terms requires day-only cells")
    days = {cell.day for cell in scope}
    if not isinstance(cutoffs, dict) or set(cutoffs) != {day.isoformat() for day in days}:
        raise ValueError("catalog_binding cutoffs must cover cumulative scope")
    result = {}
    name = "lake_future_contract_catalog"
    settings = {name: {"root": root, "pin": digest}}
    providers = discover_batch_providers(
        [joseph_dal_lake],
        provider_ids={name},
        schemas=default_registry(),
        provider_settings=settings,
    )
    with tempfile.TemporaryDirectory(prefix="dal-roster-") as scratch, contract_binding_scope(None):
        for index, day in enumerate(sorted(days)):
            try:
                cutoff = datetime.fromisoformat(cutoffs[day.isoformat()])
            except (ValueError, TypeError) as exc:
                raise ValueError(f"invalid catalog cutoff for {day}") from exc
            if cutoff.utcoffset() is None:
                raise ValueError(f"catalog cutoff must be timezone-aware for {day}")
            cell = CoverageCell("future-contract-catalog", day, product)
            pin = LakePin(Path(root), digest, frozenset({cell}))
            tmp = Path(scratch) / str(index)
            admission = AdmissionRequest(
                demands={cell.capability_id: {cell}},
                providers=providers,
                sources={cell.capability_id: [name]},
                provider_settings=settings,
                work_dir=tmp / "work",
                cache_dir=None if research else tmp / "cache",
                read_policy="strict_local" if research else "local_first",
                research_catalog_cutoff=cutoff if research else None,
                context=AdmissionContext(authority_binding="futures", cutoff=cutoff),
                lake_snapshots={cell.capability_id: pin},
            )
            first = admit_capabilities(admission)
            manifest = first.capability(cell.capability_id).candidates[0].result.manifest
            from dataclasses import replace

            replay = admit_capabilities(
                replace(
                    admission,
                    read_policy="strict_local",
                    cache_dir=None,
                    work_dir=tmp / "replay",
                    replay_manifests={cell.capability_id: manifest},
                )
            )
            catalog = replay.capability(cell.capability_id).result
            rows, _ = admitted_catalog(catalog, cell, cutoff)
            if not rows:
                revisions = [item for item in catalog.revisions if cell in item.scope]
                if (
                    len(revisions) != 1
                    or cell not in read_partition_manifest(revisions[0].revision).empty_cells
                ):
                    raise ValueError(f"catalog roster empty or unknown for {product} {day}")
                result[day] = ()
                continue
            identities: dict[str, str] = {}
            for row in rows:
                if row.get("product") != product or row.get("day") != day:
                    raise ValueError(f"catalog product or day mismatch for {product} {day}")
                raw = row.get("symbol")
                physical = canonical_futures_contract(product, raw)
                if physical in identities:
                    raise ValueError(
                        f"duplicate catalog contract {physical} on {day}: {identities[physical]} and {raw}"
                    )
                identities[physical] = raw
            result[day] = tuple(sorted(identities))
    return result


def _check_terms_rows(
    rows: list[dict[str, Any]], rosters: dict[date, tuple[str, ...]], product: str
) -> None:
    found: dict[date, set[str]] = {day: set() for day in rosters}
    for row in rows:
        day = row.get("day")
        if day not in found:
            raise ValueError(f"terms day outside catalog scope: {day}")
        symbol = canonical_futures_contract(product, row.get("symbol"))
        if symbol in found[day]:
            raise ValueError(f"duplicate terms contract {symbol} on {day}")
        found[day].add(symbol)
    for day, expected in rosters.items():
        if found[day] != set(expected):
            raise ValueError(f"terms roster mismatch for {product} on {day}")


def _research_cutoff(request: dict[str, Any]) -> datetime | None:
    raw = request.get("research_catalog_cutoff")
    if raw is None:
        return None
    if request.get("capability") != "future-contract-catalog" or not isinstance(raw, str):
        raise ValueError("research cutoff is only valid for catalog requests")
    try:
        cutoff = datetime.fromisoformat(raw)
    except ValueError as exc:
        raise ValueError("invalid research catalog cutoff") from exc
    if cutoff.utcoffset() is None:
        raise ValueError("research catalog cutoff must be timezone-aware")
    return cutoff


def _research_identity(request: dict[str, Any], fixed: Any, cells: frozenset[CoverageCell]) -> str:
    """Bind a resumable plan to its fixed catalog and calendar receipts."""
    from joseph_dal.admission import _path_sequence
    from joseph_dal.preflight import _cells
    from joseph_dal.verify import admit_receipt_file

    cutoff = _research_cutoff(request)
    if (
        not isinstance(fixed, AdmissionRequest)
        or fixed.read_policy != "strict_local"
        or fixed.research_catalog_cutoff != cutoff
        or cutoff is None
        or not cells <= frozenset(fixed.demands.get("future-contract-catalog", ()))
    ):
        raise ValueError("research request must pin the complete planned demand at its cutoff")
    catalog, calendar = "future-contract-catalog", "trading-calendar"
    if (
        set(fixed.demands) != {catalog}
        or set(fixed.sources) != {catalog, calendar}
        or set(fixed.revisions) != {catalog, calendar}
        or fixed.context != AdmissionContext(cutoff=cutoff)
        or fixed.capability_contexts
        or fixed.replay_manifests
        or fixed.expected_records
        or fixed.authority is not None
        or fixed.declared_capabilities is not None
        or fixed.allow_partial
        or fixed.required_demands is not None
        or fixed.persist_manifest
        or fixed.manifest is not None
        or fixed.lake_snapshots
        or fixed.physical_member_demands
        or fixed.cache_dir is not None
    ):
        raise ValueError("research backfill does not support additional admission options")
    dal = request.get("dal", {})
    sources = dal.get("sources", {})
    if (fixed.provider_settings or {}) != dal.get("providers", {}):
        raise ValueError("research provider settings differ from plan")
    if tuple(fixed.sources.get(catalog, ())) != (request["provider"],):
        raise ValueError("research catalog source differs from plan")
    if not sources.get(calendar) or tuple(fixed.sources.get(calendar, ())) != tuple(
        sources[calendar]
    ):
        raise ValueError("research calendar source differs from plan")
    if len(sources[calendar]) != 1:
        raise ValueError("research backfill requires one pinned calendar")
    refs: dict[str, Any] = {}
    for capability in (catalog, calendar):
        ids = tuple(fixed.sources[capability])
        provider = fixed.providers.get(ids[0])
        if provider is None or capability not in provider.capabilities:
            raise ValueError("research source provider is missing")
        roots = _path_sequence(
            fixed.revisions.get(capability),
            capability=capability,
            label="revision",
            base_dir=fixed.base_dir,
        )
        receipt_name = getattr(provider.provider, "receipt_name", "receipt.json")
        records = []
        for root in roots:
            revision = admit_receipt_file(root, receipt_name)
            record = revision.record
            if (
                record.capability_id != capability
                or record.source != provider.capabilities[capability].source
            ):
                raise ValueError("research fixed revision source mismatch")
            records.append({"root": str(root.resolve()), "record": json.loads(record.to_json())})
        refs[capability] = {"providers": ids, "records": records}
    from dataclasses import replace

    with tempfile.TemporaryDirectory() as scratch:
        check = replace(fixed, demands={catalog: cells}, work_dir=Path(scratch))
        admitted = admit_capabilities(check)
        list(admitted.events(catalog))
        calendar_cells = frozenset(CoverageCell(calendar, cell.day, None) for cell in cells)
        cal_check = replace(
            fixed,
            demands={calendar: calendar_cells},
            work_dir=Path(scratch) / "calendar",
            context=AdmissionContext(),
            research_catalog_cutoff=None,
        )
        rows = list(admit_capabilities(cal_check).events(calendar))
        trading = {
            date.fromisoformat(row["day"]) if isinstance(row["day"], str) else row["day"]
            for row in rows
            if row.get("is_trading") is True
        }
        if trading != {cell.day for cell in calendar_cells}:
            raise ValueError("research backfill requires trading sessions in fixed calendar")
    payload = {
        "refs": refs,
        "demand": _cells(frozenset(fixed.demands[catalog])),
        "settings": fixed.provider_settings,
        "cutoff": cutoff.isoformat(),
    }
    return sha256(_encoded(payload)).hexdigest()


def _stage_fixed_catalog(fixed: AdmissionRequest, export_root: Path) -> AdmissionRequest:
    """Copy verified pinned inputs inside the export root for normal path checks."""
    from dataclasses import replace

    from joseph_dal.admission import _path_sequence
    from joseph_dal.verify import admit_receipt_file

    capability = "future-contract-catalog"
    provider = fixed.providers[fixed.sources[capability][0]]
    name = getattr(provider.provider, "receipt_name", "receipt.json")
    roots = _path_sequence(
        fixed.revisions[capability],
        capability=capability,
        label="revision",
        base_dir=fixed.base_dir,
    )
    export_root.mkdir(parents=True, exist_ok=True)
    scratch = Path(tempfile.mkdtemp(prefix=".fixed-", dir=export_root))
    staged = []
    for index, root in enumerate(roots):
        revision = admit_receipt_file(root, name)
        target = scratch / str(index)
        target.mkdir()
        for item in revision.record.files:
            path = target / item.path
            path.parent.mkdir(parents=True, exist_ok=True)
            with path.open("xb") as output:
                output.write(revision.read_bytes(item.path))
        with (target / name).open("x") as output:
            output.write(revision.record.model_dump_json())
        admit_receipt_file(target, name, revision.record)
        staged.append(target)
    return replace(fixed, revisions=dict(fixed.revisions) | {capability: staged})


def _check_research_batch(doc: dict[str, Any], fixed: AdmissionRequest, cutoff: datetime) -> None:
    """Recheck staged batch identity against the admitted pinned catalog receipts."""
    from joseph_dal.admission import _path_sequence
    from joseph_dal.verify import admit_receipt_file

    capability = "future-contract-catalog"
    provider = fixed.providers[fixed.sources[capability][0]]
    roots = _path_sequence(
        fixed.revisions[capability],
        capability=capability,
        label="revision",
        base_dir=fixed.base_dir,
    )
    receipt_name = getattr(provider.provider, "receipt_name", "receipt.json")
    allowed = {
        (record.revision_id, record.content_digest)
        for root in roots
        for record in (admit_receipt_file(root, receipt_name).record,)
    }
    for batch in doc["batches"]:
        manifest = batch["manifest"]
        if manifest.get("research_catalog_cutoff") != cutoff.isoformat():
            raise ValueError("staged research batch cutoff mismatch")
        if any(
            (rev["record"]["revision_id"], rev["record"]["content_digest"]) not in allowed
            for chunk in manifest["chunks"]
            for rev in chunk["revisions"]
        ):
            raise ValueError("staged research batch revision mismatch")


def target_leaf(lib: LakeLibrary, request: dict[str, Any]) -> Path:
    return lib.root / leaf_relative_path(
        request["source_family"],
        request["market"],
        request["exchange"],
        request["capability"],
        request.get("interval"),
    )


def plan(
    lib: LakeLibrary, request: dict[str, Any], *, research_request: AdmissionRequest | None = None
) -> dict[str, Any]:
    """Create a deterministic, read-only plan for explicitly declared cells."""
    required = (
        "source_family",
        "market",
        "exchange",
        "source",
        "provider",
        "capability",
        "cells",
        "timezone",
        "units",
        "transform",
        "symbol_mapping",
    )
    if any(not request.get(k) for k in required):
        raise ValueError("request requires explicit source, provider, scope and layout")
    cutoff = _research_cutoff(request)
    cells = _scope_from_json(request["cells"])
    interval = request.get("interval")
    if any(c.capability_id != request["capability"] or c.interval != interval for c in cells):
        raise ValueError("cells disagree with capability or interval")
    leaf = target_leaf(lib, request)
    _check_reader(leaf, cells, cutoff)
    if request.get("fixed_calendar"):
        try:
            inspect.signature(export_window).bind_partial(fixed_calendar=())
        except TypeError as exc:
            raise ValueError("fixed_calendar requires a newer joseph-dal host") from exc
    lib._check_leaf_paths(leaf.relative_to(lib.root), must_exist=False)
    parent = current_snapshot(leaf)
    old: frozenset[CoverageCell] = frozenset()
    if parent:
        doc = _read_verified_manifest(leaf, parent)
        cut = doc["cutover"]
        if (
            cut["history"] != request["source"]
            or cut["increment"] != request["source"]
            or cut["market"] != request["market"]
        ):
            raise ValueError("parent source or market mismatch")
        _check_doc_source(
            doc, capability=request["capability"], interval=interval, source=request["source"]
        )
        old = _scope_from_json(doc["scope"])
        read_snapshot(leaf, parent, old, research_catalog_cutoff=cutoff)
    if request["capability"] == "execution-terms":
        rosters = _terms_rosters(request, cells | old)
        if old:
            _check_terms_rows(
                read_snapshot(leaf, parent, old),
                {c.day: rosters[c.day] for c in old},
                request["catalog_binding"]["product"],
            )
    missing = cells - old
    batches = _batches(missing)
    result = {"version": 1, "request": request, "parent": parent, "batches": batches}
    if cutoff is not None:
        result["research_identity"] = _research_identity(request, research_request, cells)
    elif research_request is not None:
        raise ValueError("research request requires an explicit planned cutoff")
    return result


def _check_writer(
    request: dict[str, Any], registration: BatchProviderRegistration
) -> CapabilityDeclaration:
    name, capability = request["provider"], request["capability"]
    declaration = registration.capabilities.get(capability)
    mismatches = []
    if registration.provider_id != name:
        mismatches.append("registration.provider_id")
    if registration.provider.provider_id != name:
        mismatches.append("provider.provider_id")
    if declaration is None:
        mismatches.append("capability")
    else:
        if declaration.capability_id != capability:
            mismatches.append("capability_id")
        if declaration.source != request["source"]:
            mismatches.append("source")
        if (
            declaration.schema_version
            != default_registry().for_capability(capability).schema_version
        ):
            mismatches.append("schema_version")
    if mismatches:
        raise ValueError(
            "writer declaration differs from backfill request: " + ", ".join(mismatches)
        )
    assert declaration is not None
    return declaration


def _check_export(
    request: dict[str, Any],
    declaration: CapabilityDeclaration,
    manifest: dict[str, Any],
    batch_cells: frozenset[CoverageCell],
) -> None:
    if (
        manifest["provider"] != request["provider"]
        or manifest["capability"] != request["capability"]
        or any(
            chunk["schema_version"] != declaration.schema_version for chunk in manifest["chunks"]
        )
    ):
        raise ValueError("export writer differs from registered capability")
    if (
        _demand_from_json([c for chunk in manifest["chunks"] for c in chunk["demand"]])
        != batch_cells
    ):
        raise ValueError("export demand differs from batch")
    if any(
        chunk["source"] != request["source"]
        or any(rev["record"]["source"] != request["source"] for rev in chunk["revisions"])
        for chunk in manifest["chunks"]
    ):
        raise ValueError("export source differs from request")


def _lake_export(
    request: dict[str, Any], manifest: dict[str, Any], timestamps: dict[str, datetime]
) -> LakeExport:
    return LakeExport(
        manifest,
        timestamps,
        request["timezone"],
        request["units"],
        request["transform"],
        request["symbol_mapping"],
        request.get("session_open"),
        request.get("source_units"),
    )


# This diagnostic is deliberately bounded and advisory; it never supplies a calendar.
_QUALITY_ROW_LIMIT = 100_000
_QUALITY_REPORT_LIMIT = 3
_LOG = logging.getLogger(__name__)


def _quality_warning(rows: list[dict[str, Any]], request: dict[str, Any], pin: str) -> None:
    """Inspect observed consecutive minutes only; missing legs break a run."""
    from joseph_dal._minute_quality import _number, _stalls

    zone = ZoneInfo(request["timezone"])
    days: dict[date, dict[str, dict[datetime, tuple[float, float]]]] = {}
    invalid: set[tuple[date, str, datetime]] = set()
    for row in rows:
        symbol, day = row.get("symbol"), row.get("day")
        if not isinstance(symbol, str) or not symbol or row.get("instrument") != symbol:
            continue
        if isinstance(day, str):
            day = date.fromisoformat(day)
        if not isinstance(day, date) or isinstance(day, datetime) or row.get("interval") != 1:
            continue
        stamp = row.get("bar_timestamp")
        if isinstance(stamp, str):
            stamp = datetime.fromisoformat(stamp)
        if not isinstance(stamp, datetime) or stamp.utcoffset() is None:
            continue
        stamp = stamp.astimezone(zone)
        if stamp.date() != day or stamp.second or stamp.microsecond:
            continue
        legs = days.setdefault(day, {})
        points = legs.setdefault(symbol, {})
        key = (day, symbol, stamp)
        close, volume = row.get("close"), row.get("volume")
        if (
            key in invalid
            or stamp in points
            or not _number(close)
            or not close
            or not _number(volume)
        ):
            invalid.add(key)
            points.pop(stamp, None)
        else:
            points[stamp] = (close, volume)
    details: list[tuple[str, str, int]] = []
    total = 0
    for legs in days.values():
        if len(legs) < 2:
            continue
        # Only common stamps can contribute. A missing minute breaks continuity.
        points_by_leg = iter(legs.values())
        common = set(next(points_by_leg))
        for points in points_by_leg:
            common.intersection_update(points)
        for warning in _stalls(sorted(common), legs, 5):
            total += 1
            if len(details) < _QUALITY_REPORT_LIMIT:
                details.append((warning["start"], warning["end"], warning["minutes"] * len(legs)))
    if total:
        _LOG.warning(
            "Minute quality advisory pin=%s ranges(start,end,cells)=%s total=%s",
            pin,
            details,
            total,
        )


def _quality_finish(rows: list[dict[str, Any]] | None, request: dict[str, Any], pin: str) -> None:
    try:
        if rows is None:
            _LOG.warning(
                "Minute quality not evaluated: collection unavailable or row limit exceeded pin=%s",
                pin,
            )
        else:
            _quality_warning(rows, request, pin)
    except Exception:  # noqa: BLE001 - advisory failures must not alter publication
        # Diagnostic and logging failures must not affect publication or the result.
        with suppress(Exception):
            _LOG.warning("Minute quality not evaluated pin=%s", pin)


def execute(
    lib: LakeLibrary,
    planned: dict[str, Any],
    *,
    authorize: bool = False,
    strict_local: bool = False,
    authorized_target: Path | None = None,
    research_request: Any | None = None,
) -> dict[str, Any]:
    """Execute a pinned plan, reusing only independently verified batch snapshots."""
    request = planned["request"]
    cutoff = _research_cutoff(request)
    if research_request is not None:
        from joseph_dal import AdmissionRequest

        if (
            cutoff is None
            or not isinstance(research_request, AdmissionRequest)
            or research_request.read_policy != "strict_local"
            or research_request.research_catalog_cutoff != cutoff
        ):
            raise ValueError("research request must be fixed strict_local at the planned cutoff")
    with lib.writer_lock():
        fresh = plan(lib, request, research_request=research_request)
        if fresh != planned:
            raise ValueError("stale or altered backfill plan")
        leaf = target_leaf(lib, request)
        parent = planned["parent"]
        old_doc = _read_verified_manifest(leaf, parent) if parent else None
        old_scope = _scope_from_json(old_doc["scope"]) if old_doc else frozenset()
        scope = old_scope | _scope_from_json(request["cells"])
        rosters = (
            _terms_rosters(request, scope) if request["capability"] == "execution-terms" else None
        )
        if not planned["batches"]:
            if parent is None:
                raise ValueError("no parent snapshot")
            read_snapshot(leaf, parent, scope, research_catalog_cutoff=cutoff)
            return {"pin": parent, "missing": [], "production": _production_report()}
        if strict_local:
            return {
                "pin": parent,
                "missing": planned["batches"],
                "production": _production_report(),
            }
        if not authorize:
            raise PermissionError("acquisition requires explicit authorization")
        if authorized_target is None or Path(authorized_target).resolve() != leaf.resolve():
            raise PermissionError("backfill requires authorization for the exact target leaf")
        if cutoff is not None and research_request is None:
            raise ValueError("research backfill requires a fixed research request")
        leaf.mkdir(parents=True, exist_ok=True)
        run_id = sha256(_encoded(planned)).hexdigest()
        staging = leaf / "_backfill" / run_id
        items = _exports(leaf, old_doc) if old_doc else []
        evidence_path = staging / "acquisition.json"

        observed: set[bytes] = set()
        observed_ids: set[str] = set()
        current_batches: list[dict[str, Any]] = []
        entry_keys: dict[str, TransportKey] = {}

        def record_acquisition(record: Any, when: datetime) -> None:
            # Match the entire new receipt. A log timestamp alone can describe a cache hit.
            observed.add(sha256(_encoded(json.loads(record.to_json()))).digest())
            evidence_path.parent.mkdir(parents=True, exist_ok=True)
            _check_chain(lib.root, evidence_path.relative_to(lib.root), must_exist=False)
            evidence = json.loads(evidence_path.read_text()) if evidence_path.exists() else {}
            evidence.setdefault(record.revision_id, when.isoformat())
            _persist(evidence_path, evidence)

        cfg = request.get("dal", {})
        settings = cfg.get("providers", {})
        sources = cfg.get("sources", {})
        providers = None
        declaration = None
        pending = []
        check_minutes = (
            request["capability"] == "future-bar-minute" and request.get("interval") == 1
        )
        quality_rows: list[dict[str, Any]] | None = []

        def collect_quality(rows: list[dict[str, Any]]) -> None:
            nonlocal quality_rows
            if not check_minutes or quality_rows is None:
                return
            try:
                if len(quality_rows) + len(rows) > _QUALITY_ROW_LIMIT:
                    quality_rows = None
                else:
                    quality_rows.extend(rows)
            except Exception:  # noqa: BLE001 - collection is advisory
                quality_rows = None

        for batch in planned["batches"]:
            batch_cells = _batch_cells(batch, request)
            batch_root = staging / sha256(_encoded(batch)).hexdigest()
            _check_chain(lib.root, batch_root.relative_to(lib.root), must_exist=False)
            batch_pin = current_snapshot(batch_root)
            if not batch_pin:
                pending.append((batch, batch_cells, batch_root))
                continue
            doc = _read_verified_manifest(batch_root, batch_pin)
            cut = doc["cutover"]
            expected = (
                request["market"],
                request["capability"],
                request.get("interval"),
                batch["end"],
                request["source"],
                request["source"],
            )
            if (
                _scope_from_json(doc["scope"]) != batch_cells
                or tuple(
                    cut[k]
                    for k in ("market", "capability_id", "interval", "day", "history", "increment")
                )
                != expected
                or any(
                    batch["manifest"]["provider"] != request["provider"]
                    or any(
                        batch.get(k) != request.get(k)
                        for k in (
                            "timezone",
                            "units",
                            "transform",
                            "symbol_mapping",
                            "session_open",
                        )
                    )
                    or batch.get("source_units") != request.get("source_units", request["units"])
                    for batch in doc["batches"]
                )
            ):
                raise ValueError("batch identity mismatch")
            if cutoff is not None:
                assert research_request is not None
                _check_research_batch(doc, research_request, cutoff)
            _check_doc_source(
                doc,
                capability=request["capability"],
                interval=request.get("interval"),
                source=request["source"],
            )
            rows = read_snapshot(batch_root, batch_pin, batch_cells, research_catalog_cutoff=cutoff)
            collect_quality(rows)
            if rosters is not None:
                _check_terms_rows(
                    rows,
                    {c.day: rosters[c.day] for c in batch_cells},
                    request["catalog_binding"]["product"],
                )
            items.extend(_exports(batch_root, doc))
        calendar_options: dict[str, Any] = {}
        if request.get("fixed_calendar"):
            calendar_options["fixed_calendar"] = tuple(Path(r) for r in request["fixed_calendar"])
        for batch, batch_cells, batch_root in pending:
            if providers is None:
                names = {request["provider"], *sources.get("trading-calendar", [])}
                if research_request is not None:
                    providers = research_request.providers
                else:
                    options = {}
                    if "_entry_keys" in inspect.signature(discover_export_providers).parameters:
                        options["_entry_keys"] = entry_keys
                    providers = discover_export_providers(
                        names, provider_settings=settings, **options
                    )
                declaration = _check_writer(request, providers[request["provider"]])
            batch_root.mkdir(parents=True, exist_ok=True)
            _check_chain(lib.root, (batch_root / "export").relative_to(lib.root), must_exist=False)
            export_research = (
                _stage_fixed_catalog(research_request, batch_root / "export")
                if research_request is not None
                else None
            )
            assert declaration is not None
            observed.clear()
            with acquisition_observer(record_acquisition):
                manifest = export_window(
                    request["provider"],
                    request["capability"],
                    start=date.fromisoformat(batch["start"]),
                    end=date.fromisoformat(batch["end"]),
                    providers=providers,
                    provider_settings=settings,
                    sources=sources,
                    symbols=batch["symbols"] if batch["symbols"] != [None] else None,
                    interval=request.get("interval"),
                    lake_dir=batch_root / "export",
                    instrument_kind=request.get("instrument_kind"),
                    research_request=export_research,
                    **calendar_options,
                    contract_binding=(
                        ContractBinding(
                            by_product_day={
                                (request["catalog_binding"]["product"], c.day): rosters[c.day]
                                for c in batch_cells
                            }
                        )
                        if rosters is not None
                        else None
                    ),
                )
            _check_export(request, declaration, manifest, batch_cells)
            batch_observed_ids = {
                rev["record"]["revision_id"]
                for chunk in manifest["chunks"]
                for rev in chunk["revisions"]
                if sha256(_encoded(rev["record"])).digest() in observed
            }
            observed_ids.update(batch_observed_ids)
            logs = [evidence_path]
            if request.get("acquisition_log"):
                logs.append(Path(request["acquisition_log"]))
            timestamps = _acquisition_times(logs, manifest)
            item = _lake_export(request, manifest, timestamps)
            cut = Cutover(
                request["market"],
                request["capability"],
                request.get("interval"),
                date.fromisoformat(batch["end"]),
                request["source"],
                request["source"],
            )
            batch_pin = publish_snapshot(
                batch_root,
                [item],
                batch_cells,
                cutover=cut,
                parent=None,
                research_catalog_cutoff=cutoff,
            )
            rows = read_snapshot(batch_root, batch_pin, batch_cells, research_catalog_cutoff=cutoff)
            collect_quality(rows)
            if rosters is not None:
                _check_terms_rows(
                    rows,
                    {c.day: rosters[c.day] for c in batch_cells},
                    request["catalog_binding"]["product"],
                )
            batch_doc = _read_verified_manifest(batch_root, batch_pin)
            current_batches.append(
                {
                    "start": batch["start"],
                    "end": batch["end"],
                    "scope_sha256": batch_root.name,
                    "snapshot_pin": batch_pin,
                    "observed_revisions": sorted(batch_observed_ids),
                }
            )
            if cutoff is not None:
                assert research_request is not None
                _check_research_batch(batch_doc, research_request, cutoff)
            items.extend(_exports(batch_root, batch_doc))
        last_day = max(c.day for c in scope if c.day is not None)
        cutover = Cutover(
            request["market"],
            request["capability"],
            request.get("interval"),
            last_day,
            request["source"],
            request["source"],
        )
        reg = lib._publish_locked(
            request["source_family"],
            request["market"],
            request["exchange"],
            items,
            scope,
            cutover=cutover,
            source=request["source"],
            parent=parent,
            research_catalog_cutoff=cutoff,
        )
        read_snapshot(reg.root, reg.pin, scope, research_catalog_cutoff=cutoff)
        if check_minutes:
            _quality_finish(quality_rows, request, reg.pin)
        production = reg.production
        if declaration is not None and research_request is None:
            name = request["provider"]
            key = entry_keys.get(name)
            production["current_export"] = {
                "provider": name,
                "capability": declaration.capability_id,
                "source": declaration.source,
                "schema_version": declaration.schema_version,
                "entry_point": list(key) if key else None,
                "observed_revisions": sorted(observed_ids),
                "batches": current_batches,
            }
        return {"pin": reg.pin, "missing": [], "production": production}


class RebuildError(RuntimeError):
    """A rebuild failed; inspect stage and observed_current before deciding what to do."""

    def __init__(self, stage: str, observed_current: str | None):
        super().__init__(f"rebuild failed at {stage}, observed CURRENT={observed_current}")
        self.stage = stage
        self.observed_current = observed_current


def _rebuild(
    lib: LakeLibrary,
    request: dict[str, Any],
    *,
    parent: str,
    providers: dict[str, BatchProviderRegistration],
    authorize: bool = False,
    authorized_target: Path | None = None,
) -> dict[str, Any]:
    """Explicitly replace complete existing revisions using fresh isolated row caches.

    This private entry point is for a single-source leaf. The caller prepares and
    verifies its provider evidence, chooses every affected cell and retains both pins.
    Partial revision replacement is deliberately unsupported.
    """
    leaf = target_leaf(lib, request)
    if (
        not authorize
        or authorized_target is None
        or Path(authorized_target).resolve() != leaf.resolve()
    ):
        raise PermissionError("rebuild requires authorization for the exact target leaf")
    if _research_cutoff(request) is not None or request["capability"] == "execution-terms":
        raise ValueError("rebuild does not support research or execution-terms requests")
    with lib.writer_lock():
        if not parent or plan(lib, request)["parent"] != parent:
            raise ValueError("stale or missing rebuild parent")
        doc = _read_verified_manifest(leaf, parent)
        scope = _scope_from_json(doc["scope"])
        selected = _scope_from_json(request["cells"])
        if not selected or not selected <= scope:
            raise ValueError("rebuild requires existing cells only")
        return _publish_cells_locked(lib, request, leaf, parent, doc, scope, selected, providers)


def _catalog_scopes(raw: bytes) -> tuple[dict[str, Any], dict[CoverageCell, bytes]]:
    evidence = json.loads(raw)
    if type(evidence["version"]) is not int or evidence["version"] != 1:
        raise ValueError("unsupported catalog evidence version")
    entries = evidence["scopes"]
    scopes = {
        CoverageCell(
            "future-contract-catalog", date.fromisoformat(row["day"]), row["product"]
        ): _encoded(row)
        for row in entries
    }
    if not scopes or len(scopes) != len(entries):
        raise ValueError("invalid catalog evidence scope")
    return evidence["rules"], scopes


def _store_catalog_evidence(path: Path, raw: bytes) -> None:
    # Never replace a prior selection, even on retry after an interrupted publication.
    with path.open("xb") as output:
        output.write(raw)


def produce_catalog(
    lib: LakeLibrary,
    request: dict[str, Any],
    *,
    prepare: Callable[[Path | None, str | None], tuple[BatchProviderRegistration, bytes]],
    parent: str | None,
    parent_evidence_sha256: str | None,
    mode: str,
    providers: dict[str, BatchProviderRegistration],
    authorize: bool = False,
    authorized_target: Path | None = None,
) -> dict[str, Any]:
    """Publish explicit catalog scopes from a trusted, evidence-bound provider factory."""
    request = copy.deepcopy(request)
    leaf = target_leaf(lib, request)
    if (
        authorize is not True
        or authorized_target is None
        or Path(authorized_target).resolve() != leaf.resolve()
    ):
        raise PermissionError("catalog production requires authorization for the exact target leaf")
    cap = "future-contract-catalog"
    if (
        request["capability"] != cap
        or request.get("interval") is not None
        or _research_cutoff(request) is not None
        or mode not in ("append", "rebuild")
    ):
        raise ValueError("expected ordinary catalog append or rebuild")
    cells = _scope_from_json(request["cells"])
    if any(
        c.capability_id != cap
        or c.interval is not None
        or not c.symbol
        or not c.symbol.startswith(request["exchange"] + ".")
        for c in cells
    ):
        raise ValueError("expected product-day catalog scope for the requested exchange")
    _check_reader(leaf, cells, None)
    with lib.writer_lock():
        lib._check_leaf_paths(leaf.relative_to(lib.root), must_exist=False)
        if current_snapshot(leaf) != parent or (parent is None) != (parent_evidence_sha256 is None):
            raise ValueError("stale or missing catalog parent or evidence digest")
        relative = leaf.relative_to(lib.root)
        if parent is None:
            lib._check_base_paths()
            _check_chain(lib.registrations_dir, relative, must_exist=False)
            for folder in (leaf, lib.registrations_dir / relative):
                if folder.exists() and any(folder.iterdir()):
                    raise ValueError("first catalog publication requires an empty dedicated leaf")
        else:
            lib._check_record_path(relative.as_posix(), parent, must_exist=True)
        old: frozenset[CoverageCell] = frozenset()
        doc = None
        path = None
        staging = leaf / "_backfill"
        _check_chain(lib.root, staging.relative_to(lib.root), must_exist=False)
        if parent is not None:
            doc = _read_verified_manifest(leaf, parent)
            old = _scope_from_json(doc["scope"])
            path = staging / f"catalog-{parent}.json"
            _check_chain(lib.root, path.relative_to(lib.root), must_exist=True)
            if not path.is_file():
                raise ValueError("parent catalog evidence must be a regular file")
            prior = path.read_bytes()
            if sha256(prior).hexdigest() != parent_evidence_sha256:
                raise ValueError("parent catalog evidence digest mismatch")
            old_rules, previous = _catalog_scopes(prior)
            if previous.keys() != old:
                raise ValueError("parent catalog evidence scope mismatch")
        if mode == "rebuild" and not cells <= old:
            raise ValueError("rebuild requires existing parent cells only")

        # Validate the supplied evidence even for an entirely covered append.
        writer, raw = prepare(path, parent_evidence_sha256)
        rules, entries = _catalog_scopes(raw)
        layout = {k: request[k] for k in ("timezone", "units", "transform", "symbol_mapping")}
        if (
            not all(isinstance(v, str) and v.strip() for v in layout.values())
            or any(
                rules.get(k, request[k]) != request[k] for k in ("capability", "market", "exchange")
            )
            or rules.get("schema_version", default_registry().for_capability(cap).schema_version)
            != default_registry().for_capability(cap).schema_version
            or rules["layout"] != layout
            or request.get("source_units", request["units"]) != request["units"]
            or request.get("session_open") is not None
        ):
            raise ValueError("catalog evidence layout differs from request")
        if entries.keys() != old | cells:
            raise ValueError("catalog evidence scope differs from request and parent")
        selected = cells if mode == "rebuild" else cells - old
        request.setdefault("provider", writer.provider_id)
        request.setdefault("source", writer.capabilities[cap].source)
        _check_writer(request, writer)
        if doc is not None:
            _check_doc_source(doc, capability=cap, interval=None, source=request["source"])
            if (
                _encoded(rules) != _encoded(old_rules)
                or doc["cutover"]["market"] != request["market"]
                or any(entries[c] != previous[c] for c in old - selected)
            ):
                raise ValueError("catalog rules or unselected evidence changed")
            if not selected:
                read_snapshot(leaf, parent, cells)
                return {
                    "pin": parent,
                    "evidence_sha256": parent_evidence_sha256,
                    "production": _production_report(),
                }
        return _publish_cells_locked(
            lib,
            request,
            leaf,
            parent,
            doc,
            old,
            selected,
            {**providers, writer.provider_id: writer},
            evidence=raw,
        )


def _publish_cells_locked(
    lib: LakeLibrary,
    request: dict[str, Any],
    leaf: Path,
    parent: str | None,
    doc: dict[str, Any] | None,
    scope: frozenset[CoverageCell],
    selected: frozenset[CoverageCell],
    providers: dict[str, BatchProviderRegistration],
    *,
    evidence: bytes | None = None,
) -> dict[str, Any]:
    from joseph_dal.lake_snapshot import _requested_batches

    items: list[LakeExport] = []
    if doc is not None:
        for batch in doc["batches"]:
            if any(
                batch.get(k) != request.get(k)
                for k in ("timezone", "units", "transform", "symbol_mapping", "session_open")
            ) or batch.get("source_units") != request.get("source_units", request["units"]):
                raise ValueError("rebuild layout differs from parent")
            for chunk in batch["manifest"]["chunks"]:
                for revision in chunk["revisions"]:
                    cells = _demand_from_json(revision["scope"])
                    if cells & selected and not cells <= selected:
                        raise ValueError(
                            f"rebuild must include complete revision scope ({len(cells)} cells,"
                            f" revision {revision['record']['revision_id']})"
                        )
        retained = {**doc, "batches": list(_requested_batches(doc["batches"], scope - selected))}
        items = _exports(leaf, retained)
    declaration = _check_writer(request, providers[request["provider"]])
    replacing = selected <= scope
    scope = scope | selected
    staging_parent = leaf / "_backfill"
    _check_chain(lib.root, staging_parent.relative_to(lib.root), must_exist=False)
    staging_parent.mkdir(parents=True, exist_ok=True)
    staging = Path(tempfile.mkdtemp(prefix="rebuild-", dir=staging_parent))
    stage = "export"
    try:
        settings = {request["provider"]: {"cache": True}}
        sources = request.get("dal", {}).get("sources", {})
        calendar: dict[str, Any] = (
            {"fixed_calendar": tuple(Path(r) for r in request["fixed_calendar"])}
            if request.get("fixed_calendar")
            else {}
        )
        observed: dict[bytes, datetime] = {}

        def record(record: Any, when: datetime) -> None:
            observed[sha256(_encoded(json.loads(record.to_json()))).digest()] = when

        for index, cell in enumerate(sorted(selected, key=lambda c: (str(c.day), str(c.symbol)))):
            observed.clear()
            assert cell.day is not None  # Required by _scope_from_json.
            with acquisition_observer(record):
                manifest = export_window(
                    request["provider"],
                    request["capability"],
                    start=cell.day,
                    end=cell.day,
                    symbols=[cell.symbol] if cell.symbol is not None else None,
                    interval=cell.interval,
                    providers=providers,
                    provider_settings=settings,
                    sources=sources,
                    lake_dir=staging / str(index),
                    instrument_kind=request.get("instrument_kind"),
                    **calendar,
                )
            _check_export(request, declaration, manifest, frozenset({cell}))
            timestamps = {
                rev["record"]["revision_id"]: observed[sha256(_encoded(rev["record"])).digest()]
                for chunk in manifest["chunks"]
                for rev in chunk["revisions"]
            }
            items.append(_lake_export(request, manifest, timestamps))
        if doc is not None and replacing:
            cut = doc["cutover"]
            policy = Cutover(**{**cut, "day": date.fromisoformat(cut["day"])})
        else:
            policy = Cutover(
                request["market"],
                request["capability"],
                request.get("interval"),
                max(c.day for c in scope if c.day is not None),
                request["source"],
                request["source"],
            )
        stage = "publish or register"
        reg = lib._publish_locked(
            request["source_family"],
            request["market"],
            request["exchange"],
            items,
            scope,
            cutover=policy,
            source=request["source"],
            parent=parent,
        )
        result = {"pin": reg.pin, "parent": parent, "production": reg.production}
        if evidence is not None:
            stage = "catalog evidence"
            _store_catalog_evidence(staging_parent / f"catalog-{reg.pin}.json", evidence)
            result["evidence_sha256"] = sha256(evidence).hexdigest()
        return result
    except Exception as exc:
        current = None
        with suppress(OSError, ValueError):
            current = current_snapshot(leaf)
        raise RebuildError(stage, current) from exc
