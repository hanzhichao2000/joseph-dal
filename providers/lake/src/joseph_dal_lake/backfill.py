"""Explicit, resumable preparation of a single-source local lake leaf."""

from __future__ import annotations

import copy
import inspect
import json
import tempfile
from datetime import date, datetime, timedelta
from hashlib import sha256
from pathlib import Path
from typing import Any

from joseph_dal import (
    AdmissionContext,
    AdmissionRequest,
    ContractBinding,
    admit_capabilities,
    canonical_futures_contract,
    contract_binding_scope,
    discover_batch_providers,
)
from joseph_dal.batch import acquisition_observer
from joseph_dal.coverage import CoverageCell
from joseph_dal.export import _demand_from_json, discover_export_providers, export_window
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
from joseph_dal.schemas import default_registry
from joseph_dal.universe_filter import admitted_catalog
from joseph_dal_lake.library import (
    LakeLibrary,
    _check_chain,
    _check_doc_source,
    _check_reader,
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
            return {"pin": parent, "missing": []}
        if strict_local:
            return {"pin": parent, "missing": planned["batches"]}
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

        def record_acquisition(record: Any, when: datetime) -> None:
            evidence_path.parent.mkdir(parents=True, exist_ok=True)
            _check_chain(lib.root, evidence_path.relative_to(lib.root), must_exist=False)
            evidence = json.loads(evidence_path.read_text()) if evidence_path.exists() else {}
            evidence.setdefault(record.revision_id, when.isoformat())
            _persist(evidence_path, evidence)

        cfg = request.get("dal", {})
        settings = cfg.get("providers", {})
        sources = cfg.get("sources", {})
        providers = None
        pending = []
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
                providers = (
                    research_request.providers
                    if research_request is not None
                    else discover_export_providers(names, provider_settings=settings)
                )
            batch_root.mkdir(parents=True, exist_ok=True)
            _check_chain(lib.root, (batch_root / "export").relative_to(lib.root), must_exist=False)
            export_research = (
                _stage_fixed_catalog(research_request, batch_root / "export")
                if research_request is not None
                else None
            )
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
            logs = [evidence_path]
            if request.get("acquisition_log"):
                logs.append(Path(request["acquisition_log"]))
            timestamps = _acquisition_times(logs, manifest)
            item = LakeExport(
                manifest,
                timestamps,
                request["timezone"],
                request["units"],
                request["transform"],
                request["symbol_mapping"],
                request.get("session_open"),
                request.get("source_units"),
            )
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
            if rosters is not None:
                _check_terms_rows(
                    rows,
                    {c.day: rosters[c.day] for c in batch_cells},
                    request["catalog_binding"]["product"],
                )
            batch_doc = _read_verified_manifest(batch_root, batch_pin)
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
        return {"pin": reg.pin, "missing": []}
