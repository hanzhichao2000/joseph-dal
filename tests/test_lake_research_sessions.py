from datetime import UTC, date, datetime, timedelta

import pytest
from test_export import calendar_provider, providers_map

from joseph_dal import AdmissionContext, AdmissionRequest
from joseph_dal.batch import select_preflight
from joseph_dal.coverage import CoverageCell
from joseph_dal.export import export_window
from joseph_dal.lake_snapshot import Cutover, LakeExport, publish_snapshot
from joseph_dal.row_provider import RowFetchResult, RowProviderSpec
from joseph_dal.row_registration import register_row_provider
from joseph_dal.schemas import default_registry

DAYS = (date(2024, 1, 29), date(2024, 1, 30))
FETCHED = datetime(2024, 2, 1, tzinfo=UTC)
PRODUCT = "CFFEX.IF"
SYMBOLS = ("CFFEX.IF2401", "CFFEX.IF2402")


def research_snapshot(tmp_path, *, empty_first=False):
    cap = "future-contract-catalog"
    clocks = {day: datetime(day.year, day.month, day.day, 9, tzinfo=UTC) for day in DAYS}
    cells = tuple(CoverageCell(cap, day, PRODUCT) for day in DAYS)
    # This list is source evidence, fixed independently of the row construction.
    source_members = {cells[0]: () if empty_first else (SYMBOLS[0],), cells[1]: (SYMBOLS[1],)}
    rows = [
        {
            "day": day,
            "symbol": symbol,
            "product": PRODUCT,
            "listing_date": None,
            "maturity_date": date(2024, 3, 15),
            "multiplier": 300.0,
            "tick_size": 0.2,
            "missing": ["listing_date"],
            "timestamp": clocks[day],
            "known_at": clocks[day],
            "field_known_at": dict.fromkeys(
                ("product", "symbol", "maturity_date", "multiplier", "tick_size"), clocks[day]
            ),
            "availability_basis": "assumed",
            "availability_convention": "synthetic-preopen",
            "historical_known_at": None,
            "fetched_at": FETCHED,
        }
        for day, symbol in zip(DAYS, SYMBOLS, strict=True)
        if not (empty_first and day == DAYS[0])
    ]
    evidence = {
        cell: {
            "source": "fixture-source",
            "receipt_sha256": str(index + 1) * 64,
            "contracts": contracts,
            "fetched_at": FETCHED,
            "availability_convention": "synthetic-preopen",
        }
        for index, (cell, contracts) in enumerate(source_members.items())
    }
    result = RowFetchResult(
        rows,
        covered_empty=frozenset({cells[0]}) if empty_first else frozenset(),
        completeness={cell: clocks[cell.day] for cell in cells},
        catalog_members=source_members,
        research_mode=True,
        catalog_evidence=evidence,
    )
    schema = default_registry().for_capability(cap)
    reg = register_row_provider(
        RowProviderSpec(
            "research-fixture",
            cap,
            schema.fields,
            schema.pit_fields,
            lambda row: CoverageCell(cap, row["day"], row["product"]),
            lambda _: result,
        ),
        registry=default_registry(),
        transports=("file",),
    )
    root = tmp_path / "catalog"
    root.mkdir()
    target = root / "source"
    target.mkdir()
    revision_root = next(reg.provider().acquire(frozenset(cells), target_dir=target))
    calendar = calendar_provider()
    providers = providers_map(calendar) | {reg.provider_id: reg}
    calendar_cells = {CoverageCell("trading-calendar", day, None) for day in DAYS}
    _, cal = select_preflight(
        calendar_cells,
        ["fixture-cal"],
        providers,
        work_dir=tmp_path / "cal-work",
        cache_dir=tmp_path / "cal-cache",
    )
    request = AdmissionRequest(
        demands={cap: set(cells)},
        sources={cap: [reg.provider_id], "trading-calendar": ["fixture-cal"]},
        providers=providers,
        work_dir=tmp_path / "admit",
        revisions={cap: revision_root, "trading-calendar": cal.revisions[0].revision._root},
        read_policy="strict_local",
        context=AdmissionContext(cutoff=clocks[DAYS[-1]]),
        research_catalog_cutoff=clocks[DAYS[-1]],
    )
    calls_before_export = len(calendar.calls)
    doc = export_window(
        reg.provider_id,
        cap,
        start=DAYS[0],
        end=DAYS[-1],
        providers=providers,
        sources={"trading-calendar": ["fixture-cal"]},
        symbols=[PRODUCT],
        lake_dir=root,
        work_dir=tmp_path / "export-work",
        research_request=request,
    )
    assert len(calendar.calls) == calls_before_export
    rid = doc["chunks"][0]["revisions"][0]["record"]["revision_id"]
    pin = publish_snapshot(
        root,
        [LakeExport(doc, {rid: FETCHED}, "UTC", "fraction", "v1", "identity")],
        cells,
        cutover=Cutover("example", cap, None, DAYS[-1], reg.provider_id, reg.provider_id),
        parent=None,
        research_catalog_cutoff=clocks[DAYS[-1]],
    )
    assert len(calendar.calls) == calls_before_export
    return root, pin, clocks


def test_research_snapshot_subset_respects_recorded_and_consumer_cutoffs(tmp_path):
    import hashlib
    import json

    from joseph_dal.lake_snapshot import read_snapshot

    root, pin, clocks = research_snapshot(tmp_path)
    first = CoverageCell("future-contract-catalog", DAYS[0], PRODUCT)
    second = CoverageCell("future-contract-catalog", DAYS[1], PRODUCT)
    assert [
        r["symbol"]
        for r in read_snapshot(root, pin, [first], research_catalog_cutoff=clocks[DAYS[0]])
    ] == [SYMBOLS[0]]
    with pytest.raises(ValueError):
        read_snapshot(root, pin, [first])
    for cell, cutoff in (
        (first, clocks[DAYS[0]] - timedelta(seconds=1)),
        (second, clocks[DAYS[0]]),
        (
            CoverageCell("future-contract-catalog", DAYS[1] + timedelta(days=1), PRODUCT),
            clocks[DAYS[1]],
        ),
    ):
        with pytest.raises(ValueError):
            read_snapshot(root, pin, [cell], research_catalog_cutoff=cutoff)
    # A later consumer cutoff cannot repair a snapshot whose recorded export cutoff
    # is too early for its retained second-session revision.
    doc = json.loads((root / f"{pin}.json").read_text())
    doc["batches"][0]["manifest"]["research_catalog_cutoff"] = clocks[DAYS[0]].isoformat()
    payload = json.dumps(doc, sort_keys=True, separators=(",", ":"), allow_nan=False).encode()
    bad_pin = hashlib.sha256(payload).hexdigest()
    (root / f"{bad_pin}.json").write_bytes(payload)
    with pytest.raises(ValueError):
        read_snapshot(
            root, bad_pin, [second], research_catalog_cutoff=clocks[DAYS[1]] + timedelta(days=1)
        )


def test_fixed_bundle_checks_future_research_scope_at_recorded_cutoff(tmp_path, monkeypatch):
    import json
    from dataclasses import replace

    import joseph_dal_lake

    from joseph_dal import PhysicalMemberDemand, admit_capabilities, write_bundle_manifest
    from joseph_dal.batch import discover_batch_providers
    from joseph_dal.contract_binding import ContractBinding, current_contract_binding
    from joseph_dal.lake_snapshot import current_snapshot
    from joseph_dal.preflight import _cells

    catalog_root, catalog_pin, clocks = research_snapshot(tmp_path)
    cap = "execution-terms"
    schema = default_registry().for_capability(cap)
    term_cells = tuple(CoverageCell(cap, day, None) for day in DAYS)
    physical = dict(zip(DAYS, SYMBOLS, strict=True))
    binding = ContractBinding({(PRODUCT, day): (physical[day],) for day in DAYS})

    def terms_fetch(cells):
        carrier = current_contract_binding()
        assert carrier is not None
        rows = []
        for cell in cells:
            assert carrier.for_day(cell.day) == (physical[cell.day],)
            rows.append(
                dict.fromkeys(schema.fields, 0.0)
                | {
                    "day": cell.day.isoformat(),
                    "symbol": physical[cell.day],
                    "effective_from": cell.day.isoformat(),
                    "effective_to": "2024-12-31",
                    "timestamp": clocks[cell.day],
                    "known_at": clocks[cell.day],
                    "field_known_at": dict.fromkeys(schema.fields, clocks[cell.day]),
                }
            )
        return rows

    terms = register_row_provider(
        RowProviderSpec(
            "terms-example",
            cap,
            schema.fields,
            schema.pit_fields,
            lambda row: CoverageCell(cap, date.fromisoformat(row["day"]), None),
            terms_fetch,
        ),
        registry=default_registry(),
        transports=("file",),
    )
    calendar = calendar_provider()
    providers = providers_map(calendar) | {terms.provider_id: terms}
    terms_root = tmp_path / "terms"
    terms_doc = export_window(
        terms.provider_id,
        cap,
        start=DAYS[0],
        end=DAYS[-1],
        providers=providers,
        sources={"trading-calendar": ["fixture-cal"]},
        lake_dir=terms_root / "export",
        work_dir=tmp_path / "terms-work",
        contract_binding=binding,
    )
    terms_times = {
        entry["record"]["revision_id"]: FETCHED
        for chunk in terms_doc["chunks"]
        for entry in chunk["revisions"]
    }
    terms_pin = publish_snapshot(
        terms_root,
        [LakeExport(terms_doc, terms_times, "UTC", "fraction", "v1", "identity")],
        term_cells,
        cutover=Cutover("example", cap, None, DAYS[-1], terms.provider_id, terms.provider_id),
        parent=None,
    )
    calendar_cap = "trading-calendar"
    calendar_cells = tuple(CoverageCell(calendar_cap, day, None) for day in DAYS)
    calendar_root = tmp_path / "calendar"
    calendar_doc = export_window(
        calendar.provider_id,
        calendar_cap,
        start=DAYS[0],
        end=DAYS[-1],
        providers=providers,
        sources={calendar_cap: [calendar.provider_id]},
        lake_dir=calendar_root / "export",
        work_dir=tmp_path / "calendar-work",
    )
    calendar_times = {
        entry["record"]["revision_id"]: FETCHED
        for chunk in calendar_doc["chunks"]
        for entry in chunk["revisions"]
    }
    calendar_pin = publish_snapshot(
        calendar_root,
        [LakeExport(calendar_doc, calendar_times, "UTC", "boolean", "v1", "identity")],
        calendar_cells,
        cutover=Cutover(
            "example", calendar_cap, None, DAYS[-1], calendar.provider_id, calendar.provider_id
        ),
        parent=None,
    )
    calls_before_replay = list(calendar.calls)
    catalog_cells = tuple(CoverageCell("future-contract-catalog", day, PRODUCT) for day in DAYS)
    roles = {
        "future-contract-catalog": {
            "root": str(catalog_root),
            "pin": catalog_pin,
            "scope": _cells(catalog_cells),
        },
        cap: {"root": str(terms_root), "pin": terms_pin, "scope": _cells(term_cells)},
        calendar_cap: {
            "root": str(calendar_root),
            "pin": calendar_pin,
            "scope": _cells(calendar_cells),
        },
    }
    bundle = write_bundle_manifest(tmp_path / "bundle.json", roles)
    names = {
        "future-contract-catalog": "lake_future_contract_catalog",
        cap: "lake_execution_terms",
        calendar_cap: "lake_trading_calendar",
    }
    settings = {
        names["future-contract-catalog"]: {"root": str(catalog_root), "pin": catalog_pin},
        names[cap]: {"root": str(terms_root), "pin": terms_pin},
        names[calendar_cap]: {"root": str(calendar_root), "pin": calendar_pin},
    }
    readers = discover_batch_providers(
        [joseph_dal_lake],
        provider_ids=set(names.values()),
        schemas=default_registry(),
        provider_settings=settings,
    )
    calendar_request = AdmissionRequest(
        demands={calendar_cap: {calendar_cells[0]}},
        sources={c: [n] for c, n in names.items()},
        providers=readers,
        provider_settings=settings,
        work_dir=tmp_path / "calendar-only",
        manifest=bundle,
        read_policy="strict_local",
    )
    from test_lake_snapshot import track_select

    selects = track_select(monkeypatch)
    calendar_result = admit_capabilities(calendar_request)
    assert next(calendar_result.events(calendar_cap))["is_trading"] is True
    assert "future-contract-catalog" not in calendar_result.capabilities
    assert not calendar_result.physical_member_proofs
    with pytest.raises(ValueError):
        admit_capabilities(
            replace(calendar_request, demands={"future-contract-catalog": {catalog_cells[0]}})
        )
    catalog_cap = catalog_cells[0].capability_id
    for index in (0, 0, 1):
        cutoff = clocks[DAYS[index]]
        catalog_request = replace(
            calendar_request,
            demands={catalog_cap: {catalog_cells[index]}},
            context=AdmissionContext(cutoff=cutoff),
            research_catalog_cutoff=cutoff,
            work_dir=tmp_path / f"catalog-only-{index}",
        )
        assert [
            row["symbol"] for row in admit_capabilities(catalog_request).events(catalog_cap)
        ] == [SYMBOLS[index]]
    # Calendar-only integrity verification warmed the catalog without granting access.
    assert [root for root, _, _ in selects].count(catalog_root) == 1
    # Terms were never demanded. Even unrequested roles must still be checked.
    from joseph_dal import lake_snapshot
    from joseph_dal.lake_snapshot import recheck_identity

    acquisition = next((terms_root / "objects").glob("*/acquisition.txt"))
    original = acquisition.read_bytes()
    acquisition.write_bytes(b"invalid")
    with pytest.raises(ValueError, match="changed"):
        admit_capabilities(catalog_request)
    with pytest.raises(ValueError, match="changed since verification"):
        recheck_identity(terms_root, terms_pin)
    acquisition.write_bytes(original)
    lake_snapshot._clear_snapshot_pure_cache()
    lake_snapshot._clear_identity_cache()
    ordinary_bundle = write_bundle_manifest(
        tmp_path / "ordinary.json", {calendar_cap: roles[calendar_cap]}
    )
    ordinary = replace(
        calendar_request,
        manifest=ordinary_bundle,
        sources={calendar_cap: [names[calendar_cap]]},
        providers={names[calendar_cap]: readers[names[calendar_cap]]},
        provider_settings={names[calendar_cap]: settings[names[calendar_cap]]},
        work_dir=tmp_path / "ordinary-calendar",
    )
    assert next(admit_capabilities(ordinary).events(calendar_cap))["is_trading"] is True
    with pytest.raises(ValueError, match="member proof"):
        admit_capabilities(
            replace(
                calendar_request,
                demands={cap: {term_cells[0]}},
                context=AdmissionContext(instrument_kind="futures", cutoff=clocks[DAYS[0]]),
            )
        )
    requests = []
    for day, symbol, cell in zip(DAYS, SYMBOLS, term_cells, strict=True):
        demand = PhysicalMemberDemand(day, PRODUCT, symbol, clocks[day])
        request = AdmissionRequest(
            demands={cap: {cell}},
            sources={c: [n] for c, n in names.items()},
            providers=readers,
            provider_settings=settings,
            work_dir=tmp_path / f"work-{day}",
            manifest=bundle,
            read_policy="strict_local",
            context=AdmissionContext(instrument_kind="futures", cutoff=clocks[day]),
            research_catalog_cutoff=clocks[day],
            physical_member_demands=(demand,),
        )
        requests.append(request)
        admitted = admit_capabilities(request)
        proof = admitted.physical_member_proofs[(day, PRODUCT, symbol, clocks[day])]
        assert proof.symbol == symbol and proof.decision_cutoff == clocks[day]
        assert [row["symbol"] for row in admitted.events(cap)] == [symbol]
    for research_cutoff in (None, clocks[DAYS[0]]):
        for manual_binding in (None, binding):
            with pytest.raises(ValueError, match="member proof"):
                admit_capabilities(
                    replace(
                        requests[0],
                        research_catalog_cutoff=research_cutoff,
                        physical_member_demands=(),
                        context=replace(requests[0].context, contract_binding=manual_binding),
                    )
                )
    ordinary_terms = write_bundle_manifest(tmp_path / "ordinary-terms.json", {cap: roles[cap]})
    unbound = replace(
        requests[0],
        manifest=ordinary_terms,
        sources={cap: [names[cap]]},
        providers={names[cap]: readers[names[cap]]},
        provider_settings={names[cap]: settings[names[cap]]},
        research_catalog_cutoff=None,
        physical_member_demands=(),
        context=replace(requests[0].context, contract_binding=binding),
    )
    assert [row["symbol"] for row in admit_capabilities(unbound).events(cap)] == [SYMBOLS[0]]
    early = clocks[DAYS[0]] - timedelta(seconds=1)
    with pytest.raises(ValueError):
        admit_capabilities(
            replace(
                requests[0],
                research_catalog_cutoff=early,
                context=AdmissionContext(instrument_kind="futures", cutoff=early),
                physical_member_demands=(
                    PhysicalMemberDemand(DAYS[0], PRODUCT, SYMBOLS[0], early),
                ),
            )
        )
    with pytest.raises(ValueError):
        admit_capabilities(replace(requests[0], research_catalog_cutoff=None))
    missing_roles = dict(roles)
    missing_roles["future-contract-catalog"] = dict(
        roles["future-contract-catalog"], scope=_cells({catalog_cells[0]})
    )
    missing = write_bundle_manifest(tmp_path / "missing.json", missing_roles)
    with pytest.raises(ValueError, match="outside manifest scope"):
        admit_capabilities(replace(requests[1], manifest=missing))
    catalog_doc = json.loads((catalog_root / f"{catalog_pin}.json").read_text())
    object_root = (
        catalog_root / catalog_doc["batches"][0]["manifest"]["chunks"][0]["revisions"][0]["root"]
    )
    proof_file = object_root / "catalog-members.json"
    altered = json.loads(proof_file.read_text())
    altered["entries"][1]["receipt_sha256"] = "f" * 64
    proof_file.write_text(json.dumps(altered))
    lake_snapshot._clear_snapshot_pure_cache()
    lake_snapshot._clear_identity_cache()
    with pytest.raises(ValueError):
        admit_capabilities(requests[0])
    with pytest.raises(ValueError):
        admit_capabilities(calendar_request)
    assert list(calendar.calls) == calls_before_replay
    assert current_snapshot(catalog_root) == catalog_pin


def test_multi_day_research_receipt_bundle_limits_consumption_not_integrity(tmp_path):
    import json
    from dataclasses import replace

    from test_physical_member import _request

    from joseph_dal import admit_capabilities, role_from_preflight_manifest, write_bundle_manifest
    from joseph_dal.contract_binding import ContractBinding
    from joseph_dal.row_store import CATALOG_MEMBERS_PATH

    root, _, clocks = research_snapshot(tmp_path)
    source_root = next((root / "source").iterdir())
    cap = "future-contract-catalog"
    cells = frozenset(CoverageCell(cap, day, PRODUCT) for day in DAYS)
    schema = default_registry().for_capability(cap)
    calls = []

    def forbidden_fetch(_):
        calls.append("fetch")
        raise AssertionError("offline replay must not fetch")

    reg = register_row_provider(
        RowProviderSpec(
            "research-fixture",
            cap,
            schema.fields,
            schema.pit_fields,
            lambda row: CoverageCell(cap, row["day"], row["product"]),
            forbidden_fetch,
        ),
        registry=default_registry(),
        transports=("file",),
    )
    calendar = calendar_provider()
    providers = providers_map(calendar) | {reg.provider_id: reg}
    cal_cap = "trading-calendar"
    cal_cells = frozenset(CoverageCell(cal_cap, day, None) for day in DAYS)
    _, cal = select_preflight(cal_cells, ["fixture-cal"], providers, work_dir=tmp_path / "cal2")
    calendar_root = cal.revisions[0].revision._root
    calls_before = list(calendar.calls)
    base = AdmissionRequest(
        demands={cap: cells},
        sources={cap: [reg.provider_id], cal_cap: ["fixture-cal"]},
        providers=providers,
        work_dir=tmp_path / "receipt-full",
        read_policy="strict_local",
        revisions={cap: source_root, cal_cap: calendar_root},
        context=AdmissionContext(cutoff=clocks[DAYS[-1]]),
        research_catalog_cutoff=clocks[DAYS[-1]],
    )
    full = admit_capabilities(base)
    cal_result = admit_capabilities(
        replace(
            base,
            demands={cal_cap: cal_cells},
            research_catalog_cutoff=None,
            context=AdmissionContext(),
            work_dir=tmp_path / "receipt-calendar-full",
        )
    )
    roles = {
        cap: role_from_preflight_manifest(full.capability(cap).result.manifest),
        cal_cap: role_from_preflight_manifest(cal_result.capability(cal_cap).result.manifest),
    }
    bundle = write_bundle_manifest(tmp_path / "receipts.json", roles)
    first = frozenset({CoverageCell(cap, DAYS[0], PRODUCT)})
    last = frozenset({CoverageCell(cap, DAYS[-1], PRODUCT)})
    for role_bundle in (None, bundle):
        request = replace(
            base,
            demands={cap: first},
            context=AdmissionContext(cutoff=clocks[DAYS[0]]),
            research_catalog_cutoff=clocks[DAYS[0]],
            manifest=role_bundle,
            revisions={} if role_bundle else base.revisions,
            work_dir=tmp_path / ("bundle-first" if role_bundle else "revision-first"),
        )
        assert [r["symbol"] for r in admit_capabilities(request).events(cap)] == [SYMBOLS[0]]
        with pytest.raises(ValueError):
            admit_capabilities(replace(request, research_catalog_cutoff=None))
        early = clocks[DAYS[0]] - timedelta(seconds=1)
        with pytest.raises(ValueError):
            admit_capabilities(
                replace(
                    request, context=AdmissionContext(cutoff=early), research_catalog_cutoff=early
                )
            )
        with pytest.raises(ValueError):
            list(admit_capabilities(replace(request, demands={cap: last})).events(cap))
        assert [
            r["symbol"]
            for r in admit_capabilities(
                replace(
                    request,
                    demands={cap: last},
                    context=AdmissionContext(cutoff=clocks[DAYS[-1]]),
                    research_catalog_cutoff=clocks[DAYS[-1]],
                )
            ).events(cap)
        ] == [SYMBOLS[-1]]
    calendar_req = replace(
        base,
        demands={cal_cap: cal_cells},
        manifest=bundle,
        revisions={},
        research_catalog_cutoff=None,
        context=AdmissionContext(),
    )
    assert len(list(admit_capabilities(calendar_req).events(cal_cap))) == 2
    other = tmp_path / "other-terms"
    other.mkdir()
    terms_req, _ = _request(other)
    terms_roles = json.loads(terms_req.manifest.path.read_text())["roles"]
    terms_roles[cap] = roles[cap]
    terms_bundle = write_bundle_manifest(tmp_path / "terms-receipt.json", terms_roles)
    no_proof = replace(
        terms_req,
        manifest=terms_bundle,
        read_policy="strict_local",
        physical_member_demands=(),
        sources=dict(terms_req.sources) | {cap: [reg.provider_id]},
        providers=dict(terms_req.providers) | {reg.provider_id: reg},
    )
    for binding in (None, ContractBinding({(PRODUCT, DAYS[0]): (SYMBOLS[0],)})):
        with pytest.raises(ValueError, match="member proof"):
            admit_capabilities(
                replace(no_proof, context=replace(no_proof.context, contract_binding=binding))
            )
    (source_root / CATALOG_MEMBERS_PATH).write_text("{}")
    for request in (calendar_req, base):
        with pytest.raises(ValueError):
            admit_capabilities(request)
    assert list(calendar.calls) == calls_before and not calls


def test_split_research_revisions_ignore_future_coverage_but_verify_integrity(tmp_path):
    from dataclasses import replace

    from joseph_dal import admit_capabilities
    from joseph_dal.row_store import CATALOG_MEMBERS_PATH
    from joseph_dal.verify import admit_receipt_file

    root, _, clocks = research_snapshot(tmp_path)
    original = next((root / "source").iterdir())
    revision = admit_receipt_file(original, "receipt.json")
    cap = "future-contract-catalog"
    cells = tuple(CoverageCell(cap, day, PRODUCT) for day in DAYS)
    schema = default_registry().for_capability(cap)
    seen = []
    result = {}

    def fetch(requested):
        seen.append(requested)
        cell = next(iter(requested))
        return result[cell]

    reg = register_row_provider(
        RowProviderSpec(
            "research-fixture",
            cap,
            schema.fields,
            schema.pit_fields,
            lambda row: CoverageCell(cap, row["day"], row["product"]),
            fetch,
        ),
        registry=default_registry(),
        transports=("file",),
    )
    rows = list(
        reg.provider.iter_research_catalog(
            revision, cells=frozenset(cells), cutoff=clocks[DAYS[-1]]
        )
    )
    roots = []
    for index, cell in enumerate(cells):
        row = next(row for event_cell, _, row in rows if event_cell == cell)
        members = (SYMBOLS[index],)
        result[cell] = RowFetchResult(
            [row],
            completeness={cell: clocks[cell.day]},
            catalog_members={cell: members},
            research_mode=True,
            catalog_evidence={
                cell: {
                    "source": "fixture-source",
                    "receipt_sha256": str(index + 1) * 64,
                    "contracts": members,
                    "fetched_at": FETCHED,
                    "availability_convention": "synthetic-preopen",
                }
            },
        )
        target = tmp_path / f"split-{index}"
        target.mkdir()
        roots.append(next(reg.provider().acquire(frozenset({cell}), target_dir=target)))
    calls_before = len(seen)
    request = AdmissionRequest(
        demands={cap: {cells[0]}},
        sources={cap: [reg.provider_id]},
        providers={reg.provider_id: reg},
        work_dir=tmp_path / "split-work",
        revisions={cap: roots},
        read_policy="strict_local",
        context=AdmissionContext(cutoff=clocks[DAYS[0]]),
        research_catalog_cutoff=clocks[DAYS[0]],
    )
    for pinned in (roots, roots[::-1]):
        current = replace(request, revisions={cap: pinned})
        assert [r["symbol"] for r in admit_capabilities(current).events(cap)] == [SYMBOLS[0]]
        with pytest.raises(ValueError):
            admit_capabilities(replace(current, research_catalog_cutoff=None))
        with pytest.raises(ValueError):
            admit_capabilities(replace(current, demands={cap: {cells[1]}}))
        early = clocks[DAYS[0]] - timedelta(seconds=1)
        with pytest.raises(ValueError):
            admit_capabilities(
                replace(
                    current, context=AdmissionContext(cutoff=early), research_catalog_cutoff=early
                )
            )
        assert [
            r["symbol"]
            for r in admit_capabilities(
                replace(
                    current,
                    demands={cap: {cells[1]}},
                    context=AdmissionContext(cutoff=clocks[DAYS[1]]),
                    research_catalog_cutoff=clocks[DAYS[1]],
                )
            ).events(cap)
        ] == [SYMBOLS[1]]
    (roots[1] / CATALOG_MEMBERS_PATH).write_text("{}")
    for pinned in (roots, roots[::-1]):
        with pytest.raises(ValueError):
            admit_capabilities(replace(request, revisions={cap: pinned}))
    assert len(seen) == calls_before


@pytest.mark.parametrize("empty_first", [True, False])
def test_research_cache_rechecks_cutoffs_and_isolates_results(tmp_path, monkeypatch, empty_first):
    from test_lake_snapshot import track_select

    from joseph_dal.lake_admission import LakeRows
    from joseph_dal.lake_snapshot import _verify_research_snapshot_scope

    root, pin, clocks = research_snapshot(tmp_path, empty_first=empty_first)
    calls = track_select(monkeypatch)
    cell = CoverageCell("future-contract-catalog", DAYS[0], PRODUCT)
    demand = frozenset({cell})
    cutoff = clocks[DAYS[0]]
    fetch = LakeRows(root, pin, cutoff)
    first = fetch(demand)
    first.catalog_evidence[cell]["receipt_sha256"] = "forged"
    first.completeness.clear()
    if not empty_first:
        first.rows[0]["field_known_at"].clear()
    full, _ = _verify_research_snapshot_scope(root, pin)
    assert len(full) == 2
    full.clear()
    again = LakeRows(root, pin, cutoff + timedelta(seconds=1))(demand)
    assert again.catalog_evidence[cell]["receipt_sha256"] == "1" * 64
    assert again.completeness == {cell: cutoff}
    if empty_first:
        assert again.covered_empty == demand and not again.rows
    else:
        assert again.rows[0]["field_known_at"]["symbol"] == cutoff
    for invalid in (None, cutoff.replace(tzinfo=None), cutoff - timedelta(seconds=1)):
        with pytest.raises(ValueError):
            LakeRows(root, pin, invalid)(demand)
    assert len(calls) == 1


@pytest.mark.parametrize("damage", ["replace", "missing", "directory", "members"])
def test_research_cache_checks_all_objects(tmp_path, damage):
    from shutil import copytree

    from joseph_dal.lake_snapshot import read_snapshot, recheck_identity

    root, pin, clocks = research_snapshot(tmp_path)
    other = copytree(root, tmp_path / "other")
    cell = CoverageCell("future-contract-catalog", DAYS[0], PRODUCT)

    def read(path):
        return read_snapshot(path, pin, [cell], research_catalog_cutoff=clocks[DAYS[0]])

    expected = read(root)
    obj = next((root / "objects").iterdir())
    if damage == "directory":
        obj.rename(root / "old")
        copytree(root / "old", obj)
    elif damage == "members":
        (obj / "catalog-members.json").write_text("{}")
    elif damage == "missing":
        next((obj / "partitions").rglob("*.parquet")).unlink()
    else:
        path = obj / "receipt.json"
        replacement = obj / "replacement"
        replacement.write_bytes(path.read_bytes())
        replacement.replace(path)
    assert read(other) == expected
    with pytest.raises(ValueError, match="changed"):
        read(root)
    with pytest.raises(ValueError, match="changed since verification"):
        recheck_identity(root, pin)


def test_research_cache_detects_change_during_consumer_check(tmp_path, monkeypatch):
    from joseph_dal import row_store
    from joseph_dal.lake_snapshot import read_snapshot, recheck_identity

    root, pin, clocks = research_snapshot(tmp_path)
    cell = CoverageCell("future-contract-catalog", DAYS[0], PRODUCT)
    cutoff = clocks[DAYS[0]]
    assert read_snapshot(root, pin, [cell], research_catalog_cutoff=cutoff)
    original = row_store.iter_research_catalog

    def change_after_check(*args, **kwargs):
        yield from original(*args, **kwargs)
        next((root / "objects").glob("*/acquisition.txt")).write_text("changed")

    monkeypatch.setattr(row_store, "iter_research_catalog", change_after_check)
    with pytest.raises(ValueError, match="changed during authorization"):
        read_snapshot(root, pin, [cell], research_catalog_cutoff=cutoff)
    with pytest.raises(ValueError, match="changed since verification"):
        recheck_identity(root, pin)


def test_oversized_catalog_scope_does_not_grant_row_access(tmp_path, monkeypatch):
    from test_lake_snapshot import track_select

    from joseph_dal import lake_snapshot
    from joseph_dal.lake_admission import LakeRows

    root, pin, clocks = research_snapshot(tmp_path)
    monkeypatch.setattr(lake_snapshot, "_PURE_CACHE_MAX_ROWS", 1)
    calls = track_select(monkeypatch)
    cutoff = clocks[DAYS[0]]
    cell = CoverageCell("future-contract-catalog", DAYS[0], PRODUCT)
    demand = frozenset({cell})
    for _ in range(2):
        full, _ = lake_snapshot._verify_research_snapshot_scope(root, pin, populate_cache=True)
        assert full[cell] == cutoff
        full.clear()
    assert len(calls) == 1
    with pytest.raises(ValueError):
        LakeRows(root, pin, cutoff - timedelta(seconds=1))(demand)
    first = LakeRows(root, pin, cutoff)(demand)
    first.catalog_evidence[cell]["receipt_sha256"] = "forged"
    first.rows[0]["field_known_at"].clear()
    again = LakeRows(root, pin, cutoff)(demand)
    assert again.catalog_evidence[cell]["receipt_sha256"] == "1" * 64
    assert again.rows[0]["field_known_at"]["symbol"] == cutoff


@pytest.mark.parametrize("empty_first", [True, False])
def test_personal_research_restore_projects_original_catalog(tmp_path, monkeypatch, empty_first):
    from joseph_dal import lake_snapshot, verify_cache
    from joseph_dal.lake_admission import LakeRows

    root, pin, clocks = research_snapshot(tmp_path, empty_first=empty_first)
    monkeypatch.setenv("JOSEPH_DAL_PERSONAL_RESEARCH", "1")
    monkeypatch.setenv("JOSEPH_DAL_VERIFY_CACHE", str(tmp_path / "cache"))
    day = DAYS[0]
    demand = frozenset({CoverageCell("future-contract-catalog", day, PRODUCT)})
    cutoff = clocks[day]
    with verify_cache.personal_replay("a" * 64):
        lake_snapshot._verify_research_snapshot_scope(root, pin, populate_cache=True)
        cold = LakeRows(root, pin, cutoff)(demand)
        lake_snapshot._clear_snapshot_pure_cache()
        monkeypatch.setattr(lake_snapshot, "_snapshot_identities", lambda *a: pytest.fail("rescan"))
        with pytest.raises(ValueError, match="cutoff|late"):
            LakeRows(root, pin, cutoff - timedelta(seconds=1))(demand)
        restored = LakeRows(root, pin, cutoff)(demand)
        assert repr(restored.rows) == repr(cold.rows)
        assert restored.catalog_evidence == cold.catalog_evidence


def test_research_catalog_parse_is_local_to_verified_bytes(tmp_path, monkeypatch):
    from joseph_dal import row_store, verify
    from joseph_dal.lake_admission import LakeRows

    root, pin, clocks = research_snapshot(tmp_path)
    cell = CoverageCell("future-contract-catalog", DAYS[0], PRODUCT)
    cells = frozenset({cell})
    cutoff = clocks[DAYS[0]]
    fetch = LakeRows(root, pin, cutoff)
    reads, parses = [], []
    read = verify.AdmittedRevision.read_bytes
    parse = row_store._parse_catalog_evidence

    def counted_read(reader, path):
        data = read(reader, path)
        if path == row_store.CATALOG_MEMBERS_PATH:
            reads.append(data)
        return data

    def counted_parse(reader, data):
        parses.append(data)
        return parse(reader, data)

    monkeypatch.setattr(verify.AdmittedRevision, "read_bytes", counted_read)
    monkeypatch.setattr(row_store, "_parse_catalog_evidence", counted_parse)
    first = fetch(cells)
    assert len(parses) == 1 < len(reads)
    first.catalog_evidence[cell].clear()
    reads.clear()
    parses.clear()
    assert fetch(cells).catalog_evidence[cell]["receipt_sha256"] == "1" * 64
    assert len(parses) == 1 and len(reads) == 2
    with pytest.raises(ValueError, match="late"):
        LakeRows(root, pin, cutoff - timedelta(seconds=1))(cells)
    assert len(parses) == 2
    reads.clear()
    parses.clear()
    monkeypatch.setenv("JOSEPH_DAL_FULL_VERIFICATION", "1")
    assert fetch(cells).catalog_evidence[cell]["receipt_sha256"] == "1" * 64
    assert parses == reads and len(parses) > 1


def test_catalog_parse_rechecks_unselected_receipt_and_changed_bytes(tmp_path, monkeypatch):
    from dataclasses import replace

    from joseph_dal import lake_snapshot, row_store, verify
    from joseph_dal.lake_admission import LakeRows

    root, pin, clocks = research_snapshot(tmp_path)
    cell = CoverageCell("future-contract-catalog", DAYS[0], PRODUCT)
    cells = frozenset({cell})
    cutoff = clocks[DAYS[0]]
    fetch = LakeRows(root, pin, cutoff)
    assert fetch(cells).rows
    entry = lake_snapshot._cached_snapshot(
        lake_snapshot._capability_key(root, pin, cell.capability_id)
    )
    (receipt,) = entry.receipts
    unchosen = replace(receipt, chosen=frozenset())
    both = replace(entry, receipts=(receipt, unchosen))
    calls = []
    authorize = lake_snapshot._ResearchReceipt.authorize

    def record(self, revision, requested, when):
        calls.append(self)
        return authorize(self, revision, requested, when)

    monkeypatch.setattr(lake_snapshot._ResearchReceipt, "authorize", record)
    with row_store._catalog_parse_scope():
        evidence = {}
        both.authorize(cells, cutoff, evidence)
        assert calls == [receipt, unchosen]
        assert evidence[cell]["receipt_sha256"] == "1" * 64
        with pytest.raises(ValueError, match="late"):
            replace(entry, receipts=(unchosen,)).authorize(cells, cutoff - timedelta(seconds=1), {})

    read = verify.AdmittedRevision.read_bytes
    seen = []

    def changed(reader, path):
        data = read(reader, path)
        if path == row_store.CATALOG_MEMBERS_PATH:
            seen.append(path)
            if len(seen) == 2:
                return b"{}"
        return data

    monkeypatch.setattr(verify.AdmittedRevision, "read_bytes", changed)
    with pytest.raises(ValueError, match="source evidence"):
        fetch(cells)
