from dataclasses import replace
from datetime import datetime, timedelta
from pathlib import Path

import joseph_dal_lake
import pytest
from test_futures_schema import DAY, STAMP
from test_v2_export import snapshot

from joseph_dal import (
    AdmissionContext,
    AdmissionError,
    AdmissionRequest,
    ContractBinding,
    CoverageCell,
    PhysicalMemberDemand,
    admit_capabilities,
    contract_binding_scope,
    write_bundle_manifest,
)
from joseph_dal.batch import discover_batch_providers
from joseph_dal.preflight import _cells
from joseph_dal.schemas import default_registry


def _clocked_catalog_row():
    from test_futures_schema import catalog_row

    row = catalog_row()
    row["field_known_at"] = dict.fromkeys(
        ("product", "symbol", "listing_date", "maturity_date", "multiplier", "tick_size"), STAMP
    )
    return row


def _catalog_snapshot(root, row):
    from test_export import calendar_provider, providers_map
    from test_futures_schema import provider

    from joseph_dal.export import export_window
    from joseph_dal.lake_snapshot import Cutover, LakeExport, publish_snapshot
    from joseph_dal.row_provider import RowFetchResult

    cap = "future-contract-catalog"
    full_row = dict(row) | {"subject": "CFFEX.IF"}
    cell = CoverageCell(cap, DAY, "CFFEX.IF")
    schema = default_registry().for_capability(cap)

    def fetch(cells):
        return RowFetchResult([full_row], completeness={cell: STAMP})

    reg = provider(schema, cell, fetch)
    doc = export_window(
        reg.provider_id,
        cap,
        start=DAY,
        end=DAY,
        providers=providers_map(calendar_provider()) | {reg.provider_id: reg},
        symbols=["CFFEX.IF"],
        sources={"trading-calendar": ["fixture-cal"]},
        lake_dir=root / "batch",
    )
    revision = doc["chunks"][0]["revisions"][0]
    pin = publish_snapshot(
        root,
        [
            LakeExport(
                doc,
                {revision["record"]["revision_id"]: STAMP},
                "UTC",
                "fraction",
                "v1",
                "identity",
            )
        ],
        [cell],
        cutover=Cutover("test", cap, None, DAY, reg.provider_id, "later"),
        parent=None,
    )
    return pin, cell


def _request(tmp_path: Path):
    roles = {}
    settings = {}
    sources = {}
    for cap in ("future-contract-catalog", "execution-terms"):
        root = tmp_path / cap
        if cap == "future-contract-catalog":
            pin, cell = _catalog_snapshot(root, _clocked_catalog_row())
        else:
            pin, cell = snapshot(root, cap)
        provider = "lake_" + cap.replace("-", "_")
        roles[cap] = {"root": str(root), "pin": pin, "scope": _cells({cell})}
        settings[provider] = {"root": str(root), "pin": pin}
        sources[cap] = [provider]
    providers = discover_batch_providers(
        [joseph_dal_lake],
        provider_ids=set(settings),
        schemas=default_registry(),
        provider_settings=settings,
    )
    ref = write_bundle_manifest(tmp_path / "bundle.json", roles)
    cutoff = STAMP + timedelta(hours=1)
    demand = PhysicalMemberDemand(DAY, "CFFEX.IF", "CFFEX.IF2401", cutoff)
    req = AdmissionRequest(
        demands={"execution-terms": {CoverageCell("execution-terms", DAY, None)}},
        sources=sources,
        providers=providers,
        provider_settings=settings,
        work_dir=tmp_path / "admit",
        cache_dir=tmp_path / "cache",
        manifest=ref,
        context=AdmissionContext(instrument_kind="futures"),
        physical_member_demands=(demand,),
    )
    return req, demand


def test_member_proof_and_terms_projection(tmp_path):
    req, member = _request(tmp_path)
    outer = ContractBinding({("CFFEX.IC", DAY): ("CFFEX.IC2401",)})
    with contract_binding_scope(outer):
        result = admit_capabilities(req)
        rows = list(result.events("execution-terms"))
    proof = result.physical_member_proofs[
        (member.day, member.product, member.symbol, member.cutoff)
    ]
    assert (proof.symbol, proof.multiplier, proof.tick_size) == (member.symbol, 300.0, 0.2)
    assert set(proof.field_clocks) == {
        "symbol",
        "product",
        "listing_date",
        "maturity_date",
        "multiplier",
        "tick_size",
    }
    assert all(value <= member.cutoff for value in proof.field_clocks.values())
    assert [row["symbol"] for row in rows] == [member.symbol]
    assert "future-contract-catalog" not in result.capabilities
    assert result.derived_demands == {}


def test_invalid_member_requests_fail_closed(tmp_path):
    req, member = _request(tmp_path)
    with pytest.raises(AdmissionError, match="duplicate physical member"):
        admit_capabilities(replace(req, physical_member_demands=(member, member)))
    with pytest.raises(AdmissionError, match="requires manifest"):
        admit_capabilities(replace(req, manifest=None))
    with pytest.raises(AdmissionError, match="caller contract_binding"):
        admit_capabilities(
            replace(
                req,
                context=AdmissionContext(
                    contract_binding=ContractBinding({("CFFEX.IF", DAY): (member.symbol,)})
                ),
            )
        )
    with pytest.raises(ValueError, match="timezone-aware"):
        PhysicalMemberDemand(DAY, "CFFEX.IF", "CFFEX.IF2401", datetime(2024, 1, 3, 9))
    with pytest.raises(ValueError, match="canonical contract"):
        PhysicalMemberDemand(DAY, "CFFEX.IF", "CFFEX.IC2401", STAMP)


def test_member_cutoff_does_not_relax_context(tmp_path):
    req, member = _request(tmp_path)
    with pytest.raises(AdmissionError, match="cannot exceed admission cutoff"):
        admit_capabilities(
            replace(req, context=AdmissionContext(cutoff=member.cutoff - timedelta(seconds=1)))
        )


@pytest.mark.parametrize(
    ("field", "bad"),
    [
        ("multiplier", None),
        ("multiplier", 0),
        ("multiplier", True),
        ("tick_size", -1),
        ("tick_size", float("nan")),
        ("tick_size", False),
    ],
)
def test_catalog_economic_fields_are_required_positive_and_finite(field, bad):
    from test_futures_schema import catalog_row

    from joseph_dal.physical_member import _proof

    member = PhysicalMemberDemand(DAY, "CFFEX.IF", "CFFEX.IF2401", STAMP)
    row = catalog_row()
    row[field] = bad
    with pytest.raises(ValueError, match=field):
        _proof(member, row, "fixture", "r1", "digest")


@pytest.mark.parametrize(
    "field", ["product", "symbol", "listing_date", "maturity_date", "multiplier", "tick_size"]
)
def test_member_requires_timely_source_clock_for_every_field(field):
    from test_futures_schema import catalog_row

    from joseph_dal.physical_member import _proof

    member = PhysicalMemberDemand(DAY, "CFFEX.IF", "CFFEX.IF2401", STAMP)
    row = catalog_row()
    row["field_known_at"] = dict.fromkeys(
        ("product", "symbol", "listing_date", "maturity_date", "multiplier", "tick_size"), STAMP
    )
    row["field_known_at"][field] = STAMP + timedelta(seconds=1)
    with pytest.raises(ValueError, match="unavailable|late"):
        _proof(member, row, "fixture", "r1", "digest")
    del row["field_known_at"][field]
    row.pop("known_at")
    with pytest.raises(ValueError, match="explicit|missing"):
        _proof(member, row, "fixture", "r1", "digest")


def _with_multiple_terms(tmp_path, req, late_selected=False):
    import json

    from test_futures_schema import terms_row
    from test_manifest_replay import _seed_revision

    from joseph_dal import role_from_preflight_manifest

    first = terms_row()
    second = terms_row() | {"symbol": "CFFEX.IC2401"}
    if late_selected:
        first["known_at"] = first["timestamp"] = STAMP + timedelta(hours=2)
    reg, terms_manifest = _seed_revision(
        tmp_path,
        "physical-terms",
        "execution-terms",
        [first, second],
        {CoverageCell("execution-terms", DAY, None)},
    )
    roles = json.loads(Path(req.manifest.path).read_text())["roles"]
    roles["execution-terms"] = role_from_preflight_manifest(terms_manifest)
    ref = write_bundle_manifest(tmp_path / "bundle-multi.json", roles)
    sources = dict(req.sources) | {"execution-terms": [reg.provider_id]}
    providers = dict(req.providers) | {reg.provider_id: reg}
    return replace(req, manifest=ref, sources=sources, providers=providers)


def test_member_terms_do_not_disclose_unrequested_contract(tmp_path):
    req, member = _request(tmp_path)
    result = admit_capabilities(_with_multiple_terms(tmp_path, req))
    assert [row["symbol"] for row in result.events("execution-terms")] == [member.symbol]
    assert len(result.physical_member_proofs) == 1
    assert [row["symbol"] for _, row in result.iter_events("execution-terms")] == [member.symbol]
    stream = result.stream("execution-terms")
    try:
        assert stream.next()["symbol"] == member.symbol
        assert stream.peek() is None
    finally:
        stream.close()
    with pytest.raises(TypeError):
        result.physical_member_proofs[
            (member.day, member.product, member.symbol, member.cutoff)
        ] = None
    proof = next(iter(result.physical_member_proofs.values()))
    with pytest.raises(TypeError):
        proof.field_clocks["symbol"] = member.cutoff


def test_selected_member_rejects_terms_after_its_cutoff(tmp_path):
    req, _ = _request(tmp_path)
    with pytest.raises(AdmissionError, match="terms verification failed.*late"):
        admit_capabilities(_with_multiple_terms(tmp_path, req, late_selected=True))


@pytest.mark.parametrize("fault", ["missing", "duplicate", "out_of_scope"])
def test_catalog_member_must_be_unique_and_in_fixed_role_scope(tmp_path, monkeypatch, fault):
    from joseph_dal import lake_snapshot

    req, member = _request(tmp_path)
    original = lake_snapshot._snapshot_inputs

    def alter(root, pin, scope):
        rows, clocks, empty = original(root, pin, scope)
        if root.name == "future-contract-catalog":
            if fault == "missing":
                rows = []
            elif fault == "duplicate":
                rows = rows + [dict(rows[0])]
        return rows, clocks, empty

    if fault == "out_of_scope":
        from datetime import date

        member = PhysicalMemberDemand(
            date(2024, 1, 4), member.product, member.symbol, member.cutoff
        )
        req = replace(req, physical_member_demands=(member,))
    else:
        monkeypatch.setattr(lake_snapshot, "_snapshot_inputs", alter)
    with pytest.raises(AdmissionError, match="missing or duplicated|outside manifest scope"):
        admit_capabilities(req)


def _with_receipt_catalog(tmp_path, req):
    import json

    from test_futures_schema import provider

    from joseph_dal import role_from_preflight_manifest
    from joseph_dal.batch import select_preflight

    cap = "future-contract-catalog"
    cell = CoverageCell(cap, DAY, "CFFEX.IF")
    reg = provider(
        default_registry().for_capability(cap), cell, lambda cells: [_clocked_catalog_row()]
    )
    _, admitted = select_preflight(
        {cell},
        [reg.provider_id],
        {reg.provider_id: reg},
        work_dir=tmp_path / "receipt-cat-work",
        cache_dir=tmp_path / "receipt-cat-cache",
        persist_manifest=True,
    )
    roles = json.loads(Path(req.manifest.path).read_text())["roles"]
    roles[cap] = role_from_preflight_manifest(admitted.manifest)
    ref = write_bundle_manifest(tmp_path / "bundle-receipt.json", roles)
    sources = dict(req.sources) | {cap: [reg.provider_id]}
    providers = dict(req.providers) | {reg.provider_id: reg}
    return replace(req, manifest=ref, sources=sources, providers=providers), admitted


def test_fixed_receipt_catalog_member_proof(tmp_path):
    req, member = _request(tmp_path)
    request, _ = _with_receipt_catalog(tmp_path, req)
    result = admit_capabilities(request)
    proof = result.physical_member_proofs[
        (member.day, member.product, member.symbol, member.cutoff)
    ]
    assert proof.symbol == member.symbol and proof.multiplier == 300.0 and proof.tick_size == 0.2
    assert [row["symbol"] for row in result.events("execution-terms")] == [member.symbol]


def test_fixed_receipt_rejects_corrupted_content(tmp_path):
    req, _ = _request(tmp_path)
    request, admitted = _with_receipt_catalog(tmp_path, req)
    revision = admitted.revisions[0].revision
    target = Path(admitted.manifest["revisions"][0]["root"]) / revision.record.files[0].path
    target.write_bytes(target.read_bytes() + b"tampered")
    with pytest.raises((AdmissionError, ValueError), match="digest|mismatch|verification|corrupt"):
        admit_capabilities(request)


def test_unrequested_fixed_catalog_revision_is_still_digest_checked(tmp_path):
    import json

    from joseph_dal import role_from_preflight_manifest
    from joseph_dal.batch import select_preflight
    from joseph_dal.row_provider import RowProviderSpec
    from joseph_dal.row_registration import register_row_provider

    req, member = _request(tmp_path)
    cap = "future-contract-catalog"
    schema = default_registry().for_capability(cap)
    if_cell = CoverageCell(cap, DAY, "CFFEX.IF")
    ic_cell = CoverageCell(cap, DAY, "CFFEX.IC")
    catalog = {
        "CFFEX.IF": _clocked_catalog_row(),
        "CFFEX.IC": _clocked_catalog_row() | {"product": "CFFEX.IC", "symbol": "CFFEX.IC2401"},
    }
    spec = RowProviderSpec(
        "catalog-pinned",
        cap,
        schema.fields,
        schema.pit_fields,
        lambda row: CoverageCell(cap, DAY, row["product"]),
        lambda cells: [catalog[cell.symbol] for cell in cells],
    )
    reg = register_row_provider(spec, registry=default_registry())
    manifests = []
    for index, cell in enumerate((if_cell, ic_cell)):
        _, pre = select_preflight(
            {cell},
            [reg.provider_id],
            {reg.provider_id: reg},
            work_dir=tmp_path / f"catalog-work-{index}",
            cache_dir=tmp_path / f"catalog-cache-{index}",
            persist_manifest=True,
        )
        manifests.append(pre.manifest)
    roles = json.loads(Path(req.manifest.path).read_text())["roles"]
    roles[cap] = {
        "revisions": [
            item for doc in manifests for item in role_from_preflight_manifest(doc)["revisions"]
        ]
    }
    request = replace(
        req,
        manifest=write_bundle_manifest(tmp_path / "two-catalogs.json", roles),
        sources=dict(req.sources) | {cap: [reg.provider_id]},
        providers=dict(req.providers) | {reg.provider_id: reg},
    )
    result = admit_capabilities(request)
    assert len(result.physical_member_proofs) == 1
    assert next(iter(result.physical_member_proofs.values())).symbol == member.symbol
    bad = manifests[1]["revisions"][0]
    target = Path(bad["root"]) / bad["record"]["files"][0]["path"]
    target.write_bytes(target.read_bytes() + b"tampered")
    with pytest.raises((AdmissionError, ValueError), match="digest|mismatch|verification|corrupt"):
        admit_capabilities(request)


def test_unproved_terms_day_fails_before_any_window_read():
    from datetime import date
    from types import SimpleNamespace

    from joseph_dal.physical_member import verify_member_terms

    member = PhysicalMemberDemand(DAY, "CFFEX.IF", "CFFEX.IF2401", STAMP)
    window = SimpleNamespace(
        demand={
            CoverageCell("execution-terms", DAY, None),
            CoverageCell("execution-terms", date(2024, 1, 4), None),
        },
        events=lambda: pytest.fail("unproved terms scope must not be read"),
    )
    with pytest.raises(AdmissionError, match="terms days must match"):
        verify_member_terms(window, (member,))


def test_member_terms_reject_late_row_even_with_timely_row():
    from types import SimpleNamespace

    from test_futures_schema import terms_row

    from joseph_dal.physical_member import verify_member_terms

    member = PhysicalMemberDemand(DAY, "CFFEX.IF", "CFFEX.IF2401", STAMP)
    late = terms_row() | {"known_at": STAMP + timedelta(hours=1)}
    window = SimpleNamespace(
        demand={CoverageCell("execution-terms", DAY, None)},
        events=lambda: iter([terms_row(), late]),
    )
    with pytest.raises(AdmissionError, match="missing, ambiguous or late"):
        verify_member_terms(window, (member,))


def test_member_proof_requires_original_timely_row_clock():
    from test_futures_schema import catalog_row

    from joseph_dal.physical_member import _proof

    member = PhysicalMemberDemand(DAY, "CFFEX.IF", "CFFEX.IF2401", STAMP)
    row = catalog_row()
    row["field_known_at"] = dict.fromkeys(
        ("product", "symbol", "listing_date", "maturity_date", "multiplier", "tick_size"),
        STAMP - timedelta(minutes=1),
    )
    assert _proof(member, row, "fixture", "r1", "digest").known_at == STAMP
    for invalid in (None, STAMP.replace(tzinfo=None), STAMP + timedelta(seconds=1)):
        row["known_at"] = invalid
        with pytest.raises(ValueError, match="known_at clock missing, naive or late"):
            _proof(member, row, "fixture", "r1", "digest")


def test_member_field_clocks_fall_back_to_row_known_at():
    from test_futures_schema import catalog_row

    from joseph_dal.physical_member import _proof

    fields = ("product", "symbol", "listing_date", "maturity_date", "multiplier", "tick_size")
    member = PhysicalMemberDemand(DAY, "CFFEX.IF", "CFFEX.IF2401", STAMP + timedelta(hours=1))
    row = catalog_row()
    row.pop("field_known_at", None)
    row.pop("availability", None)
    proof = _proof(member, row, "fixture", "r1", "digest")
    assert proof.known_at == STAMP
    assert dict(proof.field_clocks) == dict.fromkeys(fields, STAMP)

    symbol_clock = STAMP - timedelta(minutes=10)
    mult_clock = STAMP - timedelta(minutes=5)
    row["field_known_at"] = {"symbol": symbol_clock.isoformat()}
    row["availability"] = {"multiplier": mult_clock}
    mixed = _proof(member, row, "fixture", "r1", "digest")
    assert mixed.field_clocks["symbol"] == symbol_clock
    assert mixed.field_clocks["multiplier"] == mult_clock
    for name in set(fields) - {"symbol", "multiplier"}:
        assert mixed.field_clocks[name] == STAMP


def test_member_proof_end_to_end_with_row_known_at_only_catalog(tmp_path):
    from test_futures_schema import catalog_row

    def row_only_catalog():
        return catalog_row() | {"subject": "CFFEX.IF"}

    roles, settings, sources = {}, {}, {}
    for cap in ("future-contract-catalog", "execution-terms"):
        root = tmp_path / cap
        if cap == "future-contract-catalog":
            pin, cell = _catalog_snapshot(root, row_only_catalog())
        else:
            pin, cell = snapshot(root, cap)
        provider = "lake_" + cap.replace("-", "_")
        roles[cap] = {"root": str(root), "pin": pin, "scope": _cells({cell})}
        settings[provider] = {"root": str(root), "pin": pin}
        sources[cap] = [provider]
    providers = discover_batch_providers(
        [joseph_dal_lake],
        provider_ids=set(settings),
        schemas=default_registry(),
        provider_settings=settings,
    )
    ref = write_bundle_manifest(tmp_path / "bundle-row-clock.json", roles)
    cutoff = STAMP + timedelta(hours=1)
    member = PhysicalMemberDemand(DAY, "CFFEX.IF", "CFFEX.IF2401", cutoff)
    result = admit_capabilities(
        AdmissionRequest(
            demands={"execution-terms": {CoverageCell("execution-terms", DAY, None)}},
            sources=sources,
            providers=providers,
            provider_settings=settings,
            work_dir=tmp_path / "admit-row-clock",
            cache_dir=tmp_path / "cache-row-clock",
            manifest=ref,
            context=AdmissionContext(instrument_kind="futures"),
            physical_member_demands=(member,),
        )
    )
    proof = result.physical_member_proofs[(DAY, "CFFEX.IF", "CFFEX.IF2401", cutoff)]
    assert proof.known_at == STAMP
    assert all(clock == STAMP for clock in proof.field_clocks.values())


def test_non_demand_catalog_snapshot_role_gets_direct_full_scope_read(tmp_path, monkeypatch):
    from joseph_dal import lake_snapshot, manifest_replay
    from joseph_dal.lake_admission import LakeChecks

    catalog = "future-contract-catalog"
    req, _ = _request(tmp_path)
    catalog_root = (tmp_path / catalog).resolve()
    expected = frozenset({CoverageCell(catalog, DAY, "CFFEX.IF")})
    reads = []
    real_select = lake_snapshot._select

    def track_select(root, doc, requested, **kwargs):
        reads.append((root, frozenset(requested)))
        return real_select(root, doc, requested, **kwargs)

    verified: list[tuple[str, frozenset]] = []
    materialized: list[tuple[str, frozenset]] = []
    preflights: list[frozenset] = []
    real_revisions = manifest_replay.snapshot_revisions
    real_preflight = manifest_replay.select_preflight
    instances = []
    real_init = LakeChecks.__init__
    real_verify = LakeChecks.verify

    def track_revisions(capability, cells, *args, **kwargs):
        materialized.append((capability, frozenset(cells)))
        return real_revisions(capability, cells, *args, **kwargs)

    def track_preflight(*args, **kwargs):
        preflights.append(frozenset(args[0]))
        return real_preflight(*args, **kwargs)

    def track_init(self, *args, **kwargs):
        real_init(self, *args, **kwargs)
        instances.append(self)

    def track_verify(self, cap, result, cells, cutoff):
        verified.append((cap, frozenset(cells)))
        return real_verify(self, cap, result, cells, cutoff)

    monkeypatch.setattr(lake_snapshot, "_select", track_select)
    monkeypatch.setattr(manifest_replay, "snapshot_revisions", track_revisions)
    monkeypatch.setattr(manifest_replay, "select_preflight", track_preflight)
    monkeypatch.setattr(LakeChecks, "__init__", track_init)
    monkeypatch.setattr(LakeChecks, "verify", track_verify)
    result = admit_capabilities(req)

    # The non-demand catalog pin is read directly at full scope; no demand-window
    # verification, revision materialization or preflight runs for that role.
    assert [requested for root, requested in reads if root == catalog_root] == [expected]
    assert not any(cap == catalog for cap, _ in verified)
    assert not any(cap == catalog for cap, _ in materialized)
    assert not any(cell.capability_id == catalog for cells in preflights for cell in cells)
    assert instances
    pin = instances[0].pins[catalog]
    assert pin.scope == expected
    assert instances[0].seen[catalog] == expected
    assert catalog not in result.windows


def _proved_terms_window(*, reverse=False, patch=None, duplicate=False, extra=None):
    from types import SimpleNamespace

    from joseph_dal._member_terms import _ResearchTermsWindow
    from joseph_dal.admission import AdmittedCandidate, PreflightResult, ScopedRevision
    from joseph_dal.schemas import EXECUTION_TERMS

    cap = "execution-terms"
    cell = CoverageCell(cap, DAY, None)
    scope = frozenset({cell})
    late = STAMP + timedelta(hours=6)
    observed = STAMP + timedelta(hours=3)
    symbol = "CFFEX.IF2401"
    demands = tuple(PhysicalMemberDemand(DAY, "CFFEX.IF", symbol, t) for t in (STAMP, late))
    row = dict.fromkeys(EXECUTION_TERMS.fields, 0.12)
    row.update(day=DAY, symbol=symbol, known_at=observed, effective_from=DAY, effective_to=DAY)
    row.update(patch or {})

    def events(*args, **kwargs):
        yield cell, observed, dict(row, symbol="CFFEX.IF2403")
        yield cell, observed, row
        if duplicate:
            yield cell, observed, row
        if extra is not None:
            yield cell, observed, dict(row, **extra)

    revision = SimpleNamespace(_verify_files=lambda: None)
    reader = SimpleNamespace(iter_events_scoped=events)
    result = PreflightResult(
        (ScopedRevision(revision, scope, reader),), [], {"revisions": [{}]}, frozenset()
    )
    return _ResearchTermsWindow(
        cap,
        scope,
        (AdmittedCandidate("test", result),),
        "revision",
        context=AdmissionContext(instrument_kind="futures", cutoff=late),
        members=demands[::-1] if reverse else demands,
    )


@pytest.mark.parametrize("reverse", [True, False])
def test_member_terms_retain_source_clocks_and_first_cutoff(reverse):
    window = _proved_terms_window(reverse=reverse)
    with pytest.warns(UserWarning, match="research_execution_terms_clock_assumed"):
        [(stamp, row)] = window.iter_events(cutoff=STAMP)
    assert row["symbol"] == "CFFEX.IF2401"
    assert stamp == row["known_at"] == STAMP + timedelta(hours=3)
    assert row["rate"] == 0.12
    stream = window.open_stream()
    with pytest.warns(UserWarning, match="research_execution_terms_clock_assumed"):
        assert stream.peek() == stamp
    assert stream.next() == row and stream.peek() is None
    with pytest.raises(AdmissionError, match="proof"):
        list(window.events(cutoff=STAMP - timedelta(seconds=1)))
    with pytest.raises(AdmissionError, match="outside window"):
        list(window.events([CoverageCell("execution-terms", DAY + timedelta(days=1), None)]))


@pytest.mark.parametrize(
    "patch",
    [
        {"missing": ["rate"]},
        {"_dal_missing": ["margin_rate_long"]},
        {"rate": None},
        {"effective_to": DAY - timedelta(days=1)},
        {"effective_from": DAY + timedelta(days=1)},
        {"rate": -0.5},
        {"known_at": None},
        {"availability": {"rate": STAMP}, "field_known_at": {"rate": STAMP + timedelta(minutes=1)}},
    ],
)
def test_research_terms_do_not_hide_invalid_economics(patch):
    with pytest.raises(ValueError):
        list(_proved_terms_window(patch=patch).events())


def test_research_terms_reject_ambiguous_schedule():
    with pytest.warns(UserWarning), pytest.raises(ValueError, match="ambiguous"):
        list(_proved_terms_window(duplicate=True).events())


def test_research_terms_accept_single_alias_and_preserve_source():
    symbol = "IF2401.CFE"
    window = _proved_terms_window(patch={"symbol": symbol})
    with pytest.warns(UserWarning, match="research_execution_terms_clock_assumed"):
        [(stamp, row)] = window.iter_events()
    assert row["symbol"] == symbol
    assert stamp == row["known_at"] == STAMP + timedelta(hours=3)
    assert row["rate"] == 0.12


@pytest.mark.parametrize("rate", [0.12, 0.6])
def test_research_terms_reject_alias_duplicates_and_conflicts(rate):
    window = _proved_terms_window(extra={"symbol": "IF2401.CFE", "rate": rate})
    with pytest.warns(UserWarning), pytest.raises(ValueError, match="ambiguous"):
        list(window.events())


def test_research_terms_ignore_unrelated_contract_alias():
    window = _proved_terms_window(extra={"symbol": "IF2403.CFE", "rate": 0.6})
    with pytest.warns(UserWarning):
        [(stamp, row)] = window.iter_events()
    assert row["symbol"] == "CFFEX.IF2401"
    assert stamp == row["known_at"] == STAMP + timedelta(hours=3)
    assert row["rate"] == 0.12


@pytest.mark.parametrize("expired", [False, True])
def test_overnight_receipts_use_adjacent_proof_with_original_clocks(tmp_path, expired):
    import json

    from test_futures_schema import catalog_row, terms_row

    from joseph_dal import role_from_preflight_manifest
    from joseph_dal.row_provider import RowFetchResult, RowProviderSpec
    from joseph_dal.row_registration import register_row_provider
    from joseph_dal.verify import admit_receipt_file

    product, symbol = "CFFEX.IF", "CFFEX.IF2401"
    prior = DAY - timedelta(days=1)
    cutoff = STAMP - timedelta(hours=3)
    recorded = STAMP + timedelta(days=10)
    catalog, terms = "future-contract-catalog", "execution-terms"
    roles, registrations = {}, {}
    registry = default_registry()
    cat_cells = frozenset(CoverageCell(catalog, d, product) for d in (prior, DAY))
    term_cells = frozenset({CoverageCell(terms, DAY, None)})
    clocks = {c: STAMP - (DAY - c.day) for c in cat_cells}
    members = dict.fromkeys(cat_cells, (symbol,))
    evidence = {
        c: {
            "source": "fixture",
            "receipt_sha256": "a" * 64,
            "contracts": members[c],
            "fetched_at": recorded,
            "availability_convention": "research-session",
        }
        for c in cat_cells
    }

    def fetch_catalog(cells):
        rows = [
            catalog_row()
            | {
                "day": c.day,
                "known_at": clocks[c],
                "timestamp": clocks[c],
                "availability_basis": "assumed",
                "availability_convention": "research-session",
                "historical_known_at": None,
                "fetched_at": recorded,
                "maturity_date": prior if expired and c.day == prior else DAY,
            }
            for c in sorted(cells, key=lambda cell: cell.day)
        ]
        return RowFetchResult(
            rows,
            completeness=clocks,
            catalog_members=members,
            research_mode=True,
            catalog_evidence=evidence,
        )

    def fetch_terms(cells):
        return [terms_row() | {"day": DAY, "timestamp": recorded, "known_at": recorded}]

    for cap, cells, fetch in (
        (catalog, cat_cells, fetch_catalog),
        (terms, term_cells, fetch_terms),
    ):
        schema = registry.for_capability(cap)
        reg = register_row_provider(
            RowProviderSpec(
                "fixture-" + cap,
                cap,
                schema.fields,
                schema.pit_fields,
                lambda row, cap=cap: CoverageCell(cap, row["day"], row.get("product")),
                fetch,
            ),
            registry=registry,
            transports=("file",),
        )
        registrations[reg.provider_id] = reg
        target = tmp_path / cap
        target.mkdir()
        root = next(reg.provider().acquire(cells, target_dir=target))
        rev = admit_receipt_file(root, "receipt.json")
        roles[cap] = role_from_preflight_manifest(
            {
                "status": "success",
                "revisions": [
                    {
                        "root": str(root),
                        "record": json.loads(rev.record.to_json()),
                        "scope": _cells(cells),
                    }
                ],
            }
        )
    ref = write_bundle_manifest(tmp_path / "research.json", roles)
    demand = PhysicalMemberDemand(DAY, product, symbol, cutoff)
    request = AdmissionRequest(
        demands={terms: term_cells},
        sources={cap: ["fixture-" + cap] for cap in roles},
        providers=registrations,
        work_dir=tmp_path / "read",
        manifest=ref,
        read_policy="strict_local",
        context=AdmissionContext(instrument_kind="futures", cutoff=cutoff, previous_session=prior),
        research_catalog_cutoff=cutoff,
        physical_member_demands=(demand,),
    )
    with pytest.raises(AdmissionError, match="late research catalog"):
        admit_capabilities(
            replace(request, context=replace(request.context, previous_session=None))
        )
    if expired:
        with pytest.raises(AdmissionError, match="membership interval"):
            admit_capabilities(request)
        return
    with pytest.warns(UserWarning, match="research_execution_terms_clock_assumed"):
        result = admit_capabilities(request)
    # Both capabilities must agree after applying capability overrides and fallback.
    wrong = prior - timedelta(days=1)
    for global_previous, catalog_previous, terms_previous in (
        (None, prior, prior),
        (prior, None, None),
        (wrong, prior, prior),
    ):
        adjusted = replace(
            request,
            context=replace(request.context, previous_session=global_previous),
            capability_contexts={
                catalog: AdmissionContext(previous_session=catalog_previous),
                terms: AdmissionContext(previous_session=terms_previous),
            },
        )
        with pytest.warns(UserWarning, match="research_execution_terms_clock_assumed"):
            admitted = admit_capabilities(adjusted)
        assert admitted.physical_member_proofs[(DAY, product, symbol, cutoff)].known_at == (
            STAMP - timedelta(days=1)
        )
    for catalog_previous, terms_previous in ((wrong, wrong), (prior, wrong), (None, prior)):
        adjusted = replace(
            request,
            context=replace(request.context, previous_session=None),
            capability_contexts={
                catalog: AdmissionContext(previous_session=catalog_previous),
                terms: AdmissionContext(previous_session=terms_previous),
            },
        )
        with pytest.raises(AdmissionError, match="adjacent catalog|previous.session"):
            admit_capabilities(adjusted)
    proof = result.physical_member_proofs[(DAY, product, symbol, cutoff)]
    assert proof.known_at == STAMP - timedelta(days=1) and proof.day == DAY
    with pytest.warns(UserWarning, match="research_execution_terms_clock_assumed"):
        [row] = result.events(terms)
    assert row["known_at"] == recorded and row["margin_rate_long"] == 0.12
