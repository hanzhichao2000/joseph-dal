from dataclasses import replace
from datetime import UTC, datetime, timedelta
from pathlib import Path

import pytest
from test_v2_export import snapshot

from joseph_dal import AdmissionContext, AdmissionError, AdmissionRequest, admit_capabilities
from joseph_dal.batch import discover_batch_providers
from joseph_dal.lake_admission import LakeChecks, LakePin
from joseph_dal.schemas import default_registry


def request_for(tmp_path, monkeypatch, root, pin, cell):
    monkeypatch.syspath_prepend(str(Path(__file__).resolve().parents[1] / "providers/lake/src"))
    import joseph_dal_lake

    cap = cell.capability_id
    name = "lake_" + cap.replace("-", "_")
    providers = discover_batch_providers(
        [joseph_dal_lake],
        provider_ids={name},
        schemas=default_registry(),
        provider_settings={name: {"root": str(root), "pin": pin}},
    )
    return AdmissionRequest(
        demands={cap: [cell]},
        providers=providers,
        sources={cap: [name]},
        work_dir=tmp_path / "work",
        cache_dir=tmp_path / "cache",
        context=AdmissionContext(authority_binding="futures"),
        lake_snapshots={cap: LakePin(root, pin, frozenset({cell}))},
    )


def test_governed_window(tmp_path, monkeypatch):
    root = tmp_path / "lake"
    cap = "future-bar"
    pin, cell = snapshot(root, cap)
    req = request_for(tmp_path, monkeypatch, root, pin, cell)
    by_declared_pin = admit_capabilities(
        replace(req, lake_snapshots={}, work_dir=tmp_path / "declared-pin")
    )
    assert by_declared_pin.provenance[cap]["lake_snapshot"] == pin
    window = admit_capabilities(req)
    assert window.provenance[cap]["lake_snapshot"] == pin
    warm = replace(req, work_dir=tmp_path / "warm")
    assert admit_capabilities(warm).capability(cap).scope == {cell}
    (root / f"{pin}.json").write_text("{}")
    with pytest.raises(AdmissionError, match="lake"):
        admit_capabilities(warm)
    with pytest.raises(AdmissionError, match="lake|snapshot"):
        admit_capabilities(
            replace(
                req,
                lake_snapshots={},
                work_dir=tmp_path / "tampered-declared-pin",
                cache_dir=tmp_path / "tampered-cache",
            )
        )


def test_index_clock_and_replay(tmp_path, monkeypatch):
    from datetime import datetime

    from test_export import calendar_provider, make_row_provider, providers_map
    from test_lake_snapshot import FETCH, D

    from joseph_dal import CoverageCell
    from joseph_dal.export import export_window
    from joseph_dal.lake_snapshot import Cutover, LakeExport, publish_snapshot

    cap = "spot-bar-minute"
    cell = CoverageCell(cap, D, "AAA", 5)
    root = tmp_path / "lake"
    row = {
        "symbol": "AAA",
        "day": D.isoformat(),
        "interval": 5,
        "close": 10.0,
        "timestamp": "2024-01-31T09:36:00Z",
        "known_at": "2024-01-31T09:36:00Z",
        "bar_timestamp": "2024-01-31T09:35:00Z",
    }
    bars = make_row_provider("early", cap, fetch=lambda cells: [row])
    doc = export_window(
        "early",
        cap,
        start=D,
        end=D,
        symbols=["AAA"],
        interval=5,
        providers=providers_map(calendar_provider(), bars),
        sources={"trading-calendar": ["fixture-cal"]},
        lake_dir=root / "batch",
    )
    rid = doc["chunks"][0]["revisions"][0]["record"]["revision_id"]
    pin = publish_snapshot(
        root,
        [LakeExport(doc, {rid: FETCH}, "UTC", "fraction", "v1", "identity", "09:30")],
        [cell],
        cutover=Cutover("test", cap, 5, D, "early", "late"),
        parent=None,
    )
    req = request_for(tmp_path, monkeypatch, root, pin, cell)
    context = AdmissionContext(
        instrument_kind="index",
        authority_binding="futures",
        cutoff=datetime.fromisoformat(row["timestamp"]),
    )
    req = replace(req, context=context)
    result = admit_capabilities(req)
    assert result.authority is None
    replay = replace(
        req,
        work_dir=tmp_path / "offline",
        cache_dir=None,
        read_policy="strict_local",
        replay_manifests={cap: result.capability(cap).candidates[0].result.manifest},
    )
    assert admit_capabilities(replay).provenance[cap]["lake_snapshot"] == pin
    with pytest.raises(AdmissionError, match="cutoff"):
        admit_capabilities(
            replace(
                replay,
                context=replace(context, cutoff=datetime.fromisoformat(row["bar_timestamp"])),
            )
        )


def test_no_spoof_or_mix(tmp_path, monkeypatch):
    from joseph_dal.row_provider import RowFetchResult
    from joseph_dal.row_registration import register_row_provider

    root = tmp_path / "lake"
    cap = "future-bar"
    pin, cell = snapshot(root, cap)
    req = request_for(tmp_path, monkeypatch, root, pin, cell)
    name = req.sources[cap][0]
    reg = req.providers[name]
    base_fetch = reg.provider.row_spec.fetch

    def wrong_rows(cells):
        out = base_fetch(cells)
        rows = [{**row, "close": 999999.0} for row in out.rows]
        return RowFetchResult(rows, covered_empty=out.covered_empty, completeness=out.completeness)

    spoof = replace(reg.provider.row_spec, fetch=wrong_rows)
    plain = register_row_provider(spoof, registry=default_registry())
    with pytest.raises(AdmissionError, match="decoded revisions|lake snapshot"):
        admit_capabilities(
            replace(
                req,
                providers={name: plain},
                cache_dir=tmp_path / "spoof-cache",
                work_dir=tmp_path / "spoof-work",
            )
        )
    wrong_pin_ref = replace(
        reg.provider.row_spec,
        evidence_ref={"root": str(root), "pin": "0" * 64},
    )
    wrong_ref_reg = register_row_provider(wrong_pin_ref, registry=default_registry())
    with pytest.raises(AdmissionError, match="identity"):
        admit_capabilities(replace(req, providers={name: wrong_ref_reg}))
    with pytest.raises(AdmissionError, match="unmixed"):
        admit_capabilities(replace(req, expected_records={cap: "ordinary.json"}))
    with pytest.raises(AdmissionError, match="ambiguous"):
        admit_capabilities(
            replace(req, providers={name: reg, "other": plain}, sources={cap: [name, "other"]})
        )
    with pytest.raises(AdmissionError, match="scope"):
        admit_capabilities(
            replace(
                req,
                lake_snapshots={
                    cap: LakePin(root, pin, frozenset({cell, replace(cell, symbol="CFFEX.IF2402")}))
                },
            )
        )


def test_derived_and_warm_mismatch(tmp_path, monkeypatch):
    from test_daily_selection import CELL, A, B
    from test_daily_selection_admission import CAP, CAT

    from joseph_dal import lake_admission

    base = session_request(tmp_path, monkeypatch)
    context = replace(base.context, project_catalog_to_future_bar=True)
    req = replace(base, context=context, demands={CAT: {CELL}})
    assert admit_capabilities(req).derived_demands == {CAP: {A, B}}
    declared_only = admit_capabilities(
        replace(
            req,
            sources={CAT: req.sources[CAT]},
            lake_snapshots={CAT: req.lake_snapshots[CAT]},
            work_dir=tmp_path / "incomplete",
        )
    )
    assert declared_only.derived_demands == {CAP: {A, B}}
    decode = lake_admission._decode_scoped

    def wrong(*args):
        for key, stamp, row in decode(*args):
            yield key, stamp, row | {"close": 99.0} if key == A else row

    monkeypatch.setattr(lake_admission, "_decode_scoped", wrong)
    with pytest.raises(AdmissionError, match="decoded revisions"):
        admit_capabilities(replace(req, work_dir=tmp_path / "warm"))


def test_calendar_availability_is_provenance(tmp_path, monkeypatch):
    from test_export import calendar_provider, providers_map
    from test_futures_schema import DAY, STAMP

    from joseph_dal import CoverageCell
    from joseph_dal.export import export_window
    from joseph_dal.lake_snapshot import Cutover, LakeExport, publish_snapshot

    cap = "trading-calendar"
    root = tmp_path / "lake"
    cell = CoverageCell(cap, DAY, None)
    row = {
        "day": DAY.isoformat(),
        "symbol": None,
        "is_trading": True,
        "known_at": STAMP.replace(year=2025),
    }
    calendar = calendar_provider("early", fetch=lambda cells: [row])
    doc = export_window(
        "early",
        cap,
        start=DAY,
        end=DAY,
        providers=providers_map(calendar),
        sources={cap: ["early"]},
        lake_dir=root / "batch",
    )
    rid = doc["chunks"][0]["revisions"][0]["record"]["revision_id"]
    pin = publish_snapshot(
        root,
        [LakeExport(doc, {rid: STAMP.replace(year=2025)}, "UTC", "boolean", "v1", "identity")],
        [cell],
        cutover=Cutover("test", cap, None, DAY, "early", "late"),
        parent=None,
    )
    req = request_for(tmp_path, monkeypatch, root, pin, cell)
    assert admit_capabilities(replace(req, context=AdmissionContext(cutoff=STAMP))).capability(
        cap
    ).scope == {cell}


def session_request(root, monkeypatch, *, proof=True, late=False):
    from datetime import timedelta

    from test_daily_selection import CELL, CUTOFF, PREV, PRODUCT, A, B
    from test_daily_selection_admission import CAP, CAT, make_request
    from test_export import calendar_provider, providers_map

    from joseph_dal.export import export_window
    from joseph_dal.lake_snapshot import Cutover, LakeExport, publish_snapshot
    from joseph_dal.row_provider import RowFetchResult
    from joseph_dal.row_registration import register_row_provider

    base = make_request(root, [])
    providers = {}
    sources = {}
    pins = {}
    for cap, cells in ((CAT, {CELL}), (CAP, {A, B})):
        path = root / cap
        name = base.sources[cap][0]
        reg = base.providers[name]
        if cap == CAT:
            spec = reg.provider.row_spec
            complete_at = CUTOFF + timedelta(seconds=1 if late else -1)

            def fetch(demand, spec=spec, complete_at=complete_at):
                return RowFetchResult(
                    spec.fetch(demand).rows, completeness={CELL: complete_at} if proof else {}
                )

            reg = register_row_provider(replace(spec, fetch=fetch), registry=default_registry())
        doc = export_window(
            name,
            cap,
            start=PREV,
            end=PREV,
            providers=providers_map(calendar_provider()) | {name: reg},
            symbols=sorted(c.symbol for c in cells),
            sources={"trading-calendar": ["fixture-cal"]},
            lake_dir=path / "batch",
        )
        times = {rev["record"]["revision_id"]: CUTOFF for rev in doc["chunks"][0]["revisions"]}
        pin = publish_snapshot(
            path,
            [LakeExport(doc, times, "UTC", "units", "v1", "identity")],
            cells,
            cutover=Cutover("test", cap, None, PREV, name, "later"),
            parent=None,
        )
        req = request_for(root, monkeypatch, path, pin, next(iter(cells)))
        providers.update(req.providers)
        sources.update(req.sources)
        pins[cap] = LakePin(path, pin, frozenset(cells))
    return replace(
        base,
        demands={CAT: {CELL}, CAP: {PRODUCT, A}},
        providers=providers,
        sources=sources,
        lake_snapshots=pins,
        context=replace(base.context, authority_binding="futures"),
    )


def test_receipt_bound_selection(tmp_path, monkeypatch):
    from datetime import timedelta

    from test_daily_selection import CUTOFF, DAY, PREV, PRODUCT, A, B
    from test_daily_selection_admission import CAP, CAT

    from joseph_dal.futures_universe import FuturesUniverseFilter

    req = session_request(tmp_path, monkeypatch)

    def check(request):
        admitted = admit_capabilities(request)
        bars = admitted.capability(CAP)
        assert bars.scope == {A, PRODUCT}
        assert {r["symbol"] for r in bars.events({PRODUCT})} == {A.symbol, B.symbol}
        cat = admitted.capability(CAT).result
        rev = cat.revisions[0]
        evidence = rev.provider.coverage(rev.revision).catalog_completeness
        assert evidence[0].known_at == CUTOFF - timedelta(seconds=1)
        inputs = {
            "catalog": cat,
            "daily_bars": bars.candidates[0].daily_views.groups[PRODUCT],
            "cutoff": CUTOFF,
        }
        assert (
            FuturesUniverseFilter().resolve(DAY, PREV, inputs, "CFFEX.IF$1", "i", {}).contract
            == B.symbol
        )
        return {k: w.candidates[0].result.manifest for k, w in admitted.windows.items()}

    manifests = check(req)
    check(replace(req, work_dir=tmp_path / "warm"))
    replay = replace(
        req,
        cache_dir=None,
        work_dir=tmp_path / "replay",
        read_policy="strict_local",
        replay_manifests=manifests,
    )
    check(replay)
    next((tmp_path / CAT / "objects").rglob("catalog-completeness.json")).write_text("[]")
    with pytest.raises(AdmissionError, match="snapshot|digest|revision"):
        admit_capabilities(replay)


@pytest.mark.parametrize("options", [{"proof": False}, {"late": True}])
def test_selection_needs_timely_source_proof(tmp_path, monkeypatch, options):
    req = session_request(tmp_path, monkeypatch, **options)
    with pytest.raises(AdmissionError, match="completeness"):
        admit_capabilities(req)


def test_cached_completeness_must_match_source(tmp_path, monkeypatch):
    from test_daily_selection import CELL, CUTOFF
    from test_daily_selection_admission import CAT

    from joseph_dal.batch import select_preflight
    from joseph_dal.row_registration import register_row_provider

    req = session_request(tmp_path, monkeypatch)
    name = req.sources[CAT][0]
    spec = req.providers[name].provider.row_spec

    def changed(cells):
        return replace(spec.fetch(cells), completeness={CELL: CUTOFF})

    wrong = register_row_provider(replace(spec, fetch=changed), registry=default_registry())
    select_preflight(
        [CELL], [name], {name: wrong}, work_dir=tmp_path / "seed", cache_dir=req.cache_dir
    )
    with pytest.raises(AdmissionError, match="completeness differs"):
        admit_capabilities(req)


CAT_EMPTY_CUT = datetime(2024, 2, 1, 10, 0, tzinfo=UTC)


def _covered_empty_catalog_request(tmp_path, monkeypatch):
    from test_daily_selection_admission import CAT
    from test_lake_snapshot import (
        CAT_C1,
        CAT_C2,
        CAT_D2,
        make_catalog_lake_export,
    )

    from joseph_dal.lake_snapshot import Cutover, publish_snapshot

    root = tmp_path / "lake-cat"
    root.mkdir()
    item = make_catalog_lake_export(root, "src-a", CAT_C1.day, CAT_D2, {CAT_D2}, {CAT_C1.day})
    pin = publish_snapshot(
        root,
        [item],
        [CAT_C1, CAT_C2],
        cutover=Cutover("CN", "future-contract-catalog", None, CAT_D2, "src-a", "src-a"),
        parent=None,
    )
    monkeypatch.syspath_prepend(str(Path(__file__).resolve().parents[1] / "providers/lake/src"))
    import joseph_dal_lake

    name = "lake_future_contract_catalog"
    providers = discover_batch_providers(
        [joseph_dal_lake],
        provider_ids={name},
        schemas=default_registry(),
        provider_settings={name: {"root": str(root), "pin": pin}},
    )
    scope = frozenset({CAT_C1, CAT_C2})
    req = AdmissionRequest(
        demands={CAT: {CAT_C1, CAT_C2}},
        providers=providers,
        sources={CAT: [name]},
        work_dir=tmp_path / "work",
        cache_dir=tmp_path / "cache",
        context=AdmissionContext(authority_binding="futures", cutoff=CAT_EMPTY_CUT),
        lake_snapshots={CAT: LakePin(root, pin, scope)},
    )
    return req, CAT_C1, CAT_C2, pin


def test_lake_covered_empty_catalog_admission_and_selection(tmp_path, monkeypatch):
    from test_daily_selection_admission import CAT

    from joseph_dal.daily_selection import daily_catalog
    from joseph_dal.futures_universe import FuturesUniverseFilter
    from joseph_dal.universe_filter import NormalNull

    req, c1, c2, pin = _covered_empty_catalog_request(tmp_path, monkeypatch)
    assert req.sources[CAT] == ["lake_future_contract_catalog"]
    admitted = admit_capabilities(req)
    cat = admitted.capability(CAT)
    assert cat.result.gaps == set() and cat.scope == {c1, c2}
    assert daily_catalog(cat.result, c1, CAT_EMPTY_CUT)[0] == []
    assert len(daily_catalog(cat.result, c2, CAT_EMPTY_CUT)[0]) == 1
    result = FuturesUniverseFilter().resolve(
        c1.day + timedelta(days=1),
        c1.day,
        {"catalog": cat.result, "cutoff": CAT_EMPTY_CUT},
        "CFFEX.ZZ$1",
        "inst",
        {},
    )
    assert isinstance(result, NormalNull) and result.reason == "no eligible contracts"

    warm = admit_capabilities(replace(req, work_dir=tmp_path / "warm"))
    assert warm.capability(CAT).scope == {c1, c2}
    manifest = cat.candidates[0].result.manifest
    replay = admit_capabilities(
        replace(
            req,
            work_dir=tmp_path / "replay",
            cache_dir=None,
            read_policy="strict_local",
            replay_manifests={CAT: manifest},
        )
    )
    assert replay.provenance[CAT]["lake_snapshot"] == pin


def test_lake_covered_empty_catalog_cutoff_and_tamper_guards(tmp_path, monkeypatch):
    from test_daily_selection_admission import CAT
    from test_lake_snapshot import CAT_CLOCK1

    req, c1, c2, _ = _covered_empty_catalog_request(tmp_path, monkeypatch)
    with pytest.raises(AdmissionError, match="completeness"):
        admit_capabilities(
            replace(
                req,
                work_dir=tmp_path / "late-work",
                context=AdmissionContext(
                    authority_binding="futures",
                    cutoff=CAT_CLOCK1 - timedelta(seconds=1),
                ),
            )
        )

    narrow = replace(
        req,
        work_dir=tmp_path / "narrow-work",
        demands={CAT: {c1}},
        lake_snapshots={
            CAT: LakePin(
                req.lake_snapshots[CAT].root, req.lake_snapshots[CAT].digest, frozenset({c2})
            )
        },
    )
    with pytest.raises(AdmissionError):
        admit_capabilities(narrow)

    warm = replace(req, work_dir=tmp_path / "warm-tamper")
    assert admit_capabilities(warm).capability(CAT).scope == {c1, c2}
    next((req.lake_snapshots[CAT].root / "objects").rglob("*.parquet")).write_bytes(b"tampered")
    with pytest.raises(AdmissionError, match="lake|snapshot"):
        admit_capabilities(
            replace(warm, work_dir=tmp_path / "tamper-cold", cache_dir=tmp_path / "tamper-cache")
        )


def _business_projection(admitted, cap, cells):
    rows = list(admitted.capability(cap).events(set(cells)))
    return sorted(
        (
            r.get("symbol"),
            str(r.get("day")),
            r.get("close"),
            r.get("volume"),
            r.get("data_provider"),
        )
        for r in rows
    )


def test_snapshot_evidence_wrapper_matches_direct_without_name_or_fetch_type(tmp_path, monkeypatch):
    from joseph_dal.row_provider import RowProviderSpec
    from joseph_dal.row_registration import register_row_provider

    root = tmp_path / "lake"
    cap = "future-bar"
    pin, cell = snapshot(root, cap)
    direct_req = request_for(tmp_path, monkeypatch, root, pin, cell)
    direct = admit_capabilities(direct_req)
    direct_rows = _business_projection(direct, cap, {cell})

    direct_name = direct_req.sources[cap][0]
    base_spec = direct_req.providers[direct_name].provider.row_spec

    def custom_fetch(cells):
        return base_spec.fetch(cells)

    assert type(custom_fetch).__name__ == "function"
    wrapper_name = "custom_snapshot_bridge"
    wrapper_spec = RowProviderSpec(
        provider_id=wrapper_name,
        capability_id=cap,
        fields=base_spec.fields,
        pit_fields=base_spec.pit_fields,
        cell_key=base_spec.cell_key,
        fetch=custom_fetch,
        source_identity="opaque.snapshot.delivery",
        transports=("file",),
        supported_intervals=base_spec.supported_intervals,
        evidence_type="snapshot",
        evidence_ref={"root": str(root), "pin": pin},
    )
    wrapper_reg = register_row_provider(
        wrapper_spec, registry=default_registry(), transports=("file",)
    )
    wrapper_req = replace(
        direct_req,
        providers={wrapper_name: wrapper_reg},
        sources={cap: [wrapper_name]},
        lake_snapshots={cap: LakePin(root, pin, frozenset({cell}))},
        work_dir=tmp_path / "wrapper-work",
        cache_dir=tmp_path / "wrapper-cache",
    )
    wrapped = admit_capabilities(wrapper_req)
    assert wrapped.provenance[cap]["lake_snapshot"] == pin
    assert wrapped.capability(cap).provider_id == wrapper_name
    assert _business_projection(wrapped, cap, {cell}) == direct_rows
    assert wrapper_reg.provider.row_spec is wrapper_spec
    assert direct_req.providers[direct_name].provider.row_spec is base_spec

    no_ref_spec = replace(wrapper_spec, evidence_ref={})
    no_ref_reg = register_row_provider(
        no_ref_spec, registry=default_registry(), transports=("file",)
    )
    via_settings = replace(
        wrapper_req,
        providers={wrapper_name: no_ref_reg},
        lake_snapshots={},
        provider_settings={wrapper_name: {"root": str(root), "pin": pin}},
        work_dir=tmp_path / "settings-work",
        cache_dir=tmp_path / "settings-cache",
    )
    settings_admitted = admit_capabilities(via_settings)
    assert settings_admitted.provenance[cap]["lake_snapshot"] == pin
    assert _business_projection(settings_admitted, cap, {cell}) == direct_rows

    bad_settings = replace(
        via_settings,
        providers={wrapper_name: wrapper_reg},
        provider_settings={wrapper_name: {"root": str(root), "pin": "0" * 64}},
        work_dir=tmp_path / "bad-settings-work",
        cache_dir=tmp_path / "bad-settings-cache",
    )
    with pytest.raises(AdmissionError, match="identity"):
        admit_capabilities(bad_settings)

    with pytest.raises(ValueError, match="evidence_type"):
        replace(wrapper_spec, evidence_type="magic")


def test_lake_prefixed_non_snapshot_provider_gets_no_snapshot_exemption(tmp_path, monkeypatch):
    from joseph_dal.row_registration import register_row_provider

    root = tmp_path / "lake"
    cap = "future-bar"
    pin, cell = snapshot(root, cap)
    req = request_for(tmp_path, monkeypatch, root, pin, cell)
    name = req.sources[cap][0]
    base_spec = req.providers[name].provider.row_spec

    fake_name = "lake_looks_like_snapshot"
    fake_spec = replace(
        base_spec,
        provider_id=fake_name,
        fetch=base_spec.fetch,
        evidence_type="receipt",
        evidence_ref={},
    )
    fake_reg = register_row_provider(fake_spec, registry=default_registry(), transports=("file",))

    with pytest.raises(AdmissionError, match="evidence_type"):
        admit_capabilities(
            replace(
                req,
                providers={fake_name: fake_reg},
                sources={cap: [fake_name]},
            )
        )

    with pytest.raises(AdmissionError, match="authority"):
        admit_capabilities(
            replace(
                req,
                providers={fake_name: fake_reg},
                sources={cap: [fake_name]},
                lake_snapshots={},
                provider_settings={fake_name: {"root": str(root), "pin": pin}},
                work_dir=tmp_path / "no-exemption-work",
                cache_dir=tmp_path / "no-exemption-cache",
            )
        )


def test_covered_empty_and_catalog_completeness_fail_closed(tmp_path, monkeypatch):
    from joseph_dal.lake_snapshot import _snapshot_inputs

    req, c1, c2, _pin = _covered_empty_catalog_request(tmp_path, monkeypatch)
    cat = "future-contract-catalog"
    cells = frozenset({c1, c2})
    admitted = admit_capabilities(req)
    pref_result = admitted.capability(cat).result
    item = pref_result.revisions[0]
    cutoff = req.context.cutoff

    owner = item.provider if isinstance(item.provider, type) else type(item.provider)
    original_ce = owner.covered_empty

    def exploding_ce(*args):
        raise RuntimeError("covered_empty exploded")

    fresh = LakeChecks(req, req.sources)
    fresh.verify(cat, pref_result, cells, cutoff)

    monkeypatch.setattr(owner, "covered_empty", exploding_ce)
    with pytest.raises(AdmissionError, match="covered_empty exploded"):
        LakeChecks(req, req.sources).verify(cat, pref_result, cells, cutoff)

    def dict_ce(*args):
        return {}

    monkeypatch.setattr(owner, "covered_empty", dict_ce)
    with pytest.raises(AdmissionError, match="covered_empty|frozenset"):
        LakeChecks(req, req.sources).verify(cat, pref_result, cells, cutoff)
    monkeypatch.setattr(owner, "covered_empty", original_ce)

    parent = tmp_path / "second"
    parent.mkdir()
    req2, c1b, c2b, _ = _covered_empty_catalog_request(parent, monkeypatch)
    cells2 = frozenset({c1b, c2b})
    pref2 = admit_capabilities(req2).capability(cat).result

    original_inputs = _snapshot_inputs

    def empty_clocks(root, pin, demand):
        rows, _clocks, empty = original_inputs(root, pin, demand)
        return rows, {}, empty

    monkeypatch.setattr("joseph_dal.lake_snapshot._snapshot_inputs", empty_clocks)
    with pytest.raises(AdmissionError, match="completeness"):
        LakeChecks(req2, req2.sources).verify(cat, pref2, cells2, cutoff)

    def late_clocks(root, pin, demand):
        rows, _clocks, empty = original_inputs(root, pin, demand)
        return rows, {c: cutoff + timedelta(seconds=1) for c in cells2}, empty

    monkeypatch.setattr("joseph_dal.lake_snapshot._snapshot_inputs", late_clocks)
    with pytest.raises(AdmissionError, match="completeness"):
        LakeChecks(req2, req2.sources).verify(cat, pref2, cells2, cutoff)


def test_snapshot_manifest_raw_sha256_and_pin_settings_mismatch(tmp_path, monkeypatch):
    root = tmp_path / "lake"
    cap = "future-bar"
    pin, cell = snapshot(root, cap)
    req = request_for(tmp_path, monkeypatch, root, pin, cell)
    manifest_path = root / f"{pin}.json"
    manifest_path.write_bytes(manifest_path.read_bytes() + b" ")

    import json

    assert json.loads(manifest_path.read_text())["version"] == 1
    with pytest.raises(AdmissionError, match="digest|lake"):
        admit_capabilities(
            replace(
                req,
                work_dir=tmp_path / "raw-tamper-work",
                cache_dir=tmp_path / "raw-tamper-cache",
            )
        )

    root2 = tmp_path / "lake2"
    pin2, cell2 = snapshot(root2, cap)
    req2 = request_for(tmp_path, monkeypatch, root2, pin2, cell2)
    name2 = req2.sources[cap][0]
    conflicting_settings = replace(
        req2,
        provider_settings={name2: {"root": str(root), "pin": pin}},
        work_dir=tmp_path / "conflict-settings-work",
        cache_dir=tmp_path / "conflict-settings-cache",
    )
    with pytest.raises(AdmissionError, match="identity"):
        admit_capabilities(conflicting_settings)


def test_lake_empty_evidence_is_scoped_to_each_cached_revision(tmp_path, monkeypatch):
    from test_daily_selection_admission import CAT

    req, empty, populated, _ = _covered_empty_catalog_request(tmp_path, monkeypatch)
    pin = req.lake_snapshots[CAT]

    def subset(cells, label):
        scope = frozenset(cells)
        return replace(
            req,
            demands={CAT: scope},
            work_dir=tmp_path / label,
            lake_snapshots={CAT: LakePin(pin.root, pin.digest, scope)},
        )

    assert admit_capabilities(subset({populated}, "populated-first")).capability(CAT).scope == {
        populated
    }
    assert admit_capabilities(subset({empty}, "empty-first")).capability(CAT).scope == {empty}
    combined = admit_capabilities(subset({empty, populated}, "combined"))
    result = combined.capability(CAT).result
    assert len(result.revisions) == 2
    assert {frozenset(item.scope) for item in result.revisions} == {
        frozenset({empty}),
        frozenset({populated}),
    }
    assert admit_capabilities(subset({empty, populated}, "combined-warm")).capability(
        CAT
    ).scope == {empty, populated}
    assert admit_capabilities(subset({empty}, "empty-warm")).capability(CAT).scope == {empty}

    empty_item = next(item for item in result.revisions if empty in item.scope)
    populated_item = next(item for item in result.revisions if populated in item.scope)
    missing_revision = replace(result, revisions=(populated_item,))
    with pytest.raises(AdmissionError, match="selected revisions do not cover snapshot scope"):
        LakeChecks(req, req.sources).verify(
            CAT, missing_revision, frozenset({empty, populated}), req.context.cutoff
        )
    provider_type = (
        empty_item.provider if isinstance(empty_item.provider, type) else type(empty_item.provider)
    )
    original = provider_type.covered_empty
    assert empty in empty_item.provider.covered_empty(empty_item.revision)
    assert CAT in LakeChecks(req, req.sources).pins
    calls = []

    def forged(self, revision):
        calls.append(revision.record.revision_id)
        if revision.record.revision_id == empty_item.revision.record.revision_id:
            return frozenset()
        return original(self, revision)

    monkeypatch.setattr(provider_type, "covered_empty", forged)
    with pytest.raises(AdmissionError, match="covered_empty proof differs"):
        LakeChecks(req, req.sources).verify(
            CAT, result, frozenset({empty, populated}), req.context.cutoff
        )
    assert calls

    def false_empty(self, revision):
        if revision.record.revision_id == populated_item.revision.record.revision_id:
            return frozenset({populated})
        return original(self, revision)

    monkeypatch.setattr(provider_type, "covered_empty", false_empty)
    with pytest.raises(AdmissionError, match="covered_empty proof differs"):
        LakeChecks(req, req.sources).verify(
            CAT, result, frozenset({empty, populated}), req.context.cutoff
        )


def test_inferred_lake_pin_finish_requires_exact_scope(tmp_path, monkeypatch):
    from test_daily_selection_admission import CAT

    from joseph_dal.batch import select_preflight

    req, c1, c2, _pin = _covered_empty_catalog_request(tmp_path, monkeypatch)
    name = req.sources[CAT][0]
    inferred_req = replace(req, lake_snapshots={})
    checks = LakeChecks(inferred_req, inferred_req.sources)
    scope = frozenset({c1, c2})
    assert checks.pins[CAT].scope == scope

    _, partial = select_preflight(
        {c1},
        [name],
        req.providers,
        work_dir=tmp_path / "partial-work",
        cache_dir=tmp_path / "partial-cache",
        read_policy="local_first",
    )
    checks.verify(CAT, partial, frozenset({c1}), req.context.cutoff)
    assert checks.seen[CAT] == {c1}
    with pytest.raises(AdmissionError, match="lake snapshot scope differs"):
        checks.finish({})
    with pytest.raises(AdmissionError, match="lake snapshot scope differs"):
        checks.finish({CAT: frozenset({c1})})

    _, full = select_preflight(
        scope,
        [name],
        req.providers,
        work_dir=tmp_path / "full-work",
        cache_dir=tmp_path / "full-cache",
        read_policy="local_first",
    )
    checks.verify(CAT, full, scope, req.context.cutoff)
    checks.finish({})


def test_catalog_cutoff_groups_replay_from_same_snapshot(tmp_path, monkeypatch):
    from joseph_dal.contract_binding import (
        ContractBinding,
        contract_binding_scope,
        current_contract_binding,
    )
    from joseph_dal.lake_admission import LakeRows

    req, empty, populated, digest = _covered_empty_catalog_request(tmp_path, monkeypatch)
    cap = "future-contract-catalog"
    original_pin = req.lake_snapshots[cap]
    cutoffs = {empty: CAT_EMPTY_CUT, populated: CAT_EMPTY_CUT + timedelta(hours=1)}
    calls = []
    original_fetch = LakeRows.__call__

    def counted(reader, cells):
        calls.append(cells)
        return original_fetch(reader, cells)

    monkeypatch.setattr(LakeRows, "__call__", counted)
    active = ContractBinding(by_day={empty.day: ("CFFEX.IF2401",)})
    groups = {}
    with contract_binding_scope(active):
        with contract_binding_scope(None):
            for index, (cell, cutoff) in enumerate(cutoffs.items()):
                scope = frozenset({cell})
                group = replace(
                    req,
                    demands={cap: scope},
                    context=replace(req.context, cutoff=cutoff),
                    lake_snapshots={cap: LakePin(original_pin.root, digest, scope)},
                    work_dir=tmp_path / f"group-{index}" / "work",
                    cache_dir=tmp_path / f"group-{index}" / "cache",
                )
                materialized = admit_capabilities(group)
                manifest = materialized.capability(cap).candidates[0].result.manifest
                before_replay = len(calls)
                replay = admit_capabilities(
                    replace(
                        group,
                        read_policy="strict_local",
                        replay_manifests={cap: manifest},
                        work_dir=tmp_path / f"group-{index}" / "replay",
                        cache_dir=None,
                    )
                )
                assert len(calls) == before_replay
                assert replay.provenance[cap]["lake_snapshot"] == digest
                groups[cell] = list(replay.capability(cap).events({cell}, cutoff=cutoff))
        assert current_contract_binding() is active
    assert set(groups) == original_pin.scope
    assert groups[empty] == []
    assert len(groups[populated]) == 1
    assert len(calls) == len(cutoffs)


def test_catalog_binding_isolation_restores_on_error():
    from joseph_dal.contract_binding import (
        ContractBinding,
        contract_binding_scope,
        current_contract_binding,
    )

    active = ContractBinding(by_day={})
    with contract_binding_scope(active):
        with pytest.raises(RuntimeError, match="fixture failure"), contract_binding_scope(None):
            assert current_contract_binding() is None
            raise RuntimeError("fixture failure")
        assert current_contract_binding() is active


def test_terms_roster_accepts_verified_covered_empty(tmp_path, monkeypatch):
    from joseph_dal_lake.backfill import _terms_rosters

    from joseph_dal import CoverageCell

    req, empty, populated, pin = _covered_empty_catalog_request(tmp_path, monkeypatch)
    root = req.lake_snapshots["future-contract-catalog"].root
    request = {
        "exchange": "CFFEX",
        "catalog_binding": {
            "product": empty.symbol,
            "root": str(root),
            "digest": pin,
            "cutoffs": {
                empty.day.isoformat(): CAT_EMPTY_CUT.isoformat(),
                populated.day.isoformat(): CAT_EMPTY_CUT.isoformat(),
            },
        },
    }
    scope = frozenset(
        CoverageCell("execution-terms", cell.day, None) for cell in (empty, populated)
    )
    rosters = _terms_rosters(request, scope)
    assert rosters[empty.day] == ()
    assert rosters[populated.day] == ("CFFEX.ZZ2401",)


def test_terms_roster_missing_catalog_day_is_not_empty(tmp_path, monkeypatch):
    from joseph_dal_lake.backfill import _terms_rosters

    from joseph_dal import CoverageCell

    req, empty, _, pin = _covered_empty_catalog_request(tmp_path, monkeypatch)
    absent_day = empty.day - timedelta(days=1)
    request = {
        "exchange": "CFFEX",
        "catalog_binding": {
            "product": empty.symbol,
            "root": str(req.lake_snapshots["future-contract-catalog"].root),
            "digest": pin,
            "cutoffs": {absent_day.isoformat(): CAT_EMPTY_CUT.isoformat()},
        },
    }
    with pytest.raises((ValueError, RuntimeError)):
        _terms_rosters(request, frozenset({CoverageCell("execution-terms", absent_day, None)}))


def test_terms_roster_refuses_empty_stream_without_empty_proof(tmp_path, monkeypatch):
    from joseph_dal_lake import backfill

    from joseph_dal import CoverageCell

    req, _, populated, pin = _covered_empty_catalog_request(tmp_path, monkeypatch)
    root = req.lake_snapshots["future-contract-catalog"].root
    request = {
        "exchange": "CFFEX",
        "catalog_binding": {
            "product": populated.symbol,
            "root": str(root),
            "digest": pin,
            "cutoffs": {populated.day.isoformat(): CAT_EMPTY_CUT.isoformat()},
        },
    }
    original = backfill.admitted_catalog

    def empty_stream(*args):
        _, identities = original(*args)
        return [], identities

    monkeypatch.setattr(backfill, "admitted_catalog", empty_stream)
    with pytest.raises(ValueError, match="empty or unknown"):
        backfill._terms_rosters(
            request, frozenset({CoverageCell("execution-terms", populated.day, None)})
        )


def test_snapshot_known_at_same_instant_and_tampering(tmp_path, monkeypatch):
    from datetime import timezone

    from joseph_dal.lake_admission import _key
    from joseph_dal.row_provider import RowFetchResult
    from joseph_dal.row_registration import register_row_provider

    utc = datetime(2025, 4, 9, 10, tzinfo=UTC)
    local = utc.astimezone(timezone(timedelta(hours=8)))
    assert _key({"known_at": utc}) == _key({"known_at": local})
    assert _key({"known_at": utc}) != _key({"known_at": utc + timedelta(seconds=1)})
    assert _key({"known_at": utc}) != _key({"known_at": utc.replace(tzinfo=None)})
    assert _key({"known_at": utc}) != _key({})
    assert _key({"known_at": utc}) != _key({"known_at": None})
    assert _key({"nested": {"known_at": utc}}) != _key({"nested": {"known_at": local}})

    root = tmp_path / "lake"
    pin, cell = snapshot(root, "future-bar")
    req = request_for(tmp_path, monkeypatch, root, pin, cell)
    name = req.sources["future-bar"][0]
    spec = req.providers[name].provider.row_spec

    def provider_with(transform):
        def fetch(cells):
            result = spec.fetch(cells)
            return RowFetchResult(
                [transform(row) for row in result.rows],
                covered_empty=result.covered_empty,
                completeness=result.completeness,
            )

        return register_row_provider(replace(spec, fetch=fetch), registry=default_registry())

    equivalent = provider_with(
        lambda row: {**row, "known_at": row["known_at"].astimezone(timezone(timedelta(hours=8)))}
    )
    assert admit_capabilities(replace(req, providers={name: equivalent})).capability(
        "future-bar"
    ).scope == {cell}
    forged = provider_with(lambda row: {**row, "close": row["close"] + 1})
    with pytest.raises(AdmissionError, match="decoded revisions disagree"):
        admit_capabilities(
            replace(
                req,
                providers={name: forged},
                cache_dir=tmp_path / "value-cache",
                work_dir=tmp_path / "value-work",
            )
        )


def test_snapshot_rejects_non_dict_decoded_row_and_earlier_known_at(tmp_path, monkeypatch):
    from types import MappingProxyType

    from joseph_dal import lake_admission

    root = tmp_path / "lake"
    pin, cell = snapshot(root, "future-bar")
    req = request_for(tmp_path, monkeypatch, root, pin, cell)
    decode = lake_admission._decode_scoped

    def wrapped(transform):
        def altered(*args):
            for decoded_cell, stamp, row in decode(*args):
                yield decoded_cell, stamp, transform(row)

        return altered

    class RowView(dict):
        def get(self, key, default=None):
            value = super().get(key, default)
            return value.replace(microsecond=0) if key == "known_at" else value

    for label, transform, message in (
        ("mapping", lambda row: MappingProxyType(row), "unsupported row metadata type"),
        (
            "earlier",
            lambda row: {**row, "known_at": row["known_at"] - timedelta(seconds=1)},
            "decoded revisions disagree with snapshot",
        ),
        (
            "subclass",
            lambda row: RowView({**row, "known_at": row["known_at"] + timedelta(microseconds=1)}),
            "decoded revisions disagree with snapshot",
        ),
    ):
        monkeypatch.setattr(lake_admission, "_decode_scoped", wrapped(transform))
        with pytest.raises(AdmissionError, match=message):
            admit_capabilities(
                replace(req, cache_dir=tmp_path / f"{label}-cache", work_dir=tmp_path / label)
            )


@pytest.mark.parametrize("damage", ["clocks", "scope"])
def test_full_role_proof_requires_current_coverage(tmp_path, monkeypatch, damage):
    from datetime import date
    from types import SimpleNamespace

    from joseph_dal import AdmissionError, lake_snapshot, manifest_replay
    from joseph_dal.coverage import CoverageCell

    cap = "future-contract-catalog" if damage == "clocks" else "trading-calendar"
    cell = CoverageCell(cap, date(2025, 1, 2), "CFFEX.IF")
    scope = frozenset({cell})
    pin = SimpleNamespace(root=tmp_path, digest="a" * 64, scope=scope)
    lake = SimpleNamespace(pins={cap: pin}, seen={cap: set()})
    role = SimpleNamespace(kind="snapshot", covered=scope)
    bundle = SimpleNamespace(roles={cap: role})
    entry = SimpleNamespace(
        scope=scope,
        receipts=(object(),) if damage == "clocks" else (),
        clocks={cell: object()},
        empty=frozenset(),
    )
    monkeypatch.setattr(lake_snapshot, "_cached_snapshot", lambda key: entry)
    assert manifest_replay._reuse_role_scopes(bundle, lake)
    assert lake.seen[cap] == scope
    lake.seen[cap] = set()
    if damage == "clocks":
        entry.clocks.clear()
    else:
        entry.scope = frozenset()
    assert not manifest_replay._reuse_role_scopes(bundle, lake)
    assert not lake.seen[cap]
    with pytest.raises(AdmissionError, match="lacks complete catalog clocks|outside scope"):
        manifest_replay.verify_snapshot_role_scopes(None, bundle, lake, {})
    lake.seen[cap].add(CoverageCell(cap, date(2025, 1, 3), "CFFEX.IF"))
    with pytest.raises(AdmissionError, match="outside fixed scope"):
        manifest_replay.verify_snapshot_role_scopes(None, bundle, lake, {})


@pytest.mark.parametrize("catalog", [True, False])
def test_prepared_scope_reuses_only_immutable_comparison(tmp_path, monkeypatch, catalog):
    import os
    from datetime import date
    from types import MappingProxyType, SimpleNamespace

    from joseph_dal import lake_snapshot
    from joseph_dal import manifest_replay as replay
    from joseph_dal.coverage import CoverageCell

    cap = "future-contract-catalog" if catalog else "trading-calendar"
    cell = CoverageCell(cap, date(2025, 1, 2), "CFFEX.IF" if catalog else None)
    scope = frozenset({cell})
    pin = LakePin(tmp_path, "a" * 64, scope)
    role = replay.BundleRole(cap, "source", "v1", (), scope, "snapshot", pin)
    plan = replay.BundleManifestPlan(MappingProxyType({cap: role}))
    prepared = replay._PreparedBundle(os.getpid(), tmp_path, "b" * 64, (tmp_path,), plan)
    monkeypatch.setattr(replay, "_prepared_bundle", prepared)
    lake = SimpleNamespace(pins={cap: pin}, seen={cap: set()})
    entry = SimpleNamespace(
        scope=frozenset({cell}), clocks={cell: object()}, receipts=(object(),) if catalog else ()
    )
    checked = []

    def snapshot(key):
        checked.append(key)
        return entry

    monkeypatch.setattr(lake_snapshot, "_cached_snapshot", snapshot)
    assert replay._reuse_role_scopes(plan, lake)
    assert prepared.compared[cap]() is entry.scope
    lake.seen[cap] = set()
    assert replay._reuse_role_scopes(plan, lake)
    assert len(checked) == 2
    lake.seen[cap] = {CoverageCell(cap, date(2025, 1, 3), cell.symbol)}
    with pytest.raises(AdmissionError, match="outside fixed scope"):
        replay._reuse_role_scopes(plan, lake)
    lake.seen[cap] = set()
    if catalog:
        entry.clocks.clear()
        assert not replay._reuse_role_scopes(plan, lake)
        entry.clocks[cell] = object()
    entry.scope = frozenset()
    assert not replay._reuse_role_scopes(plan, lake)
    entry.scope = {cell}
    assert replay._reuse_role_scopes(plan, lake)
    entry.scope.clear()
    lake.seen[cap] = set()
    assert not replay._reuse_role_scopes(plan, lake)
    assert not lake.seen[cap]


@pytest.mark.parametrize(
    "offsets, expected_revisions",
    [
        ((3, 0, 1, 2), 2),  # Month-end alone misses the first month's maximum.
        ((1, 0, 1, 2), 1),  # Equality across months is allowed.
        ((1, 0, 2, 2), 1),
        ((5, 0, 4, 2, 1, 3), 3),  # Three interleaved months.
    ],
)
def test_calendar_snapshot_merges_observation_clocks(
    tmp_path, monkeypatch, offsets, expected_revisions
):
    from test_export import calendar_provider, providers_map
    from test_lake_snapshot import FETCH, D, E

    from joseph_dal import CoverageCell, write_bundle_manifest
    from joseph_dal.export import export_window
    from joseph_dal.lake_snapshot import Cutover, LakeExport, publish_snapshot
    from joseph_dal.preflight import _cells
    from joseph_dal.row_provider import RowProviderError
    from joseph_dal.streaming import _plan_segments

    cap = "trading-calendar"
    root = tmp_path / "lake"
    days = [D - timedelta(days=1), D, E, E + timedelta(days=1)]
    windows = [(days[0], D), (E, days[-1])]
    if len(offsets) == 6:
        windows.append((E.replace(month=3), E.replace(month=3, day=2)))
        days.extend(windows[-1])
    stamps = {day: FETCH + timedelta(seconds=n) for day, n in zip(days, offsets, strict=True)}
    cells = frozenset(CoverageCell(cap, day, None) for day in days)

    def fetch(demand):
        return [
            {
                "day": cell.day.isoformat(),
                "symbol": None,
                "is_trading": cell.day != E,
                "timestamp": stamps[cell.day].isoformat(),
                "known_at": stamps[cell.day].isoformat(),
            }
            for cell in demand
        ]

    cal = calendar_provider(fetch=fetch)
    if expected_revisions > 1:
        with pytest.raises(RowProviderError, match="row timestamps overlap partition order"):
            list(cal.registration.provider().acquire(cells, target_dir=tmp_path))
    exports = []
    for start, end in windows:
        doc = export_window(
            cal.provider_id,
            cap,
            start=start,
            end=end,
            providers=providers_map(cal),
            sources={cap: [cal.provider_id]},
            lake_dir=root / str(start),
        )
        rid = doc["chunks"][0]["revisions"][0]["record"]["revision_id"]
        exports.append(
            LakeExport(doc, {rid: max(stamps.values())}, "UTC", "boolean", "v1", "identity")
        )
    pin = publish_snapshot(
        root,
        exports,
        cells,
        cutover=Cutover("test", cap, None, days[-1], cal.provider_id, "later"),
        parent=None,
    )
    role = {"root": str(root), "pin": pin, "scope": _cells(cells)}
    req = replace(
        request_for(tmp_path, monkeypatch, root, pin, next(iter(cells))),
        demands={cap: cells},
        lake_snapshots={},
        context=AdmissionContext(),
        manifest=write_bundle_manifest(tmp_path / "bundle.json", {cap: role}),
        read_policy="strict_local",
    )
    result = admit_capabilities(req)
    revisions = result.capability(cap).result.revisions
    assert len(revisions) == expected_revisions
    assert frozenset().union(*(item.scope for item in revisions)) == cells
    assert sum(len(item.scope) for item in revisions) == len(cells)
    if expected_revisions > 1:
        assert _plan_segments(revisions) == [("merge", tuple(revisions))]
    events = list(result.iter_events(cap))
    assert [at for at, _ in events] == sorted(stamps.values())
    assert {row["day"]: (at, row["known_at"], row["is_trading"]) for at, row in events} == {
        day: (stamp, stamp.isoformat(), day != E) for day, stamp in stamps.items()
    }
    with pytest.raises(AdmissionError, match="cutoff"):
        admit_capabilities(replace(req, context=AdmissionContext(cutoff=FETCH)))


def test_reference_replay_is_bound_to_bundle_and_selected_source(tmp_path, monkeypatch):
    import json

    from test_futures_schema import STAMP
    from test_manifest_replay import _bundle, _request, _snap_role, _two_cell_lake

    from joseph_dal import role_from_preflight_manifest, row_registration

    root, pin, first, second, providers, pid = _two_cell_lake(tmp_path)
    cap = first.capability_id
    role = _snap_role(root, pin, {first, second})
    ref = _bundle(tmp_path, {cap: dict(role, root=root.name)})
    req = _request(
        tmp_path,
        "prepare",
        {cap: {first}},
        {cap: [pid]},
        providers,
        ref,
        context=AdmissionContext(cutoff=STAMP + timedelta(hours=1)),
        persist_manifest=True,
        read_policy="strict_local",
    )

    def unexpected(*args, **kwargs):
        pytest.fail("fixed snapshot published a derived revision")

    monkeypatch.setattr(row_registration, "publish_revision", unexpected)
    prepared = admit_capabilities(req)
    doc = json.loads((req.work_dir / cap / "manifest.json").read_text())
    assert doc == prepared.capability(cap).result.manifest
    assert role_from_preflight_manifest(doc) == _snap_role(root, pin, {first})
    (item,) = doc["revisions"]
    assert Path(item["root"]).parent == root / "objects"
    assert item["record"]["source"] == "two-bar-src"
    assert doc["source"] == f"{pid}.{pin}"
    (selected,) = prepared.capability(cap).result.revisions
    assert selected.provider.coverage(selected.revision).cells == {first}
    with pytest.raises(ValueError, match="direct revision scope"):
        list(
            selected.provider.iter_events_scoped(selected.revision, cap, cells=frozenset({second}))
        )
    assert [r["volume"] for r in prepared.events(cap)] == [10.0]
    replay = replace(req, manifest=None, replay_manifests={cap: doc}, persist_manifest=False)
    assert list(admit_capabilities(replay).events(cap)) == list(prepared.events(cap))
    with pytest.raises(AdmissionError):
        admit_capabilities(replace(replay, demands={cap: {second}}))
    with pytest.raises(AdmissionError):
        admit_capabilities(
            replace(replay, context=AdmissionContext(cutoff=STAMP - timedelta(hours=1)))
        )
    for bad in [
        dict(doc, revisions=[dict(item, root=str(tmp_path))]),
        dict(doc, revisions=[dict(item, record=dict(item["record"], source="other"))]),
        dict(doc, snapshot=dict(doc["snapshot"], pin="0" * 64)),
        dict(doc, snapshot=None),
    ]:
        with pytest.raises(AdmissionError):
            admit_capabilities(replace(replay, replay_manifests={cap: bad}))
    ref.path.write_bytes(ref.path.read_bytes() + b" ")
    with pytest.raises(AdmissionError, match="sha256"):
        admit_capabilities(replay)
    ref.path.unlink()
    with pytest.raises(AdmissionError, match="unreadable"):
        admit_capabilities(replay)


def test_direct_revision_matches_snapshot_and_binds_files(tmp_path):
    from contextlib import closing

    from joseph_dal_lake import lake_future_bar

    from joseph_dal.lake_admission import direct_revision
    from joseph_dal.lake_snapshot import _snapshot_inputs
    from joseph_dal.row_registration import register_row_provider
    from joseph_dal.streaming import open_stream

    pin, cell = snapshot(tmp_path, "future-bar")
    cells = frozenset({cell})
    expected, _, _ = _snapshot_inputs(tmp_path, pin, cells)
    spec = lake_future_bar.create(root=str(tmp_path), pin=pin)
    registration = register_row_provider(spec, registry=default_registry(), transports=("file",))
    from joseph_dal.verify import count_hash_bytes

    with count_hash_bytes() as hashed:
        scoped = direct_revision(registration, LakePin(tmp_path, pin, cells), cells)
    assert hashed[0] == 0
    assert scoped is not None
    assert scoped.scope == cells
    with closing(open_stream([scoped], "future-bar")) as stream:
        assert stream.next() == expected[0]
        assert stream.peek() is None
    (tmp_path / f"{pin}.json").write_text("corrupted")
    with pytest.raises(ValueError), closing(open_stream([scoped], "future-bar")) as stream:
        stream.peek()


def test_unverified_inputs_do_not_enable_direct_path(tmp_path):
    from joseph_dal_lake import lake_future_bar

    from joseph_dal.lake_admission import direct_revision
    from joseph_dal.lake_snapshot import _clear_snapshot_pure_cache
    from joseph_dal.row_registration import register_row_provider

    pin, cell = snapshot(tmp_path, "future-bar")
    _clear_snapshot_pure_cache()
    cells = frozenset({cell})
    spec = lake_future_bar.create(root=str(tmp_path), pin=pin)
    registration = register_row_provider(spec, registry=default_registry(), transports=("file",))
    assert direct_revision(registration, LakePin(tmp_path, pin, cells), cells) is None


def test_direct_rejects_outside_role(tmp_path):
    from dataclasses import replace

    from joseph_dal_lake import lake_future_bar

    from joseph_dal.lake_admission import direct_revision
    from joseph_dal.lake_snapshot import _snapshot_inputs
    from joseph_dal.row_registration import register_row_provider

    pin, cell = snapshot(tmp_path, "future-bar")
    cells = frozenset({cell})
    _snapshot_inputs(tmp_path, pin, cells)
    spec = lake_future_bar.create(root=str(tmp_path), pin=pin)
    registration = register_row_provider(spec, registry=default_registry(), transports=("file",))
    other = replace(cell, symbol="CFFEX.IF2402")
    with pytest.raises(ValueError, match="outside snapshot role"):
        direct_revision(registration, LakePin(tmp_path, pin, cells), frozenset({other}))


def test_direct_reference_restarts_without_caches_after_new_publication(tmp_path):
    import json
    import subprocess
    import sys

    from test_manifest_replay import STAMP, _bundle, _request, _snap_role, _two_cell_lake

    from joseph_dal.lake_snapshot import Cutover, LakeExport, publish_snapshot
    from joseph_dal.row_store import _pack

    root, pin, first, second, providers, pid = _two_cell_lake(tmp_path)
    cap = first.capability_id
    ref = _bundle(tmp_path, {cap: _snap_role(root, pin, {first, second})})
    req = _request(
        tmp_path, "first", {cap: {first}}, {cap: [pid]}, providers, ref, read_policy="strict_local"
    )
    prepared = admit_capabilities(req)
    manifest = prepared.capability(cap).result.manifest
    saved = tmp_path / "saved.json"
    saved.write_text(json.dumps(manifest))
    doc = json.loads((root / "batch" / "export-manifest.json").read_text())
    rid = manifest["revisions"][0]["record"]["revision_id"]
    newer = publish_snapshot(
        root,
        [LakeExport(doc, {rid: STAMP}, "UTC", "fraction", "v1", "identity")],
        [first, second],
        cutover=Cutover("test", cap, None, second.day, "two-bar-src", "later"),
        parent=pin,
    )
    assert newer != pin
    expected = json.loads(json.dumps(_pack(list(prepared.events(cap)))))
    child = """
import json, sys
from pathlib import Path
import joseph_dal_lake
from joseph_dal import AdmissionRequest, admit_capabilities
from joseph_dal.batch import discover_batch_providers
from joseph_dal.export import _demand_from_json
from joseph_dal.row_store import _pack
from joseph_dal.schemas import default_registry
saved = Path(sys.argv[1])
doc = json.loads(saved.read_bytes())
link, cap = doc["snapshot"], doc["capability_id"]
pid = link["provider"]
providers = discover_batch_providers(
    [joseph_dal_lake], provider_ids={pid}, schemas=default_registry(),
    provider_settings={pid: {"root":link["root"],"pin":link["pin"]}},
)
result = admit_capabilities(AdmissionRequest(
    demands={cap: _demand_from_json(doc["demand"])}, sources={cap: [pid]},
    providers=providers, work_dir=Path.cwd() / "work", read_policy="strict_local",
    replay_manifests={cap: saved},
))
assert result.capability(cap).result.manifest["snapshot"] == link
print(json.dumps(_pack(list(result.events(cap)))))
"""
    home = tmp_path / "empty"
    home.mkdir()
    run = subprocess.run(
        [sys.executable, "-c", child, str(saved)],
        cwd=home,
        check=True,
        env={
            "HOME": str(home),
            "TMPDIR": str(home),
            "XDG_CACHE_HOME": str(home / "cache"),
            "JOSEPH_DAL_VERIFY_CACHE": str(home / "verify"),
        },
        text=True,
        stdout=subprocess.PIPE,
    )
    assert json.loads(run.stdout) == expected
    assert not list(home.rglob("*.parquet"))
    assert not list(home.rglob("receipt.json"))


def test_fixed_mixed_sources_retain_materialization_and_old_replay(tmp_path):
    import joseph_dal_lake
    from test_export import calendar_provider, providers_map
    from test_manifest_replay import D1, D2, STAMP, _bundle, _request, _snap_role, _spec
    from test_v2_export import bar_row

    from joseph_dal import CoverageCell
    from joseph_dal.export import export_window
    from joseph_dal.lake_snapshot import Cutover, LakeExport, publish_snapshot
    from joseph_dal.row_registration import register_row_provider

    root = tmp_path / "mixed"
    cap, pid = "future-bar", "lake_future_bar"
    demand = []
    exports = []
    for source, day in (("early", D1), ("late", D2)):
        row = dict(bar_row(), day=day.isoformat())
        demand.append(CoverageCell(cap, day, row["symbol"]))
        reg = register_row_provider(
            _spec(cap, source, lambda cells, r=row: [r]), registry=default_registry()
        )
        export = export_window(
            source,
            cap,
            start=day,
            end=day,
            symbols=[row["symbol"]],
            providers=providers_map(calendar_provider()) | {source: reg},
            sources={"trading-calendar": ["fixture-cal"]},
            lake_dir=root / source,
        )
        rid = export["chunks"][0]["revisions"][0]["record"]["revision_id"]
        exports.append(LakeExport(export, {rid: STAMP}, "UTC", "fraction", "v1", "identity"))
    pin = publish_snapshot(
        root, exports, demand, cutover=Cutover("test", cap, None, D1, "early", "late"), parent=None
    )
    providers = discover_batch_providers(
        [joseph_dal_lake],
        provider_ids={pid},
        schemas=default_registry(),
        provider_settings={pid: {"root": str(root), "pin": pin}},
    )
    ref = _bundle(tmp_path, {cap: _snap_role(root, pin, demand)})
    req = _request(tmp_path, "mixed", {cap: demand}, {cap: [pid]}, providers, ref)
    result = admit_capabilities(req)
    doc = result.capability(cap).result.manifest
    assert "snapshot" not in doc
    assert [row["data_provider"] for row in result.events(cap)] == ["early", "late"]
    replay = replace(req, manifest=None, replay_manifests={cap: doc}, read_policy="strict_local")
    assert list(admit_capabilities(replay).events(cap)) == list(result.events(cap))
    obj = Path(doc["revisions"][0]["root"])
    obj.rename(tmp_path / "removed-revision")
    with pytest.raises(AdmissionError):
        admit_capabilities(replay)


def test_direct_replay_cannot_downgrade_verification_or_repair_missing_source(
    tmp_path, monkeypatch
):
    from test_manifest_replay import _bundle, _lake_env, _request, _snap_role

    root, pin, cell, providers, pid, _, _ = _lake_env(tmp_path)
    cap = cell.capability_id
    ref = _bundle(tmp_path, {cap: _snap_role(root, pin, {cell})})
    req = _request(
        tmp_path, "normal", {cap: {cell}}, {cap: [pid]}, providers, ref, read_policy="strict_local"
    )
    result = admit_capabilities(req)
    doc = result.capability(cap).result.manifest
    replay = replace(req, manifest=None, replay_manifests={cap: doc})
    with monkeypatch.context() as strong:
        strong.setenv("JOSEPH_DAL_FULL_VERIFICATION", "1")
        with pytest.raises(AdmissionError, match="original fixed bundle"):
            admit_capabilities(replay)
        full = admit_capabilities(replace(req, work_dir=tmp_path / "full"))
        assert "snapshot" not in full.capability(cap).result.manifest
        assert list(full.events(cap)) == list(result.events(cap))
    obj = Path(doc["revisions"][0]["root"])
    obj.rename(tmp_path / "removed")
    with pytest.raises(AdmissionError):
        admit_capabilities(req)
    with pytest.raises(AdmissionError):
        admit_capabilities(replay)
    assert not list(req.work_dir.rglob("*.parquet"))


def test_oversized_fixed_bundle_skips_speculative_snapshot_selection(tmp_path, monkeypatch):
    from test_manifest_replay import _bundle, _lake_env, _request, _snap_role

    from joseph_dal import lake_snapshot

    root, pin, cell, providers, pid, _, _ = _lake_env(tmp_path)
    cap = cell.capability_id
    ref = _bundle(tmp_path, {cap: _snap_role(root, pin, {cell})})
    req = _request(tmp_path, "over-budget", {cap: {cell}}, {cap: [pid]}, providers, ref)
    monkeypatch.setattr(lake_snapshot, "_PURE_CACHE_MAX_INPUT_BYTES", 1)
    selected = []
    select = lake_snapshot._select

    def measure(*args, **kwargs):
        selected.append(args[2])
        return select(*args, **kwargs)

    monkeypatch.setattr(lake_snapshot, "_select", measure)
    result = admit_capabilities(req)
    assert "snapshot" not in result.capability(cap).result.manifest
    assert [row["close"] for row in result.events(cap)] == [11.0]
    # Match legacy materialization and independent LakeChecks, without a third scan.
    assert selected == [frozenset({cell})] * 2


def test_direct_reference_preserves_disk_projection_on_reopen(tmp_path):
    from test_manifest_replay import _bundle, _request, _snap_role, _two_cell_lake

    from joseph_dal.lake_snapshot import _clear_snapshot_pure_cache
    from joseph_dal.partitioned import decoded_rows

    root, pin, first, second, providers, pid = _two_cell_lake(tmp_path)
    cap = first.capability_id
    ref = _bundle(tmp_path, {cap: _snap_role(root, pin, {first, second})})
    req = _request(tmp_path, "cold", {cap: {first}}, {cap: [pid]}, providers, ref)
    expected = list(admit_capabilities(req).events(cap))
    _clear_snapshot_pure_cache()
    before = decoded_rows()
    reopened = admit_capabilities(replace(req, work_dir=tmp_path / "reopen"))
    assert reopened.capability(cap).result.manifest["snapshot"]["pin"] == pin
    assert list(reopened.events(cap)) == expected
    # One partition pass. Arrow can decline the predicate for a storage layout.
    assert 1 <= decoded_rows() - before <= 2
