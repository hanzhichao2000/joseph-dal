from dataclasses import replace
from datetime import UTC, datetime, timedelta
from pathlib import Path

import pytest
from test_v2_export import snapshot

from joseph_dal import AdmissionContext, AdmissionError, AdmissionRequest, admit_capabilities
from joseph_dal.batch import discover_batch_providers
from joseph_dal.lake_admission import LakePin
from joseph_dal.schemas import default_registry


def request_for(tmp_path, monkeypatch, root, pin, cell):
    monkeypatch.syspath_prepend(str(Path(__file__).resolve().parents[1] / "providers/lake/src"))
    import joseph_dal_lake

    cap = cell.capability_id
    name = "lake_" + cap.replace("-", "_")
    providers = discover_batch_providers(
        [joseph_dal_lake],
        provider_ids={name},
        schemas=default_registry(futures_v2=True),
        provider_settings={name: {"root": str(root), "pin": pin, "futures_v2": True}},
    )
    return AdmissionRequest(
        demands={cap: [cell]},
        providers=providers,
        sources={cap: [name]},
        work_dir=tmp_path / "work",
        cache_dir=tmp_path / "cache",
        futures_v2=True,
        context=AdmissionContext(authority_binding="futures"),
        lake_snapshots={cap: LakePin(root, pin, frozenset({cell}))},
    )


def test_governed_window(tmp_path, monkeypatch):
    root = tmp_path / "lake"
    cap = "future-bar"
    pin, cell = snapshot(root, cap)
    req = request_for(tmp_path, monkeypatch, root, pin, cell)
    with pytest.raises(AdmissionError, match="lake"):
        admit_capabilities(replace(req, lake_snapshots={}))
    window = admit_capabilities(req)
    assert window.provenance[cap]["lake_snapshot"] == pin
    warm = replace(req, work_dir=tmp_path / "warm")
    assert admit_capabilities(warm).capability(cap).scope == {cell}
    (root / f"{pin}.json").write_text("{}")
    with pytest.raises(AdmissionError, match="lake"):
        admit_capabilities(warm)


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
    from joseph_dal.row_registration import register_row_provider

    root = tmp_path / "lake"
    cap = "future-bar"
    pin, cell = snapshot(root, cap)
    req = request_for(tmp_path, monkeypatch, root, pin, cell)
    name = req.sources[cap][0]
    reg = req.providers[name]
    spoof = replace(reg.provider.row_spec, fetch=lambda cells: pytest.fail("unexpected fallback"))
    plain = register_row_provider(spoof, registry=default_registry(futures_v2=True))
    with pytest.raises(AdmissionError, match="identity"):
        admit_capabilities(replace(req, providers={name: plain}))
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
    context = replace(base.context, project_catalog_to_observation=True)
    req = replace(base, context=context, demands={CAT: {CELL}})
    assert admit_capabilities(req).derived_demands == {CAP: {A, B}}
    with pytest.raises(AdmissionError, match="derived"):
        admit_capabilities(
            replace(
                req,
                sources={CAT: req.sources[CAT]},
                lake_snapshots={CAT: req.lake_snapshots[CAT]},
                work_dir=tmp_path / "incomplete",
            )
        )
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

            reg = register_row_provider(
                replace(spec, fetch=fetch), registry=default_registry(futures_v2=True)
            )
        doc = export_window(
            name,
            cap,
            start=PREV,
            end=PREV,
            providers=providers_map(calendar_provider()) | {name: reg},
            symbols=sorted(c.symbol for c in cells),
            sources={"trading-calendar": ["fixture-cal"]},
            lake_dir=path / "batch",
            futures_v2=True,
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
            FuturesUniverseFilter(futures_v2=True)
            .resolve(DAY, PREV, inputs, "CFFEX.IF$1", "i", {})
            .contract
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

    wrong = register_row_provider(
        replace(spec, fetch=changed), registry=default_registry(futures_v2=True)
    )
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
        schemas=default_registry(futures_v2=True),
        provider_settings={name: {"root": str(root), "pin": pin, "futures_v2": True}},
    )
    scope = frozenset({CAT_C1, CAT_C2})
    req = AdmissionRequest(
        demands={CAT: {CAT_C1, CAT_C2}},
        providers=providers,
        sources={CAT: [name]},
        work_dir=tmp_path / "work",
        cache_dir=tmp_path / "cache",
        futures_v2=True,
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
    result = FuturesUniverseFilter(futures_v2=True).resolve(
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
