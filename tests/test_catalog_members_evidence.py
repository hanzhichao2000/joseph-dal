from datetime import UTC, date, datetime

import pytest

from joseph_dal.coverage import CoverageCell
from joseph_dal.row_provider import RowFetchResult, RowProviderError, RowProviderSpec
from joseph_dal.row_registration import _fetch, _validate_catalog_members

DAY = date(2024, 1, 3)
STAMP = datetime(2024, 1, 3, 7, tzinfo=UTC)
FETCH = datetime(2024, 1, 3, 8, tzinfo=UTC)
CELL = CoverageCell("future-contract-catalog", DAY, "CFFEX.IF")
ROW = {"day": DAY, "product": "CFFEX.IF", "symbol": "CFFEX.IF2406"}


def source_evidence(contracts, fetched_at=None, convention="synthetic-research-clock"):
    return {
        "source": "example-source",
        "receipt_sha256": "1" * 64,
        "contracts": contracts,
        "fetched_at": fetched_at,
        "availability_convention": convention,
    }


def fetch(rows, members, *, empty=frozenset(), validate_only=False):
    result = RowFetchResult(
        rows,
        empty,
        {CELL: STAMP},
        {CELL: members},
        research_mode=True,
        catalog_evidence={CELL: source_evidence(members)},
    )
    spec = RowProviderSpec(
        provider_id="catalog-example",
        capability_id=CELL.capability_id,
        fields=(),
        pit_fields=(),
        cell_key=lambda row: CELL,
        fetch=lambda cells: result,
    )
    if validate_only:
        _validate_catalog_members(
            spec,
            frozenset({CELL}),
            [(CELL, row) for row in rows],
            empty,
            {CELL: STAMP},
            {CELL: members},
        )
        return
    collected = {}
    _fetch(spec, frozenset({CELL}), research_members_out=collected, research_evidence_out={})
    return collected


def test_independent_members_match_rows_and_empty():
    fetch([ROW], (ROW["symbol"],), validate_only=True)
    fetch([], (), empty=frozenset({CELL}), validate_only=True)
    assert fetch([ROW], (ROW["symbol"],)) == {CELL: (ROW["symbol"],)}


@pytest.mark.parametrize(
    ("rows", "members"),
    [
        ([ROW], ("CFFEX.IF2406", "CFFEX.IF2409")),
        ([ROW, ROW], ("CFFEX.IF2406",)),
        ([ROW], ("CFFEX.IF2406", "CFFEX.IF2406")),
        ([dict(ROW, day=date(2024, 1, 4))], ("CFFEX.IF2406",)),
        ([dict(ROW, product="CFFEX.IC")], ("CFFEX.IF2406",)),
        ([dict(ROW, symbol="CFFEX.IC2406")], ("CFFEX.IC2406",)),
    ],
)
def test_independent_members_reject_invalid_partitions(rows, members):
    with pytest.raises(RowProviderError):
        fetch(rows, members)


def _research_revision(
    tmp_path, *, mode=True, listing=None, symbol=ROW["symbol"], fetched_at=FETCH
):
    from joseph_dal.row_registration import register_row_provider
    from joseph_dal.schemas import default_registry
    from joseph_dal.verify import admit_receipt_file

    schema = default_registry().for_capability(CELL.capability_id)
    row = dict(
        ROW,
        symbol=symbol,
        listing_date=listing,
        maturity_date=date(2024, 6, 21),
        multiplier=300.0,
        tick_size=0.2,
        timestamp=STAMP,
        known_at=STAMP,
        fetched_at=fetched_at,
        availability_basis="assumed" if mode else "observed",
        historical_known_at=None,
        availability_convention="synthetic-research-clock",
        field_known_at=dict.fromkeys(
            ("product", "symbol", "listing_date", "maturity_date", "multiplier", "tick_size"), STAMP
        ),
    )
    if listing is None:
        row["missing"] = ["listing_date"]
    result = RowFetchResult(
        [row],
        completeness={CELL: STAMP},
        catalog_members={CELL: (symbol,)} if mode else {},
        research_mode=mode,
        catalog_evidence={CELL: source_evidence((symbol,), fetched_at)} if mode else {},
    )
    spec = RowProviderSpec(
        provider_id="example-catalog",
        capability_id=CELL.capability_id,
        fields=schema.fields,
        pit_fields=schema.pit_fields,
        cell_key=lambda row: CELL,
        fetch=lambda cells: result,
    )
    reg = register_row_provider(spec, registry=default_registry())
    target = tmp_path / "target"
    target.mkdir()
    root = next(reg.provider().acquire(frozenset({CELL}), target_dir=target))
    return reg.provider, root, admit_receipt_file(root, "receipt.json")


def test_publish_and_explicit_research_replay(tmp_path):
    from datetime import timedelta

    from joseph_dal.row_store import CATALOG_MEMBERS_PATH, iter_rows

    provider, root, revision = _research_revision(tmp_path)
    assert CATALOG_MEMBERS_PATH in {f.path for f in revision.record.files}
    with pytest.raises(TypeError, match="_research"):
        iter_rows(revision, spec=provider.row_spec, _research=True)
    with pytest.raises(RowProviderError, match="explicit research replay"):
        provider.coverage(revision)
    with pytest.raises(RowProviderError, match="explicit research replay"):
        list(provider.iter_events(revision, CELL.capability_id))
    with pytest.raises(RowProviderError, match="late research"):
        list(
            provider.iter_research_catalog(
                revision, cells=frozenset({CELL}), cutoff=STAMP - timedelta(seconds=1)
            )
        )
    events = list(provider.iter_research_catalog(revision, cells=frozenset({CELL}), cutoff=STAMP))
    row = events[0][2]
    assert row["listing_date"] is None and row["missing"] == ["listing_date"]
    assert row["fetched_at"] == datetime(2024, 1, 3, 8, tzinfo=UTC)
    assert row["historical_known_at"] is None
    assert row["availability_basis"] == "assumed"
    assert row["availability_convention"] == "synthetic-research-clock"
    (root / CATALOG_MEMBERS_PATH).write_text("[]")
    from joseph_dal.verify import RevisionVerificationError

    with pytest.raises(RevisionVerificationError):
        list(provider.iter_research_catalog(revision, cells=frozenset({CELL}), cutoff=STAMP))


def test_default_rejects_missing_listing(tmp_path):
    with pytest.raises(RowProviderError, match="listing_date"):
        _research_revision(tmp_path, mode=False)


def test_known_listing_after_session_remains_invalid(tmp_path):
    with pytest.raises(RowProviderError, match="listing_date"):
        _research_revision(tmp_path, listing=date(2024, 1, 4))


def test_explicit_empty_roster_replays_as_empty(tmp_path):
    from joseph_dal.row_registration import register_row_provider
    from joseph_dal.schemas import default_registry
    from joseph_dal.verify import admit_receipt_file

    schema = default_registry().for_capability(CELL.capability_id)
    result = RowFetchResult(
        [],
        frozenset({CELL}),
        {CELL: STAMP},
        {CELL: ()},
        research_mode=True,
        catalog_evidence={CELL: source_evidence(())},
    )
    spec = RowProviderSpec(
        "empty-catalog",
        CELL.capability_id,
        schema.fields,
        schema.pit_fields,
        lambda row: CELL,
        lambda cells: result,
    )
    provider = register_row_provider(spec, registry=default_registry()).provider
    target = tmp_path / "target"
    target.mkdir()
    root = next(provider().acquire(frozenset({CELL}), target_dir=target))
    revision = admit_receipt_file(root, "receipt.json")
    assert (
        list(provider.iter_research_catalog(revision, cells=frozenset({CELL}), cutoff=STAMP)) == []
    )

    from datetime import timedelta

    from joseph_dal import AdmissionContext, AdmissionRequest, admit_capabilities
    from joseph_dal.futures_universe import FuturesUniverseFilter
    from joseph_dal.universe_filter import NormalNull

    reg = register_row_provider(spec, registry=default_registry(), transports=("file",))
    request = AdmissionRequest(
        demands={CELL.capability_id: {CELL}},
        sources={CELL.capability_id: [reg.provider_id]},
        providers={reg.provider_id: reg},
        work_dir=tmp_path / "work",
        revisions={CELL.capability_id: root},
        read_policy="strict_local",
        context=AdmissionContext(cutoff=STAMP),
        research_catalog_cutoff=STAMP,
    )
    window = admit_capabilities(request).capability(CELL.capability_id)
    result = FuturesUniverseFilter().resolve(
        DAY + timedelta(days=1),
        DAY,
        {"catalog": window.result, "cutoff": STAMP},
        "CFFEX.IF@1",
        "example",
        {},
    )
    assert isinstance(result, NormalNull)


def test_pinned_admission_is_explicit_and_rechecks_cutoff(tmp_path):
    from dataclasses import replace
    from datetime import timedelta

    from joseph_dal import AdmissionContext, AdmissionRequest, admit_capabilities
    from joseph_dal.row_registration import register_row_provider
    from joseph_dal.schemas import default_registry

    provider, root, _ = _research_revision(tmp_path)
    reg = register_row_provider(
        provider.row_spec, registry=default_registry(), transports=("file",)
    )
    request = AdmissionRequest(
        demands={CELL.capability_id: {CELL}},
        sources={CELL.capability_id: [reg.provider_id]},
        providers={reg.provider_id: reg},
        work_dir=tmp_path / "work",
        revisions={CELL.capability_id: root},
        read_policy="strict_local",
        context=AdmissionContext(cutoff=STAMP),
        research_catalog_cutoff=STAMP,
    )
    admission = admit_capabilities(request)
    window = admission.capability(CELL.capability_id)
    assert window.scope == {CELL}
    assert next(window.events())["listing_date"] is None
    with pytest.raises(ValueError):
        list(window.events(cutoff=STAMP - timedelta(seconds=1)))
    assert window.provenance["research_catalog"]["historical_availability"] == "unknown"
    from joseph_dal.futures_universe import FuturesUniverseFilter
    from joseph_dal.universe_filter import Resolved

    result = FuturesUniverseFilter().resolve(
        DAY + timedelta(days=1),
        DAY,
        {"catalog": window.result, "cutoff": STAMP},
        "CFFEX.IF@1",
        "example",
        {},
    )
    assert isinstance(result, Resolved) and result.contract == ROW["symbol"]
    from joseph_dal.universe_filter import DataError

    age = FuturesUniverseFilter().resolve(
        DAY + timedelta(days=1),
        DAY,
        {"catalog": window.result, "cutoff": STAMP},
        "CFFEX.IF@1",
        "example",
        {"min_listing_age": 1},
    )
    assert isinstance(age, DataError)
    wrong_day = FuturesUniverseFilter().resolve(
        DAY + timedelta(days=2),
        DAY + timedelta(days=1),
        {"catalog": window.result, "cutoff": STAMP},
        "CFFEX.IF@1",
        "example",
        {},
    )
    assert isinstance(wrong_day, DataError)
    with pytest.raises(ValueError):
        admit_capabilities(replace(request, research_catalog_cutoff=None))
    with pytest.raises(ValueError, match="consumer cutoff"):
        admit_capabilities(
            replace(request, context=AdmissionContext(cutoff=STAMP - timedelta(seconds=1)))
        )
    with pytest.raises(ValueError):
        admit_capabilities(replace(request, research_catalog_cutoff=STAMP - timedelta(seconds=1)))


def test_research_member_and_terms_from_fixed_bundle(tmp_path):
    import json
    from dataclasses import replace
    from datetime import timedelta

    from test_physical_member import _request

    from joseph_dal import (
        AdmissionContext,
        AdmissionRequest,
        PhysicalMemberDemand,
        admit_capabilities,
        role_from_preflight_manifest,
        write_bundle_manifest,
    )
    from joseph_dal.row_registration import register_row_provider
    from joseph_dal.schemas import default_registry

    provider, root, _ = _research_revision(tmp_path, symbol="CFFEX.IF2401")
    reg = register_row_provider(
        provider.row_spec, registry=default_registry(), transports=("file",)
    )
    catalog_request = AdmissionRequest(
        demands={CELL.capability_id: {CELL}},
        sources={CELL.capability_id: [reg.provider_id]},
        providers={reg.provider_id: reg},
        work_dir=tmp_path / "catalog-work",
        revisions={CELL.capability_id: root},
        read_policy="strict_local",
        context=AdmissionContext(cutoff=STAMP),
        research_catalog_cutoff=STAMP,
    )
    catalog = admit_capabilities(catalog_request).capability(CELL.capability_id)
    other = tmp_path / "other"
    other.mkdir()
    req, member = _request(other)
    roles = json.loads(req.manifest.path.read_text())["roles"]
    roles[CELL.capability_id] = role_from_preflight_manifest(catalog.result.manifest)
    ref = write_bundle_manifest(tmp_path / "research-bundle.json", roles)
    req = replace(
        req,
        manifest=ref,
        read_policy="strict_local",
        research_catalog_cutoff=STAMP,
        sources=dict(req.sources) | {CELL.capability_id: [reg.provider_id]},
        providers=dict(req.providers) | {reg.provider_id: reg},
    )
    result = admit_capabilities(req)
    proof = result.physical_member_proofs[
        (member.day, member.product, member.symbol, member.cutoff)
    ]
    assert proof.research_membership and proof.listing_date is None
    assert proof.decision_cutoff == member.cutoff
    assert "listing_date" not in proof.field_clocks
    term_rows = list(result.events("execution-terms"))
    assert [row["symbol"] for row in term_rows] == [member.symbol]

    from joseph_dal.futures_schema import trading_inputs

    def evaluate(
        value=proof,
        *,
        catalog=(),
        terms=term_rows,
        day=member.day,
        symbol=member.symbol,
        cutoff=member.cutoff,
        account="hedge",
    ):
        return trading_inputs(
            catalog,
            terms,
            symbol=symbol,
            day=day,
            cutoff=cutoff,
            account=account,
            member_proof=value,
        )

    chosen = evaluate()
    assert chosen["listing_date"] is None
    assert chosen["multiplier"] == proof.multiplier and chosen["tick_size"] == proof.tick_size
    for forged in (
        replace(proof, product="CFFEX.IC"),
        replace(proof, day=member.day + timedelta(days=1)),
        replace(proof, symbol="CFFEX.IF2402"),
        replace(proof, maturity_date=member.day - timedelta(days=1)),
        replace(proof, source=""),
        replace(proof, revision_id=""),
        replace(proof, content_digest="invalid"),
        replace(proof, known_at=member.cutoff + timedelta(seconds=1)),
        replace(proof, field_clocks={}),
        replace(proof, research_membership=False),
        replace(proof, decision_cutoff=None),
    ):
        with pytest.raises(ValueError):
            evaluate(forged)
    with pytest.raises(ValueError):
        evaluate(cutoff=member.cutoff - timedelta(seconds=1))
    with pytest.raises(ValueError):
        evaluate(catalog=({"symbol": member.symbol},))
    with pytest.raises(ValueError):
        evaluate({"symbol": member.symbol})
    with pytest.raises(ValueError):
        evaluate(terms=[dict(term_rows[0], hedge_margin_rate_short=None)])
    with pytest.raises(ValueError):
        evaluate(terms=term_rows * 2)
    early = PhysicalMemberDemand(
        member.day, member.product, member.symbol, STAMP - timedelta(seconds=1)
    )
    with pytest.raises(ValueError):
        admit_capabilities(replace(req, physical_member_demands=(early,)))
    missing = PhysicalMemberDemand(member.day, member.product, "CFFEX.IF2402", member.cutoff)
    with pytest.raises(ValueError):
        admit_capabilities(replace(req, physical_member_demands=(missing,)))
    wrong_day = PhysicalMemberDemand(
        member.day + timedelta(days=1), member.product, member.symbol, member.cutoff
    )
    with pytest.raises(ValueError, match="outside manifest scope"):
        admit_capabilities(replace(req, physical_member_demands=(wrong_day,)))


def test_research_daily_selection_uses_pinned_catalog_and_bars(tmp_path):
    from dataclasses import replace
    from datetime import timedelta

    from test_daily_selection import CELL as PREV_CELL
    from test_daily_selection import CUTOFF, PREV, PRODUCT, A, B
    from test_daily_selection_admission import make_request
    from test_futures_universe_admitted_catalog import DAY as SESSION

    from joseph_dal import AdmissionContext, AdmissionRequest, admit_capabilities
    from joseph_dal.batch import select_preflight
    from joseph_dal.futures_universe import FuturesUniverseFilter
    from joseph_dal.row_registration import register_row_provider
    from joseph_dal.schemas import default_registry
    from joseph_dal.universe_filter import Resolved

    initial = make_request(tmp_path, [])
    catalog_id = initial.sources["future-contract-catalog"][0]
    bar_id = initial.sources["future-bar"][0]
    catalog_spec = initial.providers[catalog_id].provider.row_spec
    original_rows = list(catalog_spec.fetch(frozenset({PREV_CELL})).rows)
    rows = [
        dict(
            row,
            day=PREV,
            listing_date=None,
            missing=["listing_date"],
            fetched_at=CUTOFF + timedelta(hours=1),
            availability_basis="assumed",
            historical_known_at=None,
            availability_convention="synthetic-research-clock",
        )
        for row in original_rows
    ]
    fetch_result = RowFetchResult(
        rows,
        completeness={PREV_CELL: CUTOFF},
        catalog_members={PREV_CELL: (A.symbol, B.symbol)},
        research_mode=True,
        catalog_evidence={
            PREV_CELL: source_evidence((A.symbol, B.symbol), CUTOFF + timedelta(hours=1))
        },
    )
    catalog = register_row_provider(
        replace(catalog_spec, fetch=lambda cells: fetch_result),
        registry=default_registry(),
        transports=("file",),
    )
    target = tmp_path / "catalog-revision"
    target.mkdir()
    catalog_root = next(catalog.provider().acquire(frozenset({PREV_CELL}), target_dir=target))
    _, bar_result = select_preflight(
        {A, B},
        [bar_id],
        initial.providers,
        work_dir=tmp_path / "bar-work",
        cache_dir=tmp_path / "bar-cache",
    )
    bar_roots = tuple(scoped.revision._root for scoped in bar_result.revisions)
    req = AdmissionRequest(
        demands={"future-contract-catalog": {PREV_CELL}, "future-bar": {PRODUCT, A}},
        sources=initial.sources,
        providers=dict(initial.providers) | {catalog_id: catalog},
        work_dir=tmp_path / "research-work",
        revisions={"future-contract-catalog": catalog_root, "future-bar": bar_roots},
        read_policy="strict_local",
        research_catalog_cutoff=CUTOFF,
        context=AdmissionContext(session_days=frozenset({PREV}), cutoff=CUTOFF),
    )
    admitted = admit_capabilities(req)
    bar_window = admitted.capability("future-bar")
    inputs = {
        "catalog": admitted.capability("future-contract-catalog").result,
        "daily_bars": bar_window.candidates[0].daily_views.groups[PRODUCT],
        "cutoff": CUTOFF,
    }
    result = FuturesUniverseFilter().resolve(SESSION, PREV, inputs, "CFFEX.IF$1", "example", {})
    assert isinstance(result, Resolved) and result.contract == B.symbol

    # Ranking uses the previous session. Execution independently proves the chosen
    # member in the current-session roster and never substitutes the next rank.
    selected = FuturesUniverseFilter().resolve(SESSION, PREV, inputs, "CFFEX.IF@1", "example", {})
    assert isinstance(selected, Resolved) and selected.contract == A.symbol
    import json

    from test_physical_member import _request

    from joseph_dal import PhysicalMemberDemand, role_from_preflight_manifest, write_bundle_manifest

    terms_dir = tmp_path / "terms"
    terms_dir.mkdir()
    trading, member = _request(terms_dir)
    for symbol, should_pass in ((A.symbol, True), (B.symbol, False)):
        day_dir = tmp_path / ("present" if should_pass else "absent")
        day_dir.mkdir()
        day_provider, day_root, _ = _research_revision(day_dir, symbol=symbol)
        day_reg = register_row_provider(
            day_provider.row_spec, registry=default_registry(), transports=("file",)
        )
        day_request = AdmissionRequest(
            demands={CELL.capability_id: {CELL}},
            sources={CELL.capability_id: [day_reg.provider_id]},
            providers={day_reg.provider_id: day_reg},
            work_dir=day_dir / "admit",
            revisions={CELL.capability_id: day_root},
            read_policy="strict_local",
            context=AdmissionContext(cutoff=STAMP),
            research_catalog_cutoff=STAMP,
        )
        day_window = admit_capabilities(day_request).capability(CELL.capability_id)
        roles = json.loads(trading.manifest.path.read_text())["roles"]
        roles[CELL.capability_id] = role_from_preflight_manifest(day_window.result.manifest)
        bundle = write_bundle_manifest(day_dir / "bundle.json", roles)
        trade_request = replace(
            trading,
            manifest=bundle,
            read_policy="strict_local",
            research_catalog_cutoff=STAMP,
            sources=dict(trading.sources) | {CELL.capability_id: [day_reg.provider_id]},
            providers=dict(trading.providers) | {day_reg.provider_id: day_reg},
        )
        assert member.symbol == selected.contract
        with pytest.raises(ValueError, match="require fixed physical member proof"):
            admit_capabilities(replace(trade_request, physical_member_demands=()))
        if should_pass:
            accepted = admit_capabilities(trade_request)
            assert [row["symbol"] for row in accepted.events("execution-terms")] == [
                selected.contract
            ]
            early = PhysicalMemberDemand(
                member.day, member.product, member.symbol, STAMP - timedelta(seconds=1)
            )
            with pytest.raises(ValueError):
                admit_capabilities(replace(trade_request, physical_member_demands=(early,)))
            wrong = PhysicalMemberDemand(
                member.day + timedelta(days=1), member.product, member.symbol, member.cutoff
            )
            with pytest.raises(ValueError, match="outside manifest scope"):
                admit_capabilities(replace(trade_request, physical_member_demands=(wrong,)))
        else:
            with pytest.raises(ValueError, match="missing or duplicated"):
                admit_capabilities(trade_request)
            assert selected.contract == A.symbol


def test_strict_lake_export_rejects_research_revision(tmp_path):
    from test_export import calendar_provider, providers_map

    from joseph_dal.exceptions import DalHostError
    from joseph_dal.export import export_window
    from joseph_dal.row_registration import register_row_provider
    from joseph_dal.schemas import default_registry

    provider, _, _ = _research_revision(tmp_path)
    reg = register_row_provider(
        provider.row_spec, registry=default_registry(), transports=("file",)
    )
    with pytest.raises(DalHostError) as error:
        export_window(
            reg.provider_id,
            CELL.capability_id,
            start=DAY,
            end=DAY,
            providers=providers_map(calendar_provider()) | {reg.provider_id: reg},
            symbols=[CELL.symbol],
            sources={"trading-calendar": ["fixture-cal"]},
            lake_dir=tmp_path / "lake",
            work_dir=tmp_path / "export-work",
        )
    assert "coverage" in str(error.value)


def _pin_export_calendar(request, providers, tmp_path):
    from dataclasses import replace

    from joseph_dal.batch import select_preflight

    cell = CoverageCell("trading-calendar", DAY, None)
    _, result = select_preflight(
        {cell},
        ["fixture-cal"],
        providers,
        work_dir=tmp_path / "cal-work",
        cache_dir=tmp_path / "cal-cache",
        persist_manifest=False,
    )
    return replace(
        request,
        sources=dict(request.sources) | {"trading-calendar": ["fixture-cal"]},
        revisions=dict(request.revisions)
        | {"trading-calendar": result.revisions[0].revision._root},
    )


def test_research_export_requires_explicit_replay(tmp_path):
    from test_export import calendar_provider, providers_map

    from joseph_dal import AdmissionContext, AdmissionRequest
    from joseph_dal.export import export_window
    from joseph_dal.file_reader import open_export
    from joseph_dal.row_registration import register_row_provider
    from joseph_dal.schemas import default_registry

    provider, root, _ = _research_revision(tmp_path)
    reg = register_row_provider(
        provider.row_spec, registry=default_registry(), transports=("file",)
    )
    calendar = calendar_provider()
    providers = providers_map(calendar) | {reg.provider_id: reg}
    request = AdmissionRequest(
        demands={CELL.capability_id: {CELL}},
        sources={CELL.capability_id: [reg.provider_id]},
        providers=providers,
        work_dir=tmp_path / "admit",
        revisions={CELL.capability_id: root},
        read_policy="strict_local",
        context=AdmissionContext(cutoff=STAMP),
        research_catalog_cutoff=STAMP,
    )
    with pytest.raises(ValueError, match="explicitly pinned offline calendar"):
        export_window(
            reg.provider_id,
            CELL.capability_id,
            start=DAY,
            end=DAY,
            providers=providers,
            symbols=[CELL.symbol],
            sources={"trading-calendar": ["fixture-cal"]},
            lake_dir=tmp_path,
            work_dir=tmp_path / "missing-calendar",
            research_request=request,
        )
    assert not calendar.calls
    request = _pin_export_calendar(request, providers, tmp_path)
    calls_before_export = len(calendar.calls)
    doc = export_window(
        reg.provider_id,
        CELL.capability_id,
        start=DAY,
        end=DAY,
        providers=providers,
        symbols=[CELL.symbol],
        sources={"trading-calendar": ["fixture-cal"]},
        lake_dir=tmp_path,
        work_dir=tmp_path / "work",
        research_request=request,
    )
    assert len(calendar.calls) == calls_before_export
    with pytest.raises(ValueError, match="explicit research cutoff"):
        open_export(doc)
    stream = open_export(doc, research_catalog_cutoff=STAMP)
    assert stream.peek() == STAMP
    assert stream.next()["listing_date"] is None
    stream.close()


def test_research_snapshot_requires_cutoff_and_actual_fetch_time(tmp_path, monkeypatch):
    from dataclasses import replace
    from datetime import timedelta

    from test_export import calendar_provider, providers_map

    from joseph_dal import AdmissionContext, AdmissionRequest
    from joseph_dal.exceptions import DalHostError
    from joseph_dal.export import export_window
    from joseph_dal.lake_snapshot import (
        Cutover,
        LakeExport,
        current_snapshot,
        publish_snapshot,
        read_snapshot,
    )
    from joseph_dal.row_registration import register_row_provider
    from joseph_dal.schemas import default_registry

    provider, root, revision = _research_revision(tmp_path, symbol="CFFEX.IF2401")
    reg = register_row_provider(
        provider.row_spec, registry=default_registry(), transports=("file",)
    )
    calendar = calendar_provider()
    providers = providers_map(calendar) | {reg.provider_id: reg}
    request = AdmissionRequest(
        demands={CELL.capability_id: {CELL}},
        sources={CELL.capability_id: [reg.provider_id]},
        providers=providers,
        work_dir=tmp_path / "admit",
        revisions={CELL.capability_id: root},
        read_policy="strict_local",
        context=AdmissionContext(cutoff=STAMP),
        research_catalog_cutoff=STAMP,
    )
    request = _pin_export_calendar(request, providers, tmp_path)
    calls_before_export = len(calendar.calls)
    doc = export_window(
        reg.provider_id,
        CELL.capability_id,
        start=DAY,
        end=DAY,
        providers=providers,
        symbols=[CELL.symbol],
        sources={"trading-calendar": ["fixture-cal"]},
        lake_dir=tmp_path,
        work_dir=tmp_path / "work",
        research_request=request,
    )
    assert len(calendar.calls) == calls_before_export
    fetch = datetime(2024, 1, 3, 8, tzinfo=UTC)
    batch = LakeExport(
        doc, {revision.record.revision_id: fetch}, "UTC", "fraction", "v1", "identity"
    )
    cutover = Cutover("test", CELL.capability_id, None, DAY, reg.provider_id, reg.provider_id)
    with pytest.raises(ValueError):
        publish_snapshot(tmp_path, [batch], [CELL], cutover=cutover, parent=None)
    assert current_snapshot(tmp_path) is None
    pin = publish_snapshot(
        tmp_path, [batch], [CELL], cutover=cutover, parent=None, research_catalog_cutoff=STAMP
    )
    with pytest.raises(ValueError):
        read_snapshot(tmp_path, pin, [CELL])
    with pytest.raises(ValueError):
        read_snapshot(tmp_path, pin, [CELL], research_catalog_cutoff=STAMP - timedelta(seconds=1))
    rows = read_snapshot(tmp_path, pin, [CELL], research_catalog_cutoff=STAMP)
    assert rows[0]["listing_date"] is None and rows[0]["fetched_at"] == fetch
    import joseph_dal_lake

    from joseph_dal import admit_capabilities
    from joseph_dal.batch import discover_batch_providers
    from joseph_dal.lake_admission import LakePin

    name = "lake_future_contract_catalog"
    settings = {name: {"root": str(tmp_path), "pin": pin}}
    lake_providers = discover_batch_providers(
        [joseph_dal_lake],
        provider_ids={name},
        schemas=default_registry(),
        provider_settings=settings,
    )
    replay = AdmissionRequest(
        demands={CELL.capability_id: {CELL}},
        sources={CELL.capability_id: [name]},
        providers=lake_providers,
        provider_settings=settings,
        work_dir=tmp_path / "lake-admit",
        read_policy="strict_local",
        context=AdmissionContext(cutoff=STAMP),
        lake_snapshots={CELL.capability_id: LakePin(tmp_path, pin, frozenset({CELL}))},
        research_catalog_cutoff=STAMP,
    )
    lake_window = admit_capabilities(replay).capability(CELL.capability_id)
    assert next(lake_window.events())["listing_date"] is None
    from joseph_dal.row_store import _read_research_catalog_evidence

    _, proof, proof_clocks = _read_research_catalog_evidence(
        lake_window.result.revisions[0].revision
    )
    assert proof[CELL] == source_evidence(("CFFEX.IF2401",), FETCH)
    assert proof_clocks[CELL] == STAMP
    from joseph_dal.lake_admission import LakeRows

    original_fetch = LakeRows.__call__

    def wrong_source_receipt(self, cells):
        from dataclasses import replace

        result = original_fetch(self, cells)
        changed = {
            cell: dict(item, receipt_sha256="2" * 64)
            for cell, item in result.catalog_evidence.items()
        }
        return replace(result, catalog_evidence=changed)

    with monkeypatch.context() as patched:
        patched.setattr(LakeRows, "__call__", wrong_source_receipt)
        with pytest.raises(ValueError, match="source evidence differs"):
            admit_capabilities(replace(replay, work_dir=tmp_path / "forged-lake"))
    from joseph_dal.futures_universe import FuturesUniverseFilter
    from joseph_dal.universe_filter import Resolved

    selection = FuturesUniverseFilter().resolve(
        DAY + timedelta(days=1),
        DAY,
        {"catalog": lake_window.result, "cutoff": STAMP},
        "CFFEX.IF@1",
        "example",
        {},
    )
    assert isinstance(selection, Resolved) and selection.contract == "CFFEX.IF2401"

    import json

    from test_physical_member import _request

    from joseph_dal import write_bundle_manifest
    from joseph_dal.preflight import _cells

    other = tmp_path / "terms-snapshot"
    other.mkdir()
    trading, member = _request(other)
    roles = json.loads(trading.manifest.path.read_text())["roles"]
    roles[CELL.capability_id] = {"root": str(tmp_path), "pin": pin, "scope": _cells({CELL})}
    ref = write_bundle_manifest(tmp_path / "trading-bundle.json", roles)
    combined_settings = dict(trading.provider_settings) | settings
    combined_providers = discover_batch_providers(
        [joseph_dal_lake],
        provider_ids=set(combined_settings),
        schemas=default_registry(),
        provider_settings=combined_settings,
    )
    trading = replace(
        trading,
        manifest=ref,
        providers=combined_providers,
        provider_settings=combined_settings,
        read_policy="strict_local",
        research_catalog_cutoff=STAMP,
    )
    outcome = admit_capabilities(trading)
    proof = outcome.physical_member_proofs[
        (member.day, member.product, member.symbol, member.cutoff)
    ]
    assert proof.research_membership and proof.listing_date is None
    assert [row["symbol"] for row in outcome.events("execution-terms")] == [member.symbol]
    with pytest.raises(ValueError):
        admit_capabilities(replace(replay, research_catalog_cutoff=None))
    with pytest.raises((ValueError, DalHostError)):
        publish_snapshot(
            tmp_path,
            [batch],
            [CELL],
            cutover=cutover,
            parent=pin,
            research_catalog_cutoff=STAMP - timedelta(seconds=1),
        )
    assert current_snapshot(tmp_path) == pin
    assert len(calendar.calls) == calls_before_export
    snapshot_doc = json.loads((tmp_path / f"{pin}.json").read_text())
    object_root = (
        tmp_path / snapshot_doc["batches"][0]["manifest"]["chunks"][0]["revisions"][0]["root"]
    )
    evidence_path = object_root / "catalog-members.json"
    original_evidence = evidence_path.read_bytes()
    for field, value in (
        ("contracts", ["CFFEX.IC2401"]),
        ("source", "different-source"),
        ("receipt_sha256", "2" * 64),
    ):
        modified = json.loads(original_evidence)
        modified["entries"][0][field] = value
        evidence_path.write_text(json.dumps(modified))
        with pytest.raises(ValueError):
            read_snapshot(tmp_path, pin, [CELL], research_catalog_cutoff=STAMP)
        assert current_snapshot(tmp_path) == pin
        evidence_path.write_bytes(original_evidence)


def test_research_coverage_memo_is_not_reused_for_strict_or_earlier_cutoff(tmp_path):
    from datetime import timedelta

    from joseph_dal.batch import _BatchSource
    from joseph_dal.exceptions import DalHostError
    from joseph_dal.row_registration import _research_catalog_registration, register_row_provider
    from joseph_dal.schemas import default_registry

    provider, _, revision = _research_revision(tmp_path)
    reg = register_row_provider(
        provider.row_spec, registry=default_registry(), transports=("file",)
    )

    def source(registration):
        return _BatchSource(
            registration,
            registration.capabilities[CELL.capability_id],
            "strict_local",
            tmp_path / "work",
            tmp_path / "cache",
        )

    assert source(_research_catalog_registration(reg, STAMP)).coverage(revision).supported
    with pytest.raises(DalHostError):
        source(reg).coverage(revision)
    early = source(_research_catalog_registration(reg, STAMP - timedelta(seconds=1)))
    assert early.coverage(revision).cells == frozenset()


def test_closed_evidence_cannot_be_derived_from_truncated_rows():
    expected = ("CFFEX.IF2406", "CFFEX.IF2409")
    declared = ("CFFEX.IF2406",)
    spec = RowProviderSpec(
        provider_id="example",
        capability_id=CELL.capability_id,
        fields=(),
        pit_fields=(),
        cell_key=lambda row: CELL,
        fetch=lambda cells: RowFetchResult(
            [ROW],
            completeness={CELL: STAMP},
            catalog_members={CELL: declared},
            research_mode=True,
            catalog_evidence={CELL: source_evidence(expected)},
        ),
    )
    with pytest.raises(RowProviderError, match="source evidence"):
        _fetch(spec, frozenset({CELL}), research_members_out={}, research_evidence_out={})
    without_evidence = RowFetchResult(
        [ROW], completeness={CELL: STAMP}, catalog_members={CELL: declared}, research_mode=True
    )
    from dataclasses import replace

    with pytest.raises(RowProviderError, match="evidence"):
        _fetch(
            replace(spec, fetch=lambda cells: without_evidence),
            frozenset({CELL}),
            research_members_out={},
            research_evidence_out={},
        )


def test_unknown_source_acquisition_cannot_be_replaced_at_publish(tmp_path):
    from test_export import calendar_provider, providers_map

    from joseph_dal import AdmissionContext, AdmissionRequest
    from joseph_dal.export import export_window
    from joseph_dal.lake_snapshot import Cutover, LakeExport, current_snapshot, publish_snapshot
    from joseph_dal.row_registration import register_row_provider
    from joseph_dal.schemas import default_registry

    provider, root, revision = _research_revision(tmp_path, fetched_at=None)
    reg = register_row_provider(
        provider.row_spec, registry=default_registry(), transports=("file",)
    )
    calendar = calendar_provider()
    providers = providers_map(calendar) | {reg.provider_id: reg}
    request = AdmissionRequest(
        demands={CELL.capability_id: {CELL}},
        sources={CELL.capability_id: [reg.provider_id]},
        providers=providers,
        work_dir=tmp_path / "admit",
        revisions={CELL.capability_id: root},
        read_policy="strict_local",
        context=AdmissionContext(cutoff=STAMP),
        research_catalog_cutoff=STAMP,
    )
    request = _pin_export_calendar(request, providers, tmp_path)
    calls_before_export = len(calendar.calls)
    doc = export_window(
        reg.provider_id,
        CELL.capability_id,
        start=DAY,
        end=DAY,
        providers=providers,
        symbols=[CELL.symbol],
        sources={"trading-calendar": ["fixture-cal"]},
        lake_dir=tmp_path,
        work_dir=tmp_path / "work",
        research_request=request,
    )
    assert len(calendar.calls) == calls_before_export
    batch = LakeExport(
        doc, {revision.record.revision_id: FETCH}, "UTC", "fraction", "v1", "identity"
    )
    cutover = Cutover("test", CELL.capability_id, None, DAY, reg.provider_id, reg.provider_id)
    with pytest.raises(ValueError, match="acquisition time"):
        publish_snapshot(
            tmp_path, [batch], [CELL], cutover=cutover, parent=None, research_catalog_cutoff=STAMP
        )
    assert current_snapshot(tmp_path) is None


def test_empty_research_snapshot_remains_a_proven_empty_partition(tmp_path):
    import joseph_dal_lake
    from test_export import calendar_provider, providers_map

    from joseph_dal import AdmissionContext, AdmissionRequest, admit_capabilities
    from joseph_dal.batch import discover_batch_providers
    from joseph_dal.export import export_window
    from joseph_dal.lake_admission import LakePin
    from joseph_dal.lake_snapshot import Cutover, LakeExport, publish_snapshot, read_snapshot
    from joseph_dal.row_registration import register_row_provider
    from joseph_dal.schemas import default_registry
    from joseph_dal.verify import admit_receipt_file

    schema = default_registry().for_capability(CELL.capability_id)
    fetch_result = RowFetchResult(
        [],
        frozenset({CELL}),
        {CELL: STAMP},
        {CELL: ()},
        research_mode=True,
        catalog_evidence={CELL: source_evidence((), FETCH)},
    )
    spec = RowProviderSpec(
        "empty-catalog",
        CELL.capability_id,
        schema.fields,
        schema.pit_fields,
        lambda row: CELL,
        lambda cells: fetch_result,
    )
    reg = register_row_provider(spec, registry=default_registry(), transports=("file",))
    target = tmp_path / "source"
    target.mkdir()
    root = next(reg.provider().acquire(frozenset({CELL}), target_dir=target))
    revision = admit_receipt_file(root, "receipt.json")
    calendar = calendar_provider()
    providers = providers_map(calendar) | {reg.provider_id: reg}
    req = AdmissionRequest(
        demands={CELL.capability_id: {CELL}},
        sources={CELL.capability_id: [reg.provider_id]},
        providers=providers,
        work_dir=tmp_path / "admit",
        revisions={CELL.capability_id: root},
        read_policy="strict_local",
        context=AdmissionContext(cutoff=STAMP),
        research_catalog_cutoff=STAMP,
    )
    req = _pin_export_calendar(req, providers, tmp_path)
    calls_before_export = len(calendar.calls)
    doc = export_window(
        reg.provider_id,
        CELL.capability_id,
        start=DAY,
        end=DAY,
        providers=providers,
        symbols=[CELL.symbol],
        sources={"trading-calendar": ["fixture-cal"]},
        lake_dir=tmp_path,
        work_dir=tmp_path / "work",
        research_request=req,
    )
    assert len(calendar.calls) == calls_before_export
    batch = LakeExport(
        doc, {revision.record.revision_id: FETCH}, "UTC", "fraction", "v1", "identity"
    )
    policy = Cutover("test", CELL.capability_id, None, DAY, reg.provider_id, reg.provider_id)
    pin = publish_snapshot(
        tmp_path, [batch], [CELL], cutover=policy, parent=None, research_catalog_cutoff=STAMP
    )
    assert read_snapshot(tmp_path, pin, [CELL], research_catalog_cutoff=STAMP) == []
    name = "lake_future_contract_catalog"
    settings = {name: {"root": str(tmp_path), "pin": pin}}
    readers = discover_batch_providers(
        [joseph_dal_lake],
        provider_ids={name},
        schemas=default_registry(),
        provider_settings=settings,
    )
    lake_req = AdmissionRequest(
        demands={CELL.capability_id: {CELL}},
        sources={CELL.capability_id: [name]},
        providers=readers,
        provider_settings=settings,
        work_dir=tmp_path / "lake-admit",
        read_policy="strict_local",
        context=AdmissionContext(cutoff=STAMP),
        lake_snapshots={CELL.capability_id: LakePin(tmp_path, pin, frozenset({CELL}))},
        research_catalog_cutoff=STAMP,
    )
    assert list(admit_capabilities(lake_req).capability(CELL.capability_id).events()) == []


def test_legacy_research_without_source_evidence_is_not_upgraded(tmp_path):
    import hashlib
    import json

    from joseph_api import RevisionFile, RevisionRecord

    from joseph_dal.row_store import _read_research_catalog_evidence
    from joseph_dal.verify import admit_revision

    payload = json.dumps([[DAY.isoformat(), CELL.symbol, [ROW["symbol"]]]]).encode()
    (tmp_path / "catalog-members.json").write_bytes(payload)
    files = (
        RevisionFile(
            path="catalog-members.json",
            size=len(payload),
            digest=hashlib.sha256(payload).hexdigest(),
        ),
    )
    record = RevisionRecord(
        capability_id=CELL.capability_id,
        schema_version="2",
        source="example",
        revision_id="legacy",
        content_digest=RevisionRecord.compute_content_digest(
            CELL.capability_id, "2", "example", files
        ),
        files=files,
    )
    revision = admit_revision(tmp_path, record.to_json(), record)
    with pytest.raises(RowProviderError, match="requires source evidence"):
        _read_research_catalog_evidence(revision)


@pytest.mark.parametrize("field", ["completeness", "known_at", "fetched_at"])
def test_legacy_catalog_clock_precision(tmp_path, monkeypatch, field):
    import json

    from joseph_dal.partitioned import read_partition_manifest
    from joseph_dal.row_store import (
        CATALOG_MEMBERS_PATH,
        COMPLETENESS_PATH,
        _read_research_catalog_evidence,
        coverage_from_manifest,
    )

    provider, _, revision = _research_revision(tmp_path)
    manifest = read_partition_manifest(revision)
    path = COMPLETENESS_PATH if field == "completeness" else CATALOG_MEMBERS_PATH
    payload = json.loads(revision.read_bytes(path))
    read = type(revision).read_bytes
    monkeypatch.setattr(
        type(revision),
        "read_bytes",
        lambda self, name: json.dumps(payload).encode() if name == path else read(self, name),
    )

    def decode(text):
        if field == "completeness":
            payload[0][2] = text
            coverage = coverage_from_manifest(
                manifest, spec=provider.row_spec, schema_version="2", revision=revision
            )
            assert coverage.complete
            return coverage.catalog_completeness[0].known_at
        payload["entries"][0][field] = text
        _, evidence, clocks = _read_research_catalog_evidence(revision)
        return clocks[CELL] if field == "known_at" else evidence[CELL]["fetched_at"]

    assert decode("2024-01-03T07:00:00.123456Z") == STAMP.replace(microsecond=123456)
    with pytest.raises(RowProviderError, match="microsecond"):
        decode("2024-01-03T07:00:00.123456789Z")
