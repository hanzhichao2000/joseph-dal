"""Batch roster admission: one request carrying per-item day/product/cutoff/context."""

from datetime import UTC, date, datetime, timedelta
from pathlib import Path

import pytest
from test_export import calendar_provider

from joseph_dal import AdmissionContext, AdmissionRequest, admit_capabilities, write_bundle_manifest
from joseph_dal.admission_batch import (
    AdmitItem,
    AdmitItemResult,
    CatalogRosterGap,
    CatalogRosterProof,
    CatalogRosterRefusal,
)
from joseph_dal.batch import discover_batch_providers, select_preflight
from joseph_dal.coverage import CoverageCell
from joseph_dal.export import export_window
from joseph_dal.lake_snapshot import Cutover, LakeExport, publish_snapshot
from joseph_dal.preflight import _cells
from joseph_dal.row_provider import RowFetchResult, RowProviderSpec
from joseph_dal.row_registration import register_row_provider
from joseph_dal.schemas import default_registry

CAP = "future-contract-catalog"
PRODUCT = "CFFEX.IF"
FETCHED = datetime(2024, 2, 1, tzinfo=UTC)
EMPTY_INDEX = 7


def roster_days(count: int = 20) -> tuple[date, ...]:
    days = []
    day = date(2024, 1, 1)
    while len(days) < count:
        if day.weekday() < 5:
            days.append(day)
        day += timedelta(days=1)
    return tuple(days)


DAYS = roster_days()
CUTOFFS = {day: datetime(day.year, day.month, day.day, 9, tzinfo=UTC) for day in DAYS}
MISSING_DAY = DAYS[-1] + timedelta(days=30)
MISSING_CUTOFF = CUTOFFS[DAYS[-1]] + timedelta(days=30)


def roster_members(index: int) -> tuple[str, ...]:
    if index == EMPTY_INDEX:
        return ()
    if index % 2 == 0:
        return ("CFFEX.IF2402", "CFFEX.IF2403")
    return ("CFFEX.IF2402",)


def catalog_cells() -> frozenset[CoverageCell]:
    return frozenset(CoverageCell(CAP, day, PRODUCT) for day in DAYS)


def roster_snapshot(tmp_path: Path, *, split=False):
    """Publish one 20-session research catalog snapshot with per-day member variety."""
    cells = tuple(CoverageCell(CAP, day, PRODUCT) for day in DAYS)
    members = {cell: roster_members(index) for index, cell in enumerate(cells)}
    rows = [
        {
            "day": cell.day,
            "symbol": symbol,
            "product": PRODUCT,
            "listing_date": None,
            "maturity_date": date(2024, 3, 15),
            "multiplier": 300.0,
            "tick_size": 0.2,
            "missing": ["listing_date"],
            "timestamp": CUTOFFS[cell.day],
            "known_at": CUTOFFS[cell.day],
            "field_known_at": dict.fromkeys(
                ("product", "symbol", "maturity_date", "multiplier", "tick_size"),
                CUTOFFS[cell.day],
            ),
            "availability_basis": "assumed",
            "availability_convention": "synthetic-preopen",
            "historical_known_at": None,
            "fetched_at": FETCHED,
        }
        for cell in cells
        for symbol in members[cell]
    ]
    evidence = {
        cell: {
            "source": "fixture-source",
            "receipt_sha256": f"{index + 1:064d}",
            "contracts": members[cell],
            "fetched_at": FETCHED,
            "availability_convention": "synthetic-preopen",
        }
        for index, cell in enumerate(cells)
    }
    result = RowFetchResult(
        rows,
        covered_empty=frozenset({cell for cell in cells if not members[cell]}),
        completeness={cell: CUTOFFS[cell.day] for cell in cells},
        catalog_members=members,
        research_mode=True,
        catalog_evidence=evidence,
    )
    schema = default_registry().for_capability(CAP)
    reg = register_row_provider(
        RowProviderSpec(
            "research-fixture",
            CAP,
            schema.fields,
            schema.pit_fields,
            lambda row: CoverageCell(CAP, row["day"], row["product"]),
            lambda _: result,
        ),
        registry=default_registry(),
        transports=("file",),
    )
    calendar = calendar_provider()
    providers = {reg.provider_id: reg, calendar.provider_id: calendar.registration}
    root = tmp_path / "catalog"
    root.mkdir()
    target = root / "source"
    target.mkdir()
    revision_root = next(reg.provider().acquire(frozenset(cells), target_dir=target))
    calendar_cells = {
        CoverageCell("trading-calendar", DAYS[0] + timedelta(days=offset), None)
        for offset in range((DAYS[-1] - DAYS[0]).days + 1)
    }
    _, cal = select_preflight(
        calendar_cells,
        ["fixture-cal"],
        providers,
        work_dir=tmp_path / "cal-work",
        cache_dir=tmp_path / "cal-cache",
    )
    request = AdmissionRequest(
        demands={CAP: set(cells)},
        sources={CAP: [reg.provider_id], "trading-calendar": ["fixture-cal"]},
        providers=providers,
        work_dir=tmp_path / "admit",
        revisions={CAP: revision_root, "trading-calendar": cal.revisions[0].revision._root},
        read_policy="strict_local",
        context=AdmissionContext(cutoff=CUTOFFS[DAYS[-1]]),
        research_catalog_cutoff=CUTOFFS[DAYS[-1]],
    )
    if split:
        from dataclasses import replace

        paths = []
        for group in (cells[:5], cells[5:]):
            subset = replace(
                result,
                rows=[row for row in rows if CoverageCell(CAP, row["day"], PRODUCT) in group],
                covered_empty=result.covered_empty.intersection(group),
                completeness={cell: CUTOFFS[cell.day] for cell in group},
                catalog_members={cell: members[cell] for cell in group},
                catalog_evidence={cell: evidence[cell] for cell in group},
            )
            original, result = result, subset
            paths.append(next(reg.provider().acquire(frozenset(group), target_dir=target)))
            result = original
        return request, paths
    doc = export_window(
        reg.provider_id,
        CAP,
        start=DAYS[0],
        end=DAYS[-1],
        providers=providers,
        sources={"trading-calendar": ["fixture-cal"]},
        symbols=[PRODUCT],
        lake_dir=root,
        work_dir=tmp_path / "export-work",
        research_request=request,
    )
    times = {
        entry["record"]["revision_id"]: FETCHED
        for chunk in doc["chunks"]
        for entry in chunk["revisions"]
    }
    pin = publish_snapshot(
        root,
        [LakeExport(doc, times, "UTC", "fraction", "v1", "identity")],
        cells,
        cutover=Cutover("example", CAP, None, DAYS[-1], reg.provider_id, reg.provider_id),
        parent=None,
        research_catalog_cutoff=CUTOFFS[DAYS[-1]],
    )
    return root, pin


def roster_bundle(tmp_path: Path):
    """Publish the snapshot and expose one snapshot-role bundle with lake replay readers."""
    import joseph_dal_lake

    root, pin = roster_snapshot(tmp_path)
    roles = {CAP: {"root": str(root), "pin": pin, "scope": _cells(catalog_cells())}}
    bundle = write_bundle_manifest(tmp_path / "bundle.json", roles)
    names = {CAP: "lake_future_contract_catalog"}
    settings = {names[CAP]: {"root": str(root), "pin": pin}}
    readers = discover_batch_providers(
        [joseph_dal_lake],
        provider_ids=set(names.values()),
        schemas=default_registry(),
        provider_settings=settings,
    )
    return root, pin, bundle, readers, names, settings


def batch_request(tmp_path, bundle, readers, names, settings, items) -> AdmissionRequest:
    return AdmissionRequest(
        demands={CAP: {CoverageCell(CAP, item.day, item.product) for item in items}},
        sources={capability: [name] for capability, name in names.items()},
        providers=readers,
        provider_settings=settings,
        work_dir=tmp_path / "work",
        manifest=bundle,
        read_policy="strict_local",
        items=items,
    )


def single_request(tmp_path, bundle, readers, names, settings, day, cutoff) -> AdmissionRequest:
    return AdmissionRequest(
        demands={CAP: {CoverageCell(CAP, day, PRODUCT)}},
        sources={capability: [name] for capability, name in names.items()},
        providers=readers,
        provider_settings=settings,
        work_dir=tmp_path / "work",
        manifest=bundle,
        read_policy="strict_local",
        context=AdmissionContext(cutoff=cutoff),
        research_catalog_cutoff=cutoff,
    )


def single_symbols(result) -> list[str]:
    return [row["symbol"] for row in result.events(CAP)]


def all_items() -> tuple[AdmitItem, ...]:
    return tuple(AdmitItem(day, PRODUCT, CUTOFFS[day], AdmissionContext()) for day in DAYS)


def test_batch_roster_per_item_cutoff(tmp_path):
    _, pin, bundle, readers, names, settings = roster_bundle(tmp_path)
    items = all_items()
    result = admit_capabilities(batch_request(tmp_path, bundle, readers, names, settings, items))
    assert result.capabilities == {} and result.windows == {}
    assert result.items is not None and len(result.items) == len(items)
    for index, (item, outcome) in enumerate(zip(items, result.items, strict=True)):
        assert isinstance(outcome, CatalogRosterProof)
        assert (outcome.day, outcome.product, outcome.cutoff) == (
            item.day,
            item.product,
            item.cutoff,
        )
        assert outcome.members == roster_members(index)
        assert outcome.empty == (index == EMPTY_INDEX)
        assert outcome.revision_id == pin and outcome.content_digest == pin
    for index, day in enumerate(DAYS):
        single = admit_capabilities(
            single_request(tmp_path, bundle, readers, names, settings, day, CUTOFFS[day])
        )
        assert single_symbols(single) == list(roster_members(index))
        outcome = result.items[index]
        assert isinstance(outcome, CatalogRosterProof)
        assert outcome.members == tuple(single_symbols(single))


def test_batch_empty_roster_proof(tmp_path):
    _, pin, bundle, readers, names, settings = roster_bundle(tmp_path)
    result = admit_capabilities(
        batch_request(tmp_path, bundle, readers, names, settings, all_items())
    )
    assert result.items is not None
    outcome = result.items[EMPTY_INDEX]
    assert isinstance(outcome, CatalogRosterProof)
    assert outcome.empty is True and outcome.members == ()
    assert outcome.revision_id == pin
    for index in (EMPTY_INDEX - 1, EMPTY_INDEX + 1):
        outcome = result.items[index]
        assert isinstance(outcome, CatalogRosterProof)
        assert outcome.empty is False and outcome.members


def test_batch_gap_reported(tmp_path):
    _, _, bundle, readers, names, settings = roster_bundle(tmp_path)
    items = (
        AdmitItem(DAYS[0], PRODUCT, CUTOFFS[DAYS[0]], AdmissionContext()),
        AdmitItem(MISSING_DAY, PRODUCT, MISSING_CUTOFF, AdmissionContext()),
        AdmitItem(DAYS[-1], PRODUCT, CUTOFFS[DAYS[-1]], AdmissionContext()),
    )
    result = admit_capabilities(batch_request(tmp_path, bundle, readers, names, settings, items))
    gap = result.items[1]
    assert isinstance(gap, CatalogRosterGap)
    assert (gap.day, gap.product, gap.cutoff) == (MISSING_DAY, PRODUCT, MISSING_CUTOFF)
    assert CoverageCell(CAP, MISSING_DAY, PRODUCT) in gap.gaps
    assert gap.message
    for outcome in (result.items[0], result.items[2]):
        assert isinstance(outcome, CatalogRosterProof)
        assert outcome.members == roster_members(DAYS.index(outcome.day))


def test_batch_refusal_includes_revision_id(tmp_path):
    root, pin, bundle, readers, names, settings = roster_bundle(tmp_path)
    acquisition = next((root / "objects").glob("*/acquisition.txt"))
    original = acquisition.read_bytes()
    acquisition.write_bytes(b"invalid")
    from joseph_dal import lake_snapshot

    lake_snapshot._clear_snapshot_pure_cache()
    lake_snapshot._clear_identity_cache()
    items = tuple(AdmitItem(day, PRODUCT, CUTOFFS[day], AdmissionContext()) for day in DAYS[:2])
    try:
        result = admit_capabilities(
            batch_request(tmp_path, bundle, readers, names, settings, items)
        )
    finally:
        acquisition.write_bytes(original)
    assert result.items is not None and len(result.items) == len(items)
    for outcome in result.items:
        assert isinstance(outcome, CatalogRosterRefusal)
        assert outcome.revision_id == pin
        assert "changed" in outcome.reason or "invalid" in outcome.reason
    lake_snapshot._clear_snapshot_pure_cache()
    lake_snapshot._clear_identity_cache()


def test_items_and_single_cutoff_mutually_exclusive(tmp_path):
    _, _, bundle, readers, names, settings = roster_bundle(tmp_path)
    item = AdmitItem(DAYS[0], PRODUCT, CUTOFFS[DAYS[0]], AdmissionContext())
    with pytest.raises(ValueError):
        AdmissionRequest(
            demands={CAP: {CoverageCell(CAP, DAYS[0], PRODUCT)}},
            sources={capability: [name] for capability, name in names.items()},
            providers=readers,
            provider_settings=settings,
            work_dir=tmp_path / "work",
            manifest=bundle,
            read_policy="strict_local",
            research_catalog_cutoff=CUTOFFS[DAYS[0]],
            items=(item,),
        )


def test_single_path_unchanged(tmp_path):
    _, _, bundle, readers, names, settings = roster_bundle(tmp_path)
    single = admit_capabilities(
        single_request(tmp_path, bundle, readers, names, settings, DAYS[0], CUTOFFS[DAYS[0]])
    )
    assert single_symbols(single) == list(roster_members(0))
    assert single.items is None
    plain = AdmissionRequest(
        demands={CAP: {CoverageCell(CAP, DAYS[0], PRODUCT)}},
        sources={capability: [name] for capability, name in names.items()},
        providers=readers,
        provider_settings=settings,
        work_dir=tmp_path / "work",
        manifest=bundle,
        read_policy="strict_local",
        context=AdmissionContext(cutoff=CUTOFFS[DAYS[0]]),
        research_catalog_cutoff=CUTOFFS[DAYS[0]],
    )
    assert plain.items is None and plain.research_catalog_cutoff == CUTOFFS[DAYS[0]]


def test_batch_rechecks_each_item_identity(tmp_path, monkeypatch):
    _, _, bundle, readers, names, settings = roster_bundle(tmp_path)
    from joseph_dal import lake_snapshot

    calls = []
    original = lake_snapshot._changed_identity

    def counting(identities):
        calls.append(identities)
        return original(identities)

    monkeypatch.setattr(lake_snapshot, "_changed_identity", counting)
    single = admit_capabilities(
        single_request(tmp_path, bundle, readers, names, settings, DAYS[0], CUTOFFS[DAYS[0]])
    )
    assert single_symbols(single) == list(roster_members(0))
    single_calls = len(calls)
    lake_snapshot._clear_identity_cache()
    calls.clear()
    result = admit_capabilities(
        batch_request(tmp_path, bundle, readers, names, settings, all_items())
    )
    assert result.items is not None and len(result.items) == len(DAYS)
    batch_calls = len(calls)
    assert single_calls >= 1
    assert batch_calls >= len(DAYS)


def test_batch_items_result_union_shape():
    proof = CatalogRosterProof(
        DAYS[0], PRODUCT, CUTOFFS[DAYS[0]], ("CFFEX.IF2402",), False, "rev", "digest"
    )
    union: AdmitItemResult = proof
    assert isinstance(union, CatalogRosterProof)


def _stub_admit(monkeypatch, exc) -> None:
    import joseph_dal.admission as admission_module

    def broken(request):
        raise exc

    monkeypatch.setattr(admission_module, "admit_capabilities", broken)


def _probe_request(tmp_path, item) -> AdmissionRequest:
    return AdmissionRequest(
        demands={},
        sources={},
        providers={},
        work_dir=tmp_path / "probe",
        read_policy="strict_local",
        revisions={CAP: tmp_path / "unused-revision"},
        items=(item,),
    )


def test_batch_internal_type_error_fails_fast(tmp_path, monkeypatch):
    _stub_admit(monkeypatch, TypeError("fan-out implementation bug"))
    item = AdmitItem(DAYS[0], PRODUCT, CUTOFFS[DAYS[0]], AdmissionContext())
    with pytest.raises(TypeError):
        admit_capabilities(_probe_request(tmp_path, item))


def test_items_reject_capability_contexts(tmp_path):
    _, _, bundle, readers, names, settings = roster_bundle(tmp_path)
    item = AdmitItem(DAYS[0], PRODUCT, CUTOFFS[DAYS[0]], AdmissionContext())
    with pytest.raises(ValueError):
        AdmissionRequest(
            demands={CAP: {CoverageCell(CAP, DAYS[0], PRODUCT)}},
            sources={capability: [name] for capability, name in names.items()},
            providers=readers,
            provider_settings=settings,
            work_dir=tmp_path / "work",
            manifest=bundle,
            read_policy="strict_local",
            capability_contexts={CAP: AdmissionContext(cutoff=CUTOFFS[DAYS[0]])},
            items=(item,),
        )


def test_batch_gap_classification_follows_exception_cause(tmp_path, monkeypatch):
    from joseph_dal.admission import AdmissionError
    from joseph_dal.preflight import GapError

    cell = CoverageCell(CAP, DAYS[0], PRODUCT)
    item = AdmitItem(DAYS[0], PRODUCT, CUTOFFS[DAYS[0]], AdmissionContext())
    _stub_admit(monkeypatch, GapError({cell}))
    outcome = admit_capabilities(_probe_request(tmp_path, item)).items[0]
    assert isinstance(outcome, CatalogRosterGap)
    assert cell in outcome.gaps
    wrapped = AdmissionError("insufficient coverage for capability 'x': 1 missing cells")
    wrapped.__cause__ = GapError({cell})
    _stub_admit(monkeypatch, wrapped)
    outcome = admit_capabilities(_probe_request(tmp_path, item)).items[0]
    assert isinstance(outcome, CatalogRosterGap)
    assert cell in outcome.gaps


def test_batch_refusal_classification_without_gap_cause(tmp_path, monkeypatch):
    from joseph_dal.admission import AdmissionError
    from joseph_dal.exceptions import ConfigError

    item = AdmitItem(DAYS[0], PRODUCT, CUTOFFS[DAYS[0]], AdmissionContext())
    bare = AdmissionError("insufficient coverage for capability 'x': 1 missing cells")
    _stub_admit(monkeypatch, bare)
    outcome = admit_capabilities(_probe_request(tmp_path, item)).items[0]
    assert isinstance(outcome, CatalogRosterRefusal)
    assert outcome.revision_id is None
    _stub_admit(monkeypatch, ConfigError("unrelated configuration refusal"))
    outcome = admit_capabilities(_probe_request(tmp_path, item)).items[0]
    assert isinstance(outcome, CatalogRosterRefusal)


@pytest.mark.parametrize("relative", [False, True])
def test_batch_proof_uses_admitted_product_day_revision(tmp_path, relative):
    from dataclasses import replace

    from joseph_dal.verify import admit_receipt_file

    request, roots = roster_snapshot(tmp_path, split=True)
    records = [admit_receipt_file(root, "receipt.json").record for root in roots]
    assert records[0] != records[1]
    paths = [root.relative_to(tmp_path) if relative else root for root in roots]
    items = tuple(all_items()[i] for i in (9, 0, EMPTY_INDEX))
    request = replace(
        request,
        demands={},
        base_dir=tmp_path,
        revisions={**request.revisions, CAP: paths},
        research_catalog_cutoff=None,
        context=AdmissionContext(),
        items=items,
    )
    outcomes = admit_capabilities(request).items
    for proof, record in zip(outcomes, [records[1], records[0], records[1]], strict=True):
        assert isinstance(proof, CatalogRosterProof), proof
        assert (proof.revision_id, proof.content_digest) == (
            record.revision_id,
            record.content_digest,
        )
    assert outcomes[-1].empty
