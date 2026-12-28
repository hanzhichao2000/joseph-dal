from dataclasses import replace
from datetime import UTC, date, datetime, timedelta

import pytest
from test_export import calendar_provider, providers_map

from joseph_dal import AdmissionContext, AdmissionRequest, admit_capabilities
from joseph_dal.batch import discover_batch_providers, select_preflight
from joseph_dal.coverage import CoverageCell
from joseph_dal.export import export_window
from joseph_dal.lake_admission import LakePin
from joseph_dal.lake_snapshot import Cutover, LakeExport, publish_snapshot
from joseph_dal.row_provider import RowFetchResult, RowProviderSpec
from joseph_dal.row_registration import register_row_provider
from joseph_dal.schemas import default_registry

DAY = date(2024, 1, 29)
CAT_CUTOFF = datetime(2024, 1, 29, 9, tzinfo=UTC)
BAR_CUTOFF = datetime(2024, 1, 29, 18, tzinfo=UTC)
DECISION = datetime(2024, 1, 30, 9, tzinfo=UTC)
FETCHED = datetime(2024, 2, 1, tzinfo=UTC)
ROSTER = {
    "CFFEX.IF": ("CFFEX.IF2401", "CFFEX.IF2402", "CFFEX.IF2403", "CFFEX.IF2406"),
    "CFFEX.IC": ("CFFEX.IC2401", "CFFEX.IC2402", "CFFEX.IC2403", "CFFEX.IC2406"),
    "CFFEX.IM": ("CFFEX.IM2401", "CFFEX.IM2402", "CFFEX.IM2403", "CFFEX.IM2406"),
}


def make_request(tmp_path):
    import joseph_dal_lake

    cat, bar = "future-contract-catalog", "future-bar"
    registry = default_registry()
    cat_schema = registry.for_capability(cat)
    bar_schema = registry.for_capability(bar)
    cat_cells = frozenset(CoverageCell(cat, DAY, product) for product in ROSTER)
    symbols = tuple(symbol for group in ROSTER.values() for symbol in group)
    bar_cells = frozenset(CoverageCell(bar, DAY, symbol) for symbol in symbols)
    calls = []
    rows = [
        {
            "day": DAY,
            "product": product,
            "symbol": symbol,
            "listing_date": None,
            "maturity_date": date(2024, 6, 30),
            "multiplier": 300.0,
            "tick_size": 0.2,
            "missing": ["listing_date"],
            "timestamp": CAT_CUTOFF,
            "known_at": CAT_CUTOFF,
            "field_known_at": dict.fromkeys(
                ("product", "symbol", "maturity_date", "multiplier", "tick_size"), CAT_CUTOFF
            ),
            "availability_basis": "assumed",
            "availability_convention": "synthetic-preopen",
            "fetched_at": FETCHED,
        }
        for product, members in ROSTER.items()
        for symbol in members
    ]
    independent = {CoverageCell(cat, DAY, product): members for product, members in ROSTER.items()}
    evidence = {
        cell: {
            "source": "fixture-source",
            "receipt_sha256": str(i + 1) * 64,
            "contracts": members,
            "fetched_at": FETCHED,
            "availability_convention": "synthetic-preopen",
        }
        for i, (cell, members) in enumerate(independent.items())
    }

    def fetch_catalog(cells):
        calls.append("catalog")
        return RowFetchResult(
            rows,
            completeness=dict.fromkeys(cat_cells, CAT_CUTOFF),
            catalog_members=independent,
            research_mode=True,
            catalog_evidence=evidence,
        )

    def fetch_bars(cells):
        calls.append("bars")
        return [
            {
                "day": DAY.isoformat(),
                "symbol": cell.symbol,
                "product": cell.symbol[:-4],
                "open": 10.0,
                "high": 12.0,
                "low": 9.0,
                "close": 11.0,
                "volume": 10.0,
                "open_interest": 80.0,
                "settle": 10.5,
                "amount": 33000.0,
                "amount_basis": "vendor_reported",
                "amount_estimator": None,
                "amount_estimator_version": None,
                "amount_derived_from": None,
                "amount_exact": None,
                "timestamp": BAR_CUTOFF,
                "known_at": BAR_CUTOFF,
                "field_known_at": dict.fromkeys(bar_schema.pit_fields, BAR_CUTOFF),
            }
            for cell in cells
        ]

    catalog = register_row_provider(
        RowProviderSpec(
            "example-catalog",
            cat,
            cat_schema.fields,
            cat_schema.pit_fields,
            lambda row: CoverageCell(cat, row["day"], row["product"]),
            fetch_catalog,
        ),
        registry=registry,
        transports=("file",),
    )
    bars = register_row_provider(
        RowProviderSpec(
            "example-bars",
            bar,
            bar_schema.fields,
            bar_schema.pit_fields,
            lambda row: CoverageCell(bar, date.fromisoformat(row["day"]), row["symbol"]),
            fetch_bars,
        ),
        registry=registry,
        transports=("file",),
    )
    calendar = calendar_provider()
    providers = providers_map(calendar) | {catalog.provider_id: catalog, bars.provider_id: bars}
    calendar_cell = CoverageCell("trading-calendar", DAY, None)
    _, calendar_result = select_preflight(
        {calendar_cell},
        ["fixture-cal"],
        providers,
        work_dir=tmp_path / "cal-work",
        cache_dir=tmp_path / "cal-cache",
    )
    catalog_root = tmp_path / "catalog"
    source_dir = catalog_root / "export" / "source"
    source_dir.mkdir(parents=True)
    source = next(catalog.provider().acquire(cat_cells, target_dir=source_dir))
    request = AdmissionRequest(
        demands={cat: cat_cells},
        sources={cat: [catalog.provider_id], "trading-calendar": ["fixture-cal"]},
        providers=providers,
        work_dir=tmp_path / "source-admit",
        revisions={cat: source, "trading-calendar": calendar_result.revisions[0].revision._root},
        read_policy="strict_local",
        context=AdmissionContext(cutoff=CAT_CUTOFF),
        research_catalog_cutoff=CAT_CUTOFF,
    )
    cat_doc = export_window(
        catalog.provider_id,
        cat,
        start=DAY,
        end=DAY,
        providers=providers,
        sources={"trading-calendar": ["fixture-cal"]},
        symbols=list(ROSTER),
        lake_dir=catalog_root / "export",
        work_dir=tmp_path / "cat-export",
        research_request=request,
    )
    cat_times = {
        r["record"]["revision_id"]: FETCHED for c in cat_doc["chunks"] for r in c["revisions"]
    }
    cat_pin = publish_snapshot(
        catalog_root,
        [LakeExport(cat_doc, cat_times, "UTC", "fraction", "v1", "identity")],
        cat_cells,
        cutover=Cutover("example", cat, None, DAY, catalog.provider_id, catalog.provider_id),
        parent=None,
        research_catalog_cutoff=CAT_CUTOFF,
    )
    bar_root = tmp_path / "bars"
    bar_doc = export_window(
        bars.provider_id,
        bar,
        start=DAY,
        end=DAY,
        providers=providers,
        sources={"trading-calendar": ["fixture-cal"]},
        symbols=list(symbols),
        lake_dir=bar_root / "export",
        work_dir=tmp_path / "bar-export",
    )
    bar_times = {
        r["record"]["revision_id"]: FETCHED for c in bar_doc["chunks"] for r in c["revisions"]
    }
    bar_pin = publish_snapshot(
        bar_root,
        [LakeExport(bar_doc, bar_times, "UTC", "fraction", "v1", "identity")],
        bar_cells,
        cutover=Cutover("example", bar, None, DAY, bars.provider_id, bars.provider_id),
        parent=None,
    )
    names = {cat: "lake_future_contract_catalog", bar: "lake_future_bar"}
    settings = {
        names[cat]: {"root": str(catalog_root), "pin": cat_pin},
        names[bar]: {"root": str(bar_root), "pin": bar_pin},
    }
    readers = discover_batch_providers(
        [joseph_dal_lake],
        provider_ids=set(names.values()),
        schemas=registry,
        provider_settings=settings,
    )
    req = AdmissionRequest(
        demands={cat: cat_cells, bar: {CoverageCell(bar, DAY, p) for p in ROSTER}},
        sources={capability: [name] for capability, name in names.items()},
        providers=readers,
        provider_settings=settings,
        work_dir=tmp_path / "replay",
        read_policy="strict_local",
        lake_snapshots={
            cat: LakePin(catalog_root, cat_pin, cat_cells),
            bar: LakePin(bar_root, bar_pin, bar_cells),
        },
        context=AdmissionContext(
            session_days=frozenset({DAY}), cutoff=DECISION, authority_binding="futures"
        ),
        research_catalog_cutoff=DECISION,
    )
    return req, calls, calendar


def test_research_lake_product_daily_binding_is_offline(tmp_path):
    req, calls, calendar = make_request(tmp_path)
    before = (list(calls), list(calendar.calls))
    admission = admit_capabilities(req)
    rows = list(admission.capability("future-bar").events())
    assert len(rows) == 12
    assert {row["symbol"] for row in rows} == {s for members in ROSTER.values() for s in members}
    assert (calls, calendar.calls) == before


def test_research_lake_product_binding_rejects_unproven_scope_and_cutoff(tmp_path):
    req, calls, calendar = make_request(tmp_path)
    before = (list(calls), list(calendar.calls))
    cat, bar = "future-contract-catalog", "future-bar"
    cat_pin = req.lake_snapshots[cat]
    bar_pin = req.lake_snapshots[bar]
    partial = frozenset(c for c in cat_pin.scope if c.symbol != "CFFEX.IM")
    wrong_day = frozenset(
        CoverageCell(cat, DAY + timedelta(days=1), c.symbol) for c in cat_pin.scope
    )
    partial_bars = frozenset(c for c in bar_pin.scope if c.symbol != "CFFEX.IF2401")
    wrong_source = dict(req.provider_settings) | {
        "lake_future_contract_catalog": req.provider_settings["lake_future_bar"]
    }
    cases = (
        replace(req, provider_settings=wrong_source),
        replace(req, lake_snapshots={bar: bar_pin}),
        replace(
            req, lake_snapshots=dict(req.lake_snapshots) | {cat: replace(cat_pin, scope=partial)}
        ),
        replace(
            req, lake_snapshots=dict(req.lake_snapshots) | {cat: replace(cat_pin, scope=wrong_day)}
        ),
        replace(
            req,
            lake_snapshots=dict(req.lake_snapshots) | {bar: replace(bar_pin, scope=partial_bars)},
        ),
        replace(req, research_catalog_cutoff=None),
        replace(
            req,
            research_catalog_cutoff=CAT_CUTOFF - timedelta(seconds=1),
            context=replace(req.context, cutoff=CAT_CUTOFF - timedelta(seconds=1)),
        ),
    )
    for index, case in enumerate(cases):
        with pytest.raises(ValueError):
            admit_capabilities(replace(case, work_dir=tmp_path / f"bad-{index}"))
    assert (calls, calendar.calls) == before
