import hashlib
import json
from concurrent.futures import ThreadPoolExecutor
from datetime import date, timedelta, timezone

import pytest
from joseph_api import RevisionFile, RevisionRecord
from test_futures_universe_admitted_catalog import CELL, CUTOFF, DAY, PREV

from joseph_dal.coverage import CatalogCompleteness, Coverage, CoverageCell
from joseph_dal.daily_selection import DailyBars
from joseph_dal.futures_universe import FuturesUniverseFilter
from joseph_dal.preflight import PreflightResult
from joseph_dal.streaming import ScopedRevision
from joseph_dal.universe_filter import DataDemand, DataError, Resolved
from joseph_dal.verify import admit_revision

PRODUCT, A, B = (
    CoverageCell("future-bar", PREV, s) for s in ("CFFEX.IF", "CFFEX.IF2401", "CFFEX.IF2402")
)


def catalog_row(cell, listing=PREV):
    return {
        "symbol": cell.symbol,
        "product": PRODUCT.symbol,
        "listing_date": listing,
        "maturity_date": date(2024, 1 if cell == A else 2, 15),
        "multiplier": 300,
        "tick_size": 0.2,
    }


def bar(cell):
    return {
        "symbol": cell.symbol,
        "product": PRODUCT.symbol,
        "day": cell.day,
        "open": 2,
        "high": 3,
        "low": 1,
        "close": 2,
        "volume": 1 if cell == A else 2,
        "open_interest": 5,
        "amount": 15,
        "amount_basis": "vendor_reported",
        "settle": 2,
        "missing": [],
    }


def result(path, name, events, version="2", source="test"):
    root = path / name
    root.mkdir()
    data = repr(events).encode()
    (root / "data").write_bytes(data)
    files = (RevisionFile(path="data", size=len(data), digest=hashlib.sha256(data).hexdigest()),)
    cap = events[0][0].capability_id
    record = RevisionRecord(
        capability_id=cap,
        schema_version=version,
        source=source,
        revision_id=name,
        content_digest=RevisionRecord.compute_content_digest(cap, version, source, files),
        files=files,
    )
    rev = admit_revision(root, record.to_json(), record)
    scope = frozenset(cell for cell, _ in events)

    class Provider:
        def coverage(self, revision):
            return Coverage(
                source,
                version,
                scope,
                True,
                complete=True,
                catalog_completeness=(
                    CatalogCompleteness(CELL, name, record.content_digest, CUTOFF),
                ),
            )

        def iter_events(self, revision, capability):
            assert revision.read_bytes("data") == data
            for cell, row in events:
                yield (
                    cell,
                    CUTOFF,
                    dict(
                        row,
                        known_at=CUTOFF,
                        field_known_at={
                            **dict.fromkeys(row, CUTOFF),
                            **row.get("field_known_at", {}),
                        },
                    ),
                )

    from joseph_dal.preflight import _cells

    manifest = {
        "status": "success",
        "capability_id": cap,
        "source": source,
        "schema_version": version,
        "demand": _cells(scope),
        "gaps": [],
        "revisions": [{"record": json.loads(record.to_json()), "scope": _cells(scope)}],
    }
    return PreflightResult((ScopedRevision(rev, scope, Provider()),), [], manifest)


@pytest.fixture
def catalog(tmp_path):
    return result(
        tmp_path,
        "catalog",
        [
            (CELL, catalog_row(B)),
            (CELL, catalog_row(A)),
            (CELL, catalog_row(CoverageCell("future-bar", DAY, "CFFEX.IF2403"), DAY)),
        ],
    )


@pytest.mark.parametrize(
    ("selector", "config", "winner"),
    [
        ("@1", {}, A),
        ("%1", {}, A),
        ("$1", {}, B),
        ("*1", {}, B),
        ("@1", {"min_volume": 2}, B),
        ("%1", {"min_days_before_expiry": 13}, B),
    ],
)
def test_select(tmp_path, catalog, selector, config, winner):
    plugin = FuturesUniverseFilter()
    selector = PRODUCT.symbol + selector
    demand = plugin.observation_demand(DAY, PREV, catalog, CUTOFF, selector, config=config)
    inputs = {"catalog": catalog, "cutoff": CUTOFF}
    if selector.endswith("@1") and not config:
        assert not demand.items
    else:
        assert demand.items == {A, B}
        bars = DailyBars(catalog, CELL, CUTOFF, "test")
        future = CoverageCell("future-bar", DAY, A.symbol)
        bars.prepare(
            demand,
            lambda cells: result(
                tmp_path,
                "bars",
                [(c, bar(c)) for c in cells] + [(future, dict(bar(future), volume=999))],
            ),
        )
        inputs["daily_bars"] = bars
    chosen = plugin.resolve(DAY, PREV, inputs, selector, "i", config)
    assert isinstance(chosen, Resolved)
    assert chosen.contract == winner.symbol
    assert {json.loads(item)["revision_id"] for item in chosen.receipt.input_identities} == (
        {"catalog", "bars"} if demand.items else {"catalog"}
    )


def test_concurrent_views(tmp_path, catalog):
    bars = DailyBars(catalog, CELL, CUTOFF, "test")
    fetched = []

    def prepare(cell):
        def admit(cells):
            fetched.extend(cells)
            return result(tmp_path, str(len(fetched)), [(c, bar(c)) for c in cells])

        return bars.prepare(DataDemand(frozenset({cell})), admit)

    with ThreadPoolExecutor(2) as pool:
        product, physical = pool.map(prepare, [PRODUCT, A])
    assert len(fetched) == 2 and set(fetched) == {A, B}
    assert product.rows[PRODUCT][0] == physical.rows[A][0]
    assert product.rows[PRODUCT][0].row["field_known_at"]["volume"] == CUTOFF
    assert product.rows[PRODUCT][0].row["missing"] == []
    assert product.rows[PRODUCT][0].catalog_identity == physical.rows[A][0].catalog_identity


def test_retry(tmp_path, catalog):
    bars = DailyBars(catalog, CELL, CUTOFF, "test")
    demand = DataDemand(frozenset({PRODUCT, A}))
    first = bars.prepare(demand, lambda cells: result(tmp_path, "one", [(A, bar(A))]))
    assert set(first.rows) == {A} and first.gaps == {PRODUCT: {B}}

    def retry(cells):
        assert cells == {B}
        return result(tmp_path, "two", [(B, bar(B))])

    assert not bars.prepare(demand, retry).gaps


@pytest.mark.parametrize("first_later", [True, False])
@pytest.mark.parametrize("late_field", ["volume", "settle"])
def test_selection_keeps_original_cutoff_when_views_are_reprojected(
    tmp_path, catalog, first_later, late_field
):
    bars = DailyBars(catalog, CELL, CUTOFF, "test")
    late = CUTOFF + timedelta(seconds=1)
    demand = DataDemand(frozenset({PRODUCT}))
    calls = []

    def admit(cells):
        calls.append(cells)
        return result(
            tmp_path,
            "bars",
            [(c, dict(bar(c), field_known_at={late_field: late})) for c in cells],
        )

    original = CUTOFF.astimezone(timezone(timedelta(hours=8)))
    cutoffs = (late, original) if first_later else (original, late)
    views = [bars.prepare(demand, admit, cutoff=cutoff) for cutoff in cutoffs]
    early, later = (views[1], views[0]) if first_later else (views[0], views[1])
    assert early.gaps == {PRODUCT: {A, B}}
    assert not later.gaps
    assert calls == [{A, B}]
    inputs = {"catalog": catalog, "daily_bars": bars, "cutoff": CUTOFF}
    plugin = FuturesUniverseFilter()
    for selector in ("*1", "$1"):
        selected = plugin.resolve(DAY, PREV, inputs, PRODUCT.symbol + selector, "i", {})
        assert isinstance(selected, DataError if late_field == "volume" else Resolved)
        if late_field == "settle":
            assert selected.contract == B.symbol
    selected = plugin.resolve(DAY, PREV, inputs, PRODUCT.symbol + "%1", "i", {})
    assert isinstance(selected, Resolved) and selected.contract == A.symbol
    threshold = plugin.resolve(DAY, PREV, inputs, PRODUCT.symbol + "%1", "i", {"min_volume": 1})
    assert isinstance(threshold, DataError if late_field == "volume" else Resolved)
    if late_field == "settle":
        assert threshold.contract == A.symbol


@pytest.mark.parametrize(
    "change",
    [{"missing": ["volume"]}, {"field_known_at": {"volume": CUTOFF + timedelta(seconds=1)}}],
)
def test_field_cutoff(tmp_path, catalog, change):
    bars = DailyBars(catalog, CELL, CUTOFF, "test")
    view = bars.prepare(
        DataDemand(frozenset({PRODUCT})),
        lambda cells: result(tmp_path, "bars", [(A, dict(bar(A), **change)), (B, bar(B))]),
        cutoff=CUTOFF + timedelta(days=1),
    )
    assert bool(view.gaps) == ("missing" in change)
    plugin = FuturesUniverseFilter()
    value = plugin.resolve(
        DAY, PREV, {"catalog": catalog, "cutoff": CUTOFF, "daily_bars": bars}, "CFFEX.IF$1", "i", {}
    )
    assert isinstance(value, DataError)


def test_product_batch_projects_without_refetch(catalog, tmp_path):
    bars = DailyBars(catalog, CELL, CUTOFF, "test")
    batch = result(
        tmp_path, "batch", [(PRODUCT, dict(bar(c), subject=PRODUCT.symbol)) for c in (A, B)]
    )
    views = bars.prepare(DataDemand(frozenset({PRODUCT, A})), lambda cells: batch)
    assert not views.gaps
    assert views.rows[A][0].cell == A
    assert views.rows[A][0].row["subject"] == PRODUCT.symbol
    assert json.loads(views.rows[A][0].source_identity)["revision_id"] == "batch"
    views.rows[A][0].row["volume"] = 300
    assert not bars.prepare(DataDemand(frozenset({B})), lambda cells: pytest.fail("refetch")).gaps
    plugin = FuturesUniverseFilter()
    inputs = {"catalog": catalog, "daily_bars": bars, "cutoff": CUTOFF}
    assert plugin.resolve(DAY, PREV, inputs, "CFFEX.IF$1", "i", {}).contract == B.symbol
    inputs["catalog"] = result(tmp_path, "other", [(CELL, catalog_row(c)) for c in (A, B)])
    assert isinstance(plugin.resolve(DAY, PREV, inputs, "CFFEX.IF$1", "i", {}), DataError)


@pytest.mark.parametrize(
    ("events", "options"),
    [
        ([(A, bar(A))], {"source": "other"}),
        ([(A, bar(A))], {"version": "1"}),
        ([(A, bar(B))], {}),
        ([(PRODUCT, dict(bar(A), subject=B.symbol))], {}),
        ([(A, bar(A)), (A, bar(A))], {}),
        ([(A, dict(bar(A), product="CFFEX.IH"))], {}),
    ],
)
def test_incompatible_rows(catalog, tmp_path, events, options):
    bars = DailyBars(catalog, CELL, CUTOFF, "test")
    with pytest.raises(ValueError):
        bars.prepare(
            DataDemand(frozenset({A})), lambda _: result(tmp_path, "bad", events, **options)
        )


def test_activation(catalog):
    from joseph_dal.universe_filter import activate_filters

    plugin = activate_filters(["futures"])["futures"]
    assert plugin.observation_demand(DAY, PREV, catalog, CUTOFF, "CFFEX.IF%1").items == {A, B}


@pytest.mark.parametrize("rule", ["@1", "%1", "$1", "*1"])
def test_selector_uses_only_previous_session_catalog_and_physical_bars(tmp_path, catalog, rule):
    plugin = FuturesUniverseFilter()
    selector = PRODUCT.symbol + rule
    demand = plugin.observation_demand(DAY, PREV, catalog, CUTOFF, selector, config={})
    assert all(cell.capability_id == "future-bar" and cell.day == PREV for cell in demand.items)
    inputs = {"catalog": catalog, "cutoff": CUTOFF}
    if demand.items:
        requested = []

        def admit(cells):
            requested.extend(cells)
            return result(tmp_path, "physical", [(c, bar(c)) for c in cells])

        bars = DailyBars(catalog, CELL, CUTOFF, "test")
        bars.prepare(demand, admit)
        assert set(requested) == {A, B}
        assert all(c.day == PREV and c.symbol in {A.symbol, B.symbol} for c in requested)
        inputs["daily_bars"] = bars
    selected = plugin.resolve(DAY, PREV, inputs, selector, "i", {})
    assert isinstance(selected, Resolved)
    assert selected.contract in {A.symbol, B.symbol}
    assert selected.receipt.previous_day == PREV
    assert {json.loads(i)["revision_id"] for i in selected.receipt.input_identities} == (
        {"catalog", "physical"} if demand.items else {"catalog"}
    )


def test_strategy_daily_demand(tmp_path, catalog):
    from joseph_dal.futures_universe import DailyLegRequest, FarRule

    plugin = FuturesUniverseFilter()
    bars = DailyBars(catalog, CELL, CUTOFF, "test")
    selector = "CFFEX.IF%1"
    demand = plugin.observation_demand(DAY, PREV, catalog, CUTOFF, selector)
    bars.prepare(demand, lambda cells: result(tmp_path, "bars", [(c, bar(c)) for c in cells]))
    inputs = {"catalog": catalog, "daily_bars": bars, "cutoff": CUTOFF}
    near = DailyLegRequest(DAY, PREV, inputs, selector, "trend")
    both = DailyLegRequest(DAY, PREV, inputs, selector, "carry", far_rule=FarRule(43, 2, 5))
    one = CoverageCell("future-bar", DAY, A.symbol)
    two = CoverageCell("future-bar", DAY, B.symbol)
    assert plugin.daily_leg_demand([near]).cells == {one}
    plan = plugin.daily_leg_demand([both, near])
    assert plan.cells == {one, two}
    assert plan.legs[0].far == B.symbol
    assert plan.legs[0].main.receipt.previous_day == PREV
    assert plan.legs[1].far is None
    assert all(leg.reason is None for leg in plan.legs)

    from dataclasses import replace

    rolled = replace(near, config={"min_days_before_expiry": 13})
    assert plugin.daily_leg_demand([rolled]).cells == {two}
    unavailable = replace(both, far_rule=FarRule(120, 1, 5))
    bad = replace(near, inputs={})
    partial = plugin.daily_leg_demand([unavailable, bad])
    assert partial.cells == {one}
    assert [leg.reason for leg in partial.legs] == [
        "no contract in target maturity range",
        "incomplete admitted evidence",
    ]
    with pytest.raises(ValueError):
        plugin.daily_leg_demand([replace(near, selector="CFFEX.IF$1")])
    with pytest.raises(ValueError):
        FarRule(20, 1, 0)


def test_catalog_ignores_ambient_binding_and_restores_it(tmp_path):
    from dataclasses import replace

    from joseph_dal.contract_binding import (
        ContractBinding,
        contract_binding_scope,
        current_contract_binding,
    )
    from joseph_dal.daily_selection import daily_catalog

    cat = result(tmp_path, "catalog", [(CELL, catalog_row(A)), (CELL, catalog_row(B))])
    scoped = cat.revisions[0]

    class BindingSensitiveProvider:
        def coverage(self, revision):
            assert current_contract_binding() is None
            return scoped.provider.coverage(revision)

        def iter_events(self, revision, capability):
            assert current_contract_binding() is None
            yield from scoped.provider.iter_events(revision, capability)
            assert current_contract_binding() is None

    cat = replace(cat, revisions=(replace(scoped, provider=BindingSensitiveProvider()),))
    plugin = FuturesUniverseFilter()
    demand = plugin.observation_demand(DAY, PREV, cat, CUTOFF, PRODUCT.symbol + "$1", config={})
    bars = DailyBars(cat, CELL, CUTOFF, "test")
    assert not bars.prepare(
        demand, lambda cells: result(tmp_path, "bars", [(c, bar(c)) for c in cells])
    ).gaps

    def read():
        rows, _ = daily_catalog(cat, CELL, CUTOFF)
        chosen = plugin.resolve(
            DAY,
            PREV,
            {"catalog": cat, "cutoff": CUTOFF, "daily_bars": bars},
            PRODUCT.symbol + "$1",
            "i",
            {},
        )
        assert isinstance(chosen, Resolved)
        return {row["symbol"] for row in rows}, chosen

    expected_rows, expected = read()
    assert expected_rows == {A.symbol, B.symbol} and expected.contract == B.symbol
    for symbols in ((), (A.symbol,)):
        binding = ContractBinding({(CELL.symbol, CELL.day): symbols})
        with contract_binding_scope(binding):
            actual_rows, actual = read()
            assert current_contract_binding() is binding
            assert actual_rows == expected_rows and actual == expected
        assert current_contract_binding() is None
    assert read() == (expected_rows, expected)


def test_catalog_late_last_event_rejected_under_binding(tmp_path):
    from dataclasses import replace

    from joseph_dal.contract_binding import ContractBinding, contract_binding_scope
    from joseph_dal.daily_selection import daily_catalog

    cat = result(tmp_path, "catalog", [(CELL, catalog_row(A)), (CELL, catalog_row(B))])
    scoped = cat.revisions[0]

    class LateLast:
        def coverage(self, revision):
            return scoped.provider.coverage(revision)

        def iter_events(self, revision, capability):
            for cell, timestamp, row in scoped.provider.iter_events(revision, capability):
                yield cell, timestamp + timedelta(microseconds=int(row["symbol"] == B.symbol)), row

    cat = replace(cat, revisions=(replace(scoped, provider=LateLast()),))
    for symbols in (None, (), (A.symbol,), None):
        binding = None if symbols is None else ContractBinding({(CELL.symbol, CELL.day): symbols})
        with (
            contract_binding_scope(binding),
            pytest.raises(ValueError, match="catalog event after cutoff"),
        ):
            daily_catalog(cat, CELL, CUTOFF)


@pytest.mark.parametrize("later_first", [False, True])
def test_daily_events_are_rechecked_at_each_cutoff(tmp_path, later_first):
    from dataclasses import replace

    cat = result(tmp_path, "catalog", [(CELL, catalog_row(A)), (CELL, catalog_row(B))])
    base = result(tmp_path, "bars", [(c, bar(c)) for c in (A, B)])
    scoped = base.revisions[0]

    class LateBar:
        def coverage(self, revision):
            return scoped.provider.coverage(revision)

        def iter_events(self, revision, capability):
            for cell, timestamp, row in scoped.provider.iter_events(revision, capability):
                yield cell, timestamp + timedelta(microseconds=int(cell == B)), row

    late = replace(base, revisions=(replace(scoped, provider=LateBar()),))
    bars = DailyBars(cat, CELL, CUTOFF, "test")
    demand = DataDemand(frozenset({A, B}))
    later = CUTOFF + timedelta(microseconds=1)
    if later_first:
        assert not bars.prepare(demand, lambda cells: late, cutoff=later).gaps
    early = bars.prepare(demand, lambda cells: late, cutoff=CUTOFF)
    assert early.gaps == {B: {B}}
    assert set(early.rows) == {A}
    assert not bars.prepare(demand, lambda cells: late, cutoff=later).gaps
    from joseph_dal.daily_selection import daily_catalog

    _, identities = daily_catalog(cat, CELL, CUTOFF)
    with pytest.raises(ValueError, match="daily event after cutoff"):
        bars.observations(frozenset({A, B}), identities, cutoff=CUTOFF)
    chosen = FuturesUniverseFilter().resolve(
        DAY,
        PREV,
        {"catalog": cat, "cutoff": CUTOFF, "daily_bars": bars},
        PRODUCT.symbol + "$1",
        "i",
        {},
    )
    assert isinstance(chosen, DataError)


def test_daily_decoder_isolated_from_outer_binding(tmp_path):
    from dataclasses import replace

    from joseph_dal.contract_binding import (
        ContractBinding,
        contract_binding_scope,
        current_contract_binding,
    )

    cat = result(tmp_path, "catalog", [(CELL, catalog_row(A)), (CELL, catalog_row(B))])
    base = result(tmp_path, "bars", [(c, bar(c)) for c in (A, B)])
    scoped = base.revisions[0]

    class BindingSensitiveBars:
        def coverage(self, revision):
            assert current_contract_binding() is None
            return scoped.provider.coverage(revision)

        def iter_events(self, revision, capability):
            assert current_contract_binding() is None
            yield from scoped.provider.iter_events(revision, capability)
            assert current_contract_binding() is None

    admitted = replace(base, revisions=(replace(scoped, provider=BindingSensitiveBars()),))
    bars = DailyBars(cat, CELL, CUTOFF, "test")
    binding = ContractBinding({(PRODUCT.symbol, PREV): (A.symbol,)})
    with contract_binding_scope(binding):
        coverage = bars.prepare(DataDemand(frozenset({PRODUCT})), lambda cells: admitted)
        assert not coverage.gaps
        assert {fact.cell for fact in coverage.rows[PRODUCT]} == {A, B}
        assert current_contract_binding() is binding
    assert current_contract_binding() is None
