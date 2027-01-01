"""Synthetic admissions exercise the prepared-fact composition boundary."""

from dataclasses import replace
from datetime import date
from types import SimpleNamespace

import pytest
import test_daily_selection as fixture
import test_daily_selection_admission as admission_fixture
from test_resolution_window import EXPIRIES, PRODUCT, SYMBOLS, D, N, O, clock

from joseph_dal import CoverageCell, admit_capabilities
from joseph_dal._resolved_futures_context import (
    _admit_and_capture,
    _capture_prepared,
    _window_from_admitted_facts,
)
from joseph_dal.futures_universe import FuturesUniverseFilter
from joseph_dal.preflight import GapError
from joseph_dal.ranked_futures import RankedFuturesError
from joseph_dal.universe_filter import DataDemand, Resolved


def prepared(
    root, monkeypatch, day, closes, oi, *, symbols=SYMBOLS, expiries=EXPIRIES, split=False, new=None
):
    a, b, product = (CoverageCell("future-bar", day, sym) for sym in (*symbols, PRODUCT))
    catalog = CoverageCell("future-contract-catalog", day, PRODUCT)
    for key, value in {
        "A": a,
        "B": b,
        "PRODUCT": product,
        "CELL": catalog,
        "PREV": day,
        "CUTOFF": clock(day, 18),
    }.items():
        monkeypatch.setattr(admission_fixture, key, value)

    def bar(cell):
        i = symbols.index(cell.symbol)
        price = closes[i]
        return dict(
            fixture.bar(cell),
            open=price,
            high=price + 1,
            low=price - 1,
            close=price,
            volume=10,
            amount=price * 10,
            open_interest=oi[i],
        )

    monkeypatch.setattr(admission_fixture, "bar", bar)
    monkeypatch.setattr(
        admission_fixture,
        "catalog_row",
        lambda cell: dict(
            fixture.catalog_row(cell, day if cell.symbol == new else date(2021, 1, 1)),
            maturity_date=expiries[symbols.index(cell.symbol)],
        ),
    )
    calls = []
    request = replace(
        admission_fixture.make_request(root, calls, partial=split),
        demands={"future-bar": {product, a}, "future-contract-catalog": {catalog}},
    )
    if split:
        with pytest.raises(GapError):
            admit_capabilities(replace(request, work_dir=root / "partial"))
    admission, captured = _admit_and_capture(request, PRODUCT, day, clock(day, 18))
    assert calls == ([{a, b}, {b}] if split else [{a, b}])
    return admission, calls, captured


def select(admission, observed, day):
    catalog_cell = CoverageCell("future-contract-catalog", observed, PRODUCT)
    product_cell = CoverageCell("future-bar", observed, PRODUCT)
    _, catalog = admission.scoped("future-contract-catalog", {catalog_cell})
    candidates = [c for c in admission.window("future-bar").candidates if product_cell in c.scope]
    assert len(candidates) == 1
    group = candidates[0].daily_views.groups[product_cell]
    result = FuturesUniverseFilter().resolve(
        day,
        observed,
        {
            "catalog": catalog,
            "daily_bars": group,
            "cutoff": clock(day, 9),
        },
        PRODUCT + "%1",
        "i",
        {},
    )
    assert isinstance(result, Resolved)
    snapshot = SimpleNamespace(
        day=day,
        previous_day=observed,
        cutoff=clock(day, 9),
        selector=PRODUCT + "%1",
        contract=result.contract,
        reason=None,
        receipt=result.receipt,
    )
    return result, snapshot


def compose(calendar, results, snapshots, selections, prices):
    days = calendar[1:]
    return _window_from_admitted_facts(
        calendar,
        results,
        snapshots,
        selections,
        prices,
        selector=PRODUCT + "%1",
        instance="i",
        filters=(),
        selection_cutoffs={d: clock(d, 9) for d in days},
        observation_cutoffs={d: clock(o, 18) for o, d in zip(calendar, days, strict=False)},
        price_cutoffs={d: clock(d, 18) for d in days},
    )


def test_prepared_two_day_and_cross_context_rejections(tmp_path, monkeypatch):
    old = prepared(tmp_path / "old", monkeypatch, O, (98, 99), (300, 100))
    old_other = prepared(tmp_path / "old-other", monkeypatch, O, (98, 99), (100, 300))
    price = prepared(tmp_path / "price", monkeypatch, D, (100, 105), (100, 300))
    other = prepared(tmp_path / "other", monkeypatch, D, (120, 125), (100, 300))
    final = prepared(tmp_path / "final", monkeypatch, N, (102, 107), (100, 300))
    a, sa = select(old[0], O, D)
    b, sb = select(price[0], D, N)
    other_result, other_snapshot = select(old_other[0], O, D)
    assert a.contract != other_result.contract
    assert a.contract == SYMBOLS[0] and b.contract == SYMBOLS[1]

    def forbidden(*args, **kwargs):
        raise AssertionError("unexpected acquisition or ranking")

    monkeypatch.setattr("joseph_dal._selection.select", forbidden)
    monkeypatch.setattr("joseph_dal.futures_universe.rank_candidates", forbidden)
    monkeypatch.setattr("joseph_dal._selection.rank_candidates", forbidden)
    monkeypatch.setattr("joseph_dal.futures_universe.FuturesUniverseFilter.resolve", forbidden)
    monkeypatch.setattr("joseph_dal.daily_selection.DailyBars._read", forbidden)
    monkeypatch.setattr("joseph_dal.admission.admit_capabilities", forbidden)
    monkeypatch.setattr("joseph_dal.streaming._decode_scoped", forbidden)
    monkeypatch.setattr("joseph_dal.verify.AdmittedRevision.read_bytes", forbidden)
    window = compose(
        [O, D, N],
        {D: a, N: b},
        {D: sa, N: sb},
        {D: old[2], N: price[2]},
        {D: price[2], N: final[2]},
    )
    assert [row[3] for row in window.values] == [105, 107]
    assert window.rolls[0].ratio == 1.05
    with pytest.raises(RankedFuturesError, match="snapshot_context"):
        compose([O, D], {D: a}, {D: sa}, {D: old_other[2]}, {D: price[2]})
    with pytest.raises(RankedFuturesError, match="snapshot_context"):
        compose([O, D], {D: a}, {D: other_snapshot}, {D: old[2]}, {D: price[2]})
    # This interface exposes no input through which B's rows can be paired with A's pin.
    control = compose([O, D], {D: a}, {D: sa}, {D: old[2]}, {D: other[2]})
    assert control.values[0][3] == 120
    assert all(len(item[1]) == 1 for item in (old, old_other, price, other, final))


def test_ambiguous_and_missing_allocation_refused(tmp_path, monkeypatch):
    price = prepared(tmp_path / "price", monkeypatch, D, (100, 105), (100, 300))[0]
    window = price.window("future-bar")
    candidate = window.candidates[0]
    ambiguous = replace(window, candidates=(candidate, candidate))
    bad = replace(price, windows={**price.windows, "future-bar": ambiguous})
    with pytest.raises(RankedFuturesError, match="ambiguous_admission"):
        _capture_prepared(bad, PRODUCT, D, clock(D, 18))
    product_cell = CoverageCell("future-bar", D, PRODUCT)
    _, logical = price.scoped("future-bar", {product_cell})
    assert logical.revisions[0].scope == frozenset({product_cell})
    assert product_cell not in candidate.result.revisions[0].scope
    logical_candidate = replace(candidate, result=logical)
    logical_only = replace(
        price,
        windows={**price.windows, "future-bar": replace(window, candidates=(logical_candidate,))},
    )
    with pytest.raises(RankedFuturesError, match="physical_allocation"):
        _capture_prepared(logical_only, PRODUCT, D, clock(D, 18))
    scoped = candidate.result.revisions[0]
    missing_scope = replace(scoped, scope=frozenset({next(iter(scoped.scope))}))
    missing = replace(candidate, result=replace(candidate.result, revisions=(missing_scope,)))
    bad = replace(
        price, windows={**price.windows, "future-bar": replace(window, candidates=(missing,))}
    )
    with pytest.raises(RankedFuturesError, match="physical_allocation"):
        _capture_prepared(bad, PRODUCT, D, clock(D, 18))


def test_cross_revision_fact_group_is_refused(tmp_path, monkeypatch):
    a = prepared(tmp_path / "a", monkeypatch, D, (100, 105), (100, 300))[0]
    b = prepared(tmp_path / "b", monkeypatch, D, (120, 125), (100, 300))[0]
    product = CoverageCell("future-bar", D, PRODUCT)
    aw = a.window("future-bar")
    bw = b.window("future-bar")
    ac = aw.candidates[0]
    bc = bw.candidates[0]
    views = replace(
        ac.daily_views, groups={**ac.daily_views.groups, product: bc.daily_views.groups[product]}
    )
    mixed_candidate = replace(ac, daily_views=views)
    mixed = replace(
        a, windows={**a.windows, "future-bar": replace(aw, candidates=(mixed_candidate,))}
    )
    with pytest.raises(RankedFuturesError, match="(fact_identity|physical_allocation)"):
        _capture_prepared(mixed, PRODUCT, D, clock(D, 18))


def test_ambiguous_physical_revision_refused(tmp_path, monkeypatch):
    price = prepared(tmp_path / "price", monkeypatch, D, (100, 105), (100, 300))[0]
    window = price.window("future-bar")
    candidate = window.candidates[0]
    extra = replace(
        candidate,
        result=replace(
            candidate.result, revisions=(*candidate.result.revisions, candidate.result.revisions[0])
        ),
    )
    bad = replace(
        price, windows={**price.windows, "future-bar": replace(window, candidates=(extra,))}
    )
    with pytest.raises(RankedFuturesError, match="physical_allocation"):
        _capture_prepared(bad, PRODUCT, D, clock(D, 18))


def test_public_copies_do_not_change_cached_facts_but_private_mutation_is_detected(
    tmp_path, monkeypatch
):
    old = prepared(tmp_path / "old", monkeypatch, O, (98, 99), (300, 100))
    price = prepared(tmp_path / "price", monkeypatch, D, (100, 105), (100, 300))
    result, snapshot = select(old[0], O, D)
    product = CoverageCell("future-bar", D, PRODUCT)
    group = price[0].window("future-bar").candidates[0].daily_views.groups[product]

    def forbidden(_):
        raise AssertionError("unexpected fetch")

    copy = group.prepare(DataDemand(frozenset({product})), forbidden)
    selected = next(f for f in copy.rows[product] if f.cell.symbol == result.contract)
    selected.row.update(open=999, high=1000, low=998, close=999)
    selected.row["field_known_at"]["close"] = clock(D, 19)
    observations, _ = group.observations(group._roster, (group._catalog_identity,))
    observations[0]["close"]["value"] = 999
    assert (
        compose([O, D], {D: result}, {D: snapshot}, {D: old[2]}, {D: price[2]}).values[0][3] == 100
    )
    # Deliberate private breach, not a claimed public mutation route.
    cell = CoverageCell("future-bar", D, result.contract)
    group._facts[cell].row.update(open=999, high=1000, low=998, close=999)
    with pytest.raises(RankedFuturesError, match="prepared_changed"):
        compose([O, D], {D: result}, {D: snapshot}, {D: old[2]}, {D: price[2]})


def test_selection_fact_mutation_changes_actual_rank_but_capture_refuses_it(tmp_path, monkeypatch):
    old = prepared(tmp_path / "old", monkeypatch, O, (98, 99), (300, 100))
    price = prepared(tmp_path / "price", monkeypatch, D, (100, 105), (100, 300))
    original, _ = select(old[0], O, D)
    group = (
        old[0]
        .window("future-bar")
        .candidates[0]
        .daily_views.groups[CoverageCell("future-bar", O, PRODUCT)]
    )
    group._facts[CoverageCell("future-bar", O, SYMBOLS[0])].row["open_interest"] = 1
    changed, snapshot = select(old[0], O, D)
    assert original.contract != changed.contract
    assert original.receipt.input_identities == changed.receipt.input_identities
    with pytest.raises(RankedFuturesError, match="prepared_changed"):
        compose([O, D], {D: changed}, {D: snapshot}, {D: old[2]}, {D: price[2]})


@pytest.mark.parametrize("split", [False, True])
def test_expiry_revision_allocation_matches_exact_actual_observation_scope(
    tmp_path, monkeypatch, split
):
    selection = prepared(
        tmp_path / "selection",
        monkeypatch,
        O,
        (98, 99),
        (300, 100),
        expiries=(O, EXPIRIES[1]),
        split=split,
    )
    result, snapshot = select(selection[0], O, D)
    assert result.contract == SYMBOLS[1]
    price = prepared(
        tmp_path / "price",
        monkeypatch,
        D,
        (105, 110),
        (100, 50),
        symbols=(SYMBOLS[1], "CFFEX.IF2404"),
        expiries=(EXPIRIES[1], date(2024, 4, 19)),
        new="CFFEX.IF2404",
    )
    window = compose([O, D], {D: result}, {D: snapshot}, {D: selection[2]}, {D: price[2]})
    assert window.decisions[0].symbol == SYMBOLS[1]
    assert window.values[0][3] == 105
    assert len(result.receipt.input_identities) == 2
    if split:
        group = (
            selection[0]
            .window("future-bar")
            .candidates[0]
            .daily_views.groups[CoverageCell("future-bar", O, PRODUCT)]
        )
        expired_id = group._facts[CoverageCell("future-bar", O, SYMBOLS[0])].source_identity
        assert expired_id not in result.receipt.input_identities
        extra_receipt = replace(
            result.receipt,
            input_identities=tuple(sorted((*result.receipt.input_identities, expired_id))),
        )
        extra_result = replace(result, receipt=extra_receipt)
        extra_snapshot = SimpleNamespace(**{**vars(snapshot), "receipt": extra_receipt})
        with pytest.raises(RankedFuturesError, match="snapshot_context"):
            compose(
                [O, D], {D: extra_result}, {D: extra_snapshot}, {D: selection[2]}, {D: price[2]}
            )
    assert len(selection[0].window("future-bar").candidates[0].result.revisions) == (
        2 if split else 1
    )


def test_owner_capture_keeps_original_price_and_catalog_context(tmp_path, monkeypatch):
    old = prepared(tmp_path / "old", monkeypatch, O, (98, 99), (300, 100))
    price = prepared(tmp_path / "price", monkeypatch, D, (100, 105), (100, 300))
    other = prepared(tmp_path / "other", monkeypatch, D, (120, 125), (100, 300))
    result, snapshot = select(old[0], O, D)
    assert (
        compose([O, D], {D: result}, {D: snapshot}, {D: old[2]}, {D: price[2]}).values[0][3] == 100
    )
    mixed = replace(price[2], admission=other[0])
    with pytest.raises(RankedFuturesError, match="catalog_binding"):
        compose([O, D], {D: result}, {D: snapshot}, {D: old[2]}, {D: mixed})
    # The independently captured catalog is also checked against its original seal.
    price[2].catalog.rows[0]["maturity_date"] = D
    with pytest.raises(RankedFuturesError, match="catalog_binding"):
        compose([O, D], {D: result}, {D: snapshot}, {D: old[2]}, {D: price[2]})
