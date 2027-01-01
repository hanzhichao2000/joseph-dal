"""The internal window consumes actual in-process Universe results."""

from dataclasses import asdict, replace
from datetime import UTC, date, datetime, time
from tempfile import mkdtemp

import pytest
import test_daily_selection as helper

from joseph_dal.coverage import CoverageCell
from joseph_dal.daily_selection import DailyBars
from joseph_dal.futures_universe import FuturesUniverseFilter
from joseph_dal.ranked_futures import (
    Contract,
    ContractBar,
    ContractMapping,
    MarketDay,
    RankedFuturesError,
    _bind_resolution_window,
    _window_from_resolutions,
)
from joseph_dal.universe_filter import DataError, Resolved, revision_identity

O, D, N = date(2024, 1, 4), date(2024, 1, 5), date(2024, 1, 8)
PRODUCT = "CFFEX.IF"
SYMBOLS = ("CFFEX.IF2402", "CFFEX.IF2403")
EXPIRIES = (date(2024, 2, 16), date(2024, 3, 15))


def clock(day, hour):
    return datetime.combine(day, time(hour), UTC)


def actual_resolve(
    root,
    monkeypatch,
    observed,
    day,
    interests,
    selector="%1",
    symbols=SYMBOLS,
    expiries=EXPIRIES,
    config=None,
):
    config = config or {}
    root.mkdir()
    cutoff = clock(day, 9)
    cell = CoverageCell("future-contract-catalog", observed, PRODUCT)
    monkeypatch.setattr(helper, "CELL", cell)
    monkeypatch.setattr(helper, "CUTOFF", cutoff)
    catalog = helper.result(
        root,
        "catalog",
        [
            (
                cell,
                {
                    "symbol": s,
                    "product": PRODUCT,
                    "listing_date": date(2021, 1, 1),
                    "maturity_date": e,
                    "multiplier": 300,
                    "tick_size": 0.2,
                },
            )
            for s, e in zip(symbols, expiries, strict=True)
        ],
    )
    plugin = FuturesUniverseFilter()
    selector = PRODUCT + selector
    demand = plugin.observation_demand(day, observed, catalog, cutoff, selector, config=config)
    daily = DailyBars(catalog, cell, cutoff, "test")

    def supply(cells):
        return helper.result(
            root,
            "bars",
            [
                (
                    c,
                    {
                        "symbol": c.symbol,
                        "product": PRODUCT,
                        "day": observed,
                        "open": 100,
                        "high": 101,
                        "low": 99,
                        "close": 100,
                        "volume": 10,
                        "open_interest": interests[symbols.index(c.symbol)],
                        "amount": 1000,
                        "amount_basis": "vendor_reported",
                        "settle": 100,
                        "missing": [],
                        "field_known_at": {"open_interest": clock(observed, 18)},
                    },
                )
                for c in cells
            ],
        )

    daily.prepare(demand, supply)
    return plugin.resolve(
        day,
        observed,
        {"catalog": catalog, "daily_bars": daily, "cutoff": cutoff},
        selector,
        "i",
        config,
    )


def prices(day, closes):
    cutoff = clock(day, 18)
    roster = tuple(Contract(s, date(2021, 1, 1), e) for s, e in zip(SYMBOLS, EXPIRIES, strict=True))
    bars = tuple(
        ContractBar(s, day, c, c, c, c, 10, 1000, cutoff, str(i + 1) * 64)
        for i, (s, c) in enumerate(zip(SYMBOLS, closes, strict=True))
    )
    return MarketDay(PRODUCT, day, cutoff, roster, cutoff, "a" * 64, bars)


def binding_for(tmp_path, results, markets, mappings):
    root = __import__("pathlib").Path(mkdtemp(dir=tmp_path))
    revisions = {}
    identities = {}
    for day, market in markets.items():
        events = [(CoverageCell("future-bar", day, bar.symbol), asdict(bar)) for bar in market.bars]
        preflight = helper.result(root, day.isoformat(), events)
        revisions[day] = preflight.revisions
        identities[day] = tuple(revision_identity(r.revision.record) for r in preflight.revisions)
    return _bind_resolution_window(
        results,
        markets,
        mappings,
        price_cutoffs={day: m.cutoff for day, m in markets.items()},
        admitted_price_bars={day: m.bars for day, m in markets.items()},
        price_revisions=revisions,
        expected_price_identities=identities,
    )


def test_resolved_flip_and_previous_close(tmp_path, monkeypatch):
    a = actual_resolve(tmp_path / "a", monkeypatch, O, D, (300, 100))
    b = actual_resolve(tmp_path / "b", monkeypatch, D, N, (100, 300))
    assert isinstance(a, Resolved) and isinstance(b, Resolved)
    assert (a.contract, b.contract) == SYMBOLS
    markets = {D: prices(D, (100, 105)), N: prices(N, (102, 107))}
    mappings = {
        d: ContractMapping(dict.fromkeys(SYMBOLS, PRODUCT), m.cutoff, "b" * 64)
        for d, m in markets.items()
    }
    kwargs = {
        "selector": PRODUCT + "%1",
        "instance": "i",
        "filters": (),
        "cutoffs": {D: a.receipt.cutoff, N: b.receipt.cutoff},
    }

    results = {D: a, N: b}
    binding = binding_for(tmp_path, results, markets, mappings)
    kwargs["binding"] = binding

    def forbidden(*args, **kwargs):
        raise AssertionError("window must not rank or fetch")

    monkeypatch.setattr("joseph_dal._selection.select", forbidden)
    monkeypatch.setattr("joseph_dal.futures_universe.rank_candidates", forbidden)
    monkeypatch.setattr("joseph_dal._selection.rank_candidates", forbidden)
    result = _window_from_resolutions([O, D, N], {D: a, N: b}, markets, mappings, **kwargs)
    assert [x.symbol for x in result.decisions] == list(SYMBOLS)
    assert result.values[0][3] == 105 and result.values[1][3] == 107
    assert result.rolls[0].ratio == 105 / 100
    assert result.values[1][3] / result.values[0][3] - 1 == pytest.approx(107 / 105 - 1)
    with pytest.raises(RankedFuturesError, match="selection_binding"):
        _window_from_resolutions([O, D, N], {D: b, N: b}, markets, mappings, **kwargs)
    error_results = {D: a, N: DataError(N, "i", PRODUCT + "%1", "bad")}
    kwargs["binding"] = binding_for(tmp_path, error_results, markets, mappings)
    with pytest.raises(RankedFuturesError, match="unresolved_selection"):
        _window_from_resolutions(
            [O, D, N],
            error_results,
            markets,
            mappings,
            **kwargs,
        )
    bad = replace(markets[D].bars[1], volume=0)
    markets[D] = replace(markets[D], bars=(markets[D].bars[0], bad))
    kwargs["binding"] = binding_for(tmp_path, results, markets, mappings)
    with pytest.raises(RankedFuturesError, match="untraded_overlap"):
        _window_from_resolutions([O, D, N], {D: a, N: b}, markets, mappings, **kwargs)


@pytest.mark.parametrize("rule", ["%1", "$1", "*1", "*2", "*3"])
def test_actual_resolver_rank_outcomes(tmp_path, monkeypatch, rule):
    outcome = actual_resolve(tmp_path / "selection", monkeypatch, O, D, (100, 200), rule)
    market = prices(D, (100, 105))
    mapping = ContractMapping(dict.fromkeys(SYMBOLS, PRODUCT), market.cutoff, "b" * 64)
    binding = binding_for(tmp_path, {D: outcome}, {D: market}, {D: mapping})
    if isinstance(outcome, Resolved):
        window = _window_from_resolutions(
            [O, D],
            {D: outcome},
            {D: market},
            {D: mapping},
            selector=PRODUCT + rule,
            instance="i",
            filters=(),
            cutoffs={D: outcome.receipt.cutoff},
            binding=binding,
        )
        assert window.decisions[0].symbol == outcome.contract
    else:
        from joseph_dal.universe_filter import NormalNull

        assert isinstance(outcome, NormalNull)
        with pytest.raises(RankedFuturesError, match="unresolved_selection"):
            _window_from_resolutions(
                [O, D],
                {D: outcome},
                {D: market},
                {D: mapping},
                selector=PRODUCT + rule,
                instance="i",
                filters=(),
                cutoffs={D: outcome.receipt.cutoff},
                binding=binding,
            )


def test_weekend_threshold_and_tie(tmp_path, monkeypatch):
    friday, monday = date(2024, 1, 5), date(2024, 1, 8)
    expiry = (date(2024, 1, 23), date(2024, 3, 15))
    filtered = actual_resolve(
        tmp_path / "threshold",
        monkeypatch,
        friday,
        monday,
        (200, 100),
        expiries=expiry,
        config={"min_days_before_expiry": 15},
    )
    tied = actual_resolve(tmp_path / "tie", monkeypatch, friday, monday, (100, 100))
    assert filtered.contract == SYMBOLS[1]
    assert tied.contract == SYMBOLS[0]


@pytest.mark.parametrize("rule", ["*1", "*2", "*3"])
def test_three_real_ranks(tmp_path, monkeypatch, rule):
    symbols = (*SYMBOLS, "CFFEX.IF2404")
    expires = (*EXPIRIES, date(2024, 4, 19))
    result = actual_resolve(
        tmp_path / "three", monkeypatch, O, D, (100, 200, 300), rule, symbols, expires
    )
    assert isinstance(result, Resolved)
    now = clock(D, 18)
    roster = tuple(Contract(s, date(2021, 1, 1), e) for s, e in zip(symbols, expires, strict=True))
    bars = tuple(
        ContractBar(s, D, 100, 101, 99, 100, 10, 1000, now, str(i + 1) * 64)
        for i, s in enumerate(symbols)
    )
    market = MarketDay(PRODUCT, D, now, roster, now, "a" * 64, bars)
    mapping = ContractMapping(dict.fromkeys(symbols, PRODUCT), now, "b" * 64)
    window = _window_from_resolutions(
        [O, D],
        {D: result},
        {D: market},
        {D: mapping},
        selector=PRODUCT + rule,
        instance="i",
        filters=(),
        cutoffs={D: result.receipt.cutoff},
        binding=binding_for(tmp_path, {D: result}, {D: market}, {D: mapping}),
    )
    assert window.decisions[0].symbol == result.contract


def test_owner_binding_rejects_alternate_resolutions_and_price_views(tmp_path, monkeypatch):
    first = actual_resolve(tmp_path / "first", monkeypatch, O, D, (300, 100))
    changed = actual_resolve(tmp_path / "changed", monkeypatch, O, D, (100, 300))
    same = actual_resolve(tmp_path / "same", monkeypatch, O, D, (310, 100))
    assert first.contract != changed.contract and first.contract == same.contract
    assert first.receipt.input_identities != same.receipt.input_identities
    m = prices(D, (100, 105))
    mapping = ContractMapping(dict.fromkeys(SYMBOLS, PRODUCT), m.cutoff, "b" * 64)
    markets, mappings, selections = {D: m}, {D: mapping}, {D: first}
    binding = binding_for(tmp_path, selections, markets, mappings)
    args = {
        "selector": PRODUCT + "%1",
        "instance": "i",
        "filters": (),
        "cutoffs": {D: first.receipt.cutoff},
        "binding": binding,
    }
    assert (
        _window_from_resolutions([O, D], selections, markets, mappings, **args).decisions[0].symbol
        == first.contract
    )
    for substitute in (changed, same, replace(first, contract=changed.contract)):
        with pytest.raises(RankedFuturesError, match="selection_binding"):
            _window_from_resolutions([O, D], {D: substitute}, markets, mappings, **args)
    later = replace(prices(D, (120, 125)), cutoff=clock(D, 20))
    other_map = replace(mapping, known_at=clock(D, 20))
    with pytest.raises(RankedFuturesError, match="price_binding"):
        _window_from_resolutions([O, D], selections, {D: later}, {D: other_map}, **args)
    with pytest.raises(RankedFuturesError, match="price_binding"):
        _window_from_resolutions([O, D], selections, {D: replace(m)}, mappings, **args)
    # A mutable nested field cannot be changed after binding.
    mapping.products[SYMBOLS[0]] = "other"
    with pytest.raises(RankedFuturesError, match="price_binding"):
        _window_from_resolutions([O, D], selections, markets, mappings, **args)


def test_no_unchecked_field_exposure_or_new_listing_rejection(tmp_path, monkeypatch):
    a = actual_resolve(tmp_path / "a", monkeypatch, O, D, (300, 100))
    b = actual_resolve(tmp_path / "b", monkeypatch, D, N, (100, 300))
    first, second = prices(D, (100, 105)), prices(N, (102, 107))
    # Unselected first-day listing may occur on D; unused fields may be late.
    first = replace(
        first,
        roster=(first.roster[0], replace(first.roster[1], listed=D)),
        bars=(
            replace(first.bars[0], open_interest=500, availability={"open_interest": clock(D, 19)}),
            replace(first.bars[1], availability={"open": clock(D, 19), "amount": clock(D, 19)}),
        ),
    )
    second = replace(second, roster=(second.roster[0], replace(second.roster[1], listed=D)))
    results, markets = {D: a, N: b}, {D: first, N: second}
    mappings = {
        d: ContractMapping(dict.fromkeys(SYMBOLS, PRODUCT), m.cutoff, "b" * 64)
        for d, m in markets.items()
    }
    binding = binding_for(tmp_path, results, markets, mappings)
    window = _window_from_resolutions(
        [O, D, N],
        results,
        markets,
        mappings,
        selector=PRODUCT + "%1",
        instance="i",
        filters=(),
        cutoffs={D: a.receipt.cutoff, N: b.receipt.cutoff},
        binding=binding,
    )
    assert window.values[0][3] == 105 and window.values[1][3] == 107
    assert not hasattr(window.decisions[0], "evidence")
    assert not hasattr(window.decisions[0].bar, "open_interest")
    assert not hasattr(window.rolls[0].new_bar, "open")
    assert not hasattr(window.rolls[0].new_bar, "amount")
    # The newly selected leg must have existed at the observation day.
    conflicting = replace(first, roster=(replace(first.roster[0], listed=D), first.roster[1]))
    markets = {D: conflicting}
    results = {D: a}
    mappings = {D: mappings[D]}
    with pytest.raises(RankedFuturesError, match="selection_listing"):
        _window_from_resolutions(
            [O, D],
            results,
            markets,
            mappings,
            selector=PRODUCT + "%1",
            instance="i",
            filters=(),
            cutoffs={D: a.receipt.cutoff},
            binding=binding_for(tmp_path, results, markets, mappings),
        )


def test_expected_price_pin_is_independent_and_scoped(tmp_path, monkeypatch):
    result = actual_resolve(tmp_path / "selection", monkeypatch, O, D, (300, 100))
    market = prices(D, (100, 105))
    mapping = ContractMapping(dict.fromkeys(SYMBOLS, PRODUCT), market.cutoff, "b" * 64)
    cell = CoverageCell("future-bar", D, SYMBOLS[0])
    source = helper.result(tmp_path, "price-source", [(cell, asdict(market.bars[0]))])
    identity = revision_identity(source.revisions[0].revision.record)
    args = {
        "price_cutoffs": {D: market.cutoff},
        "admitted_price_bars": {D: market.bars},
        "price_revisions": {D: source.revisions},
        "expected_price_identities": {D: (identity,)},
    }
    with pytest.raises(RankedFuturesError, match="price_binding"):
        _bind_resolution_window({D: result}, {D: market}, {D: mapping}, **args)
    args["admitted_price_bars"] = {D: tuple(replace(bar) for bar in market.bars)}
    with pytest.raises(RankedFuturesError, match="price_binding"):
        _bind_resolution_window({D: result}, {D: market}, {D: mapping}, **args)
    args["admitted_price_bars"] = {D: market.bars}
    args["expected_price_identities"] = {D: ("wrong revision",)}
    with pytest.raises(RankedFuturesError, match="price_binding"):
        _bind_resolution_window({D: result}, {D: market}, {D: mapping}, **args)
    args["price_cutoffs"] = {D: clock(D, 17)}
    with pytest.raises(RankedFuturesError, match="price_binding"):
        _bind_resolution_window({D: result}, {D: market}, {D: mapping}, **args)


@pytest.mark.parametrize("field", ["close", "volume"])
def test_late_roll_leg_rejected_and_unused_late_close_hidden(tmp_path, monkeypatch, field):
    a = actual_resolve(tmp_path / "a", monkeypatch, O, D, (300, 100))
    b = actual_resolve(tmp_path / "b", monkeypatch, D, N, (100, 300))
    first = prices(D, (100, 105))
    late = replace(first.bars[1], availability={field: clock(D, 19)})
    first = replace(first, bars=(first.bars[0], late))
    mapping = ContractMapping(dict.fromkeys(SYMBOLS, PRODUCT), first.cutoff, "b" * 64)
    one = _window_from_resolutions(
        [O, D],
        {D: a},
        {D: first},
        {D: mapping},
        selector=PRODUCT + "%1",
        instance="i",
        filters=(),
        cutoffs={D: a.receipt.cutoff},
        binding=binding_for(tmp_path, {D: a}, {D: first}, {D: mapping}),
    )
    assert not hasattr(one.decisions[0], "evidence")
    second = prices(N, (102, 107))
    results, markets = {D: a, N: b}, {D: first, N: second}
    mappings = {
        D: mapping,
        N: ContractMapping(dict.fromkeys(SYMBOLS, PRODUCT), second.cutoff, "b" * 64),
    }
    with pytest.raises(RankedFuturesError, match="late"):
        _window_from_resolutions(
            [O, D, N],
            results,
            markets,
            mappings,
            selector=PRODUCT + "%1",
            instance="i",
            filters=(),
            cutoffs={D: a.receipt.cutoff, N: b.receipt.cutoff},
            binding=binding_for(tmp_path, results, markets, mappings),
        )


def test_independent_expected_revision_rejects_other_admitted_revision(tmp_path, monkeypatch):
    selection = actual_resolve(tmp_path / "selection", monkeypatch, O, D, (300, 100))
    market = prices(D, (100, 105))
    mapping = ContractMapping(dict.fromkeys(SYMBOLS, PRODUCT), market.cutoff, "b" * 64)
    events = [(CoverageCell("future-bar", D, bar.symbol), asdict(bar)) for bar in market.bars]
    original = helper.result(tmp_path, "original-revision", events)
    other = helper.result(tmp_path, "other-revision", events)
    expected = tuple(revision_identity(r.revision.record) for r in original.revisions)
    assert expected != tuple(revision_identity(r.revision.record) for r in other.revisions)
    with pytest.raises(RankedFuturesError, match="price_binding"):
        _bind_resolution_window(
            {D: selection},
            {D: market},
            {D: mapping},
            price_cutoffs={D: market.cutoff},
            admitted_price_bars={D: market.bars},
            price_revisions={D: other.revisions},
            expected_price_identities={D: expected},
        )
