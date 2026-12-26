from datetime import UTC, date, datetime
from importlib import import_module

import pytest
from test_futures_universe_admitted_catalog import admitted

from joseph_dal.universe_filter import DataError, NormalNull, Resolved

T = date(2024, 1, 3)
PREVIOUS = date(2024, 1, 2)
CUTOFF = datetime(2024, 1, 3, 8, tzinfo=UTC)


def row(symbol, maturity, oi, volume, close=1):
    return {
        "symbol": symbol,
        "product": "CFFEX.IF",
        "listing_date": date(2020, 1, 1),
        "maturity_date": maturity,
        "trading_date": PREVIOUS,
        "known_at": CUTOFF,
        "open_interest": oi,
        "volume": volume,
        "close": close,
    }


@pytest.fixture
def resolve(tmp_path):
    count = 0

    def call(rule, rows, **kwargs):
        nonlocal count
        count += 1
        path = tmp_path / str(count)
        path.mkdir()
        plugin = import_module("joseph_dal.futures_universe").FuturesUniverseFilter()
        options = kwargs.pop("inputs", {})
        current = [r for r in rows if r["trading_date"] == PREVIOUS]
        catalog = [
            {
                k: r[k].isoformat() if isinstance(r[k], (date, datetime)) else r[k]
                for k in ("symbol", "product", "listing_date", "maturity_date", "known_at")
            }
            for r in current
        ]
        complete = options.get("complete", True)
        from test_futures_universe_admitted_catalog import daily_bars_for

        cat_res = admitted(path, catalog, complete)
        inputs = {"catalog": cat_res, "cutoff": CUTOFF}
        if "calendar" in options:
            inputs["calendar"] = options["calendar"]
        if current:
            inputs["daily_bars"] = daily_bars_for(path, cat_res, current, tag=f"b{count}")
        if options.get("missing_catalog"):
            inputs.pop("catalog")
        return plugin.resolve(T, PREVIOUS, inputs, "CFFEX.IF" + rule, "instance", kwargs)

    return call


@pytest.mark.parametrize(
    ("rule", "expected"),
    [
        ("%1", "CFFEX.IF2402"),
        ("@1", "CFFEX.IF2401"),
        ("$1", "CFFEX.IF2403"),
        ("*1", "CFFEX.IF2403"),
    ],
)
def test_selectors(resolve, rule, expected):
    rows = [
        row("CFFEX.IF2401", date(2024, 2, 1), 1, 10),
        row("CFFEX.IF2402", date(2024, 3, 1), 10, 6),
        row("CFFEX.IF2403", date(2024, 4, 1), 3, 5, 3),
    ]
    result = resolve(rule, rows)
    assert isinstance(result, Resolved)
    assert result.contract == expected
    assert len(result.receipt.input_identities) == (1 if rule == "@1" else 2)


def test_exchange_suffix_is_normalized_to_consumer_prefix(resolve):
    from joseph_dal.futures_universe import _consumer_symbol

    assert _consumer_symbol("IF2401.CFE") == "CFFEX.IF2401"
    rows = [row("CFFEX.IF2401", date(2024, 2, 1), 10, 5)]
    assert resolve("%1", rows).contract == "CFFEX.IF2401"


def test_filter_inclusive_and_expiry_strict(resolve):
    rows = [
        row("CFFEX.IF2401", date(2024, 1, 5), 99, 5),
        row("CFFEX.IF2402", date(2024, 1, 6), 5, 5),
    ]
    assert (
        resolve("%1", rows, min_volume=5, min_open_interest=5, min_days_before_expiry=2).contract
        == "CFFEX.IF2402"
    )


@pytest.mark.parametrize(
    "config",
    [
        {"unknown": 1},
        {"min_volume": "five"},
        {"min_open_interest": -1},
        {"min_days_before_expiry": 1.5},
        {"min_sessions_before_expiry": True},
        {"turnover": "guess"},
        {"target_days": 365},
        {"tolerance_days": 90},
        {"min_gap_days": 60},
    ],
)
def test_invalid_configuration_is_a_data_error(resolve, config):
    assert isinstance(
        resolve("%1", [row("CFFEX.IF2401", date(2024, 2, 1), 1, 1)], **config), DataError
    )


def test_catalog_completeness_cannot_be_asserted_by_caller():
    plugin = import_module("joseph_dal.futures_universe").FuturesUniverseFilter()
    result = plugin.resolve(
        T, PREVIOUS, {"catalog_complete": True, "cutoff": CUTOFF}, "CFFEX.IF%1", "instance", {}
    )
    assert isinstance(result, DataError)


def test_ties(resolve):
    rows = [
        row("CFFEX.IF2402", date(2024, 2, 1), 1, 1),
        row("CFFEX.IF2401", date(2024, 2, 1), 1, 1),
    ]
    assert resolve("*1", rows).contract == "CFFEX.IF2401"


def test_proven_empty_catalog(resolve):
    assert isinstance(resolve("%1", []), NormalNull)


@pytest.mark.parametrize("alteration", ["incomplete", "missing", "late", "conflict"])
def test_incomplete_evidence_is_fatal(resolve, alteration):
    a = row("CFFEX.IF2401", date(2024, 2, 1), 1, 1)
    inputs = {}
    rows = [a]
    if alteration == "incomplete":
        inputs["complete"] = False
    elif alteration == "missing":
        a["open_interest"] = None
    elif alteration == "late":
        a["known_at"] = datetime(2024, 1, 3, 9, tzinfo=UTC)
    else:
        rows.append(dict(a, open_interest=2))
    result = resolve("%1", rows, inputs=inputs)
    assert isinstance(result, DataError)
    assert result.day == T and result.instance == "instance" and result.selector == "CFFEX.IF%1"


def test_t_day_observation_never_changes_snapshot(resolve):
    a = row("CFFEX.IF2401", date(2024, 2, 1), 5, 1)
    b = row("CFFEX.IF2402", date(2024, 3, 1), 3, 1)
    future = dict(b, trading_date=T, open_interest=99)
    base = resolve("%1", [a, b])
    both = resolve("%1", [a, b, future])
    assert base.contract == both.contract == "CFFEX.IF2401"
    assert (
        base.receipt.rule == both.receipt.rule
        and base.receipt.selector == both.receipt.selector
        and base.receipt.filters == both.receipt.filters
    )


def test_expand_demands_catalog_for_explicit_previous_sessions():
    from joseph_dal.coverage import CoverageCell
    from joseph_dal.futures_universe import FuturesUniverseFilter

    demand = FuturesUniverseFilter().expand(["CFFEX.IF%1"], [PREVIOUS], {})
    assert demand.items == frozenset(
        {CoverageCell("future-contract-catalog", PREVIOUS, "CFFEX.IF")}
    )


@pytest.mark.parametrize(
    ("rule", "expected"),
    [
        ("%2", "CFFEX.IF2403"),
        ("@2", "CFFEX.IF2402"),
        ("$2", "CFFEX.IF2401"),
        ("*2", "CFFEX.IF2402"),
    ],
)
def test_ranked_selector_uses_stable_order(resolve, rule, expected):
    rows = [
        row("CFFEX.IF2401", date(2024, 2, 1), 1, 10),
        row("CFFEX.IF2402", date(2024, 3, 1), 10, 6),
        row("CFFEX.IF2403", date(2024, 4, 1), 3, 5, 3),
    ]
    result = resolve(rule, rows)
    assert isinstance(result, Resolved)
    assert result.contract == expected
    assert result.receipt.rule == rule


def test_nth_expansion_keeps_product_case_and_fixed_demand_separate():
    from joseph_dal.coverage import CoverageCell
    from joseph_dal.futures_universe import FuturesUniverseFilter
    from joseph_dal.universe_filter import require_filter

    plugin = FuturesUniverseFilter()
    assert require_filter({"futures": plugin}, "SHFE.rb@12") is plugin
    demand = plugin.expand(["SHFE.rb*1", "SHFE.rb*2", "SHFE.rb@12", "DCE.m2305"], [PREVIOUS], {})
    assert demand.items == frozenset({CoverageCell("future-contract-catalog", PREVIOUS, "SHFE.rb")})
    for selector in ("SHFE.rb*0", "SHFE.rb@01", "SHFE.rb%X", "SHFE.rb*1@2"):
        with pytest.raises(ValueError):
            require_filter({"futures": plugin}, selector)


@pytest.mark.parametrize("turnover", ["reported", "close_volume"])
def test_turnover_option_is_retired(resolve, turnover):
    result = resolve("$1", [row("CFFEX.IF2401", date(2024, 2, 1), 10, 1)], turnover=turnover)
    assert isinstance(result, DataError)
    assert "turnover" in result.cause and "removed" in result.cause


def test_tied_rank_two_is_deterministic(resolve):
    rows = [
        row("CFFEX.IF2402", date(2024, 2, 1), 1, 1),
        row("CFFEX.IF2401", date(2024, 2, 1), 1, 1),
    ]
    assert resolve("*2", rows).contract == "CFFEX.IF2402"


def test_missing_second_rank_is_not_first_rank(resolve):
    assert isinstance(resolve("*2", [row("CFFEX.IF2401", date(2024, 2, 1), 1, 1)]), NormalNull)


def test_target_maturity_uses_nearest_eligible_distant_month(resolve):
    rows = [
        row("CFFEX.IF2405", date(2024, 2, 1), 10, 1),
        row("CFFEX.IF2406", date(2024, 3, 1), 10, 1),
        row("CFFEX.IF2407", date(2025, 1, 2), 10, 0),
        row("CFFEX.IF2408", date(2025, 1, 10), 10, 1),
    ]
    result = resolve("@2", rows, target_days=365, tolerance_days=90, min_gap_days=60, min_volume=1)
    assert result.contract == "CFFEX.IF2408"
    assert ("target_days", "365") in result.receipt.filters


def test_missing_target_maturity_is_not_substituted(resolve):
    rows = [
        row("CFFEX.IF2405", date(2024, 2, 1), 10, 1),
        row("CFFEX.IF2406", date(2024, 3, 1), 10, 1),
    ]
    result = resolve("@2", rows, target_days=365, tolerance_days=90)
    assert isinstance(result, NormalNull)


def test_target_maturity_rejects_too_small_gap(resolve):
    rows = [
        row("CFFEX.IF2405", date(2025, 1, 1), 10, 1),
        row("CFFEX.IF2406", date(2025, 2, 1), 10, 1),
    ]
    result = resolve("@2", rows, target_days=365, tolerance_days=90, min_gap_days=60)
    assert isinstance(result, NormalNull)


def test_session_filter_can_prove_empty_when_calendar_covers_expiry(resolve):
    rows = [row("CFFEX.IF2401", date(2024, 1, 5), 10, 1)]
    calendar = [T, date(2024, 1, 5)]
    result = resolve("%1", rows, min_sessions_before_expiry=2, inputs={"calendar": calendar})
    assert isinstance(result, NormalNull)


def test_session_filter_excludes_boundary_but_not_later_expiry(resolve):
    rows = [
        row("CFFEX.IF2409", date(2024, 1, 8), 100, 1),
        row("CFFEX.IF2410", date(2024, 1, 9), 10, 1),
    ]
    calendar = [T, date(2024, 1, 5), date(2024, 1, 8), date(2024, 1, 9)]
    result = resolve("%1", rows, min_sessions_before_expiry=2, inputs={"calendar": calendar})
    assert result.contract == "CFFEX.IF2410"


@pytest.mark.parametrize("calendar", [None, [T], [T, T], [date(2024, 1, 5), T]])
def test_unproven_session_count_blocks_selection(resolve, calendar):
    rows = [row("CFFEX.IF2401", date(2024, 1, 8), 100, 1)]
    result = resolve("%1", rows, min_sessions_before_expiry=2, inputs={"calendar": calendar})
    assert isinstance(result, DataError)


@pytest.mark.parametrize("rule", ["%1", "%2", "@1", "@2"])
def test_distinct_aliases_cannot_fill_two_ranks(resolve, rule):
    rows = [
        row(code, date(2024, 2, 1), k, k)
        for k, code in enumerate(("IF2401.CFE", "CFFEX.IF2401"), 1)
    ]
    assert isinstance(resolve(rule, rows), DataError)


def test_selection_receipt_ir_preserves_rule(resolve):
    result = resolve("%1", [row("CFFEX.IF2401", date(2024, 2, 1), 10, 1)])
    assert isinstance(result, Resolved)
    assert result.receipt.rule == "%1"
    assert result.receipt.ir is not None


@pytest.mark.parametrize("selector", ["A@01", "A@-1", "A@1x", "@1", "A%1$2", "A\t%1"])
def test_malformed_selector_like_inputs(selector):
    from joseph_dal import is_selector, parse_selector

    assert not is_selector(selector)
    with pytest.raises(ValueError):
        parse_selector(selector)


def test_plugin_core_equivalence_for_eligibility_ties_and_far_leg(resolve):
    from joseph_dal._selection import select

    rows = [
        row("CFFEX.IF2404", date(2024, 1, 5), 100, 0),
        row("CFFEX.IF2402", date(2024, 1, 6), 10, 0),
        row("CFFEX.IF2401", date(2024, 1, 6), 10, 0),
        row("CFFEX.IF2403", date(2024, 2, 2), 1, 0),
    ]
    config = {"min_days_before_expiry": 2}
    result = resolve("%1", rows, **config)
    assert result.contract == select(rows, T, "%", 1, config)["symbol"] == "CFFEX.IF2401"
    assert result.receipt.rule == "%1" and result.receipt.ir is not None
    far_config = dict(config, target_days=30, tolerance_days=2, min_gap_days=1)
    near = select(rows, T, "@", 1, far_config)
    far = select(rows, T, "@", 1, far_config, near["maturity_date"])
    assert resolve("@2", rows, **far_config).contract == far["symbol"] == "CFFEX.IF2403"


def test_plugin_default_turnover_equals_close_volume(resolve):
    rows = [
        dict(row("CFFEX.IF2401", date(2024, 2, 1), 1, 1, 1), amount=50),
        dict(row("CFFEX.IF2402", date(2024, 3, 1), 1, 2, 1), amount=1, amount_basis="estimated"),
    ]
    result = resolve("$1", rows)
    assert result.contract == "CFFEX.IF2402"
    assert all(key != "turnover" for key, _ in result.receipt.filters)


def test_cross_path_previous_session_cutoff_and_missing_input(resolve):
    from dataclasses import replace
    from datetime import timedelta

    from joseph_dal._selection import select
    from joseph_dal.ranked_futures import (
        Contract,
        ContractBar,
        MarketDay,
        RankedFuturesError,
        _rank,
    )

    rows = [
        row("CFFEX.IF2401", date(2024, 2, 1), 10, 1),
        row("CFFEX.IF2402", date(2024, 3, 1), 5, 1),
    ]
    future = dict(rows[1], trading_date=T, open_interest=100)
    result = resolve("%1", [*rows, future])
    core = select(rows, T, "%", 1, {})
    roster = tuple(Contract(r["symbol"], r["listing_date"], r["maturity_date"]) for r in rows)
    bars = tuple(
        ContractBar(
            r["symbol"],
            PREVIOUS,
            1,
            1,
            1,
            1,
            1,
            1,
            CUTOFF - timedelta(days=1),
            "a" * 64,
            open_interest=r["open_interest"],
        )
        for r in rows
    )
    cutoff = CUTOFF - timedelta(days=1)
    market = MarketDay("CFFEX.IF", PREVIOUS, cutoff, roster, cutoff, "b" * 64, bars)
    assert result.contract == _rank(market, 1, 0).symbol == core["symbol"] == "CFFEX.IF2401"
    missing = [dict(rows[0]), {k: v for k, v in rows[1].items() if k != "open_interest"}]
    assert isinstance(resolve("%1", missing), DataError)
    with pytest.raises(KeyError):
        select(missing, T, "%", 1, {})
    with pytest.raises(RankedFuturesError, match="missing_bar"):
        _rank(replace(market, bars=bars[:1]), 1, 0)
