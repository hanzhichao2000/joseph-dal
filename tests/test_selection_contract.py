from datetime import UTC, date, datetime, timedelta

import pytest

from joseph_dal import parse_selector
from joseph_dal.ranked_futures import Contract, ContractBar, MarketDay, _rank


@pytest.mark.parametrize(
    ("selector", "expected"),
    [
        ("EX.A%12", ("EX.A", "%", 12)),
        ("A@1", ("A", "@", 1)),
        ("A$2", ("A", "$", 2)),
        ("A*3", ("A", "*", 3)),
    ],
)
def test_selector_grammar(selector, expected):
    assert parse_selector(selector) == expected


@pytest.mark.parametrize("selector", ["A", "A@0", "A %1", "A@B%1", "A%1 "])
def test_invalid_selector(selector):
    with pytest.raises(ValueError):
        parse_selector(selector)


def test_open_interest_excludes_boundary_and_breaks_tie_by_maturity():
    day = date(2024, 1, 5)
    cutoff = datetime(2024, 1, 5, 18, tzinfo=UTC)
    contracts = tuple(
        Contract(s, day, day + timedelta(days=n)) for s, n in (("A", 10), ("Z", 11), ("B", 12))
    )
    bars = tuple(
        ContractBar(
            c.symbol,
            day,
            1,
            1,
            1,
            1,
            1,
            1,
            cutoff,
            "a" * 64,
            open_interest=10,
        )
        for c in contracts
    )
    market = MarketDay("P", day, cutoff, contracts, cutoff, "b" * 64, bars)
    decision = _rank(market, 1, 10)
    assert decision.symbol == "Z"
    assert decision.rule == "open_interest_min_days_10_symbol_v1"
    assert decision.ir is not None


@pytest.mark.parametrize("turnover", ["reported", "close_volume"])
def test_retired_turnover_option_rejected(turnover):
    from pydantic import ValidationError

    from joseph_dal import UniverseSymbolsConfig
    from joseph_dal._selection import select
    from joseph_dal.futures_universe import FuturesUniverseFilter

    config = {"turnover": turnover}
    with pytest.raises(ValueError, match="turnover.*removed"):
        select([], date(2024, 1, 5), "$", 1, config)
    with pytest.raises(ValueError, match="turnover.*removed"):
        FuturesUniverseFilter().expand(["CFFEX.IF$1"], [date(2024, 1, 5)], config)
    with pytest.raises(ValidationError, match="turnover.*removed"):
        UniverseSymbolsConfig.model_validate(
            {"symbols": [{"symbol": "CFFEX.IF$1"}], "filters": {"futures": config}}
        )


def test_legacy_universe_resolver_is_not_importable():
    from importlib.util import find_spec

    import joseph_dal

    assert find_spec(f"{joseph_dal.__name__}.universe") is None


def test_rank_missing_precedes_invalid_turnover():
    from joseph_dal.ranked_futures import RankedFuturesError, rank_turnover

    day = date(2024, 1, 5)
    cutoff = datetime(2024, 1, 5, 18, tzinfo=UTC)
    contract = Contract("A", day, day + timedelta(days=10))
    bar = ContractBar("A", day, 1, 1, 1, 1e308, 1e308, 1, cutoff, "a" * 64)
    market = MarketDay("P", day, cutoff, (contract,), cutoff, "b" * 64, (bar,))
    with pytest.raises(RankedFuturesError, match="missing_rank"):
        rank_turnover(market, 2)
    with pytest.raises(RankedFuturesError, match="invalid_field"):
        rank_turnover(market, 1)


def test_rank_turnover_uses_close_times_volume():
    from joseph_dal.ranked_futures import rank_turnover

    day = date(2024, 1, 5)
    cutoff = datetime(2024, 1, 5, 18, tzinfo=UTC)
    contracts = tuple(Contract(s, day, day + timedelta(days=10)) for s in ("A", "B"))
    bars = (
        ContractBar("A", day, 1, 1, 1, 1, 1, 100, cutoff, "a" * 64),
        ContractBar("B", day, 2, 2, 2, 2, 1, 1, cutoff, "b" * 64),
    )
    decision = rank_turnover(MarketDay("P", day, cutoff, contracts, cutoff, "c" * 64, bars), 1)
    assert decision.symbol == "B"
    assert decision.rule == "turnover_close_volume_v1"


@pytest.mark.parametrize(
    "symbol", ["CFFEX.IF%1%1", "CFFEX.IF%", "CFFEX.IF@", "CFFEX.IF$", "CFFEX.IF*"]
)
def test_declaration_rejects_malformed_selectors_before_duplicates(symbol):
    from pydantic import ValidationError

    from joseph_dal import UniverseSymbolsConfig

    with pytest.raises(ValidationError) as exc:
        UniverseSymbolsConfig.model_validate({"symbols": [{"symbol": symbol}, {"symbol": symbol}]})
    assert str(exc.value.errors()[0]["ctx"]["error"]) == f"invalid selector: {symbol}"


@pytest.mark.parametrize(
    "symbol", ["CFFEX.IF2401", "CFFEX.IF%1", "CFFEX.IF@1", "CFFEX.IF$2", "CFFEX.IF*3"]
)
def test_declaration_accepts_fixed_contracts_and_valid_selectors(symbol):
    from joseph_dal import UniverseSymbolsConfig

    config = UniverseSymbolsConfig.model_validate({"symbols": [{"symbol": symbol}]})
    assert config.symbols[0].symbol == symbol


def test_declaration_metadata_and_validation():
    from pydantic import ValidationError

    from joseph_dal import UniverseSymbolsConfig

    config = UniverseSymbolsConfig.model_validate(
        {"symbols": [{"symbol": "SHFE.rb@1", "index": "benchmark", "role": "auxiliary"}]}
    )
    assert (config.symbols[0].index, config.symbols[0].role) == ("benchmark", "auxiliary")
    for data in (
        {"symbols": []},
        {"symbols": [{"symbol": "SHFE.rb@1"}, {"symbol": "SHFE.rb@1"}]},
        {"symbols": [{"symbol": "SHFE.rb@1"}, {"symbol": "SHFE.rb@2"}]},
        {"symbols": [{"symbol": "SHFE.rb@1"}], "filters": {"spot": {"x": 1}}},
        {"symbols": [{"symbol": "SHFE.rb@1"}], "filters": {"external": {}}},
        {"symbols": [{"symbol": "SHFE.rb@1"}], "plugins": ["external", "external"]},
        {"symbols": [{"symbol": "SHFE.rb@1"}], "filters": {"futures": {"min_volume": -1}}},
        {
            "symbols": [{"symbol": "SHFE.rb@1"}],
            "filters": {"futures": {"min_sessions_before_expiry": 1.5}},
        },
    ):
        with pytest.raises(ValidationError):
            UniverseSymbolsConfig.model_validate(data)
    assert UniverseSymbolsConfig.model_validate(
        {
            "symbols": [{"symbol": "SHFE.rb@1"}, {"symbol": "SHFE.rb@2"}],
            "allow_duplicate_products": True,
            "plugins": ["external"],
            "filters": {"external": {}},
        }
    )


@pytest.mark.parametrize(
    ("data", "message"),
    [
        (
            {"symbols": [{"symbol": "UNKNOWN.x"}]},
            "symbol requires a known exchange, a nonblank suffix and no whitespace",
        ),
        (
            {"symbols": [{"symbol": "SHFE.rb@1"}, {"symbol": "SHFE.rb@2"}]},
            "duplicate futures product SHFE.rb in universe.symbols: SHFE.rb@1 and SHFE.rb@2",
        ),
        (
            {"symbols": [{"symbol": "SHFE.rb@1"}, {"symbol": "SHFE.rb@1"}]},
            "duplicate Universe symbol",
        ),
        (
            {"symbols": [{"symbol": "SHFE.rb@1"}], "plugins": ["x", "x"]},
            "duplicate Universe plugin activation",
        ),
        (
            {"symbols": [{"symbol": "SHFE.rb@1"}], "filters": {"x": {}}},
            "filters require an activated Universe plugin",
        ),
        (
            {"symbols": [{"symbol": "SHFE.rb@1"}], "filters": {"spot": {"x": 1}}},
            "filters.spot is not implemented",
        ),
        (
            {
                "symbols": [{"symbol": "SHFE.rb@1"}],
                "filters": {"futures": {"min_sessions_before_expiry": 1.5}},
            },
            "min_sessions_before_expiry must be a non-negative integer",
        ),
        (
            {
                "symbols": [{"symbol": "SHFE.rb@1"}],
                "filters": {"futures": {"min_sessions_before_expiry": -1}},
            },
            "min_sessions_before_expiry must be a non-negative number",
        ),
        *[
            (
                {"symbols": [{"symbol": "SHFE.rb@1"}], "filters": {"futures": {key: -1}}},
                f"{key} must be a non-negative number",
            )
            for key in ("min_volume", "min_open_interest", "min_days_before_expiry")
        ],
    ],
)
def test_declaration_validation_messages_match_consumer(data, message):
    from pydantic import ValidationError

    from joseph_dal import UniverseSymbolsConfig

    with pytest.raises(ValidationError) as exc:
        UniverseSymbolsConfig.model_validate(data)
    assert str(exc.value.errors()[0]["ctx"]["error"]) == message


def test_ranked_open_interest_matches_core_at_expiry_boundary_and_ties():
    from joseph_dal._selection import select

    day = date(2024, 1, 5)
    cutoff = datetime(2024, 1, 5, 18, tzinfo=UTC)
    contracts = tuple(
        Contract(s, day, day + timedelta(days=n)) for s, n in (("X", 10), ("B", 11), ("A", 11))
    )
    bars = tuple(
        ContractBar(c.symbol, day, 1, 1, 1, 1, 1, 1, cutoff, "a" * 64, open_interest=10)
        for c in contracts
    )
    market = MarketDay("P", day, cutoff, contracts, cutoff, "b" * 64, bars)
    rows = [
        {"symbol": c.symbol, "maturity_date": c.expiry, "open_interest": b.open_interest}
        for c, b in zip(contracts, bars, strict=True)
    ]
    winner = select(rows, day, "%", 1, {"min_days_before_expiry": 10})
    assert _rank(market, 1, 10).symbol == winner["symbol"] == "A"
