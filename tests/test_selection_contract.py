from datetime import date, timedelta

import pytest

from joseph_dal import parse_selector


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


def test_open_interest_core_excludes_boundary_and_breaks_ties():
    from joseph_dal._selection import select

    day = date(2024, 1, 5)
    rows = [
        {"symbol": symbol, "maturity_date": day + timedelta(days=days), "open_interest": 10}
        for symbol, days in (("X", 10), ("B", 11), ("A", 11))
    ]
    assert select(rows, day, "%", 1, {"min_days_before_expiry": 10})["symbol"] == "A"
