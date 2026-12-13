from datetime import UTC, date, datetime
from importlib import import_module

import pytest
from test_admitted_catalog import admitted
from test_observation_revision import Observations, observations_for_rows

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
    def call(rule, rows, **kwargs):
        plugin = import_module("joseph_dal_universe_futures").FuturesUniverseFilter()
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
        inputs = {"catalog": admitted(tmp_path, catalog, complete), "cutoff": CUTOFF}
        if current:
            inputs["observations"] = observations_for_rows(tmp_path, rows)
        if options.get("missing_catalog"):
            inputs.pop("catalog")
        return plugin.resolve(T, PREVIOUS, inputs, "CFFEX.IF" + rule, "instance", kwargs)

    return call


@pytest.mark.parametrize(("rule", "expected"), [("%1", "B"), ("@1", "A"), ("$1", "C"), ("*1", "C")])
def test_selectors(resolve, rule, expected):
    rows = [
        row("A", date(2024, 2, 1), 1, 10),
        row("B", date(2024, 3, 1), 10, 6),
        row("C", date(2024, 4, 1), 3, 5, 3),
    ]
    result = resolve(rule, rows)
    assert isinstance(result, Resolved)
    assert result.contract == expected
    assert len(result.receipt.input_identities) == (1 if rule == "@1" else 2)


def test_ifind_contract_symbol_is_normalized_for_consumer(resolve):
    rows = [row("IF2401.CFE", date(2024, 2, 1), 10, 5)]
    assert resolve("%1", rows).contract == "CFFEX.IF2401"


def test_filter_inclusive_and_expiry_strict(resolve):
    rows = [row("A", date(2024, 1, 5), 99, 5), row("B", date(2024, 1, 6), 5, 5)]
    assert (
        resolve("%1", rows, min_volume=5, min_open_interest=5, min_days_before_expiry=2).contract
        == "B"
    )


@pytest.mark.parametrize(
    "config",
    [
        {"unknown": 1},
        {"min_volume": "five"},
        {"min_open_interest": -1},
        {"min_days_before_expiry": 1.5},
    ],
)
def test_invalid_configuration_is_a_data_error(resolve, config):
    assert isinstance(resolve("%1", [row("A", date(2024, 2, 1), 1, 1)], **config), DataError)


def test_catalog_completeness_cannot_be_asserted_by_caller():
    plugin = import_module("joseph_dal_universe_futures").FuturesUniverseFilter()
    result = plugin.resolve(
        T, PREVIOUS, {"catalog_complete": True, "cutoff": CUTOFF}, "CFFEX.IF%1", "instance", {}
    )
    assert isinstance(result, DataError)


def test_ties(resolve):
    rows = [row("B", date(2024, 2, 1), 1, 1), row("A", date(2024, 2, 1), 1, 1)]
    assert resolve("*1", rows).contract == "A"


def test_proven_empty_catalog(resolve):
    assert isinstance(resolve("%1", []), NormalNull)


@pytest.mark.parametrize("alteration", ["incomplete", "missing", "late", "conflict"])
def test_incomplete_evidence_is_fatal(resolve, alteration):
    a = row("A", date(2024, 2, 1), 1, 1)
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
    a = row("A", date(2024, 2, 1), 5, 1)
    b = row("B", date(2024, 3, 1), 3, 1)
    future = dict(b, trading_date=T, open_interest=99)
    Observations.decoded_days.clear()
    assert resolve("%1", [a, b, future]).contract == "A"
    assert T in Observations.decoded_days


def test_expand_demands_catalog_for_explicit_previous_sessions():
    from joseph_dal_universe_futures import FuturesUniverseFilter

    from joseph_dal.coverage import CoverageCell

    demand = FuturesUniverseFilter().expand(["CFFEX.IF%1"], [PREVIOUS], {})
    assert demand.items == frozenset({CoverageCell("contract-catalog", PREVIOUS, "CFFEX.IF")})
