"""Regression checks for the single selection owner and physical price windows."""

from dataclasses import replace

import pytest
from test_resolution_window import PRODUCT, SYMBOLS, D, N, O, actual_resolve, binding_for, prices

from joseph_dal import ranked_futures as windows
from joseph_dal.futures_universe import FuturesUniverseFilter


def test_windows_cannot_choose_contracts():
    assert not hasattr(FuturesUniverseFilter, "ranked_window")
    for name in (
        "rank_turnover",
        "_rank",
        "continuous_window",
        "point_in_time_window",
        "far_leg",
        "_main_bridge",
    ):
        assert not hasattr(windows, name)


@pytest.fixture
def prepared_window(tmp_path, monkeypatch):
    results = {
        D: actual_resolve(tmp_path / "a", monkeypatch, O, D, (300, 100)),
        N: actual_resolve(tmp_path / "b", monkeypatch, D, N, (100, 300)),
    }

    def build(first, second, adjustment="ratio"):
        markets = {D: first, N: second}
        mappings = {
            day: windows.ContractMapping(dict.fromkeys(SYMBOLS, PRODUCT), m.cutoff, "b" * 64)
            for day, m in markets.items()
        }
        return windows._window_from_resolutions(
            [O, D, N],
            results,
            markets,
            mappings,
            selector=PRODUCT + "%1",
            instance="i",
            filters=(),
            cutoffs={d: r.receipt.cutoff for d, r in results.items()},
            binding=binding_for(tmp_path, results, markets, mappings),
            adjustment=adjustment,
        )

    return build


def test_raw_and_adjusted_price_the_same_physical_legs(prepared_window):
    first, second = prices(D, (100, 105)), prices(N, (102, 107))
    raw = prepared_window(first, second, "raw")
    adjusted = prepared_window(first, second)
    assert raw.decisions == adjusted.decisions
    assert tuple(d.symbol for d in raw.decisions) == SYMBOLS
    assert raw.rolls == () and raw.roll_basis is None
    assert raw.values[0] == (100, 100, 100, 100, 10, 1000)
    assert adjusted.values[0] == (105, 105, 105, 105, 10, 1000)
    assert adjusted.values[1] == raw.values[1]
    assert adjusted.rolls[0].overlap_day == D
    with pytest.raises(ValueError, match="unsupported price adjustment"):
        prepared_window(first, second, "unknown")


@pytest.mark.parametrize(
    "change,reason",
    [
        ({"close": 0}, "invalid_close"),
        ({"volume": 0}, "untraded_overlap"),
        ({"availability": {"close": None}}, "unverified"),
    ],
)
def test_bad_prior_overlap_cannot_use_switch_day_price(prepared_window, change, reason):
    first = prices(D, (100, 105))
    bad = replace(first, bars=(first.bars[0], replace(first.bars[1], **change)))
    second = prices(N, (102, 107))
    with pytest.raises(windows.RankedFuturesError, match=reason):
        prepared_window(bad, second)
    assert prepared_window(bad, second, "raw").values[1][3] == 107


def test_conflicting_listing_blocks_both_price_modes(prepared_window):
    first, second = prices(D, (100, 105)), prices(N, (102, 107))
    second = replace(
        second, roster=(replace(second.roster[0], expiry=second.roster[1].expiry), second.roster[1])
    )
    for mode in ("ratio", "raw"):
        with pytest.raises(windows.RankedFuturesError, match="conflicting_listing"):
            prepared_window(first, second, mode)
