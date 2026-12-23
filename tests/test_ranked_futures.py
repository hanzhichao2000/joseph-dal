"""Synthetic checks for turnover ranking and window operations."""

import json
from dataclasses import asdict, replace
from datetime import UTC, date, datetime, time, timedelta, timezone

import pytest

from joseph_dal import ranked_futures
from joseph_dal.ranked_futures import (
    Contract,
    ContractBar,
    MarketDay,
    RankedFuturesError,
    continuous_window,
    rank_turnover,
    validate_listings,
)

FRI, MON, TUE = date(2024, 1, 5), date(2024, 1, 8), date(2024, 1, 9)
NEAR = Contract("A1", date(2023, 12, 1), date(2024, 1, 31))
FAR = Contract("A2", NEAR.listed, date(2024, 2, 29))
THIRD = Contract("A3", NEAR.listed, date(2024, 3, 31))


def market(day=FRI, amounts=(300, 200), closes=(100, 150), roster=(NEAR, FAR)):
    cutoff = datetime.combine(day, time(18), timezone(timedelta(hours=2)))
    bars = tuple(
        ContractBar(
            contract.symbol,
            day,
            close - 1,
            close + 1,
            close - 2,
            close,
            amount / close,
            amount,
            cutoff.astimezone(UTC),
            str(i) * 64,
        )
        for i, (contract, amount, close) in enumerate(zip(roster, amounts, closes, strict=True))
    )
    return MarketDay("A", day, cutoff, roster, cutoff, "a" * 64, bars)


def edit_bar(data, index, **changes):
    bars = list(data.bars)
    bars[index] = replace(bars[index], **changes)
    return replace(data, bars=tuple(bars))


def test_close_times_volume_drives_ranking_and_evidence():
    data = market()
    first = rank_turnover(data, 1)
    assert first.symbol == "A1" and first.bar == data.bars[0]
    assert first.product == "A" and first.day == FRI and first.cutoff == data.cutoff
    assert first.rank == 1 and first.rule == "turnover_close_volume_v1"
    assert first.expiry == NEAR.expiry and first.roster_digest == data.roster_digest
    assert first.roster_known_at == data.roster_known_at
    assert first.evidence == data.bars
    swapped = market(amounts=(200, 300))
    assert rank_turnover(swapped, 1).symbol == "A2"
    assert rank_turnover(swapped, 2).symbol == "A1"


def test_tie_is_local_to_the_requested_rank():
    data = market(amounts=(300, 200, 200), closes=(100, 150, 110), roster=(NEAR, FAR, THIRD))
    assert rank_turnover(data, 1).symbol == "A1"
    with pytest.raises(RankedFuturesError, match="tied_rank"):
        rank_turnover(data, 2)
    for rank in (1, 2):
        with pytest.raises(RankedFuturesError, match="tied_rank"):
            rank_turnover(market(amounts=(200, 200)), rank)


@pytest.mark.parametrize("rank", [0, 3, 1.0, True])
def test_invalid_rank(rank):
    with pytest.raises(RankedFuturesError, match="invalid_rank"):
        rank_turnover(market(), rank)


@pytest.mark.parametrize(
    "transform,reason",
    [
        (lambda m: replace(m, bars=m.bars[:1]), "missing_bar"),
        (lambda m: replace(m, bars=m.bars * 2), "duplicate_bar"),
        (lambda m: replace(m, roster=m.roster * 2), "duplicate_contract"),
        (lambda m: replace(m, roster=m.roster[:1]), "unexpected_bar"),
        (lambda m: replace(m, roster=(NEAR, replace(FAR, listed=MON))), "invalid_listing"),
        (lambda m: replace(m, roster=(NEAR, replace(FAR, expiry=None))), "invalid_listing"),
        (lambda m: replace(m, roster=(NEAR, replace(FAR, expiry=FAR.listed))), "invalid_listing"),
        (lambda m: replace(m, roster_digest="missing"), "invalid_digest"),
        (lambda m: replace(m, cutoff=m.cutoff.replace(tzinfo=None)), "invalid_cutoff"),
        (lambda m: replace(m, cutoff=m.cutoff + timedelta(days=1)), "invalid_cutoff"),
        (lambda m: replace(m, roster_known_at=None), "unverified"),
        (lambda m: replace(m, roster_known_at=m.cutoff + timedelta(seconds=1)), "late"),
        (lambda m: edit_bar(m, 1, known_at=m.cutoff.replace(tzinfo=None)), "unverified"),
        (lambda m: edit_bar(m, 1, known_at=None), "unverified"),
        (lambda m: edit_bar(m, 1, known_at=m.cutoff + timedelta(microseconds=1)), "late"),
        (lambda m: edit_bar(m, 1, source_digest="x" * 64), "invalid_digest"),
        (lambda m: edit_bar(m, 1, day=MON), "wrong_day"),
        (lambda m: edit_bar(m, 1, amount=None), "missing_field"),
        (lambda m: edit_bar(m, 1, amount=float("inf")), "invalid_field"),
        (lambda m: edit_bar(m, 1, amount=-1), "invalid_field"),
        (lambda m: edit_bar(m, 0, low=float("nan")), "invalid_field"),
        (lambda m: edit_bar(m, 0, volume=False), "invalid_field"),
    ],
)
def test_ambiguous_input_fails_with_dated_reason(transform, reason):
    with pytest.raises(RankedFuturesError) as exc:
        rank_turnover(transform(market()), 1)
    assert exc.value.day == FRI and exc.value.reason == reason
    assert FRI.isoformat() in str(exc.value)


def test_missing_second_contract_is_not_an_alias_for_the_first():
    data = market(amounts=(300,), closes=(100,), roster=(NEAR,))
    with pytest.raises(RankedFuturesError, match="missing_rank"):
        rank_turnover(data, 2)


def test_switches_compose_only_inside_window_keep_raw_activity_and_independent_ranks():
    days = {
        FRI: market(),
        MON: market(MON, (301, 400), (110, 220)),
        TUE: market(TUE, (302, 200), (120, 240)),
    }
    before = continuous_window((FRI, MON), days, 1)
    assert before.values == ((198, 202, 196, 200, 3, 300), (219, 221, 218, 220, 400 / 220, 400))
    assert [decision.symbol for decision in before.decisions] == ["A1", "A2"]
    (roll,) = before.rolls
    assert roll.day == roll.overlap_day == MON and not roll.expiry_overlap
    assert roll.ratio == 2
    assert roll.old_bar == days[MON].bars[0] and roll.new_bar == days[MON].bars[1]
    second = continuous_window((FRI, MON), days, 2)
    assert second.values[0] == (74.5, 75.5, 74, 75, 200 / 150, 200)
    assert second.rolls[0].ratio == 0.5
    later = continuous_window((FRI, MON, TUE), days, 1)
    assert later.values[0] == (99, 101, 98, 100, 3, 300)
    assert later.values[1] == (109.5, 110.5, 109, 110, 400 / 220, 400)
    assert [r.ratio for r in later.rolls] == [2, 0.5]
    days[TUE] = edit_bar(days[TUE], 0, amount=None)
    assert continuous_window((FRI, MON), days, 1) == before


def test_previous_close_roll_is_explicit_and_preserves_raw_activity():
    days = {
        FRI: market(closes=(100, 105)),
        MON: market(MON, amounts=(80, 300), closes=(90, 107)),
    }
    previous = continuous_window((FRI, MON), days, 1, roll_basis="previous_close")
    current = continuous_window((FRI, MON), days, 1)
    assert previous.roll_basis == "previous_close"
    assert current.roll_basis == "switch_close"
    assert previous.decisions == current.decisions
    assert previous.rolls[0].overlap_day == FRI
    assert not previous.rolls[0].expiry_overlap
    assert previous.rolls[0].ratio == 105 / 100
    assert current.rolls[0].ratio == 107 / 90
    assert previous.values[1][3] / previous.values[0][3] - 1 == pytest.approx(107 / 105 - 1)
    assert previous.values[0][4:] == (3, 300)
    assert previous.values[1] == (106, 108, 105, 107, 300 / 107, 300)


def test_previous_close_roll_does_not_substitute_current_close_or_bridge():
    days = {
        FRI: market(amounts=(300,), closes=(100,), roster=(NEAR,)),
        MON: market(MON, amounts=(80, 300), roster=(NEAR, replace(FAR, listed=MON))),
    }
    with pytest.raises(RankedFuturesError, match="missing_overlap"):
        continuous_window((FRI, MON), days, 1, roll_basis="previous_close")
    with pytest.raises(ValueError, match="roll_basis"):
        continuous_window((FRI, MON), days, 1, roll_basis="unknown")
    for option in ("allow_main_bridge", "allow_expiry_overlap"):
        with pytest.raises(ValueError, match="previous_close"):
            continuous_window((FRI, MON), days, 1, roll_basis="previous_close", **{option: True})
    days = expiry_days()
    assert continuous_window((FRI, MON), days, 1, roll_basis="previous_close").rolls[0].ratio == 1.5
    days[FRI] = edit_bar(days[FRI], 1, volume=0)
    with pytest.raises(RankedFuturesError, match="untraded_overlap"):
        continuous_window((FRI, MON), days, 1, roll_basis="previous_close")


def expiry_days():
    return {
        FRI: market(roster=(replace(NEAR, expiry=FRI), FAR)),
        MON: market(MON, amounts=(400,), closes=(160,), roster=(FAR,)),
    }


def test_expiry_fallback_requires_opt_in_and_uses_immediate_session_only():
    days = expiry_days()
    with pytest.raises(RankedFuturesError, match="missing_overlap"):
        continuous_window((FRI, MON), days, 1)
    result = continuous_window((FRI, MON), days, 1, allow_expiry_overlap=True)
    (roll,) = result.rolls
    assert roll.day == MON and roll.overlap_day == FRI and roll.expiry_overlap
    assert roll.ratio == 1.5 and result.values[0][3:] == (150, 3, 300)
    assert result.decisions[0].expiry == FRI
    assert roll.old_bar == days[FRI].bars[0] and roll.new_bar == days[FRI].bars[1]


def test_expiry_fallback_never_covers_a_missing_live_quote_or_unproven_expiry():
    days = expiry_days()
    days[FRI] = market()
    with pytest.raises(RankedFuturesError, match="missing_overlap"):
        continuous_window((FRI, MON), days, 1, allow_expiry_overlap=True)
    days[MON] = edit_bar(market(MON, (100, 200)), 0, close=0)
    with pytest.raises(RankedFuturesError, match="invalid_close"):
        continuous_window((FRI, MON), days, 1, allow_expiry_overlap=True)


@pytest.mark.parametrize("index", [0, 1])
@pytest.mark.parametrize("field", ["volume", "close"])
def test_previous_overlap_requires_two_traded_positive_closes(index, field):
    days = expiry_days()
    days[FRI] = edit_bar(days[FRI], index, **{field: 0})
    prior = rank_turnover(expiry_days()[FRI], 1)
    current = rank_turnover(days[MON], 1)
    prior = replace(prior, evidence=days[FRI].bars)
    with pytest.raises(RankedFuturesError, match="invalid_close|untraded_overlap"):
        ranked_futures._roll(prior, current, True, False, "switch_close")


def test_newly_listed_successor_lacks_previous_overlap():
    days = expiry_days()
    days[MON] = market(MON, (400,), (160,), (replace(THIRD, listed=MON),))
    with pytest.raises(RankedFuturesError, match="missing_overlap"):
        continuous_window((FRI, MON), days, 1, allow_expiry_overlap=True)


@pytest.mark.parametrize(
    "sessions,days,reason",
    [
        ((FRI, MON, TUE), {FRI: market(), TUE: market(TUE)}, "missing_session"),
        ((FRI, FRI), {FRI: market()}, "broken_sessions"),
        ((MON, FRI), {FRI: market(), MON: market(MON)}, "broken_sessions"),
        ((MON,), {MON: market()}, "wrong_day"),
        ((FRI, MON), {FRI: market(), MON: replace(market(MON), product="B")}, "mixed_products"),
    ],
)
def test_invalid_calendar_or_market(sessions, days, reason):
    with pytest.raises(RankedFuturesError, match=reason):
        continuous_window(sessions, days, 1, allow_expiry_overlap=True)


def test_empty_calendar():
    with pytest.raises(ValueError, match="empty"):
        continuous_window((), {}, 1)


def test_nonfinite_adjustments_are_rejected():
    days = {FRI: market(), MON: market(MON, (1e-308, 1), (1e-308, 1e308))}
    with pytest.raises(RankedFuturesError, match="invalid_ratio"):
        continuous_window((FRI, MON), days, 1)
    days[MON] = market(MON, (1, 200), (1, 1e308))
    with pytest.raises(RankedFuturesError, match="invalid_adjustment"):
        continuous_window((FRI, MON), days, 1)


def test_skipping_a_market_session_cannot_create_an_expiry_overlap():
    days = expiry_days()
    days[TUE] = market(TUE, (400,), (160,), (FAR,))
    with pytest.raises(RankedFuturesError, match="broken_sessions") as exc:
        continuous_window((FRI, TUE), days, 1, allow_expiry_overlap=True)
    assert exc.value.day == MON


def test_conflicting_expiry_cannot_enable_previous_session_overlap():
    days = expiry_days()
    days[MON] = market(MON, amounts=(100, 200))
    with pytest.raises(RankedFuturesError, match="conflicting_listing"):
        continuous_window((FRI, MON), days, 1, allow_expiry_overlap=True)


def test_known_active_candidate_cannot_disappear_from_next_roster():
    days = {FRI: market(), MON: market(MON, (300,), (110,), (NEAR,))}
    with pytest.raises(RankedFuturesError, match="incomplete_roster") as exc:
        continuous_window((FRI, MON), days, 1)
    assert exc.value.day == MON and exc.value.symbol == "A2"


def test_expiry_overlap_needs_explicit_permission():
    with pytest.raises(RankedFuturesError, match="missing_overlap"):
        continuous_window((FRI, MON), expiry_days(), 1, allow_expiry_overlap="no")


@pytest.mark.parametrize("missing_day", [FRI, MON])
def test_validate_listings_reports_which_roster_omitted_a_live_contract(missing_day):
    days = {FRI: market(), MON: market(MON)}
    days[missing_day] = market(missing_day, (300,), (110,), (NEAR,))
    with pytest.raises(RankedFuturesError, match="incomplete_roster") as exc:
        validate_listings(rank_turnover(days[FRI], 1), rank_turnover(days[MON], 1))
    assert exc.value.day == missing_day and exc.value.symbol == FAR.symbol


def test_validate_listings_rejects_conflicting_expiry_even_without_a_switch():
    prior = rank_turnover(market(), 1)
    current = rank_turnover(market(MON, roster=(NEAR, replace(FAR, expiry=TUE))), 1)
    with pytest.raises(RankedFuturesError, match="conflicting_listing") as exc:
        validate_listings(prior, current)
    assert exc.value.day == MON and exc.value.symbol == FAR.symbol


def test_validate_listings_needs_no_adjustment_or_overlap_price():
    days = expiry_days()
    days[MON] = market(MON, (400, 200), (160, 150), (replace(THIRD, listed=MON), FAR))
    assert validate_listings(rank_turnover(days[FRI], 1), rank_turnover(days[MON], 1)) is None
    with pytest.raises(RankedFuturesError, match="missing_overlap"):
        continuous_window((FRI, MON), days, 1, allow_expiry_overlap=True)


def test_validate_listings_requires_ordered_sessions_of_one_product():
    prior = rank_turnover(market(), 1)
    current = rank_turnover(market(MON), 1)
    with pytest.raises(RankedFuturesError, match="mixed_products"):
        validate_listings(prior, replace(current, product="B"))
    with pytest.raises(RankedFuturesError, match="broken_sessions"):
        validate_listings(current, prior)


def bridge_days():
    return {
        FRI: market(FRI, (200, 400), (100, 125), (replace(NEAR, expiry=FRI), FAR)),
        MON: market(MON, (500, 300), (150, 180), (FAR, replace(THIRD, listed=MON))),
    }


def bridged(days):
    return continuous_window((FRI, MON), days, 2, allow_expiry_overlap=True, allow_main_bridge=True)


def test_second_rank_can_bridge_exact_expiry_and_listing_via_unchanged_first():
    days = bridge_days()
    result = bridged(days)
    (roll,) = result.rolls
    assert roll.day == MON and roll.overlap_day is None
    assert roll.main_bridge and not roll.expiry_overlap
    assert roll.main_previous == days[FRI].bars[1]
    assert roll.main_current == days[MON].bars[0]
    assert roll.old_bar == days[FRI].bars[0] and roll.new_bar == days[MON].bars[1]
    assert roll.ratio == (180 / 150) * (125 / 100)
    assert result.values == ((148.5, 151.5, 147, 150, 2, 200), (179, 181, 178, 180, 300 / 180, 300))
    days[TUE] = market(TUE)
    assert bridged(days) == result


@pytest.mark.parametrize(
    "options",
    [
        {},
        {"allow_expiry_overlap": True},
        {"allow_main_bridge": True},
        {"allow_expiry_overlap": True, "allow_main_bridge": "yes"},
    ],
)
def test_bridge_requires_both_explicit_permissions(options):
    with pytest.raises(RankedFuturesError, match="missing_overlap"):
        continuous_window((FRI, MON), bridge_days(), 2, **options)


def test_bridge_never_applies_to_rank_one():
    days = bridge_days()
    days[FRI] = edit_bar(days[FRI], 0, volume=6)
    days[MON] = edit_bar(days[MON], 1, volume=700 / 180)
    with pytest.raises(RankedFuturesError, match="missing_overlap"):
        continuous_window((FRI, MON), days, 1, allow_expiry_overlap=True, allow_main_bridge=True)


def test_bridge_rejects_a_different_first_contract():
    days = bridge_days()
    fourth = replace(FAR, symbol="A4")
    days[FRI] = market(FRI, (200, 400, 100), (100, 125, 120), (*days[FRI].roster, fourth))
    days[MON] = market(MON, (100, 300, 500), (150, 180, 200), (*days[MON].roster, fourth))
    with pytest.raises(RankedFuturesError, match="missing_overlap"):
        bridged(days)


@pytest.mark.parametrize("side", ["expiry", "listing"])
def test_bridge_requires_exact_session_dates(side):
    days = bridge_days()
    if side == "expiry":
        days[FRI] = replace(days[FRI], roster=(replace(NEAR, expiry=FRI + timedelta(days=1)), FAR))
    else:
        days[MON] = replace(days[MON], roster=(FAR, replace(THIRD, listed=MON - timedelta(days=1))))
    with pytest.raises(RankedFuturesError, match="missing_overlap"):
        bridged(days)


@pytest.mark.parametrize("day,index", [(FRI, 0), (FRI, 1), (MON, 0), (MON, 1)])
@pytest.mark.parametrize(
    "field,reason", [("close", "invalid_close"), ("volume", "untraded_overlap")]
)
def test_bridge_requires_four_positive_traded_closes(day, index, field, reason):
    days = bridge_days()
    days[day] = edit_bar(days[day], index, **{field: 0})
    bar = days[day].bars[index]
    with pytest.raises(RankedFuturesError, match=reason) as exc:
        ranked_futures._check_close(bar, traded=True, cutoff=days[day].cutoff)
    assert exc.value.day == day and exc.value.symbol == bar.symbol
    if (day, index) in ((FRI, 0), (MON, 1)):
        with pytest.raises(RankedFuturesError, match=reason):
            bridged(days)


def test_bridge_cannot_replace_prior_overlap_or_a_missing_live_quote():
    days = bridge_days()
    days[MON] = replace(days[MON], roster=(FAR, THIRD))
    days[FRI] = market(FRI, (200, 400, 100), (100, 125, 130), (*days[FRI].roster, THIRD))
    (roll,) = bridged(days).rolls
    assert roll.expiry_overlap and roll.overlap_day == FRI and roll.ratio == 1.3
    assert not roll.main_bridge and roll.main_previous is roll.main_current is None
    days[FRI] = edit_bar(days[FRI], 2, volume=0)
    with pytest.raises(RankedFuturesError, match="untraded_overlap"):
        bridged(days)
    days[FRI] = market(FRI, (200, 400), (100, 125))
    with pytest.raises(RankedFuturesError, match="missing_overlap"):
        bridged(days)


def test_serialized_bridge_evidence_reproduces_adjustment():
    (roll,) = bridged(bridge_days()).rolls
    record = json.loads(json.dumps(asdict(roll), default=lambda clock: clock.isoformat()))
    assert record["main_bridge"] and record["overlap_day"] is None
    old, prior, today, new = (
        record[name] for name in ("old_bar", "main_previous", "main_current", "new_bar")
    )
    assert prior["symbol"] == today["symbol"] == "A2"
    assert old["day"] == prior["day"] == FRI.isoformat()
    assert today["day"] == new["day"] == record["day"] == MON.isoformat()
    for bar in (old, prior, today, new):
        assert len(bar["source_digest"]) == 64
        assert datetime.fromisoformat(bar["known_at"]).tzinfo is not None
    assert record["ratio"] == (new["close"] / today["close"]) * (prior["close"] / old["close"])


@pytest.mark.parametrize("day,index", [(FRI, 1), (MON, 0)])
def test_bridge_rejects_late_first_rank_quotes(day, index):
    days = bridge_days()
    days[day] = edit_bar(days[day], index, known_at=days[day].cutoff + timedelta(seconds=1))
    with pytest.raises(RankedFuturesError, match="late") as exc:
        bridged(days)
    assert exc.value.day == day and exc.value.symbol == FAR.symbol


def test_bridge_rejects_ambiguous_main_or_inconsistent_listing():
    days = bridge_days()
    days[FRI] = edit_bar(days[FRI], 1, volume=200 / 125)
    with pytest.raises(RankedFuturesError, match="tied_rank"):
        bridged(days)
    days = bridge_days()
    days[MON] = replace(days[MON], roster=(replace(FAR, expiry=TUE), days[MON].roster[1]))
    with pytest.raises(RankedFuturesError, match="conflicting_listing"):
        bridged(days)


def test_bridge_rejects_nonfinite_ratio():
    days = bridge_days()
    days[FRI] = edit_bar(days[FRI], 0, close=1e-308)
    with pytest.raises(RankedFuturesError, match="invalid_ratio"):
        bridged(days)


def test_point_in_time_window_keeps_signal_and_physical_price_separate():
    assert hasattr(ranked_futures, "point_in_time_window")
    days = {FRI: market(), MON: market(MON, (100, 300), (110, 165))}
    result = ranked_futures.point_in_time_window(
        (FRI, MON),
        days,
        1,
        rule="ratio",
        contract_products={
            day: ranked_futures.ContractMapping(
                {"A1": "A", "A2": "A"}, market(day).cutoff, "b" * 64
            )
            for day in (FRI, MON)
        },
    )
    assert tuple(decision.day for decision in result.window.decisions) == (FRI, MON)
    assert tuple(decision.bar for decision in result.window.decisions) == (
        days[FRI].bars[0],
        days[MON].bars[1],
    )
    assert result.window.values[0][3] == 150
    assert result.window.values[0][3] != result.window.decisions[0].bar.close
    assert result.window.values[1][3] == result.window.decisions[1].bar.close == 165
    assert result.physical_bar == days[MON].bars[1]
    assert result.available_after == days[MON].cutoff
    days[TUE] = market(TUE, (400, 100), (120, 180))
    assert (
        ranked_futures.point_in_time_window(
            (FRI, MON),
            days,
            1,
            rule="ratio",
            contract_products={
                day: ranked_futures.ContractMapping(
                    {"A1": "A", "A2": "A"}, market(day).cutoff, "b" * 64
                )
                for day in (FRI, MON)
            },
        )
        == result
    )
    raw = ranked_futures.point_in_time_window(
        (FRI, MON),
        days,
        1,
        rule="raw",
        contract_products={
            day: ranked_futures.ContractMapping(
                {"A1": "A", "A2": "A"}, market(day).cutoff, "b" * 64
            )
            for day in (FRI, MON)
        },
    )
    assert raw.window.values[0][3] == 100
    assert raw.physical_bar.close == 165


@pytest.mark.parametrize("rule", ["raw", "ratio"])
@pytest.mark.parametrize(
    "cutoff",
    [None, "bad", datetime(2024, 1, 5, 18), datetime(2024, 1, 6, 18, tzinfo=UTC)],
)
def test_point_in_time_rejects_invalid_cutoff_before_mapping(rule, cutoff):
    data = replace(market(), cutoff=cutoff)
    mapping = ranked_futures.ContractMapping({"A1": "A", "A2": "A"}, market().cutoff, "b" * 64)
    with pytest.raises(RankedFuturesError, match="invalid_cutoff") as exc:
        ranked_futures.point_in_time_window(
            (FRI,), {FRI: data}, 1, rule=rule, contract_products={FRI: mapping}
        )
    assert exc.value.day == FRI
    assert exc.value.reason == "invalid_cutoff"


@pytest.mark.parametrize("rule", ["raw", "ratio"])
def test_point_in_time_rejects_missing_and_inconsistent_inputs(rule):
    days = {FRI: market(), MON: market(MON)}
    days[MON] = replace(days[MON], bars=days[MON].bars[:1])
    with pytest.raises(RankedFuturesError, match="missing_bar"):
        ranked_futures.point_in_time_window(
            (FRI, MON),
            days,
            1,
            rule=rule,
            contract_products={
                day: ranked_futures.ContractMapping(
                    {"A1": "A", "A2": "A"}, market(day).cutoff, "b" * 64
                )
                for day in (FRI, MON)
            },
        )
    days[MON] = replace(market(MON), product="B")
    with pytest.raises(RankedFuturesError, match="contract_mapping"):
        ranked_futures.point_in_time_window(
            (FRI, MON),
            days,
            1,
            rule=rule,
            contract_products={
                day: ranked_futures.ContractMapping(
                    {"A1": "A", "A2": "A"}, market(day).cutoff, "b" * 64
                )
                for day in (FRI, MON)
            },
        )
    days[MON] = market(MON)
    with pytest.raises(RankedFuturesError, match="missing_session"):
        ranked_futures.point_in_time_window(
            (FRI, MON, TUE),
            days,
            1,
            rule=rule,
            contract_products={
                day: ranked_futures.ContractMapping(
                    {"A1": "A", "A2": "A"}, market(day).cutoff, "b" * 64
                )
                for day in (FRI, MON)
            },
        )


@pytest.mark.parametrize("rule", ["raw", "ratio"])
def test_point_in_time_never_enumerates_or_reads_future_markets(rule):
    from collections.abc import Mapping

    class GuardedMarkets(Mapping):
        def __getitem__(self, key):
            assert key <= MON, "future bar accessed"
            return {FRI: market(), MON: market(MON, (100, 300), (110, 165))}[key]

        def __iter__(self):
            pytest.fail("market keys enumerated")

        def __len__(self):
            raise AssertionError("market keys counted")

    class GuardedMappings(GuardedMarkets):
        def __getitem__(self, key):
            assert key <= MON, "future mapping accessed"
            return ranked_futures.ContractMapping(
                {"A1": "A", "A2": "A"}, market(key).cutoff, "b" * 64
            )

    result = ranked_futures.point_in_time_window(
        (FRI, MON),
        GuardedMarkets(),
        1,
        rule=rule,
        contract_products=GuardedMappings(),
    )
    assert result.physical_bar.symbol == "A2"


@pytest.mark.parametrize("mapping", [{"A1": "A"}, {"A1": "A", "A2": "B"}])
def test_point_in_time_rejects_unmapped_or_conflicting_contracts(mapping):
    with pytest.raises(RankedFuturesError, match="contract_mapping"):
        ranked_futures.point_in_time_window(
            (FRI,),
            {FRI: market()},
            1,
            rule="raw",
            contract_products={
                FRI: ranked_futures.ContractMapping(mapping, market().cutoff, "b" * 64)
            },
        )


def test_point_in_time_rejects_unordered_sessions_before_reading_future():
    class Guarded(dict):
        def get(self, key, default=None):
            assert key <= MON, "future access"
            return super().get(key, default)

    with pytest.raises(RankedFuturesError, match="broken_sessions"):
        ranked_futures.point_in_time_window(
            (FRI, TUE, MON),
            Guarded({FRI: market(), MON: market(MON)}),
            1,
            rule="raw",
            contract_products={},
        )


def test_point_in_time_rejects_mapping_not_known_at_decision():
    assert hasattr(ranked_futures, "ContractMapping")
    late = ranked_futures.ContractMapping(
        {"A1": "A", "A2": "A"}, market().cutoff + timedelta(seconds=1), "b" * 64
    )
    with pytest.raises(RankedFuturesError, match="late"):
        ranked_futures.point_in_time_window(
            (FRI,), {FRI: market()}, 1, rule="raw", contract_products={FRI: late}
        )


def interest_market(day, interests, closes=(100, 105, 110)):
    third = replace(THIRD, expiry=FRI + timedelta(days=365))
    data = market(day, (500, 300, 100), closes, (NEAR, FAR, third))
    for index, interest in enumerate(interests):
        data = edit_bar(data, index, open_interest=interest)
    return data


def interest_window(days, minimum=15):
    return ranked_futures.point_in_time_window(
        tuple(days),
        days,
        1,
        rule="ratio",
        contract_products={
            day: ranked_futures.ContractMapping(
                {"A1": "A", "A2": "A", "A3": "A"}, data.cutoff, "b" * 64
            )
            for day, data in days.items()
        },
        open_interest_min_days=minimum,
    )


def test_open_interest_evidence_roll_and_far_leg():
    days = {
        FRI: interest_market(FRI, (5, 5, 1)),
        MON: interest_market(MON, (3, 8, 1), (120, 107, 116)),
    }
    result = interest_window(days)
    assert [d.symbol for d in result.window.decisions] == ["A1", "A2"]
    assert result.window.roll_basis == "previous_close"
    assert result.window.rolls[0].overlap_day == FRI
    assert result.window.values[1][3] / result.window.values[0][3] == pytest.approx(107 / 105)
    assert result.physical_bar == days[MON].bars[1]
    assert rank_turnover(days[MON], 1).symbol == "A1"
    assert interest_window({FRI: days[FRI]}, 27).physical_bar.symbol == "A2"
    decision = result.window.decisions[-1]
    assert (
        ranked_futures.far_leg(decision, target_days=365, tolerance_days=90, min_gap_days=60)
        == days[MON].bars[2]
    )
    assert (
        ranked_futures.far_leg(decision, target_days=365, tolerance_days=1, min_gap_days=60) is None
    )
    assert (
        ranked_futures.far_leg(decision, target_days=365, tolerance_days=90, min_gap_days=365)
        is None
    )


@pytest.mark.parametrize("bad", [None, float("inf"), True, -1])
def test_open_interest_missing_or_invalid_rejected(bad):
    with pytest.raises(RankedFuturesError, match="open_interest"):
        interest_window({FRI: interest_market(FRI, (10, bad, 3))})


def test_open_interest_requires_traded_previous_overlap_and_visible_data():
    data = interest_market(FRI, (10, 3, 1))
    with pytest.raises(RankedFuturesError, match="untraded_overlap"):
        interest_window({FRI: edit_bar(data, 1, volume=0), MON: interest_market(MON, (3, 10, 1))})
    with pytest.raises(RankedFuturesError, match="late"):
        interest_window({FRI: edit_bar(data, 2, known_at=data.cutoff + timedelta(seconds=1))})
    with pytest.raises(ValueError, match="previous_close"):
        continuous_window([FRI], {FRI: data}, 1, open_interest_min_days=15)


def test_shared_turnover_ranking_preserves_distinct_tie_policies():
    from joseph_dal._selection import select

    candidates = [
        {
            "symbol": "A1",
            "maturity_date": NEAR.expiry,
            "amount": 200,
            "close": 1,
            "volume": 200,
        },
        {
            "symbol": "A2",
            "maturity_date": FAR.expiry,
            "amount": 200,
            "close": 1,
            "volume": 200,
        },
    ]
    assert select(candidates, FRI, "$", 1, {})["symbol"] == "A1"
    with pytest.raises(RankedFuturesError, match="tied_rank"):
        rank_turnover(market(amounts=(200, 200)), 1)
    candidates[1]["volume"] = 300
    assert (
        select(candidates, FRI, "$", 1, {})["symbol"]
        == rank_turnover(market(amounts=(200, 300)), 1).symbol
    )


def test_filter_ranked_window_uses_admitted_rows_and_preserves_missing_rules():
    from joseph_dal.futures_universe import FuturesUniverseFilter

    data = market()
    catalog = [
        {
            "symbol": c.symbol,
            "product": "A",
            "day": FRI,
            "listing_date": c.listed,
            "maturity_date": c.expiry,
            "known_at": data.cutoff,
        }
        for c in data.roster
    ]
    rows = [dict(asdict(bar), product="A") for bar in data.bars]
    kwargs = {
        "contract_day_rows": rows,
        "contract_catalog_rows": {FRI: catalog},
        "cutoffs": {FRI: data.cutoff},
        "rule": "raw",
    }
    result = FuturesUniverseFilter().ranked_window([FRI], "A$1", **kwargs)
    assert result.physical_bar.symbol == rank_turnover(data, 1).symbol
    kwargs["contract_day_rows"] = rows[:1]
    with pytest.raises(RankedFuturesError, match="missing_bar"):
        FuturesUniverseFilter().ranked_window([FRI], "A$1", **kwargs)
    kwargs["contract_day_rows"] = [dict(row, close=100, volume=2) for row in rows]
    with pytest.raises(RankedFuturesError, match="tied_rank"):
        FuturesUniverseFilter().ranked_window([FRI], "A$1", **kwargs)


def test_ranked_window_checks_each_historical_cutoff():
    from joseph_dal.futures_universe import FuturesUniverseFilter

    first, last = market(FRI), market(MON)
    catalog = {
        data.day: [
            {
                "symbol": c.symbol,
                "product": "A",
                "day": data.day,
                "listing_date": c.listed,
                "maturity_date": c.expiry,
                "known_at": data.cutoff,
            }
            for c in data.roster
        ]
        for data in (first, last)
    }
    rows = [dict(asdict(bar), product="A") for data in (first, last) for bar in data.bars]
    rows[0]["availability"] = {"amount": first.cutoff + timedelta(hours=1)}
    with pytest.raises(RankedFuturesError, match="late"):
        FuturesUniverseFilter().ranked_window(
            [FRI, MON],
            "A$1",
            contract_day_rows=rows,
            contract_catalog_rows=catalog,
            cutoffs={FRI: first.cutoff, MON: last.cutoff},
            rule="raw",
        )


def test_ranked_window_has_no_provider_or_publication_side_effects(monkeypatch, tmp_path):
    import importlib

    from joseph_dal.futures_universe import FuturesUniverseFilter

    def forbidden(*args, **kwargs):
        raise AssertionError("unexpected side effect")

    for module, name in (
        ("batch", "discover_batch_providers"),
        ("publish", "publish_revision"),
        ("preflight", "preflight"),
        ("memory_batch", "admit_memory"),
        ("streaming", "open_stream"),
        ("host", "locate"),
    ):
        monkeypatch.setattr(importlib.import_module(f"joseph_dal.{module}"), name, forbidden)
    monkeypatch.setenv("XDG_CACHE_HOME", str(tmp_path))
    data = market()
    catalog = [
        {
            "symbol": c.symbol,
            "product": "A",
            "day": FRI,
            "listing_date": c.listed,
            "maturity_date": c.expiry,
            "known_at": data.cutoff,
        }
        for c in data.roster
    ]
    result = FuturesUniverseFilter().ranked_window(
        [FRI],
        "A$1",
        contract_day_rows=[dict(asdict(b), product="A") for b in data.bars],
        contract_catalog_rows={FRI: catalog},
        cutoffs={FRI: data.cutoff},
        rule="raw",
    )
    assert result.physical_bar.symbol == "A1"
    assert list(tmp_path.iterdir()) == []


def test_ranked_window_requires_each_session_cutoff():
    from joseph_dal.futures_universe import FuturesUniverseFilter

    with pytest.raises(RankedFuturesError, match="invalid_cutoff"):
        FuturesUniverseFilter().ranked_window(
            [FRI], "A$1", contract_day_rows=[], contract_catalog_rows={}, cutoffs={}, rule="raw"
        )


def test_ranked_window_accepts_estimated_amount_and_checks_late_field_clock():
    from joseph_dal.futures_universe import FuturesUniverseFilter

    data = market()
    catalog = [
        {
            "symbol": c.symbol,
            "product": "A",
            "day": FRI,
            "listing_date": c.listed,
            "maturity_date": c.expiry,
            "known_at": data.cutoff,
        }
        for c in data.roster
    ]
    rows = [dict(asdict(bar), product="A") for bar in data.bars]
    kwargs = {
        "contract_day_rows": rows,
        "contract_catalog_rows": {FRI: catalog},
        "cutoffs": {FRI: data.cutoff},
        "rule": "raw",
    }
    rows[0]["amount_basis"] = "estimated"
    assert FuturesUniverseFilter().ranked_window([FRI], "A$1", **kwargs).physical_bar.symbol == "A1"
    rows[0]["availability"] = {"amount": data.cutoff}
    rows[0]["field_known_at"] = {"amount": data.cutoff + timedelta(hours=1)}
    with pytest.raises(RankedFuturesError, match="late"):
        FuturesUniverseFilter().ranked_window([FRI], "A$1", **kwargs)
    rows[0]["field_known_at"] = {"amount": data.cutoff}
    result = FuturesUniverseFilter().ranked_window([FRI], "A$1", **kwargs)
    assert result.contract_mappings[FRI].products == {"A1": "A", "A2": "A"}
    assert len(result.contract_mappings[FRI].source_digest) == 64


def test_point_in_time_window_retains_validated_mapping_digest():
    data = market()
    mapping = ranked_futures.ContractMapping(
        {contract.symbol: data.product for contract in data.roster}, data.cutoff, "b" * 64
    )
    result = ranked_futures.point_in_time_window(
        [FRI], {FRI: data}, 1, rule="raw", contract_products={FRI: mapping}
    )
    assert result.contract_mappings[FRI] is mapping
    assert result.contract_mappings[FRI].source_digest == "b" * 64


def test_ranked_core_equivalence_and_reference_expiry():
    from joseph_dal._selection import select

    data = market(amounts=(200, 300, 100), closes=(100, 150, 110), roster=(NEAR, FAR, THIRD))
    decision = rank_turnover(data, 1)
    rows = [
        {
            "symbol": c.symbol,
            "maturity_date": c.expiry,
            "amount": b.amount,
            "close": b.close,
            "volume": b.volume,
        }
        for c, b in zip(data.roster, data.bars, strict=True)
    ]
    assert select(rows, data.day, "$", 1, {})["symbol"] == decision.symbol
    assert decision.ir is not None and decision.rule == "turnover_close_volume_v1"
    config = {"target_days": 86, "tolerance_days": 5, "min_gap_days": 1}
    core = select(rows, data.day, "@", 1, config, decision.expiry)
    assert ranked_futures.far_leg(decision, **config).symbol == core["symbol"] == "A3"
    with pytest.raises(RankedFuturesError, match="missing_bar"):
        rank_turnover(replace(data, bars=data.bars[:-1]), 1)
