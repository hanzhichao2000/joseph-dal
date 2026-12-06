import json
from datetime import date, datetime, timedelta, timezone
from importlib.resources import files
from unittest.mock import patch

import pytest

import joseph_dal
from joseph_dal import (
    Bundle,
    ContractRow,
    Observation,
    Resolution,
    RolloverState,
    Rule,
    UniverseDeclaration,
    effective,
    resolve,
)

SH = timezone(timedelta(hours=8))
CASES = (
    "deterministic",
    "unavailable_input",
    "future_effective_roll",
    "late_correction",
    "late_reference",
)


def load(name):
    data = json.loads(files("joseph_dal").joinpath(f"vectors/universe/{name}.json").read_text())
    assert data["schema_version"] == 1 and data["case"] == name
    return data


def bundle(data):
    return Bundle(
        data["identity"],
        tuple(date.fromisoformat(value) for value in data["calendar"]),
        tuple(
            ContractRow(
                row["symbol"],
                row["product"],
                row["exchange"],
                date.fromisoformat(row["list_date"]) if row["list_date"] else None,
                date.fromisoformat(row["maturity_date"]) if row["maturity_date"] else None,
                row["multiplier"],
                datetime.fromisoformat(row["known_at"]),
            )
            for row in data["contracts"]
        ),
        tuple(
            Observation(
                row["symbol"],
                date.fromisoformat(row["trading_date"]),
                row["session"],
                row["timezone"],
                datetime.fromisoformat(row["observed_at"]),
                datetime.fromisoformat(row["known_at"]),
                row["open_interest"],
                row["volume"],
                row["settle"],
            )
            for row in data["observations"]
        ),
        tuple(
            RolloverState(
                row["product"],
                row["current"],
                tuple((date.fromisoformat(d), s) for d, s in row["history"]),
            )
            for row in data["state"]
        ),
    )


def declaration(data):
    rule = Rule(**{key: value for key, value in data["rule"].items()})
    return UniverseDeclaration(products=data["products"], rule=rule)


def assert_decisions(resolution, expected):
    by_product = {decision.product: decision for decision in resolution.decisions}
    for row in expected:
        decision = by_product[row["product"]]
        for key in ("status", "old", "new", "version"):
            assert getattr(decision, key) == row[key], key
        effective_date = (
            date.fromisoformat(row["effective_date"]) if row["effective_date"] else None
        )
        assert decision.effective_date == effective_date
        if "gaps" in row:
            assert [gap.reason for gap in decision.gaps] == row["gaps"]
        for text in row.get("gaps_contain", ()):
            assert any(text in gap.reason for gap in decision.gaps)
        for text in row.get("annotations_contain", ()):
            assert any(text in note for note in decision.annotations), text
        for text in row.get("annotations_absent", ()):
            assert all(text not in note for note in decision.annotations), text


def assert_effective(resolution, expected):
    for row in expected:
        assert effective(resolution, "A", datetime.fromisoformat(row["as_of"])) == row["contract"]


def test_public_names_are_exported():
    for name in ("resolve", "effective", "UniverseDeclaration", "Bundle", "Decision", "Rule"):
        assert hasattr(joseph_dal, name)


def test_vectors_resolve_as_published():
    for name in ("deterministic", "unavailable_input", "future_effective_roll"):
        data = load(name)
        resolution = resolve(
            declaration(data), bundle(data["bundle"]), cutoff=datetime.fromisoformat(data["cutoff"])
        )
        assert_decisions(resolution, data["expected"]["decisions"])
        assert_effective(resolution, data["expected"].get("effective", ()))
        if name == "deterministic":
            again = resolve(
                declaration(data),
                bundle(data["bundle"]),
                cutoff=datetime.fromisoformat(data["cutoff"]),
            )
            assert again.decisions == resolution.decisions and again.mapping == resolution.mapping
            assert {
                f"{product}|{day.isoformat()}": symbol
                for (product, day), symbol in resolution.mapping.items()
            } == data["expected"]["mapping"]


def test_late_correction_leaves_the_original_answer_stable():
    data = load("late_correction")
    cutoff, later_cutoff = (
        datetime.fromisoformat(data["cutoff"]),
        datetime.fromisoformat(data["later_cutoff"]),
    )
    original = resolve(declaration(data), bundle(data["bundle"]), cutoff=cutoff)
    assert_decisions(original, data["expected"]["original"]["decisions"])
    same = resolve(
        declaration(data), bundle(data["later_bundle"]), cutoff=cutoff, previous=original
    )
    assert_decisions(same, data["expected"]["same_cutoff"]["decisions"])
    assert same.decisions[0].decision_id == original.decisions[0].decision_id
    assert same.mapping == original.mapping
    assert (
        data["expected"]["same_cutoff"]["provenance_contains"] in same.decisions[0].input_identities
    )
    later = resolve(
        declaration(data), bundle(data["later_bundle"]), cutoff=later_cutoff, previous=same
    )
    assert_decisions(later, data["expected"]["later_cutoff"]["decisions"])
    assert later.decisions[0].decision_id != original.decisions[0].decision_id


def test_late_reference_stays_a_gap_until_it_is_known():
    data = load("late_reference")
    cutoff, later_cutoff = (
        datetime.fromisoformat(data["cutoff"]),
        datetime.fromisoformat(data["later_cutoff"]),
    )
    original = resolve(declaration(data), bundle(data["bundle"]), cutoff=cutoff)
    assert_decisions(original, data["expected"]["original"]["decisions"])
    assert_effective(original, data["expected"]["original"]["effective"])
    later = resolve(
        declaration(data), bundle(data["later_bundle"]), cutoff=later_cutoff, previous=original
    )
    assert_decisions(later, data["expected"]["later_cutoff"]["decisions"])
    assert effective(later, "A", datetime(2025, 1, 16, 17, tzinfo=SH)) == "A2402"
    assert effective(later, "A", datetime(2025, 1, 17, 10, tzinfo=SH)) == "A2403"


def rule(**overrides):
    base = {
        "name": "r",
        "version": "1",
        "min_open_interest": None,
        "min_volume": None,
        "min_days_before_expiry": None,
        "metric": "open_interest",
        "ratio": None,
    }
    return Rule(**{**base, **overrides})


def observation(symbol, day, value, known_at=None, offset=SH):
    stamp = datetime.combine(day, datetime.min.time(), tzinfo=offset)
    known = known_at or stamp + timedelta(hours=16)
    return Observation(
        symbol, day, "day", "Asia/Shanghai", stamp + timedelta(hours=7), known, value, 1.0, 1.0
    )


def row(symbol, maturity, listed=date(2024, 1, 1), known_at=datetime(2024, 1, 1, tzinfo=SH)):
    return ContractRow(symbol, "A", "X", listed, maturity, 10.0, known_at)


def make_bundle(rows, observations, calendar=(date(2025, 1, 15), date(2025, 1, 16))):
    return Bundle(
        "b", calendar, tuple(rows), tuple(observations), (RolloverState("A", rows[0].symbol, ()),)
    )


CUTOFF = datetime(2025, 1, 15, 16, tzinfo=SH)
DECISION_DAY = date(2025, 1, 15)


def test_ties_break_by_earliest_maturity_then_symbol():
    rows = [
        row("A2402", date(2025, 2, 21)),
        row("B2403", date(2025, 3, 21)),
        row("A2404", date(2025, 4, 21)),
        row("A2403", date(2025, 3, 21)),
    ]
    observations = [
        observation(item.symbol, DECISION_DAY, 1000 if item.symbol == "A2402" else 2000)
        for item in rows
    ]
    resolution = resolve(
        UniverseDeclaration(products=["A"], rule=rule()),
        make_bundle(rows, observations),
        cutoff=CUTOFF,
    )
    assert resolution.decisions[0].new == "A2403"


def test_thresholds_are_inclusive_and_unknown_inputs_are_excluded():
    rows = [row("A2402", date(2025, 2, 21)), row("A2403", date(2025, 3, 21))]
    observations = [
        observation("A2402", DECISION_DAY, 1000),
        Observation(
            "A2403",
            DECISION_DAY,
            "day",
            "Asia/Shanghai",
            CUTOFF,
            datetime(2025, 1, 15, 16, tzinfo=None),
            3000,
            1.0,
            1.0,
        ),
    ]
    declared = UniverseDeclaration(products=["A"], rule=rule(min_open_interest=1000.0))
    resolution = resolve(declared, make_bundle(rows, observations), cutoff=CUTOFF)
    assert resolution.decisions[0].status == "hold" and resolution.decisions[0].new == "A2402"
    assert any("A2403" in note for note in resolution.decisions[0].annotations)


def test_missing_calendar_coverage_is_an_explicit_gap_not_an_error():
    rows = [row("A2402", date(2025, 2, 21))]
    resolution = resolve(
        UniverseDeclaration(products=["A"], rule=rule()),
        make_bundle(
            rows, [observation("A2402", DECISION_DAY, 1000)], calendar=(date(2025, 1, 10),)
        ),
        cutoff=CUTOFF,
    )
    assert resolution.decisions[0].status == "gap" and not resolution.mapping
    assert effective(resolution, "A", CUTOFF + timedelta(days=1)) is None


def test_resolution_touches_no_provider():
    rows = [row("A2402", date(2025, 2, 21))]
    with (
        patch("joseph_dal.host.locate", side_effect=AssertionError("provider access")),
        patch(
            "joseph_dal.host.discover", side_effect=AssertionError("provider access"), create=True
        ),
    ):
        resolution = resolve(
            UniverseDeclaration(products=["A"], rule=rule()),
            make_bundle(rows, [observation("A2402", DECISION_DAY, 1000)]),
            cutoff=CUTOFF,
        )
    assert resolution.decisions[0].status == "hold"


def test_naive_cutoff_is_a_caller_error():
    with pytest.raises(ValueError, match="timezone-aware"):
        resolve(
            UniverseDeclaration(products=["A"], rule=rule()),
            make_bundle([row("A2402", date(2025, 2, 21))], []),
            cutoff=datetime(2025, 1, 15, 16),
        )


def test_build_bundle_filters_each_field():
    event = {
        "symbol": "A1",
        "product": "A",
        "day": DECISION_DAY,
        "open_interest": 100,
        "volume": 50,
        "multiplier": 10,
        "margin_rate": 0.1,
        "settle": 1000,
        "known_at": CUTOFF,
        "availability": {
            "open_interest": CUTOFF + timedelta(hours=1),
            "volume": datetime(2025, 1, 15, 12),
        },
    }
    result = joseph_dal.build_bundle([event], [DECISION_DAY], [], cutoff=CUTOFF, identity="test")
    assert result.contracts[0].list_date is None
    assert result.contracts[0].multiplier == 10
    assert result.observations[0].open_interest is None
    assert result.observations[0].volume is None
    assert result.observations[0].settle == 1000
    assert result.observations[0].margin_rate == 0.1


def test_last_calendar_day_retains_current_mapping():
    rows = [row("A2402", date(2025, 2, 21)), row("A2403", date(2025, 3, 21))]
    inputs = make_bundle(rows, [observation("A2403", DECISION_DAY, 2000)], (DECISION_DAY,))
    result = resolve(UniverseDeclaration(products=["A"], rule=rule()), inputs, cutoff=CUTOFF)
    assert result.mapping[("A", DECISION_DAY)] == "A2402"
    assert result.decisions[0].status == "gap"
    assert "next trading day" in result.decisions[0].gaps[0].reason


def test_last_day_without_initial_state_has_no_mapping():
    inputs = Bundle("b", (DECISION_DAY,), (), (), ())
    result = resolve(UniverseDeclaration(products=["A"], rule=rule()), inputs, cutoff=CUTOFF)
    assert not result.mapping
    assert any("missing current" in gap.reason for gap in result.decisions[0].gaps)


def test_build_and_resolve_without_publication_or_provider_activation():
    events = [
        {
            "symbol": symbol,
            "product": "A",
            "day": DECISION_DAY,
            "open_interest": interest,
            "volume": 10,
            "multiplier": 10,
            "margin_rate": 0.1,
            "settle": 100,
            "listing_date": date(2024, 1, 1),
            "maturity_date": date(2025, 3, 1),
            "known_at": CUTOFF,
        }
        for symbol, interest in (("A1", 10), ("A2", 20))
    ]
    with (
        patch("joseph_dal.host.locate", side_effect=AssertionError("provider access")),
        patch("joseph_dal.publish.publish_revision", side_effect=AssertionError("publication")),
    ):
        inputs = joseph_dal.build_bundle(
            events,
            [DECISION_DAY, DECISION_DAY + timedelta(days=1)],
            [RolloverState("A", "A1", ())],
            cutoff=CUTOFF,
            identity="test",
        )
        result = resolve(UniverseDeclaration(products=["A"], rule=rule()), inputs, cutoff=CUTOFF)
    assert result.mapping == {
        ("A", DECISION_DAY): "A1",
        ("A", DECISION_DAY + timedelta(days=1)): "A2",
    }
    assert result.decisions[0].decision_id and result.decisions[0].version == 1
    assert result.decisions[0].rule.name == "r"


def test_repeat_resolution_types():
    assert isinstance(resolve, object) and isinstance(Resolution, type)


def test_build_bundle_keeps_real_clocks():
    event = {
        "symbol": "A1",
        "product": "A",
        "day": DECISION_DAY,
        "open_interest": 100,
        "multiplier": 10,
        "known_at": CUTOFF,
        "availability": {"open_interest": CUTOFF + timedelta(minutes=7)},
    }
    before = joseph_dal.build_bundle([event], [DECISION_DAY], [], cutoff=CUTOFF, identity="test")
    assert before.observations[0].open_interest is None
    assert before.observations[0].known_at == CUTOFF
    after = joseph_dal.build_bundle(
        [event], [DECISION_DAY], [], cutoff=CUTOFF + timedelta(minutes=10), identity="test"
    )
    assert after.observations[0].open_interest == 100
    assert after.observations[0].known_at == CUTOFF + timedelta(minutes=7)
    assert after.observations[0].availability == {
        "open_interest": CUTOFF + timedelta(minutes=7),
        "multiplier": CUTOFF,
    }


def test_build_bundle_accepts_iso_string_clocks_and_dates():
    event = {
        "symbol": "A1",
        "product": "A",
        "day": DECISION_DAY.isoformat(),
        "open_interest": 100,
        "multiplier": 10,
        "listing_date": "2024-06-01",
        "maturity_date": "2025-02-21",
        "known_at": "2025-01-15T15:00:00+08:00",
        "observed_at": "2025-01-15T15:00:00+08:00",
    }
    result = joseph_dal.build_bundle([event], [DECISION_DAY], [], cutoff=CUTOFF, identity="test")
    assert result.contracts[0].list_date == date(2024, 6, 1)
    assert result.contracts[0].maturity_date == date(2025, 2, 21)
    assert result.observations[0].open_interest == 100
    assert result.observations[0].known_at == datetime(2025, 1, 15, 15, tzinfo=SH)
    naive = {**event, "known_at": "2025-01-15T15:00:00"}
    result = joseph_dal.build_bundle([naive], [DECISION_DAY], [], cutoff=CUTOFF, identity="test")
    assert not result.observations
    assert not result.contracts


def test_contract_known_at_is_the_earliest_known_row():
    rows = [
        {**row, "day": day, "known_at": f"{day}T15:00:00+08:00"}
        for day in ("2025-01-13", "2025-01-14", "2025-01-15")
        for row in (
            {
                "symbol": "A1",
                "product": "A",
                "open_interest": 100,
                "multiplier": 10,
                "listing_date": "2024-06-01",
            },
        )
    ]
    result = joseph_dal.build_bundle(
        rows,
        [date(2025, 1, 13), date(2025, 1, 14), date(2025, 1, 15)],
        [],
        cutoff=datetime(2025, 1, 14, 9, 35, tzinfo=SH),
        identity="test",
    )
    contract = result.contracts[0]
    assert contract.known_at == datetime(2025, 1, 13, 15, tzinfo=SH)
    assert contract.list_date == date(2024, 6, 1)


def test_effective_keeps_the_previous_contract_on_a_last_day_gap():
    rows = [row("A2402", date(2025, 2, 21)), row("A2403", date(2025, 3, 21))]
    inputs = make_bundle(rows, [observation("A2403", DECISION_DAY, 2000)], (DECISION_DAY,))
    result = resolve(UniverseDeclaration(products=["A"], rule=rule()), inputs, cutoff=CUTOFF)
    assert result.decisions[0].status == "gap"
    assert effective(result, "A", CUTOFF + timedelta(hours=1)) == "A2402"


def test_unknown_entire_row_does_not_shadow_previous_observation():
    earlier = CUTOFF - timedelta(days=1)
    events = [
        {
            "symbol": "A1",
            "product": "A",
            "day": earlier.date(),
            "known_at": earlier,
            "listing_date": date(2024, 1, 1),
            "open_interest": 100,
        },
        {
            "symbol": "A1",
            "product": "A",
            "day": DECISION_DAY,
            "known_at": CUTOFF + timedelta(minutes=1),
            "open_interest": 200,
        },
    ]
    inputs = joseph_dal.build_bundle(
        events,
        [DECISION_DAY, DECISION_DAY + timedelta(days=1)],
        [RolloverState("A", "A1", ())],
        cutoff=CUTOFF,
        identity="b",
    )
    result = resolve(UniverseDeclaration(products=["A"], rule=rule()), inputs, cutoff=CUTOFF)
    assert result.decisions[0].status == "hold"
    assert len(inputs.observations) == 1


def test_latest_partially_known_row_with_unknown_metric_excludes_contract():
    events = [
        {
            "symbol": "A1",
            "product": "A",
            "day": DECISION_DAY - timedelta(days=1),
            "known_at": CUTOFF - timedelta(days=1),
            "listing_date": date(2024, 1, 1),
            "open_interest": 100,
        },
        {
            "symbol": "A1",
            "product": "A",
            "day": DECISION_DAY,
            "known_at": CUTOFF,
            "open_interest": 200,
            "volume": 1,
            "availability": {"open_interest": CUTOFF + timedelta(minutes=1)},
        },
    ]
    inputs = joseph_dal.build_bundle(
        events,
        [DECISION_DAY, DECISION_DAY + timedelta(days=1)],
        [RolloverState("A", "A1", ())],
        cutoff=CUTOFF,
        identity="b",
    )
    result = resolve(UniverseDeclaration(products=["A"], rule=rule()), inputs, cutoff=CUTOFF)
    assert result.decisions[0].status == "gap"
    assert (
        result.decisions[0].gaps[0].reason == "missing eligible candidates or required observations"
    )


def test_metric_clock_alone_controls_visibility_at_resolve_cutoff():
    event = {
        "symbol": "A1",
        "product": "A",
        "day": DECISION_DAY,
        "known_at": CUTOFF,
        "listing_date": date(2024, 1, 1),
        "open_interest": 100,
        "settle": 20,
        "availability": {"settle": CUTOFF + timedelta(minutes=12)},
    }
    inputs = joseph_dal.build_bundle(
        [event],
        [DECISION_DAY, DECISION_DAY + timedelta(days=1)],
        [RolloverState("A", "A1", ())],
        cutoff=CUTOFF + timedelta(minutes=12),
        identity="b",
    )
    result = resolve(UniverseDeclaration(products=["A"], rule=rule()), inputs, cutoff=CUTOFF)
    assert result.decisions[0].status == "hold"


def test_build_bundle_effective_clock_boundary():
    event = {
        "symbol": "A1",
        "product": "A",
        "day": DECISION_DAY,
        "known_at": CUTOFF - timedelta(days=1),
        "open_interest": 100,
        "availability": {"open_interest": CUTOFF + timedelta(seconds=1)},
    }
    before = joseph_dal.build_bundle([event], [DECISION_DAY], [], cutoff=CUTOFF, identity="b")
    at = joseph_dal.build_bundle(
        [event], [DECISION_DAY], [], cutoff=CUTOFF + timedelta(seconds=1), identity="b"
    )
    assert not before.observations
    assert at.observations[0].open_interest == 100


def test_contract_rows_can_be_carried_to_next_bundle():
    first = {
        "symbol": "A1",
        "product": "A",
        "day": DECISION_DAY - timedelta(days=1),
        "known_at": CUTOFF - timedelta(days=1),
        "listing_date": date(2024, 1, 1),
        "open_interest": 100,
    }
    second = {
        "symbol": "A1",
        "product": "A",
        "day": DECISION_DAY,
        "known_at": CUTOFF,
        "open_interest": 200,
    }
    initial = joseph_dal.build_bundle([first], [DECISION_DAY], [], cutoff=CUTOFF, identity="b")
    inputs = joseph_dal.build_bundle(
        [second],
        [DECISION_DAY, DECISION_DAY + timedelta(days=1)],
        [RolloverState("A", "A1", ())],
        cutoff=CUTOFF,
        identity="b",
        prior_contracts=initial.contracts,
    )
    result = resolve(UniverseDeclaration(products=["A"], rule=rule()), inputs, cutoff=CUTOFF)
    assert result.decisions[0].status == "hold"


def test_night_session_uses_explicit_trading_day():
    day = DECISION_DAY
    next_day = day + timedelta(days=1)
    inputs = make_bundle(
        [row("A1", date(2025, 2, 21)), row("A2", date(2025, 3, 21))],
        [observation("A2", day, 200)],
        (day, next_day, next_day + timedelta(days=1)),
    )
    declared = UniverseDeclaration(products=["A"], rule=rule())
    first = resolve(declared, inputs, cutoff=CUTOFF)
    night = datetime(2025, 1, 15, 21, tzinfo=SH)
    assert effective(first, "A", night, trading_day=next_day) == "A2"
    second = resolve(declared, inputs, cutoff=night, trading_day=next_day, previous=first)
    assert second.decisions[0].old == "A2"
    assert second.decisions[0].effective_date == next_day + timedelta(days=1)


def test_carried_listing_clock_prevents_early_eligibility():
    late = CUTOFF + timedelta(minutes=12)
    event = {
        "symbol": "A1",
        "product": "A",
        "day": DECISION_DAY,
        "known_at": CUTOFF,
        "listing_date": date(2024, 1, 1),
        "open_interest": 100,
        "availability": {"listing_date": late},
    }
    state = [RolloverState("A", "A1", ())]
    calendar = [DECISION_DAY, DECISION_DAY + timedelta(days=1)]
    built = joseph_dal.build_bundle([event], calendar, state, cutoff=late, identity="b")
    carried = joseph_dal.build_bundle(
        [], calendar, state, cutoff=late, identity="b", prior_contracts=built.contracts
    )
    inputs = Bundle(
        carried.identity, carried.calendar, carried.contracts, built.observations, carried.state
    )
    declared = UniverseDeclaration(products=["A"], rule=rule())
    assert resolve(declared, inputs, cutoff=CUTOFF).decisions[0].status == "gap"
    assert resolve(declared, inputs, cutoff=late).decisions[0].status == "hold"


def test_carried_maturity_clock_does_not_look_ahead():
    late = CUTOFF + timedelta(minutes=12)
    event = {
        "symbol": "A1",
        "product": "A",
        "day": DECISION_DAY,
        "known_at": CUTOFF,
        "listing_date": date(2024, 1, 1),
        "open_interest": 100,
        "maturity_date": date(2025, 4, 1),
        "availability": {"maturity_date": late},
    }
    state = [RolloverState("A", "A1", ())]
    calendar = [DECISION_DAY, DECISION_DAY + timedelta(days=1)]
    built = joseph_dal.build_bundle([event], calendar, state, cutoff=late, identity="b")
    carried = joseph_dal.build_bundle(
        [], calendar, state, cutoff=late, identity="b", prior_contracts=built.contracts
    )
    inputs = Bundle(
        carried.identity, carried.calendar, carried.contracts, built.observations, carried.state
    )
    declared = UniverseDeclaration(products=["A"], rule=rule(min_days_before_expiry=1))
    assert resolve(declared, inputs, cutoff=CUTOFF).decisions[0].status == "gap"
    assert resolve(declared, inputs, cutoff=late).decisions[0].status == "hold"


@pytest.mark.parametrize("settle_minutes", [0, 12, 13])
def test_same_observed_time_ranks_by_metric_clock_not_settlement(settle_minutes):
    start = CUTOFF.replace(hour=15)
    cutoff = start + timedelta(minutes=12)
    base = {
        "product": "A",
        "day": DECISION_DAY,
        "observed_at": start,
        "listing_date": date(2024, 1, 1),
        "known_at": start,
    }
    events = [
        {
            **base,
            "symbol": "A1",
            "open_interest": 100,
            "settle": 1,
            "availability": {"settle": start + timedelta(minutes=settle_minutes)},
        },
        {
            **base,
            "symbol": "A1",
            "open_interest": 300,
            "availability": {"open_interest": start + timedelta(minutes=5)},
        },
        {**base, "symbol": "A2", "open_interest": 200},
    ]
    inputs = joseph_dal.build_bundle(
        events,
        [DECISION_DAY, DECISION_DAY + timedelta(days=1)],
        [RolloverState("A", "A2", ())],
        cutoff=cutoff,
        identity="b",
    )
    assert (
        resolve(UniverseDeclaration(products=["A"], rule=rule()), inputs, cutoff=cutoff)
        .decisions[0]
        .new
        == "A1"
    )


def test_metadata_history_replays_old_cutoff_and_handles_out_of_order_updates():
    early = CUTOFF - timedelta(hours=1)
    late = CUTOFF
    base = {
        "symbol": "A1",
        "product": "A",
        "day": DECISION_DAY,
        "observed_at": early,
        "open_interest": 100,
    }
    first = {
        **base,
        "known_at": early,
        "listing_date": date(2024, 1, 1),
        "maturity_date": date(2025, 4, 1),
        "multiplier": 10,
    }
    update = {
        **base,
        "known_at": late,
        "listing_date": date(2025, 2, 1),
        "maturity_date": date(2025, 1, 17),
        "multiplier": 20,
    }
    calendar = [DECISION_DAY, DECISION_DAY + timedelta(days=1)]
    state = [RolloverState("A", "A1", ())]
    built = joseph_dal.build_bundle([first, update], calendar, state, cutoff=late, identity="b")
    declared = UniverseDeclaration(products=["A"], rule=rule(min_days_before_expiry=1))
    assert resolve(declared, built, cutoff=early).decisions[0].status == "hold"
    assert resolve(declared, built, cutoff=late).decisions[0].status == "gap"
    reversed_bundle = joseph_dal.build_bundle(
        [first], calendar, state, cutoff=late, identity="b", prior_contracts=built.contracts
    )
    contract = reversed_bundle.contracts[0]
    assert (contract.list_date, contract.maturity_date, contract.multiplier) == (
        date(2025, 2, 1),
        date(2025, 1, 17),
        20,
    )
    replay = Bundle(
        "b", tuple(calendar), reversed_bundle.contracts, built.observations, tuple(state)
    )
    assert resolve(declared, replay, cutoff=early).decisions[0].status == "hold"


def test_effective_clock_not_observation_time_controls_visibility():
    early = CUTOFF - timedelta(hours=1)
    event = {
        "symbol": "A1",
        "product": "A",
        "day": DECISION_DAY,
        "observed_at": CUTOFF,
        "known_at": early,
        "listing_date": date(2024, 1, 1),
        "open_interest": 100,
    }
    inputs = joseph_dal.build_bundle(
        [event],
        [DECISION_DAY, DECISION_DAY + timedelta(days=1)],
        [RolloverState("A", "A1", ())],
        cutoff=CUTOFF,
        identity="b",
    )
    declared = UniverseDeclaration(products=["A"], rule=rule())
    assert resolve(declared, inputs, cutoff=early).decisions[0].status == "hold"
