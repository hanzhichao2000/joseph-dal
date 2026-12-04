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


def test_repeat_resolution_types():
    assert isinstance(resolve, object) and isinstance(Resolution, type)
