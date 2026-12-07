from datetime import UTC, date, datetime, timedelta
from typing import ClassVar

import universe_reference as reference
from universe_fixture import boundaries, history

from joseph_dal import universe
from joseph_dal.universe import (
    Bundle,
    ContractRow,
    Observation,
    RolloverState,
    Rule,
    UniverseDeclaration,
    _latest,
    resolve,
)


def test_reference_matches_itself():
    rows, calendar, state, declaration, cutoffs = boundaries()
    cases = [(rows, calendar, state, declaration, cutoffs)]
    rows, calendar, state, declaration = history()
    cases.append((rows, calendar, state, declaration, sorted({r["known_at"] for r in rows})))
    for rows, calendar, state, declaration, cutoffs in cases:
        for cutoff in cutoffs:
            bundle = reference.build_bundle(rows, calendar, state, cutoff=cutoff, identity="id")
            first = reference.resolve(declaration, bundle, cutoff=cutoff)
            second = reference.resolve(declaration, bundle, cutoff=cutoff)
            assert first == second


def test_resolution_matches_reference():
    rows, calendar, state, declaration, cutoffs = boundaries()
    cases = [(rows, calendar, state, declaration, cutoffs)]
    rows, calendar, state, declaration = history()
    cutoffs = sorted(
        {row["known_at"] for row in rows}
        | {clock for row in rows for clock in row["availability"].values()}
    )
    cases.append((rows, calendar, state, declaration, cutoffs))
    for rows, calendar, state, declaration, cutoffs in cases:
        for cutoff in cutoffs:
            bundle = reference.build_bundle(rows, calendar, state, cutoff=cutoff, identity="id")
            assert resolve(declaration, bundle, cutoff=cutoff) == reference.resolve(
                declaration, bundle, cutoff=cutoff
            )


def test_bundle_builder_equals_full_rebuild(monkeypatch):
    from joseph_dal import BundleBuilder

    parses = 0
    parse_row = universe._parse_bundle_row

    def counted_parse(row):
        nonlocal parses
        parses += 1
        return parse_row(row)

    monkeypatch.setattr(universe, "_parse_bundle_row", counted_parse)
    rows, calendar, state, _ = history()
    builder = BundleBuilder(calendar, state)
    admitted = []
    previous = None
    for day in calendar:
        daily = [row for row in rows if row["day"] == day]
        builder.add_rows(daily)
        admitted.extend(daily)
        cutoffs = sorted(
            {row["known_at"] for row in daily}
            | {
                clock
                for row in admitted
                for clock in row["availability"].values()
                if clock.date() == day
            }
        )
        for cutoff in cutoffs:
            bundle = builder.bundle(cutoff=cutoff, identity="id")
            assert bundle == reference.build_bundle(
                admitted, calendar, state, cutoff=cutoff, identity="id"
            )
            if day == calendar[10]:
                assert bundle.observations[120].settle is None
            if day == calendar[12]:
                assert bundle.observations[120].settle == 20
            if previous is not None:
                for old, new in zip(previous.observations, bundle.observations):
                    if old == new:
                        assert old is new
            previous = bundle
    assert parses == len(rows)


def test_bundle_builder_out_of_order_cutoffs_and_prior_contracts():
    from joseph_dal import BundleBuilder

    rows, calendar, state, _, cutoffs = boundaries()
    prior = ContractRow(
        "A0",
        "A",
        "X",
        date(2018, 1, 1),
        None,
        2.0,
        cutoffs[0],
        history={"list_date": ((cutoffs[-1], date(2017, 1, 1)),)},
    )
    builder = BundleBuilder(calendar, state, prior_contracts=(prior,))
    admitted = []
    for batch, cutoff in (
        (rows[:3], cutoffs[-1]),
        (rows[3:9], cutoffs[0]),
        (rows[9:], cutoffs[1]),
        ([], cutoffs[-1]),
    ):
        builder.add_rows(batch)
        admitted.extend(batch)
        assert builder.bundle(cutoff=cutoff, identity="test") == reference.build_bundle(
            admitted, calendar, state, cutoff=cutoff, identity="test", prior_contracts=(prior,)
        )


def test_unsorted_external_bundle_resolves_like_reference():
    rows, calendar, state, declaration, cutoffs = boundaries()
    for cutoff in cutoffs:
        bundle = reference.build_bundle(rows, calendar, state, cutoff=cutoff, identity="id")
        contracts = tuple(
            ContractRow(
                row.symbol,
                row.product,
                row.exchange,
                row.list_date,
                row.maturity_date,
                row.multiplier,
                row.known_at,
                row.availability,
                {name: tuple(reversed(versions)) for name, versions in (row.history or {}).items()},
            )
            for row in reversed(bundle.contracts)
        )
        bundle = Bundle(
            bundle.identity,
            bundle.calendar,
            contracts,
            tuple(reversed(bundle.observations)),
            bundle.state,
        )
        assert resolve(declaration, bundle, cutoff=cutoff) == reference.resolve(
            declaration, bundle, cutoff=cutoff
        )


def test_resolution_reflects_mutated_history_and_availability():
    start = datetime(2020, 1, 1, tzinfo=UTC)
    later = start + timedelta(hours=1)
    histories = {"list_date": ((start, date(2019, 1, 1)),)}
    availability = {"open_interest": start}
    contract = ContractRow("A", "P", "X", date(2019, 1, 1), None, None, start, history=histories)
    observation = Observation(
        "A", date(2020, 1, 1), "day", "UTC", start, start, 10, None, None, availability=availability
    )
    bundle = Bundle(
        "id",
        (date(2020, 1, 1), date(2020, 1, 2)),
        (contract,),
        (observation,),
        (RolloverState("P", "A", ()),),
    )
    declaration = UniverseDeclaration(
        products=["P"], rule=Rule("r", "1", None, None, None, "open_interest", None)
    )
    assert resolve(declaration, bundle, cutoff=later) == reference.resolve(
        declaration, bundle, cutoff=later
    )
    histories["list_date"] = (*histories["list_date"], (later, date(2021, 1, 1)))
    assert resolve(declaration, bundle, cutoff=later) == reference.resolve(
        declaration, bundle, cutoff=later
    )
    histories["list_date"] = ((start, date(2019, 1, 1)),)
    availability["open_interest"] = later + timedelta(hours=1)
    assert resolve(declaration, bundle, cutoff=later) == reference.resolve(
        declaration, bundle, cutoff=later
    )


def test_resolver_rows_and_identity_digests_are_reused(monkeypatch):
    rows, calendar, state, declaration, cutoffs = boundaries()
    cutoff = cutoffs[0]
    bundle = reference.build_bundle(rows, calendar, state, cutoff=cutoff, identity="id")
    asdict = universe.asdict
    sha256 = universe.sha256
    counts = {"asdict": 0, "sha256": 0}

    def counted_asdict(value):
        counts["asdict"] += 1
        return asdict(value)

    def counted_sha256(value):
        counts["sha256"] += 1
        return sha256(value)

    monkeypatch.setattr(universe, "asdict", counted_asdict)
    monkeypatch.setattr(universe, "sha256", counted_sha256)
    first = resolve(declaration, bundle, cutoff=cutoff)
    counts.update(asdict=0, sha256=0)
    second = resolve(declaration, bundle, cutoff=cutoff)
    assert second == first
    assert counts == {"asdict": len(declaration.products), "sha256": len(declaration.products)}
    counts.update(asdict=0, sha256=0)
    later = resolve(declaration, bundle, cutoff=cutoff + timedelta(minutes=1))
    assert later == reference.resolve(declaration, bundle, cutoff=cutoff + timedelta(minutes=1))
    assert counts == {"asdict": len(declaration.products), "sha256": len(declaration.products)}


class CountingObservation(Observation):
    visits: ClassVar[dict[str, int]] = {}

    def __getattribute__(self, name):
        if name == "symbol":
            symbol = object.__getattribute__(self, "symbol")
            self.visits[symbol] = self.visits.get(symbol, 0) + 1
        return super().__getattribute__(name)


class CountingHistory(tuple):
    visits = 0

    def __iter__(self):
        for item in super().__iter__():
            type(self).visits += 1
            yield item


def test_latest_visits_do_not_grow_with_history():
    start = date(2020, 1, 1)
    observations = tuple(
        CountingObservation(
            symbol,
            start + timedelta(days=i),
            "day",
            "UTC",
            None,
            datetime(2020, 1, 1, tzinfo=UTC) + timedelta(days=i),
            1.0,
            None,
            None,
        )
        for i in range(240)
        for symbol in ("A", "B")
    )
    cutoff = datetime(2021, 1, 1, tzinfo=UTC)
    counts = []
    for days in (20, 240):
        bundle = Bundle("id", (), (), observations[: days * 2], ())
        day = start + timedelta(days=days - 1)
        _latest("A", day, bundle, cutoff)
        CountingObservation.visits.clear()
        result, _ = _latest("A", day, bundle, cutoff)
        assert result is not None
        counts.append(CountingObservation.visits.get("A", 0))
        assert CountingObservation.visits.get("B", 0) == 0
    assert counts[1] <= counts[0] + 1


def test_metadata_reads_are_positional():
    start = datetime(2020, 1, 1, tzinfo=UTC)
    history = CountingHistory((start + timedelta(days=i), date(2019, 1, 1)) for i in range(240))
    contract = ContractRow(
        "A", "P", "X", date(2019, 1, 1), None, None, start, history={"list_date": history}
    )
    bundle = Bundle(
        "id",
        (date(2020, 8, 27), date(2020, 8, 28)),
        (contract,),
        (),
        (RolloverState("P", "A", ()),),
    )
    declaration = UniverseDeclaration(
        products=["P"], rule=Rule("r", "1", None, None, None, "open_interest", None)
    )
    cutoff = start + timedelta(days=239)
    resolve(declaration, bundle, cutoff=cutoff)
    CountingHistory.visits = 0
    resolve(declaration, bundle, cutoff=cutoff)
    assert CountingHistory.visits == 0


def test_unsorted_metadata_conflict_is_recorded_for_ineligible_contract():
    start = datetime(2020, 1, 1, tzinfo=UTC)
    later = start + timedelta(days=1)
    contract = ContractRow(
        "A",
        "P",
        "X",
        None,
        None,
        None,
        start,
        history={
            "list_date": (
                (later, date(2021, 1, 1)),
                (start, date(2019, 1, 1)),
                (later, date(2022, 1, 1)),
            )
        },
    )
    bundle = Bundle(
        "id", (date(2020, 1, 2), date(2020, 1, 3)), (contract,), (), (RolloverState("P", "A", ()),)
    )
    declaration = UniverseDeclaration(
        products=["P"], rule=Rule("r", "1", None, None, None, "open_interest", None)
    )
    result = resolve(declaration, bundle, cutoff=later)
    assert len(result.decisions[0].input_identities) == 4
    assert result.decisions[0].status == "gap"


def test_shared_mutable_inputs_have_independent_caches():
    start = datetime(2020, 1, 1, tzinfo=UTC)
    later = start + timedelta(hours=1)
    histories = {"list_date": ((start, date(2019, 1, 1)),)}
    availability = {"open_interest": start}
    contract = ContractRow("A", "P", "X", date(2019, 1, 1), None, None, start, history=histories)
    observation = Observation(
        "A", start.date(), "day", "UTC", start, start, 10, None, None, availability=availability
    )
    args = (
        "id",
        (start.date(), start.date() + timedelta(days=1)),
        (contract,),
        (observation,),
        (RolloverState("P", "A", ()),),
    )
    bundles = (Bundle(*args), Bundle(*args))
    declaration = UniverseDeclaration(
        products=["P"], rule=Rule("r", "1", None, None, None, "open_interest", None)
    )
    for bundle in bundles:
        assert resolve(declaration, bundle, cutoff=later) == reference.resolve(
            declaration, bundle, cutoff=later
        )
    histories["list_date"] = ((start, date(2018, 1, 1)),)
    for bundle in bundles:
        assert resolve(declaration, bundle, cutoff=later) == reference.resolve(
            declaration, bundle, cutoff=later
        )
    assert bundles[0]._resolution_indexes is not bundles[1]._resolution_indexes


def test_replaced_history_value_at_same_clock_changes_identity():
    start = datetime(2020, 1, 1, tzinfo=UTC)
    histories = {"list_date": ((start, date(2019, 1, 1)),)}
    contract = ContractRow("A", "P", "X", date(2019, 1, 1), None, None, start, history=histories)
    observation = Observation("A", start.date(), "day", "UTC", start, start, 10, None, None)
    bundle = Bundle(
        "id",
        (start.date(), start.date() + timedelta(days=1)),
        (contract,),
        (observation,),
        (RolloverState("P", "A", ()),),
    )
    declaration = UniverseDeclaration(
        products=["P"], rule=Rule("r", "1", None, None, None, "open_interest", None)
    )
    resolve(declaration, bundle, cutoff=start)
    histories["list_date"] = ((start, date(2018, 1, 1)),)
    assert resolve(declaration, bundle, cutoff=start) == reference.resolve(
        declaration, bundle, cutoff=start
    )
