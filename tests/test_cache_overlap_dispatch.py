from datetime import date

import pytest
from test_preflight_cache_fixture import FixtureProvider, cell

from joseph_dal.preflight import SourceSpec
from joseph_dal.preflight_cache import cached_preflight


def row(day, value):
    return {"day": day, "symbol": "A", "close": value}


@pytest.mark.parametrize("equal", [False, True])
def test_acquired_overlap_is_scoped_to_gap_without_comparison(tmp_path, equal):
    retained = tmp_path / "retained"
    retained.mkdir()
    provider = FixtureProvider(retained)
    provider.publish("old", [row("2024-01-02", 10)])
    fresh = provider.publish(
        "fresh", [row("2024-01-02", 10 if equal else 99), row("2024-01-03", 11)]
    )
    # Keep the acquired revision outside discovery so its overlap cannot satisfy the cache.
    acquired = tmp_path / "acquired"
    fresh.rename(acquired)
    requests = []

    def acquire(gaps):
        requests.append(gaps)
        return [acquired]

    provider.acquire = acquire
    result = cached_preflight(
        [cell("2024-01-02"), cell("2024-01-03")],
        SourceSpec(provider),
        retained,
    )
    assert requests == [frozenset({cell("2024-01-03")})]
    assert [(r.revision.record.revision_id, r.scope) for r in result.revisions] == [
        ("old", frozenset({cell("2024-01-02")})),
        ("fresh", frozenset({cell("2024-01-03")})),
    ]


def test_current_week_is_not_reused(tmp_path):
    retained = tmp_path / "retained"
    retained.mkdir()
    provider = FixtureProvider(retained)
    provider.boundary = date(2024, 1, 15)
    provider.publish("old", [row("2024-01-02", 1), row("2024-01-15", 10)])
    fresh = provider.publish("fresh", [row("2024-01-15", 99), row("2024-01-16", 2)])
    acquired = tmp_path / "acquired"
    fresh.rename(acquired)
    requests = []
    provider.acquire = lambda gaps: requests.append(gaps) or [acquired]
    result = cached_preflight(
        [cell("2024-01-02"), cell("2024-01-15"), cell("2024-01-16")],
        SourceSpec(provider),
        retained,
    )
    assert requests == [frozenset({cell("2024-01-15"), cell("2024-01-16")})]
    assert [r.scope for r in result.revisions] == [
        frozenset({cell("2024-01-02")}),
        frozenset({cell("2024-01-15"), cell("2024-01-16")}),
    ]


def test_conflicting_overlapping_cache_candidates_fail_with_pin_ids(tmp_path):
    retained = tmp_path / "retained"
    retained.mkdir()
    provider = FixtureProvider(retained)
    provider.publish("a-old", [row("2024-01-02", 10)])
    provider.publish("z-new", [row("2024-01-02", 99)])
    with pytest.raises(ValueError, match="cache overlap conflict.*a-old.*z-new"):
        cached_preflight([cell("2024-01-02")], SourceSpec(provider), retained)
    assert provider.calls == []


def test_equal_overlap_reuses_disjoint_scopes(tmp_path):
    retained = tmp_path / "retained"
    retained.mkdir()
    provider = FixtureProvider(retained)
    provider.publish("one", [row("2024-01-02", 10)])
    provider.publish("two", [row("2024-01-02", 10), row("2024-01-03", 11)])
    result = cached_preflight([cell("2024-01-02"), cell("2024-01-03")], provider, retained)
    assert [(r.revision.record.revision_id, r.scope) for r in result.revisions] == [
        ("one", frozenset({cell("2024-01-02")})),
        ("two", frozenset({cell("2024-01-03")})),
    ]
    assert provider.calls == []


def test_uncomparable_overlap_fails_closed(tmp_path):
    retained = tmp_path / "retained"
    retained.mkdir()
    provider = FixtureProvider(retained)
    provider.publish("one", [row("2024-01-02", 10)])
    provider.publish("two", [row("2024-01-02", 10)])
    provider.iter_events = None
    with pytest.raises(ValueError, match="cache overlap conflict.*one.*two"):
        cached_preflight([cell("2024-01-02")], provider, retained)
    assert provider.calls == []


def test_missing_event_for_claimed_overlap_fails_closed(tmp_path):
    retained = tmp_path / "retained"
    retained.mkdir()
    provider = FixtureProvider(retained)
    provider.publish("one", [row("2024-01-02", 10)])
    provider.publish("two", [row("2024-01-02", 10)])
    original = provider.iter_events
    provider.iter_events = lambda reader, capability: (
        iter(()) if reader.record.revision_id == "two" else original(reader, capability)
    )
    with pytest.raises(ValueError, match="cache overlap conflict.*one.*two"):
        cached_preflight([cell("2024-01-02")], provider, retained)
    assert provider.calls == []


def test_conflict_outside_requested_scope_does_not_block(tmp_path):
    retained = tmp_path / "retained"
    retained.mkdir()
    provider = FixtureProvider(retained)
    provider.publish("one", [row("2024-01-02", 10), row("2024-01-03", 11)])
    provider.publish("two", [row("2024-01-02", 10), row("2024-01-03", 99)])
    result = cached_preflight([cell("2024-01-02")], provider, retained)
    assert len(result.revisions) == 1
    assert provider.calls == []


@pytest.mark.parametrize("broken", [False, True])
def test_overlap_uses_exact_scope_without_legacy_retry(tmp_path, broken):
    retained = tmp_path / "retained"
    retained.mkdir()
    provider = FixtureProvider(retained)
    provider.publish("one", [row("2024-01-02", 10), row("2024-01-03", 11)])
    provider.publish("two", [row("2024-01-02", 10), row("2024-01-03", 99)])
    scope = frozenset({cell("2024-01-02")})
    original = provider.iter_events
    opened = []
    closed = []
    legacy_calls = []

    def scoped(reader, capability, *, cells):
        name = reader.record.revision_id
        opened.append((name, capability, cells))
        try:
            for key, stamp, value in original(reader, capability):
                if broken and name == "two":
                    raise TypeError("scoped decoder failed")
                if key in cells:
                    yield key, stamp, value
        finally:
            closed.append(name)

    def legacy(*args):
        legacy_calls.append(args)
        raise AssertionError("legacy decoder called")

    provider.iter_events_scoped = scoped
    provider.iter_events = legacy
    if broken:
        with pytest.raises(ValueError, match="cache overlap conflict.*one.*two"):
            cached_preflight(scope, SourceSpec(provider), retained)
    else:
        result = cached_preflight(scope, SourceSpec(provider), retained)
        assert [(r.revision.record.revision_id, r.scope) for r in result.revisions] == [
            ("one", scope)
        ]
    assert opened == [("one", "daily", scope), ("two", "daily", scope)]
    assert sorted(closed) == ["one", "two"]
    assert legacy_calls == provider.calls == []


@pytest.mark.parametrize("change", [None, "order", "extra", "missing"])
def test_overlap_compares_per_cell_sequences_and_closes_early(tmp_path, change):
    retained = tmp_path / "retained"
    retained.mkdir()
    provider = FixtureProvider(retained)
    first = "2024-01-02"
    second = "2024-01-03"
    nan_row = row(first, {"adjusted": [float("nan"), 1]})
    other = row(first, 10)
    interleaved = row(second, 20)
    provider.publish("one", [nan_row, interleaved, other, other])
    tail = [nan_row, other, other]
    if change == "order":
        tail = [other, nan_row, other]
    elif change == "extra":
        tail.append(other)
    elif change == "missing":
        tail.pop()
    provider.publish("two", [interleaved, *tail])
    original = provider.iter_events
    closed = []
    drained = []

    def events(reader, capability, *, cells):
        name = reader.record.revision_id
        try:
            for key, stamp, value in original(reader, capability):
                if key in cells:
                    yield key, stamp, value
            drained.append(name)
        finally:
            closed.append(name)

    provider.iter_events_scoped = events
    scope = [cell(first), cell(second)]
    if change is None:
        assert len(cached_preflight(scope, provider, retained).revisions) == 1
    else:
        with pytest.raises(ValueError, match="cache overlap conflict.*one.*two"):
            cached_preflight(scope, provider, retained)
    assert sorted(closed) == sorted(["one", "two"] * (2 if change is None else 1))
    if change == "order":
        assert drained == []
    assert provider.calls == []


def test_overlap_does_not_retain_event_lists(tmp_path):
    retained = tmp_path / "retained"
    retained.mkdir()
    provider = FixtureProvider(retained)
    day = "2024-01-02"
    provider.publish("one", [row(day, 10)])
    provider.publish("two", [row(day, 10)])
    original = provider.iter_events
    previous = {"one": [], "two": []}

    class Value:
        def __init__(self, index):
            self.index = index

        def __eq__(self, other):
            return isinstance(other, Value) and self.index == other.index

    def events(reader, capability, *, cells):
        from weakref import ref

        assert cells == frozenset({cell(day)})
        history = previous[reader.record.revision_id]
        key, stamp, _ = next(original(reader, capability))
        for i in range(1_000):
            if len(history) == 4:
                assert history.pop(0)() is None
            value = Value(i)
            history.append(ref(value))
            yield key, stamp, value

    provider.iter_events_scoped = events
    result = cached_preflight([cell(day)], provider, retained)
    assert len(result.revisions) == 1
    assert all(len(history) == 4 for history in previous.values())
    assert all(reference() is None for history in previous.values() for reference in history)


def test_legacy_overlap_reads_each_revision_only_once(tmp_path):
    retained = tmp_path / "retained"
    retained.mkdir()
    provider = FixtureProvider(retained)
    rows = [row("2024-01-02", 10), row("2024-01-03", 11)]
    provider.publish("one", rows)
    provider.publish("two", list(reversed(rows)))
    original = provider.iter_events
    opened = []

    def legacy(reader, capability):
        opened.append(reader.record.revision_id)
        yield from original(reader, capability)

    provider.iter_events = legacy
    assert len(cached_preflight([cell(r["day"]) for r in rows], provider, retained).revisions) == 1
    assert opened == ["one", "two"]
    assert provider.calls == []


@pytest.mark.parametrize("scoped", [False, True])
@pytest.mark.parametrize(
    ("left", "right", "matches"),
    [(None, None, True), (None, 10, False), (10, None, False), (10, 10, True), (10, 99, False)],
)
def test_overlap_empty_and_nonempty_sequences(tmp_path, scoped, left, right, matches):
    retained = tmp_path / "retained"
    retained.mkdir()
    provider = FixtureProvider(retained)
    day = "2024-01-02"
    provider.publish("one", [row(day, 10)])
    provider.publish("two", [row(day, 10)])
    original = provider.iter_events
    values = {"one": left, "two": right}

    def events(reader, capability):
        value = values[reader.record.revision_id]
        if value is not None:
            for key, stamp, event in original(reader, capability):
                yield key, stamp, {**event, "close": value}

    provider.iter_events = events
    if scoped:

        def scoped_events(reader, capability, *, cells):
            yield from (event for event in events(reader, capability) if event[0] in cells)

        provider.iter_events_scoped = scoped_events
    if matches:
        assert len(cached_preflight([cell(day)], provider, retained).revisions) == 1
    else:
        with pytest.raises(ValueError, match="cache overlap conflict.*one.*two"):
            cached_preflight([cell(day)], provider, retained)
    assert provider.calls == []
