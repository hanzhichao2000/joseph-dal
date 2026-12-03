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
