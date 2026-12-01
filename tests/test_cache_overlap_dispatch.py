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


def test_overlapping_cache_candidates_are_preserved_without_selecting_newest(tmp_path):
    retained = tmp_path / "retained"
    retained.mkdir()
    provider = FixtureProvider(retained)
    provider.publish("a-old", [row("2024-01-02", 10)])
    provider.publish("z-new", [row("2024-01-02", 99)])
    result = cached_preflight(
        [cell("2024-01-02")],
        SourceSpec(provider),
        retained,
    )
    assert {r.revision.record.revision_id for r in result.revisions} == {"a-old", "z-new"}
    assert all(r.scope == frozenset({cell("2024-01-02")}) for r in result.revisions)
    assert provider.calls == []
