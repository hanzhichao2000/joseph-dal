from datetime import UTC, date, datetime, timedelta

import pytest

from joseph_dal.coverage import CoverageCell
from joseph_dal.preflight import SourceSpec, preflight
from joseph_dal.row_provider import RowProviderError, RowProviderSpec
from joseph_dal.row_registration import register_row_provider
from joseph_dal.schemas import default_registry
from joseph_dal.streaming import open_stream

DAY = date(2024, 1, 2)
CLOCK = datetime(2024, 1, 2, 15, tzinfo=UTC)
CELL = CoverageCell("corporate-action", DAY, "X")


def event(event_id, **changes):
    return {
        "day": DAY.isoformat(),
        "symbol": "X",
        "event_id": event_id,
        "event_type": "dividend",
        "publication_date": DAY.isoformat(),
        "cash_dividend": 1.0,
        "timestamp": CLOCK,
        "known_at": CLOCK,
        **changes,
    }


def spec(rows):
    return RowProviderSpec(
        "fixture",
        "corporate-action",
        ("event_id", "event_type", "publication_date", "cash_dividend"),
        ("event_type", "publication_date", "cash_dividend"),
        lambda row: CoverageCell("corporate-action", date.fromisoformat(row["day"]), row["symbol"]),
        lambda cells: rows,
    )


def test_events_are_separate_multiple_and_cutoff_scoped(tmp_path):
    provider = register_row_provider(
        spec([event("one"), event("two")]), registry=default_registry()
    ).provider
    (root,) = provider().acquire(frozenset({CELL}), target_dir=tmp_path)
    result = preflight({CELL}, SourceSpec(provider, revisions=(root,)), persist_manifest=False)
    with pytest.raises(ValueError, match="cutoff"):
        open_stream(result.revisions, "corporate-action", provider)
    before = open_stream(
        result.revisions, "corporate-action", provider, cutoff=CLOCK - timedelta(microseconds=1)
    )
    assert before.peek() is None
    at = open_stream(result.revisions, "corporate-action", provider, cutoff=CLOCK)
    assert [at.next()["event_id"], at.next()["event_id"]] == ["one", "two"]
    assert at.peek() is None
    bar_cell = CoverageCell("spot-bar", DAY, "X")
    bar_spec = RowProviderSpec(
        "fixture-bar",
        "spot-bar",
        ("close",),
        ("close",),
        lambda row: bar_cell,
        lambda cells: [{"day": DAY.isoformat(), "symbol": "X", "close": 12.0, "known_at": CLOCK}],
    )
    bar_provider = register_row_provider(bar_spec, registry=default_registry()).provider
    (bar_root,) = bar_provider().acquire(frozenset({bar_cell}), target_dir=tmp_path)
    bars = preflight(
        {bar_cell}, SourceSpec(bar_provider, revisions=(bar_root,)), persist_manifest=False
    )
    bar_stream = open_stream(bars.revisions, "spot-bar", bar_provider)
    assert bar_stream.next()["close"] == 12.0
    assert bar_stream.peek() is None
    with pytest.raises(ValueError, match="identity mismatch"):
        preflight(
            {CoverageCell("spot-bar", DAY, "X")},
            SourceSpec(provider, revisions=(root,)),
            persist_manifest=False,
        )


@pytest.mark.parametrize(
    "changes",
    [
        {"known_at": None},
        {"timestamp": None},
        {"timestamp": CLOCK - timedelta(seconds=1)},
        {"publication_date": "2024-01-03"},
        {"known_at": datetime(2024, 1, 2, 15)},
    ],
)
def test_event_without_trustworthy_clock_is_refused_before_publication(tmp_path, changes):
    provider = register_row_provider(
        spec([event("one", **changes)]), registry=default_registry()
    ).provider
    with pytest.raises(RowProviderError, match="publication_date|timestamp"):
        list(provider().acquire(frozenset({CELL}), target_dir=tmp_path))
    assert not list(tmp_path.iterdir())


def test_duplicate_event_identity_is_refused(tmp_path):
    provider = register_row_provider(
        spec([event("same"), event("same")]), registry=default_registry()
    ).provider
    with pytest.raises(RowProviderError, match="duplicate"):
        list(provider().acquire(frozenset({CELL}), target_dir=tmp_path))


def test_memory_path_fails_closed_without_cutoff_support():
    from joseph_dal.memory_batch import admit_memory
    from joseph_dal.row_registration import RowMemorySource

    row_spec = spec([event("one")])
    registration = register_row_provider(row_spec, registry=default_registry())
    source = RowMemorySource(row_spec, registration.capabilities["corporate-action"])
    with pytest.raises(ValueError, match="cutoff-aware"):
        admit_memory({CELL}, source)
