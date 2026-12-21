from datetime import date
from pathlib import Path

import pytest

from joseph_dal.batch import _BatchSource
from joseph_dal.coverage import CoverageCell
from joseph_dal.preflight import GapError, SourceSpec, _preflight, preflight
from joseph_dal.row_provider import (
    CapabilitySchema,
    RowProviderError,
    RowProviderSpec,
    SchemaRegistry,
)
from joseph_dal.row_registration import register_row_provider
from joseph_dal.streaming import open_stream

CELL_A = CoverageCell("daily_bars", date(2024, 1, 2), "AAA")
CELL_B = CoverageCell("daily_bars", date(2024, 1, 3), "AAA")


def rows_for(cells):
    return [
        {
            "day": cell.day.isoformat(),
            "symbol": cell.symbol,
            "close": 10.0,
            "amount": 100.0,
            "known_at": None,
        }
        for cell in sorted(cells, key=lambda c: (c.day, c.symbol or ""))
    ]


def make_spec(**overrides):
    calls = []

    def fetch(cells):
        calls.append(frozenset(cells))
        return rows_for(cells)

    base = {
        "provider_id": "fixture",
        "capability_id": "daily_bars",
        "fields": ("close", "amount"),
        "pit_fields": ("close",),
        "cell_key": lambda row: CoverageCell(
            "daily_bars", date.fromisoformat(row["day"]), row["symbol"]
        ),
        "fetch": fetch,
    }
    base.update(overrides)
    return RowProviderSpec(**base), calls


def registry():
    reg = SchemaRegistry()
    reg.register(
        CapabilitySchema(
            capability_id="daily_bars",
            schema_version="1",
            fields=("close", "amount"),
            pit_fields=("close",),
        )
    )
    return reg


def acquire(tmp_path: Path, cells, spec=None):
    spec, calls = spec or make_spec()
    registration = register_row_provider(spec, registry=registry())
    source = _BatchSource(
        registration,
        registration.capabilities["daily_bars"],
        "local_first",
        tmp_path / "work",
        tmp_path / "target",
    )
    roots = list(source.acquire(frozenset(cells)))
    return registration, roots, calls


def spy_on_publication(monkeypatch):
    import sys

    from joseph_dal import publish, row_registration

    callers = []
    real = publish.publish_revision

    def spy(*args, **kwargs):
        callers.append(sys._getframe(1).f_globals["__name__"])
        return real(*args, **kwargs)

    monkeypatch.setattr(publish, "publish_revision", spy)
    monkeypatch.setattr(row_registration, "publish_revision", spy)
    return callers


def test_acquire_publishes_through_dal_and_reads_back(tmp_path, monkeypatch):
    callers = spy_on_publication(monkeypatch)
    registration, roots, calls = acquire(tmp_path, {CELL_A, CELL_B})
    assert calls == [frozenset({CELL_A, CELL_B})]
    assert len(roots) == 1
    assert callers == ["joseph_dal.row_registration"]
    provider = registration.provider

    result = preflight(
        {CELL_A, CELL_B},
        SourceSpec(provider, revisions=tuple(roots)),
        persist_manifest=False,
    )
    assert not result.gaps
    stream = open_stream(result.revisions, "daily_bars", provider)
    seen = []
    while stream.peek() is not None:
        seen.append(stream.next())
    assert len(seen) == 2
    assert {row["close"] for row in seen} == {10.0}


def test_coverage_and_scoped_reads(tmp_path):
    registration, roots, _ = acquire(tmp_path, {CELL_A, CELL_B})
    provider = registration.provider
    result = preflight(
        {CELL_A},
        SourceSpec(provider, revisions=tuple(roots)),
        persist_manifest=False,
    )
    admitted = result.revisions[0].revision
    coverage = provider.coverage(admitted)
    assert {CELL_A, CELL_B} <= set(coverage.cells)
    events = list(provider.iter_events_scoped(admitted, "daily_bars", cells=frozenset({CELL_A})))
    assert [cell for cell, _, _ in events] == [CELL_A]


def test_unrequested_cells_are_refused(tmp_path):
    spec, _ = make_spec(fetch=lambda cells: rows_for({CELL_A, CELL_B}))
    registration = register_row_provider(spec, registry=registry())
    with pytest.raises(RowProviderError, match="unrequested"):
        list(registration.provider().acquire(frozenset({CELL_A}), target_dir=tmp_path / "t1"))


def test_multiple_events_per_cell_survive_scoped_and_full_reads(tmp_path):
    (first,) = rows_for({CELL_A})
    second = {**first, "close": 20.0}
    spec, _ = make_spec(fetch=lambda cells: [first, second])
    registration, roots, _ = acquire(tmp_path, {CELL_A}, spec=(spec, []))
    result = preflight(
        {CELL_A}, SourceSpec(registration.provider, revisions=tuple(roots)), persist_manifest=False
    )
    revision = result.revisions[0].revision
    full = list(registration.provider.iter_events(revision, "daily_bars"))
    scoped = list(
        registration.provider.iter_events_scoped(revision, "daily_bars", cells=frozenset({CELL_A}))
    )
    assert full == scoped
    assert [row["close"] for _, _, row in full] == [10.0, 20.0]


def test_empty_fetch_publishes_nothing(tmp_path):
    spec, _ = make_spec(fetch=lambda cells: [])
    _, roots, _ = acquire(tmp_path, {CELL_A}, spec=(spec, []))
    assert roots == []


def test_requested_cell_missing_from_a_revision_fails_naming_it(tmp_path):
    spec, _ = make_spec(fetch=lambda cells: rows_for({CELL_A}))
    registration, _, _ = acquire(tmp_path, {CELL_A, CELL_B}, spec=(spec, []))
    source = _BatchSource(
        registration,
        registration.capabilities["daily_bars"],
        "local_first",
        tmp_path / "work2",
        tmp_path / "target",
        on_gap="reject",
    )
    with pytest.raises(GapError) as caught:
        _preflight({CELL_A, CELL_B}, source, tmp_path / "target", persist_manifest=False)
    assert caught.value.gaps == {CELL_B}
    assert "day=datetime.date(2024, 1, 3)" in str(caught.value)
    assert "AAA" in str(caught.value)


def test_multiple_events_keep_individual_missing_diagnostics(tmp_path):
    first = {**rows_for({CELL_A})[0], "close": None, "missing": ["close"]}
    second = {**rows_for({CELL_A})[0], "amount": None, "missing": ["amount"]}
    spec, _ = make_spec(fetch=lambda cells: [first, second])
    registration, roots, _ = acquire(tmp_path, {CELL_A}, spec=(spec, []))
    result = preflight(
        {CELL_A}, SourceSpec(registration.provider, revisions=tuple(roots)), persist_manifest=False
    )
    revision = result.revisions[0].revision
    events = list(registration.provider.iter_events(revision, "daily_bars"))
    assert [row["missing"] for _, _, row in events] == [["close"], ["amount"]]


def test_attested_empty_cells_are_published_and_admitted(tmp_path):
    spec, _ = make_spec(fetch=lambda cells: rows_for({CELL_A}))
    registration = register_row_provider(
        spec, registry=registry(), covered_empty=lambda demand, rows: {CELL_B}
    )
    roots = list(registration.provider().acquire(frozenset({CELL_A, CELL_B}), target_dir=tmp_path))
    result = preflight(
        {CELL_A, CELL_B},
        SourceSpec(registration.provider, revisions=tuple(roots)),
        persist_manifest=False,
    )
    revision = result.revisions[0].revision
    assert registration.provider.covered_empty(revision) == {CELL_B}
    source = _BatchSource(
        registration,
        registration.capabilities["daily_bars"],
        "local_first",
        tmp_path / "work",
        tmp_path,
    )
    assert source.covered_empty(revision) == {CELL_B}
    assert [cell for cell, _, _ in registration.provider.iter_events(revision, "daily_bars")] == [
        CELL_A
    ]


def test_empty_attestation_must_be_requested_and_disjoint_from_rows(tmp_path):
    spec, _ = make_spec(fetch=lambda cells: rows_for({CELL_A}))
    for empty in ({CELL_A}, {CELL_B}):
        registration = register_row_provider(
            spec, registry=registry(), covered_empty=lambda demand, rows, empty=empty: empty
        )
        with pytest.raises(RowProviderError, match="empty"):
            list(registration.provider().acquire(frozenset({CELL_A}), target_dir=tmp_path))


def test_all_empty_revision_is_admitted(tmp_path):
    spec, _ = make_spec(fetch=lambda cells: [])
    registration = register_row_provider(
        spec, registry=registry(), covered_empty=lambda demand, rows: demand
    )
    roots = list(registration.provider().acquire(frozenset({CELL_A}), target_dir=tmp_path))
    result = preflight(
        {CELL_A}, SourceSpec(registration.provider, revisions=tuple(roots)), persist_manifest=False
    )
    revision = result.revisions[0].revision
    assert registration.provider.covered_empty(revision) == {CELL_A}
    assert list(registration.provider.iter_events(revision, "daily_bars")) == []


def test_multiple_timestamped_events_in_one_cell(tmp_path):
    from datetime import UTC, datetime

    reg = SchemaRegistry()
    reg.register(CapabilitySchema("daily_bars", "1", ("bar_timestamp", "close")))
    stamps = [datetime(2024, 1, 2, 9, 30, tzinfo=UTC), datetime(2024, 1, 2, 9, 35, tzinfo=UTC)]
    spec, _ = make_spec(
        fields=("bar_timestamp", "close"),
        pit_fields=(),
        fetch=lambda cells: [
            {"day": "2024-01-02", "symbol": "AAA", "bar_timestamp": stamp, "close": 1.0}
            for stamp in stamps
        ],
    )
    registration = register_row_provider(spec, registry=reg)
    roots = tuple(registration.provider().acquire(frozenset({CELL_A}), target_dir=tmp_path))
    result = preflight(
        {CELL_A}, SourceSpec(registration.provider, revisions=roots), persist_manifest=False
    )
    revision = result.revisions[0].revision
    full = list(registration.provider.iter_events(revision, "daily_bars"))
    scoped = list(
        registration.provider.iter_events_scoped(revision, "daily_bars", cells=frozenset({CELL_A}))
    )
    assert full == scoped
    assert [row["bar_timestamp"] for _, _, row in full] == stamps
