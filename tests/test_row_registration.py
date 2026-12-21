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


def test_unrequested_and_duplicate_cells_are_refused(tmp_path):
    spec, _ = make_spec(fetch=lambda cells: rows_for({CELL_A, CELL_B}))
    registration = register_row_provider(spec, registry=registry())
    with pytest.raises(RowProviderError, match="unrequested"):
        list(registration.provider().acquire(frozenset({CELL_A}), target_dir=tmp_path / "t1"))

    def duplicated(cells):
        rows = rows_for({CELL_A})
        return rows + rows

    spec2, _ = make_spec(fetch=duplicated)
    registration2 = register_row_provider(spec2, registry=registry())
    with pytest.raises(RowProviderError, match="duplicate"):
        list(registration2.provider().acquire(frozenset({CELL_A}), target_dir=tmp_path / "t2"))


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


def test_identical_rows_under_distinct_source_pins_coexist(tmp_path):
    from joseph_dal.verify import admit_receipt_file

    published = {}
    for identity in ("mapping-a", "mapping-b"):
        reg, [root], _ = acquire(tmp_path, {CELL_A}, make_spec(source_identity=identity))
        published[identity] = reg.provider, root, admit_receipt_file(root, "receipt.json").record
    assert len({root for _, root, _ in published.values()}) == 2
    for identity, (provider, root, pin) in published.items():
        admitted = admit_receipt_file(root, "receipt.json", pin)
        assert pin.source == identity
        assert provider.compatible(admitted)
        assert [cell for cell, _, _ in provider.iter_events(admitted, "daily_bars")] == [CELL_A]


def test_cache_reacquires_when_requested_fields_expand(tmp_path):
    from joseph_dal.batch import select_preflight

    def run(fields):
        spec, calls = make_spec(fields=fields)
        registration = register_row_provider(spec, registry=registry())
        _, result = select_preflight(
            {CELL_A},
            ["fixture"],
            {"fixture": registration},
            work_dir=tmp_path / "work",
            cache_dir=tmp_path / "cache",
        )
        [item] = result.revisions
        return item.revision, registration.provider, calls

    narrow, reader, _ = run(("close",))
    wide, provider, calls = run(("close", "amount"))
    assert not provider.compatible(narrow)
    assert reader.compatible(wide)
    assert calls == [frozenset({CELL_A})]
    [(_, _, row)] = provider.iter_events(wide, "daily_bars")
    assert row["amount"] == 100
    assert not run(("close", "amount"))[2]
