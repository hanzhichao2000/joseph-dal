"""In-memory Batch admission: complete coverage, ordered events and no persisted file."""

from __future__ import annotations

from datetime import UTC, date, datetime
from types import ModuleType

import pytest

from joseph_dal import (
    CapabilityDeclaration,
    CoverageCell,
    ProviderDiscoveryError,
    admit_memory,
    discover_batch_providers,
    select_preflight,
)
from joseph_dal.preflight import GapError

DECLARATION = CapabilityDeclaration(
    capability_id="daily_bars",
    source="fake",
    schema_version="fake-memory-v1",
    history_mode="by_date",
)
A, B = date(2024, 1, 2), date(2024, 1, 3)


class FakeSource:
    provider_id = "fake"
    declaration = DECLARATION
    availability = "assumed_session_close"

    def __init__(self, rows):
        self._rows = rows

    def rows(self, demand):
        yield from self._rows


def _cells(*days, symbol="X"):
    return frozenset(CoverageCell("daily_bars", day, symbol) for day in days)


def _close(day):
    return datetime(2024, day.month, day.day, 21, tzinfo=UTC)


def _row(day, symbol="X", close=10.0):
    return {"day": day.isoformat(), "symbol": symbol, "close": close}


def test_complete_demand_yields_ordered_events_and_a_digest_only_record(tmp_path):
    source = FakeSource(
        [
            (CoverageCell("daily_bars", B, "X"), _close(B), _row(B, close=11.0)),
            (CoverageCell("daily_bars", A, "X"), _close(A), _row(A)),
        ]
    )
    result = admit_memory(_cells(A, B), source)
    assert [(stamp, row["close"]) for stamp, row in result.events()] == [
        (_close(A), 10.0),
        (_close(B), 11.0),
    ]
    revision = result.revisions[0]
    assert revision.provider == "fake" and revision.scope == _cells(A, B)
    assert revision.record.files == () and len(revision.record.revision_id) == 64
    assert revision.record.content_digest == revision.record.revision_id
    assert revision.record.window is not None
    assert (revision.record.window.start, revision.record.window.end) == (A, B)
    manifest = result.manifest
    assert manifest["mode"] == "memory" and manifest["status"] == "success"
    assert manifest["availability"] == "assumed_session_close"
    assert manifest["revisions"][0]["record"]["revision_id"] == revision.record.revision_id
    assert manifest["rows"] == 2 and result.journal == [] and not result.gaps
    assert (
        result.revisions[0].record.revision_id
        != admit_memory(
            _cells(A, B),
            FakeSource(
                [
                    (CoverageCell("daily_bars", A, "X"), _close(A), _row(A, close=9.0)),
                    (CoverageCell("daily_bars", B, "X"), _close(B), _row(B, close=11.0)),
                ]
            ),
        )
        .revisions[0]
        .record.revision_id
    )
    assert list(tmp_path.iterdir()) == []


def test_missing_cell_reports_a_gap_like_file_preflight():
    source = FakeSource([(CoverageCell("daily_bars", A, "X"), _close(A), _row(A))])
    with pytest.raises(GapError) as error:
        admit_memory(_cells(A, B), source)
    assert error.value.gaps == _cells(B)


@pytest.mark.parametrize(
    "rows, demand, message",
    [
        (
            [
                (CoverageCell("daily_bars", A, "X"), _close(A), _row(A)),
                (CoverageCell("daily_bars", A, "X"), _close(A), _row(A)),
            ],
            _cells(A),
            "duplicate",
        ),
        (
            [(CoverageCell("daily_bars", A, "Y"), _close(A), _row(A, "Y"))],
            _cells(A),
            "undemanded",
        ),
        (
            [(CoverageCell("daily_bars", A, "X"), datetime(2024, 1, 2, 21), _row(A))],
            _cells(A),
            "UTC",
        ),
        (
            [(CoverageCell("daily_bars", A, "X"), _close(A), _row(A, symbol="Y"))],
            _cells(A),
            "symbol",
        ),
        (
            [(CoverageCell("daily_bars", A, "X"), _close(A), _row(B))],
            _cells(A),
            "date",
        ),
    ],
)
def test_invalid_source_rows_are_rejected(rows, demand, message):
    with pytest.raises(ValueError, match=message):
        admit_memory(demand, FakeSource(rows))


def test_source_without_availability_assumption_is_rejected():
    class Unlabelled(FakeSource):
        availability = ""

    with pytest.raises(ValueError, match="availability assumption"):
        admit_memory(_cells(A), Unlabelled([]))


def test_empty_or_mixed_demand_is_rejected():
    with pytest.raises(ValueError, match="nonempty"):
        admit_memory(set(), FakeSource([]))
    with pytest.raises(ValueError, match="capability"):
        admit_memory({CoverageCell("trading_calendar", A, None)}, FakeSource([]))


def test_discovery_refuses_an_in_memory_declaration_without_sources():
    class Declared:
        provider_id = "declared"
        transports = ("live",)
        capabilities = (DECLARATION,)
        memory_batch = True

    module = ModuleType("declared")
    module.DAL_PROVIDERS = {"declared": Declared}
    with pytest.raises(ProviderDiscoveryError, match="in-memory"):
        discover_batch_providers([module])
    Declared.memory_batch = "yes"
    with pytest.raises(ProviderDiscoveryError, match="in-memory"):
        discover_batch_providers([module])


def test_file_preflight_refuses_an_in_memory_provider(tmp_path):
    class Memory:
        provider_id = "memory"
        transports = ("live",)
        replay_policy = "idempotent_refetch"
        capabilities = (DECLARATION,)
        memory_batch = True

        def memory_sources(self, capability, settings):
            return FakeSource([])

    module = ModuleType("memory")
    module.DAL_PROVIDERS = {"memory": Memory}
    providers = discover_batch_providers([module])
    assert providers["memory"].memory_batch is True
    with pytest.raises(ProviderDiscoveryError, match="memory only"):
        select_preflight(
            _cells(A), ["memory"], providers, work_dir=tmp_path, cache_dir=tmp_path / "cache"
        )
    assert list(tmp_path.iterdir()) == []


def test_memory_identity_distinguishes_typed_payload_and_isolates_mutation():
    cell = next(iter(_cells(A)))
    stamp = _close(A)
    moment = datetime(2024, 1, 2, 12, tzinfo=UTC)

    def admit(value):
        row = {**_row(A), "extra": value}
        return admit_memory({cell}, FakeSource([(cell, stamp, row)]))

    assert (
        admit(moment).revisions[0].record.revision_id
        != admit(str(moment)).revisions[0].record.revision_id
    )
    assert (
        admit((1, 2)).revisions[0].record.revision_id
        != admit([1, 2]).revisions[0].record.revision_id
    )
    nested = {"items": [{"value": 1}]}
    result = admit(nested)
    digest = result.revisions[0].record.revision_id
    nested["items"][0]["value"] = 2
    first = next(result.events())[1]
    assert first["extra"]["items"][0]["value"] == 1
    first["extra"]["items"][0]["value"] = 3
    assert next(result.events())[1]["extra"]["items"][0]["value"] == 1
    exposed = result.rows
    exposed[0][1]["extra"]["items"][0]["value"] = 4
    assert result.rows[0][1]["extra"]["items"][0]["value"] == 1
    assert result.revisions[0].record.revision_id == digest


def test_nan_memory_identity_round_trips_and_differs_from_string():
    import math

    cell = next(iter(_cells(A)))
    stamp = _close(A)

    def admit(value):
        return admit_memory({cell}, FakeSource([(cell, stamp, {**_row(A), "extra": value})]))

    result = admit(float("nan"))
    assert (
        result.revisions[0].record.revision_id
        == admit(float("nan")).revisions[0].record.revision_id
    )
    assert result.revisions[0].record.revision_id != admit("nan").revisions[0].record.revision_id
    assert result.revisions[0].record.revision_id != admit(None).revisions[0].record.revision_id
    assert (
        result.revisions[0].record.revision_id
        != admit(["nan", None]).revisions[0].record.revision_id
    )
    assert result.revisions[0].record.revision_id != admit(0.0).revisions[0].record.revision_id
    assert math.isnan(next(result.events())[1]["extra"])
