import json
from datetime import UTC, date, datetime

from joseph_dal.batch import select_preflight
from joseph_dal.coverage import CoverageCell
from joseph_dal.journal import RequestJournal
from joseph_dal.preflight import SourceSpec, preflight
from joseph_dal.row_provider import RowProviderSpec
from joseph_dal.row_registration import register_row_provider
from joseph_dal.schemas import default_registry

DAY1 = date(2024, 1, 2)
DAY2 = date(2024, 1, 3)
DAY3 = date(2024, 1, 4)
STAMP = datetime(2024, 1, 2, 7, 0, tzinfo=UTC)


def _row(cell, *, close=10.0):
    row = {
        "day": cell.day.isoformat(),
        "symbol": cell.symbol,
        "timestamp": STAMP,
        "known_at": STAMP,
        "open": 10.0,
        "high": 10.0,
        "low": 10.0,
        "close": close,
        "volume": 5.0,
    }
    if close is None:
        row["missing"] = ["close"]
    return row


def _registration(fetch):
    spec = RowProviderSpec(
        provider_id="plan-fixture",
        capability_id="spot-bar",
        fields=("open", "high", "low", "close", "volume"),
        pit_fields=(),
        cell_key=lambda row: CoverageCell(
            "spot-bar", date.fromisoformat(row["day"]), row["symbol"]
        ),
        fetch=fetch,
    )
    return {spec.provider_id: register_row_provider(spec, registry=default_registry())}


def _run(cells, registrations, tmp_path, name):
    return select_preflight(
        cells,
        ["plan-fixture"],
        registrations,
        work_dir=tmp_path / name,
        cache_dir=tmp_path / "cache",
    )[1]


def _stage(plan, name):
    return next(stage for stage in plan["stages"] if stage["stage"] == name)


def test_cold_partial_and_warm_plans_ask_only_for_gaps(tmp_path):
    calls = []

    def fetch(cells):
        calls.append(frozenset(cells))
        return [_row(cell) for cell in cells]

    registrations = _registration(fetch)
    c1 = CoverageCell("spot-bar", DAY1, "AAA")
    c2 = CoverageCell("spot-bar", DAY2, "AAA")
    c3 = CoverageCell("spot-bar", DAY3, "BBB")

    cold = _run([c1, c2], registrations, tmp_path, "cold").manifest["gap_plan"]
    assert cold["cache_state"] == "cold"
    assert (cold["demand_cells"], cold["cached_cells"], cold["batches"]) == (2, 0, 1)
    assert _stage(cold, "initial") == {
        "stage": "initial",
        "cells": 2,
        "symbols": 1,
        "days": 2,
        "batches": 1,
    }
    assert _stage(cold, "field_gap_requery")["batches"] == 0

    partial = _run([c1, c2, c3], registrations, tmp_path, "partial").manifest["gap_plan"]
    assert partial["cache_state"] == "partial"
    assert (partial["demand_cells"], partial["cached_cells"], partial["batches"]) == (3, 2, 1)
    assert _stage(partial, "initial")["cells"] == 1
    assert calls[-1] == {c3}

    before = len(calls)
    warm = _run([c1, c2, c3], registrations, tmp_path, "warm").manifest["gap_plan"]
    assert len(calls) == before
    assert warm["cache_state"] == "warm"
    assert warm["batches"] == 0
    assert all(stage["batches"] == 0 for stage in warm["stages"])
    assert _stage(warm, "initial")["cells"] == 0


def test_field_gap_stage_is_bounded_to_gap_cells(tmp_path):
    calls = []

    def fetch(cells):
        calls.append(frozenset(cells))
        first = len(calls) == 2
        return [_row(cell, close=None if first and cell.day == DAY2 else 10.0) for cell in cells]

    registrations = _registration(fetch)
    c1 = CoverageCell("spot-bar", DAY1, "AAA")
    c2 = CoverageCell("spot-bar", DAY2, "AAA")
    _run([c1], registrations, tmp_path, "seed")

    plan = _run([c1, c2], registrations, tmp_path, "mixed").manifest["gap_plan"]
    assert calls[1:] == [{c2}, {c2}]
    assert plan["cache_state"] == "partial"
    assert plan["batches"] == 2
    assert _stage(plan, "initial")["cells"] == 1
    requery = _stage(plan, "field_gap_requery")
    assert (requery["cells"], requery["field_gap_entries"], requery["batches"]) == (1, 1, 1)


def test_gap_plan_manifest_replays_and_keeps_journal_keys(tmp_path):
    def fetch(cells):
        return [_row(cell) for cell in cells]

    registrations = _registration(fetch)
    cell = CoverageCell("spot-bar", DAY1, "AAA")
    result = _run([cell], registrations, tmp_path, "work")
    on_disk = json.loads((tmp_path / "work" / "manifest.json").read_text())
    assert on_disk["gap_plan"] == result.manifest["gap_plan"]

    provider = registrations["plan-fixture"].provider()
    replayed = preflight({cell}, SourceSpec(provider, manifest=on_disk), persist_manifest=False)
    assert replayed.manifest["status"] == "success"
    assert replayed.manifest["gap_plan"]["batches"] == 0

    drifted = dict(on_disk, status="partial")
    try:
        preflight({cell}, SourceSpec(provider, manifest=drifted), persist_manifest=False)
    except ValueError as exc:
        assert "invalid replay manifest" in str(exc)
    else:
        raise AssertionError("status drift must still be rejected")

    events = RequestJournal(tmp_path / "work" / "journal.jsonl").events()
    assert events
    assert all("gap_plan" not in event for event in events)
