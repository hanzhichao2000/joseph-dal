from __future__ import annotations

import json
from datetime import date

import pytest
from test_export import calendar_provider, make_row_provider, providers_map

from joseph_dal.coverage import CoverageCell
from joseph_dal.exceptions import DalHostError
from joseph_dal.export import export_window

CAL_SOURCE = {"trading-calendar": ["fixture-cal"]}


def test_second_run_makes_zero_dispatches_for_closed_week_cells(tmp_path):
    bars = make_row_provider("fix-bars", "spot-bar")
    cal = calendar_provider()
    providers = providers_map(bars, cal)
    kwargs = {
        "start": date(2024, 1, 2),
        "end": date(2024, 2, 2),
        "symbols": ["AAA"],
        "providers": providers,
        "sources": CAL_SOURCE,
        "lake_dir": tmp_path / "lake",
    }
    export_window("fix-bars", "spot-bar", **kwargs)
    bars.calls.clear()
    cal.calls.clear()

    manifest = export_window("fix-bars", "spot-bar", **kwargs)
    assert bars.calls == [] and cal.calls == []
    assert all(chunk["status"] == "success" for chunk in manifest["chunks"])
    for chunk in manifest["chunks"]:
        counters = chunk["source_counters"]
        assert counters["attempts"] == 0
        assert counters["dispatches"] == 0
        assert counters["measured"] is True
        assert chunk["host_counters"]["dispatch_attempts"] == 0


def test_resume_after_third_chunk_failure(tmp_path):
    fail = {"enabled": True}

    def flaky_fetch(cells):
        days = {c.day for c in cells if c.day is not None}
        if fail["enabled"] and date(2024, 3, 1) in days:
            raise DalHostError("injected third chunk failure")
        bars.calls.append(frozenset(cells))
        from joseph_dal.counters import report_transport_attempt

        report_transport_attempt("spot-bar", "ok", "initial", len(cells))
        return [
            {
                "day": c.day.isoformat(),
                "symbol": c.symbol,
                "close": 10.0,
                "amount": 1.0,
                "known_at": c.day.isoformat() + "T00:00:00+00:00",
            }
            for c in cells
        ]

    bars = make_row_provider("fix-bars", "spot-bar", fetch=flaky_fetch)
    cal = calendar_provider()
    providers = providers_map(bars, cal)
    lake = tmp_path / "lake"
    kwargs = {
        "start": date(2024, 1, 1),
        "end": date(2024, 5, 31),
        "symbols": ["AAA"],
        "providers": providers,
        "sources": CAL_SOURCE,
        "lake_dir": lake,
    }
    with pytest.raises((ValueError, DalHostError), match="failed acquisition"):
        export_window("fix-bars", "spot-bar", **kwargs)

    saved = json.loads((lake / "export-manifest.json").read_text())
    by_start = {c["window"]["start"]: c for c in saved["chunks"]}
    assert by_start["2024-01-01"]["status"] == "success"
    assert by_start["2024-02-01"]["status"] == "success"
    assert by_start["2024-03-01"]["status"] == "failure"

    fail["enabled"] = False
    bars.calls.clear()
    manifest = export_window("fix-bars", "spot-bar", **kwargs)
    assert {c["window"]["start"] for c in manifest["chunks"]} == {
        "2024-01-01",
        "2024-02-01",
        "2024-03-01",
        "2024-04-01",
        "2024-05-01",
    }
    assert all(c["status"] == "success" for c in manifest["chunks"])
    fetched_days = {c.day for call in bars.calls for c in call}
    assert fetched_days
    assert min(fetched_days) >= date(2024, 3, 1)
    resumed = {
        c["window"]["start"]: c
        for c in manifest["chunks"]
        if c["window"]["start"] in ("2024-01-01", "2024-02-01")
    }
    for chunk in resumed.values():
        assert chunk["source_counters"]["attempts"] == 0
        assert chunk["source_counters"]["measured"] is True
    persisted = json.loads((lake / "export-manifest.json").read_text())
    assert persisted == manifest


def test_stale_failed_chunk_replaced_and_readable_on_identical_resume(tmp_path):
    from joseph_dal.export import EXPORT_MANIFEST_NAME, read_export

    fail = {"enabled": True}

    def flaky_fetch(cells):
        days = {c.day for c in cells if c.day is not None}
        if fail["enabled"] and any(d.month == 2 for d in days):
            raise DalHostError("stale february failure")
        bars.calls.append(frozenset(cells))
        from joseph_dal.counters import report_transport_attempt

        report_transport_attempt("spot-bar", "ok", "initial", len(cells))
        return [
            {
                "day": c.day.isoformat(),
                "symbol": c.symbol,
                "close": 12.0,
                "amount": 3.0,
                "known_at": c.day.isoformat() + "T00:00:00+00:00",
            }
            for c in cells
        ]

    bars = make_row_provider("fix-bars", "spot-bar", fetch=flaky_fetch)
    cal = calendar_provider()
    providers = providers_map(bars, cal)
    lake = tmp_path / "lake"
    kwargs = {
        "start": date(2024, 1, 2),
        "end": date(2024, 3, 5),
        "symbols": ["AAA"],
        "providers": providers,
        "sources": CAL_SOURCE,
        "lake_dir": lake,
    }
    with pytest.raises(DalHostError, match="failed acquisition"):
        export_window("fix-bars", "spot-bar", **kwargs)
    failed_doc = json.loads((lake / EXPORT_MANIFEST_NAME).read_text())
    statuses = {c["window"]["start"]: c["status"] for c in failed_doc["chunks"]}
    assert statuses.get("2024-02-01") == "failure"

    fail["enabled"] = False
    resumed = export_window("fix-bars", "spot-bar", **kwargs)
    assert resumed == json.loads((lake / EXPORT_MANIFEST_NAME).read_text())
    assert all(c["status"] == "success" for c in resumed["chunks"])
    assert len(resumed["chunks"]) == 3
    rows = read_export(resumed, providers, work_dir=tmp_path / "readback")
    assert rows and all(r["close"] == 12.0 for r in rows)

    # A narrower re-run of the same request is refused before data access.
    bars.calls.clear()
    cal.calls.clear()
    with pytest.raises(DalHostError, match="window"):
        export_window("fix-bars", "spot-bar", **{**kwargs, "end": date(2024, 2, 15)})
    assert bars.calls == [] and cal.calls == []


def test_keyboard_interrupt_leaves_incomplete_manifest_refused_by_read_export(tmp_path):
    from joseph_dal.export import EXPORT_MANIFEST_NAME, read_export

    bars = make_row_provider("fix-bars", "spot-bar")
    cal = calendar_provider()
    providers = providers_map(bars, cal)
    lake = tmp_path / "lake"
    original_fetch = bars.registration.provider.row_spec.fetch

    def interrupt_second(cells):
        if any(c.day is not None and c.day.month == 2 for c in cells):
            raise KeyboardInterrupt
        return original_fetch(cells)

    # Patch fetch through a fresh spec with identical provider id and fields.
    from dataclasses import replace

    new_spec = replace(bars.registration.provider.row_spec, fetch=interrupt_second)
    from joseph_dal.row_registration import register_row_provider
    from joseph_dal.schemas import default_registry

    reg = register_row_provider(
        new_spec, registry=default_registry(), week=lambda: date(2024, 7, 1)
    )
    providers["fix-bars"] = reg

    with pytest.raises(KeyboardInterrupt):
        export_window(
            "fix-bars",
            "spot-bar",
            start=date(2024, 1, 31),
            end=date(2024, 2, 1),
            symbols=["AAA"],
            providers=providers,
            sources=CAL_SOURCE,
            lake_dir=lake,
        )

    manifest_path = lake / EXPORT_MANIFEST_NAME
    saved = json.loads(manifest_path.read_text())
    assert saved["status"] == "incomplete"
    assert len(saved["chunks"]) == 1
    assert saved["chunks"][0]["status"] == "success"
    assert saved["chunks"][0]["window"] == {"start": "2024-01-31", "end": "2024-01-31"}
    with pytest.raises((ValueError, DalHostError)):
        read_export(manifest_path, providers, work_dir=tmp_path / "rb1")
    with pytest.raises((ValueError, DalHostError)):
        read_export(saved, providers, work_dir=tmp_path / "rb2")


def test_all_nontrading_window_writes_complete_empty_manifest(tmp_path):
    from joseph_dal.export import EXPORT_MANIFEST_NAME, read_export

    bars = make_row_provider("fix-bars", "spot-bar")
    cal = calendar_provider(holidays={date(2024, 1, 2), date(2024, 1, 3)})
    providers = providers_map(bars, cal)
    lake = tmp_path / "lake"
    doc = export_window(
        "fix-bars",
        "spot-bar",
        start=date(2024, 1, 2),
        end=date(2024, 1, 3),
        symbols=["AAA"],
        providers=providers,
        sources=CAL_SOURCE,
        lake_dir=lake,
    )
    path = lake / EXPORT_MANIFEST_NAME
    assert path.is_file()
    on_disk = json.loads(path.read_text())
    assert on_disk == doc
    assert on_disk["status"] == "complete"
    assert on_disk["chunks"] == []
    assert read_export(on_disk, providers, work_dir=tmp_path / "rb") == []
    assert read_export(path, providers, work_dir=tmp_path / "rb2") == []
    assert bars.calls == []


def test_current_week_calendar_correction_removes_stale_chunk(tmp_path):
    from joseph_dal.export import EXPORT_MANIFEST_NAME, read_export
    from joseph_dal.row_registration import register_row_provider
    from joseph_dal.schemas import default_registry

    cal_state = {date(2024, 7, 1): True}

    def cal_fetch(cells):
        cal_calls.append(frozenset(cells))
        return [
            {
                "day": c.day.isoformat(),
                "symbol": None,
                "is_trading": cal_state.get(c.day, c.day.weekday() < 5),
                "known_at": c.day.isoformat() + "T00:00:00+00:00",
            }
            for c in cells
            if c.day is not None
        ]

    from joseph_dal.row_provider import RowProviderSpec

    cal_spec = RowProviderSpec(
        provider_id="fixture-cal",
        capability_id="trading-calendar",
        fields=("is_trading",),
        pit_fields=(),
        cell_key=lambda row: CoverageCell("trading-calendar", date.fromisoformat(row["day"]), None),
        fetch=cal_fetch,
    )
    cal_calls = []
    cal_reg = register_row_provider(
        cal_spec, registry=default_registry(), week=lambda: date(2024, 7, 1)
    )
    bars = make_row_provider("fix-bars", "spot-bar", week=lambda: date(2024, 7, 1))
    providers = {"fix-bars": bars.registration, "fixture-cal": cal_reg}
    lake = tmp_path / "lake"
    kwargs = {
        "start": date(2024, 7, 1),
        "end": date(2024, 7, 1),
        "symbols": ["AAA"],
        "providers": providers,
        "sources": CAL_SOURCE,
        "lake_dir": lake,
    }
    first = export_window("fix-bars", "spot-bar", **kwargs)
    assert len(read_export(first, providers, work_dir=tmp_path / "rb1")) == 1

    cal_state[date(2024, 7, 1)] = False
    second = export_window("fix-bars", "spot-bar", **kwargs)
    on_disk = json.loads((lake / EXPORT_MANIFEST_NAME).read_text())
    assert second == on_disk
    assert on_disk["status"] == "complete"
    assert on_disk["chunks"] == []
    assert read_export(second, providers, work_dir=tmp_path / "rb2") == []
    assert read_export(on_disk, providers, work_dir=tmp_path / "rb3") == []
