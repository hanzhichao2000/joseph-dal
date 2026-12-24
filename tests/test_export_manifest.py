from __future__ import annotations

from datetime import date
from pathlib import Path

from test_export import calendar_provider, make_row_provider, providers_map

from joseph_dal.counters import report_transport_attempt
from joseph_dal.export import export_window

CAL_SOURCE = {"trading-calendar": ["fixture-cal"]}


def test_per_chunk_manifest_counters_scopes_and_dispatch_not_calls(tmp_path):
    def fetch(cells):
        handle.calls.append(frozenset(cells))
        report_transport_attempt("bars", "ok", "initial", 2)
        report_transport_attempt("bars", "ok", "page", 3)
        return [
            {
                "day": c.day.isoformat(),
                "symbol": c.symbol,
                "close": 10.0,
                "amount": 5.0,
                "known_at": c.day.isoformat() + "T00:00:00+00:00",
            }
            for c in cells
        ]

    bars = make_row_provider("fix-bars", "spot-bar", fetch=fetch)
    handle = bars
    cal = calendar_provider()
    providers = providers_map(bars, cal)
    lake = tmp_path / "lake"
    from joseph_dal import select_preflight
    from joseph_dal.coverage import CoverageCell

    seed_days = [date(2024, 1, d) for d in range(2, 32) if date(2024, 1, d).weekday() < 5]
    select_preflight(
        {CoverageCell("spot-bar", day, "AAA") for day in seed_days},
        ["fix-bars"],
        providers,
        work_dir=tmp_path / "seed-work",
        cache_dir=lake,
    )
    manifest = export_window(
        "fix-bars",
        "spot-bar",
        start=date(2024, 1, 2),
        end=date(2024, 2, 2),
        symbols=["AAA"],
        providers=providers,
        sources=CAL_SOURCE,
        lake_dir=lake,
    )
    jan, feb = manifest["chunks"][0], manifest["chunks"][1]
    assert jan["window"] == {"start": "2024-01-02", "end": "2024-01-31"}
    assert feb["window"] == {"start": "2024-02-01", "end": "2024-02-02"}

    assert jan["source_counters"]["attempts"] == 0
    assert jan["source_counters"]["dispatches"] == 0
    assert jan["source_counters"]["measured"] is True

    assert feb["source_counters"]["dispatches"] == 1
    assert feb["source_counters"]["attempts"] == 2
    assert feb["source_counters"]["observed_dispatches"] == 1
    assert feb["source_counters"]["measured"] is True
    # DAL dispatch counters live in host_counters, never reported as provider calls.
    assert "dispatch_attempts" not in feb["source_counters"]
    assert "dispatch_successes" not in feb["source_counters"]
    assert feb["host_counters"]["dispatch_attempts"] == 1

    assert jan["source"] == feb["source"]
    assert jan["schema_version"] == feb["schema_version"]
    assert jan["capability_id"] == "spot-bar"
    assert jan["demand"] and isinstance(jan["revisions"], list)
    for entry in jan["revisions"] + feb["revisions"]:
        assert Path(entry["root"]).is_dir()
        assert isinstance(entry["record"], dict) and entry["record"]["revision_id"]
        assert isinstance(entry["scope"], list) and entry["scope"]
    assert all(c in jan["demand"] for r in jan["revisions"] for c in r["scope"])
