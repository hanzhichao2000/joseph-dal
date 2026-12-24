from __future__ import annotations

from datetime import date

from test_export import calendar_provider, make_row_provider, providers_map

from joseph_dal.export import export_window, read_export

CAL_SOURCE = {"trading-calendar": ["fixture-cal"]}


def test_calendar_export_keeps_civil_days_and_is_trading_values(tmp_path):
    holidays = {date(2024, 1, 4)}
    cal = calendar_provider(holidays=holidays)
    providers = providers_map(cal)
    lake = tmp_path / "lake"
    manifest = export_window(
        cal.provider_id,
        "trading-calendar",
        start=date(2024, 1, 1),
        end=date(2024, 1, 7),
        providers=providers,
        sources=CAL_SOURCE,
        lake_dir=lake,
    )
    demand = manifest["chunks"][0]["demand"]
    assert {c["day"] for c in demand} == {f"2024-01-0{d}" for d in range(1, 8)}
    assert {c["symbol"] for c in demand} == {None}

    rows = read_export(manifest, providers, work_dir=tmp_path / "replay")
    by_day = {r["day"]: r["is_trading"] for r in rows}
    assert len(by_day) == 7
    assert by_day[date(2024, 1, 4)] is False  # holiday
    assert by_day[date(2024, 1, 6)] is False  # Saturday
    assert by_day[date(2024, 1, 2)] is True
    assert all(r["day"] is not None and "is_trading" in r for r in rows)


def test_calendar_admission_counted_separately_from_target_calls(tmp_path):
    target = make_row_provider("fix-bars", "spot-bar")
    cal = calendar_provider()
    providers = providers_map(target, cal)
    manifest = export_window(
        "fix-bars",
        "spot-bar",
        start=date(2024, 1, 2),
        end=date(2024, 1, 5),
        symbols=["AAA"],
        providers=providers,
        sources=CAL_SOURCE,
        lake_dir=tmp_path / "lake",
    )
    cal_admission = manifest["calendar_admission"]
    assert cal_admission["source_counters"]["attempts"] >= 1
    assert (
        cal_admission["source_counters"]["attempts"]
        == (cal_admission["source_counters"]["by_endpoint"]["calendar"])
    )
    chunk = manifest["chunks"][0]
    # Target counters only carry the target provider's own calls, never the calendar's.
    assert chunk["source_counters"]["attempts"] == 1
    assert "calendar" not in chunk["source_counters"]["by_endpoint"]
    assert "spot-bar" in chunk["source_counters"]["by_endpoint"]

    # A second run resumes both calendar and target from closed-week cache with separate zero counters.
    second = export_window(
        "fix-bars",
        "spot-bar",
        start=date(2024, 1, 2),
        end=date(2024, 1, 5),
        symbols=["AAA"],
        providers=providers,
        sources=CAL_SOURCE,
        lake_dir=tmp_path / "lake",
    )
    assert second["calendar_admission"]["source_counters"]["attempts"] == 0
    assert second["chunks"][0]["source_counters"]["attempts"] == 0
    assert second["chunks"][0]["source_counters"]["measured"] is True
