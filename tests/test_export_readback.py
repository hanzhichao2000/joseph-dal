from __future__ import annotations

from datetime import date

from test_export import calendar_provider, make_row_provider, providers_map

from joseph_dal import select_preflight
from joseph_dal.coverage import CoverageCell
from joseph_dal.export import export_window, read_export

CAL_SOURCE = {"trading-calendar": ["fixture-cal"]}


def test_strict_local_replay_uses_saved_scopes_and_equals_exported_rows(tmp_path, monkeypatch):
    bars = make_row_provider("fix-bars", "spot-bar")
    cal = calendar_provider()
    providers = providers_map(bars, cal)
    lake = tmp_path / "lake"
    export_window(
        "fix-bars",
        "spot-bar",
        start=date(2024, 1, 2),
        end=date(2024, 1, 2),
        symbols=["AAA"],
        providers=providers,
        sources=CAL_SOURCE,
        lake_dir=lake,
    )
    manifest = export_window(
        "fix-bars",
        "spot-bar",
        start=date(2024, 1, 2),
        end=date(2024, 1, 5),
        symbols=["AAA"],
        providers=providers,
        sources=CAL_SOURCE,
        lake_dir=lake,
    )
    chunk = manifest["chunks"][0]
    assert len(chunk["revisions"]) == 2

    calls_before = list(bars.calls)

    from joseph_dal.batch import BatchProviderRegistration

    def refuse_activate(self, policy):
        raise AssertionError(f"live provider activated during strict_local read: {policy}")

    monkeypatch.setattr(BatchProviderRegistration, "activate", refuse_activate)

    rows = read_export(manifest, providers, work_dir=tmp_path / "read-back")
    by_day = {row["day"]: row["close"] for row in rows}
    assert by_day[date(2024, 1, 2)] == 10.0 + 2
    assert by_day[date(2024, 1, 3)] == 10.0 + 3
    assert by_day[date(2024, 1, 4)] == 10.0 + 4
    assert by_day[date(2024, 1, 5)] == 10.0 + 5
    assert len(rows) == 4

    # Direct select_preflight replay of the saved chunk manifest with no cache directory.
    demand = [
        CoverageCell(
            c["capability_id"], date.fromisoformat(c["day"]), c["symbol"], c.get("interval")
        )
        for c in chunk["demand"]
    ]
    _, result = select_preflight(
        demand,
        [manifest["provider"]],
        providers,
        work_dir=tmp_path / "direct-replay",
        manifest=chunk,
        read_policy="strict_local",
        persist_manifest=False,
    )
    assert result.manifest["status"] == "success"
    assert result.manifest["strict_local_zero_host_live"] is True
    assert bars.calls == calls_before
