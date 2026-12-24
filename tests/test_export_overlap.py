from __future__ import annotations

import json
from datetime import date
from pathlib import Path

import pytest
from test_export import calendar_provider, make_row_provider, namespace, providers_map

from joseph_dal.export import export_window
from joseph_dal.verify import admit_receipt_file

CAL_SOURCE = {"trading-calendar": ["fixture-cal"]}
CELL_DAY = date(2024, 1, 16)


def test_current_week_unchanged_then_reusable_overlap_refused_without_fetch(tmp_path):
    week = [date(2024, 1, 15)]  # Monday: 2024-01-16 is inside the current week
    bars = make_row_provider("fix-bars", "spot-bar", week=lambda: week[0])
    cal = calendar_provider()
    providers = providers_map(bars, cal)
    lake = tmp_path / "lake"
    kwargs = {
        "start": CELL_DAY,
        "end": CELL_DAY,
        "symbols": ["AAA"],
        "providers": providers,
        "sources": CAL_SOURCE,
        "lake_dir": lake,
    }
    export_window("fix-bars", "spot-bar", **kwargs)
    bars.prices["value"] = 50.0
    export_window("fix-bars", "spot-bar", **kwargs)

    ns = namespace(lake, "fix-bars")
    assert len([p for p in ns.iterdir() if p.is_dir()]) >= 2

    # Still current week: local_first re-fetches and does not raise overlap conflict.
    bars.calls.clear()
    export_window("fix-bars", "spot-bar", **kwargs)
    assert bars.calls  # current-week acquisition behavior unchanged

    # Boundary advances: both prior versions now enter reusable scope and conflict.
    revision_ids = {
        admit_receipt_file(p, "receipt.json").record.revision_id for p in ns.iterdir() if p.is_dir()
    }
    week[0] = date(2024, 1, 22)
    bars.calls.clear()
    with pytest.raises(ValueError) as exc:
        export_window("fix-bars", "spot-bar", **kwargs)
    message = str(exc.value)
    assert "cache overlap conflict" in message
    named = [rid for rid in revision_ids if rid in message]
    assert len(named) >= 2
    assert bars.calls == []

    # Save which revision IDs were named; manifest file not overwritten with conflict chunk as success.
    saved = json.loads((lake / "export-manifest.json").read_text())
    jan = next(c for c in saved["chunks"] if c["window"]["start"] == "2024-01-16")
    assert jan["status"] == "failure"


def test_identity_change_reexports_and_preserves_old_revision_dirs(tmp_path):
    week = [date(2024, 1, 15)]
    bars_v1 = make_row_provider(
        "fix-bars", "spot-bar", source_identity="bars-v1", week=lambda: week[0]
    )
    cal = calendar_provider()
    lake = tmp_path / "lake"
    kwargs = {
        "start": date(2024, 1, 2),
        "end": date(2024, 1, 3),
        "symbols": ["AAA"],
        "providers": providers_map(bars_v1, cal),
        "sources": CAL_SOURCE,
        "lake_dir": lake,
    }
    first = export_window("fix-bars", "spot-bar", **kwargs)
    old_roots = {Path(r["root"]) for r in first["chunks"][0]["revisions"]}
    assert old_roots

    bars_v2 = make_row_provider(
        "fix-bars", "spot-bar", source_identity="bars-v2", week=lambda: week[0]
    )
    providers = providers_map(bars_v2, cal)
    second = export_window("fix-bars", "spot-bar", **{**kwargs, "providers": providers})
    new_roots = {Path(r["root"]) for r in second["chunks"][0]["revisions"]}
    assert new_roots and not (new_roots & old_roots)
    assert bars_v2.calls  # fetched again under the new identity
    assert all(p.is_dir() for p in old_roots)
    old_source = first["chunks"][0]["revisions"][0]["record"]["source"]
    assert all(r["record"]["source"] != old_source for r in second["chunks"][0]["revisions"])
