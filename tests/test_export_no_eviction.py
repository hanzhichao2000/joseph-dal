from __future__ import annotations

import os
import subprocess
import sys
from datetime import date
from pathlib import Path

from test_export import calendar_provider, make_row_provider, namespace, providers_map

from joseph_dal import _cache_store as store
from joseph_dal import select_preflight
from joseph_dal.coverage import CoverageCell
from joseph_dal.export import export_window
from joseph_dal.verify import admit_receipt_file

NOW = 1_800_000_000
DAY = 86400


def test_cache_hit_revision_survives_foreign_process_sweep_while_idle_evicted(tmp_path):
    bars = make_row_provider("fix-bars", "spot-bar")
    cal = calendar_provider()
    providers = providers_map(bars, cal)
    lake = tmp_path / "lake"
    exported_cells = frozenset(
        {
            CoverageCell("spot-bar", date(2024, 1, 2), "AAA"),
            CoverageCell("spot-bar", date(2024, 1, 3), "AAA"),
        }
    )
    idle_cells = frozenset({CoverageCell("spot-bar", date(2024, 2, 5), "AAA")})
    select_preflight(
        exported_cells,
        ["fix-bars"],
        providers,
        work_dir=tmp_path / "seed-1",
        cache_dir=lake,
    )
    managed_ns = namespace(lake, "fix-bars")
    exported_root = next(p for p in managed_ns.iterdir() if p.is_dir())
    select_preflight(
        idle_cells,
        ["fix-bars"],
        providers,
        work_dir=tmp_path / "seed-2",
        cache_dir=lake,
    )
    idle_root = next(p for p in managed_ns.iterdir() if p.is_dir() and p != exported_root)
    assert (exported_root / ".dal-managed.json").is_file()
    assert (idle_root / ".dal-managed.json").is_file()
    bars.calls.clear()

    export_window(
        "fix-bars",
        "spot-bar",
        start=date(2024, 1, 2),
        end=date(2024, 1, 3),
        symbols=["AAA"],
        providers=providers,
        sources={"trading-calendar": ["fixture-cal"]},
        lake_dir=lake,
    )
    assert bars.calls == []  # ordinary cache-managed revision was an export cache hit
    assert idle_root.exists()  # export skipped the in-process cache sweep
    assert (exported_root / ".dal-protected").is_file()

    for entry in (exported_root, idle_root):
        for sidecar in (".dal-access", "receipt.json"):
            path = entry / sidecar
            if path.exists():
                os.utime(path, (NOW - 40 * DAY, NOW - 40 * DAY))

    store._protected.clear()
    script = (
        "import sys; from pathlib import Path; "
        "from joseph_dal._cache_store import maintain_cache_root; "
        "removed = maintain_cache_root(Path(sys.argv[1]), clock=lambda: float(sys.argv[2]), limit=0); "
        "print(removed)"
    )
    proc = subprocess.run(
        [sys.executable, "-c", script, str(lake), str(NOW)],
        capture_output=True,
        text=True,
        check=True,
        cwd=Path(__file__).resolve().parents[1],
    )
    assert "True" in proc.stdout
    assert not idle_root.exists()
    assert exported_root.exists()
    admit_receipt_file(exported_root, "receipt.json")


def test_newly_published_lake_revisions_are_protected_and_unmanaged(tmp_path):
    bars = make_row_provider("fix-bars", "spot-bar")
    cal = calendar_provider()
    providers = providers_map(bars, cal)
    lake = tmp_path / "lake"
    manifest = export_window(
        "fix-bars",
        "spot-bar",
        start=date(2024, 1, 2),
        end=date(2024, 1, 3),
        symbols=["AAA"],
        providers=providers,
        sources={"trading-calendar": ["fixture-cal"]},
        lake_dir=lake,
    )
    for entry in manifest["chunks"][0]["revisions"]:
        root = Path(entry["root"])
        assert (root / ".dal-protected").is_file()
        assert not (root / ".dal-managed.json").exists()
