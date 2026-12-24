import json
import subprocess
import sys
from datetime import UTC, date, datetime

from joseph_dal.batch import select_preflight
from joseph_dal.coverage import CoverageCell
from joseph_dal.row_provider import RowProviderSpec
from joseph_dal.row_registration import register_row_provider
from joseph_dal.schemas import default_registry

DAY = date(2024, 1, 2)
STAMP = datetime(2024, 1, 2, 7, 0, tzinfo=UTC)
CELL = CoverageCell("spot-bar", DAY, "AAA")

SCRIPT = """
import json
import sys
from datetime import date

from joseph_dal.batch import select_preflight
from joseph_dal.coverage import CoverageCell
from joseph_dal.row_provider import RowProviderSpec
from joseph_dal.row_registration import register_row_provider
from joseph_dal.schemas import default_registry

cache_dir = sys.argv[1]

def forbidden_fetch(cells):
    raise AssertionError("warm run must not refetch")

spec = RowProviderSpec(
    provider_id="child-process-fixture",
    capability_id="spot-bar",
    fields=("open", "high", "low", "close", "volume"),
    pit_fields=(),
    cell_key=lambda row: CoverageCell("spot-bar", date.fromisoformat(row["day"]), row["symbol"]),
    fetch=forbidden_fetch,
)
registration = register_row_provider(spec, registry=default_registry())
providers = {spec.provider_id: registration}
cell = CoverageCell("spot-bar", date(2024, 1, 2), "AAA")
selected, result = select_preflight(
    [cell],
    [spec.provider_id],
    providers,
    work_dir=cache_dir + "-child-work",
    cache_dir=cache_dir,
    persist_manifest=False,
)
rows = []
for scoped in result.revisions:
    for item_cell, _, row in registration.provider.iter_events_scoped(
        scoped.revision, "spot-bar", cells=scoped.scope
    ):
        rows.append({"cell": item_cell.symbol, "symbol": row["symbol"], "close": row["close"]})
print(json.dumps({
    "provider": selected,
    "status": result.manifest["status"],
    "attempts": result.manifest["source_counters"]["attempts"],
    "dispatches": result.manifest["host_counters"]["dispatch_attempts"],
    "revision_ids": [scoped.revision.record.revision_id for scoped in result.revisions],
    "rows": rows,
}))
"""


def test_new_process_warms_with_no_overlap_conflict_and_no_refetch(tmp_path):
    calls = []

    def fetch(cells):
        calls.append(cells)
        close = None if len(calls) == 1 else 33.0
        row = {
            "day": DAY.isoformat(),
            "symbol": "AAA",
            "timestamp": STAMP,
            "known_at": STAMP,
            "open": 1.0,
            "high": 1.0,
            "low": 1.0,
            "close": close,
            "volume": 5.0,
        }
        if close is None:
            row["missing"] = ["close"]
        return [row]

    spec = RowProviderSpec(
        provider_id="child-process-fixture",
        capability_id="spot-bar",
        fields=("open", "high", "low", "close", "volume"),
        pit_fields=(),
        cell_key=lambda row: CoverageCell(
            "spot-bar", date.fromisoformat(row["day"]), row["symbol"]
        ),
        fetch=fetch,
    )
    registration = register_row_provider(spec, registry=default_registry())
    cache = tmp_path / "cache"
    select_preflight(
        [CELL],
        [spec.provider_id],
        {spec.provider_id: registration},
        work_dir=tmp_path / "work",
        cache_dir=cache,
    )
    assert len(calls) == 2

    script = tmp_path / "child_warm.py"
    script.write_text(SCRIPT, encoding="utf-8")
    completed = subprocess.run(
        [sys.executable, str(script), str(cache)],
        cwd=str(__import__("pathlib").Path(__file__).resolve().parents[1]),
        capture_output=True,
        text=True,
        check=False,
    )
    assert completed.returncode == 0, completed.stderr
    summary = json.loads(completed.stdout.strip().splitlines()[-1])
    assert summary["status"] == "success"
    assert summary["attempts"] == 0
    assert summary["dispatches"] == 0
    assert summary["rows"] == [{"cell": "AAA", "symbol": "AAA", "close": 33.0}]
    assert len(summary["revision_ids"]) == 1
