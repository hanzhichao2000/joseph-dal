"""Canonical calendar admission and replay of synthetic pre-cutover CNE pins."""

import json
from datetime import date
from pathlib import Path

import pytest
from cne_legacy_fixture import restore
from joseph_dal_cnequity.legacy_adapter import calendar_adapter
from joseph_dal_cnequity.rows import trading_calendar

from joseph_dal.batch import select_preflight
from joseph_dal.coverage import CoverageCell
from joseph_dal.exceptions import RevisionVerificationError
from joseph_dal.preflight import GapError, SourceSpec, preflight
from joseph_dal.row_registration import register_row_provider
from joseph_dal.schemas import default_registry
from joseph_dal.streaming import open_stream
from joseph_dal.verify import admit_receipt_file

OLD_DAYS = tuple(date(2024, 2, day) for day in (1, 2, 3))
OLD_CELLS = frozenset(CoverageCell("trading-calendar", day, None) for day in OLD_DAYS)
NEW_DAYS = tuple(date(2030, 1, day) for day in (7, 8, 9))
NEW_CELLS = frozenset(CoverageCell("trading-calendar", day, None) for day in NEW_DAYS)
LIVE_COUNTERS = (
    "constructor_attempts",
    "constructor_successes",
    "dispatch_attempts",
    "dispatch_successes",
)


def canonical_registration(tmp_path):
    root = tmp_path / "source"
    record = restore("daily", root)
    revision = admit_receipt_file(root, "daily_bars.revision.json", record)
    return register_row_provider(trading_calendar(revision), registry=default_registry())


def canonical_acquire(tmp_path, cells=NEW_CELLS):
    registration = canonical_registration(tmp_path)
    return registration, select_preflight(
        cells,
        [registration.provider_id],
        {registration.provider_id: registration},
        work_dir=tmp_path / "work",
        cache_dir=tmp_path / "cache",
    )[1]


def _values(result):
    stream = open_stream(result.revisions, "trading-calendar")
    return [stream.next()["is_trading"] for _ in range(3)]


def test_canonical_live_publish_and_strict_local_manifest_replay(tmp_path):
    registration, live = canonical_acquire(tmp_path)
    assert live.manifest["status"] == "success"
    assert [entry["type"] for entry in live.journal] == ["asked", "received"]
    assert _values(live) == [True, True, True]
    _, replay = select_preflight(
        NEW_CELLS,
        [registration.provider_id],
        {registration.provider_id: registration},
        work_dir=tmp_path / "replay",
        manifest=live.manifest,
        persist_manifest=False,
    )
    assert _values(replay) == [True, True, True]
    assert [r.revision.record for r in live.revisions] == [
        r.revision.record for r in replay.revisions
    ]
    assert replay.manifest["status"] == "success"
    assert replay.manifest["gaps"] == []
    assert replay.manifest["strict_local_zero_host_live"] is True
    assert replay.manifest["strict_local_zero_live"] is None
    assert replay.manifest["nested_live_transport"] is None
    assert all(replay.manifest["host_counters"][key] == 0 for key in LIVE_COUNTERS)


@pytest.mark.parametrize("failure", ["missing_cell", "missing_file", "corrupt_file"])
@pytest.mark.parametrize("mode", ["canonical", "historical"])
def test_pin_strict_local_fails_closed(tmp_path, failure, mode):
    if mode == "canonical":
        registration, result = canonical_acquire(tmp_path)
        root = Path(result.manifest["revisions"][0]["root"])
        record = result.revisions[0].revision.record
        demand = set(NEW_CELLS)
        missing = CoverageCell("trading-calendar", date(2030, 1, 10), None)
    else:
        root = tmp_path / "historical"
        record = restore("calendar", root)
        registration = calendar_adapter()
        demand = set(OLD_CELLS)
        missing = CoverageCell("trading-calendar", date(2024, 2, 4), None)
    if failure == "missing_cell":
        demand.add(missing)
    else:
        path = root / record.files[0].path
        if failure == "missing_file":
            path.unlink()
        else:
            path.write_bytes(b"corrupt")
    with pytest.raises(GapError if failure == "missing_cell" else RevisionVerificationError) as exc:
        select_preflight(
            demand,
            [registration.provider_id],
            {registration.provider_id: registration},
            work_dir=tmp_path / "strict",
            revisions=(root,),
            expected_record=record,
        )
    if failure == "missing_cell":
        assert exc.value.gaps == {missing}
    manifest = json.loads((tmp_path / "strict" / "manifest.json").read_text())
    assert manifest["status"] == "failure"
    assert manifest["strict_local_zero_host_live"] is None
    assert manifest["strict_local_zero_live"] is None
    assert all(manifest["host_counters"][key] == 0 for key in LIVE_COUNTERS)
    assert not (tmp_path / "strict" / "journal.jsonl").exists()


def test_historical_pin_manifest_replay_preserves_original_identity(tmp_path):
    root = tmp_path / "historical"
    record = restore("calendar", root)
    adapter = calendar_adapter().provider
    result = preflight(
        OLD_CELLS,
        SourceSpec(adapter, revisions=(root,)),
        expected_record=record,
        persist_manifest=False,
    )
    assert result.revisions[0].revision.record == record
    assert record.capability_id == "trading_calendar"
    assert _values(result) == [True, True, False]
    replay = preflight(
        OLD_CELLS,
        SourceSpec(adapter, manifest=result.manifest),
        expected_record=record,
        persist_manifest=False,
    )
    assert _values(replay) == [True, True, False]
    assert replay.manifest["status"] == "success"
    assert replay.manifest["gaps"] == []
    assert replay.manifest["strict_local_zero_host_live"] is True
    assert replay.manifest["strict_local_zero_live"] is None
    assert replay.manifest["nested_live_transport"] is None
    assert all(replay.manifest["host_counters"][key] == 0 for key in LIVE_COUNTERS)
    assert json.loads(record.to_json()) == replay.manifest["revisions"][0]["record"]
