import json
from datetime import date
from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq
import pytest
from fake_cne import LakeConfigurer, default_lake
from joseph_dal_cnequity import CnequityProvider
from joseph_dal_cnequity.acquisition import CalendarAcquisition
from joseph_dal_cnequity.coverage import extract_coverage

from joseph_dal.coverage import CoverageCell
from joseph_dal.exceptions import RevisionVerificationError
from joseph_dal.journal import RequestJournal
from joseph_dal.preflight import GapError, PinInput, TrustedExtractors, preflight
from joseph_dal.protocols import Window

SOURCE = "cnequity@0.25.0"
SCHEMA = "cne-contract-0.25.0"
DEMAND = frozenset(CoverageCell("trading_calendar", date(2024, 2, d), None) for d in (1, 2, 3))


def _rows(readers):
    return sorted(
        (row["trade_date"], row["is_trading"])
        for reader in readers
        for entry in reader.record.files
        for row in pq.read_table(pa.BufferReader(reader.read_bytes(entry.path))).to_pylist()
    )


def _publish(cne, tmp_path):
    provider = CnequityProvider(cne_bin=cne(default_lake()), source_version="0.25.0")
    extractors = TrustedExtractors({(SOURCE, SCHEMA, "trading_calendar"): extract_coverage})
    journal = RequestJournal(tmp_path / "journal")
    readers = preflight(
        demand=DEMAND,
        source=SOURCE,
        schema_version=SCHEMA,
        pins=[],
        extractors=extractors,
        journal=journal,
        manifest_path=tmp_path / "live.json",
        run_id="live",
        request_id="live",
        read_policy="live",
        adapter_factory=lambda: CalendarAcquisition(provider, tmp_path / "published"),
    )
    roots = list((tmp_path / "published").iterdir())
    assert len(roots) == len(readers) == 1
    pins = [
        PinInput(
            roots[0], (roots[0] / "trading_calendar.revision.json").read_text(), readers[0].record
        )
    ]
    return readers, pins, extractors, journal


def _forbidden():
    pytest.fail("strict-local must not construct a live adapter")


def test_fake_cli_live_publish_and_same_pin_strict_local_replay(
    cne: LakeConfigurer, tmp_path: Path, lake_calls
):
    live, pins, extractors, journal = _publish(cne, tmp_path)
    provider = CnequityProvider(cne_bin=cne(default_lake()), source_version="0.25.0")
    raw_root = tmp_path / "independent-live"
    provider._export_raw(
        raw_root, Window(start=date(2024, 2, 1), end=date(2024, 2, 3)), ["trading_calendar"]
    )
    raw_rows = sorted(
        (row["trade_date"], row["is_trading"])
        for path in raw_root.rglob("*.parquet")
        for row in pq.ParquetFile(path).read(columns=["trade_date", "is_trading"]).to_pylist()
    )
    raw_coverage = frozenset(CoverageCell("trading_calendar", day, None) for day, _ in raw_rows)
    live_calls = len(lake_calls)
    assert live_calls > 0
    replay = preflight(
        demand=DEMAND,
        source=SOURCE,
        schema_version=SCHEMA,
        pins=pins,
        extractors=extractors,
        journal=journal,
        manifest_path=tmp_path / "replay.json",
        run_id="replay",
        request_id="replay",
        read_policy="strict_local",
        adapter_factory=_forbidden,
    )
    assert len(lake_calls) == live_calls
    assert (
        raw_rows
        == _rows(live)
        == _rows(replay)
        == [
            (date(2024, 2, 1), True),
            (date(2024, 2, 2), True),
            (date(2024, 2, 3), False),
        ]
    )
    assert (
        raw_coverage
        == extract_coverage(live[0]).cells
        == extract_coverage(replay[0]).cells
        == DEMAND
    )
    assert [r.record for r in live] == [r.record for r in replay] == [pins[0].pin]
    live_manifest = json.loads((tmp_path / "live.json").read_text())
    replay_manifest = json.loads((tmp_path / "replay.json").read_text())
    assert live_manifest["status"] == replay_manifest["status"] == "success"
    assert live_manifest["gaps"] == replay_manifest["gaps"] == []
    assert (
        live_manifest["new_pins"]
        == replay_manifest["reused_pins"]
        == [json.loads(pins[0].pin.to_json())]
    )
    assert live_manifest["reused_pins"] == replay_manifest["new_pins"] == []
    assert replay_manifest["strict_local_zero_host_live"] is True
    assert replay_manifest.get("strict_local_zero_live") is None
    assert all(value == 0 for value in replay_manifest["host_counters"].values())
    assert replay_manifest["nested_live_transport"] is None
    assert [event["type"] for event in journal.events()] == ["asked", "received"]


@pytest.mark.parametrize("failure", ["missing_cell", "missing_file", "corrupt_file"])
def test_fake_cli_pin_strict_local_fails_closed(
    cne: LakeConfigurer, tmp_path: Path, lake_calls, failure
):
    _, pins, extractors, journal = _publish(cne, tmp_path)
    live_calls = len(lake_calls)
    demand = set(DEMAND)
    if failure == "missing_cell":
        demand.add(CoverageCell("trading_calendar", date(2024, 2, 4), None))
    else:
        path = pins[0].root / pins[0].pin.files[0].path
        if failure == "missing_file":
            path.unlink()
        else:
            path.write_bytes(b"corrupt")
    with pytest.raises(GapError if failure == "missing_cell" else RevisionVerificationError) as exc:
        preflight(
            demand=demand,
            source=SOURCE,
            schema_version=SCHEMA,
            pins=pins,
            extractors=extractors,
            journal=journal,
            manifest_path=tmp_path / "failure.json",
            run_id="replay",
            request_id="replay",
            read_policy="strict_local",
            adapter_factory=_forbidden,
        )
    if failure == "missing_cell":
        assert exc.value.gaps == {CoverageCell("trading_calendar", date(2024, 2, 4), None)}
    assert len(lake_calls) == live_calls
    manifest = json.loads((tmp_path / "failure.json").read_text())
    assert manifest["status"] == "failure"
    assert manifest["strict_local_zero_host_live"] is None
    assert manifest["strict_local_zero_live"] is None
    assert all(value == 0 for value in manifest["host_counters"].values())
    assert manifest["reused_pins"] == [json.loads(pins[0].pin.to_json())]
    assert manifest["new_pins"] == []
    assert [event["type"] for event in journal.events()] == ["asked", "received"]
