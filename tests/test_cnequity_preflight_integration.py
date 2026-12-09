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
from joseph_dal.preflight import GapError, PinInput, TrustedExtractors
from joseph_dal.preflight import _legacy_preflight as preflight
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


class PublicCalendarProvider:
    source = SOURCE
    schema_version = SCHEMA
    capability_id = "trading_calendar"
    receipt_name = "trading_calendar.revision.json"

    def __init__(self, provider, root, work_dir, read_policy="live"):
        self.adapter = CalendarAcquisition(provider, root)
        self.work_dir = work_dir
        self.read_policy = read_policy
        self.requests = []

    def coverage(self, reader):
        return extract_coverage(reader)

    def acquire(self, gaps):
        self.requests.append(gaps)
        return [item.root for item in self.adapter(gaps)]


LIVE_COUNTERS = (
    "constructor_attempts",
    "constructor_successes",
    "dispatch_attempts",
    "dispatch_successes",
)


def test_public_live_publish_and_strict_local_manifest_replay(cne, tmp_path, lake_calls):
    from joseph_dal.preflight import SourceSpec
    from joseph_dal.preflight import preflight as public_preflight

    provider = CnequityProvider(cne_bin=cne(default_lake()), source_version="0.25.0")
    live_provider = PublicCalendarProvider(provider, tmp_path / "published", tmp_path / "live")
    live = public_preflight(DEMAND, live_provider)
    live_calls = len(lake_calls)
    assert live_calls > 0
    assert live_provider.requests == [DEMAND]
    assert [event["type"] for event in live.journal] == ["asked", "received"]
    replay_provider = PublicCalendarProvider(
        provider, tmp_path / "unused", tmp_path / "replay", "strict_local"
    )
    replay = public_preflight(DEMAND, SourceSpec(replay_provider, manifest=live.manifest))
    assert len(lake_calls) == live_calls
    assert replay_provider.requests == []
    assert (
        _rows([item.revision for item in live.revisions])
        == _rows([item.revision for item in replay.revisions])
        == [(date(2024, 2, 1), True), (date(2024, 2, 2), True), (date(2024, 2, 3), False)]
    )
    assert extract_coverage(replay.revisions[0].revision).cells == DEMAND
    assert [item.revision.record for item in live.revisions] == [
        item.revision.record for item in replay.revisions
    ]
    assert live.manifest["status"] == replay.manifest["status"] == "success"
    assert live.manifest["gaps"] == replay.manifest["gaps"] == []
    assert replay.manifest["strict_local_zero_host_live"] is True
    assert replay.manifest["strict_local_zero_live"] is None
    assert all(replay.manifest["host_counters"][key] == 0 for key in LIVE_COUNTERS)
    assert replay.manifest["nested_live_transport"] is None


@pytest.mark.parametrize("failure", ["missing_cell", "missing_file", "corrupt_file"])
def test_public_pin_strict_local_fails_closed(cne, tmp_path, lake_calls, failure):
    from joseph_dal.preflight import SourceSpec
    from joseph_dal.preflight import preflight as public_preflight

    provider = CnequityProvider(cne_bin=cne(default_lake()), source_version="0.25.0")
    live = public_preflight(
        DEMAND, PublicCalendarProvider(provider, tmp_path / "published", tmp_path / "live")
    )
    live_calls = len(lake_calls)
    root = Path(live.manifest["revisions"][0]["root"])
    demand = set(DEMAND)
    if failure == "missing_cell":
        demand.add(CoverageCell("trading_calendar", date(2024, 2, 4), None))
    else:
        path = root / live.revisions[0].revision.record.files[0].path
        if failure == "missing_file":
            path.unlink()
        else:
            path.write_bytes(b"corrupt")
    local = PublicCalendarProvider(
        provider, tmp_path / "unused", tmp_path / "local", "strict_local"
    )
    with pytest.raises(GapError if failure == "missing_cell" else RevisionVerificationError) as exc:
        public_preflight(demand, SourceSpec(local, revisions=(root,)))
    if failure == "missing_cell":
        assert exc.value.gaps == {CoverageCell("trading_calendar", date(2024, 2, 4), None)}
    assert len(lake_calls) == live_calls
    assert local.requests == []
    manifest = json.loads((local.work_dir / "manifest.json").read_text())
    assert manifest["status"] == "failure"
    assert manifest["strict_local_zero_host_live"] is None
    assert manifest["strict_local_zero_live"] is None
    assert all(manifest["host_counters"][key] == 0 for key in LIVE_COUNTERS)
    assert not (local.work_dir / "journal.jsonl").exists()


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
    assert all(replay_manifest["host_counters"][key] == 0 for key in LIVE_COUNTERS)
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
    assert all(manifest["host_counters"][key] == 0 for key in LIVE_COUNTERS)
    assert manifest["reused_pins"] == [json.loads(pins[0].pin.to_json())]
    assert manifest["new_pins"] == []
    assert [event["type"] for event in journal.events()] == ["asked", "received"]
