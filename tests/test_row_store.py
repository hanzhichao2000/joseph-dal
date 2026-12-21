from datetime import UTC, date, datetime
from pathlib import Path

from joseph_dal.coverage import CoverageCell
from joseph_dal.partitioned import read_partition_manifest
from joseph_dal.publish import publish_revision
from joseph_dal.row_provider import CapabilitySchema, RowProviderSpec, SchemaRegistry
from joseph_dal.row_store import (
    coverage_from_manifest,
    iter_rows,
    select_partitions,
    write_rows,
)
from joseph_dal.verify import admit_receipt_file

SCHEMA = CapabilitySchema(
    capability_id="daily_bars",
    schema_version="1",
    fields=("close", "amount"),
    pit_fields=("close",),
)


def spec():
    return RowProviderSpec(
        provider_id="fixture",
        capability_id="daily_bars",
        fields=("close", "amount"),
        pit_fields=("close",),
        cell_key=lambda row: CoverageCell(
            "daily_bars", date.fromisoformat(row["day"]), row["symbol"]
        ),
        fetch=lambda cells: (),
    )


def months():
    for year in range(2010, 2022):
        for month in range(1, 13):
            yield date(year, month, 15)


def pairs():
    result = []
    for symbol in ("AAA", "BBB"):
        for index, day in enumerate(months()):
            cell = CoverageCell("daily_bars", day, symbol)
            row = {
                "day": day.isoformat(),
                "symbol": symbol,
                "close": float(index + 1),
                "amount": float((index + 1) * 10),
                "known_at": None,
            }
            result.append((cell, row))
    return result


class Export:
    def __init__(self, entries):
        self.entries = entries

    def export(self, capability, window, out_dir):
        return write_rows(self.entries, spec=spec(), schema_version="1", out_dir=out_dir)


def published(tmp_path: Path):
    record = publish_revision(
        Export(pairs()), "daily_bars", None, tmp_path / "revision", receipt_name="receipt.json"
    )
    return admit_receipt_file(tmp_path / "revision", "receipt.json", record)


def test_layout_is_readable_by_the_existing_partition_parser(tmp_path):
    revision = published(tmp_path)
    manifest = read_partition_manifest(revision)
    assert len(manifest.partitions) == 144
    coverage = coverage_from_manifest(manifest, spec=spec(), schema_version="1")
    assert len(coverage.cells) == 288
    assert coverage.source == "fixture"


def test_window_read_touches_only_overlapping_partitions(tmp_path):
    revision = published(tmp_path)
    manifest = read_partition_manifest(revision)
    window = {
        CoverageCell("daily_bars", day, symbol)
        for symbol in ("AAA", "BBB")
        for day in months()
        if day.year == 2015
    }
    selected = select_partitions(manifest, frozenset(window))
    assert len(selected) == 12
    assert {part.start.year for part in selected} == {2015}

    scoped = list(iter_rows(revision, spec=spec(), cells=frozenset(window)))
    full = [entry for entry in iter_rows(revision, spec=spec()) if entry[0] in window]
    assert len(scoped) == 24
    assert sorted(scoped, key=lambda e: (e[0].day, e[0].symbol)) == sorted(
        full, key=lambda e: (e[0].day, e[0].symbol)
    )


def test_default_stamp_is_the_day_start(tmp_path):
    revision = published(tmp_path)
    cell = CoverageCell("daily_bars", date(2015, 3, 15), "AAA")
    ((seen, stamp, row),) = list(iter_rows(revision, spec=spec(), cells=frozenset({cell})))
    assert seen == cell
    assert stamp == datetime(2015, 3, 15, 0, 0, tzinfo=UTC)
    assert row["close"] > 0


def test_registry_still_validates_the_spec_used_for_storage():
    registry = SchemaRegistry()
    registry.register(SCHEMA)
    assert registry.validate(spec()).provider_id == "fixture"
