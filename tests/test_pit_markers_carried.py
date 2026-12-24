from datetime import UTC, date, datetime

from joseph_dal.batch import select_preflight
from joseph_dal.coverage import CoverageCell
from joseph_dal.pit_availability import ACQUISITION_CLOCK, summarize_pit_availability
from joseph_dal.row_provider import RowProviderSpec
from joseph_dal.row_registration import register_row_provider
from joseph_dal.schemas import default_registry

DAY1 = date(2024, 1, 2)
DAY2 = date(2024, 1, 3)
STAMP = datetime(2024, 1, 2, 7, 0, tzinfo=UTC)
CLOSE_KNOWN = datetime(2024, 1, 2, 7, 5, tzinfo=UTC)
CONVENTION = "historical-viewpoint-bar-end-not-real-time-arrival"


def _row(cell, convention):
    row = {
        "day": cell.day.isoformat(),
        "symbol": cell.symbol,
        "timestamp": STAMP,
        "known_at": STAMP,
        "open": 10.0,
        "high": 10.0,
        "low": 10.0,
        "close": 10.0,
        "volume": 5.0,
        "field_known_at": {"close": CLOSE_KNOWN.isoformat()},
    }
    if convention is not ...:
        row["availability_convention"] = convention
    return row


def _registration(fetch):
    spec = RowProviderSpec(
        provider_id="pit-fixture",
        capability_id="spot-bar",
        fields=("open", "high", "low", "close", "volume"),
        pit_fields=(),
        cell_key=lambda row: CoverageCell(
            "spot-bar", date.fromisoformat(row["day"]), row["symbol"]
        ),
        fetch=fetch,
    )
    return {spec.provider_id: register_row_provider(spec, registry=default_registry())}


def _run(cells, registrations, tmp_path, name):
    return select_preflight(
        cells,
        ["pit-fixture"],
        registrations,
        work_dir=tmp_path / name,
        cache_dir=tmp_path / "cache",
    )[1]


def test_non_real_time_convention_is_carried_without_requery(tmp_path):
    calls = []

    def fetch(cells):
        calls.append(frozenset(cells))
        return [_row(cell, CONVENTION if cell.day == DAY1 else None) for cell in cells]

    registrations = _registration(fetch)
    c1 = CoverageCell("spot-bar", DAY1, "AAA")
    c2 = CoverageCell("spot-bar", DAY2, "AAA")
    cold = _run([c1, c2], registrations, tmp_path, "cold")
    assert len(calls) == 1
    assert cold.manifest["field_gaps"] == []
    assert cold.manifest["pass_counts"]["field_gap_requery"] == 0

    warm = _run([c1, c2], registrations, tmp_path, "warm")
    assert len(calls) == 1
    assert warm.manifest["source_counters"]["attempts"] == 0
    by_day = {entry["cell"]["day"]: entry for entry in warm.manifest["pit_availability"]}
    assert by_day[DAY1.isoformat()]["availability_convention"] == [{"value": CONVENTION, "rows": 1}]
    assert by_day[DAY2.isoformat()]["availability_convention"] == [{"value": None, "rows": 1}]
    assert by_day[DAY1.isoformat()]["field_known_at"]["max"] == CLOSE_KNOWN.isoformat()

    summary = summarize_pit_availability("spot-bar", [warm], decode_missing=False)
    assert summary["availability_convention"] == {ACQUISITION_CLOCK: 1, CONVENTION: 1}
    assert summary["known_at"] == {
        "rows": 2,
        "min": STAMP.isoformat(),
        "max": STAMP.isoformat(),
    }
    assert summary["field_known_at"]["rows"] == 2


def test_summary_counts_each_revision_cell_once_and_decodes_only_unrecorded(tmp_path):
    def fetch(cells):
        return [_row(cell, CONVENTION) for cell in cells]

    registrations = _registration(fetch)
    c1 = CoverageCell("spot-bar", DAY1, "AAA")
    c2 = CoverageCell("spot-bar", DAY2, "AAA")
    result = _run([c1, c2], registrations, tmp_path, "work")
    expected = {"availability_convention": {CONVENTION: 2}}

    summary = summarize_pit_availability("spot-bar", [result, result])
    assert summary["availability_convention"] == expected["availability_convention"]

    result.manifest.pop("pit_availability")
    assert summarize_pit_availability("spot-bar", [result], decode_missing=False) is None
    decoded = summarize_pit_availability("spot-bar", [result, result])
    assert decoded["availability_convention"] == expected["availability_convention"]
    assert decoded["field_known_at"]["rows"] == 2


def test_rows_without_markers_report_none(tmp_path):
    def fetch(cells):
        rows = [_row(cell, ...) for cell in cells]
        for row in rows:
            row.pop("field_known_at")
            row.pop("known_at")
        return rows

    registrations = _registration(fetch)
    cell = CoverageCell("spot-bar", DAY1, "AAA")
    result = _run([cell], registrations, tmp_path, "work")
    assert [entry["rows"] for entry in result.manifest["pit_availability"]] == [1]
    assert summarize_pit_availability("spot-bar", [result]) is None
