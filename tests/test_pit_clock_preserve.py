from datetime import UTC, date, datetime, timedelta

import pytest

from joseph_dal.coverage import CoverageCell
from joseph_dal.lake_admission import _key
from joseph_dal.row_provider import RowProviderSpec
from joseph_dal.row_registration import _fetch
from joseph_dal.schemas import default_registry

DAY = date(2022, 7, 20)
STAMP = datetime(2022, 7, 20, 1, 35, tzinfo=UTC)
CAP = "future-bar-minute"
CELL = CoverageCell(CAP, DAY, "CFFEX.IF2208", 5)


def _row():
    fields = ("open", "high", "low", "close", "volume")
    return {
        "day": DAY.isoformat(),
        "symbol": CELL.symbol,
        "timestamp": STAMP,
        "known_at": STAMP,
        **dict.fromkeys(fields, 1.0),
        "field_known_at": dict.fromkeys(fields, STAMP),
    }


def _run(row):
    schema = default_registry().for_capability(CAP)
    fields = ("open", "high", "low", "close", "volume")
    spec = RowProviderSpec(
        "pit-row", CAP, fields, (), lambda row: CELL, lambda cells: [row], supported_intervals=(5,)
    )
    pairs, _, _ = _fetch(
        spec, frozenset({CELL}), schema_fields=schema.fields, schema_pit_fields=schema.pit_fields
    )
    return pairs[0][1]


def test_clock_validation_preserves_complete_snapshot_row():
    row = _row()
    assert "availability" not in row
    actual = _run(row)
    assert actual == row
    assert _key(actual) == _key(row)


def test_clock_validation_preserves_existing_availability():
    row = _row()
    row["availability"] = {"close": STAMP}
    assert _run(row) == row


@pytest.mark.parametrize("fault", ["late", "contradictory", "missing"])
def test_clock_validation_still_rejects_invalid_evidence(fault):
    row = _row()
    if fault == "late":
        row["field_known_at"]["close"] = STAMP + timedelta(seconds=1)
    elif fault == "contradictory":
        row["availability"] = {"close": STAMP - timedelta(seconds=1)}
    else:
        del row["field_known_at"]["close"]
        row.pop("known_at")
    with pytest.raises(ValueError, match="unavailable|contradictory|explicit"):
        _run(row)
