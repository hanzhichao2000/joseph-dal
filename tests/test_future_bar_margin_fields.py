from datetime import UTC, date, datetime, timedelta
from pathlib import Path

import pytest
from conftest import v1_test_registry

from joseph_dal.batch import select_preflight
from joseph_dal.coverage import CoverageCell
from joseph_dal.row_provider import RowProviderSpec
from joseph_dal.row_registration import register_row_provider
from joseph_dal.schemas import CONTRACT_DAY, default_registry, render_directory
from joseph_dal.streaming import open_stream

DAY = date(2024, 1, 2)
STAMP = datetime(2024, 1, 2, 7, 0, tzinfo=UTC)
NOTICE = datetime(2024, 1, 1, 9, 0, tzinfo=UTC)
PRODUCT = "CFFEX.IF"
CELL = CoverageCell("future-bar", DAY, PRODUCT)
MARGIN_FIELDS = (
    "margin_rate_long",
    "margin_rate_short",
    "hedge_margin_rate_long",
    "hedge_margin_rate_short",
)
BASE_FIELDS = (
    "product",
    "open",
    "high",
    "low",
    "close",
    "volume",
    "open_interest",
    "settle",
    "amount",
    "amount_basis",
    "amount_derived_from",
    "amount_estimator",
    "amount_estimator_version",
    "amount_exact",
    "listing_date",
    "maturity_date",
    "multiplier",
    "margin_rate",
)


def _row(with_margins):
    row = {
        "day": DAY.isoformat(),
        "symbol": "CFFEX.IF2502",
        "product": PRODUCT,
        "timestamp": STAMP,
        "known_at": STAMP,
        "open": 10.0,
        "high": 11.0,
        "low": 9.5,
        "close": 10.8,
        "volume": 12.0,
        "open_interest": 50.0,
        "settle": 10.5,
        "amount": 120.0,
        "amount_basis": "vendor_reported",
        "amount_derived_from": None,
        "amount_estimator": None,
        "amount_estimator_version": None,
        "amount_exact": None,
        "listing_date": DAY - timedelta(days=30),
        "maturity_date": DAY + timedelta(days=30),
        "multiplier": 300.0,
        "margin_rate": 0.12,
    }
    if with_margins:
        row |= dict(zip(MARGIN_FIELDS, (0.12, 0.13, 0.14, 0.15), strict=True))
        row["field_known_at"] = {name: NOTICE for name in MARGIN_FIELDS}
    return row


def _rows(row, fields, tmp_path: Path, pit_fields=()):
    spec = RowProviderSpec(
        provider_id="margin-fixture",
        capability_id="future-bar",
        fields=fields,
        pit_fields=pit_fields,
        cell_key=lambda r: CoverageCell("future-bar", date.fromisoformat(r["day"]), r["product"]),
        fetch=lambda cells: [row],
    )
    registration = register_row_provider(spec, registry=v1_test_registry())
    result = select_preflight(
        [CELL],
        [registration.provider_id],
        {registration.provider_id: registration},
        work_dir=tmp_path / "work",
        cache_dir=tmp_path / "cache",
    )[1]
    assert result.manifest["status"] == "success"
    stream = open_stream(result.revisions, "future-bar", registration.provider)
    rows = []
    try:
        while True:
            try:
                rows.append(stream.next())
            except StopIteration:
                break
    finally:
        stream.close()
    return registration, result, rows


def test_schema_lists_the_four_margin_rates_as_optional_point_in_time_fields():
    assert set(MARGIN_FIELDS) <= set(CONTRACT_DAY.fields)
    assert set(MARGIN_FIELDS) <= set(CONTRACT_DAY.pit_fields)
    assert set(MARGIN_FIELDS) <= set(CONTRACT_DAY.optional_fields)
    assert CONTRACT_DAY.schema_version == "1"
    assert "margin_rate" in CONTRACT_DAY.pit_fields
    future_bar = next(
        line for line in render_directory().splitlines() if line.startswith("| `execution-terms` ")
    )
    for name in MARGIN_FIELDS:
        assert f"`{name}` (known_at)" in future_bar


def test_provider_supplying_the_four_rates_round_trips_values_and_field_clocks(tmp_path):
    _, _, rows = _rows(_row(True), (*BASE_FIELDS, *MARGIN_FIELDS), tmp_path, MARGIN_FIELDS)
    (row,) = rows
    assert [row[name] for name in MARGIN_FIELDS] == [0.12, 0.13, 0.14, 0.15]
    assert row["margin_rate"] == 0.12
    assert all(row["field_known_at"][name] == NOTICE for name in MARGIN_FIELDS)


def test_provider_without_the_four_rates_is_admitted_unchanged(tmp_path):
    _, result, rows = _rows(_row(False), BASE_FIELDS, tmp_path)
    (row,) = rows
    assert result.manifest["field_gaps"] == []
    assert row["margin_rate"] == 0.12
    assert not set(MARGIN_FIELDS) & set(row)


def test_margin_rate_field_names_are_not_accepted_outside_the_schema():
    spec = RowProviderSpec(
        provider_id="margin-fixture",
        capability_id="future-bar",
        fields=("close", "margin_rate_both"),
        pit_fields=(),
        cell_key=lambda r: CoverageCell("future-bar", DAY, PRODUCT),
        fetch=lambda cells: [],
    )
    with pytest.raises(ValueError, match="margin_rate_both"):
        default_registry().validate(spec)
