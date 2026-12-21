from datetime import date
from pathlib import Path

import pytest

from joseph_dal import schemas
from joseph_dal.coverage import CoverageCell
from joseph_dal.publish import publish_revision
from joseph_dal.row_provider import RowProviderError, RowProviderSpec
from joseph_dal.row_store import iter_rows, write_rows
from joseph_dal.schemas import default_registry
from joseph_dal.verify import admit_receipt_file

SHARED = (
    "contract-day",
    "contract-catalog",
    "trading_calendar",
    "execution-costs",
    "contract-observation",
    "contract-bars-5m",
    "index-bars-5m",
)
CATALOG = Path(__file__).parents[1] / "docs" / "provider-contracts" / "capability-schemas.md"


def test_registry_owns_one_schema_per_shared_capability():
    registry = default_registry()
    for capability in (*SHARED, "daily_bars", "local-daily"):
        assert registry.for_capability(capability).capability_id == capability
    with pytest.raises(RowProviderError, match="already has a DAL schema"):
        registry.register(schemas.CONTRACT_DAY)


def test_contract_day_carries_point_in_time_amount_and_its_basis():
    schema = default_registry().for_capability("contract-day")
    assert {"amount", "amount_basis", "amount_derived_from", "missing"} <= set(schema.fields)
    assert {"amount", "multiplier", "margin_rate"} <= set(schema.pit_fields)
    assert schemas.AMOUNT_BASES == ("vendor_reported", "estimated")
    assert schemas.AMOUNT_ESTIMATOR_INPUTS == ("volume", "multiplier", "high", "low", "close")


def test_schema_fields_are_vendor_neutral_and_not_row_keys():
    for capability in SHARED:
        schema = default_registry().for_capability(capability)
        assert not set(schema.fields) & {"symbol", "day", "timestamp", "known_at"}
        assert set(schema.pit_fields) <= set(schema.fields)
    text = Path(schemas.__file__).read_text().lower()
    assert not any(name in text for name in ("ifind", "tsl", "cnequity", "tiingo", "cffex"))


def test_catalog_states_amount_basis_estimator_and_exclusion_rule():
    text = CATALOG.read_text()
    assert "vendor_reported" in text and "estimated" in text
    assert "volume × multiplier × (high + low + close) / 3" in text
    assert "lots" in text and "multiplier is required" in text
    assert "excluded" in text and "missing" in text
    for capability in SHARED:
        assert f"`{capability}`" in text


def test_contract_day_fields_and_pit_fields_are_pinned():
    schema = default_registry().for_capability("contract-day")
    assert schema.schema_version == "1"
    assert schema.fields == (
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
        "missing",
    )
    assert schema.pit_fields == (
        "open",
        "high",
        "low",
        "close",
        "volume",
        "open_interest",
        "settle",
        "amount",
        "listing_date",
        "maturity_date",
        "multiplier",
        "margin_rate",
    )


def test_missing_encoding_is_canonical_and_none_when_empty():
    assert schemas.encode_missing({}) is None
    assert schemas.encode_missing(None) is None
    text = schemas.encode_missing({"margin_rate": "unsupported", "amount": "missing"})
    assert text == '{"amount":"missing","margin_rate":"unsupported"}'
    assert schemas.decode_missing(text) == {"amount": "missing", "margin_rate": "unsupported"}
    assert schemas.decode_missing(None) == {}
    with pytest.raises(ValueError, match="missing reasons"):
        schemas.encode_missing({"amount": "gone"})


def test_missing_round_trips_through_the_parquet_row_store(tmp_path):
    registry = default_registry()
    schema = registry.for_capability("contract-day")
    spec = RowProviderSpec(
        provider_id="fixture",
        capability_id="contract-day",
        fields=(
            "close",
            "amount",
            "amount_basis",
            "amount_derived_from",
            "amount_exact",
            "missing",
        ),
        pit_fields=("close", "amount"),
        cell_key=lambda row: CoverageCell(
            "contract-day", date.fromisoformat(row["day"]), row["symbol"]
        ),
        fetch=lambda cells: (),
    )
    registry.validate(spec)
    estimate = ["volume", "multiplier", "high", "low", "close"]
    rows = [
        # January: no field is missing anywhere in the partition.
        ("2024-01-10", "A", 1.0, 10.0, "vendor_reported", None, None, None),
        ("2024-01-11", "A", 2.0, 20.0, "estimated", estimate, False, None),
        # February: different keys missing in different rows.
        ("2024-02-12", "A", 3.0, None, None, None, None, {"amount": "missing"}),
        ("2024-02-13", "A", 4.0, 5.0, "estimated", estimate, False, {"margin_rate": "unsupported"}),
        # March: every row names the same two fields.
        (
            "2024-03-14",
            "A",
            5.0,
            None,
            None,
            None,
            None,
            {"amount": "unsupported", "margin_rate": "missing"},
        ),
    ]
    pairs = []
    for day, symbol, close, amount, basis, derived, exact, missing in rows:
        row = {
            "day": day,
            "symbol": symbol,
            "close": close,
            "amount": amount,
            "amount_basis": basis,
            "amount_derived_from": derived,
            "amount_exact": exact,
            "missing": schemas.encode_missing(missing),
            "known_at": None,
        }
        pairs.append((spec.cell_key(row), row))

    class Export:
        def export(self, capability, window, out_dir):
            return write_rows(
                pairs, spec=spec, schema_version=schema.schema_version, out_dir=out_dir
            )

    record = publish_revision(
        Export(), "contract-day", None, tmp_path / "rev", receipt_name="r.json"
    )
    revision = admit_receipt_file(tmp_path / "rev", "r.json", record)
    seen = {cell.day.isoformat(): row for cell, _, row in iter_rows(revision, spec=spec)}
    assert {day: schemas.decode_missing(row["missing"]) for day, row in seen.items()} == {
        "2024-01-10": {},
        "2024-01-11": {},
        "2024-02-12": {"amount": "missing"},
        "2024-02-13": {"margin_rate": "unsupported"},
        "2024-03-14": {"amount": "unsupported", "margin_rate": "missing"},
    }
    assert seen["2024-01-10"]["missing"] is None
    assert seen["2024-02-13"]["amount_derived_from"] == estimate
    assert seen["2024-01-10"]["amount_exact"] is None
    assert seen["2024-01-11"]["amount_exact"] is False
