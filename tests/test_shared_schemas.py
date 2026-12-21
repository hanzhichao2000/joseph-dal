from pathlib import Path

import pytest

from joseph_dal import schemas
from joseph_dal.row_provider import RowProviderError
from joseph_dal.schemas import default_registry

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
