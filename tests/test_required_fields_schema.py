import json
from dataclasses import astuple
from datetime import UTC, date, datetime, timedelta

import pytest

from joseph_dal.coverage import CoverageCell
from joseph_dal.journal import RequestJournal
from joseph_dal.preflight import _cells
from joseph_dal.row_provider import (
    CapabilitySchema,
    RowProviderError,
    RowProviderSpec,
    missing_required_fields,
)
from joseph_dal.row_store import iter_rows, write_rows
from joseph_dal.schemas import default_registry
from joseph_dal.verify import admit_receipt_file

DAY = date(2024, 1, 2)
STAMP = datetime(2024, 1, 2, 7, 0, tzinfo=UTC)

EXPECTED_OPTIONAL = {
    "execution-terms": {
        "intraday_open_rate",
        "intraday_open_fixed_per_lot",
        "margin_rate_long",
        "margin_rate_short",
        "hedge_margin_rate_long",
        "hedge_margin_rate_short",
    },
    "spot-bar": {"adj_close", "dividend", "split", "payment"},
    "index-constituents": {"weights"},
    "future-member-positions": {
        "report_at",
        "available_at",
        "availability_evidence_sha256",
    },
    "corporate-action": {"record_date", "ex_date", "payment_date"},
}


def _future_spec(schema: CapabilitySchema) -> RowProviderSpec:
    return RowProviderSpec(
        provider_id="fixture-bars",
        capability_id="future-bar",
        fields=tuple(n for n in schema.fields if not n.endswith(("_long", "_short"))),
        pit_fields=schema.pit_fields,
        cell_key=lambda row: CoverageCell(
            "future-bar", date.fromisoformat(row["day"]), row["symbol"]
        ),
        fetch=lambda cells: (),
    )


def _future_row(**overrides):
    row = {
        "day": DAY.isoformat(),
        "symbol": "IF2401",
        "product": "IF",
        "timestamp": STAMP,
        "known_at": STAMP,
        "open": 10.0,
        "high": 12.0,
        "low": 9.0,
        "close": 11.0,
        "volume": 20.0,
        "open_interest": 100.0,
        "settle": 10.5,
        "amount": 220.0,
        "amount_basis": "vendor_reported",
        "amount_derived_from": None,
        "amount_estimator": None,
        "amount_estimator_version": None,
        "amount_exact": None,
        "listing_date": DAY - timedelta(days=60),
        "maturity_date": DAY + timedelta(days=30),
        "multiplier": 300.0,
        "margin_rate": 0.12,
    }
    row.update(overrides)
    return row


def test_schema_required_fields_precedence_matrix():
    registry = default_registry()
    for schema in registry.schemas():
        expected_required = tuple(
            name
            for name in schema.fields
            if name not in set(schema.optional_fields) | set(schema.conditional_fields)
        )
        assert schema.required_fields == expected_required
        if schema.capability_id in EXPECTED_OPTIONAL:
            assert set(schema.optional_fields) == EXPECTED_OPTIONAL[schema.capability_id]
        else:
            assert schema.optional_fields == ()


def test_optional_fields_validated_like_conditional_fields():
    base = {
        "capability_id": "custom-matrix",
        "schema_version": "1",
        "fields": ("a", "b", "c", "d"),
        "conditional_fields": ("b",),
    }
    with pytest.raises(RowProviderError, match="optional fields outside schema"):
        CapabilitySchema(**base, optional_fields=("missing",))
    with pytest.raises(RowProviderError, match="duplicate"):
        CapabilitySchema(**base, optional_fields=("a", "a"))
    with pytest.raises(RowProviderError):
        CapabilitySchema(**base, optional_fields=("",))
    schema = CapabilitySchema(**base, optional_fields=("c",))
    assert schema.required_fields == ("a", "d")


def test_optional_pit_fields_keep_clock_meaning_only():
    daily = default_registry().for_capability("spot-bar")
    for name in ("open", "high", "low", "volume"):
        assert name in daily.optional_pit_fields
        assert name not in daily.optional_fields
        assert name in daily.required_fields


def test_vendor_reported_unset_estimator_metadata_is_not_a_field_gap():
    from joseph_dal.schemas import CONTRACT_DAY

    schema = CONTRACT_DAY
    row = _future_row()
    assert missing_required_fields(schema, row, schema.fields) == ()

    for name in ("listing_date", "maturity_date", "multiplier", "margin_rate"):
        optional_absent = _future_row(**{name: None}, missing=[name])
        assert missing_required_fields(schema, optional_absent, schema.fields) == ()

    weak = _future_row(close=None, missing=["close"])
    assert missing_required_fields(schema, weak, schema.fields) == ("close",)

    silent = _future_row(settle=None)
    silent.pop("settle")
    silent_with_none = _future_row(settle=None)
    assert "settle" in missing_required_fields(schema, silent_with_none, schema.fields)
    assert "settle" in missing_required_fields(schema, silent, schema.fields)


def test_optional_absence_survives_persistence_without_gap(tmp_path):
    from joseph_dal.schemas import CONTRACT_DAY

    schema = CONTRACT_DAY
    spec = _future_spec(schema)
    cell = CoverageCell("future-bar", DAY, "IF2401")
    row = _future_row(listing_date=None, multiplier=None, missing=["listing_date", "multiplier"])
    record = write_rows(
        [(cell, row)],
        spec=spec,
        schema_version=schema.schema_version,
        out_dir=tmp_path,
        conditional_fields=schema.conditional_fields,
    )
    (tmp_path / "receipt.json").write_text(record.to_json(), encoding="utf-8")
    admitted = admit_receipt_file(tmp_path, "receipt.json", record)
    decoded = list(iter_rows(admitted, spec=schema))
    assert len(decoded) == 1
    decoded_row = decoded[0][2]
    assert set(decoded_row["missing"]) == {"listing_date", "multiplier"}
    assert missing_required_fields(schema, decoded_row, spec.fields) == ()


def test_coverage_cell_serialization_snapshot_unchanged(tmp_path):
    cell = CoverageCell("future-bar", DAY, "IF2401")
    assert astuple(cell) == ("future-bar", DAY, "IF2401", None)
    assert tuple(cell.__dataclass_fields__) == ("capability_id", "day", "symbol", "interval")
    assert _cells([cell]) == [
        {"capability_id": "future-bar", "day": "2024-01-02", "symbol": "IF2401"}
    ]
    minute = CoverageCell("future-bar-minute", DAY, "IF2401", 5)
    assert _cells([minute]) == [
        {
            "capability_id": "future-bar-minute",
            "day": "2024-01-02",
            "symbol": "IF2401",
            "interval": 5,
        }
    ]
    journal = RequestJournal(tmp_path / "journal.jsonl")
    journal.asked("run-1", "request", [cell, minute])
    event = journal.events()[0]
    assert set(event) == {"type", "run_id", "request_id", "cells"}
    assert json.loads(json.dumps(event["cells"])) == _cells([cell, minute])
