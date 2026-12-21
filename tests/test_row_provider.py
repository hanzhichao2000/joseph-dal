from dataclasses import replace
from datetime import date

import pytest

from joseph_dal.coverage import CoverageCell
from joseph_dal.row_provider import (
    CapabilitySchema,
    RowProviderError,
    RowProviderSpec,
    SchemaRegistry,
    iter_cells,
)

SCHEMA = CapabilitySchema(
    capability_id="daily_bars",
    schema_version="1",
    fields=("open", "high", "low", "close", "volume", "amount"),
    pit_fields=("close", "amount"),
)


def cell(row):
    return CoverageCell("daily_bars", date.fromisoformat(row["day"]), row["symbol"])


def fetch(cells):
    return []


def spec(**overrides):
    base = {
        "provider_id": "reference",
        "capability_id": "daily_bars",
        "fields": ("close", "volume", "amount"),
        "pit_fields": ("close", "amount"),
        "cell_key": cell,
        "fetch": fetch,
    }
    base.update(overrides)
    return RowProviderSpec(**base)


def fresh():
    reg = SchemaRegistry()
    reg.register(SCHEMA)
    return reg


def test_reference_provider_declares_every_field():
    validated = fresh().validate(spec())
    assert validated.source == "reference"
    assert validated.cache_default is True
    assert validated.history_mode == "by_date"


def test_second_schema_for_a_capability_is_refused():
    reg = fresh()
    with pytest.raises(RowProviderError, match="already has a DAL schema"):
        reg.register(replace(SCHEMA, schema_version="2"))


def test_unregistered_capability_is_refused():
    with pytest.raises(RowProviderError, match="no DAL schema"):
        fresh().validate(spec(capability_id="unknown-capability"))


@pytest.mark.parametrize(
    ("member", "message"),
    [
        ("provider_id", r"requires a non-empty provider_id"),
        ("fields", r"requires a non-empty fields"),
        ("cell_key", r"requires a callable cell_key"),
        ("fetch", r"requires a callable fetch"),
    ],
)
def test_missing_member_is_refused_by_name(member, message):
    broken = {
        "provider_id": "",
        "fields": (),
        "cell_key": None,
        "fetch": None,
    }[member]
    with pytest.raises(RowProviderError) as excinfo:
        fresh().validate(spec(**{member: broken}))
    assert excinfo.match(message)
    assert "reference" in str(excinfo.value) or member == "provider_id"


@pytest.mark.parametrize("name", ["symbol", "day", "timestamp", "known_at"])
def test_reserved_row_key_names_cannot_be_declared_fields(name):
    with pytest.raises(RowProviderError, match=f"reserved.*{name}"):
        fresh().validate(spec(fields=("close", name)))


def test_undeclared_field_is_refused_by_name():
    with pytest.raises(RowProviderError, match="turnover"):
        fresh().validate(spec(fields=("close", "turnover")))


def test_empty_fields_is_refused():
    with pytest.raises(RowProviderError, match="non-empty fields"):
        fresh().validate(spec(fields=()))


def test_pit_fields_must_be_supplied_and_defined():
    with pytest.raises(RowProviderError, match="not supplied"):
        fresh().validate(spec(fields=("close",), pit_fields=("close", "amount")))
    with pytest.raises(RowProviderError, match="does not define"):
        fresh().validate(spec(pit_fields=("volume",)))


def test_cache_default_must_be_bool():
    with pytest.raises(RowProviderError, match="cache_default"):
        fresh().validate(spec(cache_default="yes"))


def test_iter_cells_refuses_a_row_outside_the_capability():
    def wrong(row):
        return CoverageCell("other", date(2024, 1, 2), "X")

    bad = spec(cell_key=wrong)
    fresh().validate(bad)
    with pytest.raises(RowProviderError, match="outside"):
        list(iter_cells(bad, [{"day": "2024-01-02", "symbol": "X"}]))


def test_iter_cells_pairs_rows_with_declared_cells():
    good = spec()
    rows = [{"day": "2024-01-02", "symbol": "X"}]
    pairs = list(iter_cells(good, rows))
    assert pairs == [(CoverageCell("daily_bars", date(2024, 1, 2), "X"), rows[0])]


def test_shared_authority_and_constituent_schemas_have_contract_fields():
    from joseph_dal.schemas import default_registry

    registry = default_registry()
    authority = registry.for_capability("contract-authority")
    membership = registry.for_capability("index_constituents")
    assert {"observed_at", "fields"} <= set(authority.fields)
    assert {"provider_code", "membership", "weights"} <= set(membership.fields)


def test_contract_day_amount_basis_and_nan_admission():
    from dataclasses import replace
    from datetime import date
    from math import nan

    import pytest

    from joseph_dal.coverage import CoverageCell
    from joseph_dal.row_provider import RowProviderError, RowProviderSpec, check_missing, iter_cells
    from joseph_dal.schemas import (
        AMOUNT_ESTIMATOR_ID,
        AMOUNT_ESTIMATOR_INPUTS,
        AMOUNT_ESTIMATOR_VERSION,
    )

    cell = CoverageCell("contract-day", date(2024, 1, 2), "X")
    fields = (
        "amount",
        "amount_basis",
        "amount_derived_from",
        "amount_estimator",
        "amount_estimator_version",
        "amount_exact",
    )
    spec = RowProviderSpec("test", "contract-day", fields, (), lambda row: cell, lambda cells: ())
    conditional = fields[1:]
    reported = {
        "amount": 1.0,
        "amount_basis": "vendor_reported",
        "amount_derived_from": None,
        "amount_estimator": None,
        "amount_estimator_version": None,
        "amount_exact": None,
    }
    assert check_missing(spec, cell, reported, conditional_fields=conditional) == ()
    estimate = {
        **reported,
        "amount_basis": "estimated",
        "amount_derived_from": list(AMOUNT_ESTIMATOR_INPUTS),
        "amount_estimator": AMOUNT_ESTIMATOR_ID,
        "amount_estimator_version": AMOUNT_ESTIMATOR_VERSION,
        "amount_exact": False,
    }
    assert check_missing(spec, cell, estimate, conditional_fields=conditional) == ()
    with pytest.raises(RowProviderError, match="amount"):
        check_missing(
            spec, cell, {**estimate, "amount_estimator": None}, conditional_fields=conditional
        )
    with pytest.raises(RowProviderError, match="amount"):
        check_missing(
            spec, cell, {**reported, "amount_basis": None}, conditional_fields=conditional
        )
    missing = {**reported, "amount": nan, "amount_basis": None, "missing": ["amount"]}
    _, normalized = next(iter_cells(replace(spec, fetch=lambda cells: [missing]), [missing]))
    assert normalized["amount"] is None
    assert check_missing(spec, cell, normalized, conditional_fields=conditional) == ("amount",)


def test_approved_index_and_member_position_schemas():
    from joseph_dal.schemas import default_registry

    registry = default_registry()
    assert set(registry.for_capability("index_bars").fields) == {
        "open",
        "high",
        "low",
        "close",
        "volume",
        "amount",
    }
    assert {"observed_at", "report_at", "available_at", "evidence_sha256", "long", "short"} <= set(
        registry.for_capability("futures-member-positions").fields
    )
    assert "futures_bars" not in registry


@pytest.mark.parametrize(
    "capability,field",
    [
        ("index_constituents", "weights"),
        ("futures-member-positions", "report_at"),
        ("futures-member-positions", "available_at"),
        ("futures-member-positions", "availability_evidence_sha256"),
    ],
)
def test_optional_fields_need_missing_diagnostics(capability, field):
    from joseph_dal.coverage import CoverageCell
    from joseph_dal.row_provider import RowProviderError, RowProviderSpec, check_missing
    from joseph_dal.schemas import default_registry

    schema = default_registry().for_capability(capability)
    cell = CoverageCell(capability, date(2024, 1, 2), "A")
    spec = RowProviderSpec("fixture", capability, (field,), (), lambda row: cell, lambda cells: [])
    with pytest.raises(RowProviderError, match="missing diagnostic"):
        check_missing(spec, cell, {field: None}, conditional_fields=schema.conditional_fields)
    assert check_missing(
        spec, cell, {field: None, "missing": [field]}, conditional_fields=schema.conditional_fields
    ) == (field,)
