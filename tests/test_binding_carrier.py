import json
from datetime import UTC, date, datetime

import pytest

from joseph_dal import (
    AdmissionContext,
    AdmissionRequest,
    ContractBinding,
    CoverageCell,
    admit_capabilities,
    contract_binding_scope,
    current_contract_binding,
)
from joseph_dal.admission import _merge_context
from joseph_dal.batch import select_preflight
from joseph_dal.exceptions import DalHostError
from joseph_dal.preflight import GapError
from joseph_dal.row_provider import RowProviderSpec
from joseph_dal.row_registration import register_row_provider
from joseph_dal.schemas import default_registry
from joseph_dal.streaming import open_stream

DAY = date(2024, 1, 2)
NEXT = date(2024, 1, 3)
STAMP = datetime(2024, 1, 2, 7, 0, tzinfo=UTC)
PRODUCT = "CFFEX.IF"
CONTRACTS = ("CFFEX.IF2401", "CFFEX.IF2402")


def _bar_row(day, contract, product=PRODUCT, *, settle=10.5):
    row = {
        "day": day.isoformat(),
        "product": product,
        "symbol": contract,
        "timestamp": STAMP,
        "known_at": STAMP,
        "open": 10.0,
        "high": 11.0,
        "low": 9.5,
        "close": 10.8,
        "volume": 12.0,
        "open_interest": 50.0,
        "settle": settle,
        "amount": 120.0,
        "amount_basis": "vendor_reported",
    }
    return row


def _bar_fields():
    return (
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
    )


def _bar_registration(fetch, *, provider_id="binding-bar"):
    spec = RowProviderSpec(
        provider_id=provider_id,
        capability_id="future-bar",
        fields=_bar_fields(),
        pit_fields=(),
        cell_key=lambda row: CoverageCell(
            "future-bar", date.fromisoformat(row["day"]), row["product"]
        ),
        fetch=fetch,
    )
    return register_row_provider(spec, registry=default_registry())


def _drain(provider, revisions):
    stream = open_stream(revisions, "future-bar", provider)
    rows = []
    try:
        while True:
            try:
                rows.append(stream.next())
            except StopIteration:
                break
    finally:
        stream.close()
    return rows


def test_binding_distinguishes_absent_entry_from_empty_roster():
    binding = ContractBinding(
        {
            (PRODUCT, DAY): CONTRACTS,
            ("SHFE.rb", DAY): (),
        },
        by_day={NEXT: ("SHFE.rb2405",)},
    )
    assert binding.for_product(PRODUCT, DAY) == CONTRACTS
    assert binding.for_product("SHFE.rb", DAY) == ()
    assert binding.for_product(PRODUCT, NEXT) is None
    assert binding.for_product("SHFE.ag", DAY) is None

    cell = CoverageCell("future-bar", DAY, PRODUCT)
    empty_cell = CoverageCell("future-bar", DAY, "SHFE.rb")
    assert binding.for_cell(cell) == CONTRACTS
    assert binding.get(cell) == CONTRACTS
    assert binding.for_cell(empty_cell) == ()
    assert binding.for_cell(CoverageCell("future-bar", NEXT, PRODUCT)) is None
    assert binding.for_cell(CoverageCell("future-bar", None, PRODUCT)) is None

    cost_cell = CoverageCell("execution-costs", NEXT, None)
    day_bound = ContractBinding({(PRODUCT, NEXT): CONTRACTS})
    assert day_bound.for_day(NEXT) == CONTRACTS
    assert day_bound.for_cell(cost_cell) == CONTRACTS
    assert day_bound.for_day(DAY) is None
    assert binding.for_day(NEXT) == ("SHFE.rb2405",)

    summary = binding.summary()
    assert summary["products"] == sorted({PRODUCT, "SHFE.rb"})
    assert summary["days"] == [DAY.isoformat(), NEXT.isoformat()]
    assert summary["day_counts"] == {
        DAY.isoformat(): 2,
        NEXT.isoformat(): 1,
    }
    assert binding.for_day(DAY) == CONTRACTS  # precomputed by_day from product entries

    explicit_only = ContractBinding(by_day={NEXT: ("SHFE.rb2405", "SHFE.rb2406")})
    explicit_summary = explicit_only.summary()
    assert explicit_summary["days"] == [NEXT.isoformat()]
    assert explicit_summary["day_counts"] == {NEXT.isoformat(): 2}
    assert explicit_only.for_day(NEXT) == ("SHFE.rb2405", "SHFE.rb2406")

    big = ContractBinding({(PRODUCT, DAY): tuple(f"CFFEX.IF2{i:03d}" for i in range(500))})
    encoded = json.dumps(big.summary())
    assert "CFFEX.IF2001" not in encoded
    assert len(encoded) < 2000


def test_binding_validates_entries():
    with pytest.raises(ValueError, match="nonempty strings"):
        ContractBinding({(PRODUCT, DAY): ("",)})
    with pytest.raises(ValueError, match="nonempty strings"):
        ContractBinding({(PRODUCT, DAY): ("IF2401", None)})  # type: ignore[list-item]


def test_carrier_scope_resets_token_on_exceptions_and_nesting():
    outer = ContractBinding({(PRODUCT, DAY): CONTRACTS})
    inner = ContractBinding({(PRODUCT, DAY): ()})
    assert current_contract_binding() is None
    with pytest.raises(RuntimeError, match="boom"), contract_binding_scope(outer) as active:
        assert active is outer
        assert current_contract_binding() is outer
        with contract_binding_scope(inner):
            assert current_contract_binding() is inner
        assert current_contract_binding() is outer
        raise RuntimeError("boom")
    assert current_contract_binding() is None

    token_active = ContractBinding({(PRODUCT, NEXT): ()})
    with contract_binding_scope(token_active):
        assert current_contract_binding() is token_active
    assert current_contract_binding() is None


def test_lazy_fetch_rows_and_pass2_see_binding_and_reset_afterwards(tmp_path):
    binding = ContractBinding({(PRODUCT, DAY): CONTRACTS})
    cell = CoverageCell("future-bar", DAY, PRODUCT)
    seen = []

    def fetch(cells):
        active = current_contract_binding()
        seen.append((active, {c: (active.for_cell(c) if active else None) for c in cells}))
        call_number = len(seen)
        if call_number == 1:
            # Pass 1 omits bound contract IF2402; _declared_contracts must bridge the gap.
            yield from (_bar_row(DAY, CONTRACTS[0]) for _ in [0])
            return
        assert active is binding
        # Lazy generator consumption must still run inside the binding scope.
        for contract in CONTRACTS:
            assert current_contract_binding() is binding
            yield _bar_row(DAY, contract, settle=11.0)

    reg = _bar_registration(fetch)
    result = select_preflight(
        [cell],
        [reg.provider_id],
        {reg.provider_id: reg},
        work_dir=tmp_path / "work",
        cache_dir=tmp_path / "cache",
        contract_binding=binding,
    )[1]
    assert current_contract_binding() is None
    assert len(seen) == 2
    assert seen[0][0] is binding and seen[0][1] == {cell: CONTRACTS}
    assert seen[1][0] is binding and seen[1][1] == {cell: CONTRACTS}
    assert result.manifest["pass_counts"]["field_gap_requery"] == 1
    assert result.manifest["pass_counts"]["total"] == 2
    rows = _drain(reg.provider, result.revisions)
    assert sorted(row["symbol"] for row in rows) == list(CONTRACTS)

    # Direct preflight path keeps binding on replay manifests and resets after fetch errors.
    error_seen = []

    def failing_fetch(cells):
        error_seen.append(current_contract_binding())
        raise RuntimeError("fetch exploded")

    bad_reg = _bar_registration(failing_fetch, provider_id="binding-bad")
    with pytest.raises(DalHostError):
        select_preflight(
            [cell],
            [bad_reg.provider_id],
            {bad_reg.provider_id: bad_reg},
            work_dir=tmp_path / "work-bad",
            cache_dir=tmp_path / "cache-bad",
            contract_binding=binding,
        )
    assert error_seen == [binding]
    assert current_contract_binding() is None


def test_day_only_cost_binding_checks_omitted_contracts_and_fail_closed(tmp_path):
    cost_fields = ("rate", "multiplier")
    cost_cell = CoverageCell("execution-costs", DAY, None)
    binding = ContractBinding({(PRODUCT, DAY): CONTRACTS}, by_day={DAY: CONTRACTS})
    calls = []

    def fetch_missing(cells):
        active = current_contract_binding()
        assert active is binding
        calls.append((cells, active.for_cell(next(iter(cells)))))
        return [
            {
                "day": DAY.isoformat(),
                "symbol": CONTRACTS[1],
                "rate": 0.0001,
                "multiplier": 300.0,
                "known_at": STAMP,
            }
        ]

    spec = RowProviderSpec(
        provider_id="binding-costs",
        capability_id="execution-costs",
        fields=cost_fields,
        pit_fields=cost_fields,
        cell_key=lambda row: CoverageCell("execution-costs", date.fromisoformat(row["day"]), None),
        fetch=fetch_missing,
    )
    reg = register_row_provider(spec, registry=default_registry())
    with pytest.raises(GapError) as caught:
        select_preflight(
            [cost_cell],
            [reg.provider_id],
            {reg.provider_id: reg},
            work_dir=tmp_path / "cost-work",
            cache_dir=tmp_path / "cost-cache",
            contract_binding=binding,
        )
    assert current_contract_binding() is None
    assert len(calls) == 2
    assert calls[0][1] == CONTRACTS and calls[1][1] == CONTRACTS
    missing = [e for e in caught.value.payload["field_gaps"] if e.get("missing_contract")]
    assert {e["contract"] for e in missing} == {CONTRACTS[0]}

    good_calls = []

    def fetch_both(cells):
        good_calls.append(current_contract_binding())
        return [
            {
                "day": DAY.isoformat(),
                "symbol": contract,
                "rate": 0.0002,
                "multiplier": 300.0,
                "known_at": STAMP,
            }
            for contract in CONTRACTS
        ]

    good_spec = RowProviderSpec(
        provider_id="binding-costs-good",
        capability_id="execution-costs",
        fields=cost_fields,
        pit_fields=cost_fields,
        cell_key=lambda row: CoverageCell("execution-costs", date.fromisoformat(row["day"]), None),
        fetch=fetch_both,
    )
    good_reg = register_row_provider(good_spec, registry=default_registry())
    ok = select_preflight(
        [cost_cell],
        [good_reg.provider_id],
        {good_reg.provider_id: good_reg},
        work_dir=tmp_path / "cost-work-ok",
        cache_dir=tmp_path / "cost-cache-ok",
        contract_binding=binding,
    )[1]
    assert ok.manifest["status"] == "success"
    assert good_calls == [binding]
    assert current_contract_binding() is None


def test_admission_context_merges_binding_and_explicit_binding_needs_no_session_days(tmp_path):
    base_binding = ContractBinding({(PRODUCT, DAY): CONTRACTS})
    override_binding = ContractBinding({(PRODUCT, DAY): (CONTRACTS[1],)})
    cell = CoverageCell("future-bar", DAY, CONTRACTS[1])
    seen = []

    def fetch(cells):
        active = current_contract_binding()
        assert active is not None
        seen.append(active)
        contracts = active.for_cell(cell) or ()
        return [_bar_row(DAY, contract) for contract in contracts]

    from joseph_dal.schemas import CONTRACT_DAY_V2

    def phys_fetch(cells):
        active = current_contract_binding()
        assert active is not None
        seen.append(active)
        contracts = active.for_day(DAY) or ()
        return [
            dict.fromkeys(CONTRACT_DAY_V2.fields, 1.0)
            | {
                "day": DAY,
                "symbol": c,
                "product": PRODUCT,
                "subject": c,
                "timestamp": STAMP,
                "known_at": STAMP,
                "field_known_at": dict.fromkeys(CONTRACT_DAY_V2.pit_fields, STAMP),
                "amount_basis": "vendor_reported",
                "amount_derived_from": None,
                "amount_estimator": None,
                "amount_estimator_version": None,
                "amount_exact": None,
            }
            for c in contracts
        ]

    spec = RowProviderSpec(
        "binding-bar-phys",
        "future-bar",
        CONTRACT_DAY_V2.fields,
        CONTRACT_DAY_V2.pit_fields,
        lambda row: CoverageCell("future-bar", row["day"], row["symbol"]),
        phys_fetch,
    )
    reg = register_row_provider(spec, registry=default_registry())
    result = admit_capabilities(
        AdmissionRequest(
            demands={"future-bar": {cell}},
            sources={"future-bar": [reg.provider_id]},
            providers={reg.provider_id: reg},
            work_dir=tmp_path / "work",
            cache_dir=tmp_path / "cache",
            context=AdmissionContext(
                contract_binding=base_binding, session_days=frozenset({DAY}), cutoff=STAMP
            ),
            capability_contexts={
                "future-bar": AdmissionContext(
                    contract_binding=override_binding, session_days=frozenset({DAY}), cutoff=STAMP
                )
            },
        )
    )
    # No catalog source configured, no session_days: explicit binding alone suffices.
    assert set(result.capabilities) == {"future-bar"}
    assert seen and all(item is override_binding for item in seen)
    assert current_contract_binding() is None

    # Merging keeps base binding when capability context omits it.
    merged = _merge_context(AdmissionContext(contract_binding=base_binding), AdmissionContext())
    assert merged.contract_binding is base_binding
    merged_override = _merge_context(
        AdmissionContext(contract_binding=base_binding),
        AdmissionContext(contract_binding=override_binding),
    )
    assert merged_override.contract_binding is override_binding


def test_binding_by_day_precomputed_and_o1_day_lookup():
    binding = ContractBinding({(PRODUCT, DAY): CONTRACTS, ("SHFE.rb", DAY): ("SHFE.rb2405",)})
    assert dict(binding.by_day) == {DAY: tuple(sorted(CONTRACTS + ("SHFE.rb2405",)))}
    assert binding.for_day(DAY) == tuple(sorted(CONTRACTS + ("SHFE.rb2405",)))
    assert binding.for_day(NEXT) is None


def test_open_stream_filters_unbound_rows_when_binding_active(tmp_path):
    binding = ContractBinding({(PRODUCT, DAY): (CONTRACTS[1],)})
    cell = CoverageCell("future-bar", DAY, PRODUCT)
    reg = _bar_registration(
        lambda cells: [
            _bar_row(DAY, CONTRACTS[0], settle=1.0),
            _bar_row(DAY, CONTRACTS[1], settle=2.0),
        ]
    )
    result = select_preflight(
        [cell],
        [reg.provider_id],
        {reg.provider_id: reg},
        work_dir=tmp_path / "work-stream",
        cache_dir=tmp_path / "cache-stream",
    )[1]
    with contract_binding_scope(binding):
        stream = open_stream(result.revisions, "future-bar", reg.provider)
        try:
            rows = []
            while stream.peek() is not None:
                rows.append(stream.next())
        finally:
            stream.close()
    assert [row["symbol"] for row in rows] == [CONTRACTS[1]]
    # Explicit pin read without binding scope still returns full stored rows.
    assert len(_drain(reg.provider, result.revisions)) == 2


def test_catalog_contract_identity_validates_alias_product_and_month():
    from joseph_dal import canonical_futures_contract

    assert canonical_futures_contract("CFFEX.IF", "IF2401.CFE") == "CFFEX.IF2401"
    assert canonical_futures_contract("CFFEX.IF", "CFFEX.IF2401") == "CFFEX.IF2401"
    assert canonical_futures_contract("SHFE.rb", "SHFE.rb2405") == "SHFE.rb2405"
    for product, symbol in (
        ("CFFEX.IF", "CFFEX.IH2401"),
        ("CFFEX.IF", "SHFE.IF2401"),
        ("CFFEX.IF", "CFFEX.IF2413"),
        ("CFFEX.IF", "CFFEX.IF2400"),
        ("CFFEX.IF", "IF2401"),
    ):
        with pytest.raises(ValueError):
            canonical_futures_contract(product, symbol)
