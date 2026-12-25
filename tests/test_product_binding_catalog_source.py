import json
from datetime import UTC, date, datetime
from pathlib import Path
from typing import Any

import pytest

from joseph_dal import (
    AdmissionContext,
    AdmissionError,
    AdmissionRequest,
    CoverageCell,
    admit_capabilities,
    current_contract_binding,
)
from joseph_dal._selection import active
from joseph_dal.batch import BatchProviderRegistration, select_preflight
from joseph_dal.preflight import GapError
from joseph_dal.row_provider import RowFetchResult, RowProviderSpec
from joseph_dal.row_registration import register_row_provider
from joseph_dal.schemas import (
    CONTRACT_BARS_5M,
    CONTRACT_CATALOG_V2,
    CONTRACT_DAY_V2,
    EXECUTION_TERMS,
    default_registry,
)

T0 = date(2024, 1, 2)
T1 = date(2024, 1, 3)
STAMP = datetime(2024, 1, 2, 7, 0, tzinfo=UTC)
PRODUCT = "CFFEX.IF"
OLD_CONTRACTS = ("CFFEX.IF2401", "CFFEX.IF2402")
NEW_CONTRACT = "CFFEX.IF2406"  # first listed on T1

BAR_FIELDS = CONTRACT_DAY_V2.fields


def _stamp(day: date) -> datetime:
    return datetime.combine(day, datetime.min.time(), tzinfo=UTC).replace(hour=7)


def _catalog_dataset() -> dict[tuple[date, str], list[tuple[str, date]]]:
    return {
        (T0, PRODUCT): [(c, date(2023, 12, 1)) for c in OLD_CONTRACTS],
        (T1, PRODUCT): [(c, date(2023, 12, 1)) for c in OLD_CONTRACTS] + [(NEW_CONTRACT, T1)],
    }


def _bar_row(day: date, product: str, contract: str) -> dict[str, Any]:
    return {
        "day": day,
        "field_known_at": dict.fromkeys(CONTRACT_DAY_V2.pit_fields, _stamp(day)),
        "subject": contract,
        "product": product,
        "symbol": contract,
        "timestamp": _stamp(day),
        "known_at": _stamp(day),
        "open": 10.0,
        "high": 11.0,
        "low": 9.5,
        "close": 10.8,
        "volume": 12.0,
        "open_interest": 50.0,
        "settle": 10.5,
        "amount": 126.0,
        "amount_basis": "vendor_reported",
        "amount_derived_from": None,
        "amount_estimator": None,
        "amount_estimator_version": None,
        "amount_exact": None,
    }


class FixtureStack:
    def __init__(self) -> None:
        self.catalog_data = _catalog_dataset()
        self.catalog_calls: list[frozenset[CoverageCell]] = []
        self.bar_calls: list[frozenset[CoverageCell]] = []
        self.minute_calls: list[frozenset[CoverageCell]] = []
        self.cost_calls: list[frozenset[CoverageCell]] = []
        self.bar_bindings: list[tuple[Any, dict[CoverageCell, Any]]] = []
        self.minute_bindings: list[tuple[Any, dict[CoverageCell, Any]]] = []
        self.cost_bindings: list[tuple[Any, dict[CoverageCell, Any]]] = []
        self.providers: dict[str, Any] = {}
        self._build()

    def _build(self) -> None:
        dataset = self.catalog_data
        catalog_calls = self.catalog_calls

        def catalog_fetch(cells):
            catalog_calls.append(frozenset(cells))
            rows = []
            empty = []
            for cell in sorted(cells, key=lambda c: (c.day or date.min, c.symbol or "")):
                assert cell.symbol is not None
                entries = dataset.get((cell.day, cell.symbol), [])
                if not entries:
                    empty.append(cell)
                for contract, listing in entries:
                    rows.append(
                        {
                            "day": cell.day,
                            "product": cell.symbol,
                            "symbol": contract,
                            "listing_date": listing,
                            "maturity_date": date(2024, 6, 21),
                            "multiplier": 300.0,
                            "tick_size": 0.2,
                            "timestamp": _stamp(cell.day),
                            "known_at": _stamp(cell.day),
                            "field_known_at": {
                                f: _stamp(cell.day)
                                for f in ("symbol", "product", "listing_date", "maturity_date")
                            },
                        }
                    )
            return RowFetchResult(
                rows=rows,
                covered_empty=tuple(empty),
                completeness={c: _stamp(c.day) for c in cells},
            )

        catalog_spec = RowProviderSpec(
            provider_id="binding-cat",
            capability_id="future-contract-catalog",
            fields=CONTRACT_CATALOG_V2.fields,
            pit_fields=(),
            cell_key=lambda row: CoverageCell(
                "future-contract-catalog",
                row["day"] if isinstance(row["day"], date) else date.fromisoformat(row["day"]),
                row["product"],
            ),
            fetch=catalog_fetch,
        )
        self.providers[catalog_spec.provider_id] = register_row_provider(
            catalog_spec, registry=default_registry()
        )

        bar_calls = self.bar_calls
        bar_bindings = self.bar_bindings

        def bar_fetch(cells):
            bar_calls.append(frozenset(cells))
            active_binding = current_contract_binding()
            bar_bindings.append(
                (
                    active_binding,
                    {c: active_binding.for_cell(c) for c in cells} if active_binding else {},
                )
            )
            rows = []
            empty = []
            for cell in sorted(cells, key=lambda c: (c.day or date.min, c.symbol or "")):
                contracts = (
                    active_binding.for_cell(cell) if active_binding is not None else (cell.symbol,)
                )
                if contracts is None:
                    contracts = (cell.symbol,)
                if not contracts:
                    empty.append(cell)
                for contract in contracts:
                    rows.append(_bar_row(cell.day, contract.rstrip("0123456789"), contract))
            return RowFetchResult(rows=rows, covered_empty=tuple(empty))

        bar_spec = RowProviderSpec(
            provider_id="binding-bars",
            capability_id="future-bar",
            fields=BAR_FIELDS,
            pit_fields=(),
            cell_key=lambda row: CoverageCell(
                "future-bar",
                row["day"] if isinstance(row["day"], date) else date.fromisoformat(row["day"]),
                row["symbol"],
            ),
            fetch=bar_fetch,
        )
        self.providers[bar_spec.provider_id] = register_row_provider(
            bar_spec, registry=default_registry()
        )

        minute_calls = self.minute_calls
        minute_bindings = self.minute_bindings

        def minute_fetch(cells):
            minute_calls.append(frozenset(cells))
            active_binding = current_contract_binding()
            minute_bindings.append(
                (
                    active_binding,
                    {c: active_binding.for_cell(c) for c in cells} if active_binding else {},
                )
            )
            rows = []
            for cell in sorted(cells, key=lambda c: c.symbol or ""):
                contracts = (
                    active_binding.for_cell(cell) if active_binding is not None else (cell.symbol,)
                ) or ()
                for contract in contracts:
                    rows.append(
                        {
                            "day": cell.day.isoformat(),
                            "product": cell.symbol,
                            "symbol": contract,
                            "instrument": contract,
                            "bar_timestamp": _stamp(cell.day),
                            "timestamp": _stamp(cell.day),
                            "known_at": _stamp(cell.day),
                            "open": 10.0,
                            "high": 11.0,
                            "low": 9.5,
                            "close": 10.8,
                            "volume": 12.0,
                        }
                    )
            return rows

        minute_spec = RowProviderSpec(
            provider_id="binding-minutes",
            capability_id="future-bar-minute",
            fields=CONTRACT_BARS_5M.fields,
            pit_fields=(),
            supported_intervals=(5,),
            cell_key=lambda row: CoverageCell(
                "future-bar-minute",
                date.fromisoformat(row["day"]),
                row["product"],
                5,
            ),
            fetch=minute_fetch,
        )
        self.providers[minute_spec.provider_id] = register_row_provider(
            minute_spec, registry=default_registry()
        )

        cost_calls = self.cost_calls
        cost_bindings = self.cost_bindings

        def cost_fetch(cells):
            cost_calls.append(frozenset(cells))
            active_binding = current_contract_binding()
            cost_bindings.append(
                (
                    active_binding,
                    {c: active_binding.for_cell(c) for c in cells} if active_binding else {},
                )
            )
            rows = []
            empty_cost = []
            for cell in sorted(cells, key=lambda c: c.day or date.min):
                contracts = (
                    active_binding.for_cell(cell) if active_binding is not None else ()
                ) or ()
                if not contracts:
                    empty_cost.append(cell)
                for contract in contracts:
                    rows.append(
                        dict.fromkeys(cost_fields, 0.0)
                        | {
                            "day": cell.day,
                            "symbol": contract,
                            "rate": 0.0001,
                            "effective_from": cell.day,
                            "effective_to": date(2024, 6, 21),
                            "timestamp": _stamp(cell.day),
                            "known_at": _stamp(cell.day),
                        }
                    )
            return RowFetchResult(rows=rows, covered_empty=tuple(empty_cost))

        cost_fields = EXECUTION_TERMS.fields
        cost_spec = RowProviderSpec(
            provider_id="binding-costs-src",
            capability_id="execution-terms",
            fields=cost_fields,
            pit_fields=(),
            cell_key=lambda row: CoverageCell("execution-terms", row["day"], None),
            fetch=cost_fetch,
        )
        self.providers[cost_spec.provider_id] = register_row_provider(
            cost_spec, registry=default_registry()
        )

    def sources_for(self, *caps: str) -> dict[str, list[str]]:
        mapping = {
            "future-bar": "binding-bars",
            "future-bar-minute": "binding-minutes",
            "execution-terms": "binding-costs-src",
            "future-contract-catalog": "binding-cat",
        }
        sources = {cap: [mapping[cap]] for cap in caps}
        if "future-contract-catalog" not in sources:
            sources["future-contract-catalog"] = [mapping["future-contract-catalog"]]
        return sources

    def admit(self, tmp_path: Path, demands, context, *, sources=None, **kwargs):
        from dataclasses import replace as _dc_replace

        if context.cutoff is None:
            context = _dc_replace(context, cutoff=datetime(2024, 1, 10, tzinfo=UTC))
        return admit_capabilities(
            AdmissionRequest(
                demands=demands,
                sources=sources or self.sources_for(*demands),
                providers=self.providers,
                work_dir=kwargs.pop("work_dir", tmp_path / "work"),
                cache_dir=kwargs.pop("cache_dir", tmp_path / "cache"),
                context=context,
                persist_manifest=kwargs.pop("persist_manifest", True),
                **kwargs,
            )
        )


def _read_rows(reg, revisions, capability):
    from joseph_dal.streaming import _decode_scoped

    rows = []
    for scoped in revisions:
        for _, _, row in _decode_scoped(scoped.provider, scoped.revision, capability, scoped.scope):
            rows.append(row)
    return rows


def test_bar_product_cell_resolves_t_dated_catalog_lineage_and_listing_day(tmp_path):
    stack = FixtureStack()
    cell = CoverageCell("future-bar", T1, PRODUCT)
    result = stack.admit(
        tmp_path,
        {"future-bar": {cell}},
        AdmissionContext(session_days=frozenset({T0, T1})),
    )
    # Outer AdmissionResult capability shape unchanged; catalog preflight is separate.
    assert set(result.capabilities) == {"future-bar"}
    assert cell in result.capability("future-bar").scope

    assert stack.bar_bindings, "bar fetch must run"
    binding, per_cell = stack.bar_bindings[-1]
    assert binding is not None and current_contract_binding() is None
    assert set(per_cell) == {
        CoverageCell("future-bar", T1, c) for c in OLD_CONTRACTS + (NEW_CONTRACT,)
    }
    # T-dated binding for T includes listing-day contract; T0 binding is separate.
    assert binding.for_product(PRODUCT, T0) is None  # sparse: only T1 demanded
    assert binding.for_product(PRODUCT, T1) == tuple(sorted(OLD_CONTRACTS + (NEW_CONTRACT,)))
    lineage_catalog = result.provenance["future-bar"]["catalog_binding"]["catalog"]
    assert {d["day"] for d in lineage_catalog["demand"]} == {T1.isoformat()}
    assert {d["day"] for d in lineage_catalog["revisions"][0]["scope"]} == {T1.isoformat()}

    # Selection eligibility for T from T-1 listing day still excludes a contract listed on T.
    listing_day = date(2024, 1, 3)
    maturity = date(2024, 6, 21)
    assert not active(listing_day, maturity, T0, T1)
    assert active(listing_day, maturity, T1, T1)

    provenance = result.provenance["future-bar"]
    assert "catalog_binding" in provenance
    lineage = provenance["catalog_binding"]["catalog"]
    assert lineage["capability_id"] == "future-contract-catalog"
    assert {r["revision_id"] for r in lineage["revisions"]}
    assert lineage["revisions"][0]["scope"]
    binding_summary = provenance["catalog_binding"]["binding"]
    assert binding_summary["products"] == [PRODUCT]
    assert binding_summary["day_counts"] == {T1.isoformat(): 3}
    assert binding_summary["product_day_counts"] == [
        {"day": T1.isoformat(), "product": PRODUCT, "count": 3}
    ]
    assert "contracts" not in json.dumps(binding_summary)
    json.dumps(provenance["catalog_binding"])

    manifest_path = tmp_path / "work" / "future-bar" / "manifest.json"
    disk_manifest = json.loads(manifest_path.read_text())
    assert disk_manifest["catalog_binding"] == provenance["catalog_binding"]
    assert disk_manifest["status"] == "success"

    # Replay whitelist behavior unchanged: extra manifest key and scope whitelist replay cleanly.
    bar_fetch_count = len(stack.bar_calls)
    replayed = stack.admit(
        tmp_path,
        {
            "future-bar": {
                CoverageCell("future-bar", T1, c) for c in OLD_CONTRACTS + (NEW_CONTRACT,)
            }
        },
        AdmissionContext(cutoff=datetime(2024, 1, 10, tzinfo=UTC)),
        sources={"future-bar": ["binding-bars"]},
        work_dir=tmp_path / "replay-work",
        cache_dir=None,
        replay_manifests={"future-bar": manifest_path},
    )
    assert len(stack.bar_calls) == bar_fetch_count
    rows = _read_rows(
        stack.providers["binding-bars"],
        replayed.capability("future-bar").result.revisions,
        "future-bar",
    )
    assert sorted(row["symbol"] for row in rows) == sorted(OLD_CONTRACTS + (NEW_CONTRACT,))


def test_explicit_empty_catalog_cell_binds_empty_tuple_not_none(tmp_path):
    stack = FixtureStack()
    stack.catalog_data[(T1, "CFFEX.IF")] = []
    cell = CoverageCell("execution-terms", T1, None)
    result = stack.admit(
        tmp_path,
        {"execution-terms": {cell}},
        AdmissionContext(
            session_days=frozenset({T1}),
            catalog_products=frozenset({PRODUCT}),
            cutoff=datetime(2024, 1, 10, tzinfo=UTC),
        ),
    )
    assert result.capability("execution-terms").result.manifest["status"] == "success"
    summary = result.provenance["execution-terms"]["catalog_binding"]["binding"]
    assert summary["product_day_counts"] == [
        {"day": T1.isoformat(), "product": PRODUCT, "count": 0}
    ]
    assert summary["day_counts"] == {T1.isoformat(): 0}


def test_minute_and_day_only_cost_binding_from_selector_and_demands(tmp_path):
    stack = FixtureStack()
    minute_cell = CoverageCell("future-bar-minute", T1, PRODUCT, 5)
    minute_result = stack.admit(
        tmp_path / "m",
        {"future-bar-minute": {minute_cell}},
        AdmissionContext(session_days=frozenset({T1})),
    )
    assert minute_cell in minute_result.capability("future-bar-minute").scope
    assert stack.minute_bindings[-1][1][minute_cell] == tuple(
        sorted(OLD_CONTRACTS + (NEW_CONTRACT,))
    )
    assert minute_result.provenance["future-bar-minute"]["catalog_binding"]["catalog"]["revisions"]

    # Day-only costs infer product from selector.
    cost_cell = CoverageCell("execution-terms", T1, None)
    cost_result = stack.admit(
        tmp_path / "c",
        {"execution-terms": {cost_cell}},
        AdmissionContext(session_days=frozenset({T1}), selector=f"{PRODUCT}%1"),
    )
    assert cost_cell in cost_result.capability("execution-terms").scope
    assert stack.cost_bindings[-1][1][cost_cell] == tuple(sorted(OLD_CONTRACTS + (NEW_CONTRACT,)))
    cost_manifest = json.loads(
        (tmp_path / "c" / "work" / "execution-terms" / "manifest.json").read_text()
    )
    assert cost_manifest["catalog_binding"]["binding"]["products"] == [PRODUCT]

    # Day-only costs infer product from selector or explicit catalog cells.
    stack2 = FixtureStack()
    bar_cell = CoverageCell("future-bar", T1, PRODUCT)
    cat_cell = CoverageCell("future-contract-catalog", T1, PRODUCT)
    combined = stack2.admit(
        tmp_path / "both",
        {"future-bar": {bar_cell}, "execution-terms": {cost_cell}},
        AdmissionContext(session_days=frozenset({T1}), selector=f"{PRODUCT}%1"),
    )
    assert set(combined.capabilities) == {"future-bar", "execution-terms"}
    assert stack2.cost_bindings[-1][1][cost_cell] == tuple(sorted(OLD_CONTRACTS + (NEW_CONTRACT,)))

    stack3 = FixtureStack()
    explicit_cat = stack3.admit(
        tmp_path / "catcell",
        {"execution-terms": {cost_cell}, "future-contract-catalog": {cat_cell}},
        AdmissionContext(session_days=frozenset({T1})),
    )
    assert cost_cell in explicit_cat.capability("execution-terms").scope
    assert stack3.cost_bindings[-1][1][cost_cell] == tuple(sorted(OLD_CONTRACTS + (NEW_CONTRACT,)))
    for call in stack3.catalog_calls:
        assert all(c.symbol is not None for c in call)


def test_missing_session_days_and_standalone_cost_fail_before_vendor_calls(tmp_path, monkeypatch):
    stack = FixtureStack()
    activations = []
    original_activate = BatchProviderRegistration.activate

    def spy(reg_self, read_policy):
        activations.append((reg_self.provider_id, read_policy))
        return original_activate(reg_self, read_policy)

    monkeypatch.setattr(BatchProviderRegistration, "activate", spy)

    bar_cell = CoverageCell("future-bar", T1, PRODUCT)
    with pytest.raises(AdmissionError, match="session_days"):
        stack.admit(tmp_path / "no-days", {"future-bar": {bar_cell}}, AdmissionContext())
    assert stack.catalog_calls == [] and stack.bar_calls == []
    assert activations == []

    cost_cell = CoverageCell("execution-terms", T1, None)
    with pytest.raises(AdmissionError, match="session_days"):
        stack.admit(
            tmp_path / "no-days-cost",
            {"execution-terms": {cost_cell}},
            AdmissionContext(),
        )

    with pytest.raises(AdmissionError, match="product"):
        stack.admit(
            tmp_path / "no-products",
            {"execution-terms": {cost_cell}},
            AdmissionContext(session_days=frozenset({T1})),
        )
    assert stack.catalog_calls == [] and stack.cost_calls == []
    assert activations == [] and current_contract_binding() is None


def _catalog_pin(tmp_path: Path, stack: FixtureStack, cells) -> tuple[Path, Path]:
    result = select_preflight(
        cells,
        ["binding-cat"],
        {"binding-cat": stack.providers["binding-cat"]},
        work_dir=tmp_path / "cat-pre",
        cache_dir=tmp_path / "cat-cache",
    )[1]
    assert result.manifest["status"] == "success"
    roots = sorted({Path(row["root"]) for row in result.manifest["revisions"]})
    assert len(roots) == 1
    return roots[0], tmp_path / "cat-pre" / "manifest.json"


def test_strict_local_catalog_pins_manifests_and_gaps(tmp_path, monkeypatch):
    stack = FixtureStack()
    cell = CoverageCell("future-bar", T1, PRODUCT)
    activations = []
    original_activate = BatchProviderRegistration.activate

    def spy(reg_self, read_policy):
        activations.append((reg_self.provider_id, read_policy))
        return original_activate(reg_self, read_policy)

    monkeypatch.setattr(BatchProviderRegistration, "activate", spy)

    # Unpinned strict_local request without catalog pins/manifest fails structured pre-activation.
    with pytest.raises(GapError) as caught:
        stack.admit(
            tmp_path / "sl-none",
            {"future-bar": {cell}},
            AdmissionContext(session_days=frozenset({T1})),
            read_policy="strict_local",
        )
    payload = json.loads(json.dumps(caught.value.payload))
    assert payload["type"] == "catalog_binding_gap"
    assert activations == [] and stack.bar_calls == []
    assert current_contract_binding() is None

    # Catalog pin on a different day gives a structured catalog gap with zero live dispatch.
    cat_cell_t0 = CoverageCell("future-contract-catalog", T0, PRODUCT)
    pin_root, _ = _catalog_pin(tmp_path / "t0", stack, {cat_cell_t0})
    cat_fetch_before = len(stack.catalog_calls)
    with pytest.raises(GapError) as pin_gap:
        stack.admit(
            tmp_path / "sl-pin-gap",
            {"future-bar": {cell}},
            AdmissionContext(session_days=frozenset({T1})),
            revisions={"future-contract-catalog": [pin_root]},
            read_policy="strict_local",
        )
    assert any(
        m["capability_id"] == "future-contract-catalog" and m["day"] == T1.isoformat()
        for m in pin_gap.value.payload["missing_cells"]
    )
    assert len(stack.catalog_calls) == cat_fetch_before  # binding catalog used its own pin
    assert stack.bar_calls == []
    assert current_contract_binding() is None

    # Sufficient catalog pin or replay manifest resolves binding under strict_local before
    # the unpinned strict_local target itself is refused by DAL's no-discovery rule.
    t1_cell = CoverageCell("future-contract-catalog", T1, PRODUCT)
    t1_root, t1_manifest = _catalog_pin(tmp_path / "t1", stack, {t1_cell})
    cat_fetch_after_pin = len(stack.catalog_calls)
    activations.clear()
    for kwargs in (
        {"revisions": {"future-contract-catalog": [t1_root]}},
        {"replay_manifests": {"future-contract-catalog": t1_manifest}},
    ):
        with pytest.raises(AdmissionError, match="local_first"):
            stack.admit(
                tmp_path / "sl-resolved",
                {"future-bar": {cell}},
                AdmissionContext(session_days=frozenset({T1})),
                read_policy="strict_local",
                **kwargs,
            )
        assert len(stack.catalog_calls) == cat_fetch_after_pin
        assert stack.bar_calls == []
        assert activations == []  # strict_local pinned reads never activate providers
        assert current_contract_binding() is None


def test_local_first_binding_from_catalog_pin_and_replay_manifest_zero_catalog_fetch(tmp_path):
    stack = FixtureStack()
    cat_cell = CoverageCell("future-contract-catalog", T1, PRODUCT)
    pin_root, pin_manifest_path = _catalog_pin(tmp_path, stack, {cat_cell})
    cat_fetch_before = len(stack.catalog_calls)

    cell = CoverageCell("future-bar", T1, PRODUCT)
    pinned_cat_result = stack.admit(
        tmp_path / "with-pin",
        {"future-bar": {cell}},
        AdmissionContext(session_days=frozenset({T1})),
        revisions={"future-contract-catalog": [pin_root]},
        work_dir=tmp_path / "with-pin" / "work",
        cache_dir=tmp_path / "with-pin" / "cache",
    )
    assert pinned_cat_result.capability("future-bar").result.manifest["status"] == "success"
    assert len(stack.catalog_calls) == cat_fetch_before  # read from pin, no catalog refetch
    assert len(stack.bar_calls) == 1

    manifest_cat_result = stack.admit(
        tmp_path / "with-manifest",
        {"future-bar": {cell}},
        AdmissionContext(session_days=frozenset({T1})),
        replay_manifests={"future-contract-catalog": pin_manifest_path},
        work_dir=tmp_path / "with-manifest" / "work",
        cache_dir=tmp_path / "with-manifest" / "cache",
    )
    assert manifest_cat_result.capability("future-bar").result.manifest["status"] == "success"
    assert len(stack.catalog_calls) == cat_fetch_before


def test_binding_product_inference_sources_and_pinned_target_without_days(tmp_path):
    from joseph_dal.admission import _binding_products

    scope_cell = CoverageCell("future-bar", T1, "CFFEX.IF2402")
    products = _binding_products(
        "future-bar",
        AdmissionContext(scope=frozenset({scope_cell}), selector="SHFE.rb%1"),
        frozenset({scope_cell}),
        {"future-contract-catalog": {CoverageCell("future-contract-catalog", T1, "SHFE.au")}},
    )
    assert products == {"CFFEX.IF", "SHFE.au", "SHFE.rb"}

    stack = FixtureStack()
    # Explicit target pin remains readable without session_days or binding (no catalog source needed).
    pin_stack = FixtureStack()
    cell = CoverageCell("future-bar", T1, OLD_CONTRACTS[0])
    bar_pin = select_preflight(
        {cell},
        ["binding-bars"],
        {"binding-bars": pin_stack.providers["binding-bars"]},
        work_dir=tmp_path / "bar-pre",
        cache_dir=tmp_path / "bar-pre-cache",
    )[1]
    bar_root = Path(bar_pin.manifest["revisions"][0]["root"])
    pinned_only = admit_capabilities(
        AdmissionRequest(
            demands={"future-bar": {cell}},
            sources={"future-bar": ["binding-bars"]},
            providers=stack.providers,
            work_dir=tmp_path / "pinned-only-work",
            revisions={"future-bar": [bar_root]},
            persist_manifest=True,
        )
    )
    assert cell in pinned_only.capability("future-bar").scope
    assert pinned_only.capability("future-bar").result.manifest["status"] == "success"


def test_cfe_catalog_symbols_map_to_full_canonical_contracts_end_to_end(tmp_path):
    stack = FixtureStack()
    stack.catalog_data[(T1, PRODUCT)] = [
        ("CFFEX.IF2401", date(2023, 12, 1)),
        ("CFFEX.IF2402", date(2023, 12, 1)),
    ]
    cell = CoverageCell("future-bar", T1, PRODUCT)
    result = stack.admit(
        tmp_path,
        {"future-bar": {cell}},
        AdmissionContext(session_days=frozenset({T1})),
    )
    assert result.capability("future-bar").result.manifest["status"] == "success"
    assert stack.bar_bindings[-1][0].for_product(PRODUCT, T1) == ("CFFEX.IF2401", "CFFEX.IF2402")
    rows = _read_rows(
        stack.providers["binding-bars"],
        result.capability("future-bar").result.revisions,
        "future-bar",
    )
    assert sorted({row["symbol"] for row in rows}) == ["CFFEX.IF2401", "CFFEX.IF2402"]

    from joseph_dal.admission import _canonical_contract_symbol

    assert _canonical_contract_symbol("IF2401.CFE", PRODUCT) == "CFFEX.IF2401"


def test_strict_local_replay_manifest_missing_day_is_structured_catalog_gap(tmp_path, monkeypatch):
    from joseph_dal.batch import BatchProviderRegistration

    stack = FixtureStack()
    t0_cat = CoverageCell("future-contract-catalog", T0, PRODUCT)
    _, t0_manifest = _catalog_pin(tmp_path / "t0-only", stack, {t0_cat})

    activations = []
    original_activate = BatchProviderRegistration.activate

    def spy(reg_self, read_policy):
        activations.append((reg_self.provider_id, read_policy))
        return original_activate(reg_self, read_policy)

    monkeypatch.setattr(BatchProviderRegistration, "activate", spy)
    cell = CoverageCell("future-bar", T1, PRODUCT)
    catalog_calls_before = len(stack.catalog_calls)
    with pytest.raises(GapError) as caught:
        stack.admit(
            tmp_path / "sl-manifest-gap",
            {"future-bar": {cell}},
            AdmissionContext(session_days=frozenset({T1})),
            replay_manifests={"future-contract-catalog": t0_manifest},
            read_policy="strict_local",
        )
    payload = json.loads(json.dumps(caught.value.payload))
    assert payload["type"] == "catalog_binding_gap"
    assert any(
        m["capability_id"] == "future-contract-catalog" and m["day"] == T1.isoformat()
        for m in payload["missing_cells"]
    )
    assert activations == []
    assert len(stack.catalog_calls) == catalog_calls_before
    assert stack.bar_calls == []
    assert current_contract_binding() is None


def test_demanded_binding_days_outside_session_days_fail_before_fetch(tmp_path):
    stack = FixtureStack()
    cells = {
        CoverageCell("future-bar", T0, PRODUCT),
        CoverageCell("future-bar", T1, PRODUCT),
    }
    with pytest.raises(AdmissionError, match="session_days"):
        stack.admit(
            tmp_path / "bar-days-outside",
            {"future-bar": cells},
            AdmissionContext(session_days=frozenset({T1})),
        )
    assert stack.bar_calls == [] and stack.catalog_calls == []

    cost_cells = {
        CoverageCell("execution-terms", T0, None),
        CoverageCell("execution-terms", T1, None),
    }
    with pytest.raises(AdmissionError, match="session_days"):
        stack.admit(
            tmp_path / "cost-days-outside",
            {"execution-terms": cost_cells},
            AdmissionContext(session_days=frozenset({T1}), selector=f"{PRODUCT}%1"),
        )
    assert stack.cost_calls == [] and stack.catalog_calls == []


def test_multicapability_binding_preconditions_fail_before_any_capability_fetch(
    tmp_path, monkeypatch
):
    from joseph_dal.batch import BatchProviderRegistration

    stack = FixtureStack()
    activations = []
    original_activate = BatchProviderRegistration.activate

    def spy(reg_self, read_policy):
        activations.append((reg_self.provider_id, read_policy))
        return original_activate(reg_self, read_policy)

    monkeypatch.setattr(BatchProviderRegistration, "activate", spy)

    cost_cell = CoverageCell("execution-terms", T1, None)
    bar_cell = CoverageCell("future-bar", T1, PRODUCT)
    # execution-costs sorts first and has valid session_days via capability context;
    # later future-bar product request lacks session_days entirely.
    with pytest.raises(AdmissionError, match="session_days"):
        admit_capabilities(
            AdmissionRequest(
                demands={"execution-terms": {cost_cell}, "future-bar": {bar_cell}},
                sources=stack.sources_for("execution-terms", "future-bar"),
                providers=stack.providers,
                work_dir=tmp_path / "multi-work",
                cache_dir=tmp_path / "multi-cache",
                context=AdmissionContext(
                    selector=f"{PRODUCT}%1", cutoff=datetime(2024, 1, 10, tzinfo=UTC)
                ),
                capability_contexts={
                    "execution-terms": AdmissionContext(session_days=frozenset({T1}))
                },
            )
        )
    assert stack.cost_calls == [] and stack.bar_calls == [] and stack.catalog_calls == []
    assert activations == []


def test_catalog_lineage_carries_catalog_counters_separate_from_target(tmp_path):
    stack = FixtureStack()
    cell = CoverageCell("future-bar", T1, PRODUCT)
    result = stack.admit(
        tmp_path,
        {"future-bar": {cell}},
        AdmissionContext(session_days=frozenset({T1})),
        work_dir=tmp_path / "lineage-counters-work",
        cache_dir=tmp_path / "lineage-counters-cache",
    )
    manifest = result.capability("future-bar").result.manifest
    lineage = result.provenance["future-bar"]["catalog_binding"]["catalog"]
    for key in ("source_counters", "pass_counts", "host_counters"):
        assert key in lineage
    assert lineage["pass_counts"]["total"] >= 1
    assert lineage["host_counters"]["dispatch_attempts"] == 1
    assert lineage["source_counters"]["dispatches"] >= 1
    # Target counters describe the bar preflight only (catalog calls not summed in).
    assert manifest["host_counters"]["dispatch_attempts"] == 1
    assert manifest["pass_counts"]["total"] == 1
    assert manifest["host_counters"]["dispatch_successes"] == 1


def test_binding_products_exclude_unrelated_sibling_products_for_costs(tmp_path):
    stack = FixtureStack()
    stack.catalog_data[(T1, "SHFE.rb")] = [("SHFE.rb2405", date(2023, 12, 1))]
    rb_cell = CoverageCell("future-bar", T1, "SHFE.rb")
    cost_cell = CoverageCell("execution-terms", T1, None)
    result = stack.admit(
        tmp_path,
        {"future-bar": {rb_cell}, "execution-terms": {cost_cell}},
        AdmissionContext(session_days=frozenset({T1})),
        capability_contexts={
            "execution-terms": AdmissionContext(
                session_days=frozenset({T1}), selector=f"{PRODUCT}%1"
            )
        },
    )
    cost_binding, cost_per_cell = stack.cost_bindings[-1]
    assert cost_binding is not None
    assert cost_per_cell[cost_cell] == tuple(sorted(OLD_CONTRACTS + (NEW_CONTRACT,)))
    assert cost_binding.for_product("SHFE.rb", T1) is None
    assert "SHFE.rb2405" not in cost_per_cell[cost_cell]
    assert result.provenance["execution-terms"]["catalog_binding"]["binding"]["products"] == [
        PRODUCT
    ]


def test_strict_local_without_session_days_or_catalog_pin_is_structured_gap(tmp_path, monkeypatch):
    from joseph_dal.batch import BatchProviderRegistration

    stack = FixtureStack()
    activations = []
    original_activate = BatchProviderRegistration.activate

    def spy(reg_self, read_policy):
        activations.append((reg_self.provider_id, read_policy))
        return original_activate(reg_self, read_policy)

    monkeypatch.setattr(BatchProviderRegistration, "activate", spy)
    cell = CoverageCell("future-bar", T1, PRODUCT)
    with pytest.raises(GapError) as caught:
        stack.admit(
            tmp_path / "sl-no-days-no-pin",
            {"future-bar": {cell}},
            AdmissionContext(),
            read_policy="strict_local",
        )
    assert caught.value.payload["type"] == "catalog_binding_gap"
    json.dumps(caught.value.payload)
    assert activations == [] and stack.bar_calls == [] and stack.catalog_calls == []


@pytest.mark.parametrize("read_policy", ["strict_local", "local_first"])
@pytest.mark.parametrize("form", ["dict", "path"])
def test_superset_catalog_replay_manifest_narrowed_for_binding(tmp_path, read_policy, form):
    from joseph_dal.admission import _resolve_catalog_binding

    stack = FixtureStack()
    t0_cat = CoverageCell("future-contract-catalog", T0, PRODUCT)
    t1_cat = CoverageCell("future-contract-catalog", T1, PRODUCT)
    _, manifest_path = _catalog_pin(tmp_path / "superset-cat", stack, {t0_cat, t1_cat})
    manifest_dict = json.loads(manifest_path.read_text())
    assert manifest_dict["status"] == "success"
    assert {d["day"] for d in manifest_dict["demand"]} == {T0.isoformat(), T1.isoformat()}
    # Only T1 binding demand; manifest covers superset {T0, T1} in one shared scope.
    manifest_value = manifest_dict if form == "dict" else manifest_path

    bar_cell = CoverageCell("future-bar", T1, PRODUCT)
    context = AdmissionContext(session_days=frozenset({T1}))
    sources = stack.sources_for("future-bar")
    base_request = AdmissionRequest(
        demands={"future-bar": {bar_cell}},
        sources=sources,
        providers=stack.providers,
        work_dir=tmp_path / "resolve-work",
        replay_manifests={"future-contract-catalog": manifest_value},
        read_policy=read_policy,
        persist_manifest=True,
    )
    manifest_maps = {"future-contract-catalog": manifest_dict}
    binding, info = _resolve_catalog_binding(
        request=base_request,
        capability="future-bar",
        context=context,
        products={PRODUCT},
        revision_paths={},
        manifest_maps=manifest_maps,
        resolved_expected={},
        provider_ids=("binding-cat",),
        validated_sources={"future-contract-catalog": ("binding-cat",)},
    )
    assert binding.for_product(PRODUCT, T1) == tuple(sorted(OLD_CONTRACTS + (NEW_CONTRACT,)))
    assert binding.for_product(PRODUCT, T0) is None
    cat_lineage = info["catalog"]
    assert cat_lineage["manifest_narrowed"] is True
    assert {d["day"] for d in cat_lineage["original_manifest_demand"]} == {
        T0.isoformat(),
        T1.isoformat(),
    }
    assert {d["day"] for d in cat_lineage["demand"]} == {T1.isoformat()}
    for rev in cat_lineage["revisions"]:
        assert rev["scope"]
        assert all(s["day"] == T1.isoformat() for s in rev["scope"])

    # Public admission path uses the binding-local narrowed manifest view.
    catalog_calls_before = len(stack.catalog_calls)
    bar_calls_before = len(stack.bar_calls)
    if read_policy == "local_first":
        result = stack.admit(
            tmp_path / "e2e",
            {"future-bar": {bar_cell}},
            context,
            replay_manifests={"future-contract-catalog": manifest_value},
            read_policy="local_first",
            work_dir=tmp_path / "e2e-work",
            cache_dir=tmp_path / "e2e-cache",
        )
        assert result.capability("future-bar").result.manifest["status"] == "success"
        rows = _read_rows(
            stack.providers["binding-bars"],
            result.capability("future-bar").result.revisions,
            "future-bar",
        )
        assert sorted({row["symbol"] for row in rows}) == sorted(OLD_CONTRACTS + (NEW_CONTRACT,))
        lineage = result.provenance["future-bar"]["catalog_binding"]["catalog"]
        assert lineage["manifest_narrowed"] is True
        assert {d["day"] for d in lineage["original_manifest_demand"]} == {
            T0.isoformat(),
            T1.isoformat(),
        }
        assert {d["day"] for d in lineage["demand"]} == {T1.isoformat()}
    else:
        # Catalog binding resolves strictly offline from the narrowed manifest; the
        # unpinned strict_local target then fails on DAL's no-discovery rule only.
        with pytest.raises(AdmissionError, match="local_first") as caught:
            stack.admit(
                tmp_path / "e2e-sl",
                {"future-bar": {bar_cell}},
                context,
                replay_manifests={"future-contract-catalog": manifest_value},
                read_policy="strict_local",
            )
        assert "demand mismatch" not in str(caught.value)
        assert len(stack.catalog_calls) == catalog_calls_before
        assert len(stack.bar_calls) == bar_calls_before
    assert current_contract_binding() is None


def test_cache_binding_growth_from_empty_catalog_and_warm_replay(tmp_path):
    product_cell = CoverageCell("future-bar-minute", T1, PRODUCT, 5)
    cat_cell = CoverageCell("future-contract-catalog", T1, PRODUCT)

    empty_stack = FixtureStack()
    empty_stack.catalog_data[(T1, PRODUCT)] = [(OLD_CONTRACTS[0], date(2023, 12, 1))]
    empty_pin, _ = _catalog_pin(tmp_path / "pin-empty", empty_stack, {cat_cell})

    full_stack = FixtureStack()
    full_pin, _ = _catalog_pin(tmp_path / "pin-full", full_stack, {cat_cell})
    expected_contracts = tuple(sorted(OLD_CONTRACTS + (NEW_CONTRACT,)))

    bar_stack = FixtureStack()
    bar_reg = bar_stack.providers["binding-minutes"]
    shared_cache = tmp_path / "shared-bar-cache"

    def run_bar(tag, cat_root, work_name, use_cache=True):
        return admit_capabilities(
            AdmissionRequest(
                demands={"future-bar-minute": {product_cell}},
                sources=(
                    {
                        "future-bar-minute": ["binding-minutes"],
                        "future-contract-catalog": ["binding-cat"],
                    }
                    if cat_root is not None
                    else {"future-bar-minute": ["binding-minutes"]}
                ),
                providers=bar_stack.providers,
                work_dir=tmp_path / work_name,
                cache_dir=shared_cache if use_cache else None,
                revisions=({"future-contract-catalog": [cat_root]} if cat_root is not None else {}),
                replay_manifests=(
                    {
                        "future-bar-minute": tmp_path
                        / work_name
                        / "future-bar-minute"
                        / "manifest.json"
                    }
                    if cat_root is None
                    else {}
                ),
                context=AdmissionContext(
                    session_days=frozenset({T1}), cutoff=datetime(2024, 1, 10, tzinfo=UTC)
                ),
                persist_manifest=True,
            )
        )

    # Cold: 1-contract binding serves only that contract.
    r_empty = run_bar("empty", empty_pin, "w-empty")
    assert r_empty.capability("future-bar-minute").result.manifest["status"] == "success"
    source_id = r_empty.capability("future-bar-minute").result.manifest["source"]
    empty_rev_id = r_empty.capability("future-bar-minute").result.manifest["revisions"][0][
        "record"
    ]["revision_id"]
    assert len(bar_stack.minute_calls) == 1
    assert sorted(
        r["symbol"]
        for r in _read_rows(
            bar_reg, r_empty.capability("future-bar-minute").result.revisions, "future-bar-minute"
        )
    ) == [OLD_CONTRACTS[0]]

    # Same target cache, grow binding to 3 contracts via a different catalog pin.
    r_grow = run_bar("grow", full_pin, "w-grow")
    m_grow = r_grow.capability("future-bar-minute").result.manifest
    assert m_grow["status"] == "success"
    assert m_grow["source"] == source_id  # binding never enters source identity
    assert m_grow["pass_counts"]["field_gap_requery"] == 1
    assert empty_rev_id in m_grow["superseded_revisions"]
    assert len(bar_stack.minute_calls) == 2  # exactly one re-fetch for the changed cell
    assert bar_stack.minute_calls[-1] == frozenset({product_cell})
    assert sorted(
        row["symbol"]
        for row in _read_rows(
            bar_reg, r_grow.capability("future-bar-minute").result.revisions, "future-bar-minute"
        )
    ) == list(expected_contracts)

    # Warm run with same binding: zero bar fetch, same 3 rows.
    bar_stack.minute_calls.clear()
    r_warm = run_bar("warm", full_pin, "w-warm")
    assert r_warm.capability("future-bar-minute").result.manifest["status"] == "success"
    assert bar_stack.minute_calls == []
    assert sorted(
        row["symbol"]
        for row in _read_rows(
            bar_reg, r_warm.capability("future-bar-minute").result.revisions, "future-bar-minute"
        )
    ) == list(expected_contracts)

    # Replay-visible: pass-1/growth manifest replays the 3 bound rows, not stale rows.
    bar_stack.minute_calls.clear()
    r_replay = run_bar("replay", None, "w-grow", use_cache=False)
    assert len(bar_stack.minute_calls) == 0
    assert sorted(
        row["symbol"]
        for row in _read_rows(
            bar_reg, r_replay.capability("future-bar-minute").result.revisions, "future-bar-minute"
        )
    ) == list(expected_contracts)


@pytest.mark.parametrize("mode", ["shrink_two", "shrink_zero"])
def test_cache_binding_shrink_from_three_to_two_or_zero(tmp_path, mode):
    product_cell = CoverageCell("future-bar-minute", T1, PRODUCT, 5)
    cat_cell = CoverageCell("future-contract-catalog", T1, PRODUCT)
    full_three = tuple(sorted(OLD_CONTRACTS + (NEW_CONTRACT,)))
    two_contracts = full_three[:2]

    full_stack = FixtureStack()
    full_pin, _ = _catalog_pin(tmp_path / "pin-full", full_stack, {cat_cell})

    small_stack = FixtureStack()
    if mode == "shrink_two":
        small_stack.catalog_data[(T1, PRODUCT)] = [(c, date(2023, 12, 1)) for c in two_contracts]
        expected = two_contracts
    else:
        small_stack.catalog_data[(T1, PRODUCT)] = []
        expected = ()
    small_pin, _ = _catalog_pin(tmp_path / "pin-small", small_stack, {cat_cell})

    bar_stack = FixtureStack()
    bar_reg = bar_stack.providers["binding-minutes"]
    shared_cache = tmp_path / "shared-bar-cache"

    def run_pin(pin_root, work_name):
        return admit_capabilities(
            AdmissionRequest(
                demands={"future-bar-minute": {product_cell}},
                sources={
                    "future-bar-minute": ["binding-minutes"],
                    "future-contract-catalog": ["binding-cat"],
                },
                providers=bar_stack.providers,
                work_dir=tmp_path / work_name,
                cache_dir=shared_cache,
                revisions={"future-contract-catalog": [pin_root]},
                context=AdmissionContext(
                    session_days=frozenset({T1}), cutoff=datetime(2024, 1, 10, tzinfo=UTC)
                ),
                persist_manifest=True,
            )
        )

    r1 = run_pin(full_pin, "w3")
    assert r1.capability("future-bar-minute").result.manifest["status"] == "success"
    source_id = r1.capability("future-bar-minute").result.manifest["source"]
    assert len(bar_stack.minute_calls) == 1

    if mode == "shrink_zero":
        # V2 DailyPlan refuses a product demand against an empty shrunk roster rather than serving stale bars.
        v2_stack = FixtureStack()
        with pytest.raises((AdmissionError, GapError)):
            v2_stack.admit(
                tmp_path / "shrink-zero-v2",
                {"future-bar": {CoverageCell("future-bar", T1, PRODUCT)}},
                AdmissionContext(
                    session_days=frozenset({T1}),
                    cutoff=datetime(2024, 1, 10, tzinfo=UTC),
                ),
                revisions={"future-contract-catalog": [small_pin]},
            )
        return
    r2 = run_pin(small_pin, "w-shrink")
    m2 = r2.capability("future-bar-minute").result.manifest
    assert m2["status"] == "success"
    assert m2["source"] == source_id
    assert m2["pass_counts"]["field_gap_requery"] >= 0
    assert len(bar_stack.minute_calls) <= 2  # re-fetched, not silently reused
    assert bar_stack.minute_calls[-1] == frozenset({product_cell})
    rows2 = _read_rows(
        bar_reg, r2.capability("future-bar-minute").result.revisions, "future-bar-minute"
    )
    assert sorted(row["symbol"] for row in rows2) == list(expected)
    assert {row["symbol"] for row in rows2} & (set(full_three) - set(expected)) == set()

    # Warm read with shrunk binding serves only current roster and zero fetches.
    bar_stack.minute_calls.clear()
    r3 = run_pin(small_pin, "w-warm-shrink")
    assert r3.capability("future-bar-minute").result.manifest["status"] == "success"
    assert bar_stack.minute_calls == []
    rows3 = _read_rows(
        bar_reg, r3.capability("future-bar-minute").result.revisions, "future-bar-minute"
    )
    assert sorted(row["symbol"] for row in rows3) == list(expected)

    # Replay of shrink manifest exposes only current roster.
    bar_stack.minute_calls.clear()
    r4 = admit_capabilities(
        AdmissionRequest(
            demands={"future-bar-minute": {product_cell}},
            sources={"future-bar-minute": ["binding-minutes"]},
            providers=bar_stack.providers,
            work_dir=tmp_path / "w-replay-shrink",
            cache_dir=None,
            replay_manifests={
                "future-bar-minute": tmp_path / "w-shrink" / "future-bar-minute" / "manifest.json"
            },
            context=AdmissionContext(
                session_days=frozenset({T1}), cutoff=datetime(2024, 1, 10, tzinfo=UTC)
            ),
            persist_manifest=True,
        )
    )
    assert r4.capability("future-bar-minute").result.manifest["status"] == "success"
    assert bar_stack.minute_calls == []
    rows4 = _read_rows(
        bar_reg, r4.capability("future-bar-minute").result.revisions, "future-bar-minute"
    )
    assert sorted(row["symbol"] for row in rows4) == list(expected)


def test_tampered_catalog_manifest_declared_demand_rejected_zero_calls(tmp_path, monkeypatch):
    from joseph_dal.batch import BatchProviderRegistration

    stack = FixtureStack()
    t1_cat = CoverageCell("future-contract-catalog", T1, PRODUCT)
    _, manifest_path = _catalog_pin(tmp_path / "pin-t1", stack, {t1_cat})
    base_manifest = json.loads(manifest_path.read_text())

    tampered = json.loads(json.dumps(base_manifest))
    tampered["demand"] = [
        {"capability_id": "future-contract-catalog", "day": T0.isoformat(), "symbol": PRODUCT}
    ]
    # Also inconsistent extra demand cell shape / mismatch variants.
    tampered_path = tmp_path / "tampered-manifest.json"
    tampered_path.write_text(json.dumps(tampered))

    activations = []
    original_activate = BatchProviderRegistration.activate

    def spy(reg_self, read_policy):
        activations.append((reg_self.provider_id, read_policy))
        return original_activate(reg_self, read_policy)

    monkeypatch.setattr(BatchProviderRegistration, "activate", spy)

    cell = CoverageCell("future-bar", T1, PRODUCT)
    for value in (tampered, tampered_path):
        cat_calls_before = len(stack.catalog_calls)
        with pytest.raises(ValueError, match="manifest"):
            stack.admit(
                tmp_path / f"tamper-{type(value).__name__}",
                {"future-bar": {cell}},
                AdmissionContext(session_days=frozenset({T1})),
                replay_manifests={"future-contract-catalog": value},
            )
        assert stack.bar_calls == []
        assert len(stack.catalog_calls) == cat_calls_before
        assert activations == []


def test_sparse_catalog_demand_pin_and_manifest_paths(tmp_path):
    # session_days has T0 and T1, but bar demand only T1 -> catalog demand only T1.
    stack_pin = FixtureStack()
    both_cats = {
        CoverageCell("future-contract-catalog", T0, PRODUCT),
        CoverageCell("future-contract-catalog", T1, PRODUCT),
    }
    pin_root, manifest_path = _catalog_pin(tmp_path / "both-cats", stack_pin, both_cats)
    bar_cell = CoverageCell("future-bar", T1, PRODUCT)

    for kwargs in (
        {"revisions": {"future-contract-catalog": [pin_root]}},
        {"replay_manifests": {"future-contract-catalog": manifest_path}},
    ):
        fresh = FixtureStack()
        cell_res = fresh.admit(
            tmp_path / f"sparse-{next(iter(kwargs))}",
            {"future-bar": {bar_cell}},
            AdmissionContext(session_days=frozenset({T0, T1})),
            work_dir=tmp_path / f"sparse-work-{next(iter(kwargs))}",
            cache_dir=tmp_path / f"sparse-cache-{next(iter(kwargs))}",
            **kwargs,
        )
        lineage_cat = cell_res.provenance["future-bar"]["catalog_binding"]["catalog"]
        assert {d["day"] for d in lineage_cat["demand"]} == {T1.isoformat()}
        assert all(
            d["day"] == T1.isoformat() for row in lineage_cat["revisions"] for d in row["scope"]
        )
        binding = fresh.bar_bindings[-1][0]
        assert binding.for_product(PRODUCT, T0) is None
        assert binding.for_product(PRODUCT, T1) == tuple(sorted(OLD_CONTRACTS + (NEW_CONTRACT,)))


def test_sparse_catalog_demand_automatic_bar_and_cost(tmp_path):
    stack = FixtureStack()
    ic_product = "CFFEX.IC"
    stack.catalog_data[(T0, ic_product)] = [("CFFEX.IC2402", date(2023, 12, 1))]
    # Populate non-demanded cross pairs too so a Cartesian expansion would fetch them cleanly.
    stack.catalog_data[(T1, ic_product)] = [("CFFEX.IC2403", date(2023, 12, 1))]
    bar_ic = CoverageCell("future-bar", T0, ic_product)
    bar_if = CoverageCell("future-bar", T1, PRODUCT)
    result = stack.admit(
        tmp_path / "sparse-auto",
        {"future-bar": {bar_ic, bar_if}},
        AdmissionContext(session_days=frozenset({T0, T1})),
    )
    assert result.capability("future-bar").result.manifest["status"] == "success"
    wanted_cats = {
        CoverageCell("future-contract-catalog", T0, ic_product),
        CoverageCell("future-contract-catalog", T1, PRODUCT),
    }
    assert len(stack.catalog_calls) == 1
    assert stack.catalog_calls[0] == frozenset(wanted_cats)
    lineage_cat = result.provenance["future-bar"]["catalog_binding"]["catalog"]
    assert len(lineage_cat["demand"]) == 2
    binding = stack.bar_bindings[-1][0]
    assert binding.for_product(ic_product, T0) == ("CFFEX.IC2402",)
    assert binding.for_product(PRODUCT, T1) == tuple(sorted(OLD_CONTRACTS + (NEW_CONTRACT,)))
    assert binding.for_product(PRODUCT, T0) is None
    assert binding.for_product(ic_product, T1) is None
    ic_rows = [
        r
        for r in _read_rows(
            stack.providers["binding-bars"],
            result.capability("future-bar").result.revisions,
            "future-bar",
        )
        if r["product"] == ic_product
    ]
    assert [r["symbol"] for r in ic_rows] == ["CFFEX.IC2402"]

    cost_stack = FixtureStack()
    cost_cell = CoverageCell("execution-terms", T1, None)
    cost_stack.admit(
        tmp_path / "sparse-cost",
        {"execution-terms": {cost_cell}},
        AdmissionContext(session_days=frozenset({T0, T1}), selector=f"{PRODUCT}%1"),
    )
    assert len(cost_stack.catalog_calls) == 1
    assert {c.day for c in cost_stack.catalog_calls[0]} == {T1}


def test_sparse_interleaved_pairs_pin_and_replay_narrowing(tmp_path):
    ic_product = "CFFEX.IC"
    cat_ic = CoverageCell("future-contract-catalog", T0, ic_product)
    cat_if = CoverageCell("future-contract-catalog", T1, PRODUCT)
    cross_1 = CoverageCell("future-contract-catalog", T0, PRODUCT)
    cross_2 = CoverageCell("future-contract-catalog", T1, ic_product)

    stack = FixtureStack()
    stack.catalog_data[(T0, ic_product)] = [("CFFEX.IC2402", date(2023, 12, 1))]
    stack.catalog_data[(T1, ic_product)] = [("CFFEX.IC2403", date(2023, 12, 1))]
    pin_root, manifest_path = _catalog_pin(
        tmp_path / "four-cats", stack, {cat_ic, cat_if, cross_1, cross_2}
    )
    bar_ic = CoverageCell("future-bar", T0, ic_product)
    bar_if = CoverageCell("future-bar", T1, PRODUCT)

    for tag, kwargs in (
        ("pin", {"revisions": {"future-contract-catalog": [pin_root]}}),
        ("manifest", {"replay_manifests": {"future-contract-catalog": manifest_path}}),
    ):
        fresh = FixtureStack()
        result = fresh.admit(
            tmp_path / f"interleaved-{tag}",
            {"future-bar": {bar_ic, bar_if}},
            AdmissionContext(session_days=frozenset({T0, T1})),
            work_dir=tmp_path / f"interleaved-work-{tag}",
            cache_dir=tmp_path / f"interleaved-cache-{tag}",
            **kwargs,
        )
        assert result.capability("future-bar").result.manifest["status"] == "success"
        lineage_cat = result.provenance["future-bar"]["catalog_binding"]["catalog"]
        wanted = {cat_ic, cat_if}
        got_scope = {
            CoverageCell("future-contract-catalog", date.fromisoformat(d["day"]), d["symbol"])
            for rev in lineage_cat["revisions"]
            for d in rev["scope"]
        }
        assert got_scope == wanted
        assert {d["day"] for d in lineage_cat["demand"]} == {T0.isoformat(), T1.isoformat()}
        binding = fresh.bar_bindings[-1][0]
        assert binding.for_product(ic_product, T0) == ("CFFEX.IC2402",)
        assert binding.for_product(ic_product, T1) is None
        assert binding.for_product(PRODUCT, T0) is None
        assert binding.for_product(PRODUCT, T1) == tuple(sorted(OLD_CONTRACTS + (NEW_CONTRACT,)))


def test_day_only_costs_multi_product_catalog_products_sparse_and_exact_roster(tmp_path):
    ic_product = "CFFEX.IC"
    ic_contract = "CFFEX.IC2403"
    stack = FixtureStack()
    stack.catalog_data[(T1, ic_product)] = [(ic_contract, date(2023, 12, 1))]
    stack.catalog_data[(T0, ic_product)] = [("CFFEX.IC2402", date(2023, 12, 1))]

    cost_cell = CoverageCell("execution-terms", T1, None)
    shared_cache = tmp_path / "multi-cost-cache"

    def admit_costs(work_name: str):
        return admit_capabilities(
            AdmissionRequest(
                demands={"execution-terms": {cost_cell}},
                sources=stack.sources_for("execution-terms"),
                providers=stack.providers,
                work_dir=tmp_path / work_name,
                cache_dir=shared_cache,
                context=AdmissionContext(
                    session_days=frozenset({T0, T1}),
                    selector=f"{PRODUCT}%1",
                    catalog_products=frozenset({PRODUCT, ic_product}),
                ),
                capability_contexts={
                    "execution-terms": AdmissionContext(selector=f"{ic_product}%1")
                },
                persist_manifest=True,
            )
        )

    cold = admit_costs("multi-cost-cold")
    m_cold = cold.capability("execution-terms").result.manifest
    assert m_cold["status"] == "success"
    assert m_cold["field_gaps"] == []

    expected_if = tuple(sorted(OLD_CONTRACTS + (NEW_CONTRACT,)))
    expected_all = tuple(sorted(set(expected_if) | {ic_contract}))
    binding, per_cell = stack.cost_bindings[-1]
    assert binding is not None
    assert per_cell[cost_cell] == expected_all
    assert binding.for_product(ic_product, T1) == (ic_contract,)
    assert binding.for_product(PRODUCT, T1) == expected_if
    # Sparse: cost day is T1 only; session_days T0 is validation context, not acquisition scope.
    assert binding.for_product(ic_product, T0) is None
    assert binding.for_product(PRODUCT, T0) is None

    # Catalog preflight acquired only T1 IF and T1 IC, not selector-only IF and not T0 pairs.
    cat_binding_calls = [
        call for call in stack.catalog_calls if any(c.symbol == ic_product for c in call)
    ]
    assert len(cat_binding_calls) == 1
    assert cat_binding_calls[0] == frozenset(
        {
            CoverageCell("future-contract-catalog", T1, PRODUCT),
            CoverageCell("future-contract-catalog", T1, ic_product),
        }
    )
    lineage_demand = m_cold["catalog_binding"]["catalog"]["demand"]
    assert {(d["day"], d["symbol"]) for d in lineage_demand} == {
        (T1.isoformat(), PRODUCT),
        (T1.isoformat(), ic_product),
    }

    # Read rows includes every bound contract from both products.
    cost_rows = _read_rows(
        stack.providers["binding-costs-src"],
        cold.capability("execution-terms").result.revisions,
        "execution-terms",
    )
    assert sorted(r["symbol"] for r in cost_rows) == list(expected_all)

    # Warm run with exact-roster validation must not flag other product's rows as extra.
    stack.cost_calls.clear()
    warm = admit_costs("multi-cost-warm")
    assert warm.capability("execution-terms").result.manifest["status"] == "success"
    assert warm.capability("execution-terms").result.manifest["field_gaps"] == []
    assert stack.cost_calls == []
    warm_rows = _read_rows(
        stack.providers["binding-costs-src"],
        warm.capability("execution-terms").result.revisions,
        "execution-terms",
    )
    assert sorted(r["symbol"] for r in warm_rows) == list(expected_all)


def test_empty_product_catalog_does_not_suppress_other_terms(tmp_path, monkeypatch):
    from joseph_dal.batch import _BatchSource

    dispatched = []
    original_acquire = _BatchSource.acquire

    def spy_acquire(source, demand):
        dispatched.extend((source.registration.provider_id, cell.capability_id) for cell in demand)
        yield from original_acquire(source, demand)

    monkeypatch.setattr(_BatchSource, "acquire", spy_acquire)
    stack = FixtureStack()
    stack.catalog_data[(T1, "CFFEX.IM")] = []
    stack.catalog_data[(T1, "CFFEX.IC")] = [("CFFEX.IC2403", date(2023, 12, 1))]
    cell = CoverageCell("execution-terms", T1, None)
    result = stack.admit(
        tmp_path,
        {"execution-terms": {cell}},
        AdmissionContext(
            session_days=frozenset({T1}),
            selector="CFFEX.IF%1",
            catalog_products=frozenset({"CFFEX.IF", "CFFEX.IC", "CFFEX.IM"}),
        ),
    )
    binding = stack.cost_bindings[-1][0]
    assert binding.for_product("CFFEX.IM", T1) == ()
    assert {cap for _, cap in dispatched} == {"future-contract-catalog", "execution-terms"}
    assert sum(cap == "contract-observation" for _, cap in dispatched) == 0
    rows = _read_rows(
        stack.providers["binding-costs-src"],
        result.capability("execution-terms").result.revisions,
        "execution-terms",
    )
    assert {r["symbol"] for r in rows} == set(OLD_CONTRACTS + (NEW_CONTRACT,)) | {"CFFEX.IC2403"}
    assert all(
        c.capability_id != "contract-observation"
        for call in stack.catalog_calls + stack.cost_calls
        for c in call
    )


def test_if_only_terms_match_three_product_terms(tmp_path):
    stack = FixtureStack()
    products = {PRODUCT, "CFFEX.IC", "CFFEX.IM"}
    for product in products - {PRODUCT}:
        stack.catalog_data[(T1, product)] = [(product + "2403", date(2023, 12, 1))]
    cell = CoverageCell("execution-terms", T1, None)

    def run(name, requested):
        result = stack.admit(
            tmp_path / name,
            {"execution-terms": {cell}},
            AdmissionContext(
                session_days=frozenset({T1}),
                selector=PRODUCT + "%1",
                catalog_products=frozenset(requested),
            ),
        )
        return _read_rows(
            stack.providers["binding-costs-src"],
            result.capability("execution-terms").result.revisions,
            "execution-terms",
        )

    if_rows = run("if", {PRODUCT})
    all_rows = run("all", products)
    assert {row["symbol"] for row in all_rows} == set(OLD_CONTRACTS + (NEW_CONTRACT,)) | {
        "CFFEX.IC2403",
        "CFFEX.IM2403",
    }
    assert sorted(if_rows, key=lambda row: row["symbol"]) == sorted(
        (row for row in all_rows if row["symbol"].startswith(PRODUCT)),
        key=lambda row: row["symbol"],
    )
