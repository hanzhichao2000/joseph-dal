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
    CONTRACT_CATALOG,
    EXECUTION_COSTS,
    default_registry,
)
from joseph_dal.streaming import open_stream

T0 = date(2024, 1, 2)
T1 = date(2024, 1, 3)
STAMP = datetime(2024, 1, 2, 7, 0, tzinfo=UTC)
PRODUCT = "CFFEX.IF"
OLD_CONTRACTS = ("CFFEX.IF2401", "CFFEX.IF2402")
NEW_CONTRACT = "CFFEX.IF2406"  # first listed on T1

BAR_FIELDS = tuple(
    name
    for name in (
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
        "listing_date",
        "maturity_date",
        "multiplier",
        "margin_rate",
    )
)


def _stamp(day: date) -> datetime:
    return datetime.combine(day, datetime.min.time(), tzinfo=UTC).replace(hour=7)


def _catalog_dataset() -> dict[tuple[date, str], list[tuple[str, date]]]:
    return {
        (T0, PRODUCT): [(c, date(2023, 12, 1)) for c in OLD_CONTRACTS],
        (T1, PRODUCT): [(c, date(2023, 12, 1)) for c in OLD_CONTRACTS] + [(NEW_CONTRACT, T1)],
    }


def _bar_row(day: date, product: str, contract: str) -> dict[str, Any]:
    return {
        "day": day.isoformat(),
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
        "listing_date": date(2023, 12, 1),
        "maturity_date": date(2024, 6, 21),
        "multiplier": 300.0,
        "margin_rate": 0.12,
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
                            "day": cell.day.isoformat(),
                            "product": cell.symbol,
                            "symbol": contract,
                            "listing_date": listing,
                            "maturity_date": date(2024, 6, 21),
                            "timestamp": _stamp(cell.day),
                            "known_at": _stamp(cell.day),
                        }
                    )
            return RowFetchResult(rows=rows, covered_empty=tuple(empty))

        catalog_spec = RowProviderSpec(
            provider_id="binding-cat",
            capability_id="future-contract-catalog",
            fields=CONTRACT_CATALOG.fields,
            pit_fields=(),
            cell_key=lambda row: CoverageCell(
                "future-contract-catalog",
                date.fromisoformat(row["day"]),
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
                    rows.append(_bar_row(cell.day, cell.symbol, contract))
            return RowFetchResult(rows=rows, covered_empty=tuple(empty))

        bar_spec = RowProviderSpec(
            provider_id="binding-bars",
            capability_id="future-bar",
            fields=BAR_FIELDS,
            pit_fields=(),
            cell_key=lambda row: CoverageCell(
                "future-bar", date.fromisoformat(row["day"]), row["product"]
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
            for cell in sorted(cells, key=lambda c: c.day or date.min):
                contracts = (
                    active_binding.for_cell(cell) if active_binding is not None else ()
                ) or ()
                for contract in contracts:
                    rows.append(
                        {
                            "day": cell.day.isoformat(),
                            "symbol": contract,
                            "rate": 0.0001,
                            "multiplier": 300.0,
                            "timestamp": _stamp(cell.day),
                            "known_at": _stamp(cell.day),
                        }
                    )
            return rows

        cost_fields = tuple(
            name for name in EXECUTION_COSTS.fields if name in ("rate", "multiplier")
        )
        cost_spec = RowProviderSpec(
            provider_id="binding-costs-src",
            capability_id="execution-costs",
            fields=cost_fields,
            pit_fields=(),
            cell_key=lambda row: CoverageCell(
                "execution-costs", date.fromisoformat(row["day"]), None
            ),
            fetch=cost_fetch,
        )
        self.providers[cost_spec.provider_id] = register_row_provider(
            cost_spec, registry=default_registry()
        )

    def sources_for(self, *caps: str) -> dict[str, list[str]]:
        mapping = {
            "future-bar": "binding-bars",
            "future-bar-minute": "binding-minutes",
            "execution-costs": "binding-costs-src",
            "future-contract-catalog": "binding-cat",
        }
        sources = {cap: [mapping[cap]] for cap in caps}
        if "future-contract-catalog" not in sources:
            sources["future-contract-catalog"] = [mapping["future-contract-catalog"]]
        return sources

    def admit(self, tmp_path: Path, demands, context, *, sources=None, **kwargs):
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
    stream = open_stream(revisions, capability, reg.provider)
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
    assert per_cell[cell] == tuple(sorted(OLD_CONTRACTS + (NEW_CONTRACT,)))
    # T-dated binding for T includes listing-day contract; T0 binding is separate.
    assert binding.for_product(PRODUCT, T0) == OLD_CONTRACTS
    assert binding.for_product(PRODUCT, T1) == tuple(sorted(OLD_CONTRACTS + (NEW_CONTRACT,)))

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
    assert binding_summary["day_counts"][T1.isoformat()] == 3
    assert binding_summary["product_day_counts"] == [
        {"day": T0.isoformat(), "product": PRODUCT, "count": 2},
        {"day": T1.isoformat(), "product": PRODUCT, "count": 3},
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
        {"future-bar": {cell}},
        AdmissionContext(),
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
    cell = CoverageCell("future-bar", T1, PRODUCT)
    result = stack.admit(
        tmp_path,
        {"future-bar": {cell}},
        AdmissionContext(session_days=frozenset({T1})),
    )
    assert result.capability("future-bar").result.manifest["status"] == "success"
    assert stack.bar_bindings[-1][1][cell] == ()
    summary = result.provenance["future-bar"]["catalog_binding"]["binding"]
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
    cost_cell = CoverageCell("execution-costs", T1, None)
    cost_result = stack.admit(
        tmp_path / "c",
        {"execution-costs": {cost_cell}},
        AdmissionContext(session_days=frozenset({T1}), selector=f"{PRODUCT}%1"),
    )
    assert cost_cell in cost_result.capability("execution-costs").scope
    assert stack.cost_bindings[-1][1][cost_cell] == tuple(sorted(OLD_CONTRACTS + (NEW_CONTRACT,)))
    cost_manifest = json.loads(
        (tmp_path / "c" / "work" / "execution-costs" / "manifest.json").read_text()
    )
    assert cost_manifest["catalog_binding"]["binding"]["products"] == [PRODUCT]

    # Day-only costs infer product from selector or explicit catalog cells.
    stack2 = FixtureStack()
    bar_cell = CoverageCell("future-bar", T1, PRODUCT)
    cat_cell = CoverageCell("future-contract-catalog", T1, PRODUCT)
    combined = stack2.admit(
        tmp_path / "both",
        {"future-bar": {bar_cell}, "execution-costs": {cost_cell}},
        AdmissionContext(session_days=frozenset({T1}), selector=f"{PRODUCT}%1"),
    )
    assert set(combined.capabilities) == {"future-bar", "execution-costs"}
    assert stack2.cost_bindings[-1][1][cost_cell] == tuple(sorted(OLD_CONTRACTS + (NEW_CONTRACT,)))

    stack3 = FixtureStack()
    explicit_cat = stack3.admit(
        tmp_path / "catcell",
        {"execution-costs": {cost_cell}, "future-contract-catalog": {cat_cell}},
        AdmissionContext(session_days=frozenset({T1})),
    )
    assert cost_cell in explicit_cat.capability("execution-costs").scope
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

    cost_cell = CoverageCell("execution-costs", T1, None)
    with pytest.raises(AdmissionError, match="session_days"):
        stack.admit(
            tmp_path / "no-days-cost",
            {"execution-costs": {cost_cell}},
            AdmissionContext(),
        )

    with pytest.raises(AdmissionError, match="product"):
        stack.admit(
            tmp_path / "no-products",
            {"execution-costs": {cost_cell}},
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
    cell = CoverageCell("future-bar", T1, PRODUCT)
    bar_pin = select_preflight(
        {cell},
        ["binding-bars"],
        {"binding-bars": pin_stack.providers["binding-bars"]},
        work_dir=tmp_path / "bar-pre",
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
    assert pinned_only.capability("future-bar").scope == frozenset({cell})
    assert pinned_only.capability("future-bar").result.manifest["status"] == "success"


def test_cfe_catalog_symbols_map_to_full_canonical_contracts_end_to_end(tmp_path):
    stack = FixtureStack()
    stack.catalog_data[(T1, PRODUCT)] = [
        ("IF2401.CFE", date(2023, 12, 1)),
        ("IF2402.CFE", date(2023, 12, 1)),
    ]
    cell = CoverageCell("future-bar", T1, PRODUCT)
    result = stack.admit(
        tmp_path,
        {"future-bar": {cell}},
        AdmissionContext(session_days=frozenset({T1})),
    )
    assert result.capability("future-bar").result.manifest["status"] == "success"
    assert stack.bar_bindings[-1][1][cell] == ("CFFEX.IF2401", "CFFEX.IF2402")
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
        CoverageCell("execution-costs", T0, None),
        CoverageCell("execution-costs", T1, None),
    }
    with pytest.raises(AdmissionError, match="session_days"):
        stack.admit(
            tmp_path / "cost-days-outside",
            {"execution-costs": cost_cells},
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

    cost_cell = CoverageCell("execution-costs", T1, None)
    bar_cell = CoverageCell("future-bar", T1, PRODUCT)
    # execution-costs sorts first and has valid session_days via capability context;
    # later future-bar product request lacks session_days entirely.
    with pytest.raises(AdmissionError, match="session_days"):
        admit_capabilities(
            AdmissionRequest(
                demands={"execution-costs": {cost_cell}, "future-bar": {bar_cell}},
                sources=stack.sources_for("execution-costs", "future-bar"),
                providers=stack.providers,
                work_dir=tmp_path / "multi-work",
                cache_dir=tmp_path / "multi-cache",
                context=AdmissionContext(selector=f"{PRODUCT}%1"),
                capability_contexts={
                    "execution-costs": AdmissionContext(session_days=frozenset({T1}))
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
    cost_cell = CoverageCell("execution-costs", T1, None)
    result = stack.admit(
        tmp_path,
        {"future-bar": {rb_cell}, "execution-costs": {cost_cell}},
        AdmissionContext(session_days=frozenset({T1})),
        capability_contexts={
            "execution-costs": AdmissionContext(
                session_days=frozenset({T1}), selector=f"{PRODUCT}%1"
            )
        },
    )
    cost_binding, cost_per_cell = stack.cost_bindings[-1]
    assert cost_binding is not None
    assert cost_per_cell[cost_cell] == tuple(sorted(OLD_CONTRACTS + (NEW_CONTRACT,)))
    assert cost_binding.for_product("SHFE.rb", T1) is None
    assert "SHFE.rb2405" not in cost_per_cell[cost_cell]
    assert result.provenance["execution-costs"]["catalog_binding"]["binding"]["products"] == [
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
