from dataclasses import replace
from datetime import UTC, date, datetime

import pytest

from joseph_dal import (
    AdmissionContext,
    AdmissionError,
    AdmissionRequest,
    CoverageCell,
    admit_capabilities,
)
from joseph_dal.row_provider import RowProviderSpec
from joseph_dal.row_registration import register_row_provider
from joseph_dal.schemas import default_capability_registry, default_registry

DAY = date(2024, 1, 3)
STAMP = datetime(2024, 1, 3, 7, tzinfo=UTC)


def test_isolated_registry():
    v2 = default_capability_registry()
    assert "margin_rate" not in v2.for_capability("future-bar").schema.fields
    assert "tick_size" in v2.for_capability("future-contract-catalog").schema.required_fields
    assert v2.for_capability("execution-terms").schema_version == "1"
    assert {
        r.target_capability_id
        for r in v2.for_capability("future-contract-catalog").policy.derived_demands
    } == {"future-bar"}
    assert default_registry().for_capability("future-bar").schema_version == "2"
    assert default_registry().for_capability("execution-terms").schema_version == "1"


def provider(schema, cell, fetch):
    return register_row_provider(
        RowProviderSpec(
            provider_id="demo-" + schema.capability_id,
            capability_id=schema.capability_id,
            fields=schema.fields,
            pit_fields=schema.pit_fields,
            cell_key=lambda row: cell,
            fetch=fetch,
        ),
        registry=default_registry(),
    )


def test_security_and_futures_guard(tmp_path):
    cap = "execution-costs"
    cell = CoverageCell(cap, DAY, None)
    schema = default_registry().for_capability(cap)
    calls = []

    def fetch(cells):
        calls.append(cells)
        return [
            dict.fromkeys(schema.fields, 0.0)
            | {
                "multiplier": 1.0,
                "day": DAY.isoformat(),
                "symbol": "SSE.600000",
                "timestamp": STAMP,
                "known_at": STAMP,
            }
        ]

    reg = provider(schema, cell, fetch)
    req = AdmissionRequest(
        demands={cap: {cell}},
        sources={cap: [reg.provider_id]},
        providers={reg.provider_id: reg},
        work_dir=tmp_path / "work",
        cache_dir=tmp_path / "cache",
        context=AdmissionContext(instrument_kind="futures"),
    )
    with pytest.raises(AdmissionError, match="execution-terms"):
        admit_capabilities(req)
    assert not calls
    req = replace(req, context=AdmissionContext(instrument_kind="etf"))
    window = admit_capabilities(req).capability(cap)
    assert cell in window.scope
    replay = replace(
        req,
        cache_dir=None,
        work_dir=tmp_path / "replay",
        read_policy="strict_local",
        replay_manifests={cap: window.candidates[0].result.manifest},
    )
    assert cell in admit_capabilities(replay).capability(cap).scope
    assert len(calls) == 1


def terms_row():
    return dict.fromkeys(default_registry().for_capability("execution-terms").fields, 0.0) | {
        "day": DAY.isoformat(),
        "symbol": "CFFEX.IF2401",
        "effective_from": DAY.isoformat(),
        "effective_to": "2024-01-19",
        "timestamp": STAMP,
        "known_at": STAMP,
        "margin_rate_long": 0.12,
        "margin_rate_short": 0.13,
        "hedge_margin_rate_long": 0.10,
        "hedge_margin_rate_short": 0.11,
    }


def catalog_row():
    return {
        "day": DAY.isoformat(),
        "symbol": "CFFEX.IF2401",
        "product": "CFFEX.IF",
        "listing_date": "2023-11-01",
        "maturity_date": "2024-01-19",
        "multiplier": 300.0,
        "tick_size": 0.2,
        "timestamp": STAMP,
        "known_at": STAMP,
    }


def test_bound_terms(tmp_path):
    from joseph_dal import current_contract_binding

    cat = "future-contract-catalog"
    cap = "execution-terms"
    cell = CoverageCell(cap, DAY, None)
    registry = default_registry()
    roster = provider(
        registry.for_capability(cat),
        CoverageCell(cat, DAY, "CFFEX.IF"),
        lambda cells: [catalog_row()],
    )
    calls = []

    def fetch(cells):
        calls.append(current_contract_binding().for_day(DAY))
        return [terms_row()]

    reg = provider(registry.for_capability(cap), cell, fetch)
    from joseph_dal.schemas import installed_support

    assert installed_support({reg.provider_id: reg})[cap] == [{"provider": reg.provider_id}]
    req = AdmissionRequest(
        demands={cap: {cell}},
        sources={cap: [reg.provider_id], cat: [roster.provider_id]},
        providers={reg.provider_id: reg, roster.provider_id: roster},
        work_dir=tmp_path / "work",
        cache_dir=tmp_path / "cache",
        context=AdmissionContext(
            instrument_kind="futures",
            catalog_products=frozenset({"CFFEX.IF"}),
            session_days=frozenset({DAY}),
        ),
    )
    assert cell in admit_capabilities(req).capability(cap).scope
    assert calls == [("CFFEX.IF2401",)]
    with pytest.raises(AdmissionError, match="session_days|binding"):
        admit_capabilities(replace(req, context=AdmissionContext(), work_dir=tmp_path / "w2"))


def test_physical_inputs():
    from joseph_dal.futures_schema import trading_inputs

    def match(rows, cat=None):
        return trading_inputs(
            [cat or catalog_row()],
            rows,
            symbol="CFFEX.IF2401",
            day=DAY,
            cutoff=STAMP,
            account="hedge",
        )

    row = terms_row()
    from joseph_dal.schemas import INTRADAY_OPEN_FIELDS

    legacy = {k: v for k, v in row.items() if k not in INTRADAY_OPEN_FIELDS}
    assert "intraday_open_rate" not in match([legacy])
    assert match([row])["intraday_open_fixed_per_lot"] == 0
    assert match([row | {"intraday_open_rate": 0.00004}])["intraday_open_rate"] == 0.00004
    with pytest.raises(ValueError):
        match([row | {"field_known_at": {"intraday_open_rate": STAMP.replace(hour=8)}}])
    with pytest.raises(ValueError):
        match([row | {"intraday_open_fixed_per_lot": -1}])
    late = row | {"rate": 0.01, "field_known_at": {"rate": STAMP.replace(hour=8)}}
    assert match([row, late])["rate"] == 0
    for key, value in [
        ("rate", 2),
        ("rate", float("nan")),
        ("hedge_margin_rate_short", None),
        ("effective_from", "2024-02-01"),
        ("symbol", "CFFEX.IF2402"),
    ]:
        with pytest.raises(ValueError, match="CFFEX.IF2401"):
            match([row | {key: value}])
    with pytest.raises(ValueError, match="rate"):
        match([late])
    with pytest.raises(ValueError, match="tick_size"):
        match([row], catalog_row() | {"tick_size": 0})
    with pytest.raises(ValueError, match="got 2"):
        match([row, row])


def test_v2_catalog_schema_and_pin_replay(tmp_path):
    cap = "future-contract-catalog"
    cell = CoverageCell(cap, DAY, "CFFEX.IF")
    schema = default_registry().for_capability(cap)
    calls = []

    def fetch(cells):
        calls.append(1)
        return [catalog_row()]

    reg = register_row_provider(
        RowProviderSpec(
            provider_id="v2-cat",
            capability_id=cap,
            fields=schema.fields,
            pit_fields=schema.pit_fields,
            cell_key=lambda row: cell,
            fetch=fetch,
        ),
        registry=default_registry(),
    )
    req = AdmissionRequest(
        demands={cap: {cell}},
        sources={cap: [reg.provider_id]},
        providers={reg.provider_id: reg},
        work_dir=tmp_path / "work",
        cache_dir=tmp_path / "cache",
    )
    window = admit_capabilities(req).capability(cap)
    assert window.candidates[0].result.manifest["schema_version"] == "2"
    replay = replace(
        req,
        cache_dir=None,
        read_policy="strict_local",
        work_dir=tmp_path / "replay",
        replay_manifests={cap: window.candidates[0].result.manifest},
    )
    assert (
        admit_capabilities(replay).capability(cap).candidates[0].result.manifest["schema_version"]
        == "2"
    )
    legacy_decl = reg.capabilities[cap].model_copy(
        update={"schema_version": "1", "previous_schema_version": None}
    )
    old_reg = replace(reg, capabilities={cap: legacy_decl})
    with pytest.raises(AdmissionError, match="original lock"):
        admit_capabilities(
            replace(req, providers={old_reg.provider_id: old_reg}, work_dir=tmp_path / "old")
        )


def test_unified_v2_registry_without_boolean_switch():
    import inspect

    from joseph_dal.futures_schema import validate_request
    from joseph_dal.schemas import capability_descriptor, installed_support

    for fn in (
        default_registry,
        default_capability_registry,
        capability_descriptor,
        validate_request,
    ):
        assert "futures_v2" not in inspect.signature(fn).parameters
    for cls in (AdmissionRequest,):
        assert "futures_v2" not in cls.__dataclass_fields__
        assert "manifest" in cls.__dataclass_fields__
    from joseph_dal.export import export_window
    from joseph_dal.file_reader import open_export, open_revision
    from joseph_dal.futures_universe import FuturesUniverseFilter
    from joseph_dal.universe_filter import activate_filters

    for fn in (
        export_window,
        open_export,
        open_revision,
        FuturesUniverseFilter,
        activate_filters,
        installed_support,
    ):
        assert "futures_v2" not in inspect.signature(fn).parameters

    reg = default_registry()
    assert reg.for_capability("future-bar").schema_version == "2"
    assert reg.for_capability("future-contract-catalog").schema_version == "2"
    assert reg.for_capability("execution-terms").schema_version == "1"
    with pytest.raises(TypeError):
        default_registry(futures_v2=True)
    with pytest.raises(TypeError):
        installed_support(futures_v2=True)
    assert reg.for_capability("execution-costs") is not None
    assert "contract-observation" not in reg
    with pytest.raises(ValueError, match="future-bar"):
        default_capability_registry().validate("contract-observation")
    with pytest.raises(ValueError, match="original lock"):
        validate_request("future-bar", instrument_kind="futures", version="1")


def test_v2_terms_admission_without_switch(tmp_path):
    from joseph_dal import ContractBinding

    cap = "execution-terms"
    cell = CoverageCell(cap, DAY, None)
    schema = default_registry().for_capability(cap)
    seen_binding = []

    def fetch(cells):
        from joseph_dal import current_contract_binding

        seen_binding.append(current_contract_binding())
        return [terms_row()]

    reg = register_row_provider(
        RowProviderSpec(
            provider_id="v2-terms",
            capability_id=cap,
            fields=schema.fields,
            pit_fields=schema.pit_fields,
            cell_key=lambda row: cell,
            fetch=fetch,
        ),
        registry=default_registry(),
    )
    binding = ContractBinding({("CFFEX.IF", DAY): ("CFFEX.IF2401",)})
    req = AdmissionRequest(
        demands={cap: {cell}},
        sources={cap: [reg.provider_id]},
        providers={reg.provider_id: reg},
        work_dir=tmp_path / "work",
        cache_dir=tmp_path / "cache",
        context=AdmissionContext(instrument_kind="futures", contract_binding=binding),
    )
    window = admit_capabilities(req).capability(cap)
    assert cell in window.scope and window.result.gaps == set()
    assert seen_binding and all(b == binding for b in seen_binding)


def test_v2_rejects_legacy_schema_declaration_before_fetch(tmp_path):
    cap = "future-bar"
    cell = CoverageCell(cap, DAY, "CFFEX.IF2401")
    schema = default_registry().for_capability(cap)
    calls = []
    reg = register_row_provider(
        RowProviderSpec(
            provider_id="legacy-v1-bars",
            capability_id=cap,
            fields=schema.fields,
            pit_fields=schema.pit_fields,
            cell_key=lambda row: cell,
            fetch=lambda cells: calls.append(cells) or [],
        ),
        registry=default_registry(),
    )
    decl = reg.capabilities[cap].model_copy(
        update={"schema_version": "1", "previous_schema_version": None}
    )
    legacy_reg = replace(reg, capabilities={cap: decl})
    req = AdmissionRequest(
        demands={cap: {cell}},
        sources={cap: [legacy_reg.provider_id]},
        providers={legacy_reg.provider_id: legacy_reg},
        work_dir=tmp_path / "work",
        context=AdmissionContext(instrument_kind="futures"),
    )
    with pytest.raises(AdmissionError, match="original lock"):
        admit_capabilities(req)
    assert not calls


def test_schema_pit_fields_required_despite_empty_provider_pit_fields(tmp_path):
    from joseph_dal import ContractBinding

    cap = "execution-terms"
    cell = CoverageCell(cap, DAY, None)
    schema = default_registry().for_capability(cap)
    binding = ContractBinding({("CFFEX.IF", DAY): ("CFFEX.IF2401",)})

    def build(fetch, tag):
        reg = register_row_provider(
            RowProviderSpec(
                provider_id="no-pit-" + tag,
                capability_id=cap,
                fields=schema.fields,
                pit_fields=(),
                cell_key=lambda row: cell,
                fetch=fetch,
            ),
            registry=default_registry(),
        )
        return AdmissionRequest(
            demands={cap: {cell}},
            sources={cap: [reg.provider_id]},
            providers={reg.provider_id: reg},
            work_dir=tmp_path / tag,
            cache_dir=tmp_path / ("cache-" + tag),
            context=AdmissionContext(instrument_kind="futures", contract_binding=binding),
        )

    ok = admit_capabilities(build(lambda cells: [terms_row()], "ok")).capability(cap)
    assert cell in ok.scope
    bad_row = terms_row()
    bad_row.pop("known_at")
    bad_row.pop("timestamp", None)
    with pytest.raises((AdmissionError, ValueError)):
        admit_capabilities(build(lambda cells: [dict(bad_row)], "bad"))


def _security_cost_reg():
    from joseph_dal import current_contract_binding

    cap = "execution-costs"
    schema = default_registry().for_capability(cap)
    cell = CoverageCell(cap, DAY, None)
    calls = []

    def fetch(cells):
        calls.append(current_contract_binding())
        return [
            dict.fromkeys(schema.fields, 0.0)
            | {
                "multiplier": 1.0,
                "day": DAY,
                "symbol": "SSE.600000",
                "timestamp": STAMP,
                "known_at": STAMP,
            }
        ]

    reg = register_row_provider(
        RowProviderSpec(
            provider_id="sec-costs",
            capability_id=cap,
            fields=schema.fields,
            pit_fields=schema.pit_fields,
            cell_key=lambda row: cell,
            fetch=fetch,
        ),
        registry=default_registry(),
    )
    return reg, cell, calls


@pytest.mark.parametrize("kind", ["tradable_spot", "etf", "index"])
def test_securities_costs_with_explicit_kind_have_zero_catalog_binding(tmp_path, monkeypatch, kind):
    def forbidden_binding(*args, **kwargs):
        raise AssertionError("catalog binding must not run for securities costs")

    from joseph_dal import admission

    select = admission.select_preflight
    preflight_cells = []

    def record_preflight(cells, *args, **kwargs):
        preflight_cells.extend(cells)
        return select(cells, *args, **kwargs)

    monkeypatch.setattr(admission, "_resolve_catalog_binding", forbidden_binding)
    monkeypatch.setattr(admission, "select_preflight", record_preflight)
    reg, cell, calls = _security_cost_reg()
    req = AdmissionRequest(
        demands={"execution-costs": {cell}},
        sources={"execution-costs": [reg.provider_id]},
        providers={reg.provider_id: reg},
        work_dir=tmp_path / kind,
        cache_dir=tmp_path / ("cache-" + kind),
        context=AdmissionContext(instrument_kind=kind),
    )
    window = admit_capabilities(req).capability("execution-costs")
    assert cell in window.scope
    assert calls and all(b is None for b in calls)
    assert preflight_cells and all(c.capability_id == "execution-costs" for c in preflight_cells)


@pytest.mark.parametrize("kind", [None, "futures"])
def test_futures_or_missing_instrument_kind_costs_rejected_without_fetch(tmp_path, kind):
    reg, cell, calls = _security_cost_reg()
    req = AdmissionRequest(
        demands={"execution-costs": {cell}},
        sources={"execution-costs": [reg.provider_id]},
        providers={reg.provider_id: reg},
        work_dir=tmp_path / str(kind),
        cache_dir=tmp_path / ("cache-" + str(kind)),
        context=AdmissionContext(instrument_kind=kind),
    )
    with pytest.raises(AdmissionError, match="instrument_kind"):
        admit_capabilities(req)
    assert not calls


def test_v2_rejects_observation_demand_before_fetch(tmp_path):
    from joseph_dal.futures_schema import validate_request

    with pytest.raises(ValueError, match="future-bar"):
        validate_request("contract-observation", instrument_kind="futures", version="1")
    req = AdmissionRequest(
        demands={"contract-observation": {CoverageCell("contract-observation", DAY, "CFFEX.IF")}},
        sources={"contract-observation": ["x"]},
        providers={},
        work_dir=tmp_path / "work",
    )
    with pytest.raises((AdmissionError, ValueError), match="future-bar"):
        admit_capabilities(req)


def test_manifest_ref_and_config_error_exports():
    from pathlib import Path

    from joseph_dal import ConfigError, ManifestRef

    assert issubclass(ConfigError, ValueError)
    ref = ManifestRef(path=Path("bundle.json"), sha256="ab" * 32)
    assert ref.path == Path("bundle.json") and isinstance(ref.path, Path)
    req = AdmissionRequest(
        demands={"execution-costs": {CoverageCell("execution-costs", DAY, None)}},
        sources={},
        providers={},
        work_dir=Path("work"),
        manifest=ref,
    )
    assert req.manifest == ref
    with pytest.raises(ConfigError):
        ManifestRef(path="", sha256="ab" * 32)
    with pytest.raises(ConfigError):
        ManifestRef(path=123, sha256="ab" * 32)  # type: ignore[arg-type]
    for bad in ("short", "g" * 64, "a" * 63, 123):
        with pytest.raises(ConfigError):
            ManifestRef(path=Path("bundle.json"), sha256=bad)  # type: ignore[arg-type]


@pytest.mark.parametrize(
    "field", ["revisions", "replay_manifests", "lake_snapshots", "expected_records"]
)
def test_manifest_ref_rejects_legacy_pin_mixing(field):
    from pathlib import Path

    from joseph_dal import ConfigError, ManifestRef, validate_admission_config

    ref = ManifestRef(path=Path("bundle.json"), sha256="cd" * 32)
    legacy_value = {field: {"execution-terms": "pin"}}
    with pytest.raises(ConfigError):
        AdmissionRequest(
            demands={"execution-terms": {CoverageCell("execution-terms", DAY, None)}},
            sources={},
            providers={},
            work_dir=Path("work"),
            manifest=ref,
            **legacy_value,
        )
    with pytest.raises(ConfigError):
        validate_admission_config(manifest=ref, **legacy_value)
    # legacy mode without manifest keeps original rules (no ConfigError from manifest mixing)
    validate_admission_config()


def test_manifest_execution_fails_closed_in_package_one(tmp_path):
    from pathlib import Path

    from joseph_dal import ConfigError, ManifestRef

    ref = ManifestRef(path=Path("bundle.json"), sha256="ef" * 32)
    reg, cell, calls = _security_cost_reg()
    req = AdmissionRequest(
        demands={"execution-costs": {cell}},
        sources={"execution-costs": [reg.provider_id]},
        providers={reg.provider_id: reg},
        work_dir=tmp_path / "work",
        manifest=ref,
    )
    with pytest.raises((ConfigError, AdmissionError), match="manifest"):
        admit_capabilities(req)
    assert not calls


def test_manifest_ref_module_and_execution_terms_constant_exports():
    from joseph_dal import EXECUTION_TERMS, ManifestRef
    from joseph_dal.admission import ManifestRef as AdmissionManifestRef

    assert EXECUTION_TERMS == "execution-terms"
    assert AdmissionManifestRef is ManifestRef


def test_row_memory_source_applies_schema_pit_fields_without_provider_pit_fields():
    from joseph_dal.memory_batch import admit_memory
    from joseph_dal.row_registration import RowMemorySource

    cap = "execution-terms"
    cell = CoverageCell(cap, DAY, None)
    schema = default_registry().for_capability(cap)
    row = terms_row()
    row.pop("known_at", None)
    row.pop("timestamp", None)
    spec = RowProviderSpec(
        provider_id="memory-no-pit",
        capability_id=cap,
        fields=schema.fields,
        pit_fields=(),
        cell_key=lambda r: cell,
        fetch=lambda cells: [dict(row)],
    )
    reg = register_row_provider(spec, registry=default_registry())
    source = RowMemorySource(
        spec,
        reg.capabilities[cap],
        reg.provider.row_conditional_fields,
        reg.provider.row_covered_empty,
        reg.provider.row_optional_pit_fields,
        reg.provider.row_schema_fields,
        schema_pit_fields=schema.pit_fields,
    )
    with pytest.raises(ValueError):
        admit_memory({cell}, source)


def test_binding_only_catalog_pin_excluded_only_when_pinned(tmp_path):
    from test_capability_admission import _event_revision, _file_provider, _request

    from joseph_dal import AdmissionContext, AdmissionError
    from joseph_dal.admission import admit_capabilities

    cat_cap = "future-contract-catalog"
    day = DAY
    stamp = STAMP
    cat_cell = CoverageCell(cat_cap, day, "CFFEX.IF")
    cat_event = (
        cat_cell,
        stamp,
        {
            "day": day.isoformat(),
            "symbol": "CFFEX.IF2502",
            "product": "CFFEX.IF",
            "listing_date": "2024-01-01",
            "maturity_date": "2025-02-21",
            "multiplier": 300.0,
            "tick_size": 0.2,
            "known_at": stamp.isoformat(),
        },
    )
    cat_provider = _file_provider("catalog", cat_cap, [cat_event])
    cat_root = tmp_path / "catalog"
    _event_revision(cat_root, cat_cap, [cat_event])
    bar_cell = CoverageCell("future-bar", day, "CFFEX.IF2502")
    bar_event = (
        bar_cell,
        stamp,
        {
            "day": day.isoformat(),
            "symbol": "CFFEX.IF2502",
            "close": 3.0,
            "known_at": stamp.isoformat(),
        },
    )
    bar_provider = _file_provider("future", "future-bar", [bar_event])
    bar_root = tmp_path / "future"
    _event_revision(bar_root, "future-bar", [bar_event])
    sources = {cat_cap: ["catalog"], "future-bar": ["future"]}
    providers = {"catalog": cat_provider, "future": bar_provider}
    context = AdmissionContext(
        session_days=frozenset({day}), cutoff=stamp, instrument_kind="futures"
    )

    with pytest.raises(
        AdmissionError,
        match="explicit replay requires pins for all sources and no cache_dir.*future-contract-catalog",
    ):
        admit_capabilities(
            _request(
                tmp_path / "unpinned",
                {"future-bar": {bar_cell}},
                sources,
                providers,
                revisions={"future-bar": [bar_root]},
                context=context,
            )
        )

    result = admit_capabilities(
        _request(
            tmp_path / "pinned",
            {"future-bar": {bar_cell}},
            sources,
            providers,
            revisions={cat_cap: [cat_root], "future-bar": [bar_root]},
            context=context,
        )
    )
    assert result.capability("future-bar").scope == frozenset({bar_cell})


def test_account_specific_margin_missing_remains_explicit(tmp_path):
    from joseph_dal import ContractBinding
    from joseph_dal.futures_schema import trading_inputs

    cap = "execution-terms"
    cell = CoverageCell(cap, DAY, None)
    row = terms_row() | {
        "hedge_margin_rate_long": None,
        "hedge_margin_rate_short": None,
        "missing": ["hedge_margin_rate_long", "hedge_margin_rate_short"],
    }
    registration = provider(default_registry().for_capability(cap), cell, lambda cells: [row])
    req = AdmissionRequest(
        demands={cap: {cell}},
        sources={cap: [registration.provider_id]},
        providers={registration.provider_id: registration},
        work_dir=tmp_path / "work",
        cache_dir=tmp_path / "cache",
        context=AdmissionContext(
            contract_binding=ContractBinding({("CFFEX.IF", DAY): ("CFFEX.IF2401",)})
        ),
    )
    result = admit_capabilities(req)
    actual = list(result.capability(cap).events({cell}))
    assert len(actual) == 1
    assert actual[0]["hedge_margin_rate_long"] is None
    assert actual[0]["hedge_margin_rate_short"] is None
    assert set(actual[0]["missing"]) == {"hedge_margin_rate_long", "hedge_margin_rate_short"}
    kwargs = {"symbol": "CFFEX.IF2401", "day": DAY, "cutoff": STAMP}
    spec = trading_inputs([catalog_row()], actual, account="speculative", **kwargs)
    assert (spec["margin_rate_long"], spec["margin_rate_short"]) == (0.12, 0.13)
    with pytest.raises(ValueError, match="hedge_margin_rate_long"):
        trading_inputs([catalog_row()], actual, account="hedge", **kwargs)
    bad_catalog = catalog_row() | {"listing_date": None}
    with pytest.raises(ValueError, match="listing_date"):
        trading_inputs([bad_catalog], actual, account="speculative", **kwargs)


def test_catalog_listing_date_missing_cannot_enter_v2(tmp_path):
    from joseph_dal.exceptions import DalHostError

    cap = "future-contract-catalog"
    cell = CoverageCell(cap, DAY, "CFFEX.IF")
    row = catalog_row() | {"listing_date": None, "missing": ["listing_date"]}
    from joseph_dal.futures_schema import validate_trading_row
    from joseph_dal.row_provider import RowProviderError

    with pytest.raises(RowProviderError, match="listing_date"):
        validate_trading_row(row, DAY, terms=False)
    registration = provider(default_registry().for_capability(cap), cell, lambda cells: [row])
    request = AdmissionRequest(
        demands={cap: {cell}},
        sources={cap: [registration.provider_id]},
        providers={registration.provider_id: registration},
        work_dir=tmp_path / "work",
        cache_dir=tmp_path / "cache",
    )
    with pytest.raises((DalHostError, ValueError)):
        admit_capabilities(request)


@pytest.mark.parametrize(
    ("missing_field", "accepted_account", "rejected_account"),
    [
        ("hedge_margin_rate_long", "speculative", "hedge"),
        ("hedge_margin_rate_short", "speculative", "hedge"),
        ("margin_rate_long", "hedge", "speculative"),
        ("margin_rate_short", "hedge", "speculative"),
    ],
)
def test_missing_margin_only_blocks_its_account(missing_field, accepted_account, rejected_account):
    from joseph_dal.futures_schema import trading_inputs

    row = terms_row() | {missing_field: None, "missing": [missing_field]}
    kwargs = {"symbol": "CFFEX.IF2401", "day": DAY, "cutoff": STAMP}
    accepted = trading_inputs([catalog_row()], [row], account=accepted_account, **kwargs)
    assert missing_field not in accepted
    with pytest.raises(ValueError, match=missing_field):
        trading_inputs([catalog_row()], [row], account=rejected_account, **kwargs)
    assert row[missing_field] is None
