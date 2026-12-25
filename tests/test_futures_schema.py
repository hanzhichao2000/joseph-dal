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
    v2 = default_capability_registry(futures_v2=True)
    assert "margin_rate" not in v2.for_capability("future-bar").schema.fields
    assert "tick_size" in v2.for_capability("future-contract-catalog").schema.required_fields
    assert v2.for_capability("execution-terms").schema_version == "1"
    assert {
        r.target_capability_id
        for r in v2.for_capability("future-contract-catalog").policy.derived_demands
    } == {"future-bar"}
    assert default_registry().for_capability("future-bar").schema_version == "1"
    with pytest.raises(ValueError):
        default_registry().for_capability("execution-terms")


def provider(schema, cell, fetch, *, futures_v2=True):
    return register_row_provider(
        RowProviderSpec(
            provider_id="demo-" + schema.capability_id,
            capability_id=schema.capability_id,
            fields=schema.fields,
            pit_fields=schema.pit_fields,
            cell_key=lambda row: cell,
            fetch=fetch,
        ),
        registry=default_registry(futures_v2=futures_v2),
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
        futures_v2=True,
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
    return dict.fromkeys(
        default_registry(futures_v2=True).for_capability("execution-terms").fields, 0.0
    ) | {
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
    registry = default_registry(futures_v2=True)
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

    assert installed_support({reg.provider_id: reg}, futures_v2=True)[cap] == [
        {"provider": reg.provider_id}
    ]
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
        futures_v2=True,
    )
    assert cell in admit_capabilities(req).capability(cap).scope
    assert calls == [("CFFEX.IF2401",)]
    with pytest.raises(AdmissionError, match="futures_v2"):
        admit_capabilities(replace(req, context=AdmissionContext(), futures_v2=False))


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


def test_catalog_cache_and_pins(tmp_path):
    cap = "future-contract-catalog"
    cell = CoverageCell(cap, DAY, "CFFEX.IF")
    calls = []

    def registration(v2):
        schema = default_registry(futures_v2=v2).for_capability(cap)

        def fetch(cells):
            calls.append(v2)
            row = catalog_row()
            if not v2:
                del row["multiplier"], row["tick_size"]
            return [row]

        return provider(schema, cell, fetch, futures_v2=v2)

    old = registration(False)
    new = registration(True)
    req = AdmissionRequest(
        demands={cap: {cell}},
        sources={cap: [old.provider_id]},
        providers={old.provider_id: old},
        work_dir=tmp_path / "legacy",
        cache_dir=tmp_path / "cache",
    )
    legacy = admit_capabilities(req).capability(cap)
    replay = replace(
        req,
        cache_dir=None,
        read_policy="strict_local",
        work_dir=tmp_path / "replay",
        replay_manifests={cap: legacy.candidates[0].result.manifest},
    )
    with pytest.raises(AdmissionError, match="schema 2"):
        admit_capabilities(replace(req, futures_v2=True))
    fresh = replace(
        req, providers={new.provider_id: new}, work_dir=tmp_path / "new", futures_v2=True
    )
    assert (
        admit_capabilities(fresh).capability(cap).candidates[0].result.manifest["schema_version"]
        == "2"
    )
    assert (
        admit_capabilities(replace(fresh, work_dir=tmp_path / "warm"))
        .capability(cap)
        .candidates[0]
        .result.manifest["schema_version"]
        == "2"
    )
    assert (
        admit_capabilities(replay).capability(cap).candidates[0].result.manifest["schema_version"]
        == "1"
    )
    assert calls == [False, True]
