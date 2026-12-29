from datetime import date, timedelta

import pytest
from test_export import calendar_provider, providers_map
from test_lake_research_sessions import DAYS, PRODUCT, SYMBOLS, research_snapshot

from joseph_dal.coverage import CoverageCell
from joseph_dal.row_provider import RowProviderSpec
from joseph_dal.row_registration import register_row_provider
from joseph_dal.schemas import default_registry


def test_two_day_research_roster_uses_each_session_cutoff(tmp_path):
    from joseph_dal_lake.backfill import _terms_rosters

    root, pin, clocks = research_snapshot(tmp_path)
    from joseph_dal.lake_snapshot import read_snapshot

    first = CoverageCell("future-contract-catalog", DAYS[0], PRODUCT)
    second = CoverageCell("future-contract-catalog", DAYS[1], PRODUCT)
    assert [
        row["symbol"]
        for row in read_snapshot(root, pin, [first], research_catalog_cutoff=clocks[DAYS[0]])
    ] == [SYMBOLS[0]]
    with pytest.raises(ValueError):
        read_snapshot(root, pin, [first])
    with pytest.raises(ValueError):
        read_snapshot(
            root, pin, [second], research_catalog_cutoff=clocks[DAYS[1]] - timedelta(seconds=1)
        )
    request = {
        "exchange": "CFFEX",
        "catalog_binding": {
            "product": PRODUCT,
            "root": str(root),
            "digest": pin,
            "cutoffs": {day.isoformat(): clocks[day].isoformat() for day in DAYS},
            "research_mode": True,
        },
    }
    scope = frozenset(CoverageCell("execution-terms", day, None) for day in DAYS)
    assert _terms_rosters(request, scope) == {DAYS[0]: (SYMBOLS[0],), DAYS[1]: (SYMBOLS[1],)}
    request["catalog_binding"]["cutoffs"][DAYS[0].isoformat()] = (
        clocks[DAYS[0]] - timedelta(seconds=1)
    ).isoformat()
    with pytest.raises(ValueError):
        _terms_rosters(request, scope)


def test_research_backfill_binds_roll_and_rejects_mismatch_without_publishing(
    tmp_path, monkeypatch
):
    from joseph_dal_lake import LakeLibrary, backfill, leaf_relative_path

    from joseph_dal.contract_binding import current_contract_binding
    from joseph_dal.lake_snapshot import current_snapshot, read_snapshot

    root, pin, clocks = research_snapshot(tmp_path)
    scope = [CoverageCell("execution-terms", day, None) for day in DAYS]
    cutoffs = {day.isoformat(): clocks[day].isoformat() for day in DAYS}
    binding = {
        "product": PRODUCT,
        "root": str(root),
        "digest": pin,
        "cutoffs": cutoffs,
        "research_mode": True,
    }
    request = {
        "source_family": "example",
        "market": "CN",
        "exchange": "CFFEX",
        "source": "example-terms",
        "provider": "example-terms",
        "capability": "execution-terms",
        "cells": [
            {"capability_id": cell.capability_id, "day": cell.day.isoformat(), "symbol": None}
            for cell in scope
        ],
        "timezone": "UTC",
        "units": "fraction",
        "transform": "v1",
        "symbol_mapping": "identity",
        "catalog_binding": binding,
        "dal": {"sources": {"trading-calendar": ["fixture-cal"]}},
    }
    seen = []
    bad = {"mode": None}
    schema = default_registry().for_capability("execution-terms")

    def fetch(cells):
        carrier = current_contract_binding()
        assert carrier is not None
        rows = []
        for cell in sorted(cells, key=lambda c: c.day):
            expected = carrier.for_day(cell.day)
            seen.append((cell.day, expected))
            if bad["mode"] == "missing" and cell.day == DAYS[-1]:
                continue
            for symbol in expected:
                if bad["mode"] == "foreign":
                    symbol = symbol.replace(".IF", ".IC")
                stamp = clocks[cell.day]
                rows.append(
                    dict.fromkeys(schema.fields, 0.0)
                    | {
                        "day": cell.day.isoformat(),
                        "symbol": symbol,
                        "effective_from": cell.day.isoformat(),
                        "effective_to": "2024-12-31",
                        "timestamp": stamp,
                        "known_at": stamp,
                        "field_known_at": dict.fromkeys(schema.fields, stamp),
                    }
                )
        return rows

    terms = register_row_provider(
        RowProviderSpec(
            "example-terms",
            "execution-terms",
            schema.fields,
            schema.pit_fields,
            lambda row: CoverageCell("execution-terms", date.fromisoformat(row["day"]), None),
            fetch,
        ),
        registry=default_registry(),
    )
    monkeypatch.setattr(
        backfill,
        "discover_export_providers",
        lambda *a, **kw: providers_map(calendar_provider()) | {terms.provider_id: terms},
    )
    original = backfill.admit_capabilities
    admission_calls = []

    def observe(req):
        admission_calls.append((req.read_policy, req.research_catalog_cutoff, req.context.cutoff))
        return original(req)

    monkeypatch.setattr(backfill, "admit_capabilities", observe)
    lib = LakeLibrary(tmp_path / "terms")
    missing_option = dict(
        request, catalog_binding={k: v for k, v in binding.items() if k != "research_mode"}
    )
    with pytest.raises(ValueError):
        backfill.plan(lib, missing_option)
    with pytest.raises(ValueError):
        backfill.plan(lib, dict(request, catalog_binding=dict(binding, research_mode=False)))
    with pytest.raises(ValueError):
        backfill.plan(lib, dict(request, catalog_binding=dict(binding, research_mode="true")))
    assert not seen
    admission_calls.clear()
    first_request = dict(
        request,
        cells=request["cells"][:1],
        catalog_binding=dict(binding, cutoffs={DAYS[0].isoformat(): cutoffs[DAYS[0].isoformat()]}),
    )
    first = backfill.execute(
        lib,
        backfill.plan(lib, first_request),
        authorize=True,
        authorized_target=lib.root / "example/CN/CFFEX/execution-terms",
    )
    leaf = lib.root / leaf_relative_path("example", "CN", "CFFEX", "execution-terms")
    pending = backfill.plan(lib, request)
    acquisition_times = backfill._acquisition_times

    def interrupt(*args):
        raise RuntimeError("synthetic interruption")

    monkeypatch.setattr(backfill, "_acquisition_times", interrupt)
    with pytest.raises(RuntimeError, match="synthetic interruption"):
        backfill.execute(
            lib,
            pending,
            authorize=True,
            authorized_target=lib.root / "example/CN/CFFEX/execution-terms",
        )
    assert current_snapshot(leaf) == first["pin"]
    fetched_before_resume = list(seen)
    monkeypatch.setattr(backfill, "_acquisition_times", acquisition_times)
    result = backfill.execute(
        lib,
        pending,
        authorize=True,
        authorized_target=lib.root / "example/CN/CFFEX/execution-terms",
    )
    assert seen == fetched_before_resume
    assert result["pin"] and result["pin"] != first["pin"]
    assert all(policy == "strict_local" and at == cutoff for policy, at, cutoff in admission_calls)
    assert set(seen) == set(zip(DAYS, ((SYMBOLS[0],), (SYMBOLS[1],)), strict=True))
    leaf = lib.root / leaf_relative_path("example", "CN", "CFFEX", "execution-terms")
    assert {r["symbol"] for r in read_snapshot(leaf, result["pin"], scope)} == set(SYMBOLS)
    assert (
        backfill.execute(lib, backfill.plan(lib, request), strict_local=True)["pin"]
        == result["pin"]
    )
    with pytest.raises(ValueError):
        backfill.plan(lib, missing_option)
    assert current_snapshot(leaf) == result["pin"]
    early = dict(
        binding,
        cutoffs=dict(cutoffs)
        | {DAYS[0].isoformat(): (clocks[DAYS[0]] - timedelta(seconds=1)).isoformat()},
    )
    with pytest.raises(ValueError):
        backfill.plan(lib, dict(request, catalog_binding=early))
    foreign = dict(binding, product="CFFEX.IC")
    with pytest.raises(ValueError):
        backfill.plan(lib, dict(request, catalog_binding=foreign))
    assert current_snapshot(leaf) == result["pin"]

    other = LakeLibrary(tmp_path / "incomplete")
    bad["mode"] = "missing"
    from joseph_dal.exceptions import DalHostError

    with pytest.raises((ValueError, DalHostError)):
        backfill.execute(
            other,
            backfill.plan(other, request),
            authorize=True,
            authorized_target=other.root / "example/CN/CFFEX/execution-terms",
        )
    other_leaf = other.root / leaf_relative_path("example", "CN", "CFFEX", "execution-terms")
    assert current_snapshot(other_leaf) is None
    bad["mode"] = "foreign"
    third = LakeLibrary(tmp_path / "foreign")
    with pytest.raises((ValueError, DalHostError)):
        backfill.execute(
            third,
            backfill.plan(third, request),
            authorize=True,
            authorized_target=third.root / "example/CN/CFFEX/execution-terms",
        )
    third_leaf = third.root / leaf_relative_path("example", "CN", "CFFEX", "execution-terms")
    assert current_snapshot(third_leaf) is None
    assert current_snapshot(leaf) == result["pin"]


def test_research_backfill_distinguishes_proven_empty_roster(tmp_path):
    from joseph_dal_lake.backfill import _check_terms_rows, _terms_rosters

    root, pin, clocks = research_snapshot(tmp_path, empty_first=True)
    request = {
        "exchange": "CFFEX",
        "catalog_binding": {
            "product": PRODUCT,
            "root": str(root),
            "digest": pin,
            "cutoffs": {day.isoformat(): clocks[day].isoformat() for day in DAYS},
            "research_mode": True,
        },
    }
    scope = frozenset(CoverageCell("execution-terms", day, None) for day in DAYS)
    rosters = _terms_rosters(request, scope)
    assert rosters == {DAYS[0]: (), DAYS[1]: (SYMBOLS[1],)}
    _check_terms_rows([], {DAYS[0]: rosters[DAYS[0]]}, PRODUCT)
    with pytest.raises(ValueError, match="roster mismatch"):
        _check_terms_rows(
            [{"day": DAYS[0], "symbol": SYMBOLS[0]}], {DAYS[0]: rosters[DAYS[0]]}, PRODUCT
        )
