import json
from datetime import date

import pytest

from joseph_dal.batch import _BatchSource, select_preflight
from joseph_dal.counters import report_live_client_construction, report_transport_attempt
from joseph_dal.coverage import CoverageCell
from joseph_dal.exceptions import UnsupportedDemand
from joseph_dal.preflight import GapError, SourceSpec, _preflight
from joseph_dal.row_provider import CapabilitySchema, RowProviderSpec, SchemaRegistry
from joseph_dal.row_registration import register_row_provider

CELL_A = CoverageCell("spot-bar", date(2024, 1, 2), "AAA")
CELL_B = CoverageCell("spot-bar", date(2024, 1, 3), "AAA")


def _row(cell: CoverageCell) -> dict:
    assert cell.day is not None
    return {
        "day": cell.day.isoformat(),
        "symbol": cell.symbol,
        "close": 10.0,
        "amount": 100.0,
        "known_at": cell.day.isoformat() + "T00:00:00+00:00",
    }


def _first_cell(cells):
    return min(cells, key=lambda cell: (cell.day, cell.symbol or ""))


def _registration(fetch, provider_id: str = "fixture"):
    registry = SchemaRegistry()
    registry.register(
        CapabilitySchema(
            capability_id="spot-bar",
            schema_version="1",
            fields=("close", "amount"),
            pit_fields=("close",),
        )
    )
    spec = RowProviderSpec(
        provider_id=provider_id,
        capability_id="spot-bar",
        fields=("close", "amount"),
        pit_fields=("close",),
        cell_key=lambda row: CoverageCell(
            "spot-bar", date.fromisoformat(row["day"]), row["symbol"]
        ),
        fetch=fetch,
    )
    return register_row_provider(spec, registry=registry)


def test_six_transport_attempts_report_six_calls_and_one_dispatch(tmp_path):
    def fetch(cells):
        report_live_client_construction()
        report_transport_attempt("history", "ok", "initial", 4)
        report_transport_attempt("history", "ok", "page", 4)
        report_transport_attempt("reference", "failed", "page", 6)
        report_transport_attempt("reference", "ok", "retry", 6)
        report_transport_attempt("history", "failed", "initial", 2)
        report_transport_attempt("history", "ok", "initial", 3)
        return [_row(cell) for cell in cells]

    providers = {"fixture": _registration(fetch)}
    _, result = select_preflight(
        [CELL_A, CELL_B],
        ["fixture"],
        providers,
        work_dir=tmp_path / "work",
        cache_dir=tmp_path / "cache",
    )

    assert result.manifest["status"] == "success"
    source = result.manifest["source_counters"]
    assert source["attempts"] == 6
    assert source["by_outcome"] == {"ok": 4, "failed": 2}
    assert source["by_endpoint"] == {"history": 4, "reference": 2}
    assert source["pages"] == 2
    assert source["retries"] == 1
    assert source["initial"] == 3
    assert "failures" not in source
    assert source["batch_sizes"] == {"min": 2, "max": 6, "sum": 25}
    assert source["live_client_constructions"] == 1
    assert source["dispatches"] == 1
    assert source["observed_dispatches"] == 1
    assert source["measured"] is True

    host = result.manifest["host_counters"]
    assert host["dispatch_attempts"] == 1
    assert host["dispatch_successes"] == 1
    assert "dispatch_attempts" not in source
    assert "dispatch_successes" not in source
    persisted = json.loads((tmp_path / "work" / "manifest.json").read_text())
    assert persisted == result.manifest


def test_uninstrumented_provider_is_unmeasured_not_zero_calls(tmp_path):
    def fetch(cells):
        return [_row(cell) for cell in cells]

    providers = {"fixture": _registration(fetch)}
    _, result = select_preflight(
        [CELL_A],
        ["fixture"],
        providers,
        work_dir=tmp_path / "work",
        cache_dir=tmp_path / "cache",
    )

    source = result.manifest["source_counters"]
    assert source["measured"] is False
    assert source["attempts"] == 0
    assert source["dispatches"] == 1
    assert source["observed_dispatches"] == 0
    assert source["by_outcome"] == {"ok": 0, "failed": 0}
    assert source["by_endpoint"] == {}
    assert source["live_client_constructions"] == 0
    assert result.manifest["host_counters"]["dispatch_attempts"] == 1
    assert result.manifest["host_counters"]["dispatch_successes"] == 1


def test_gap_error_manifest_carries_source_counters(tmp_path):
    def fetch(cells):
        report_transport_attempt("history", "ok", "initial", 1)
        return [_row(_first_cell(cells))]

    registration = _registration(fetch)
    work = tmp_path / "work"
    source = _BatchSource(
        registration,
        registration.capabilities["spot-bar"],
        "local_first",
        work,
        tmp_path / "target",
    )
    with pytest.raises(GapError) as caught:
        _preflight([CELL_A, CELL_B], SourceSpec(source))

    manifest = caught.value.manifest
    assert manifest is not None
    assert manifest["status"] == "failure"
    assert manifest["source_counters"]["attempts"] == 1
    assert manifest["source_counters"]["measured"] is True
    assert manifest["host_counters"]["dispatch_successes"] == 1
    persisted = json.loads((work / "manifest.json").read_text())
    assert persisted["source_counters"] == manifest["source_counters"]


def test_select_preflight_fallback_preserves_earlier_provider_attempts(tmp_path):
    def failing_fetch(cells):
        report_transport_attempt("history", "ok", "initial", 1)
        return [_row(_first_cell(cells))]

    def succeeding_fetch(cells):
        return [_row(cell) for cell in cells]

    providers = {
        "p1": _registration(failing_fetch, "p1"),
        "p2": _registration(succeeding_fetch, "p2"),
    }
    provider_id, result = select_preflight(
        [CELL_A, CELL_B],
        ["p1", "p2"],
        providers,
        work_dir=tmp_path / "work",
        cache_dir=tmp_path / "cache",
    )

    assert provider_id == "p2"
    assert result.manifest["status"] == "success"
    source = result.manifest["source_counters"]
    assert source["attempts"] == 1
    assert source["measured"] is False
    assert source["dispatches"] == 2
    assert source["observed_dispatches"] == 1
    assert source["by_endpoint"] == {"history": 1}
    assert result.manifest["host_counters"]["dispatch_attempts"] == 2
    assert result.manifest["host_counters"]["dispatch_successes"] == 2
    persisted = json.loads((tmp_path / "work" / "manifest.json").read_text())
    assert persisted == result.manifest


def test_select_preflight_silent_earlier_provider_then_reporting_success(tmp_path):
    def silent_partial(cells):
        return [_row(_first_cell(cells))]

    def reporting_all(cells):
        report_transport_attempt("history", "ok", "initial", 2)
        return [_row(cell) for cell in cells]

    providers = {
        "p1": _registration(silent_partial, "p1"),
        "p2": _registration(reporting_all, "p2"),
    }
    _, result = select_preflight(
        [CELL_A, CELL_B],
        ["p1", "p2"],
        providers,
        work_dir=tmp_path / "work",
        cache_dir=tmp_path / "cache",
    )

    source = result.manifest["source_counters"]
    assert source["attempts"] == 1
    assert source["measured"] is False
    assert source["dispatches"] == 2
    assert source["observed_dispatches"] == 1


def test_select_preflight_all_providers_fail_attaches_aggregated_counters(tmp_path):
    def failing_fetch(count: int, label: str):
        def fetch(cells):
            for _ in range(count):
                report_transport_attempt(label, "ok", "initial", 3)
            return [_row(_first_cell(cells))]

        return fetch

    providers = {
        "p1": _registration(failing_fetch(3, "history"), "p1"),
        "p2": _registration(failing_fetch(2, "reference"), "p2"),
    }
    with pytest.raises(GapError) as caught:
        select_preflight(
            [CELL_A, CELL_B],
            ["p1", "p2"],
            providers,
            work_dir=tmp_path / "work",
            cache_dir=tmp_path / "cache",
        )

    manifest = caught.value.manifest
    assert manifest is not None
    assert manifest["status"] == "failure"
    source = manifest["source_counters"]
    assert source["attempts"] == 5
    assert source["measured"] is True
    assert source["dispatches"] == 2
    assert source["observed_dispatches"] == 2
    assert source["by_endpoint"] == {"history": 3, "reference": 2}
    assert manifest["host_counters"]["dispatch_attempts"] == 2
    assert manifest["host_counters"]["dispatch_successes"] == 2
    persisted = json.loads((tmp_path / "work" / "manifest.json").read_text())
    assert persisted == manifest


def test_select_preflight_all_fail_with_one_silent_dispatch_is_unmeasured(tmp_path):
    def reporting_partial(cells):
        report_transport_attempt("history", "ok", "initial", 1)
        return [_row(_first_cell(cells))]

    def silent_partial(cells):
        return [_row(_first_cell(cells))]

    providers = {
        "p1": _registration(reporting_partial, "p1"),
        "p2": _registration(silent_partial, "p2"),
    }
    with pytest.raises(GapError) as caught:
        select_preflight(
            [CELL_A, CELL_B],
            ["p1", "p2"],
            providers,
            work_dir=tmp_path / "work",
            cache_dir=tmp_path / "cache",
        )

    source = caught.value.manifest["source_counters"]
    assert source["attempts"] == 1
    assert source["measured"] is False
    assert source["dispatches"] == 2
    assert source["observed_dispatches"] == 1


def test_unreported_unsupported_demand_leaves_dispatch_unobserved(tmp_path):
    def unsupported_fetch(cells):
        raise UnsupportedDemand("unsupported endpoint")

    def reporting_fetch(cells):
        report_transport_attempt("history", "ok", "initial", 2)
        return [_row(cell) for cell in cells]

    providers = {
        "p1": _registration(unsupported_fetch, "p1"),
        "p2": _registration(reporting_fetch, "p2"),
    }
    _, result = select_preflight(
        [CELL_A, CELL_B],
        ["p1", "p2"],
        providers,
        work_dir=tmp_path / "work",
        cache_dir=tmp_path / "cache",
    )

    source = result.manifest["source_counters"]
    assert source["attempts"] == 1
    assert source["measured"] is False
    assert source["dispatches"] == 2
    assert source["observed_dispatches"] == 1
    assert result.manifest["host_counters"]["dispatch_attempts"] == 2
    assert result.manifest["host_counters"]["dispatch_successes"] == 1
    persisted = json.loads((tmp_path / "work" / "manifest.json").read_text())
    assert persisted == result.manifest


def test_client_construction_only_does_not_make_dispatch_observed(tmp_path):
    def construction_only(cells):
        report_live_client_construction()
        return [_row(_first_cell(cells))]

    def reporting_fetch(cells):
        report_transport_attempt("history", "ok", "initial", 1)
        return [_row(cell) for cell in cells]

    providers = {
        "p1": _registration(construction_only, "p1"),
        "p2": _registration(reporting_fetch, "p2"),
    }
    _, result = select_preflight(
        [CELL_A, CELL_B],
        ["p1", "p2"],
        providers,
        work_dir=tmp_path / "work",
        cache_dir=tmp_path / "cache",
    )

    source = result.manifest["source_counters"]
    assert source["attempts"] == 1
    assert source["live_client_constructions"] == 1
    assert source["measured"] is False
    assert source["dispatches"] == 2
    assert source["observed_dispatches"] == 1


def test_uncached_memory_source_reports_source_counters(tmp_path):
    def fetch(cells):
        report_transport_attempt("history", "ok", "initial", 2)
        report_transport_attempt("history", "failed", "retry", 2)
        report_transport_attempt("history", "ok", "retry", 2)
        return [_row(cell) for cell in cells]

    registration = _registration(fetch)
    _, result = select_preflight(
        [CELL_A, CELL_B],
        ["fixture"],
        {"fixture": registration},
        work_dir=tmp_path / "work",
        provider_settings={"fixture": {"cache": False}},
    )

    source = result.manifest["source_counters"]
    assert source["attempts"] == 3
    assert source["measured"] is True
    assert source["dispatches"] == 1
    assert source["observed_dispatches"] == 1
    assert source["by_outcome"] == {"ok": 2, "failed": 1}
    assert source["retries"] == 2
    assert source["by_endpoint"] == {"history": 3}
    assert source["batch_sizes"] == {"min": 2, "max": 2, "sum": 6}


def test_uncached_silent_and_partial_providers_per_dispatch_measured(tmp_path):
    silent = _registration(lambda cells: [_row(cell) for cell in cells], "silent")
    _, silent_result = select_preflight(
        [CELL_A],
        ["silent"],
        {"silent": silent},
        work_dir=tmp_path / "silent-work",
        cache_dir=tmp_path / "cache",
        provider_settings={"silent": {"cache": False}},
    )
    silent_source = silent_result.manifest["source_counters"]
    assert silent_source["attempts"] == 0
    assert silent_source["measured"] is False
    assert silent_source["dispatches"] == 1
    assert silent_source["observed_dispatches"] == 0

    def reporting_partial(cells):
        report_transport_attempt("history", "ok", "initial", 1)
        return [_row(_first_cell(cells))]

    providers = {
        "p1": _registration(reporting_partial, "p1"),
        "p2": _registration(lambda cells: [_row(cell) for cell in cells], "p2"),
    }
    _, mixed = select_preflight(
        [CELL_A, CELL_B],
        ["p1", "p2"],
        providers,
        work_dir=tmp_path / "mixed-work",
        provider_settings={"p1": {"cache": False}, "p2": {"cache": False}},
    )
    source = mixed.manifest["source_counters"]
    assert source["attempts"] == 1
    assert source["measured"] is False
    assert source["dispatches"] == 2
    assert source["observed_dispatches"] == 1


@pytest.mark.parametrize("p1_silent", [False, True])
def test_warm_second_provider_manifest_and_persisted_file_agree(tmp_path, p1_silent):
    cache = tmp_path / "cache"
    warm_calls = []

    def warm_fetch(cells):
        warm_calls.append(len(cells))
        return [_row(cell) for cell in cells]

    providers = {
        "p2": _registration(warm_fetch, "p2"),
    }
    _, warm_seed = select_preflight(
        [CELL_A, CELL_B],
        ["p2"],
        providers,
        work_dir=tmp_path / "seed-work",
        cache_dir=cache,
    )
    assert warm_seed.manifest["status"] == "success"
    warm_calls.clear()

    def p1_fetch(cells):
        if not p1_silent:
            report_transport_attempt("history", "ok", "initial", 1)
        return [_row(_first_cell(cells))]

    providers["p1"] = _registration(p1_fetch, "p1")
    work = tmp_path / "combined-work"
    _, result = select_preflight(
        [CELL_A, CELL_B],
        ["p1", "p2"],
        providers,
        work_dir=work,
        cache_dir=cache,
    )

    assert warm_calls == []
    source = result.manifest["source_counters"]
    assert source["attempts"] == (0 if p1_silent else 1)
    assert source["measured"] is (not p1_silent)
    assert source["dispatches"] == 1
    assert source["observed_dispatches"] == (0 if p1_silent else 1)
    persisted = json.loads((work / "manifest.json").read_text())
    assert persisted == result.manifest
    assert persisted["source_counters"] == source


def test_persist_manifest_false_never_writes_manifest_file(tmp_path):
    def reporting_partial(cells):
        report_transport_attempt("history", "ok", "initial", 1)
        return [_row(_first_cell(cells))]

    providers = {"fixture": _registration(reporting_partial)}
    work = tmp_path / "no-persist-work"
    _, result = select_preflight(
        [CELL_A],
        ["fixture"],
        providers,
        work_dir=work,
        cache_dir=tmp_path / "cache",
        persist_manifest=False,
    )
    assert result.manifest["status"] == "success"
    assert not (work / "manifest.json").exists()

    gap_work = tmp_path / "no-persist-gap-work"
    with pytest.raises(GapError) as caught:
        select_preflight(
            [CELL_A, CELL_B],
            ["fixture"],
            providers,
            work_dir=gap_work,
            cache_dir=tmp_path / "cache2",
            persist_manifest=False,
        )
    assert caught.value.manifest is not None
    assert not (gap_work / "manifest.json").exists()
    assert (work / "journal.jsonl").exists()


def _cell_keys(cells):
    return {
        (cell.capability_id, cell.day.isoformat() if cell.day else None, cell.symbol)
        for cell in cells
    }


def _manifest_gap_keys(manifest):
    return {(row["capability_id"], row["day"], row["symbol"]) for row in manifest["gaps"]}


@pytest.mark.parametrize("persist", [True, False])
def test_both_unsupported_demand_persists_summed_failure_manifest(tmp_path, persist):
    def unsupported_fetch(cells):
        raise UnsupportedDemand("unsupported")

    providers = {
        "p1": _registration(unsupported_fetch, "p1"),
        "p2": _registration(unsupported_fetch, "p2"),
    }
    work = tmp_path / "work"
    with pytest.raises(GapError) as caught:
        select_preflight(
            [CELL_A, CELL_B],
            ["p1", "p2"],
            providers,
            work_dir=work,
            cache_dir=tmp_path / "cache",
            persist_manifest=persist,
        )

    exc = caught.value
    manifest = exc.manifest
    assert manifest is not None
    assert exc.gaps == frozenset({CELL_A, CELL_B})
    assert _manifest_gap_keys(manifest) == _cell_keys(exc.gaps)
    assert manifest["status"] == "failure"
    assert manifest["host_counters"]["dispatch_attempts"] == 2
    assert manifest["host_counters"]["dispatch_successes"] == 0
    persisted_path = work / "manifest.json"
    if persist:
        assert json.loads(persisted_path.read_text()) == manifest
    else:
        assert not persisted_path.exists()


def test_mixed_cache_and_uncached_fallback_success_replaces_failure_manifest(tmp_path):
    def p1_fetch(cells):
        report_transport_attempt("history", "ok", "initial", 1)
        return [_row(_first_cell(cells))]

    def p2_fetch(cells):
        rows = []
        for cell in cells:
            row = _row(cell)
            row["close"] = 99.0
            rows.append(row)
        return rows

    providers = {
        "p1": _registration(p1_fetch, "p1"),
        "p2": _registration(p2_fetch, "p2"),
    }
    work = tmp_path / "work"
    provider_id, result = select_preflight(
        [CELL_A, CELL_B],
        ["p1", "p2"],
        providers,
        work_dir=work,
        cache_dir=tmp_path / "cache",
        provider_settings={"p2": {"cache": False}},
    )

    assert provider_id == "p2"
    assert result.manifest["status"] == "success"
    assert result.manifest["mode"] == "memory"
    assert result.manifest.get("gaps", []) == []
    assert len(result.manifest["revisions"]) == 1
    assert result.manifest["revisions"][0]["record"]["source"] == "p2"
    assert result.manifest["source_counters"]["attempts"] == 1
    persisted = json.loads((work / "manifest.json").read_text())
    assert persisted == result.manifest
    assert persisted["status"] == "success"
    assert persisted["revisions"][0]["record"]["source"] == "p2"


@pytest.mark.parametrize("persist", [True, False])
def test_mixed_cache_and_uncached_fallback_failure_consistent_gaps(tmp_path, persist):
    def p1_fetch(cells):
        return [_row(CELL_A)]

    def p2_fetch(cells):
        return [_row(CELL_B)]

    providers = {
        "p1": _registration(p1_fetch, "p1"),
        "p2": _registration(p2_fetch, "p2"),
    }
    work = tmp_path / "work"
    with pytest.raises(GapError) as caught:
        select_preflight(
            [CELL_A, CELL_B],
            ["p1", "p2"],
            providers,
            work_dir=work,
            cache_dir=tmp_path / "cache",
            persist_manifest=persist,
            provider_settings={"p2": {"cache": False}},
        )

    exc = caught.value
    assert exc.gaps == frozenset({CELL_A})
    manifest = exc.manifest
    assert manifest is not None
    assert manifest["status"] == "failure"
    assert _manifest_gap_keys(manifest) == _cell_keys(exc.gaps)
    assert manifest["revisions"] == []
    assert manifest["source"] == "p2"
    assert manifest["mode"] == "memory"
    assert manifest["read_policy"] == "memory"
    assert manifest["cache"]["effective"] is False
    persisted_path = work / "manifest.json"
    if persist:
        assert json.loads(persisted_path.read_text()) == manifest
    else:
        assert not persisted_path.exists()


def test_pure_uncached_gap_failure_writes_no_manifest_by_default(tmp_path):
    def fetch(cells):
        report_transport_attempt("history", "ok", "initial", 2)
        return [_row(CELL_B)]

    registration = _registration(fetch, "p2")
    work = tmp_path / "work"
    with pytest.raises(GapError) as caught:
        select_preflight(
            [CELL_A, CELL_B],
            ["p2"],
            {"p2": registration},
            work_dir=work,
            cache_dir=tmp_path / "cache",
            provider_settings={"p2": {"cache": False}},
        )

    exc = caught.value
    assert exc.gaps == frozenset({CELL_A})
    manifest = exc.manifest
    assert manifest is not None
    assert manifest["status"] == "failure"
    assert manifest["source"] == "p2"
    assert manifest["mode"] == "memory"
    assert manifest["source_counters"]["attempts"] == 1
    assert _manifest_gap_keys(manifest) == _cell_keys(exc.gaps)
    assert not work.exists()
