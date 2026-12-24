import json
from datetime import date
from pathlib import Path

import pytest

from joseph_dal.batch import select_preflight
from joseph_dal.counters import report_live_client_construction, report_transport_attempt
from joseph_dal.coverage import CoverageCell
from joseph_dal.preflight import GapError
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


def _setup(monkeypatch):
    hooks = {"clients": 0, "activations": 0}

    def fetch(cells):
        hooks["clients"] += 1
        report_live_client_construction()
        report_transport_attempt("history", "ok", "initial", len(cells))
        return [_row(cell) for cell in cells]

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
        provider_id="fixture",
        capability_id="spot-bar",
        fields=("close", "amount"),
        pit_fields=("close",),
        cell_key=lambda row: CoverageCell(
            "spot-bar", date.fromisoformat(row["day"]), row["symbol"]
        ),
        fetch=fetch,
    )
    registration = register_row_provider(spec, registry=registry)
    real_activate = type(registration).activate

    def activate(self, read_policy):
        hooks["activations"] += 1
        return real_activate(self, read_policy)

    monkeypatch.setattr(type(registration), "activate", activate)
    providers = {"fixture": registration}
    return hooks, providers


def _assert_zero_live(manifest: dict, hooks: dict, policy: str, baseline: dict) -> None:
    source = manifest["source_counters"]
    assert source["live_client_constructions"] == 0
    assert source["attempts"] == 0
    assert source["dispatches"] == 0
    assert source["observed_dispatches"] == 0
    assert source["measured"] is True
    assert source["by_outcome"] == {"ok": 0, "failed": 0}
    assert source["by_endpoint"] == {}
    assert source["batch_sizes"] == {"min": 0, "max": 0, "sum": 0}
    assert manifest["host_counters"]["constructor_attempts"] == 0
    assert manifest["host_counters"]["constructor_successes"] == 0
    assert manifest["host_counters"]["dispatch_attempts"] == 0
    assert manifest["host_counters"]["dispatch_successes"] == 0
    assert manifest["read_policy"] == policy
    assert hooks == baseline


def test_pinned_strict_local_and_warm_local_first_construct_no_client(tmp_path, monkeypatch):
    hooks, providers = _setup(monkeypatch)
    cache = tmp_path / "cache"

    cold_id, cold = select_preflight(
        [CELL_A, CELL_B],
        ["fixture"],
        providers,
        work_dir=tmp_path / "cold-work",
        cache_dir=cache,
    )
    assert cold.manifest["status"] == "success"
    assert cold.manifest["source_counters"]["attempts"] == 1
    assert hooks["clients"] == 1
    baseline = dict(hooks)

    roots = tuple(Path(row["root"]) for row in cold.manifest["revisions"])
    _, pinned = select_preflight(
        [CELL_A, CELL_B],
        ["fixture"],
        providers,
        work_dir=tmp_path / "pinned-work",
        revisions=roots,
    )
    assert pinned.manifest["status"] == "success"
    assert pinned.manifest["strict_local_zero_host_live"] is True
    _assert_zero_live(pinned.manifest, hooks, "strict_local", baseline)

    warm_id, warm = select_preflight(
        [CELL_A, CELL_B],
        [cold_id],
        providers,
        work_dir=tmp_path / "warm-work",
        cache_dir=cache,
    )
    assert warm_id == cold_id
    assert warm.manifest["status"] == "success"
    _assert_zero_live(warm.manifest, hooks, "local_first", baseline)


def test_pinned_strict_local_gap_fails_without_client_construction(tmp_path, monkeypatch):
    hooks, providers = _setup(monkeypatch)
    cache = tmp_path / "cache"

    _, partial_seed = select_preflight(
        [CELL_A],
        ["fixture"],
        providers,
        work_dir=tmp_path / "seed-work",
        cache_dir=cache,
    )
    assert partial_seed.manifest["status"] == "success"
    root = Path(partial_seed.manifest["revisions"][0]["root"])
    baseline = dict(hooks)

    work = tmp_path / "strict-gap-work"
    with pytest.raises(GapError) as caught:
        select_preflight(
            [CELL_A, CELL_B],
            ["fixture"],
            providers,
            work_dir=work,
            revisions=(root,),
        )

    exc = caught.value
    assert exc.gaps == frozenset({CELL_B})
    assert exc.manifest["status"] == "failure"
    assert exc.manifest["strict_local_zero_host_live"] is None
    _assert_zero_live(exc.manifest, hooks, "strict_local", baseline)
    persisted = json.loads((work / "manifest.json").read_text())
    assert persisted["status"] == "failure"
    assert persisted["source_counters"]["attempts"] == 0
    assert persisted["source_counters"]["live_client_constructions"] == 0
