import json
import os
from dataclasses import replace
from datetime import date, timedelta
from hashlib import sha256
from shutil import copytree

import pytest
import test_lake_research_sessions as fixture
from joseph_dal_lake import LakeLibrary, backfill, leaf_relative_path
from test_catalog_members_evidence import CELL, STAMP
from test_catalog_members_evidence import (
    test_empty_research_snapshot_remains_a_proven_empty_partition as make_empty,
)

from joseph_dal import AdmissionContext, AdmissionRequest
from joseph_dal.coverage import CoverageCell
from joseph_dal.lake_snapshot import current_snapshot, read_snapshot
from joseph_dal.row_provider import RowProviderSpec
from joseph_dal.row_registration import register_row_provider
from joseph_dal.schemas import default_registry


def place(root, tmp_path, market):
    lib = LakeLibrary(tmp_path / "library")
    relative = leaf_relative_path("example", market, "CFFEX", "future-contract-catalog")
    leaf = lib.root / relative
    leaf.parent.mkdir(parents=True)
    copytree(root, leaf)
    return lib, relative, leaf


def test_empty_registration_requires_cutoff_and_proof(tmp_path):
    source = tmp_path / "source"
    source.mkdir()
    make_empty(source)
    lib, relative, leaf = place(source, tmp_path, "test")
    pin = current_snapshot(leaf)
    with pytest.raises(ValueError):
        lib.register_leaf(relative, source_family="example", market="test", exchange="CFFEX")
    with pytest.raises(ValueError):
        lib.register_leaf(
            relative,
            source_family="example",
            market="test",
            exchange="CFFEX",
            research_catalog_cutoff=STAMP - timedelta(seconds=1),
        )
    reg = lib.register_leaf(
        relative,
        source_family="example",
        market="test",
        exchange="CFFEX",
        research_catalog_cutoff=STAMP,
    )
    assert reg.pin == pin and read_snapshot(leaf, pin, [CELL], research_catalog_cutoff=STAMP) == []
    assert lib.discover(capability=CELL.capability_id, current_only=True)[0].pin == pin
    assert lib.rebuild_index() == 1
    with pytest.raises(ValueError):
        read_snapshot(leaf, pin, [CELL])
    doc = json.loads((leaf / f"{pin}.json").read_text())
    item = doc["batches"][0]["manifest"]["chunks"][0]["revisions"][0]
    (leaf / item["root"] / "catalog-members.json").write_text("{}")
    from joseph_dal import lake_snapshot

    lake_snapshot._clear_snapshot_pure_cache()
    lake_snapshot._clear_identity_cache()
    with pytest.raises(ValueError):
        lib.register_leaf(
            relative,
            source_family="example",
            market="test",
            exchange="CFFEX",
            research_catalog_cutoff=STAMP,
        )
    with pytest.raises(ValueError):
        lib.rebuild_index()
    assert current_snapshot(leaf) == pin


@pytest.mark.parametrize("resume", [False, True])
def test_research_parent_backfill_preserves_scope_and_pin(tmp_path, monkeypatch, resume):
    old_base = tmp_path / "old"
    old_base.mkdir()
    old_root, old_pin, old_clocks = fixture.research_snapshot(old_base)
    lib, relative, leaf = place(old_root, tmp_path, "example")
    first_days = fixture.DAYS
    cap = "future-contract-catalog"
    old_cells = frozenset(CoverageCell(cap, d, fixture.PRODUCT) for d in first_days)
    lib.register_leaf(
        relative,
        source_family="example",
        market="example",
        exchange="CFFEX",
        research_catalog_cutoff=old_clocks[first_days[-1]],
    )
    new_days = (date(2024, 2, 1), date(2024, 2, 2))
    monkeypatch.setattr(fixture, "DAYS", new_days)
    new_base = tmp_path / "new"
    new_base.mkdir()
    new_root, _, clocks = fixture.research_snapshot(new_base)
    new_cells = frozenset(CoverageCell(cap, d, fixture.PRODUCT) for d in new_days)
    cutoff = clocks[new_days[-1]]
    request = {
        "source_family": "example",
        "market": "example",
        "exchange": "CFFEX",
        "source": "research-fixture",
        "provider": "research-fixture",
        "capability": cap,
        "cells": [
            {"capability_id": c.capability_id, "day": c.day.isoformat(), "symbol": c.symbol}
            for c in sorted(new_cells, key=lambda x: x.day)
        ],
        "timezone": "UTC",
        "units": "fraction",
        "transform": "v1",
        "symbol_mapping": "identity",
        "research_catalog_cutoff": cutoff.isoformat(),
    }
    schema = default_registry().for_capability(cap)

    def forbidden_fetch(_):
        raise AssertionError("research retry must stay offline")

    catalog = register_row_provider(
        RowProviderSpec(
            "research-fixture",
            cap,
            schema.fields,
            schema.pit_fields,
            lambda row: CoverageCell(cap, row["day"], row["product"]),
            forbidden_fetch,
        ),
        registry=default_registry(),
        transports=("file",),
    )
    calendar = fixture.calendar_provider()
    providers = fixture.providers_map(calendar) | {catalog.provider_id: catalog}
    calendar_cells = {CoverageCell("trading-calendar", d, None) for d in new_days}
    _, cal = fixture.select_preflight(
        calendar_cells, ["fixture-cal"], providers, work_dir=tmp_path / "fixed-cal"
    )
    fixed = AdmissionRequest(
        demands={cap: new_cells},
        sources={cap: [catalog.provider_id], "trading-calendar": ["fixture-cal"]},
        providers=providers,
        revisions={
            cap: next((new_root / "source").iterdir()),
            "trading-calendar": cal.revisions[0].revision._root,
        },
        work_dir=tmp_path / "fixed-work",
        read_policy="strict_local",
        context=AdmissionContext(cutoff=cutoff),
        research_catalog_cutoff=cutoff,
    )
    request["dal"] = {"sources": {"trading-calendar": ["fixture-cal"]}}
    acquisition_log = tmp_path / "acquisition.json"
    request["acquisition_log"] = str(acquisition_log)
    with pytest.raises(ValueError):
        backfill.plan(lib, dict(request, research_catalog_cutoff=None))
    early = dict(
        request,
        research_catalog_cutoff=(old_clocks[first_days[0]] - timedelta(seconds=1)).isoformat(),
    )
    with pytest.raises(ValueError):
        backfill.plan(lib, early, research_request=fixed)
    planned = backfill.plan(lib, request, research_request=fixed)
    assert planned["parent"] == old_pin and len(planned["batches"]) == 1
    assert (
        backfill.execute(lib, planned, strict_local=True, research_request=fixed)["missing"]
        == planned["batches"]
    )
    with pytest.raises(PermissionError):
        backfill.execute(lib, planned, research_request=fixed)
    batch = planned["batches"][0]
    batch_root = (
        leaf
        / "_backfill"
        / sha256(backfill._encoded(planned)).hexdigest()
        / sha256(backfill._encoded(batch)).hexdigest()
    )
    if resume:
        batch_root.parent.mkdir(parents=True)
        copytree(new_root, batch_root)
    changed = replace(
        fixed, revisions=dict(fixed.revisions) | {cap: next((old_root / "source").iterdir())}
    )
    missing = replace(fixed, demands={cap: {next(iter(new_cells))}})
    missing_record = replace(fixed, expected_records={cap: tmp_path / "missing-record"})
    _, partial_cal = fixture.select_preflight(
        {CoverageCell("trading-calendar", new_days[0], None)},
        ["fixture-cal"],
        providers,
        work_dir=tmp_path / "partial-calendar",
        cache_dir=tmp_path / "partial-calendar-cache",
    )
    holiday = fixture.calendar_provider(holidays={new_days[0]})
    holiday_providers = fixture.providers_map(holiday) | {catalog.provider_id: catalog}
    _, holiday_cal = fixture.select_preflight(
        calendar_cells,
        ["fixture-cal"],
        holiday_providers,
        work_dir=tmp_path / "holiday-calendar",
        cache_dir=tmp_path / "holiday-cache",
    )
    holiday_fixed = replace(
        fixed,
        providers=holiday_providers,
        revisions=dict(fixed.revisions)
        | {"trading-calendar": holiday_cal.revisions[0].revision._root},
    )
    wrong_calendar = replace(
        fixed,
        revisions=dict(fixed.revisions)
        | {"trading-calendar": partial_cal.revisions[0].revision._root},
    )
    for invalid in (changed, missing, missing_record, wrong_calendar, holiday_fixed):
        with pytest.raises(ValueError):
            backfill.execute(
                lib, planned, authorize=True, authorized_target=leaf, research_request=invalid
            )
        assert current_snapshot(leaf) == old_pin
    if not resume:
        batch_root.mkdir(parents=True)
        outside = tmp_path / "outside"
        outside.mkdir()
        marker = outside / "marker"
        marker.write_text("untouched")
        (batch_root / "export").symlink_to(outside, target_is_directory=True)
        with pytest.raises(ValueError):
            backfill.execute(
                lib, planned, authorize=True, authorized_target=leaf, research_request=fixed
            )
        assert marker.read_text() == "untouched" and current_snapshot(leaf) == old_pin
        (batch_root / "export").unlink()
        legacy = batch_root / "export" / "_fixed"
        legacy.mkdir(parents=True)
        os.link(marker, legacy / "old-input")
        with pytest.raises(ValueError, match="acquisition evidence"):
            backfill.execute(
                lib, planned, authorize=True, authorized_target=leaf, research_request=fixed
            )
        assert current_snapshot(leaf) == old_pin
        manifest = json.loads((new_root / f"{current_snapshot(new_root)}.json").read_text())
        acquisition_log.write_text(json.dumps(manifest["batches"][0]["fetched_at"]))
    outcome = backfill.execute(
        lib, planned, authorize=True, authorized_target=leaf, research_request=fixed
    )
    if not resume:
        assert marker.read_text() == "untouched"
    new_pin = outcome["pin"]
    assert new_pin != old_pin and current_snapshot(leaf) == new_pin
    assert (
        len(
            read_snapshot(
                leaf, old_pin, old_cells, research_catalog_cutoff=old_clocks[first_days[-1]]
            )
        )
        == 2
    )
    assert (
        len(read_snapshot(leaf, new_pin, old_cells | new_cells, research_catalog_cutoff=cutoff))
        == 4
    )
    assert {r.pin for r in lib.discover(capability=cap)} == {old_pin, new_pin}
    assert [r.pin for r in lib.discover(capability=cap, current_only=True)] == [new_pin]
    assert lib.rebuild_index() == 2
    with pytest.raises(ValueError):
        backfill.execute(
            lib, planned, authorize=True, authorized_target=leaf, research_request=fixed
        )
