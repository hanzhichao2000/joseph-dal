from datetime import date

import pytest
from joseph_dal_lake import LakeLibrary, backfill
from test_export import calendar_provider, make_row_provider, providers_map
from test_lake_local import D1, demand_for, make_batch, policy

from joseph_dal.lake_snapshot import read_snapshot


def test_target_authorization_resume_and_old_pin(tmp_path, monkeypatch):
    lib = LakeLibrary(tmp_path)
    leaf = tmp_path / "alpha/CN/SSE/spot-bar"
    prior = make_batch(leaf, "prior", [D1])
    old = lib.publish(
        "alpha", "CN", "SSE", [prior], demand_for("spot-bar", [D1]), cutover=policy([D1])
    )
    days = [date(2024, 1, 30), date(2024, 2, 1)]
    request = {
        "source_family": "alpha",
        "market": "CN",
        "exchange": "SSE",
        "source": "alpha-v1",
        "provider": "alpha-v1",
        "capability": "spot-bar",
        "cells": [
            {"capability_id": "spot-bar", "day": d.isoformat(), "symbol": "AAA", "interval": None}
            for d in days
        ],
        "timezone": "UTC",
        "units": "fraction",
        "transform": "v1",
        "symbol_mapping": "identity",
        "dal": {"sources": {"trading-calendar": ["fixture-cal"]}},
    }
    planned = backfill.plan(lib, request)
    calls = []
    monkeypatch.setattr(
        backfill,
        "discover_export_providers",
        lambda *a, **kw: providers_map(
            calendar_provider(), make_row_provider("alpha-v1", "spot-bar")
        ),
    )
    original = backfill.export_window

    def interrupted(*args, **kwargs):
        calls.append(kwargs["start"])
        if len(calls) == 2:
            raise RuntimeError("interrupt")
        return original(*args, **kwargs)

    monkeypatch.setattr(backfill, "export_window", interrupted)
    assert backfill.execute(lib, planned, strict_local=True)["missing"] == planned["batches"]
    for target in (None, tmp_path / "wrong"):
        with pytest.raises(PermissionError, match="exact target"):
            backfill.execute(lib, planned, authorize=True, authorized_target=target)
    assert calls == []
    with pytest.raises(RuntimeError, match="interrupt"):
        backfill.execute(lib, planned, authorize=True, authorized_target=leaf)
    result = backfill.execute(lib, planned, authorize=True, authorized_target=leaf)
    assert calls == [days[0], days[1], days[1]]
    assert {row["day"] for row in read_snapshot(leaf, old.pin, demand_for("spot-bar", [D1]))} == {
        D1
    }
    assert {
        row["day"]
        for row in read_snapshot(leaf, result["pin"], demand_for("spot-bar", [D1, *days]))
    } == {D1, *days}
    complete = backfill.plan(lib, request)
    assert result["production"]["qualification"] == "unknown"
    assert len(result["production"]["current_export"]["observed_revisions"]) == 1
    reused = backfill.execute(lib, complete)
    assert reused["pin"] == result["pin"]
    assert reused["production"] == old.production
    assert "current_export" not in reused["production"]
    assert len(calls) == 3


def test_one_step_ingest_and_read_only_preflight(tmp_path, monkeypatch, capsys):
    import json

    from joseph_dal_lake.library import main

    from joseph_dal import lake_snapshot

    root = tmp_path / "library"
    root.mkdir()
    leaf = root / "alpha/CN/SSE/spot-bar"
    request = tmp_path / "request.json"
    request.write_text(
        json.dumps(
            {
                "source_family": "alpha",
                "market": "CN",
                "exchange": "SSE",
                "source": "alpha-v1",
                "provider": "alpha-v1",
                "capability": "spot-bar",
                "cells": [{"capability_id": "spot-bar", "day": D1.isoformat(), "symbol": "AAA"}],
                "timezone": "UTC",
                "units": "fraction",
                "transform": "v1",
                "symbol_mapping": "identity",
                "dal": {"sources": {"trading-calendar": ["fixture-cal"]}},
            }
        )
    )
    calls = []

    def providers(*a, **kw):
        calls.append(1)
        return providers_map(calendar_provider(), make_row_provider("alpha-v1", "spot-bar"))

    monkeypatch.setattr(backfill, "discover_export_providers", providers)
    check = [str(root), "preflight", str(request)]
    run = [str(root), "ingest", str(request), "--authorize-acquisition", "--authorize-target"]
    assert main(check) == 2
    preview = json.loads(capsys.readouterr().out)
    assert preview["target"] == str(leaf) and preview["missing"] and preview["pin"] is None
    assert preview["production"]["qualification"] == "unknown"
    assert not list(root.iterdir()) and not calls
    with monkeypatch.context() as patch:
        patch.setattr(lake_snapshot, "_snapshot_inputs", lambda root, pin, scope: None)
        with pytest.raises(TypeError, match="research_catalog_cutoff"):
            main([*run, str(leaf)])
    assert main([*run, str(root)]) == 1
    assert "exact target" in capsys.readouterr().err
    bad = tmp_path / "bad.json"
    bad.write_text("[]")
    assert main([str(root), "preflight", str(bad)]) == 1
    assert "JSON object" in capsys.readouterr().err
    assert not calls and not leaf.exists()
    with monkeypatch.context() as patch:
        patch.setattr(backfill, "export_window", lambda provider, capability: None)
        fixed = tmp_path / "fixed.json"
        fixed.write_text(json.dumps({**json.loads(request.read_text()), "fixed_calendar": ["cal"]}))
        assert main([str(root), "preflight", str(fixed)]) == 1
        assert "fixed_calendar" in capsys.readouterr().err
    assert not calls and not leaf.exists()
    export = backfill.export_window

    def legacy_export(*args, **kwargs):
        assert "fixed_calendar" not in kwargs
        return export(*args, **kwargs)

    monkeypatch.setattr(backfill, "export_window", legacy_export)
    assert main([*run, str(leaf)]) == 0
    result = json.loads(capsys.readouterr().out)
    assert result["pin"] and not result["missing"] and len(calls) == 1
    assert result["production"]["qualification"] == "unknown"
    assert result["production"]["current_export"]["entry_point"] is None
    for args in (check, [*run, str(leaf)]):
        assert main(args) == 0
        assert json.loads(capsys.readouterr().out)["pin"] == result["pin"]
        assert len(calls) == 1
    assert len(read_snapshot(leaf, result["pin"], demand_for("spot-bar", [D1]))) == 1


def test_native_registration_cannot_certify_writer(tmp_path):
    from joseph_dal.lake_snapshot import publish_snapshot

    lib = LakeLibrary(tmp_path)
    leaf = tmp_path / "alpha/CN/SSE/spot-bar"
    scope = demand_for("spot-bar", [D1])
    item = make_batch(leaf, "local", [D1])
    pin = publish_snapshot(leaf, [item], scope, cutover=policy([D1]), parent=None)
    reg = lib.register_leaf(
        leaf,
        source_family="alpha",
        market="CN",
        exchange="SSE",
        acquisition_origin="native_download",
    )
    assert lib.discover(acquisition_origin="native_download") == [reg]
    assert read_snapshot(leaf, pin, scope)[0]["day"] == D1
    assert "production" not in reg.to_record()
    assert reg.production == {
        "qualification": "unknown",
        "writer": "unknown",
        "raw_request": "unknown",
        "raw_response": "unknown",
        "quality": "unknown",
    }


def _installed(monkeypatch, tmp_path, module_name, handle, version="1"):
    import sys
    from types import ModuleType

    module = ModuleType(module_name)
    module.rows = handle.registration.provider.row_spec
    module.DAL_PROVIDERS = {handle.provider_id: module.rows}
    monkeypatch.setitem(sys.modules, module_name, module)
    meta = tmp_path / f"{module_name}-1.dist-info"
    meta.mkdir()
    metadata = f"Name: {module_name}\n" + (f"Version: {version}\n" if version else "")
    (meta / "METADATA").write_text(metadata)
    (meta / "entry_points.txt").write_text(
        f"[joseph_dal.providers]\n{handle.provider_id} = {module_name}:rows\n"
    )


def _run_export(tmp_path, monkeypatch, bars, version="1"):
    monkeypatch.syspath_prepend(str(tmp_path))
    _installed(monkeypatch, tmp_path, "sample_plugin", bars, version)
    _installed(monkeypatch, tmp_path, "sample_dates", calendar_provider())
    lib = LakeLibrary(tmp_path / "lake")
    request = {
        "source_family": "alpha",
        "market": "CN",
        "exchange": "SSE",
        "source": "alpha-v1",
        "provider": "fixture-bars",
        "capability": "spot-bar",
        "cells": [{"capability_id": "spot-bar", "day": D1.isoformat(), "symbol": "AAA"}],
        "timezone": "UTC",
        "units": "fraction",
        "transform": "v1",
        "symbol_mapping": "identity",
        "dal": {"sources": {"trading-calendar": ["fixture-cal"]}},
    }
    return backfill.execute(
        lib,
        backfill.plan(lib, request),
        authorize=True,
        authorized_target=backfill.target_leaf(lib, request),
    )


@pytest.mark.parametrize("version", ["1", None])
def test_production_discovery_reports_only_observed_evidence(tmp_path, monkeypatch, version):
    bars = make_row_provider("fixture-bars", "spot-bar", source_identity="alpha-v1")
    result = _run_export(tmp_path, monkeypatch, bars, version)
    assert result["pin"] and bars.calls
    report = result["production"]
    assert report["qualification"] == report["writer"] == "unknown"
    assert report["raw_request"] == report["raw_response"] == report["quality"] == "unknown"
    current = report["current_export"]
    assert current["provider"] == "fixture-bars" and current["source"] == "alpha-v1"
    assert current["capability"] == "spot-bar"
    assert len(current["observed_revisions"]) == 1
    batch = current["batches"][0]
    assert batch["start"] == batch["end"] == D1.isoformat()
    assert len(batch["scope_sha256"]) == 64
    assert batch["observed_revisions"] == current["observed_revisions"]
    batch_roots = list(tmp_path.rglob("_backfill/*/*/CURRENT"))
    assert len(batch_roots) == 1
    assert batch_roots[0].parent.name == batch["scope_sha256"]
    assert batch_roots[0].read_text().strip() == batch["snapshot_pin"]
    assert "AAA" not in str(batch)
    if version:
        assert current["entry_point"] == [
            "sample_plugin",
            version,
            "joseph_dal.providers",
            "fixture-bars",
            "sample_plugin:rows",
        ]
    else:
        assert current["entry_point"] is None


def test_same_name_different_registration_refused(tmp_path, monkeypatch):
    import sys

    from joseph_dal import export
    from joseph_dal.exceptions import ProviderDiscoveryError

    bars = make_row_provider("fixture-bars", "spot-bar", source_identity="alpha-v1")
    other = make_row_provider("fixture-bars", "spot-bar", source_identity="alpha-v1")
    load = export._load_entry_point

    def replace_registration(ep):
        loaded = load(ep)
        if ep.name == "fixture-bars":
            sys.modules[ep.module].DAL_PROVIDERS[ep.name] = other.registration.provider.row_spec
        return loaded

    monkeypatch.setattr(export, "_load_entry_point", replace_registration)
    with pytest.raises(ProviderDiscoveryError, match="differs from provider registration"):
        _run_export(tmp_path, monkeypatch, bars)
    assert not bars.calls and not other.calls and not list(tmp_path.rglob("CURRENT"))


def test_ambiguous_writer_rejected_before_loading(tmp_path, monkeypatch):
    from joseph_dal import export
    from joseph_dal.exceptions import ProviderDiscoveryError

    other = make_row_provider("fixture-bars", "spot-bar", source_identity="alpha-v1")
    _installed(monkeypatch, tmp_path, "other_plugin", other, "2")
    loads = []
    load = export._load_entry_point
    monkeypatch.setattr(export, "_load_entry_point", lambda ep: loads.append(ep.name) or load(ep))
    bars = make_row_provider("fixture-bars", "spot-bar", source_identity="alpha-v1")
    with pytest.raises(ProviderDiscoveryError, match="expected one installed provider"):
        _run_export(tmp_path, monkeypatch, bars)
    assert not loads and not list(tmp_path.rglob("CURRENT"))


@pytest.mark.parametrize(
    "capability, source", [("spot-bar", "other"), ("execution-costs", "alpha-v1")]
)
def test_writer_mismatch_before_export(tmp_path, monkeypatch, capability, source):
    bars = make_row_provider("fixture-bars", capability, source_identity=source)
    with pytest.raises(ValueError, match="writer declaration") as error:
        _run_export(tmp_path, monkeypatch, bars)
    assert ("source" if source == "other" else "capability") in str(error.value)
    assert "alpha-v1" not in str(error.value) and "other" not in str(error.value)
    assert not bars.calls and not list(tmp_path.rglob("CURRENT"))


def test_export_cannot_substitute_provider(tmp_path, monkeypatch):
    bars = make_row_provider("fixture-bars", "spot-bar", source_identity="alpha-v1")
    original = backfill.export_window

    def substitute(*args, **kwargs):
        return dict(original(*args, **kwargs), provider="other-provider")

    monkeypatch.setattr(backfill, "export_window", substitute)
    with pytest.raises(ValueError, match="export writer"):
        _run_export(tmp_path, monkeypatch, bars)
    assert not list(tmp_path.rglob("CURRENT"))


def test_observed_minute_quality_warning_and_missing_evidence(caplog):
    from datetime import UTC, datetime, timedelta

    start = datetime(2024, 2, 1, 13, 1, tzinfo=UTC)
    request = {"capability": "future-bar-minute", "interval": 1, "timezone": "UTC"}
    rows = [
        {
            "day": start.date(),
            "symbol": s,
            "instrument": s,
            "interval": 1,
            "bar_timestamp": start + timedelta(minutes=i),
            "close": 10.0,
            "volume": 1 if i < 64 else 0,
        }
        for s in ("A", "B", "C", "D")
        for i in range(120)
    ]
    backfill._quality_finish(rows, request, "pin-123")
    assert len(caplog.records) == 1
    assert "14:05:00+00:00" in caplog.text and "15:00:00+00:00" in caplog.text
    assert "pin-123" in caplog.text and "224" in caplog.text
    caplog.clear()
    backfill._quality_finish(rows[:240], request, "two-legs")
    assert len(caplog.records) == 1 and "112" in caplog.text
    caplog.clear()
    active = [{**r, "volume": 1} if r["symbol"] == "C" else r for r in rows[:360]]
    backfill._quality_finish(active, request, "one-active")
    assert not caplog.records
    normal = [{**r, "volume": 1} for r in rows]
    backfill._quality_finish(normal, request, "pin")
    assert not caplog.records
    # A missing bar on one leg divides the otherwise flat sequence into runs under five.
    short = [r for r in rows if r["bar_timestamp"] < start + timedelta(minutes=9)]
    short = [
        {**r, "volume": 0}
        for r in short
        if not (r["symbol"] == "A" and r["bar_timestamp"] == start + timedelta(minutes=4))
    ]
    backfill._quality_finish(short, request, "pin")
    assert not caplog.records
    backfill._quality_finish([r for r in rows if r["symbol"] == "A"], request, "pin")
    assert not caplog.records
    # A lunch break never joins two short runs.
    lunch = [r for r in rows if r["bar_timestamp"] < start + timedelta(minutes=4)]
    lunch += [{**r, "bar_timestamp": r["bar_timestamp"] + timedelta(hours=2)} for r in lunch]
    backfill._quality_finish([{**r, "volume": 0} for r in lunch], request, "pin")
    assert not caplog.records


def test_quality_diagnostic_failure_is_nonblocking(monkeypatch):
    def fail(*args):
        raise RuntimeError("diagnostic failure")

    monkeypatch.setattr(backfill, "_quality_warning", fail)
    monkeypatch.setattr(backfill._LOG, "warning", fail)
    backfill._quality_finish([], {}, "pin")


def _rebuild_request():
    return {
        "source_family": "alpha",
        "market": "CN",
        "exchange": "SSE",
        "source": "alpha-v1",
        "provider": "alpha-v1",
        "capability": "spot-bar",
        "cells": [{"capability_id": "spot-bar", "day": D1.isoformat(), "symbol": "AAA"}],
        "timezone": "UTC",
        "units": "fraction",
        "transform": "v1",
        "symbol_mapping": "identity",
        "dal": {"sources": {"trading-calendar": ["fixture-cal"]}},
    }


def test_explicit_rebuild_keeps_old_pin_and_rejects_partial_revision(tmp_path):
    from joseph_dal_lake.backfill import _rebuild

    lib = LakeLibrary(tmp_path)
    leaf = tmp_path / "alpha/CN/SSE/spot-bar"
    d2 = date(2024, 1, 30)
    first = make_batch(leaf, "first", [D1], price=10)
    second = make_batch(leaf, "second", [d2], price=11)
    old = lib.publish(
        "alpha",
        "CN",
        "SSE",
        [first, second],
        demand_for("spot-bar", [D1, d2]),
        cutover=policy([D1, d2]),
    )
    request = _rebuild_request()
    request["dal"]["providers"] = {
        "alpha-v1": {"cache": True, "location": first.manifest["effective_location"]}
    }
    provider = make_row_provider("alpha-v1", "spot-bar")
    provider.prices["value"] = 20
    providers = providers_map(calendar_provider(), provider)
    result = _rebuild(
        lib, request, parent=old.pin, providers=providers, authorize=True, authorized_target=leaf
    )
    old_rows = read_snapshot(leaf, old.pin, demand_for("spot-bar", [D1, d2]))
    new_rows = read_snapshot(leaf, result["pin"], demand_for("spot-bar", [D1, d2]))
    assert [r["close"] for r in old_rows] == [39, 41]
    assert [r["close"] for r in new_rows] == [49, 41]
    assert len(provider.calls) == 1

    other = LakeLibrary(tmp_path / "other")
    other_leaf = other.root / "alpha/CN/SSE/spot-bar"
    multi = make_batch(other_leaf, "multi", [D1, d2])
    prior = other.publish(
        "alpha", "CN", "SSE", [multi], demand_for("spot-bar", [D1, d2]), cutover=policy([D1, d2])
    )
    with pytest.raises(ValueError, match="complete revision scope"):
        _rebuild(
            other,
            request,
            parent=prior.pin,
            providers=providers,
            authorize=True,
            authorized_target=other_leaf,
        )
    assert len(provider.calls) == 1


def test_rebuild_reports_current_when_registration_fails(tmp_path, monkeypatch):
    from joseph_dal_lake.backfill import RebuildError, _rebuild

    from joseph_dal.lake_snapshot import current_snapshot

    lib = LakeLibrary(tmp_path)
    leaf = tmp_path / "alpha/CN/SSE/spot-bar"
    batch = make_batch(leaf, "old", [D1])
    old = lib.publish(
        "alpha", "CN", "SSE", [batch], demand_for("spot-bar", [D1]), cutover=policy([D1])
    )
    request = _rebuild_request()
    provider = make_row_provider("alpha-v1", "spot-bar")
    provider.prices["value"] = 20

    def fail(*args, **kwargs):
        raise RuntimeError("injected registration failure")

    monkeypatch.setattr(lib, "_write_record", fail)
    with pytest.raises(RebuildError) as exc:
        _rebuild(
            lib,
            request,
            parent=old.pin,
            providers=providers_map(calendar_provider(), provider),
            authorize=True,
            authorized_target=leaf,
        )
    assert exc.value.stage == "publish or register"
    assert exc.value.observed_current == current_snapshot(leaf)
    assert exc.value.observed_current != old.pin
    assert read_snapshot(leaf, old.pin, demand_for("spot-bar", [D1]))[0]["close"] == 39
    assert (
        read_snapshot(leaf, exc.value.observed_current, demand_for("spot-bar", [D1]))[0]["close"]
        == 49
    )


def test_controlled_catalog_checks_evidence_before_coverage(tmp_path, monkeypatch):
    import json
    from hashlib import sha256

    cap = "future-contract-catalog"
    lib = LakeLibrary(tmp_path)
    leaf = tmp_path / "alpha/CN/CFFEX" / cap

    def fetch(cells):
        calls.append(cells)
        return [
            {
                "day": c.day.isoformat(),
                "product": c.symbol,
                "symbol": c.symbol,
                "listing_date": f"2023-01-0{len(calls)}",
                "maturity_date": "2025-01-01",
                "known_at": f"{c.day}T00:00:00+00:00",
            }
            for c in cells
        ]

    calls = []
    writer = make_row_provider("catalog", cap, fetch=fetch)
    layout = {"timezone": "UTC", "units": "points", "transform": "identity", "symbol_mapping": "v1"}
    entry = {"day": D1.isoformat(), "product": "CFFEX.IF", "value": 1}
    evidence = {"version": 1, "rules": {"layout": layout}, "scopes": [entry]}
    request = {
        "source_family": "alpha",
        "market": "CN",
        "exchange": "CFFEX",
        "capability": cap,
        "cells": [{"capability_id": cap, "day": D1.isoformat(), "symbol": "CFFEX.IF"}],
        "dal": {"sources": {"trading-calendar": ["fixture-cal"]}},
        **layout,
    }

    def prepare(path, digest):
        if path is not None:
            assert sha256(path.read_bytes()).hexdigest() == digest
        return writer.registration, json.dumps(evidence).encode()

    def run(old=None, mode="append", target=leaf, **changes):
        return backfill.produce_catalog(
            lib,
            {**request, **changes},
            prepare=prepare,
            providers=providers_map(calendar_provider()),
            parent=old["pin"] if old else None,
            parent_evidence_sha256=old["evidence_sha256"] if old else None,
            mode=mode,
            authorize=True,
            authorized_target=target,
        )

    with pytest.raises(PermissionError):
        run(target=tmp_path)
    for field in ("units", "symbol_mapping", "source_units"):
        with pytest.raises(ValueError, match="layout"):
            run(**{field: "other"})
    assert not calls
    old = run()
    assert run(old)["pin"] == old["pin"]
    with pytest.raises(ValueError, match="parent"):
        run()
    with pytest.raises(ValueError, match="digest"):
        run(dict(old, evidence_sha256="0" * 64))
    entry["value"] = 2
    with pytest.raises(ValueError, match="unselected"):
        run(old)
    with pytest.raises(ValueError, match="scope"):
        run(old, cells=[dict(request["cells"][0], day="2024-02-01")])
    assert len(calls) == 1

    def fail(*args):
        raise OSError("injected evidence write failure")

    monkeypatch.setattr(backfill, "_store_catalog_evidence", fail)
    with pytest.raises(backfill.RebuildError) as failure:
        run(old, mode="rebuild")
    assert failure.value.stage == "catalog evidence", repr(failure.value.__cause__)
    assert failure.value.observed_current and failure.value.observed_current != old["pin"]
    with pytest.raises(ValueError, match="parent"):
        run(old, mode="rebuild")
    assert len(calls) == 2


@pytest.mark.parametrize("case", ["string-authorization", "lost-current", "lost-leaf"])
def test_catalog_refuses_ambiguous_first_publication_before_preparation(tmp_path, case):
    lib = LakeLibrary(tmp_path)
    cap = "future-contract-catalog"
    request = {
        "source_family": "sample",
        "market": "CN",
        "exchange": "CFFEX",
        "capability": cap,
        "cells": [{"capability_id": cap, "day": D1.isoformat(), "symbol": "CFFEX.IF"}],
    }
    leaf = backfill.target_leaf(lib, request)
    if case == "lost-current":
        leaf.mkdir(parents=True)
        (leaf / "previous.json").write_text("{}")
    if case == "lost-leaf":
        record = lib.registrations_dir / leaf.relative_to(lib.root)
        record.mkdir(parents=True)
        (record / "previous.json").write_text("{}")

    def forbidden(*args):
        pytest.fail("preparation must not run")

    with pytest.raises(PermissionError if case == "string-authorization" else ValueError):
        backfill.produce_catalog(
            lib,
            request,
            prepare=forbidden,
            parent=None,
            parent_evidence_sha256=None,
            mode="append",
            providers={},
            authorize="false" if case == "string-authorization" else True,
            authorized_target=leaf,
        )
