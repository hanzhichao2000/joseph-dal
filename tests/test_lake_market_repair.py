import json
from dataclasses import replace
from hashlib import sha256

import pytest
from joseph_dal_lake import LEGACY_IMPORT, LakeLibrary
from joseph_dal_lake.library import _read_verified_manifest, leaf_relative_path
from joseph_dal_lake.market_repair import repair
from test_lake_local import D1, D2, demand_for, make_batch, policy

from joseph_dal.lake_snapshot import _json, current_snapshot, publish_snapshot


def fixture_library(tmp_path):
    lib = LakeLibrary(tmp_path / "lake")
    leaf = leaf_relative_path("alpha", "CN", "SSE", "spot-bar", None)
    batches = [make_batch(lib.root / leaf, "a", [D1]), make_batch(lib.root / leaf, "b", [D2])]
    pin = publish_snapshot(
        lib.root / leaf,
        batches,
        demand_for("spot-bar", [D1, D2]),
        cutover=replace(policy([D1, D2]), market="SSE"),
        parent=None,
    )
    reg = lib.register_leaf(
        leaf,
        source_family="alpha",
        market="CN",
        exchange="SSE",
        pin=pin,
        acquisition_origin=LEGACY_IMPORT,
    )
    return lib, reg


def test_preview_and_apply_preserve_manifest_and_registration(tmp_path):
    lib, reg = fixture_library(tmp_path)
    before = _read_verified_manifest(reg.root, reg.pin)
    files = {p.relative_to(lib.root) for p in lib.root.rglob("*")}
    plan = repair(lib, reg.leaf, reg.pin)
    assert not plan["applied"]
    assert files == {p.relative_to(lib.root) for p in lib.root.rglob("*")}
    assert current_snapshot(reg.root) == reg.pin
    result = repair(lib, reg.leaf, reg.pin, apply=True)
    assert result == {**plan, "applied": True}
    assert current_snapshot(reg.root) == plan["pin"]
    after = _read_verified_manifest(reg.root, plan["pin"])
    before["parent"] = reg.pin
    before["cutover"]["market"] = reg.market
    assert after == before
    found = next(item for item in lib.discover(source=reg.source) if item.pin == plan["pin"])
    assert found.acquisition_origin == LEGACY_IMPORT
    assert found.source == reg.source
    assert found.scope == reg.scope


def test_stale_and_unsafe_rejected(tmp_path):
    lib, reg = fixture_library(tmp_path)
    for leaf in ("../x", "/tmp/x", reg.leaf + "/.."):
        with pytest.raises(ValueError):
            repair(lib, leaf, reg.pin)
    repair(lib, reg.leaf, reg.pin, apply=True)
    with pytest.raises(ValueError, match="stale"):
        repair(lib, reg.leaf, reg.pin)


def test_unsorted_scope_is_preserved(tmp_path):
    lib, reg = fixture_library(tmp_path)
    original = _read_verified_manifest(reg.root, reg.pin)
    original["scope"].reverse()
    raw = _json(original)
    old_pin = sha256(raw).hexdigest()
    (reg.root / f"{old_pin}.json").write_bytes(raw)
    (reg.root / "CURRENT").write_text(old_pin)
    reg = lib.register_leaf(
        reg.leaf,
        source_family=reg.source_family,
        market=reg.market,
        exchange=reg.exchange,
        source=reg.source,
        pin=old_pin,
        acquisition_origin=reg.acquisition_origin,
    )
    preview = repair(lib, reg.leaf, old_pin)
    result = repair(lib, reg.leaf, old_pin, apply=True)
    assert result["pin"] == preview["pin"] == current_snapshot(reg.root)
    expected = dict(original, parent=old_pin, cutover={**original["cutover"], "market": reg.market})
    assert _read_verified_manifest(reg.root, result["pin"]) == expected


@pytest.mark.parametrize("method", ["_write_record", "_record_index_unlocked"])
def test_registration_and_index_failure_are_retryable(tmp_path, monkeypatch, method):
    lib, reg = fixture_library(tmp_path)
    plan = repair(lib, reg.leaf, reg.pin)
    original = getattr(lib, method)

    def fail(*args, **kwargs):
        raise RuntimeError("injected failure")

    monkeypatch.setattr(lib, method, fail)
    with pytest.raises(RuntimeError, match="injected failure"):
        repair(lib, reg.leaf, reg.pin, apply=True)
    assert current_snapshot(reg.root) == reg.pin
    assert _read_verified_manifest(reg.root, plan["pin"])["parent"] == reg.pin
    monkeypatch.setattr(lib, method, original)
    result = repair(lib, reg.leaf, reg.pin, apply=True)
    assert result["pin"] == current_snapshot(reg.root) == plan["pin"]
    assert any(item.pin == plan["pin"] for item in lib.discover(source=reg.source))


def test_manifest_symlink_is_rejected(tmp_path):
    lib, reg = fixture_library(tmp_path)
    plan = repair(lib, reg.leaf, reg.pin)
    (reg.root / f"{plan['pin']}.json").symlink_to(reg.root / f"{reg.pin}.json")
    with pytest.raises(ValueError, match="symlink"):
        repair(lib, reg.leaf, reg.pin, apply=True)
    assert current_snapshot(reg.root) == reg.pin


def test_parent_rechecked_before_pointer_switch(tmp_path, monkeypatch):
    lib, reg = fixture_library(tmp_path)
    original = lib._record_index_unlocked
    changed = "0" * 64

    def competing_pointer(successor):
        original(successor)
        (reg.root / "CURRENT").write_text(changed)

    monkeypatch.setattr(lib, "_record_index_unlocked", competing_pointer)
    with pytest.raises(ValueError, match="stale parent"):
        repair(lib, reg.leaf, reg.pin, apply=True)
    assert current_snapshot(reg.root) == changed


def test_cli_requires_reviewed_parent(tmp_path, capsys):
    from joseph_dal_lake.library import main

    lib, reg = fixture_library(tmp_path)
    args = [str(lib.root), "repair-market", reg.leaf, "--expected-pin", reg.pin]
    assert main(args) == 0
    planned = json.loads(capsys.readouterr().out)
    assert not planned["applied"] and current_snapshot(reg.root) == reg.pin
    assert main([*args, "--apply"]) == 0
    assert json.loads(capsys.readouterr().out)["pin"] == planned["pin"]
    assert current_snapshot(reg.root) == planned["pin"]
    with pytest.raises(ValueError):
        main([*args, "--apply"])
