from dataclasses import replace

import pytest
from joseph_dal_lake import LakeLibrary
from test_lake_local import D1, demand_for, make_batch, policy

from joseph_dal.lake_snapshot import current_snapshot, publish_snapshot, read_snapshot


def test_publish_rejects_mismatched_market_without_advancing_current(tmp_path):
    lib = LakeLibrary(tmp_path / "lake")
    leaf = lib.root / "alpha/CN/SSE/spot-bar"
    batch = make_batch(leaf, "batch", [D1])
    scope = demand_for("spot-bar", [D1])
    original = lib.publish("alpha", "CN", "SSE", [batch], scope, cutover=policy([D1]))
    before = read_snapshot(leaf, original.pin, scope)

    with pytest.raises(ValueError, match="cutover market differs from registration market"):
        lib.publish(
            "alpha",
            "CN",
            "SSE",
            [batch],
            scope,
            cutover=replace(policy([D1]), market="US"),
        )

    assert current_snapshot(leaf) == original.pin
    assert lib.discover() == [original]
    assert read_snapshot(leaf, original.pin, scope) == before


def test_legacy_mismatched_market_can_register_discover_and_read(tmp_path):
    lib = LakeLibrary(tmp_path / "lake")
    leaf = lib.root / "alpha/CN/SSE/spot-bar"
    batch = make_batch(leaf, "batch", [D1])
    scope = demand_for("spot-bar", [D1])
    pin = publish_snapshot(
        leaf, [batch], scope, cutover=replace(policy([D1]), market="US"), parent=None
    )
    before = read_snapshot(leaf, pin, scope)

    reg = lib.register_leaf(
        "alpha/CN/SSE/spot-bar", source_family="alpha", market="CN", exchange="SSE"
    )
    assert reg.pin == pin
    assert lib.discover(market="CN") == [reg]
    assert read_snapshot(leaf, pin, scope) == before
