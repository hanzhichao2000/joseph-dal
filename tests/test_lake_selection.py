from datetime import date
from types import SimpleNamespace

import pytest
from joseph_dal_lake import LakeLibrary
from joseph_dal_lake.selection import select_snapshot
from test_lake_local import D1, D2, D3, demand_for, make_batch, policy

from joseph_dal.coverage import CoverageCell


def choose(lib, cells, **kw):
    return select_snapshot(
        lib,
        source_family="alpha",
        market="CN",
        exchange="SSE",
        source="alpha-v1",
        capability="spot-bar",
        cells=cells,
        qualify=kw.pop("qualify", lambda _: True),
        **kw,
    )


def test_real_library_selection_and_fixed_preference(tmp_path):
    lib = LakeLibrary(tmp_path / "lake")
    leaf = lib.root / "alpha/CN/SSE/spot-bar"
    first = make_batch(leaf, "first", [D1])
    old = lib.publish(
        "alpha", "CN", "SSE", [first], demand_for("spot-bar", [D1]), cutover=policy([D1])
    )
    assert choose(lib, demand_for("spot-bar", [D1, D2])).status == "partial"
    second = make_batch(leaf, "second", [D2])
    new = lib.publish(
        "alpha",
        "CN",
        "SSE",
        [first, second],
        demand_for("spot-bar", [D1, D2]),
        cutover=policy([D1, D2]),
    )
    assert choose(lib, demand_for("spot-bar", [D1, D2])).status == "unique"
    selected = choose(lib, demand_for("spot-bar", [D1, D2]), preferred=(str(new.root), new.pin))
    assert selected.status == "unique"
    assert selected.role == {
        "root": str(new.root),
        "pin": new.pin,
        "scope": [
            {"capability_id": "spot-bar", "day": D1.isoformat(), "symbol": "AAA"},
            {"capability_id": "spot-bar", "day": D2.isoformat(), "symbol": "AAA"},
        ],
    }
    assert choose(lib, demand_for("spot-bar", [D1])).status == "ambiguous"
    assert (
        choose(lib, demand_for("spot-bar", [D1]), preferred=(str(old.root), old.pin)).role["pin"]
        == old.pin
    )
    assert (
        choose(lib, demand_for("spot-bar", [D1, D2]), preferred=(str(old.root), old.pin)).status
        == "partial"
    )
    invalid = lib.registrations_dir / old.leaf / (("f" * 64) + ".json")
    invalid.write_text("invalid")
    assert choose(lib, demand_for("spot-bar", [D1, D2])).status == "insufficient_evidence"
    invalid.unlink()
    lib.index_path.unlink()
    assert choose(lib, demand_for("spot-bar", [D1, D2])).status == "unique"
    assert (
        choose(lib, demand_for("spot-bar", [D1, D2]), preferred=(str(new.root), new.pin)).status
        == "unique"
    )
    assert choose(lib, demand_for("spot-bar", [D3])).status == "insufficient_evidence"
    assert (
        choose(lib, demand_for("spot-bar", [D1, D2]), qualify=lambda _: None).status
        == "insufficient_evidence"
    )


def test_no_fallback_and_fault_classification(tmp_path, monkeypatch):
    lib = LakeLibrary(tmp_path / "lake")

    def forbidden(**_):
        raise AssertionError("registration scan forbidden")

    monkeypatch.setattr(lib, "_discover_from_records", forbidden)
    assert choose(lib, demand_for("spot-bar", [D1])).status == "insufficient_evidence"
    reg = SimpleNamespace(
        root=tmp_path / "leaf", pin="a" * 64, source="alpha-v1", scope=demand_for("spot-bar", [D1])
    )
    monkeypatch.setattr(lib, "discover", lambda **_: [reg])
    monkeypatch.setattr(lib, "registrations_in_leaf", lambda *_: ([], True))

    assert (
        choose(lib, reg.scope, preferred=(str(tmp_path / "other"), reg.pin)).status
        == "insufficient_evidence"
    )


def test_calendar_discovery_without_symbols(tmp_path, monkeypatch):
    lib = LakeLibrary(tmp_path / "lake")
    cell = CoverageCell("trading-calendar", date(2024, 1, 29), None)
    reg = SimpleNamespace(root=tmp_path / "leaf", pin="b" * 64, source="alpha-v1", scope={cell})

    def discover(**kw):
        assert kw["symbols"] is None and kw["allow_record_fallback"] is False
        return [reg]

    monkeypatch.setattr(lib, "discover", discover)
    monkeypatch.setattr(lib, "registrations_in_leaf", lambda *_: ([], True))
    monkeypatch.setattr("joseph_dal_lake.selection.read_snapshot", lambda *_: [])
    result = select_snapshot(
        lib,
        source_family="alpha",
        market="CN",
        exchange="SSE",
        source="alpha-v1",
        capability="trading-calendar",
        cells=[cell],
        qualify=lambda _: True,
    )
    assert result.status == "unique"
    assert result.role["scope"] == [
        {"capability_id": "trading-calendar", "day": "2024-01-29", "symbol": None}
    ]
    with pytest.raises(ValueError):
        choose(lib, [CoverageCell("spot-bar", D1, None)])


@pytest.mark.parametrize("warm", [True, False])
def test_missing_pinned_object_is_diagnosed_without_fallback(tmp_path, warm):
    from joseph_dal.lake_snapshot import snapshot_layout

    lib = LakeLibrary(tmp_path / "lake")
    leaf = lib.root / "alpha/CN/SSE/spot-bar"
    first = make_batch(leaf, "first", [D1])
    cells = demand_for("spot-bar", [D1])
    reg = lib.publish("alpha", "CN", "SSE", [first], cells, cutover=policy([D1]))
    preferred = (str(reg.root), reg.pin)

    def layout(candidate):
        return "close" in snapshot_layout(candidate.root, candidate.pin, "spot-bar")[0]

    if warm:
        assert choose(lib, cells, preferred=preferred, qualify=layout).status == "unique"
    next((leaf / "objects").rglob("*.parquet")).unlink()
    result = choose(lib, cells, preferred=preferred, qualify=layout)
    assert result.status == "missing_object"
    assert result.role is None
