import json
import os
import shutil
import sqlite3
import subprocess
import sys
import time
from dataclasses import asdict, replace
from datetime import UTC, date, datetime, timedelta
from pathlib import Path

import pytest
from joseph_dal_lake import (
    ACQUISITION_ORIGINS,
    LEGACY_IMPORT,
    NATIVE_DOWNLOAD,
    LakeLibrary,
    LakeLockError,
    leaf_relative_path,
)
from joseph_dal_lake.library import main
from test_export import calendar_provider, make_row_provider, providers_map

from joseph_dal.coverage import CoverageCell
from joseph_dal.export import export_window
from joseph_dal.lake_snapshot import (
    Cutover,
    LakeExport,
    current_snapshot,
    publish_snapshot,
    read_snapshot,
)

D1, D2, D3 = date(2024, 1, 29), date(2024, 1, 30), date(2024, 1, 31)
FETCH = datetime(2025, 1, 2, 12, 0, tzinfo=UTC)
REPO = Path(__file__).resolve().parents[1]


def make_batch(
    leaf_root, label, days, price=10.0, source="alpha-v1", cap="spot-bar", fetch=None, interval=None
):
    bars = make_row_provider(source, cap, fetch=fetch)
    bars.prices["value"] = price
    doc = export_window(
        source,
        cap,
        start=days[0],
        end=days[-1],
        symbols=["AAA"],
        interval=interval,
        providers=providers_map(calendar_provider(), bars),
        sources={"trading-calendar": ["fixture-cal"]},
        lake_dir=leaf_root / "_staging" / label,
    )
    return LakeExport(
        doc,
        {
            rev["record"]["revision_id"]: FETCH + timedelta(days=i)
            for i, chunk in enumerate(doc["chunks"])
            for rev in chunk["revisions"]
        },
        "UTC",
        "fraction",
        "v1",
        "identity",
        "09:30" if interval else None,
    )


def demand_for(cap, days, symbols=("AAA",), interval=None):
    return frozenset(CoverageCell(cap, day, symbol, interval) for day in days for symbol in symbols)


def policy(days, cap="spot-bar", interval=None, source="alpha-v1"):
    return Cutover("CN", cap, interval, days[-1], source, source)


def _env():
    return dict(
        os.environ,
        PYTHONPATH=os.pathsep.join([str(REPO / "src"), str(REPO / "providers/lake/src")]),
        PYTHONDONTWRITEBYTECODE="1",
    )


def _export_json(item):
    doc = asdict(item)
    doc["fetched_at"] = {k: v.isoformat() for k, v in item.fetched_at.items()}
    return json.dumps(doc)


_WORKER = r"""
import json, sys, time
from datetime import date, datetime
from pathlib import Path
from joseph_dal.coverage import CoverageCell
from joseph_dal.lake_snapshot import Cutover, LakeExport, read_snapshot
from joseph_dal_lake import LakeLibrary, LakeLockError

mode = sys.argv[1]
lib = LakeLibrary(sys.argv[2])
d1, d2 = date(2024, 1, 29), date(2024, 1, 30)

if mode == "locker":
    with lib.writer_lock():
        Path(sys.argv[3]).write_text("locked")
        time.sleep(10.0)
elif mode == "competitor":
    start = time.monotonic()
    try:
        lib.rebuild_index()
        print("ACQUIRED")
        sys.exit(1)
    except LakeLockError:
        print(f"rejected:{time.monotonic() - start:.4f}")
        sys.exit(0)
elif mode == "reader":
    pin, root, expected = sys.argv[3], Path(sys.argv[4]), json.loads(sys.argv[5])
    demand = frozenset(
        [CoverageCell("spot-bar", d1, "AAA"), CoverageCell("spot-bar", d2, "AAA")]
    )
    for _ in range(15):
        found = {r.pin for r in lib.discover(source="alpha-v1", capability="spot-bar")}
        if pin not in found:
            raise SystemExit(f"pinned digest disappeared from discovery: {pin}")
        rows = read_snapshot(root, pin, demand)
        if sorted(r["close"] for r in rows) != expected:
            raise SystemExit("pin content changed during concurrent publication")
elif mode == "writer":
    item = json.loads(sys.argv[3])
    exports = [LakeExport(
        item["manifest"],
        {k: datetime.fromisoformat(v) for k, v in item["fetched_at"].items()},
        item["timezone"], item["units"], item["transform"], item["symbol_mapping"],
    )]
    scope = frozenset(
        [CoverageCell("spot-bar", d1, "AAA"), CoverageCell("spot-bar", d2, "AAA")]
    )
    cut = Cutover("CN", "spot-bar", None, d2, "alpha-v1", "alpha-v1")
    try:
        reg = lib.publish("alpha", "CN", "SSE", exports, scope, cutover=cut)
        print(json.dumps({"pin": reg.pin}))
    except Exception as exc:
        print(json.dumps({"error": type(exc).__name__, "detail": str(exc)}))
"""


def _run_worker(mode, lib_root, *args):
    return subprocess.Popen(
        [sys.executable, "-B", "-c", _WORKER, mode, str(lib_root), *map(str, args)],
        env=_env(),
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        text=True,
    )


def test_layout_registration_discovery_and_immutability(tmp_path):
    lib = LakeLibrary(tmp_path / "lake")
    alpha_leaf = lib.root / "alpha" / "CN" / "SSE" / "spot-bar"
    beta_leaf = lib.root / "beta" / "CN" / "SSE" / "spot-bar"
    b1 = make_batch(alpha_leaf, "b1", [D1])
    bb = make_batch(beta_leaf, "bb", [D1], source="beta-v1")
    scope = demand_for("spot-bar", [D1])
    reg = lib.publish("alpha", "CN", "SSE", [b1], scope, cutover=policy([D1]))
    assert reg.acquisition_origin == NATIVE_DOWNLOAD
    assert reg.root == alpha_leaf and reg.leaf == "alpha/CN/SSE/spot-bar"
    assert (lib.root / ".writer.lock").is_file()
    assert leaf_relative_path("alpha", "CN", "CFFEX", "future-bar-minute", 5) == Path(
        "alpha/CN/CFFEX/future-bar-minute/5m"
    )
    assert leaf_relative_path("alpha", "CN", "SSE", "spot-bar") == Path("alpha/CN/SSE/spot-bar")

    record_file = lib.registrations_dir / reg.leaf / f"{reg.pin}.json"
    first_bytes = record_file.read_bytes()
    first_stat = record_file.stat()
    again = lib.register_leaf(
        "alpha/CN/SSE/spot-bar",
        source_family="alpha",
        market="CN",
        exchange="SSE",
        acquisition_origin=NATIVE_DOWNLOAD,
    )
    assert again.imported_at == reg.imported_at
    assert again.acquisition_origin == NATIVE_DOWNLOAD
    assert record_file.read_bytes() == first_bytes
    assert record_file.stat().st_mtime_ns == first_stat.st_mtime_ns
    with pytest.raises(ValueError, match="immutable registration conflict"):
        lib.register_leaf(
            "alpha/CN/SSE/spot-bar",
            source_family="alpha",
            market="CN",
            exchange="SSE",
            acquisition_origin=LEGACY_IMPORT,
        )

    reg_beta = lib.publish(
        "beta",
        "CN",
        "SSE",
        [bb],
        scope,
        cutover=policy([D1], source="beta-v1"),
    )
    assert reg_beta.source == "beta-v1"

    found = lib.discover(
        market="CN",
        exchange="SSE",
        capability="spot-bar",
        start_day=D1,
        end_day=D1,
        symbols=["AAA"],
    )
    assert {r.pin for r in found} == {reg.pin, reg_beta.pin}
    assert [r.pin for r in lib.discover(source="alpha-v1")] == [reg.pin]
    assert lib.discover(source="other-source") == []
    assert lib.discover(exchange="SZSE") == []
    assert lib.discover(symbols=["ZZZ"]) == []
    assert lib.discover(start_day=D2, end_day=D3) == []
    assert lib.discover(capability="spot-bar-minute") == []
    assert lib.discover(interval=5) == []
    assert len(lib.discover(interval=None)) == 2

    only = lib.discover(source_family="alpha", acquisition_origin=NATIVE_DOWNLOAD)
    assert [r.pin for r in only] == [reg.pin]
    lp = reg.lake_pin()
    assert (lp.root, lp.digest, lp.scope) == (reg.root, reg.pin, scope)
    rows = read_snapshot(lp.root, lp.digest, scope)
    assert len(rows) == 1 and rows[0]["fetched_at"] == FETCH
    assert rows[0]["data_provider"] == "alpha-v1"


def test_minute_leaf_path_uses_interval_segment(tmp_path):
    cap = "spot-bar-minute"
    d = date(2024, 1, 31)
    lib = LakeLibrary(tmp_path / "lake")
    leaf = lib.root / "alpha" / "CN" / "SSE" / "spot-bar-minute" / "5m"

    def fetch(cells):
        return [
            {
                "day": d.isoformat(),
                "symbol": "AAA",
                "interval": 5,
                "close": 10.0,
                "known_at": "2024-01-31T09:36:00Z",
                "timestamp": "2024-01-31T09:36:00Z",
                "bar_timestamp": "2024-01-31T09:35:00Z",
            }
            for _ in cells
        ]

    item = make_batch(leaf, "m5", [d], cap=cap, fetch=fetch, interval=5)
    scope = demand_for(cap, [d], interval=5)
    reg = lib.publish(
        "alpha",
        "CN",
        "SSE",
        [item],
        scope,
        cutover=Cutover("CN", cap, 5, d, "alpha-v1", "alpha-v1"),
    )
    assert reg.root == leaf and reg.interval == 5
    assert lib.discover(interval=5, capability=cap) == [reg]
    assert lib.discover(interval=1, capability=cap) == []
    assert read_snapshot(reg.root, reg.pin, scope)[0]["close"] == 10.0


def test_existing_leaf_legacy_import_does_not_mutate_leaf_or_fetched_at(tmp_path):
    lib_root = tmp_path / "lake"
    leaf = lib_root / "beta" / "CN" / "SSE" / "spot-bar"
    b1 = make_batch(leaf, "b1", [D1])
    b2 = make_batch(leaf, "b2", [D2], price=20)
    scope = demand_for("spot-bar", [D1, D2])
    old_pin = publish_snapshot(
        leaf,
        [b1, b2],
        scope,
        cutover=policy([D1, D2]),
        parent=None,
    )
    snapshot_files = {
        p.relative_to(leaf): (p.stat().st_mtime_ns, p.read_bytes())
        for p in leaf.rglob("*")
        if p.is_file() and p.name != ".publish.lock"
    }

    lib = LakeLibrary(lib_root)
    reg = lib.register_leaf(
        "beta/CN/SSE/spot-bar",
        source_family="beta",
        market="CN",
        exchange="SSE",
        acquisition_origin=LEGACY_IMPORT,
    )
    assert reg.pin == old_pin
    assert reg.acquisition_origin == LEGACY_IMPORT
    assert datetime.fromisoformat(reg.imported_at) > FETCH
    assert reg.fetched_at_min == FETCH.isoformat()
    for p in leaf.rglob("*"):
        if p.is_file() and p.name != ".publish.lock":
            assert snapshot_files[p.relative_to(leaf)] == (
                p.stat().st_mtime_ns,
                p.read_bytes(),
            )
    rows = read_snapshot(reg.root, reg.pin, scope)
    assert {r["fetched_at"] for r in rows} == {FETCH}
    assert [r.pin for r in lib.discover(acquisition_origin=LEGACY_IMPORT)] == [reg.pin]
    assert lib.discover(acquisition_origin=NATIVE_DOWNLOAD) == []


def test_writer_lock_blocks_other_process_immediately(tmp_path):
    lib = LakeLibrary(tmp_path / "lake")
    scope = demand_for("spot-bar", [D1])
    leaf = lib.root / "alpha" / "CN" / "SSE" / "spot-bar"
    b1 = make_batch(leaf, "b1", [D1])
    with lib.writer_lock():
        t0 = time.monotonic()
        with pytest.raises(LakeLockError), lib.writer_lock():
            pass
        with pytest.raises(LakeLockError):
            lib.publish("alpha", "CN", "SSE", [b1], scope, cutover=policy([D1]))
        assert time.monotonic() - t0 < 1.0
    assert lib.discover() == []

    marker = tmp_path / "locked.marker"
    holder = _run_worker("locker", lib.root, marker)
    try:
        deadline = time.monotonic() + 10
        while not marker.exists() and time.monotonic() < deadline:
            time.sleep(0.05)
        assert marker.exists(), "lock holder did not acquire .writer.lock"
        t0 = time.monotonic()
        with pytest.raises(LakeLockError):
            lib.rebuild_index()
        with pytest.raises(LakeLockError):
            lib.publish("alpha", "CN", "SSE", [b1], scope, cutover=policy([D1]))
        assert time.monotonic() - t0 < 2.0
        competitor = _run_worker("competitor", lib.root)
        out, err = competitor.communicate(timeout=5)
        assert competitor.returncode == 0 and out.startswith("rejected:"), (out, err)
    finally:
        holder.terminate()
        holder.wait(timeout=5)
    assert lib.rebuild_index() == 0
    reg = lib.publish("alpha", "CN", "SSE", [b1], scope, cutover=policy([D1]))
    assert lib.discover(current_only=True) == [reg]


def test_incremental_publish_reuses_objects_and_unregistered_pin_undiscoverable(
    tmp_path, monkeypatch
):
    lib = LakeLibrary(tmp_path / "lake")
    leaf = lib.root / "alpha" / "CN" / "SSE" / "spot-bar"
    b1 = make_batch(leaf, "b1", [D1])
    b2 = make_batch(leaf, "b2", [D2], price=20)
    b3 = make_batch(leaf, "b3", [D3], price=30)
    s1 = demand_for("spot-bar", [D1])
    s2 = demand_for("spot-bar", [D1, D2])
    r1 = lib.publish("alpha", "CN", "SSE", [b1], s1, cutover=policy([D1]))
    obj_dirs = {p.name: p.stat().st_ino for p in (r1.root / "objects").iterdir() if p.is_dir()}
    r2 = lib.publish("alpha", "CN", "SSE", [b1, b2], s2, cutover=policy([D1, D2]))
    assert r2.parent == r1.pin and r2.pin != r1.pin
    for name, ino in obj_dirs.items():
        assert (r1.root / "objects" / name).stat().st_ino == ino
    assert current_snapshot(r2.root) == r2.pin
    assert {r.pin for r in lib.discover()} == {r1.pin, r2.pin}
    assert lib.discover(current_only=True)[0].pin == r2.pin
    assert read_snapshot(r1.root, r1.pin, s1) == read_snapshot(r2.root, r2.pin, s1)

    r3_scope = s2 | demand_for("spot-bar", [D3])

    def boom(*args, **kwargs):
        raise OSError("simulated interrupt before registration")

    monkeypatch.setattr(lib, "_write_record", boom)
    with pytest.raises(OSError, match="before registration"):
        lib.publish(
            "alpha",
            "CN",
            "SSE",
            [b1, b2, b3],
            r3_scope,
            cutover=policy([D1, D2, D3]),
        )
    monkeypatch.undo()
    orphan_pin = current_snapshot(r2.root)
    assert orphan_pin not in {r.pin for r in lib.discover()}
    assert lib.rebuild_index() == 2
    assert {r.pin for r in lib.discover()} == {r1.pin, r2.pin}

    recovered = lib.register_leaf(
        r2.root.relative_to(lib.root),
        source_family="alpha",
        market="CN",
        exchange="SSE",
        acquisition_origin=NATIVE_DOWNLOAD,
        pin=orphan_pin,
    )
    assert recovered.pin == orphan_pin
    assert recovered.parent == r2.pin
    assert len(read_snapshot(recovered.root, recovered.pin, r3_scope)) == 3
    assert lib.discover(current_only=True)[0].pin == orphan_pin


def test_failed_pointer_switch_keeps_old_pin_and_unlocks(tmp_path, monkeypatch):
    lib = LakeLibrary(tmp_path / "lake")
    leaf = lib.root / "alpha" / "CN" / "SSE" / "spot-bar"
    b1 = make_batch(leaf, "b1", [D1])
    b2 = make_batch(leaf, "b2", [D2], price=20)
    s1 = demand_for("spot-bar", [D1])
    r1 = lib.publish("alpha", "CN", "SSE", [b1], s1, cutover=policy([D1]))

    def fail_replace(*args, **kwargs):
        raise OSError("interrupt at pointer switch")

    monkeypatch.setattr("joseph_dal.lake_snapshot.os.replace", fail_replace)
    with pytest.raises(OSError, match="pointer switch"):
        lib.publish(
            "alpha",
            "CN",
            "SSE",
            [b1, b2],
            s1 | demand_for("spot-bar", [D2]),
            cutover=policy([D1, D2]),
        )
    monkeypatch.undo()
    assert current_snapshot(r1.root) == r1.pin
    assert [r.pin for r in lib.discover()] == [r1.pin]
    with lib.writer_lock():
        pass


def test_single_source_origin_and_fetched_at_enforced(tmp_path):
    lib = LakeLibrary(tmp_path / "lake")
    leaf = lib.root / "alpha" / "CN" / "SSE" / "spot-bar"
    b1 = make_batch(leaf, "b1", [D1])
    s1 = demand_for("spot-bar", [D1])
    with pytest.raises(ValueError, match="single leaf source"):
        lib.publish(
            "alpha",
            "CN",
            "SSE",
            [b1],
            s1,
            cutover=Cutover("CN", "spot-bar", None, D1, "s1", "s2"),
            source="s1",
        )
    with pytest.raises(ValueError, match="invalid acquisition_origin"):
        lib.publish(
            "alpha",
            "CN",
            "SSE",
            [b1],
            s1,
            cutover=policy([D1]),
            acquisition_origin="import_time",
        )
    missing_fetch = replace(b1, fetched_at={})
    with pytest.raises(ValueError, match="fetched_at"):
        lib.publish("alpha", "CN", "SSE", [missing_fetch], s1, cutover=policy([D1]))
    assert lib.discover() == []
    other_leaf = lib.root / "beta" / "CN" / "SSE" / "spot-bar"
    other_pin = publish_snapshot(
        other_leaf,
        [make_batch(other_leaf, "ob", [D1], source="beta-v1")],
        s1,
        cutover=policy([D1], source="beta-v1"),
        parent=None,
    )
    with pytest.raises(ValueError, match="does not match canonical"):
        lib.register_leaf(
            "beta/CN/SSE/spot-bar",
            source_family="beta",
            market="CN",
            exchange="CFFEX",
            pin=other_pin,
        )
    assert ACQUISITION_ORIGINS == {"legacy_import", "native_download"}


def test_index_wal_corruption_stale_rows_and_rebuild(tmp_path):
    lib = LakeLibrary(tmp_path / "lake")
    s1 = demand_for("spot-bar", [D1])
    alpha_leaf = lib.root / "alpha" / "CN" / "SSE" / "spot-bar"
    gamma_leaf = lib.root / "gamma" / "CN" / "SSE" / "spot-bar"
    reg = lib.publish(
        "alpha", "CN", "SSE", [make_batch(alpha_leaf, "b1", [D1])], s1, cutover=policy([D1])
    )
    gb = make_batch(gamma_leaf, "gb", [D1], price=99)
    orphan_pin = publish_snapshot(gamma_leaf, [gb], s1, cutover=policy([D1]), parent=None)
    assert orphan_pin != reg.pin
    assert orphan_pin not in {r.pin for r in lib.discover()}

    conn = sqlite3.connect(lib.index_path)
    assert conn.execute("PRAGMA journal_mode").fetchone()[0] == "wal"
    cur = conn.execute("SELECT * FROM registrations")
    cols = [d[0] for d in cur.description]
    bogus = list(cur.fetchone())
    bogus[cols.index("pin")] = "f" * 64
    bogus[cols.index("leaf")] = "gamma/CN/SSE/spot-bar"
    conn.execute(
        f"INSERT INTO registrations ({', '.join(cols)}) VALUES ({', '.join('?' for _ in cols)})",
        bogus,
    )
    conn.execute(
        "INSERT INTO coverage (leaf, pin, day, symbol) VALUES (?, ?, ?, ?)",
        ("gamma/CN/SSE/spot-bar", "f" * 64, D1.isoformat(), "AAA"),
    )
    conn.commit()
    conn.close()
    assert [r.pin for r in lib.discover()] == [reg.pin]

    for suffix in ("-wal", "-shm"):
        Path(f"{lib.index_path}{suffix}").unlink(missing_ok=True)
    lib.index_path.write_bytes(b"corrupted sqlite header")
    assert [r.pin for r in lib.discover()] == [reg.pin]
    assert lib.rebuild_index() == 1
    lib.index_path.unlink()
    for suffix in ("-wal", "-shm"):
        Path(f"{lib.index_path}{suffix}").unlink(missing_ok=True)
    assert lib.rebuild_index() == 1
    assert [r.pin for r in lib.discover()] == [reg.pin]

    record_file = lib.registrations_dir / reg.leaf / f"{reg.pin}.json"
    tampered = reg.to_record()
    tampered["source"] = "tampered-source"
    record_file.write_bytes(json.dumps(tampered).encode())
    assert lib.discover() == []
    with pytest.raises(ValueError):
        lib.rebuild_index()


def test_cli_register_discover_rebuild_and_no_scripts_in_lake(tmp_path, capsys):
    lib = LakeLibrary(tmp_path / "lake")
    s1 = demand_for("spot-bar", [D1])
    leaf = lib.root / "alpha" / "CN" / "SSE" / "spot-bar"
    b1 = make_batch(leaf, "b1", [D1])
    pin = publish_snapshot(leaf, [b1], s1, cutover=policy([D1]), parent=None)
    rel = "alpha/CN/SSE/spot-bar"
    assert (
        main(
            [
                str(lib.root),
                "register-leaf",
                rel,
                "--source-family",
                "alpha",
                "--market",
                "CN",
                "--exchange",
                "SSE",
            ]
        )
        == 0
    )
    out = json.loads(capsys.readouterr().out)
    assert out["pin"] == pin and out["acquisition_origin"] == LEGACY_IMPORT
    assert out["production"]["qualification"] == "unknown"

    assert main([str(lib.root), "discover", "--source", "alpha-v1"]) == 0
    found = json.loads(capsys.readouterr().out)
    assert len(found) == 1 and found[0]["pin"] == pin
    assert found[0]["production"] == out["production"]
    assert main([str(lib.root), "rebuild-index"]) == 0
    assert json.loads(capsys.readouterr().out) == {"indexed": 1}
    assert not list(lib.root.rglob("*.py"))
    assert not list(lib.root.rglob("*.sh"))


def test_two_strategy_shared_lake_concurrent_read_write_and_single_writer(tmp_path):
    lib = LakeLibrary(tmp_path / "lake")
    s12 = demand_for("spot-bar", [D1, D2])
    leaf = lib.root / "alpha" / "CN" / "SSE" / "spot-bar"
    b1 = make_batch(leaf, "b1", [D1], price=10)
    b2 = make_batch(leaf, "b2", [D2], price=20)
    r1 = lib.publish("alpha", "CN", "SSE", [b1, b2], s12, cutover=policy([D1, D2]))
    base_closes = sorted(r["close"] for r in read_snapshot(r1.root, r1.pin, s12))

    w_a = make_batch(leaf, "writer-a", [D1, D2], price=50)
    w_b = make_batch(leaf, "writer-b", [D1, D2], price=80)

    readers = [
        _run_worker("reader", lib.root, r1.pin, r1.root, json.dumps(base_closes)) for _ in range(3)
    ]
    writers = [_run_worker("writer", lib.root, _export_json(w)) for w in (w_a, w_b)]

    w_out = [w.communicate(timeout=30) for w in writers]
    r_out = [r.communicate(timeout=30) for r in readers]
    for r, (out, err) in zip(readers, r_out):
        assert r.returncode == 0, (r.returncode, out, err)
    assert [w.returncode for w, _ in zip(writers, w_out)] == [0, 0]
    results = [json.loads(out) for out, _ in w_out]
    winners = [r for r in results if "pin" in r]
    losers = [r for r in results if "error" in r]
    assert len(winners) == 1 and len(losers) == 1, results
    assert losers[0]["error"] in {"ValueError", "LakeLockError"}
    assert lib.discover(current_only=True)[0].pin == winners[0]["pin"]
    assert current_snapshot(r1.root) == winners[0]["pin"]
    assert {r.pin for r in lib.discover()} == {r1.pin, winners[0]["pin"]}
    assert sorted(r["close"] for r in read_snapshot(r1.root, r1.pin, s12)) == base_closes


def test_f1_meta_registration_subdir_index_and_lock_symlinks_rejected_before_writes(
    tmp_path,
):
    # 1. .lake-meta symlink (empty outside and outside with prebuilt schema-valid DB)
    for with_prebuilt in (False, True):
        lib = LakeLibrary(tmp_path / f"lib-meta-{with_prebuilt}")
        outside = tmp_path / f"outside-meta-{with_prebuilt}"
        outside.mkdir()
        if with_prebuilt:
            from joseph_dal_lake import library as lm

            c = sqlite3.connect(outside / "index.sqlite3")
            c.executescript(lm._DDL)
            c.execute(f"PRAGMA user_version={lm._SCHEMA_VERSION}")
            c.commit()
            c.close()
        before = {p.relative_to(outside): p.read_bytes() for p in outside.rglob("*") if p.is_file()}
        os.symlink(outside, lib.meta_dir)
        leaf = lib.root / "alpha" / "CN" / "SSE" / "spot-bar"
        b1 = make_batch(leaf, "b1", [D1])
        scope = demand_for("spot-bar", [D1])
        with pytest.raises(ValueError, match="symlink"):
            lib.publish("alpha", "CN", "SSE", [b1], scope, cutover=policy([D1]))
        assert not (leaf / "CURRENT").exists()
        after = {p.relative_to(outside): p.read_bytes() for p in outside.rglob("*") if p.is_file()}
        assert after == before
        with pytest.raises(ValueError, match="symlink"):
            lib.discover()

    # 2. registrations subdir symlink: must fail before publish_snapshot writes leaf files
    lib = LakeLibrary(tmp_path / "lib-sub")
    leaf = lib.root / "alpha" / "CN" / "SSE" / "spot-bar"
    b1 = make_batch(leaf, "b1", [D1])
    scope = demand_for("spot-bar", [D1])
    lib._ensure_meta()
    outside_reg = tmp_path / "outside-reg"
    outside_reg.mkdir()
    os.symlink(outside_reg, lib.registrations_dir / "alpha")
    with pytest.raises(ValueError, match="symlink"):
        lib.publish("alpha", "CN", "SSE", [b1], scope, cutover=policy([D1]))
    assert not (leaf / "CURRENT").exists()
    assert not list(leaf.glob("*.json"))
    assert not list(outside_reg.iterdir())

    # 3. index.sqlite3 symlink: publish and discover both reject, target untouched
    lib2 = LakeLibrary(tmp_path / "lib-idx")
    outside_db = tmp_path / "outside-index.sqlite3"
    outside_db.write_bytes(b"original-bytes")
    lib2._ensure_meta()
    os.symlink(outside_db, lib2.index_path)
    leaf2 = lib2.root / "alpha" / "CN" / "SSE" / "spot-bar"
    b2 = make_batch(leaf2, "b1", [D1])
    with pytest.raises(ValueError, match="symlink"):
        lib2.publish("alpha", "CN", "SSE", [b2], scope, cutover=policy([D1]))
    assert not (leaf2 / "CURRENT").exists()
    with pytest.raises(ValueError, match="symlink"):
        lib2.discover()
    assert outside_db.read_bytes() == b"original-bytes"

    # 4. .writer.lock symlink: publish rejected, target unchanged, leaf not published
    lib3 = LakeLibrary(tmp_path / "lib-lock")
    outside_lock = tmp_path / "outside.lock"
    outside_lock.write_text("sentinel")
    os.symlink(outside_lock, lib3.root / ".writer.lock")
    leaf3 = lib3.root / "alpha" / "CN" / "SSE" / "spot-bar"
    b3 = make_batch(leaf3, "b1", [D1])
    with pytest.raises(ValueError, match="lock"):
        lib3.publish("alpha", "CN", "SSE", [b3], scope, cutover=policy([D1]))
    assert outside_lock.read_text() == "sentinel"
    assert not (leaf3 / "CURRENT").exists()


def test_f1_leaf_path_symlinks_rejected_on_write_and_ignored_on_read(tmp_path):
    # Intermediate family symlink to outside and internal symlink both rejected.
    for target_inside in (False, True):
        lib = LakeLibrary(tmp_path / f"lib-leaf-{target_inside}")
        if target_inside:
            target = lib.root / "real-family"
        else:
            target = tmp_path / f"outside-family-{target_inside}"
        target.mkdir(parents=True)
        os.symlink(target, lib.root / "alpha")
        leaf = lib.root / "alpha" / "CN" / "SSE" / "spot-bar"
        b1 = make_batch(leaf, "b1", [D1])
        staged_before = {p for p in target.rglob("*") if p.is_file()}
        with pytest.raises(ValueError, match="symlink"):
            lib.publish(
                "alpha",
                "CN",
                "SSE",
                [b1],
                demand_for("spot-bar", [D1]),
                cutover=policy([D1]),
            )
        assert {p for p in target.rglob("*") if p.is_file()} == staged_before
        assert not (target / "CN" / "SSE" / "spot-bar" / "CURRENT").exists()

    # Leaf .publish.lock and CURRENT symlink rejected before publish_snapshot writes
    for link_name in (".publish.lock", "CURRENT"):
        lib = LakeLibrary(tmp_path / f"lib-leaf-file-{link_name.strip('.')}")
        leaf = lib.root / "alpha" / "CN" / "SSE" / "spot-bar"
        b1 = make_batch(leaf, "b1", [D1])
        leaf.mkdir(parents=True, exist_ok=True)
        outside = tmp_path / f"outside-{link_name.strip('.')}"
        outside.write_text("keep")
        os.symlink(outside, leaf / link_name)
        with pytest.raises(ValueError, match="symlink"):
            lib.publish(
                "alpha",
                "CN",
                "SSE",
                [b1],
                demand_for("spot-bar", [D1]),
                cutover=policy([D1]),
            )
        assert outside.read_text() == "keep"
        assert not list(leaf.glob("*.json"))

    # Read path: symlinked leaf (pointing to a byte-identical copy elsewhere) is refused
    lib = LakeLibrary(tmp_path / "lib-read-sym")
    leaf = lib.root / "alpha" / "CN" / "SSE" / "spot-bar"
    b1 = make_batch(leaf, "b1", [D1])
    scope = demand_for("spot-bar", [D1])
    reg = lib.publish("alpha", "CN", "SSE", [b1], scope, cutover=policy([D1]))
    assert lib.discover() == [reg]
    moved = tmp_path / "moved-leaf"
    shutil.move(str(leaf), str(moved))
    os.symlink(moved, leaf)
    assert lib.discover() == []
    assert len(read_snapshot(moved, reg.pin, scope)) == 1


def test_f2_missing_or_corrupt_index_under_writer_lock_recovers_readonly(tmp_path):
    lib = LakeLibrary(tmp_path / "lake")
    leaf = lib.root / "alpha" / "CN" / "SSE" / "spot-bar"
    b1 = make_batch(leaf, "b1", [D1])
    scope = demand_for("spot-bar", [D1])
    reg = lib.publish("alpha", "CN", "SSE", [b1], scope, cutover=policy([D1]))

    # Missing index while lock held by another (same-process handle or thread) writer
    lib.index_path.unlink()
    for suffix in ("-wal", "-shm"):
        Path(f"{lib.index_path}{suffix}").unlink(missing_ok=True)
    with lib.writer_lock():
        assert lib.discover() == [reg]
        assert lib.discover(source="alpha-v1", start_day=D1, end_day=D1) == [reg]
        assert lib.discover(source="other") == []
    assert not lib.index_path.exists(), "read-only discovery must not create index"

    # Corrupt index under held lock: discover recovers without unlinking corrupt file
    lib.rebuild_index()
    lib.index_path.write_bytes(b"corrupt-sqlite-bytes")
    corrupt_bytes = lib.index_path.read_bytes()
    with lib.writer_lock():
        assert lib.discover() == [reg]
        assert lib.discover(capability="spot-bar-minute") == []
    assert lib.index_path.read_bytes() == corrupt_bytes
    assert lib.rebuild_index() == 1
    assert lib.discover() == [reg]


def test_f2_atomic_fresh_index_transaction_and_empty_schema_index(tmp_path, monkeypatch):
    lib = LakeLibrary(tmp_path / "lake")
    leaf = lib.root / "alpha" / "CN" / "SSE" / "spot-bar"
    b1 = make_batch(leaf, "b1", [D1])
    scope = demand_for("spot-bar", [D1])
    reg = lib.publish("alpha", "CN", "SSE", [b1], scope, cutover=policy([D1]))

    # Schema + user_version committed alone (no complete marker): discover still finds pin
    for suffix in ("-wal", "-shm"):
        Path(f"{lib.index_path}{suffix}").unlink(missing_ok=True)
    tmpdb = lib.meta_dir / "bare.sqlite3"
    c = sqlite3.connect(tmpdb)
    c.executescript(
        "CREATE TABLE registrations (leaf TEXT, pin TEXT, PRIMARY KEY (leaf, pin));"
        "CREATE TABLE coverage (leaf TEXT, pin TEXT, day TEXT, symbol TEXT);"
        "CREATE TABLE index_state (key TEXT PRIMARY KEY, value TEXT) WITHOUT ROWID;"
    )
    c.execute("PRAGMA user_version=1")
    c.commit()
    c.close()
    os.replace(tmpdb, lib.index_path)
    for suffix in ("-wal", "-shm"):
        Path(f"{lib.index_path}{suffix}").unlink(missing_ok=True)
    assert lib.discover() == [reg]
    assert lib.rebuild_index() == 1
    assert lib.discover() == [reg]

    # Fresh index build interrupted mid-row insert leaves no valid empty index at index_path
    lib.index_path.unlink()
    for suffix in ("-wal", "-shm"):
        Path(f"{lib.index_path}{suffix}").unlink(missing_ok=True)
    orig_index = lib._index_registration

    def fail_after_one(conn, item):
        orig_index(conn, item)
        raise RuntimeError("simulated crash after row write before commit")

    monkeypatch.setattr(lib, "_index_registration", fail_after_one)
    with pytest.raises(RuntimeError, match="before commit"):
        lib.rebuild_index()
    monkeypatch.undo()
    if lib.index_path.exists():
        conn = sqlite3.connect(lib.index_path)
        assert lib._index_current(conn) is False
        conn.close()
    # Reader still recovers from verified registrations and writer can complete cleanly
    assert lib.discover() == [reg]
    assert lib.rebuild_index() == 1
    assert lib.discover() == [reg]


def test_source_cutover_consistency_and_bogus_coverage_rejected(tmp_path):
    lib = LakeLibrary(tmp_path / "lake")
    leaf = lib.root / "alpha" / "CN" / "SSE" / "spot-bar"
    b1 = make_batch(leaf, "b1", [D1], source="real-source")
    scope = demand_for("spot-bar", [D1])
    reg = lib.publish(
        "alpha",
        "CN",
        "SSE",
        [b1],
        scope,
        cutover=policy([D1], source="real-source"),
    )

    # Bogus SQLite coverage rows cannot establish coverage outside manifest scope
    conn = sqlite3.connect(lib.index_path)
    conn.execute(
        "INSERT INTO coverage (leaf, pin, day, symbol) VALUES (?, ?, ?, ?)",
        (reg.leaf, reg.pin, "2030-01-01", "ZZZ"),
    )
    conn.commit()
    conn.close()
    assert lib.discover(start_day="2030-01-01", end_day="2030-01-01", symbols=["ZZZ"]) == []
    assert lib.discover(start_day=D1, end_day=D1, symbols=["AAA"]) == [reg]

    # Forged source in both immutable record and SQLite index row fails cutover check
    rec_path = lib.registrations_dir / reg.leaf / f"{reg.pin}.json"
    rec = json.loads(rec_path.read_text())
    rec["source"] = "forged-source"
    rec_path.write_text(json.dumps(rec))
    conn = sqlite3.connect(lib.index_path)
    conn.execute("UPDATE registrations SET source=? WHERE pin=?", ("forged-source", reg.pin))
    conn.commit()
    conn.close()
    assert lib.discover(source="forged-source") == []
    assert lib.discover() == []
    assert lib.discover(source="real-source") == []
    with pytest.raises(ValueError, match="source"):
        lib.rebuild_index()


def test_healthy_index_inode_stable_during_incremental_publish_and_rebuild(tmp_path):
    lib = LakeLibrary(tmp_path / "lake")
    leaf = lib.root / "alpha" / "CN" / "SSE" / "spot-bar"
    days = [D1 + timedelta(days=k) for k in range(4)]
    singles = [make_batch(leaf, f"d{k}", [day], price=10 + k) for k, day in enumerate(days)]
    s1 = demand_for("spot-bar", [D1])
    r1 = lib.publish("alpha", "CN", "SSE", [singles[0]], s1, cutover=policy([D1]))
    st = lib.index_path.stat()
    fd = os.open(lib.index_path, os.O_RDONLY)
    try:
        for i in range(1, 4):
            scope = demand_for("spot-bar", days[: i + 1])
            lib.publish(
                "alpha",
                "CN",
                "SSE",
                singles[: i + 1],
                scope,
                cutover=policy(days[: i + 1]),
            )
        st2 = lib.index_path.stat()
        assert (st2.st_dev, st2.st_ino) == (st.st_dev, st.st_ino)
        assert lib.rebuild_index() == 4
        st3 = lib.index_path.stat()
        assert (st3.st_dev, st3.st_ino) == (st.st_dev, st.st_ino)
        assert r1.pin in {r.pin for r in lib.discover()}
    finally:
        os.close(fd)


def test_publish_locked_reuses_existing_writer_lock(tmp_path):
    lib = LakeLibrary(tmp_path)
    leaf = tmp_path / leaf_relative_path("alpha", "CN", "SSE", "spot-bar")
    batch = make_batch(leaf, "one", [D1])
    with lib.writer_lock():
        reg = lib._publish_locked(
            "alpha",
            "CN",
            "SSE",
            [batch],
            demand_for("spot-bar", [D1]),
            cutover=policy([D1]),
            parent=None,
        )
    assert read_snapshot(reg.root, reg.pin, reg.scope)


def test_backfill_cli_resume_and_strict_local(tmp_path, monkeypatch, capsys):
    from joseph_dal_lake import backfill

    lib_root = tmp_path / "lake"
    lib_root.mkdir()
    dates = [D1, date(2024, 2, 1)]
    request = {
        "source_family": "alpha",
        "market": "CN",
        "exchange": "SSE",
        "source": "alpha-v1",
        "provider": "alpha-v1",
        "capability": "spot-bar",
        "cells": [
            {"capability_id": "spot-bar", "day": d.isoformat(), "symbol": "AAA", "interval": None}
            for d in dates
        ],
        "timezone": "UTC",
        "units": "fraction",
        "transform": "v1",
        "symbol_mapping": "identity",
        "acquisition_log": str(tmp_path / "acquisition.json"),
        "dal": {"sources": {"trading-calendar": ["fixture-cal"]}},
    }
    request_file = tmp_path / "request.json"
    request_file.write_text(json.dumps(request))
    main([str(lib_root), "backfill-plan", str(request_file)])
    planned = json.loads(capsys.readouterr().out)
    main([str(lib_root), "backfill-plan", str(request_file)])
    assert json.loads(capsys.readouterr().out) == planned
    plan_file = tmp_path / "plan.json"
    plan_file.write_text(json.dumps(planned))
    calls = []
    providers = providers_map(calendar_provider(), make_row_provider("alpha-v1", "spot-bar"))
    monkeypatch.setattr(backfill, "discover_export_providers", lambda *a, **kw: providers)
    original = backfill.export_window

    def interrupted(*args, **kwargs):
        calls.append(kwargs["start"])
        if len(calls) == 2:
            raise RuntimeError("interrupted")
        return original(*args, **kwargs)

    monkeypatch.setattr(backfill, "export_window", interrupted)
    with pytest.raises(PermissionError):
        main([str(lib_root), "backfill-execute", str(plan_file)])
    main([str(lib_root), "backfill-execute", str(plan_file), "--strict-local"])
    assert len(json.loads(capsys.readouterr().out)["missing"]) == 2
    assert not calls
    with pytest.raises(RuntimeError, match="interrupted"):
        main(
            [
                str(lib_root),
                "backfill-execute",
                str(plan_file),
                "--authorize-acquisition",
                "--authorize-target",
                str(lib_root / "alpha/CN/SSE/spot-bar"),
            ]
        )
    main(
        [
            str(lib_root),
            "backfill-execute",
            str(plan_file),
            "--authorize-acquisition",
            "--authorize-target",
            str(lib_root / "alpha/CN/SSE/spot-bar"),
        ]
    )
    result = json.loads(capsys.readouterr().out)
    assert result["pin"]
    assert calls == [dates[0], dates[1], dates[1]]
    with pytest.raises(ValueError, match="stale"):
        main(
            [
                str(lib_root),
                "backfill-execute",
                str(plan_file),
                "--authorize-acquisition",
                "--authorize-target",
                str(lib_root / "alpha/CN/SSE/spot-bar"),
            ]
        )
    main([str(lib_root), "backfill-plan", str(request_file)])
    new_plan = json.loads(capsys.readouterr().out)
    assert new_plan["batches"] == []
    plan_file.write_text(json.dumps(new_plan))
    main([str(lib_root), "backfill-execute", str(plan_file), "--strict-local"])
    assert json.loads(capsys.readouterr().out)["pin"] == result["pin"]
    assert len(calls) == 3


def test_backfill_preserves_parent_scope_and_rejects_stale_plan(tmp_path, monkeypatch):
    from joseph_dal_lake import backfill

    lib = LakeLibrary(tmp_path)
    leaf = tmp_path / leaf_relative_path("alpha", "CN", "SSE", "spot-bar")
    prior = make_batch(leaf, "prior", [D1])
    first = lib.publish(
        "alpha", "CN", "SSE", [prior], demand_for("spot-bar", [D1]), cutover=policy([D1])
    )
    request = {
        "source_family": "alpha",
        "market": "CN",
        "exchange": "SSE",
        "source": "alpha-v1",
        "provider": "alpha-v1",
        "capability": "spot-bar",
        "cells": [
            {"capability_id": "spot-bar", "day": D2.isoformat(), "symbol": "AAA", "interval": None}
        ],
        "timezone": "UTC",
        "units": "fraction",
        "transform": "v1",
        "symbol_mapping": "identity",
        "acquisition_log": str(tmp_path / "acquisition.json"),
        "dal": {"sources": {"trading-calendar": ["fixture-cal"]}},
    }
    planned = backfill.plan(lib, request)
    assert planned["parent"] == first.pin
    monkeypatch.setattr(
        backfill,
        "discover_export_providers",
        lambda *a, **kw: providers_map(
            calendar_provider(), make_row_provider("alpha-v1", "spot-bar")
        ),
    )
    result = backfill.execute(
        lib, planned, authorize=True, authorized_target=lib.root / "alpha/CN/SSE/spot-bar"
    )
    rows = read_snapshot(leaf, result["pin"], demand_for("spot-bar", [D1, D2]))
    assert {row["day"] for row in rows} == {D1, D2}
    with pytest.raises(ValueError, match="stale"):
        backfill.execute(
            lib, planned, authorize=True, authorized_target=lib.root / "alpha/CN/SSE/spot-bar"
        )


def test_backfill_checks_saved_batches_before_fetching(tmp_path, monkeypatch):
    from joseph_dal_lake import backfill

    lib = LakeLibrary(tmp_path)
    days = [D1, date(2024, 2, 1)]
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
        "acquisition_log": str(tmp_path / "acquisition.json"),
        "dal": {"sources": {"trading-calendar": ["fixture-cal"]}},
    }
    planned = backfill.plan(lib, request)
    monkeypatch.setattr(
        backfill,
        "discover_export_providers",
        lambda *a, **kw: providers_map(
            calendar_provider(), make_row_provider("alpha-v1", "spot-bar")
        ),
    )
    original = backfill.export_window
    calls = []

    def interrupted(*args, **kwargs):
        calls.append(kwargs["start"])
        if len(calls) == 2:
            raise RuntimeError("stop")
        return original(*args, **kwargs)

    monkeypatch.setattr(backfill, "export_window", interrupted)
    with pytest.raises(RuntimeError, match="stop"):
        backfill.execute(
            lib, planned, authorize=True, authorized_target=lib.root / "alpha/CN/SSE/spot-bar"
        )
    batch = next((tmp_path / "alpha/CN/SSE/spot-bar/_backfill").rglob("CURRENT")).parent
    pin = current_snapshot(batch)
    assert pin
    (batch / f"{pin}.json").write_text("{}")
    with pytest.raises(ValueError, match="digest"):
        backfill.execute(
            lib, planned, authorize=True, authorized_target=lib.root / "alpha/CN/SSE/spot-bar"
        )
    assert len(calls) == 2
    with lib.writer_lock(), pytest.raises(LakeLockError):
        backfill.execute(
            lib, planned, authorize=True, authorized_target=lib.root / "alpha/CN/SSE/spot-bar"
        )


def test_backfill_batches_months_and_exact_rosters(tmp_path):
    from joseph_dal_lake import backfill

    lib = LakeLibrary(tmp_path)
    pairs = [
        ("2024-01-30", "A"),
        ("2024-01-30", "B"),
        ("2024-01-31", "A"),
        ("2024-01-31", "B"),
        ("2024-02-01", "A"),
        ("2024-02-01", "B"),
        ("2024-02-02", "A"),
        ("2024-02-04", "A"),
    ]
    request = {
        "source_family": "alpha",
        "market": "CN",
        "exchange": "SSE",
        "source": "alpha-v1",
        "provider": "alpha-v1",
        "capability": "spot-bar",
        "timezone": "UTC",
        "units": "fraction",
        "transform": "v1",
        "symbol_mapping": "identity",
        "acquisition_log": str(tmp_path / "times.json"),
        "cells": [
            {"capability_id": "spot-bar", "day": d, "symbol": s, "interval": None} for d, s in pairs
        ],
    }
    planned = backfill.plan(lib, request)
    assert planned["batches"] == [
        {"start": "2024-01-30", "end": "2024-01-31", "symbols": ["A", "B"]},
        {"start": "2024-02-01", "end": "2024-02-01", "symbols": ["A", "B"]},
        {"start": "2024-02-02", "end": "2024-02-02", "symbols": ["A"]},
        {"start": "2024-02-04", "end": "2024-02-04", "symbols": ["A"]},
    ]
    assert backfill.plan(lib, request) == planned
    expanded = set().union(*(backfill._batch_cells(b, request) for b in planned["batches"]))
    assert expanded == demand_for("spot-bar", [], ()) | {
        CoverageCell("spot-bar", date.fromisoformat(d), s) for d, s in pairs
    }


def test_backfill_acquisition_evidence_is_required_and_preserved(tmp_path):
    from joseph_dal_lake.backfill import _acquisition_times

    path = tmp_path / "evidence.json"
    manifest = {"chunks": [{"revisions": [{"record": {"revision_id": "one"}}]}]}
    with pytest.raises(ValueError, match="acquisition evidence"):
        _acquisition_times([path], manifest)
    path.write_text(json.dumps({"one": "2024-01-01T08:00:00+08:00"}))
    with pytest.raises(ValueError, match="acquisition evidence"):
        _acquisition_times([path], manifest)
    path.write_text(json.dumps({"one": FETCH.isoformat()}))
    assert _acquisition_times([path], manifest) == {"one": FETCH}


def test_backfill_grouped_export_requires_producer_timestamps(tmp_path, monkeypatch):
    from joseph_dal_lake import backfill

    lib = LakeLibrary(tmp_path)
    request = {
        "source_family": "alpha",
        "market": "CN",
        "exchange": "SSE",
        "source": "alpha-v1",
        "provider": "alpha-v1",
        "capability": "spot-bar",
        "timezone": "UTC",
        "units": "fraction",
        "transform": "v1",
        "symbol_mapping": "identity",
        "acquisition_log": str(tmp_path / "times.json"),
        "cells": [
            {"capability_id": "spot-bar", "day": d.isoformat(), "symbol": s, "interval": None}
            for d in [D1, D2]
            for s in ["AAA", "BBB"]
        ],
        "dal": {"sources": {"trading-calendar": ["fixture-cal"]}},
    }
    planned = backfill.plan(lib, request)
    assert len(planned["batches"]) == 1
    monkeypatch.setattr(
        backfill,
        "discover_export_providers",
        lambda *a, **kw: providers_map(
            calendar_provider(), make_row_provider("alpha-v1", "spot-bar")
        ),
    )
    result = backfill.execute(
        lib, planned, authorize=True, authorized_target=lib.root / "alpha/CN/SSE/spot-bar"
    )
    leaf = tmp_path / "alpha/CN/SSE/spot-bar"
    rows = read_snapshot(leaf, result["pin"], demand_for("spot-bar", [D1, D2], ("AAA", "BBB")))
    assert len(rows) == 4
    assert all(row["fetched_at"].utcoffset() == timedelta(0) for row in rows)
    assert list((leaf / "_backfill").rglob("acquisition.json"))


def test_backfill_real_cli_resumes_with_acquisition_evidence(tmp_path):
    plugin = tmp_path / "plugin"
    plugin.mkdir()
    (plugin / "synthetic_lake.py").write_text("""
import os
from pathlib import Path
from test_export import make_row_provider, calendar_provider

def fetch(cells):
    day = min(c.day for c in cells)
    with Path(os.environ["LAKE_TEST_CALLS"]).open("a") as stream:
        stream.write(day.isoformat() + "\\n")
    marker = Path(os.environ["LAKE_TEST_MARKER"])
    if day.month == 2 and not marker.exists():
        marker.write_text("interrupted")
        raise RuntimeError("synthetic interruption")
    return [{"day": c.day.isoformat(), "symbol": c.symbol, "known_at": c.day.isoformat() + "T00:00:00+00:00", "close": 12.0, "amount": 100.0} for c in cells]

bars = make_row_provider("alpha-v1", "spot-bar", fetch=fetch).registration.provider
calendar = calendar_provider().registration.provider
DAL_PROVIDERS = {"alpha-v1": bars, "fixture-cal": calendar}
""")
    info = plugin / "synthetic_lake-1.0.dist-info"
    info.mkdir()
    (info / "METADATA").write_text("Metadata-Version: 2.1\nName: synthetic-lake\nVersion: 1.0\n")
    (info / "entry_points.txt").write_text(
        "[joseph_dal.providers]\nalpha-v1 = synthetic_lake:bars\nfixture-cal = synthetic_lake:calendar\n"
    )
    root = tmp_path / "lake"
    root.mkdir()
    request = {
        "source_family": "alpha",
        "market": "CN",
        "exchange": "SSE",
        "source": "alpha-v1",
        "provider": "alpha-v1",
        "capability": "spot-bar",
        "timezone": "UTC",
        "units": "fraction",
        "transform": "v1",
        "symbol_mapping": "identity",
        "cells": [
            {"capability_id": "spot-bar", "day": d, "symbol": "AAA"}
            for d in ["2024-01-29", "2024-02-01"]
        ],
        "dal": {"sources": {"trading-calendar": ["fixture-cal"]}},
    }
    reqfile = tmp_path / "request.json"
    reqfile.write_text(json.dumps(request))
    env = _env()
    env["PYTHONPATH"] = os.pathsep.join([str(plugin), str(REPO / "tests"), env["PYTHONPATH"]])
    env["LAKE_TEST_CALLS"] = str(tmp_path / "calls")
    env["LAKE_TEST_MARKER"] = str(tmp_path / "marker")
    base = [sys.executable, "-m", "joseph_dal_lake.library", str(root)]
    plan_run = subprocess.run(
        base + ["backfill-plan", str(reqfile)], env=env, capture_output=True, text=True, check=True
    )
    planfile = tmp_path / "plan.json"
    planfile.write_text(plan_run.stdout)
    first = subprocess.run(
        base
        + [
            "backfill-execute",
            str(planfile),
            "--authorize-acquisition",
            "--authorize-target",
            str(root / "alpha/CN/SSE/spot-bar"),
        ],
        env=env,
        check=False,
        capture_output=True,
        text=True,
    )
    assert first.returncode != 0, first.stdout
    second = subprocess.run(
        base
        + [
            "backfill-execute",
            str(planfile),
            "--authorize-acquisition",
            "--authorize-target",
            str(root / "alpha/CN/SSE/spot-bar"),
        ],
        env=env,
        check=False,
        capture_output=True,
        text=True,
    )
    assert second.returncode == 0, second.stderr
    assert (tmp_path / "calls").read_text().splitlines() == [
        "2024-01-29",
        "2024-02-01",
        "2024-02-01",
    ]
    result = json.loads(second.stdout)
    leaf = root / "alpha/CN/SSE/spot-bar"
    rows = read_snapshot(leaf, result["pin"], demand_for("spot-bar", [D1, date(2024, 2, 1)]))
    assert len(rows) == 2


def test_backfill_cache_hit_without_acquisition_evidence_fails(tmp_path, monkeypatch):
    from joseph_dal_lake import backfill

    lib = LakeLibrary(tmp_path)
    request = {
        "source_family": "alpha",
        "market": "CN",
        "exchange": "SSE",
        "source": "alpha-v1",
        "provider": "alpha-v1",
        "capability": "spot-bar",
        "timezone": "UTC",
        "units": "fraction",
        "transform": "v1",
        "symbol_mapping": "identity",
        "cells": [{"capability_id": "spot-bar", "day": D1.isoformat(), "symbol": "AAA"}],
        "dal": {"sources": {"trading-calendar": ["fixture-cal"]}},
    }
    external = tmp_path / "external.json"
    request["acquisition_log"] = str(external)
    planned = backfill.plan(lib, request)
    bars = make_row_provider("alpha-v1", "spot-bar")
    monkeypatch.setattr(
        backfill,
        "discover_export_providers",
        lambda *a, **kw: providers_map(calendar_provider(), bars),
    )
    original = backfill._acquisition_times
    monkeypatch.setattr(
        backfill, "_acquisition_times", lambda *a: (_ for _ in ()).throw(RuntimeError("interrupt"))
    )
    with pytest.raises(RuntimeError, match="interrupt"):
        backfill.execute(
            lib, planned, authorize=True, authorized_target=lib.root / "alpha/CN/SSE/spot-bar"
        )
    evidence_path = next((tmp_path / "alpha/CN/SSE/spot-bar/_backfill").rglob("acquisition.json"))
    evidence = json.loads(evidence_path.read_text())
    evidence_path.unlink()
    monkeypatch.setattr(backfill, "_acquisition_times", original)
    with pytest.raises(ValueError, match="acquisition evidence"):
        backfill.execute(
            lib, planned, authorize=True, authorized_target=lib.root / "alpha/CN/SSE/spot-bar"
        )
    assert len(bars.calls) == 1
    external.write_text(json.dumps(evidence))
    result = backfill.execute(
        lib, planned, authorize=True, authorized_target=lib.root / "alpha/CN/SSE/spot-bar"
    )
    assert result["pin"]
    assert len(bars.calls) == 1
    assert result["production"]["current_export"]["observed_revisions"] == []
    assert result["production"]["writer"] == "unknown"


def test_terms_backfill_requires_catalog_binding(tmp_path):
    from joseph_dal_lake import backfill

    request = {
        "source_family": "alpha",
        "market": "CN",
        "exchange": "CFFEX",
        "source": "alpha-v1",
        "provider": "alpha-v1",
        "capability": "execution-terms",
        "cells": [{"capability_id": "execution-terms", "day": "2024-01-29", "symbol": None}],
        "timezone": "UTC",
        "units": "fraction",
        "transform": "v1",
        "symbol_mapping": "identity",
    }
    with pytest.raises(ValueError, match="catalog_binding"):
        backfill.plan(LakeLibrary(tmp_path), request)


def test_terms_rows_reject_partial_foreign_and_aliased_duplicate():
    from joseph_dal_lake.backfill import _check_terms_rows

    roster = {D1: ("CFFEX.IF2401", "CFFEX.IF2402")}
    row = {"day": D1, "symbol": "CFFEX.IF2401"}
    with pytest.raises(ValueError, match="roster mismatch"):
        _check_terms_rows([row], roster, "CFFEX.IF")
    with pytest.raises(ValueError, match="duplicate"):
        _check_terms_rows([row, {"day": D1, "symbol": "IF2401.CFE"}], roster, "CFFEX.IF")
    with pytest.raises(ValueError, match="identity"):
        _check_terms_rows([row, {"day": D1, "symbol": "CFFEX.IH2402"}], roster, "CFFEX.IF")
    _check_terms_rows([row, {"day": D1, "symbol": "CFFEX.IF2402"}], roster, "CFFEX.IF")


def test_terms_backfill_binds_catalog_and_reuses_complete_day(tmp_path, monkeypatch):
    from joseph_dal_lake import backfill
    from test_lake_snapshot import CAT_C2, CAT_D2, make_catalog_lake_export

    from joseph_dal.contract_binding import current_contract_binding
    from joseph_dal.row_provider import RowProviderSpec
    from joseph_dal.row_registration import register_row_provider
    from joseph_dal.schemas import default_registry

    cat_root = tmp_path / "catalog"
    cat_root.mkdir()
    item = make_catalog_lake_export(cat_root, "catalog-fixture", CAT_D2, CAT_D2, {CAT_D2}, set())
    cat_pin = publish_snapshot(
        cat_root,
        [item],
        [CAT_C2],
        cutover=Cutover(
            "CN", "future-contract-catalog", None, CAT_D2, "catalog-fixture", "catalog-fixture"
        ),
        parent=None,
    )
    term_schema = default_registry().for_capability("execution-terms")
    calls = []

    def fetch(cells):
        binding = current_contract_binding()
        assert binding is not None
        assert binding.for_day(CAT_D2) == ("CFFEX.ZZ2401",)
        calls.append(cells)
        stamp = datetime(2024, 1, 31, 9, 0, tzinfo=UTC)
        return [
            dict.fromkeys(term_schema.fields, 0.0)
            | {
                "day": CAT_D2.isoformat(),
                "symbol": "CFFEX.ZZ2401",
                "effective_from": CAT_D2.isoformat(),
                "effective_to": "2024-06-21",
                "timestamp": stamp,
                "known_at": stamp,
            }
        ]

    provider = register_row_provider(
        RowProviderSpec(
            provider_id="terms-fixture",
            capability_id="execution-terms",
            fields=term_schema.fields,
            pit_fields=term_schema.pit_fields,
            cell_key=lambda row: CoverageCell(
                "execution-terms", date.fromisoformat(row["day"]), None
            ),
            fetch=fetch,
        ),
        registry=default_registry(),
    )
    monkeypatch.setattr(
        backfill,
        "discover_export_providers",
        lambda *args, **kwargs: providers_map(calendar_provider()) | {"terms-fixture": provider},
    )
    lib = LakeLibrary(tmp_path / "terms")
    request = {
        "source_family": "terms",
        "market": "CN",
        "exchange": "CFFEX",
        "source": "terms-fixture",
        "provider": "terms-fixture",
        "capability": "execution-terms",
        "cells": [{"capability_id": "execution-terms", "day": CAT_D2.isoformat(), "symbol": None}],
        "timezone": "UTC",
        "units": "fraction",
        "transform": "v1",
        "symbol_mapping": "identity",
        "catalog_binding": {
            "product": "CFFEX.ZZ",
            "root": str(cat_root),
            "digest": cat_pin,
            "cutoffs": {CAT_D2.isoformat(): "2024-02-01T10:00:00+00:00"},
        },
        "dal": {"sources": {"trading-calendar": ["fixture-cal"]}},
    }
    plan = backfill.plan(lib, request)
    assert calls == []
    result = backfill.execute(
        lib, plan, authorize=True, authorized_target=lib.root / "terms/CN/CFFEX/execution-terms"
    )
    assert result["pin"] and len(calls) == 1
    complete = backfill.plan(lib, request)
    assert complete["batches"] == []
    assert backfill.execute(lib, complete, strict_local=True)["pin"] == result["pin"]
    assert len(calls) == 1


def test_terms_roster_rejects_legacy_alias_duplicate(tmp_path):
    from joseph_dal_lake.backfill import _terms_rosters

    from joseph_dal.row_provider import RowFetchResult, RowProviderSpec
    from joseph_dal.row_registration import register_row_provider
    from joseph_dal.schemas import default_registry

    cap = "future-contract-catalog"
    cell = CoverageCell(cap, D1, "CFFEX.IF")
    stamp = datetime(2024, 1, 29, 9, tzinfo=UTC)
    schema = default_registry().for_capability(cap)

    def fetch(cells):
        rows = [
            {
                "day": D1.isoformat(),
                "symbol": symbol,
                "product": "CFFEX.IF",
                "listing_date": "2024-01-01",
                "maturity_date": "2024-01-31",
                "multiplier": 300.0,
                "tick_size": 0.2,
                "timestamp": stamp,
                "known_at": stamp,
            }
            for symbol in ("CFFEX.IF2401", "IF2401.CFE")
        ]
        return RowFetchResult(rows, completeness={cell: stamp})

    provider = register_row_provider(
        RowProviderSpec(
            provider_id="catalog-fixture",
            capability_id=cap,
            fields=schema.fields,
            pit_fields=schema.pit_fields,
            cell_key=lambda row: cell,
            fetch=fetch,
        ),
        registry=default_registry(),
    )
    root = tmp_path / "catalog"
    root.mkdir()
    manifest = export_window(
        "catalog-fixture",
        cap,
        start=D1,
        end=D1,
        symbols=["CFFEX.IF"],
        providers=providers_map(calendar_provider()) | {"catalog-fixture": provider},
        sources={"trading-calendar": ["fixture-cal"]},
        lake_dir=root / "batch",
    )
    times = {r["record"]["revision_id"]: FETCH for c in manifest["chunks"] for r in c["revisions"]}
    pin = publish_snapshot(
        root,
        [LakeExport(manifest, times, "UTC", "fraction", "v1", "identity")],
        [cell],
        cutover=Cutover("CN", cap, None, D1, "catalog-fixture", "catalog-fixture"),
        parent=None,
    )
    request = {
        "exchange": "CFFEX",
        "catalog_binding": {
            "product": "CFFEX.IF",
            "root": str(root),
            "digest": pin,
            "cutoffs": {D1.isoformat(): "2024-01-30T10:00:00+00:00"},
        },
    }
    with pytest.raises(ValueError, match="duplicate catalog contract"):
        _terms_rosters(request, frozenset({CoverageCell("execution-terms", D1, None)}))


@pytest.mark.parametrize("product", ["CFFEX.IF", "CFFEX.IH", "CFFEX.IC", "CFFEX.IM"])
def test_terms_backfill_four_products_offline(tmp_path, monkeypatch, product):
    from joseph_dal_lake import backfill

    from joseph_dal.contract_binding import current_contract_binding
    from joseph_dal.row_provider import RowFetchResult, RowProviderSpec
    from joseph_dal.row_registration import register_row_provider
    from joseph_dal.schemas import default_registry

    cat = "future-contract-catalog"
    terms = "execution-terms"
    catalog_cell = CoverageCell(cat, D1, product)
    stamp = datetime(2024, 1, 29, 9, tzinfo=UTC)
    contract = product + "2401"
    registry = default_registry()
    catalog_schema = registry.for_capability(cat)
    terms_schema = registry.for_capability(terms)

    def catalog_fetch(cells):
        return RowFetchResult(
            [
                {
                    "day": D1.isoformat(),
                    "symbol": contract,
                    "product": product,
                    "listing_date": "2024-01-01",
                    "maturity_date": "2024-01-31",
                    "multiplier": 300.0,
                    "tick_size": 0.2,
                    "timestamp": stamp,
                    "known_at": stamp,
                }
            ],
            completeness={catalog_cell: stamp},
        )

    missing_margin = [False]

    def terms_fetch(cells):
        binding = current_contract_binding()
        assert binding is not None and binding.for_day(D1) == (contract,)
        return [
            dict.fromkeys(terms_schema.fields, 0.0)
            | {
                "day": D1.isoformat(),
                "symbol": contract,
                "effective_from": "2024-01-01",
                "effective_to": "2024-01-31",
                "timestamp": stamp,
                "known_at": stamp,
                "field_known_at": dict.fromkeys(terms_schema.fields, stamp),
                "rate": 0.001,
                "fixed_per_lot": 1.5,
                "close_rate": 0.002,
                "close_today_rate": 0.003,
                "close_fixed_per_lot": 2.5,
                "close_today_fixed_per_lot": 3.5,
                "margin_rate_long": 0.12,
                "margin_rate_short": 0.13,
                "hedge_margin_rate_long": 0.10,
                "hedge_margin_rate_short": None if missing_margin[0] else 0.11,
            }
        ]

    def provider(name, capability, schema, cell_key, fetch):
        return register_row_provider(
            RowProviderSpec(
                provider_id=name,
                capability_id=capability,
                fields=schema.fields,
                pit_fields=schema.pit_fields,
                cell_key=cell_key,
                fetch=fetch,
            ),
            registry=registry,
        )

    cat_provider = provider(
        "fixture-cat", cat, catalog_schema, lambda row: catalog_cell, catalog_fetch
    )
    terms_provider = provider(
        "fixture-terms", terms, terms_schema, lambda row: CoverageCell(terms, D1, None), terms_fetch
    )
    providers = providers_map(calendar_provider()) | {
        "fixture-cat": cat_provider,
        "fixture-terms": terms_provider,
    }
    root = tmp_path / "catalog"
    root.mkdir()
    doc = export_window(
        "fixture-cat",
        cat,
        start=D1,
        end=D1,
        symbols=[product],
        providers=providers,
        sources={"trading-calendar": ["fixture-cal"]},
        lake_dir=root / "batch",
    )
    times = {r["record"]["revision_id"]: FETCH for c in doc["chunks"] for r in c["revisions"]}
    pin = publish_snapshot(
        root,
        [LakeExport(doc, times, "UTC", "fraction", "v1", "identity")],
        [catalog_cell],
        cutover=Cutover("CN", cat, None, D1, "fixture-cat", "fixture-cat"),
        parent=None,
    )
    lib = LakeLibrary(tmp_path / "terms")
    request = {
        "source_family": "fixture",
        "market": "CN",
        "exchange": "CFFEX",
        "source": "fixture-terms",
        "provider": "fixture-terms",
        "capability": terms,
        "cells": [{"capability_id": terms, "day": D1.isoformat(), "symbol": None}],
        "timezone": "UTC",
        "units": "fraction",
        "transform": "v1",
        "symbol_mapping": "identity",
        "catalog_binding": {
            "product": product,
            "root": str(root),
            "digest": pin,
            "cutoffs": {D1.isoformat(): "2024-01-30T10:00:00+00:00"},
        },
        "dal": {"sources": {"trading-calendar": ["fixture-cal"]}},
    }
    monkeypatch.setattr(backfill, "discover_export_providers", lambda *args, **kwargs: providers)
    result = backfill.execute(
        lib,
        backfill.plan(lib, request),
        authorize=True,
        authorized_target=lib.root / "fixture/CN/CFFEX/execution-terms",
    )
    leaf = lib.root / leaf_relative_path("fixture", "CN", "CFFEX", terms)
    rows = read_snapshot(leaf, result["pin"], [CoverageCell(terms, D1, None)])
    assert len(rows) == 1 and rows[0]["symbol"] == contract
    assert [
        rows[0][name]
        for name in (
            "margin_rate_long",
            "margin_rate_short",
            "hedge_margin_rate_long",
            "hedge_margin_rate_short",
        )
    ] == [0.12, 0.13, 0.10, 0.11]
    assert [
        rows[0][name]
        for name in (
            "rate",
            "fixed_per_lot",
            "close_rate",
            "close_today_rate",
            "close_fixed_per_lot",
            "close_today_fixed_per_lot",
        )
    ] == [0.001, 1.5, 0.002, 0.003, 2.5, 3.5]

    import joseph_dal_lake

    from joseph_dal import (
        AdmissionContext,
        AdmissionRequest,
        ProviderDiscoveryError,
        admit_capabilities,
    )
    from joseph_dal.batch import discover_batch_providers
    from joseph_dal.lake_admission import LakePin

    calendar = "trading-calendar"
    calendar_cell = CoverageCell(calendar, D1, None)
    calendar_root = tmp_path / "calendar"
    calendar_doc = export_window(
        "fixture-cal",
        calendar,
        start=D1,
        end=D1,
        providers=providers,
        sources={calendar: ["fixture-cal"]},
        lake_dir=calendar_root / "batch",
    )
    calendar_times = {
        r["record"]["revision_id"]: FETCH for c in calendar_doc["chunks"] for r in c["revisions"]
    }
    calendar_pin = publish_snapshot(
        calendar_root,
        [LakeExport(calendar_doc, calendar_times, "UTC", "boolean", "v1", "identity")],
        [calendar_cell],
        cutover=Cutover("CN", calendar, None, D1, "fixture-cal", "fixture-cal"),
        parent=None,
    )
    term_cell = CoverageCell(terms, D1, None)
    pins = {
        cat: LakePin(root, pin, frozenset({catalog_cell})),
        terms: LakePin(leaf, result["pin"], frozenset({term_cell})),
        calendar: LakePin(calendar_root, calendar_pin, frozenset({calendar_cell})),
    }
    names = {cap: "lake_" + cap.replace("-", "_") for cap in pins}
    settings = {names[cap]: {"root": str(p.root), "pin": p.digest} for cap, p in pins.items()}
    registrations = discover_batch_providers(
        [joseph_dal_lake],
        provider_ids=set(names.values()),
        schemas=registry,
        provider_settings=settings,
    )
    joined_request = AdmissionRequest(
        demands={cat: {catalog_cell}, terms: {term_cell}, calendar: {calendar_cell}},
        providers=registrations,
        sources={cap: [name] for cap, name in names.items()},
        provider_settings=settings,
        work_dir=tmp_path / "joined",
        cache_dir=tmp_path / "joined-cache",
        context=AdmissionContext(
            instrument_kind="futures",
            authority_binding="futures",
            cutoff=datetime(2024, 1, 30, 10, tzinfo=UTC),
            session_days=frozenset({D1}),
            catalog_products=frozenset({product}),
        ),
        lake_snapshots=pins,
    )
    admitted = admit_capabilities(joined_request)
    manifests = {cap: admitted.capability(cap).candidates[0].result.manifest for cap in pins}
    admitted = admit_capabilities(
        replace(
            joined_request,
            read_policy="strict_local",
            cache_dir=None,
            work_dir=tmp_path / "joined-replay",
            replay_manifests=manifests,
        )
    )
    assert [row["symbol"] for row in admitted.capability(cat).events({catalog_cell})] == [contract]
    assert [row["symbol"] for row in admitted.capability(terms).events({term_cell})] == [contract]
    assert len(list(admitted.capability(calendar).events({calendar_cell}))) == 1
    for cap, pinned in pins.items():
        assert admitted.provenance[cap]["lake_snapshot"] == pinned.digest
    admitted_terms = next(admitted.capability(terms).events({term_cell}))
    for name in (
        "rate",
        "fixed_per_lot",
        "close_rate",
        "close_today_rate",
        "close_fixed_per_lot",
        "close_today_fixed_per_lot",
        "margin_rate_long",
        "margin_rate_short",
        "hedge_margin_rate_long",
        "hedge_margin_rate_short",
    ):
        assert admitted_terms["field_known_at"][name] == stamp
    if product == "CFFEX.IM":
        from joseph_dal import DalHostError

        missing_margin[0] = True
        incomplete_lib = LakeLibrary(tmp_path / "incomplete-terms")
        with pytest.raises(DalHostError, match="failed acquisition"):
            backfill.execute(
                incomplete_lib,
                backfill.plan(incomplete_lib, request),
                authorize=True,
                authorized_target=incomplete_lib.root / "fixture/CN/CFFEX/execution-terms",
            )
        incomplete_leaf = incomplete_lib.root / leaf_relative_path("fixture", "CN", "CFFEX", terms)
        assert current_snapshot(incomplete_leaf) is None
        assert current_snapshot(leaf) == result["pin"]
        assert read_snapshot(leaf, result["pin"], [term_cell])[0]["hedge_margin_rate_short"] == 0.11
    (root / f"{pin}.json").write_text("{}")
    with pytest.raises(ProviderDiscoveryError, match="invalid settings"):
        backfill.plan(lib, request)
    assert current_snapshot(leaf) == result["pin"]
    assert read_snapshot(leaf, result["pin"], [term_cell])[0]["symbol"] == contract


def test_terms_backfill_resumes_verified_bound_batch(tmp_path, monkeypatch):
    from joseph_dal_lake import backfill

    from joseph_dal.contract_binding import current_contract_binding
    from joseph_dal.row_provider import RowFetchResult, RowProviderSpec
    from joseph_dal.row_registration import register_row_provider
    from joseph_dal.schemas import default_registry

    days = (D1, date(2024, 2, 1))
    rosters = {days[0]: ("CFFEX.IF2401",), days[1]: ("CFFEX.IF2402",)}
    schema = default_registry().for_capability("execution-terms")
    calls = []

    def fetch(cells):
        day = next(iter(cells)).day
        binding = current_contract_binding()
        assert binding is not None and binding.for_day(day) == rosters[day]
        calls.append(day)
        stamp = datetime(day.year, day.month, day.day, 9, tzinfo=UTC)
        return [
            dict.fromkeys(schema.fields, 0.0)
            | {
                "day": day.isoformat(),
                "symbol": rosters[day][0],
                "effective_from": "2024-01-01",
                "effective_to": "2024-03-31",
                "timestamp": stamp,
                "known_at": stamp,
            }
        ]

    provider = register_row_provider(
        RowProviderSpec(
            provider_id="fixture-terms",
            capability_id="execution-terms",
            fields=schema.fields,
            pit_fields=schema.pit_fields,
            cell_key=lambda row: CoverageCell(
                "execution-terms", date.fromisoformat(row["day"]), None
            ),
            fetch=fetch,
        ),
        registry=default_registry(),
    )
    providers = providers_map(calendar_provider()) | {"fixture-terms": provider}
    monkeypatch.setattr(backfill, "discover_export_providers", lambda *args, **kwargs: providers)
    catalog = "future-contract-catalog"
    catalog_schema = default_registry().for_capability(catalog)
    catalog_cells = {CoverageCell(catalog, day, "CFFEX.IF") for day in days}

    def catalog_fetch(cells):
        rows = []
        clocks = {}
        for cell in cells:
            stamp = datetime(cell.day.year, cell.day.month, cell.day.day, 9, tzinfo=UTC)
            rows.append(
                {
                    "day": cell.day.isoformat(),
                    "symbol": rosters[cell.day][0],
                    "product": "CFFEX.IF",
                    "listing_date": "2024-01-01",
                    "maturity_date": "2024-03-31",
                    "multiplier": 300.0,
                    "tick_size": 0.2,
                    "timestamp": stamp,
                    "known_at": stamp,
                }
            )
            clocks[cell] = stamp
        return RowFetchResult(rows, completeness=clocks)

    cat_provider = register_row_provider(
        RowProviderSpec(
            provider_id="fixture-cat",
            capability_id=catalog,
            fields=catalog_schema.fields,
            pit_fields=catalog_schema.pit_fields,
            cell_key=lambda row: CoverageCell(
                catalog, date.fromisoformat(row["day"]), row["product"]
            ),
            fetch=catalog_fetch,
        ),
        registry=default_registry(),
    )
    cat_root = tmp_path / "catalog"
    cat_root.mkdir()
    exports = []
    for index, day in enumerate(days):
        doc = export_window(
            "fixture-cat",
            catalog,
            start=day,
            end=day,
            symbols=["CFFEX.IF"],
            providers=providers | {"fixture-cat": cat_provider},
            sources={"trading-calendar": ["fixture-cal"]},
            lake_dir=cat_root / str(index),
        )
        times = {r["record"]["revision_id"]: FETCH for c in doc["chunks"] for r in c["revisions"]}
        exports.append(LakeExport(doc, times, "UTC", "fraction", "v1", "identity"))
    cat_pin = publish_snapshot(
        cat_root,
        exports,
        catalog_cells,
        cutover=Cutover("CN", catalog, None, days[-1], "fixture-cat", "fixture-cat"),
        parent=None,
    )
    request = {
        "source_family": "fixture",
        "market": "CN",
        "exchange": "CFFEX",
        "source": "fixture-terms",
        "provider": "fixture-terms",
        "capability": "execution-terms",
        "cells": [
            {"capability_id": "execution-terms", "day": d.isoformat(), "symbol": None} for d in days
        ],
        "timezone": "UTC",
        "units": "fraction",
        "transform": "v1",
        "symbol_mapping": "identity",
        "catalog_binding": {
            "product": "CFFEX.IF",
            "root": str(cat_root),
            "digest": cat_pin,
            "cutoffs": {day.isoformat(): "2024-02-02T10:00:00+00:00" for day in days},
        },
        "dal": {"sources": {"trading-calendar": ["fixture-cal"]}},
    }
    lib = LakeLibrary(tmp_path / "terms")
    plan = backfill.plan(lib, request)
    original = backfill.export_window
    exported = []

    def interrupted(*args, **kwargs):
        exported.append(kwargs["start"])
        if len(exported) == 2:
            raise RuntimeError("interrupted")
        return original(*args, **kwargs)

    monkeypatch.setattr(backfill, "export_window", interrupted)
    with pytest.raises(RuntimeError, match="interrupted"):
        backfill.execute(
            lib,
            plan,
            authorize=True,
            authorized_target=lib.root / "fixture/CN/CFFEX/execution-terms",
        )
    leaf = lib.root / leaf_relative_path("fixture", "CN", "CFFEX", "execution-terms")
    assert current_snapshot(leaf) is None
    result = backfill.execute(
        lib, plan, authorize=True, authorized_target=lib.root / "fixture/CN/CFFEX/execution-terms"
    )
    assert calls == list(days)
    complete = backfill.plan(lib, request)
    assert complete["batches"] == []
    assert backfill.execute(lib, complete, strict_local=True)["pin"] == result["pin"]
    assert calls == list(days)
    assert result["pin"] == current_snapshot(leaf)
    assert {
        row["symbol"]
        for row in read_snapshot(
            leaf, result["pin"], [CoverageCell("execution-terms", d, None) for d in days]
        )
    } == {"CFFEX.IF2401", "CFFEX.IF2402"}


def test_legacy_host_publish_register_and_rebuild(tmp_path, monkeypatch):
    from joseph_dal import lake_snapshot

    original = lake_snapshot._snapshot_inputs

    def legacy(root, pin, demand, *, scope_only=False, research_catalog_cutoff=None):
        return original(
            root,
            pin,
            demand,
            scope_only=scope_only,
            research_catalog_cutoff=research_catalog_cutoff,
        )

    monkeypatch.setattr(lake_snapshot, "_snapshot_inputs", legacy)
    lib = LakeLibrary(tmp_path / "lake")
    leaf = lib.root / "alpha/CN/SSE/spot-bar"
    scope = demand_for("spot-bar", [D1])
    reg = lib.publish(
        "alpha", "CN", "SSE", [make_batch(leaf, "a", [D1])], scope, cutover=policy([D1])
    )
    assert current_snapshot(leaf) == reg.pin
    assert (
        lib.register_leaf(
            leaf,
            source_family="alpha",
            market="CN",
            exchange="SSE",
            acquisition_origin=NATIVE_DOWNLOAD,
        )
        == reg
    )
    assert lib.rebuild_index(backend="python") == 1
    assert lib.discover(current_only=True) == [reg]
    assert read_snapshot(leaf, reg.pin, scope)[0]["close"] == 10 + D1.day


@pytest.fixture
def reader_library(tmp_path):
    lib = LakeLibrary(tmp_path / "lake")
    leaf = lib.root / "alpha/CN/SSE/spot-bar"
    lib.publish(
        "alpha",
        "CN",
        "SSE",
        [make_batch(leaf, "a", [D1])],
        demand_for("spot-bar", [D1]),
        cutover=policy([D1]),
    )
    return lib


@pytest.mark.parametrize("existing", [False, True])
def test_incompatible_reader_rejected_before_current_changes(reader_library, monkeypatch, existing):
    from joseph_dal import lake_snapshot

    lib = reader_library
    before = lib.discover()
    family = "alpha" if existing else "fresh"
    leaf = lib.root / family / "CN/SSE/spot-bar"
    batch = make_batch(leaf, "next", [D1, D2])
    pin = current_snapshot(leaf)

    def incompatible(root, pin, demand, *, scope_only=False):
        pytest.fail("incompatible reader was called")

    monkeypatch.setattr(lake_snapshot, "_snapshot_inputs", incompatible)
    with pytest.raises(TypeError, match="research_catalog_cutoff"):
        lib.publish(
            family,
            "CN",
            "SSE",
            [batch],
            demand_for("spot-bar", [D1, D2]),
            cutover=policy([D1, D2]),
        )
    assert current_snapshot(leaf) == pin
    assert lib.discover() == before


def test_reader_type_error_is_not_retried(reader_library, monkeypatch):
    from joseph_dal import lake_snapshot

    calls = []

    def broken(root, pin, demand, *, research_catalog_cutoff=None, populate_cache=True):
        calls.append(populate_cache)
        raise TypeError("reader failure")

    monkeypatch.setattr(lake_snapshot, "_snapshot_inputs", broken)
    with pytest.raises(TypeError, match="reader failure"):
        reader_library.rebuild_index(backend="python")
    assert calls == [False]


def test_cold_rebuild_verifies_rows_without_populating_replay_cache(tmp_path, monkeypatch):
    from joseph_dal import lake_snapshot

    lib = LakeLibrary(tmp_path / "lake")
    leaf = lib.root / "alpha" / "CN" / "SSE" / "spot-bar"
    scope = demand_for("spot-bar", [D1])
    reg = lib.publish(
        "alpha", "CN", "SSE", [make_batch(leaf, "a", [D1])], scope, cutover=policy([D1])
    )
    lake_snapshot._clear_snapshot_pure_cache()
    select = lake_snapshot._select
    calls = []

    def track(*args, **kwargs):
        calls.append(args[2])
        return select(*args, **kwargs)

    monkeypatch.setattr(lake_snapshot, "_select", track)
    assert lib.rebuild_index(backend="python") == 1
    assert calls == [scope]
    assert not lake_snapshot._PURE_CACHE
    rows = read_snapshot(leaf, reg.pin, scope)
    rows[0]["close"] = -1
    assert read_snapshot(leaf, reg.pin, scope)[0]["close"] != -1
    assert calls == [scope, scope]
    assert lib.discover() == [reg]


def test_rebuild_rejects_wrong_row_source_and_preserves_index(tmp_path, monkeypatch):
    from joseph_dal import lake_snapshot

    lib = LakeLibrary(tmp_path / "lake")
    leaf = lib.root / "alpha" / "CN" / "SSE" / "spot-bar"
    scope = demand_for("spot-bar", [D1])
    reg = lib.publish(
        "alpha", "CN", "SSE", [make_batch(leaf, "a", [D1])], scope, cutover=policy([D1])
    )
    lake_snapshot._clear_snapshot_pure_cache()
    select = lake_snapshot._select

    def wrong_source(*args, **kwargs):
        result = select(*args, **kwargs)
        result[0][0]["data_provider"] = "other"
        return result

    monkeypatch.setattr(lake_snapshot, "_select", wrong_source)
    with pytest.raises(ValueError, match="rows disagree"):
        lib.rebuild_index(backend="python")
    assert lib.discover() == [reg]


@pytest.fixture
def two_leaf_library(tmp_path):
    lib = LakeLibrary(tmp_path / "lake")
    for name in ("alpha", "beta"):
        leaf = lib.root / name / "CN" / "SSE" / "spot-bar"
        lib.publish(
            name,
            "CN",
            "SSE",
            [make_batch(leaf, name, [D1])],
            demand_for("spot-bar", [D1]),
            cutover=policy([D1]),
        )

    return lib


@pytest.mark.parametrize("workers", [1, 2])
def test_interrupted_rebuild_keeps_existing_coverage(two_leaf_library, monkeypatch, workers):
    lib = two_leaf_library

    def contents():
        conn = sqlite3.connect(lib.index_path)
        try:
            assert lib._index_current(conn)
            return (
                conn.execute("SELECT * FROM registrations ORDER BY leaf, pin").fetchall(),
                conn.execute("SELECT * FROM coverage ORDER BY leaf, pin, day, symbol").fetchall(),
            )
        finally:
            conn.close()

    before = contents()
    assert len(before[0]) == len(before[1]) == 2
    insert = lib._index_registration

    def interrupt(conn, reg):
        insert(conn, reg)
        raise RuntimeError("interrupted after first pin")

    monkeypatch.setattr(lib, "_index_registration", interrupt)
    with pytest.raises(RuntimeError, match="interrupted"):
        lib.rebuild_index(workers=workers)
    assert contents() == before


@pytest.mark.parametrize("workers", [True, 0, -1, 1.5, 33])
def test_rebuild_worker_bounds(tmp_path, workers):
    lib = LakeLibrary(tmp_path)
    with pytest.raises(ValueError, match="workers"):
        lib.rebuild_index(workers=workers)
    assert not lib.index_path.exists()


def test_parallel_rebuild_sorted_parent_writes(two_leaf_library, monkeypatch, capsys):
    lib = two_leaf_library
    expected = lib.discover()
    original = lib._index_registration
    writes = []

    def record(conn, reg):
        with pytest.raises(LakeLockError), lib.writer_lock():
            pytest.fail("writer lock released before indexing")
        writes.append((os.getpid(), reg.leaf, reg.pin))
        original(conn, reg)

    monkeypatch.setattr(LakeLibrary, "_index_registration", staticmethod(record))
    lib.index_path.unlink()
    assert main([str(lib.root), "rebuild-index", "--workers", "3"]) == 0
    assert json.loads(capsys.readouterr().out) == {"indexed": 2}
    assert writes == sorted((os.getpid(), r.leaf, r.pin) for r in expected)
    assert lib.discover() == expected


def test_parallel_verification_failure_keeps_index(two_leaf_library):
    lib = two_leaf_library
    before = lib.index_path.read_bytes()
    paths = sorted(lib.registrations_dir.rglob("*.json"))
    for path in paths:
        record = json.loads(path.read_bytes())
        record["cell_count"] += 1
        path.write_text(json.dumps(record))
    for workers in (1, 2):
        with pytest.raises(ValueError, match="registration record disagrees") as exc:
            lib.rebuild_index(workers=workers)
        assert str(paths[0]) in str(exc.value)
    assert lib.index_path.read_bytes() == before


def _crash_verifier(root, path):
    from multiprocessing import parent_process

    assert parent_process() is not None
    os._exit(7)


def test_parallel_worker_crash_does_not_publish(two_leaf_library, monkeypatch):
    from concurrent.futures.process import BrokenProcessPool

    from joseph_dal_lake import library

    lib = two_leaf_library
    lib.index_path.unlink()
    with monkeypatch.context() as patch:
        patch.setattr(library, "_verify_registration_file", _crash_verifier)
        with pytest.raises(BrokenProcessPool):
            lib.rebuild_index(workers=2, backend="python")
    assert not lib.index_path.exists()
    assert lib.rebuild_index(workers=2) == 2


def _rebuild_plugins(monkeypatch, *plugins):
    from importlib import metadata
    from types import SimpleNamespace

    def discover(*, group, name):
        assert (group, name) == ("joseph_dal_lake.rebuild", "native")
        return [SimpleNamespace(load=lambda p=plugin: p) for plugin in plugins]

    monkeypatch.setattr(metadata, "entry_points", discover)


def test_backend_selection_and_python_bypass(two_leaf_library, monkeypatch, capsys):
    from concurrent.futures import ThreadPoolExecutor

    from joseph_dal_lake.library import _verify_registration_file

    lib = two_leaf_library
    expected = lib.discover()
    calls = []

    def plugin(version):
        assert version == 1

        def pool(n):
            calls.append(n)
            return ThreadPoolExecutor(n)

        return pool, _verify_registration_file

    _rebuild_plugins(monkeypatch, plugin)
    assert lib.rebuild_index() == 2
    assert main([str(lib.root), "rebuild-index", "--backend", "native", "--workers", "2"]) == 0
    assert json.loads(capsys.readouterr().out) == {"indexed": 2}
    assert calls == [1, 2]
    assert lib.discover() == expected

    from importlib import metadata

    monkeypatch.setattr(metadata, "entry_points", lambda **kw: pytest.fail("unexpected discovery"))
    assert lib.rebuild_index(backend="python") == 2
    lib.index_path.unlink()
    assert lib.discover() == expected
    with pytest.raises(ValueError, match="backend"):
        lib.rebuild_index(backend="other")
    with pytest.raises(SystemExit):
        main([str(lib.root), "rebuild-index", "--backend", "other"])


def test_rebuild_missing_backend(tmp_path, monkeypatch):
    import warnings

    _rebuild_plugins(monkeypatch)
    lib = LakeLibrary(tmp_path)
    with pytest.raises(RuntimeError, match="not installed"):
        lib.rebuild_index(backend="native")
    assert not lib.index_path.exists()
    with warnings.catch_warnings():
        warnings.simplefilter("error")
        assert lib.rebuild_index() == 0


@pytest.mark.parametrize("kind", ["abi", "duplicate", "import", "invalid"])
def test_incompatible_backend_before_collection(two_leaf_library, monkeypatch, kind):
    def plugin(version):
        if kind == "import":
            raise ImportError("missing extension")
        if kind == "invalid":
            return None, None
        raise RuntimeError("incompatible verifier")

    _rebuild_plugins(monkeypatch, *([plugin] * (2 if kind == "duplicate" else 1)))
    lib = two_leaf_library
    lib.index_path.unlink()
    with pytest.raises(RuntimeError, match="unavailable"):
        lib.rebuild_index(backend="native")
    assert not lib.index_path.exists()
    with pytest.warns(RuntimeWarning, match="using Python"):
        assert lib.rebuild_index() == 2


def test_rebuild_probe_redacts_plugin_details(tmp_path, monkeypatch):
    import traceback

    def fail(*args, **kwargs):
        raise OSError("private-plugin-detail")

    from importlib import metadata

    for stage in ("discovery", "probe"):
        if stage == "discovery":
            monkeypatch.setattr(metadata, "entry_points", fail)
        else:
            _rebuild_plugins(monkeypatch, fail)
        lib = LakeLibrary(tmp_path / stage)
        with pytest.raises(RuntimeError, match="compatibility check failed") as error:
            lib.rebuild_index(backend="native")
        assert "private-plugin-detail" not in "".join(traceback.format_exception(error.value))
        with pytest.warns(RuntimeWarning, match="using Python") as caught:
            assert lib.rebuild_index() == 0
        assert all("private-plugin-detail" not in str(w.message) for w in caught)


@pytest.mark.parametrize("stage", ["executor", "verify"])
def test_no_fallback_after_backend_selection(two_leaf_library, monkeypatch, stage):
    from concurrent.futures import ThreadPoolExecutor

    lib = two_leaf_library
    before = lib.index_path.read_bytes()

    def fail(*args):
        raise RuntimeError("failed after selection")

    pool = fail if stage == "executor" else ThreadPoolExecutor
    _rebuild_plugins(monkeypatch, lambda version: (pool, fail))
    with pytest.raises(RuntimeError, match="failed after selection"):
        lib.rebuild_index()
    assert lib.index_path.read_bytes() == before
    with lib.writer_lock():
        pass
