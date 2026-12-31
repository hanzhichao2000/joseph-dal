import json
import sqlite3

import pytest
from joseph_dal_lake import market_delivery
from joseph_dal_lake.library import LakeLibrary
from joseph_dal_lake.observations import append


def row(symbol="510050.SH", day="2025-01-02"):
    return {
        "symbol": symbol,
        "day": day,
        "open": 10,
        "high": 12,
        "low": 9,
        "close": 11,
        "volume": 100,
        "amount": 1100,
        "received_at": "2025-01-02T16:00:00+08:00",
        "revision": "r1",
    }


def leaf(exchange):
    return f"daily-observations-cne/CN/{exchange}/customized-data"


def test_commit_history_stale_and_partial(tmp_path):
    a = append(tmp_path, "cne", "SSE", [row()], None)
    b = append(tmp_path, "cne", "SZSE", [row("159001.SZ")], None)
    pins = {leaf("SSE"): a, leaf("SZSE"): b}
    assert market_delivery.read(tmp_path) is None
    first = market_delivery.commit(tmp_path, None, "a" * 64, pins, lambda: pins.copy())
    assert market_delivery.read(tmp_path) == first
    newer = append(tmp_path, "cne", "SSE", [row(day="2025-01-03")], a)
    updated = {**pins, leaf("SSE"): newer}
    with pytest.raises(ValueError, match="verified collection"):
        market_delivery.commit(
            tmp_path, first["digest"], "b" * 64, updated, lambda: {leaf("SSE"): newer}
        )
    assert market_delivery.read(tmp_path) == first
    second = market_delivery.commit(
        tmp_path, first["digest"], "b" * 64, updated, lambda: updated.copy()
    )
    assert second["generation"] == 2
    assert (
        json.loads(
            (tmp_path / ".market-delivery/versions" / (first["digest"] + ".json")).read_text()
        )["pins"]
        == pins
    )
    with pytest.raises(ValueError, match="stale delivery"):
        market_delivery.commit(tmp_path, first["digest"], "b" * 64, updated, lambda: updated)
    with pytest.raises(ValueError, match="drop"):
        market_delivery.commit(
            tmp_path, second["digest"], "b" * 64, {leaf("SSE"): newer}, lambda: {leaf("SSE"): newer}
        )
    assert market_delivery.read(tmp_path) == second


def test_missing_registration_index_and_current_fail_closed(tmp_path):
    pin = append(tmp_path, "cne", "SSE", [row()], None)
    pins = {leaf("SSE"): pin}
    lib = LakeLibrary(tmp_path, create=False)
    with sqlite3.connect(lib.index_path) as conn:
        conn.execute("DELETE FROM coverage WHERE leaf=? AND pin=?", (leaf("SSE"), pin))
    with pytest.raises(ValueError, match="coverage mismatch"):
        market_delivery.commit(tmp_path, None, "a" * 64, pins, lambda: pins)
    assert market_delivery.read(tmp_path) is None
    lib.rebuild_index()
    lib._record_path(leaf("SSE"), pin).unlink()
    with pytest.raises(ValueError):
        market_delivery.commit(tmp_path, None, "a" * 64, pins, lambda: pins)
    assert market_delivery.read(tmp_path) is None


def test_verifier_failure_and_invalid_inputs(tmp_path):
    pin = append(tmp_path, "cne", "SSE", [row()], None)
    pins = {leaf("SSE"): pin}

    def fail():
        raise RuntimeError("readback failed")

    with pytest.raises(RuntimeError, match="readback"):
        market_delivery.commit(tmp_path, None, "a" * 64, pins, fail)
    assert market_delivery.read(tmp_path) is None
    with pytest.raises(ValueError):
        market_delivery.commit(tmp_path, None, "a" * 64, {"../outside": pin}, lambda: pins)


def test_rejects_leaf_rollback(tmp_path):
    old = append(tmp_path, "cne", "SSE", [row()], None)
    newer = append(tmp_path, "cne", "SSE", [row(day="2025-01-03")], old)
    pins = {leaf("SSE"): newer}
    first = market_delivery.commit(tmp_path, None, "a" * 64, pins, lambda: pins)
    (tmp_path / leaf("SSE") / "CURRENT").write_text(old)
    old_pins = {leaf("SSE"): old}
    with pytest.raises(ValueError, match="not a descendant"):
        market_delivery.commit(tmp_path, first["digest"], "b" * 64, old_pins, lambda: old_pins)
    assert market_delivery.read(tmp_path) == first


def test_corrupt_history_is_rejected(tmp_path):
    pin = append(tmp_path, "cne", "SSE", [row()], None)
    pins = {leaf("SSE"): pin}
    first = market_delivery.commit(tmp_path, None, "a" * 64, pins, lambda: pins)
    market_delivery.commit(tmp_path, first["digest"], "b" * 64, pins, lambda: pins)
    (tmp_path / ".market-delivery/versions" / (first["digest"] + ".json")).write_text("{}")
    with pytest.raises(ValueError, match="receipt"):
        market_delivery.read(tmp_path)
