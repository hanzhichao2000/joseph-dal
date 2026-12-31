import base64
import hashlib
import json
import sqlite3

import pytest
from joseph_dal_akshare import observations as ak


def identity(**changes):
    value = {
        "source": "akshare",
        "endpoint": "etf-daily-kline-v1",
        "symbols": ["510050.SH"],
        "start": "2026-12-25",
        "end": "2026-12-28",
        "fields": ak._FIELDS,
        "revision": "akshare-1.21.2-eastmoney-unadjusted-v1",
    }
    value.update(changes)
    return value


def receipt(data=None):
    if data is None:
        data = {
            "rc": 0,
            "data": {
                "code": "510050",
                "market": 1,
                "klines": ["2026-12-25,1,2,3,0.5,100,200,1,2,3,4"],
            },
        }
    body = json.dumps(data).encode()
    return json.dumps(
        {
            "version": 1,
            "received_at": "2026-12-30T04:00:00+00:00",
            "sha256": hashlib.sha256(body).hexdigest(),
            "body_base64": base64.b64encode(body).decode(),
        }
    ).encode()


def database(path, records):
    with sqlite3.connect(path) as db:
        db.execute(
            "CREATE TABLE requests (principal TEXT, state TEXT, identity TEXT, receipt BLOB, digest TEXT)"
        )
        for principal, state, ident, body, digest in records:
            db.execute(
                "INSERT INTO requests VALUES(?,?,?,?,?)",
                (principal, state, json.dumps(ident), body, digest),
            )


def record(ident=None, body=None, principal="etf-cn-public-v1", state="sealed", digest=None):
    body = body if body is not None else receipt()
    return (
        principal,
        state,
        ident or identity(),
        body,
        digest or hashlib.sha256(body).hexdigest(),
    )


def test_load_scoped_and_readonly(tmp_path):
    path = tmp_path / "ledger.sqlite3"
    database(path, [record()])
    before = path.read_bytes()
    assert ak.load(path, {("510050.SH", "2026-12-25")}) == [
        {
            "symbol": "510050.SH",
            "day": "2026-12-25",
            "open": 1.0,
            "high": 3.0,
            "low": 0.5,
            "close": 2.0,
            "volume": 100.0,
            "amount": 200.0,
            "received_at": "2026-12-30T04:00:00+00:00",
            "revision": "sha256:" + hashlib.sha256(receipt()).hexdigest(),
        }
    ]
    assert ak.load(path, {("510050.SH", "2026-12-28")}) == []
    assert path.read_bytes() == before


def test_missing_and_filtered(tmp_path):
    key = {("510050.SH", "2026-12-25")}
    assert ak.load(tmp_path / "missing", key) == []
    path = tmp_path / "ledger"
    database(path, [record(principal="other"), record(state="unknown")])
    assert ak.load(path, key) == []


def test_reject_duplicate_and_incompatible(tmp_path):
    path = tmp_path / "ledger"
    database(path, [record(), record()])
    with pytest.raises(ValueError, match="duplicate"):
        ak.load(path, {("510050.SH", "2026-12-25")})
    path.unlink()
    database(path, [record(identity(revision="unknown"))])
    with pytest.raises(ValueError, match="incompatible"):
        ak.load(path, {("510050.SH", "2026-12-25")})


@pytest.mark.parametrize(
    "data",
    [
        {"data": {"klines": []}},
        {"rc": 1, "data": None},
        {
            "data": {
                "code": "510050",
                "market": 1,
                "klines": ["2026-12-25,1,2,3,0.5,-1,1,1,1,1,1"],
            }
        },
        {
            "data": {
                "code": "510050",
                "market": 1,
                "klines": ["2026-12-25,1,2,3,0.5,1,nan,1,1,1,1"],
            }
        },
        {
            "data": {
                "code": "510050",
                "market": 1,
                "klines": ["2026-12-29,1,2,3,0.5,1,1,1,1,1,1"],
            }
        },
    ],
)
def test_bad_data_rejected(tmp_path, data):
    path = tmp_path / "ledger"
    database(path, [record(body=receipt(data))])
    with pytest.raises(ValueError):
        ak.load(path, {("510050.SH", "2026-12-25")})


def test_corrupt_receipt_and_body(tmp_path):
    path = tmp_path / "ledger"
    database(path, [record(digest="0" * 64)])
    with pytest.raises(ValueError, match="digest"):
        ak.load(path, {("510050.SH", "2026-12-25")})
    path.unlink()
    item = json.loads(receipt())
    item["sha256"] = "0" * 64
    database(path, [record(body=json.dumps(item).encode())])
    with pytest.raises(ValueError, match="digest"):
        ak.load(path, {("510050.SH", "2026-12-25")})


def test_scope_rejected(tmp_path):
    with pytest.raises(ValueError):
        ak.load(tmp_path / "missing", {("wrong", "2026-12-25")})


def test_sealed_receipt_to_registered_snapshot(tmp_path):
    from joseph_dal_lake.etf_sync import Driver
    from joseph_dal_lake.observations import read

    from joseph_dal.sync import _digest

    ledger = tmp_path / "ledger.sqlite3"
    root = tmp_path / "lake"
    day = "2025-01-02"
    body = receipt(
        {
            "rc": 0,
            "data": {"code": "510050", "market": 1, "klines": [day + ",1,2,3,0.5,100,200,1,2,3,4"]},
        }
    )
    database(ledger, [record(identity(start=day, end=day), body)])
    request = {
        "command": "sync",
        "dataset": "etf-local",
        "cohort": "pilot",
        "mode": "full",
        "source": "akshare",
        "start": day,
        "end": day,
        "root": str(root),
        "config": {
            "symbols": ["510050.SH"],
            "days": [day],
            "calendar_start": day,
            "calendar_end": day,
            "cne_roots": [str(tmp_path / "unused")],
            "ak_ledger": str(ledger),
        },
    }
    driver = Driver()
    pin = None
    for mode, count in [("full", 1), ("update", 0), ("full", 0)]:
        request["mode"] = mode
        plan = driver.preview(request)
        if pin is None:
            assert not root.exists()
        assert plan["leaves"][0]["insert"] == count
        result = driver.execute(request, plan, _digest({"request": request, "plan": plan}))
        assert result["complete"] and not result["research_ready"]
        leaf = result["leaves"][0]
        assert leaf["status"] == "verified" and leaf["pin"]
        assert pin is None or leaf["pin"] == pin
        pin = leaf["pin"]
        actual, rows = read(root, "akshare", "SSE", pin)
        assert actual == pin and rows == ak.load(ledger, {("510050.SH", day)})
