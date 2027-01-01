"""Synthetic regression tests for scoped research reads."""

import hashlib
import json
from dataclasses import asdict
from datetime import UTC, date, datetime, timedelta

import pytest

from joseph_dal.research_read_guard import guard_rows, research_close_context
from joseph_dal.research_settlement import DailyEvidence, decide


def digest(path):
    return hashlib.sha256(path.read_bytes()).hexdigest()


@pytest.fixture
def sample(tmp_path):
    day = date(2024, 1, 3)
    time = datetime(2024, 1, 3, 10, tzinfo=UTC)
    evidence = DailyEvidence(
        "EX.X1", day, 0, 100, time, time, "a" * 64, "source", "unit", "raw", True, True
    )
    decision = decide(
        evidence,
        expected_contract=evidence.contract,
        expected_day=day,
        cutoff=time,
        research_view=time,
        allow_estimate=True,
    )
    receipt = dict(asdict(decision), day=str(day), symbol=evidence.contract, basis="close")
    root = tmp_path / "lake"
    root.mkdir()
    bundle = tmp_path / "bundle.json"
    bundle.write_text(json.dumps({"roles": {"future-bar": {"root": "lake", "pin": "b" * 64}}}))
    sidecar = tmp_path / "sidecar.json"
    document = {
        "bundle_sha256": digest(bundle),
        "pin": "b" * 64,
        "policy": "research-close-v1",
        "estimates": [receipt],
    }

    def save():
        sidecar.write_text(json.dumps(document, default=str))

    save()
    row = {
        "day": day,
        "symbol": evidence.contract,
        "settle": 100,
        "close": 100,
        "settlement_estimated": True,
        "settlement_basis": "close",
        "settlement_evidence": decision.identity,
        "timestamp": time,
        "known_at": time,
        "availability": {"settle": time},
        "field_known_at": {"settle": time},
    }

    def context():
        return research_close_context(
            bundle=bundle,
            bundle_sha256=digest(bundle),
            sidecar=sidecar,
            sidecar_sha256=digest(sidecar),
        )

    return root, row, context, document, save, time


def test_scoped_reads_and_warm_isolation(sample):
    root, row, context, _, _, _ = sample
    # Reuse the identical in-memory row on every call to model a warm cache.
    for _ in range(2):
        with pytest.raises(ValueError):
            guard_rows(root, "b" * 64, [row])
        with context():
            guard_rows(root, "b" * 64, [row])
    with pytest.raises(ValueError):
        guard_rows(root, "b" * 64, [row])


@pytest.mark.parametrize(
    "field,value",
    [
        ("symbol", "EX.X2"),
        ("settle", 101),
        ("close", 101),
        ("settlement_evidence", "bad"),
        ("settlement_estimated", False),
        ("settlement_basis", "other"),
    ],
)
def test_bad_rows_fail(sample, field, value):
    root, row, context, _, _, _ = sample
    with context(), pytest.raises(ValueError):
        guard_rows(root, "b" * 64, [dict(row, **{field: value})])


def test_wrong_pin_and_root(sample, tmp_path):
    root, row, context, _, _, _ = sample
    with context():
        for badroot, pin in [(root, "c" * 64), (tmp_path, "b" * 64)]:
            with pytest.raises(ValueError):
                guard_rows(badroot, pin, [row])


@pytest.mark.parametrize("field", ["visible_at", "reason", "estimated", "policy"])
def test_receipt_fields_required(sample, field):
    _, _, context, document, save, _ = sample
    del document["estimates"][0][field]
    save()
    with pytest.raises((ValueError, KeyError, TypeError)), context():
        pass


@pytest.mark.parametrize("field", ["timestamp", "known_at", "availability", "field_known_at"])
def test_row_clocks_must_align(sample, field):
    root, row, context, _, _, time = sample
    late = time + timedelta(seconds=1)
    value = {"settle": late} if field in ("availability", "field_known_at") else late
    with context(), pytest.raises(ValueError):
        guard_rows(root, "b" * 64, [dict(row, **{field: value})])
