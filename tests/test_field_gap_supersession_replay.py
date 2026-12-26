import json
from datetime import UTC, date, datetime, timedelta

import pytest
from conftest import v1_test_registry

from joseph_dal.batch import select_preflight
from joseph_dal.coverage import CoverageCell
from joseph_dal.preflight import GapError, SourceSpec, preflight
from joseph_dal.row_provider import RowProviderSpec
from joseph_dal.row_registration import register_row_provider
from joseph_dal.schemas import CONTRACT_DAY
from joseph_dal.streaming import open_stream
from joseph_dal.verify import admit_receipt_file

DAY = date(2024, 1, 2)
STAMP = datetime(2024, 1, 2, 7, 0, tzinfo=UTC)
PRODUCT = "CFFEX.IF"
CONTRACT_A = "CFFEX.IF2502"
CONTRACT_B = "CFFEX.IF2503"
CELL = CoverageCell("future-bar", DAY, PRODUCT)


def _row(contract, *, settle=10.5, missing_settle=False):
    row = {
        "day": DAY.isoformat(),
        "symbol": contract,
        "product": PRODUCT,
        "timestamp": STAMP,
        "known_at": STAMP,
        "open": 10.0,
        "high": 11.0,
        "low": 9.5,
        "close": 10.8,
        "volume": 12.0,
        "open_interest": 50.0,
        "settle": settle,
        "amount": 120.0,
        "amount_basis": "vendor_reported",
        "amount_derived_from": None,
        "amount_estimator": None,
        "amount_estimator_version": None,
        "amount_exact": None,
        "listing_date": DAY - timedelta(days=30),
        "maturity_date": DAY + timedelta(days=30),
        "multiplier": 300.0,
        "margin_rate": 0.12,
    }
    if missing_settle:
        row["settle"] = None
        row["missing"] = ["settle"]
    return row


def _registration(fetch):
    spec = RowProviderSpec(
        provider_id="supersede-fixture",
        capability_id="future-bar",
        fields=tuple(n for n in CONTRACT_DAY.fields if not n.endswith(("_long", "_short"))),
        pit_fields=(),
        cell_key=lambda row: CoverageCell(
            "future-bar", date.fromisoformat(row["day"]), row["product"]
        ),
        fetch=fetch,
    )
    return register_row_provider(spec, registry=v1_test_registry())


def _run(fetch, tmp_path):
    registration = _registration(fetch)
    result = select_preflight(
        [CELL],
        [registration.provider_id],
        {registration.provider_id: registration},
        work_dir=tmp_path / "work",
        cache_dir=tmp_path / "cache",
    )[1]
    return registration, result


def _decoded(provider, revisions):
    stream = open_stream(revisions, "future-bar", provider)
    rows = []
    try:
        while True:
            try:
                rows.append(stream.next())
            except StopIteration:
                break
    finally:
        stream.close()
    return rows


def _weak_root(tmp_path, manifest):
    roots = sorted(
        p
        for p in (tmp_path / "cache").glob("provider-*/*")
        if p.is_dir() and (p / "receipt.json").exists()
    )
    weak = [
        root
        for root in roots
        if admit_receipt_file(root, "receipt.json").record.revision_id
        in manifest["superseded_revisions"]
    ]
    assert len(weak) == 1
    return weak


def test_superseding_requery_replays_one_complete_row_per_contract(tmp_path):
    calls = []

    def fetch(cells):
        calls.append(cells)
        if len(calls) == 1:
            return [_row(CONTRACT_A), _row(CONTRACT_B, missing_settle=True)]
        return [_row(CONTRACT_A), _row(CONTRACT_B)]

    registration, result = _run(fetch, tmp_path)
    assert len(calls) == 2
    assert calls[1] == frozenset({CELL})
    manifest = result.manifest
    assert manifest["status"] == "success"
    assert manifest["gaps"] == []
    assert manifest["field_gaps"] == []
    assert len(manifest["superseded_revisions"]) == 1
    assert len(manifest["revisions"]) == 1

    rows = _decoded(registration.provider, result.revisions)
    assert sorted(row["symbol"] for row in rows) == [CONTRACT_A, CONTRACT_B]
    assert all(row["settle"] == 10.5 and not row.get("missing") for row in rows)

    replayed = preflight(
        [CELL],
        SourceSpec(registration.provider, manifest=manifest),
        persist_manifest=False,
    )
    replay_rows = _decoded(registration.provider, replayed.revisions)
    assert sorted(row["symbol"] for row in replay_rows) == [CONTRACT_A, CONTRACT_B]
    assert all(row["settle"] == 10.5 for row in replay_rows)

    weak_roots = _weak_root(tmp_path, manifest)
    pinned = preflight(
        [CELL],
        SourceSpec(registration.provider, revisions=tuple(weak_roots)),
        persist_manifest=False,
    )
    pinned_rows = _decoded(registration.provider, pinned.revisions)
    assert sorted(row["symbol"] for row in pinned_rows) == [CONTRACT_A, CONTRACT_B]
    assert any(row.get("settle") is None for row in pinned_rows)


def test_partial_requery_leaving_contract_a_missing_fails_closed(tmp_path):
    calls = []

    def fetch(cells):
        calls.append(calls)
        if len(calls) == 1:
            return [_row(CONTRACT_A), _row(CONTRACT_B, missing_settle=True)]
        return [_row(CONTRACT_B)]

    with pytest.raises(GapError) as caught:
        _run(fetch, tmp_path)
    assert len(calls) == 2
    exc = caught.value
    assert exc.gaps == {CELL}
    payload = json.loads(json.dumps(exc.payload))
    assert any(entry.get("contract") == CONTRACT_A for entry in payload["field_gaps"])
    on_disk = json.loads((tmp_path / "work" / "manifest.json").read_text())
    assert on_disk["status"] == "failure"
    assert on_disk["gaps"]
    assert on_disk["field_gaps"]
