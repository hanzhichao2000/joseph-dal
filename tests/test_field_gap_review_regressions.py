import json
import shutil
from datetime import UTC, date, datetime
from pathlib import Path

import pytest

from joseph_dal.batch import _BatchSource, select_preflight
from joseph_dal.counters import report_transport_attempt
from joseph_dal.coverage import CoverageCell
from joseph_dal.exceptions import UnsupportedDemand
from joseph_dal.preflight import GapError, SourceSpec, _preflight, preflight
from joseph_dal.row_provider import RowProviderSpec
from joseph_dal.row_registration import register_row_provider
from joseph_dal.schemas import CONTRACT_DAY, default_registry
from joseph_dal.streaming import open_stream
from joseph_dal.verify import admit_receipt_file

DAY1 = date(2024, 1, 2)
DAY2 = date(2024, 1, 3)
STAMP = datetime(2024, 1, 2, 7, 0, tzinfo=UTC)


def _spot_row(day, symbol="AAA", *, close=10.0, missing_close=False):
    row = {
        "day": day.isoformat(),
        "symbol": symbol,
        "timestamp": STAMP,
        "known_at": STAMP,
        "open": close if close is not None else 10.0,
        "high": close if close is not None else 10.0,
        "low": close if close is not None else 10.0,
        "close": close,
        "volume": 5.0,
    }
    if missing_close:
        row["missing"] = ["close"]
    return row


def _spot_registration(provider_id="rev-fixture", fetch=None, source_identity=None):
    spec = RowProviderSpec(
        provider_id=provider_id,
        capability_id="spot-bar",
        fields=("open", "high", "low", "close", "volume"),
        pit_fields=(),
        cell_key=lambda row: CoverageCell(
            "spot-bar", date.fromisoformat(row["day"]), row["symbol"]
        ),
        fetch=fetch or (lambda cells: [_spot_row(cell.day, cell.symbol) for cell in cells]),
        source_identity=source_identity,
    )
    return register_row_provider(spec, registry=default_registry(), transports=("file",))


def _future_row(contract, product="CFFEX.IF", *, settle=10.5, missing_settle=False):
    row = {
        "day": DAY1.isoformat(),
        "symbol": contract,
        "product": product,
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
    }
    if missing_settle:
        row["settle"] = None
        row["missing"] = ["settle"]
    return row


def _product_registration(fetch, contracts_by_day=None):
    fields = tuple(
        name
        for name in CONTRACT_DAY.fields
        if name
        not in (
            "listing_date",
            "maturity_date",
            "multiplier",
            "margin_rate",
        )
    )
    spec = RowProviderSpec(
        provider_id="product-reg",
        capability_id="future-bar",
        fields=fields,
        pit_fields=(),
        cell_key=lambda row: CoverageCell(
            "future-bar", date.fromisoformat(row["day"]), row["product"]
        ),
        fetch=fetch,
    )
    reg = register_row_provider(spec, registry=default_registry())
    if contracts_by_day is not None:
        reg.provider.demanded_contracts = contracts_by_day
    return reg


def _drain(provider, revisions, capability="future-bar"):
    stream = open_stream(revisions, capability, provider)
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


# 1. Uniform required set including amount and absent keys.


def test_required_amount_missing_is_a_field_gap_on_cached_preflight(tmp_path):
    calls = []

    def fetch(cells):
        calls.append(cells)
        return [
            {
                "day": cell.day.isoformat(),
                "symbol": cell.symbol,
                "timestamp": STAMP,
                "known_at": STAMP,
                "amount": None,
                "amount_basis": None,
                "missing": ["amount"],
            }
            for cell in cells
        ]

    spec = RowProviderSpec(
        "amount-req",
        "future-bar",
        ("amount", "amount_basis"),
        (),
        lambda row: CoverageCell("future-bar", date.fromisoformat(row["day"]), row["symbol"]),
        fetch,
    )
    reg = register_row_provider(spec, registry=default_registry())
    cell = CoverageCell("future-bar", DAY1, "AAA")
    with pytest.raises(GapError) as caught:
        select_preflight(
            [cell],
            ["amount-req"],
            {"amount-req": reg},
            work_dir=tmp_path / "work",
            cache_dir=tmp_path / "cache",
        )
    assert len(calls) == 2
    assert any("amount" in entry["missing_fields"] for entry in caught.value.payload["field_gaps"])
    assert "capability" not in caught.value.payload["field_gaps"][0]


def test_absent_decoded_required_key_is_a_field_gap_without_fetch(tmp_path):
    base_reg = _spot_registration("absent-key")
    target = tmp_path / "pub"
    target.mkdir()
    roots = list(
        base_reg.provider().acquire(
            frozenset({CoverageCell("spot-bar", DAY1, "AAA")}), target_dir=target
        )
    )
    root = roots[0]

    class OmitKeySource(_BatchSource):
        def _iter_events_scoped(self, revision, capability, *, cells):
            for cell, stamp, row in super()._iter_events_scoped(revision, capability, cells=cells):
                yield cell, stamp, {k: v for k, v in row.items() if k != "close"}

    source = OmitKeySource(
        base_reg,
        base_reg.capabilities["spot-bar"],
        "strict_local",
        tmp_path / "w",
        tmp_path / "t",
        on_gap="reject",
    )
    with pytest.raises(GapError) as caught:
        _preflight(
            {CoverageCell("spot-bar", DAY1, "AAA")},
            SourceSpec(source, revisions=(root,)),
            persist_manifest=False,
        )
    assert any("close" in entry["missing_fields"] for entry in caught.value.payload["field_gaps"])


# 2. Pins, strict_local/on_gap=reject, allow_partial field-gap semantics.


def test_strict_local_pin_with_weak_close_fails_structured_without_fetch(tmp_path):
    def weak_fetch(cells):
        raise AssertionError("pin admission must not fetch")

    seed_reg = _spot_registration(
        "pin-weak", lambda cells: [_spot_row(DAY1, close=None, missing_close=True)]
    )
    target = tmp_path / "seed-pub"
    target.mkdir()
    # Publish the weak revision directly (bypasses preflight) to use as a strict_local pin.
    cell = CoverageCell("spot-bar", DAY1, "AAA")
    roots = list(seed_reg.provider().acquire(frozenset({cell}), target_dir=target))
    pin_root = roots[0]

    current_reg = _spot_registration("pin-weak", weak_fetch)
    work = tmp_path / "strict-pin-work"
    with pytest.raises(GapError) as caught:
        select_preflight(
            [cell],
            ["pin-weak"],
            {"pin-weak": current_reg},
            work_dir=work,
            revisions=(pin_root,),
        )
    assert caught.value.gaps == {cell}
    assert any("close" in entry["missing_fields"] for entry in caught.value.payload["field_gaps"])
    assert caught.value.manifest["source_counters"]["attempts"] == 0
    on_disk = json.loads((work / "manifest.json").read_text())
    assert on_disk["status"] == "failure"
    assert on_disk["field_gaps"]


def test_read_only_preflight_pin_readback_reports_field_gaps_without_success_status(tmp_path):
    cell = CoverageCell("spot-bar", DAY1, "AAA")
    seed_reg = _spot_registration(
        "readback-pin", lambda cells: [_spot_row(DAY1, close=None, missing_close=True)]
    )
    target = tmp_path / "rb-pub"
    target.mkdir()
    root = next(iter(seed_reg.provider().acquire(frozenset({cell}), target_dir=target)))
    result = preflight(
        {cell},
        SourceSpec(seed_reg.provider, revisions=(root,)),
        persist_manifest=False,
    )
    assert result.manifest["status"] != "success"
    assert result.manifest["field_gaps"]
    rows = _drain(seed_reg.provider, result.revisions, "spot-bar")
    assert len(rows) == 1 and rows[0]["close"] is None


def test_allow_partial_weak_cache_reports_field_gaps_and_partial_status(tmp_path):
    calls = []

    def fetch(cells):
        calls.append(frozenset(cells))
        return [
            _spot_row(
                cell.day, close=None if cell.day == DAY1 else 10.0, missing_close=cell.day == DAY1
            )
            for cell in cells
        ]

    reg = _spot_registration("partial-weak", fetch)
    providers = {"partial-weak": reg}
    cache = tmp_path / "cache"
    c1 = CoverageCell("spot-bar", DAY1, "AAA")
    c2 = CoverageCell("spot-bar", DAY2, "AAA")
    with pytest.raises(GapError):
        select_preflight(
            [c1, c2],
            ["partial-weak"],
            providers,
            work_dir=tmp_path / "seed",
            cache_dir=cache,
        )
    calls.clear()

    second = select_preflight(
        [c1, c2],
        ["partial-weak"],
        providers,
        work_dir=tmp_path / "second",
        cache_dir=cache,
        allow_partial=True,
        persist_manifest=False,
    )[1]
    assert second.manifest["status"] == "partial"
    assert second.gaps == {c1}
    assert any("close" in entry["missing_fields"] for entry in second.manifest["field_gaps"])
    assert all(item.scope == {c2} for item in second.revisions)
    assert calls == []


# 3. Cell gaps do not suppress field scan / requery; declared contract set from outset.


def test_cell_gap_remaining_still_exposes_weak_cache_field_gap_and_requeries_it(tmp_path):
    c1 = CoverageCell("spot-bar", DAY1, "AAA")
    c2 = CoverageCell("spot-bar", DAY2, "AAA")
    seed_reg = _spot_registration(
        "mixed-gap", lambda cells: [_spot_row(DAY1, close=None, missing_close=True)]
    )
    providers_seed = {"mixed-gap": seed_reg}
    cache = tmp_path / "cache"
    with pytest.raises(GapError):
        select_preflight(
            [c1],
            ["mixed-gap"],
            providers_seed,
            work_dir=tmp_path / "seed",
            cache_dir=cache,
        )

    calls = []

    def fetch(cells):
        calls.append(frozenset(cells))
        # Never return C2; return C1 weak on re-query.
        return [
            _spot_row(DAY1, close=None, missing_close=True) for cell in cells if cell.day == DAY1
        ]

    reg = _spot_registration("mixed-gap", fetch)
    work = tmp_path / "demand-work"
    with pytest.raises(GapError) as caught:
        select_preflight(
            [c1, c2],
            ["mixed-gap"],
            {"mixed-gap": reg},
            work_dir=work,
            cache_dir=cache,
        )
    assert len(calls) == 2
    assert calls[0] == frozenset({c2})
    assert calls[1] == frozenset({c1})
    assert caught.value.gaps == {c1, c2}
    payload = json.loads(json.dumps(caught.value.payload))
    assert any("close" in entry["missing_fields"] for entry in payload["field_gaps"])
    missing_ids = {(row["symbol"], row["day"]) for row in payload["missing_cells"]}
    assert missing_ids == {("AAA", DAY1.isoformat()), ("AAA", DAY2.isoformat())}
    on_disk = json.loads((work / "manifest.json").read_text())
    assert on_disk["field_gaps"]


def test_from_outset_missing_declared_contract_requeries_and_recovers(tmp_path):
    c = CoverageCell("future-bar", DAY1, "CFFEX.IF")
    calls = []

    def fetch(cells):
        calls.append(cells)
        if len(calls) == 1:
            return [_future_row("CFFEX.IF2503")]
        return [_future_row("CFFEX.IF2502"), _future_row("CFFEX.IF2503")]

    reg = _product_registration(
        fetch, contracts_by_day={DAY1.isoformat(): ["CFFEX.IF2502", "CFFEX.IF2503"]}
    )
    result = select_preflight(
        [c],
        [reg.provider_id],
        {reg.provider_id: reg},
        work_dir=tmp_path / "w",
        cache_dir=tmp_path / "cache",
    )[1]
    assert result.manifest["status"] == "success"
    assert len(calls) == 2
    rows = _drain(reg.provider, result.revisions)
    assert sorted(row["symbol"] for row in rows) == ["CFFEX.IF2502", "CFFEX.IF2503"]


def test_from_outset_missing_declared_contract_still_missing_fails_after_two_fetches(tmp_path):
    c = CoverageCell("future-bar", DAY1, "CFFEX.IF")
    calls = []

    def fetch(cells):
        calls.append(cells)
        return [_future_row("CFFEX.IF2503")]

    reg = _product_registration(
        fetch, contracts_by_day={DAY1.isoformat(): ["CFFEX.IF2502", "CFFEX.IF2503"]}
    )
    with pytest.raises(GapError) as caught:
        select_preflight(
            [c],
            [reg.provider_id],
            {reg.provider_id: reg},
            work_dir=tmp_path / "w",
            cache_dir=tmp_path / "cache",
        )
    assert len(calls) == 2
    assert any(
        entry.get("contract") == "CFFEX.IF2502" for entry in caught.value.payload["field_gaps"]
    )


# 4. Sidecar excludes superseded IDs per source and allows later replacement acquisitions.


def test_sidecar_bound_to_source_v1_does_not_block_source_v2_cold_once_or_warm_zero(tmp_path):
    v1_calls = []

    def fetch_v1(cells):
        v1_calls.append(cells)
        close = None if len(v1_calls) == 1 else 11.0
        return [_spot_row(DAY1, close=close, missing_close=close is None)]

    v1_reg = _spot_registration("multi-src", fetch_v1, source_identity="src-v1")
    cache = tmp_path / "cache"
    cell = CoverageCell("spot-bar", DAY1, "AAA")
    select_preflight(
        [cell], ["multi-src"], {"multi-src": v1_reg}, work_dir=tmp_path / "w1", cache_dir=cache
    )
    assert len(v1_calls) == 2

    v2_calls = []

    def fetch_v2(cells):
        v2_calls.append(cells)
        return [_spot_row(DAY1, close=55.0) for _ in cells]

    v2_reg = _spot_registration("multi-src", fetch_v2, source_identity="src-v2")
    cold = select_preflight(
        [cell], ["multi-src"], {"multi-src": v2_reg}, work_dir=tmp_path / "w2", cache_dir=cache
    )[1]
    assert cold.manifest["status"] == "success"
    assert len(v2_calls) == 1
    warm = select_preflight(
        [cell],
        ["multi-src"],
        {"multi-src": v2_reg},
        work_dir=tmp_path / "w3",
        cache_dir=cache,
        persist_manifest=False,
    )[1]
    assert warm.manifest["status"] == "success"
    assert len(v2_calls) == 1
    rows = _drain(v2_reg.provider, warm.revisions, "spot-bar")
    assert [row["close"] for row in rows] == [55.0]


def test_sidecar_excludes_superseded_ids_only_so_newer_acquisition_is_reused(tmp_path):
    calls = []

    def fetch(cells):
        calls.append(cells)
        return [
            _spot_row(DAY1, close=None if len(calls) == 1 else 33.0, missing_close=len(calls) == 1)
        ]

    reg = _spot_registration("sidecar-excl", fetch)
    providers = {"sidecar-excl": reg}
    cache = tmp_path / "cache"
    cell = CoverageCell("spot-bar", DAY1, "AAA")
    first = select_preflight(
        [cell], ["sidecar-excl"], providers, work_dir=tmp_path / "w1", cache_dir=cache
    )[1]
    replacement_id = first.manifest["revisions"][0]["record"]["revision_id"]

    sidecar_path = next(cache.glob("provider-*/.dal-supersessions.json"))
    doc = json.loads(sidecar_path.read_text())
    assert "replacement_root" not in doc["entries"][0]
    assert doc["entries"][0]["source"] == reg.capabilities["spot-bar"].source

    # Simulate cache eviction of the previous replacement and arrival of a later valid revision.
    ns = sidecar_path.parent
    for root in list(ns.iterdir()):
        if root.is_dir() and not root.name.startswith("."):
            rec = admit_receipt_file(root, "receipt.json").record
            if rec.revision_id == replacement_id:
                shutil.rmtree(root)

    other_cache = tmp_path / "other-cache"
    other_reg = _spot_registration("sidecar-excl", lambda cells: [_spot_row(DAY1, close=77.0)])
    other = select_preflight(
        [cell],
        ["sidecar-excl"],
        {"sidecar-excl": other_reg},
        work_dir=tmp_path / "ow",
        cache_dir=other_cache,
    )[1]
    other_root = Path(other.manifest["revisions"][0]["root"])
    later_root = ns / other_root.name
    shutil.copytree(other_root, later_root)
    later_id = other.manifest["revisions"][0]["record"]["revision_id"]
    assert later_id != replacement_id

    reg._cache_indexes.clear()
    warm = select_preflight(
        [cell],
        ["sidecar-excl"],
        providers,
        work_dir=tmp_path / "w2",
        cache_dir=cache,
        persist_manifest=False,
    )[1]
    assert warm.manifest["status"] == "success"
    assert warm.manifest["source_counters"]["attempts"] == 0
    assert warm.revisions[0].revision.record.revision_id == later_id


# 5. Failed partial pass 2 must not poison cache discovery or overlap checks.


@pytest.mark.parametrize("recover", [True, False])
def test_failed_partial_requery_run2_recovers_or_fails_without_overlap_conflict(tmp_path, recover):
    cell = CoverageCell("future-bar", DAY1, "CFFEX.IF")
    phase = {"run": 1}

    def fetch(cells):
        if phase["run"] == 1:
            if len(fetch.calls) == 0:
                fetch.calls.append(1)
                return [_future_row("IF2502"), _future_row("IF2503", missing_settle=True)]
            fetch.calls.append(1)
            return [_future_row("IF2503")]
        if recover:
            return [_future_row("IF2502"), _future_row("IF2503")]
        return [_future_row("IF2503")]

    fetch.calls = []
    reg = _product_registration(fetch)
    providers = {reg.provider_id: reg}
    cache = tmp_path / "cache"

    with pytest.raises(GapError) as first_exc:
        select_preflight(
            [cell], [reg.provider_id], providers, work_dir=tmp_path / "r1", cache_dir=cache
        )
    assert first_exc.value.gaps == {cell}
    assert any(entry.get("contract") == "IF2502" for entry in first_exc.value.payload["field_gaps"])
    # Pass-2 partial revision exists on disk inside the cache namespace.
    assert len([p for p in next(cache.glob("provider-*")).iterdir() if p.is_dir()]) >= 2

    phase["run"] = 2
    if recover:
        result = select_preflight(
            [cell],
            [reg.provider_id],
            providers,
            work_dir=tmp_path / "r2",
            cache_dir=cache,
            persist_manifest=False,
        )[1]
        assert result.manifest["status"] == "success"
        rows = _drain(reg.provider, result.revisions)
        assert sorted(row["symbol"] for row in rows) == ["IF2502", "IF2503"]
    else:
        with pytest.raises(GapError) as second_exc:
            select_preflight(
                [cell],
                [reg.provider_id],
                providers,
                work_dir=tmp_path / "r2b",
                cache_dir=cache,
                persist_manifest=False,
            )
        assert second_exc.value.gaps == {cell}


# 6. Fallback payload/counters consistency across candidates including UnsupportedDemand.


def test_fallback_payload_counters_match_manifest_across_two_field_gap_providers(tmp_path):
    def make_provider(pid):
        def fetch(cells):
            report_transport_attempt("history", "ok", "initial", 1)
            return [
                _spot_row(cell.day, cell.symbol, close=None, missing_close=True) for cell in cells
            ]

        return _spot_registration(pid, fetch)

    p1 = make_provider("fg-p1")
    p2 = make_provider("fg-p2")
    providers = {"fg-p1": p1, "fg-p2": p2}
    with pytest.raises(GapError) as caught:
        select_preflight(
            [CoverageCell("spot-bar", DAY1, "AAA")],
            ["fg-p1", "fg-p2"],
            providers,
            work_dir=tmp_path / "work",
            cache_dir=tmp_path / "cache",
        )
    exc = caught.value
    json.dumps(exc.payload)
    assert exc.payload["source_counters"] == exc.manifest["source_counters"]
    assert exc.payload["host_counters"] == exc.manifest["host_counters"]
    assert exc.payload["source_counters"]["attempts"] == 4
    assert exc.manifest["host_counters"]["dispatch_attempts"] == 4
    cell_set = {(row["symbol"], row["day"]) for row in exc.manifest["gaps"]}
    assert {(row["symbol"], row["day"]) for row in exc.payload["missing_cells"]} == cell_set
    assert len(exc.gaps) == len(cell_set) and cell_set
    assert exc.payload["field_gaps"]


def test_unsupported_after_field_gap_failure_preserves_field_gaps_and_counters(tmp_path):
    def fetch(cells):
        report_transport_attempt("history", "ok", "initial", 1)
        return [_spot_row(cell.day, cell.symbol, close=None, missing_close=True) for cell in cells]

    def unsupported_fetch(cells):
        raise UnsupportedDemand("declines")

    p1 = _spot_registration("weak-first", fetch)
    p2 = _spot_registration("declines", unsupported_fetch)

    with pytest.raises(GapError) as caught:
        select_preflight(
            [CoverageCell("spot-bar", DAY1, "AAA")],
            ["weak-first", "declines"],
            {"weak-first": p1, "declines": p2},
            work_dir=tmp_path / "work",
            cache_dir=tmp_path / "cache",
        )
    exc = caught.value
    assert exc.payload["field_gaps"]
    assert exc.manifest["field_gaps"]
    assert exc.payload["source_counters"] == exc.manifest["source_counters"]
    assert exc.payload["source_counters"]["attempts"] == 2
    assert exc.payload["host_counters"] == exc.manifest["host_counters"]
    assert (
        exc.payload["host_counters"]["dispatch_attempts"]
        == exc.manifest["host_counters"]["dispatch_attempts"]
    )
    cell_set = {(row["symbol"], row["day"]) for row in exc.manifest["gaps"]}
    assert {(row["symbol"], row["day"]) for row in exc.payload["missing_cells"]} == cell_set


def test_partial_admission_with_required_demands_fails_at_admission_without_fetch(tmp_path):
    from joseph_dal.admission import AdmissionError, AdmissionRequest, admit_capabilities

    c1 = CoverageCell("spot-bar", DAY1, "AAA")
    seed_calls = []

    def seed_fetch(cells):
        seed_calls.append(cells)
        return [_spot_row(cell.day, cell.symbol, close=None, missing_close=True) for cell in cells]

    reg = _spot_registration("partial-admit-weak", seed_fetch)
    cache = tmp_path / "cache"
    with pytest.raises(GapError):
        select_preflight(
            [c1],
            [reg.provider_id],
            {reg.provider_id: reg},
            work_dir=tmp_path / "seed",
            cache_dir=cache,
        )
    assert seed_calls

    def forbidden_fetch(cells):
        raise AssertionError("allow_partial admission must not fetch")

    reg2 = _spot_registration("partial-admit-weak", forbidden_fetch)
    with pytest.raises(AdmissionError, match="insufficient coverage") as caught:
        admit_capabilities(
            AdmissionRequest(
                demands={"spot-bar": [c1]},
                sources={"spot-bar": [reg2.provider_id]},
                providers={reg2.provider_id: reg2},
                work_dir=tmp_path / "admit-work",
                cache_dir=cache,
                allow_partial=True,
                required_demands={"spot-bar": (c1,)},
            )
        )
    assert isinstance(caught.value.__cause__, GapError)
    assert caught.value.__cause__.gaps == {c1}
