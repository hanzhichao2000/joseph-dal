import json
import shutil
from datetime import UTC, date, datetime
from pathlib import Path

import pytest
from conftest import v1_test_registry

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

DIRECTIONAL_MARGIN_FIELDS = (
    "margin_rate_long",
    "margin_rate_short",
    "hedge_margin_rate_long",
    "hedge_margin_rate_short",
)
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


def _future_row(contract, product="CFFEX.IF", *, settle=10.5, close=10.8, missing_settle=False):
    row = {
        "day": DAY1.isoformat(),
        "symbol": contract,
        "product": product,
        "timestamp": STAMP,
        "known_at": STAMP,
        "open": 10.0,
        "high": 11.0,
        "low": 9.5,
        "close": close,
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
            *DIRECTIONAL_MARGIN_FIELDS,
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
    reg = register_row_provider(spec, registry=v1_test_registry())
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
    reg = register_row_provider(spec, registry=v1_test_registry())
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
    expected_passes = {"initial": 2, "field_gap_requery": 2, "total": 4}
    assert exc.payload["pass_counts"] == expected_passes
    assert exc.manifest["pass_counts"] == expected_passes
    on_disk = json.loads((tmp_path / "work" / "manifest.json").read_text())
    assert on_disk["pass_counts"] == expected_passes
    assert on_disk["source_counters"] == exc.payload["source_counters"]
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


def test_read_only_pin_partial_populates_gaps_and_replay_rejects(tmp_path):
    cell = CoverageCell("spot-bar", DAY1, "AAA")
    reg = _spot_registration(
        "rb-gaps", lambda cells: [_spot_row(DAY1, close=None, missing_close=True)]
    )
    pub = tmp_path / "rb-gaps-pub"
    pub.mkdir()
    root = next(iter(reg.provider().acquire(frozenset({cell}), target_dir=pub)))
    result = preflight({cell}, SourceSpec(reg.provider, revisions=(root,)), persist_manifest=False)
    assert result.manifest["status"] == "partial"
    assert result.gaps == {cell}
    assert result.manifest["gaps"] == [
        {"capability_id": "spot-bar", "day": DAY1.isoformat(), "symbol": "AAA"}
    ]
    assert result.manifest["field_gaps"]
    rows = _drain(reg.provider, result.revisions, "spot-bar")
    assert len(rows) == 1 and rows[0]["close"] is None
    with pytest.raises(ValueError, match="invalid replay manifest"):
        preflight(
            {cell},
            SourceSpec(reg.provider, manifest=result.manifest),
            persist_manifest=False,
        )


def _product_inner(provider_id, fetch):
    fields = tuple(
        name
        for name in CONTRACT_DAY.fields
        if name
        not in (
            "listing_date",
            "maturity_date",
            "multiplier",
            "margin_rate",
            *DIRECTIONAL_MARGIN_FIELDS,
        )
    )
    spec = RowProviderSpec(
        provider_id=provider_id,
        capability_id="future-bar",
        fields=fields,
        pit_fields=(),
        cell_key=lambda row: CoverageCell(
            "future-bar", date.fromisoformat(row["day"]), row["product"]
        ),
        fetch=fetch,
        source_identity="multi-root-source",
    )
    return register_row_provider(spec, registry=v1_test_registry())


class _TwoRootOuter:
    def __init__(self, work_dir: Path, target_dir: Path, plan):
        self.provider_id = "multi-root-outer"
        self.work_dir = work_dir
        self.target_dir = target_dir
        self.read_policy = "local_first"
        self.on_gap = "dispatch"
        self.receipt_name = "receipt.json"
        self.schema_version = "1"
        self.closed_week_before = staticmethod(lambda: date(2024, 1, 8))
        self._plan = plan
        self.calls = []
        inner = _product_inner("multi-root-inner", lambda cells: [])
        self.source = inner.provider.source
        self.row_spec = inner.provider.row_spec
        self.compatible = inner.provider.compatible
        self.coverage = inner.provider.coverage
        self.iter_events = inner.provider.iter_events
        self.iter_events_scoped = inner.provider.iter_events_scoped
        self.closed_week_before = lambda: date(2024, 1, 8)

    def acquire(self, gaps):
        self.calls.append(frozenset(gaps))
        return tuple(self._plan(len(self.calls), gaps, self.target_dir))


def _two_root_plan(cells_mode):
    def plan(call_no, gaps, target_dir):
        if call_no == 1:
            inner = _product_inner(
                "mr-pass1",
                lambda cells: [
                    _future_row("A"),
                    _future_row("B", settle=None, missing_settle=True),
                ],
            )
        elif cells_mode == "recover" or call_no > 2:
            inner = _product_inner(
                "mr-pass2-good",
                lambda cells: [_future_row("A"), _future_row("B")],
            )
            return list(inner.provider().acquire(gaps, target_dir=target_dir))
        else:
            inner1 = _product_inner(
                "mr-pass2-a",
                lambda cells: [_future_row("B", settle=None, missing_settle=True, close=2.0)],
            )
            inner2 = _product_inner(
                "mr-pass2-b",
                lambda cells: [_future_row("B", settle=None, missing_settle=True, close=3.0)],
            )
            roots1 = list(inner1.provider().acquire(frozenset(gaps), target_dir=target_dir))
            roots2 = list(inner2.provider().acquire(frozenset(gaps), target_dir=target_dir))
            return roots1 + roots2
        return list(inner.provider().acquire(gaps, target_dir=target_dir))

    return plan


def test_multi_root_failed_pass2_new_process_never_overlap_conflicts(tmp_path):
    import subprocess
    import sys

    ns = tmp_path / "cache" / "ns"
    ns.mkdir(parents=True)
    cell = CoverageCell("future-bar", DAY1, "CFFEX.IF")
    outer = _TwoRootOuter(tmp_path / "w1", ns, _two_root_plan("fail-pass2"))
    with pytest.raises(GapError):
        _preflight({cell}, SourceSpec(outer), cache_dir=ns, persist_manifest=False)
    roots = [p for p in ns.iterdir() if p.is_dir() and not p.name.startswith(".")]
    assert len(roots) >= 3

    script = tmp_path / "child_multi.py"
    script.write_text(_CHILD_MULTI_SCRIPT, encoding="utf-8")
    for mode in ("recover", "still_partial"):
        case_ns = tmp_path / f"case-{mode}" / "ns"
        shutil.copytree(ns, case_ns)
        completed = subprocess.run(
            [sys.executable, str(script), str(case_ns), mode],
            capture_output=True,
            text=True,
            check=False,
        )
        assert completed.returncode == 0, completed.stderr
        assert "overlap conflict" not in (completed.stdout + completed.stderr)
        summary = json.loads(completed.stdout.strip().splitlines()[-1])
        if mode == "recover":
            assert summary.get("status") == "success", summary
            assert summary.get("contracts") == ["A", "B"], summary
        else:
            assert summary.get("failed_with_gap") is True, summary


_CHILD_MULTI_SCRIPT = r"""
import json
import sys
from datetime import date
from pathlib import Path

from joseph_dal.coverage import CoverageCell
from joseph_dal.preflight import GapError, SourceSpec, _preflight
from joseph_dal.row_provider import RowProviderSpec
from joseph_dal.row_registration import register_row_provider
from joseph_dal.schemas import CONTRACT_DAY, default_registry
from joseph_dal.streaming import open_stream

ns = Path(sys.argv[1])
mode = sys.argv[2]

def make_row(contract, close=10.8, missing=False):
    row = {
        "day": "2024-01-02", "symbol": contract, "product": "CFFEX.IF",
        "timestamp": "2024-01-02T07:00:00+00:00", "known_at": "2024-01-02T07:00:00+00:00",
        "open": 10.0, "high": 11.0, "low": 9.5, "close": close, "volume": 12.0,
        "open_interest": 50.0, "settle": 10.5, "amount": 120.0,
        "amount_basis": "vendor_reported", "amount_derived_from": None,
        "amount_estimator": None, "amount_estimator_version": None, "amount_exact": None,
    }
    if missing:
        row["settle"] = None
        row["missing"] = ["settle"]
    return row

fields = tuple(n for n in CONTRACT_DAY.fields if n not in ("listing_date", "maturity_date", "multiplier") and not n.startswith(("margin_rate", "hedge_margin_rate")))

from joseph_dal.row_provider import SchemaRegistry as _SR
def _v1reg():
    return _SR(_schemas={**default_registry()._schemas, "future-bar": CONTRACT_DAY})

def inner_reg(pid, fn):
    spec = RowProviderSpec(
        pid, "future-bar", fields, (),
        lambda row: CoverageCell("future-bar", date.fromisoformat(row["day"]), row["product"]),
        fn, source_identity="multi-root-source",
    )
    return register_row_provider(spec, registry=_v1reg())

class Outer:
    provider_id = "multi-root-outer"
    schema_version = "1"
    read_policy = "local_first"
    on_gap = "dispatch"
    receipt_name = "receipt.json"
    closed_week_before = staticmethod(lambda: date(2024, 1, 8))
    def __init__(self):
        self.work_dir = ns.parent / "child-work"
        base = inner_reg("multi-root-inner", lambda cells: [])
        self.source = base.provider.source
        self.row_spec = base.provider.row_spec
        self.compatible = base.provider.compatible
        self.coverage = base.provider.coverage
        self.iter_events = base.provider.iter_events
        self.iter_events_scoped = base.provider.iter_events_scoped
        self.calls = 0
    def acquire(self, gaps):
        self.calls += 1
        inner = inner_reg("child-pass", lambda cells: [
            make_row("A"), make_row("B")
        ] if mode == "recover" else [make_row("B", close=4.0, missing=True)])
        return list(inner.provider().acquire(gaps, target_dir=ns))

outer = Outer()
cell = CoverageCell("future-bar", date(2024, 1, 2), "CFFEX.IF")
try:
    result = _preflight({cell}, SourceSpec(outer), cache_dir=ns, persist_manifest=False)
except GapError as exc:
    print(json.dumps({"failed_with_gap": True, "field_gaps": len(exc.payload.get("field_gaps", []))}))
else:
    stream = open_stream(result.revisions, "future-bar", outer)
    symbols = []
    try:
        while True:
            try:
                symbols.append(stream.next()["symbol"])
            except StopIteration:
                break
    finally:
        stream.close()
    print(json.dumps({"status": result.manifest["status"], "contracts": sorted(symbols)}))
"""


class _CustomStreamingProvider:
    """Non-row_spec streaming provider backed by Parquet rows via a custom decoder."""

    def __init__(self, cache_ns: Path, work_dir: Path, fetch):
        self.provider_id = "custom-stream"
        self.source = "custom-stream-source"
        self.schema_version = "1"
        self.read_policy = "local_first"
        self.on_gap = "dispatch"
        self.receipt_name = "receipt.json"
        self.cache_ns = cache_ns
        self.work_dir = work_dir
        self.target_dir = cache_ns
        self._inner = register_row_provider(
            RowProviderSpec(
                "custom-stream-inner",
                "spot-bar",
                ("open", "high", "low", "close", "volume"),
                (),
                lambda row: CoverageCell("spot-bar", date.fromisoformat(row["day"]), row["symbol"]),
                fetch,
                source_identity="custom-stream-source",
            ),
            registry=default_registry(),
        )
        self.inner_spec = self._inner.provider.row_spec
        self.opened = []
        self.closed = []

    def closed_week_before(self):
        return date(2024, 1, 8)

    def compatible(self, revision):
        return revision.record.source == self.source and revision.record.schema_version == "1"

    def coverage(self, revision):
        from joseph_dal.partitioned import read_partition_manifest
        from joseph_dal.row_store import coverage_from_manifest

        return coverage_from_manifest(
            read_partition_manifest(revision), spec=self.inner_spec, schema_version="1"
        )

    def iter_events(self, revision, capability):
        from joseph_dal.row_store import iter_rows

        gen = iter_rows(revision, spec=self.inner_spec)
        index = len(self.opened)
        self.opened.append(index)
        try:
            yield from gen
        finally:
            gen.close()
            self.closed.append(index)

    def acquire(self, gaps):
        roots = self._inner.provider().acquire(gaps, target_dir=self.target_dir)
        return tuple(roots)


def test_custom_streaming_non_row_spec_automatic_field_gap_modes(tmp_path):
    cell = CoverageCell("spot-bar", DAY1, "AAA")

    # Reject policy on weak cached custom rows: field_gaps reported, zero fetch.
    fetch_calls = []

    def weak_fetch(cells):
        fetch_calls.append(cells)
        return [_spot_row(cell.day, cell.symbol, close=None, missing_close=True) for cell in cells]

    cache_ns = tmp_path / "c-ns"
    cache_ns.mkdir()
    prov = _CustomStreamingProvider(cache_ns, tmp_path / "w", weak_fetch)
    roots = list(prov._inner.provider().acquire(frozenset({cell}), target_dir=cache_ns))
    assert roots
    fetch_calls.clear()

    prov.on_gap = "reject"
    with pytest.raises(GapError) as rej_exc:
        _preflight({cell}, SourceSpec(prov), cache_dir=cache_ns, persist_manifest=False)
    assert len(fetch_calls) == 0
    assert any("close" in e["missing_fields"] for e in rej_exc.value.payload["field_gaps"])
    assert prov.closed == prov.opened and prov.opened

    # Dispatch allowed on non-pinned candidate: one bounded re-query then fail.
    prov.on_gap = "dispatch"
    with pytest.raises(GapError) as disp_exc:
        _preflight({cell}, SourceSpec(prov), cache_dir=cache_ns, persist_manifest=False)
    assert len(fetch_calls) == 1
    assert disp_exc.value.payload["field_gaps"]

    # allow_partial reports field gaps and noncomplete status.
    partial = _preflight(
        {cell}, SourceSpec(prov), cache_dir=cache_ns, allow_partial=True, persist_manifest=False
    )
    assert partial.manifest["status"] == "partial"
    assert partial.manifest["field_gaps"]
    assert sorted(prov.closed) == sorted(prov.opened)

    # Explicit pin on custom non-row_spec decoder is NOT streamed during preflight.
    prov.read_policy = "strict_local"
    prov.opened.clear()
    prov.closed.clear()
    pinned = preflight({cell}, SourceSpec(prov, revisions=tuple(roots)), persist_manifest=False)
    assert pinned.revisions
    assert prov.opened == []


def test_superseded_middle_day_composes_chronological_cold_warm_replay(tmp_path):
    from datetime import timedelta

    from joseph_dal.batch import _BatchSource
    from joseph_dal.streaming import open_stream as stream_open

    days = [date(2024, 1, 2), date(2024, 1, 3), date(2024, 1, 4)]
    symbols = ("AAA", "BBB")
    base_stamp = datetime(2024, 1, 2, 9, 30, tzinfo=UTC)
    cells = [CoverageCell("spot-bar", day, symbol) for day in days for symbol in symbols]
    gap_cell = CoverageCell("spot-bar", days[1], "AAA")
    expected_pairs = {(day, symbol) for day in days for symbol in symbols}

    def row_for(day, symbol):
        offset = (day - days[0]).days
        stamp = base_stamp + timedelta(days=offset)
        return {
            "day": day.isoformat(),
            "symbol": symbol,
            "timestamp": stamp,
            "known_at": stamp,
            "open": 10.0,
            "high": 11.0,
            "low": 9.0,
            "close": 10.5,
            "volume": 5.0,
        }

    calls = []

    def fetch(requested):
        calls.append(frozenset(requested))
        out = []
        for cell in sorted(requested, key=lambda c: (c.day, c.symbol or "")):
            row = row_for(cell.day, cell.symbol)
            if len(calls) == 1 and cell == gap_cell:
                row["close"] = None
                row["missing"] = ["close"]
            out.append(row)
        return out

    reg = _spot_registration("chrono-fixture", fetch)
    providers = {reg.provider_id: reg}
    cache = tmp_path / "cache"

    cold = select_preflight(
        cells, [reg.provider_id], providers, work_dir=tmp_path / "cold", cache_dir=cache
    )[1]
    assert cold.manifest["status"] == "success"
    assert len(calls) == 2
    assert calls[1] == frozenset({gap_cell})

    def drain(revisions):
        stream = stream_open(revisions, "spot-bar", reg.provider)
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

    def assert_six_ordered(rows):
        assert len(rows) == 6
        assert {(r["day"], r["symbol"]) for r in rows} == expected_pairs
        stamps = [
            datetime.fromisoformat(r["timestamp"])
            if isinstance(r["timestamp"], str)
            else r["timestamp"]
            for r in rows
        ]
        assert stamps == sorted(stamps)

    assert_six_ordered(drain(cold.revisions))

    reg._cache_indexes.clear()
    calls.clear()
    warm = select_preflight(
        cells,
        [reg.provider_id],
        providers,
        work_dir=tmp_path / "warm",
        cache_dir=cache,
        persist_manifest=False,
    )[1]
    assert warm.manifest["status"] == "success"
    assert calls == []
    assert_six_ordered(drain(warm.revisions))

    strict_src = _BatchSource(
        reg,
        reg.capabilities["spot-bar"],
        "strict_local",
        tmp_path / "replay-work",
        tmp_path / "replay-target",
    )
    replayed = preflight(
        cells,
        SourceSpec(strict_src, manifest=cold.manifest),
        persist_manifest=False,
    )
    assert replayed.manifest["status"] == "success"
    assert replayed.manifest["read_policy"] == "strict_local"
    assert replayed.manifest["host_counters"]["dispatch_attempts"] == 0
    assert_six_ordered(drain(replayed.revisions))


@pytest.mark.parametrize("second_mode", ["timeout", "empty"])
def test_journal_records_independent_pass_results_and_never_timeout_received(tmp_path, second_mode):
    from joseph_dal.exceptions import DalHostError
    from joseph_dal.journal import RequestJournal

    cell = CoverageCell("spot-bar", DAY1, "AAA")
    fetch_calls = []

    def fetch(cells):
        fetch_calls.append(frozenset(cells))
        if len(fetch_calls) == 1:
            return [_spot_row(DAY1, close=None, missing_close=True)]
        if second_mode == "timeout":
            raise TimeoutError("simulated second-pass timeout")
        return []

    reg = _spot_registration("journal-two-pass", fetch)
    work = tmp_path / "journal-work"
    with pytest.raises((GapError, DalHostError)) as caught:
        select_preflight(
            [cell],
            [reg.provider_id],
            {reg.provider_id: reg},
            work_dir=work,
            cache_dir=tmp_path / "cache",
        )
    assert len(fetch_calls) == 2
    events = RequestJournal(work / "journal.jsonl").events()
    asked = [e for e in events if e["type"] == "asked"]
    outcomes = [e for e in events if e["type"] in ("received", "partial", "empty")]
    assert len(asked) == 2
    assert asked[0]["run_id"] != asked[1]["run_id"]
    by_run = {o["run_id"]: o for o in outcomes}
    first_out = by_run[asked[0]["run_id"]]
    assert first_out["observed_cells"]  # first request independently returned AAA
    if second_mode == "timeout":
        # Failed request leaves only its own asked evidence, never a received outcome.
        assert asked[1]["run_id"] not in by_run
        assert all(o["run_id"] == asked[0]["run_id"] for o in outcomes)
    else:
        assert len(outcomes) == 2
        second_out = by_run[asked[1]["run_id"]]
        assert second_out["type"] == "empty"
        assert second_out["observed_cells"] == []
        assert len(second_out["missing_cells"]) == 1

    on_disk = json.loads((work / "manifest.json").read_text())
    assert on_disk["status"] == "failure"
    assert on_disk["gaps"]
    assert {row["symbol"] for row in on_disk["gaps"]} == {"AAA"}
    assert on_disk["field_gaps"]
    assert any("close" in entry["missing_fields"] for entry in on_disk["field_gaps"])
    exc_manifest = caught.value.manifest
    assert exc_manifest is not None and exc_manifest["gaps"] == on_disk["gaps"]


@pytest.mark.parametrize("case", ["two_day_gap", "minute_offset"])
def test_scoped_merge_by_actual_timestamp_cold_warm_replay(tmp_path, case):
    from datetime import timedelta

    from joseph_dal.batch import _BatchSource
    from joseph_dal.preflight import _cells
    from joseph_dal.streaming import open_stream as stream_open

    days = [date(2024, 1, 2), date(2024, 1, 3), date(2024, 1, 4)]
    symbols = ("AAA", "BBB")
    base_stamp = datetime(2024, 1, 2, 9, 30, tzinfo=UTC)
    cells = [CoverageCell("spot-bar", day, symbol) for day in days for symbol in symbols]
    if case == "two_day_gap":
        gap_cells = {
            CoverageCell("spot-bar", days[1], "AAA"),
            CoverageCell("spot-bar", days[2], "AAA"),
        }
    else:
        gap_cells = {CoverageCell("spot-bar", days[1], "AAA")}
    expected_pairs = {(day, symbol) for day in days for symbol in symbols}

    def stamp_for(day, symbol):
        stamp = base_stamp + timedelta(days=(day - days[0]).days)
        if case == "minute_offset" and symbol == "BBB":
            stamp += timedelta(minutes=1)
        return stamp

    def row_for(day, symbol):
        stamp = stamp_for(day, symbol)
        return {
            "day": day.isoformat(),
            "symbol": symbol,
            "timestamp": stamp,
            "known_at": stamp,
            "open": 10.0,
            "high": 11.0,
            "low": 9.0,
            "close": 10.5,
            "volume": 5.0,
        }

    calls = []

    def fetch(requested):
        calls.append(frozenset(requested))
        out = []
        for cell in sorted(requested, key=lambda c: (c.day, c.symbol or "")):
            row = row_for(cell.day, cell.symbol)
            if len(calls) == 1 and cell in gap_cells:
                row["close"] = None
                row["missing"] = ["close"]
            out.append(row)
        return out

    reg = _spot_registration("timestamp-merge-fixture", fetch)
    providers = {reg.provider_id: reg}
    cache = tmp_path / "cache"

    cold = select_preflight(
        cells, [reg.provider_id], providers, work_dir=tmp_path / "cold", cache_dir=cache
    )[1]
    assert cold.manifest["status"] == "success"
    assert len(calls) == 2
    assert calls[1] == frozenset(gap_cells)

    def drain_and_check(result):
        revisions = result.revisions
        rows_manifest = result.manifest["revisions"]
        assert len(revisions) == len(rows_manifest)
        for item, row in zip(revisions, rows_manifest):
            assert _cells(item.scope) == row["scope"]
        stream = stream_open(revisions, "spot-bar", reg.provider)
        rows = []
        try:
            while True:
                try:
                    rows.append(stream.next())
                except StopIteration:
                    break
        finally:
            stream.close()
        assert len(rows) == 6
        assert {(r["day"], r["symbol"]) for r in rows} == expected_pairs
        stamps = [
            datetime.fromisoformat(r["timestamp"])
            if isinstance(r["timestamp"], str)
            else r["timestamp"]
            for r in rows
        ]
        assert stamps == sorted(stamps)

    drain_and_check(cold)

    reg._cache_indexes.clear()
    calls.clear()
    warm = select_preflight(
        cells,
        [reg.provider_id],
        providers,
        work_dir=tmp_path / "warm",
        cache_dir=cache,
        persist_manifest=False,
    )[1]
    assert warm.manifest["status"] == "success"
    assert calls == []
    drain_and_check(warm)

    strict_src = _BatchSource(
        reg,
        reg.capabilities["spot-bar"],
        "strict_local",
        tmp_path / "replay-work",
        tmp_path / "replay-target",
    )
    replayed = preflight(
        cells,
        SourceSpec(strict_src, manifest=cold.manifest),
        persist_manifest=False,
    )
    assert replayed.manifest["status"] == "success"
    assert replayed.manifest["read_policy"] == "strict_local"
    assert replayed.manifest["host_counters"]["dispatch_attempts"] == 0
    drain_and_check(replayed)
