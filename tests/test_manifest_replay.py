import json
import os
from datetime import UTC, date, datetime, timedelta
from hashlib import sha256
from pathlib import Path

import pytest

from joseph_dal import (
    AdmissionContext,
    AdmissionError,
    AdmissionRequest,
    ConfigError,
    ContractBinding,
    CoverageCell,
    ManifestRef,
    admit_capabilities,
    contract_binding_scope,
)
from joseph_dal.batch import select_preflight
from joseph_dal.coverage import Coverage
from joseph_dal.file_reader import open_export, open_revision
from joseph_dal.futures_schema import _needs_auto_binding
from joseph_dal.preflight import GapError
from joseph_dal.row_provider import RowProviderSpec
from joseph_dal.row_registration import register_row_provider
from joseph_dal.schemas import default_registry

D1 = date(2025, 1, 2)
D2 = date(2025, 1, 3)
D3 = date(2025, 1, 6)
STAMP = datetime(2024, 12, 31, 12, 0, tzinfo=UTC)


def _bar_row(day: date, symbol: str, close: float) -> dict:
    product = (
        symbol.split(".")[0] + "." + "".join(ch for ch in symbol.split(".")[1] if ch.isalpha())
    )
    return {
        "day": day.isoformat(),
        "symbol": symbol,
        "product": product,
        "timestamp": STAMP.isoformat(),
        "known_at": STAMP.isoformat(),
        "open": close - 1.0,
        "high": close + 1.0,
        "low": close - 2.0,
        "close": close,
        "volume": 100.0,
        "open_interest": 200.0,
        "settle": close,
        "amount": close * 100.0,
        "amount_basis": "vendor_reported",
        "amount_derived_from": None,
        "amount_estimator": None,
        "amount_estimator_version": None,
        "amount_exact": None,
    }


def _term_row(day: date, symbol: str, rate: float = 0.0001) -> dict:
    return {
        "day": day.isoformat(),
        "symbol": symbol,
        "effective_from": day.isoformat(),
        "effective_to": day.isoformat(),
        "rate": rate,
        "fixed_per_lot": 0.0,
        "close_rate": rate,
        "close_today_rate": rate,
        "close_fixed_per_lot": 0.0,
        "close_today_fixed_per_lot": 0.0,
        "margin_rate_long": 0.1,
        "margin_rate_short": 0.12,
        "hedge_margin_rate_long": 0.09,
        "hedge_margin_rate_short": 0.11,
        "timestamp": STAMP.isoformat(),
        "known_at": STAMP.isoformat(),
    }


def _spec(capability: str, provider_id: str, fetch, *, source_identity: str | None = None):
    schema = default_registry().for_capability(capability)
    if capability == "future-bar":
        cell_key = lambda r: CoverageCell(capability, date.fromisoformat(r["day"]), r["symbol"])
    elif capability in ("execution-terms", "trading-calendar"):
        cell_key = lambda r: CoverageCell(capability, date.fromisoformat(r["day"]), None)
    else:
        cell_key = lambda r: CoverageCell(capability, date.fromisoformat(r["day"]), r.get("symbol"))
    return RowProviderSpec(
        provider_id=provider_id,
        capability_id=capability,
        fields=schema.fields,
        pit_fields=schema.pit_fields,
        cell_key=cell_key,
        fetch=fetch,
        source_identity=source_identity,
    )


def _seed_revision(
    tmp_path: Path, tag: str, capability: str, rows: list[dict], cells: set, *, source_identity=None
):
    provider_id = f"seed-{tag}"
    calls = []

    def fetch(demand):
        calls.append(frozenset(demand))
        return [r for r in rows if _spec_cell(capability, r) in demand]

    registration = register_row_provider(
        _spec(capability, provider_id, fetch, source_identity=source_identity),
        registry=default_registry(),
    )
    _, result = select_preflight(
        cells,
        [provider_id],
        {provider_id: registration},
        work_dir=tmp_path / f"work-{tag}",
        cache_dir=tmp_path / f"cache-{tag}",
        read_policy="local_first",
        persist_manifest=True,
    )
    assert result.manifest["status"] == "success"
    return registration, result.manifest


def _spec_cell(capability: str, row: dict):
    if capability == "future-bar":
        return CoverageCell(capability, date.fromisoformat(row["day"]), row["symbol"])
    return CoverageCell(capability, date.fromisoformat(row["day"]), None)


def _bundle(tmp_path: Path, roles: dict, name: str = "bundle.json"):
    from joseph_dal import write_bundle_manifest

    return write_bundle_manifest(tmp_path / name, roles)


def _request(
    tmp_path: Path,
    tag: str,
    demands: dict,
    sources: dict,
    providers: dict,
    ref: ManifestRef,
    **extra,
):
    work = tmp_path / f"adm-work-{tag}"
    return AdmissionRequest(
        demands=demands,
        sources=sources,
        providers=providers,
        work_dir=work,
        manifest=ref,
        **extra,
    )


def _rows_from(window) -> list[dict]:
    stream = window.open_stream()
    out = []
    try:
        while True:
            try:
                out.append(dict(stream.next()))
            except StopIteration:
                break
    finally:
        stream.close()
    return out


def test_manifest_happy_path_and_digest_reference_anchor(tmp_path):
    bar_a = _bar_row(D1, "CFFEX.IF2501", 100.0)
    bar_b = _bar_row(D2, "CFFEX.IF2501", 101.0)
    cap = "future-bar"
    reg, m1 = _seed_revision(
        tmp_path,
        "a",
        cap,
        [bar_a, bar_b],
        {CoverageCell(cap, D1, "CFFEX.IF2501"), CoverageCell(cap, D2, "CFFEX.IF2501")},
    )
    from joseph_dal import role_from_preflight_manifest

    ref = _bundle(tmp_path, {cap: role_from_preflight_manifest(m1)})
    cell1 = CoverageCell(cap, D1, "CFFEX.IF2501")
    cell2 = CoverageCell(cap, D2, "CFFEX.IF2501")
    result = admit_capabilities(
        _request(
            tmp_path,
            "ok",
            {cap: {cell1, cell2}},
            {cap: [reg.provider_id]},
            {reg.provider_id: reg},
            ref,
        )
    )
    assert result.capability(cap).window.scope == frozenset({cell1, cell2})
    got = _rows_from(result.capability(cap).window)
    assert sorted(r["close"] for r in got) == [100.0, 101.0]

    raw = (tmp_path / "bundle.json").read_bytes()
    tampered_path = tmp_path / "tampered.json"
    tampered_path.write_bytes(raw[:-1] + b" ")
    bad_sha_ref = ManifestRef(path=tampered_path, sha256=sha256(raw).hexdigest())
    with pytest.raises((AdmissionError, ValueError), match="sha256|digest|manifest"):
        admit_capabilities(
            _request(
                tmp_path,
                "tamper",
                {cap: {cell1}},
                {cap: [reg.provider_id]},
                {reg.provider_id: reg},
                bad_sha_ref,
            )
        )

    # Recompute external sha256 after mutating internal role content_digest: cannot self-certify.
    doc = json.loads(raw.decode("utf-8"))
    doc["roles"][cap]["revisions"][0]["content_digest"] = "0" * 64
    tampered2 = tmp_path / "tampered2.json"
    tampered2.write_text(json.dumps(doc), encoding="utf-8")
    ref2 = ManifestRef(path=tampered2, sha256=sha256(tampered2.read_bytes()).hexdigest())
    fetch_calls = []
    provider_id = reg.provider_id
    live_reg = register_row_provider(
        _spec(cap, provider_id, lambda cells: fetch_calls.append(cells) or [bar_a, bar_b]),
        registry=default_registry(),
    )
    with pytest.raises((AdmissionError, ValueError)):
        admit_capabilities(
            _request(
                tmp_path,
                "digest",
                {cap: {cell1}},
                {cap: [provider_id]},
                {provider_id: live_reg},
                ref2,
            )
        )
    assert fetch_calls == []

    # Swap root to a different valid receipt directory -> revision_id/content_digest mismatch.
    _, m_other = _seed_revision(
        tmp_path, "other", cap, [_bar_row(D1, "CFFEX.IF2501", 555.0)], {cell1}
    )
    doc2 = json.loads(raw.decode("utf-8"))
    doc2["roles"][cap]["revisions"][0]["root"] = m_other["revisions"][0]["root"]
    swapped = tmp_path / "swapped.json"
    swapped.write_text(json.dumps(doc2), encoding="utf-8")
    ref3 = ManifestRef(path=swapped, sha256=sha256(swapped.read_bytes()).hexdigest())
    with pytest.raises((AdmissionError, ValueError)):
        admit_capabilities(
            _request(
                tmp_path,
                "swap",
                {cap: {cell1}},
                {cap: [reg.provider_id]},
                {reg.provider_id: reg},
                ref3,
            )
        )


def test_manifest_mutual_exclusion_and_missing_or_cross_role(tmp_path):
    cap = "future-bar"
    cell = CoverageCell(cap, D1, "CFFEX.IF2501")
    reg, m1 = _seed_revision(tmp_path, "mx", cap, [_bar_row(D1, "CFFEX.IF2501", 100.0)], {cell})
    from joseph_dal import role_from_preflight_manifest

    ref = _bundle(tmp_path, {cap: role_from_preflight_manifest(m1)})
    for field, value in [
        ("revisions", {cap: [m1["revisions"][0]["root"]]}),
        ("replay_manifests", {cap: "m.json"}),
        ("expected_records", {cap: Path("/tmp/x")}),
        ("lake_snapshots", {cap: object()}),
    ]:
        with pytest.raises(ConfigError):
            _request(
                tmp_path,
                f"mix-{field}",
                {cap: {cell}},
                {cap: [reg.provider_id]},
                {reg.provider_id: reg},
                ref,
                **{field: value},
            )

    # Missing demanded role: demand calendar but bundle only has future-bar role.
    cal_cap = "trading-calendar"
    cal_cell = CoverageCell(cal_cap, D1, None)
    cal_reg, _ = _seed_revision(
        tmp_path,
        "cal",
        cal_cap,
        [
            {
                "day": D1.isoformat(),
                "timestamp": STAMP.isoformat(),
                "known_at": STAMP.isoformat(),
                "is_trading": True,
            }
        ],
        {cal_cell},
    )
    sources = {cap: [reg.provider_id], cal_cap: [cal_reg.provider_id]}
    providers = {reg.provider_id: reg, cal_reg.provider_id: cal_reg}
    with pytest.raises((AdmissionError, ValueError)):
        admit_capabilities(
            _request(
                tmp_path, "miss-role", {cap: {cell}, cal_cap: {cal_cell}}, sources, providers, ref
            )
        )

    # Cross-substituted role key: put future-bar revision under corporate-action role.
    cross_path = tmp_path / "cross.json"
    doc = json.loads((tmp_path / "bundle.json").read_text(encoding="utf-8"))
    doc["roles"] = {"corporate-action": doc["roles"][cap]}
    cross_path.write_text(json.dumps(doc), encoding="utf-8")
    cross_ref = ManifestRef(path=cross_path, sha256=sha256(cross_path.read_bytes()).hexdigest())
    with pytest.raises((AdmissionError, ValueError)):
        admit_capabilities(
            _request(
                tmp_path,
                "cross",
                {cap: {cell}},
                {cap: [reg.provider_id]},
                {reg.provider_id: reg},
                cross_ref,
            )
        )


def test_manifest_overlapping_subsets_identities_and_readonly_file(tmp_path):
    cap = "future-bar"
    rows = [
        _bar_row(D1, "CFFEX.IF2501", 100.0),
        _bar_row(D2, "CFFEX.IF2501", 101.0),
        _bar_row(D3, "CFFEX.IF2501", 102.0),
    ]
    cells = {CoverageCell(cap, d, "CFFEX.IF2501") for d in (D1, D2, D3)}
    _reg1, ma = _seed_revision(
        tmp_path,
        "part1",
        cap,
        rows[:2],
        cells - {CoverageCell(cap, D3, "CFFEX.IF2501")},
        source_identity="shared-src",
    )
    _, mb = _seed_revision(
        tmp_path,
        "part2",
        cap,
        rows[2:],
        {CoverageCell(cap, D3, "CFFEX.IF2501")},
        source_identity="shared-src",
    )
    from joseph_dal import role_from_preflight_manifest as rfp

    role_multi = {"revisions": rfp(ma)["revisions"] + rfp(mb)["revisions"]}
    # Both seeds must use same source identity as provider used at admission:
    reg_multi = register_row_provider(
        _spec(
            cap,
            "multi-reader",
            lambda demand: [r for r in rows if _spec_cell(cap, r) in demand],
            source_identity="shared-src",
        ),
        registry=default_registry(),
    )
    ref = _bundle(tmp_path, {cap: role_multi}, name="multi.json")
    before_bytes = (tmp_path / "multi.json").read_bytes()
    before_sha = sha256(before_bytes).hexdigest()

    c1, c2, c3 = (CoverageCell(cap, d, "CFFEX.IF2501") for d in (D1, D2, D3))
    res1 = admit_capabilities(
        _request(
            tmp_path,
            "sub1",
            {cap: {c1, c2}},
            {cap: [reg_multi.provider_id]},
            {reg_multi.provider_id: reg_multi},
            ref,
        )
    )
    w1 = res1.capability(cap).window
    rows1 = _rows_from(w1)
    overlap1 = _rows_from(w1)  # repeated read on same window

    res2 = admit_capabilities(
        _request(
            tmp_path,
            "sub2",
            {cap: {c2, c3}},
            {cap: [reg_multi.provider_id]},
            {reg_multi.provider_id: reg_multi},
            ref,
        )
    )
    w2 = res2.capability(cap).window
    rows2 = _rows_from(w2)

    assert sorted(r["close"] for r in rows1) == [100.0, 101.0]
    assert sorted(r["close"] for r in rows2) == [101.0, 102.0]
    assert overlap1 == rows1
    ids1 = {
        item.revision.record.revision_id
        for item in res1.capability(cap).window.candidates[0].result.revisions
    }
    ids2 = {
        item.revision.record.revision_id
        for item in res2.capability(cap).window.candidates[0].result.revisions
    }
    expected_c2_ids = {
        item.revision.record.revision_id
        for item in res2.capability(cap).window.candidates[0].result.revisions
        if CoverageCell(cap, D2, "CFFEX.IF2501") in item.scope
    }
    overlap_ids1 = {
        item.revision.record.revision_id
        for item in w1.candidates[0].result.revisions
        if CoverageCell(cap, D2, "CFFEX.IF2501") in item.scope
    }
    assert overlap_ids1 == expected_c2_ids and ids1 and ids2

    # Full-scope read matches subset overlap rows and identities for D2.
    res_full = admit_capabilities(
        _request(
            tmp_path,
            "full",
            {cap: {c1, c2, c3}},
            {cap: [reg_multi.provider_id]},
            {reg_multi.provider_id: reg_multi},
            ref,
        )
    )
    full_rows_by_close = {r["close"]: r for r in _rows_from(res_full.capability(cap).window)}
    sub_rows = {r["close"]: r for r in rows1 + rows2}
    assert full_rows_by_close[101.0] == sub_rows[101.0]
    assert sha256((tmp_path / "multi.json").read_bytes()).hexdigest() == before_sha
    assert (tmp_path / "multi.json").read_bytes() == before_bytes


def test_manifest_out_of_scope_missing_digest_and_cache_substitution_rejected(tmp_path):
    cap = "future-bar"
    rows = [_bar_row(D1, "CFFEX.IF2501", 100.0), _bar_row(D2, "CFFEX.IF2501", 999.0)]
    c1, c2 = CoverageCell(cap, D1, "CFFEX.IF2501"), CoverageCell(cap, D2, "CFFEX.IF2501")
    reg_pin, m1 = _seed_revision(tmp_path, "pin1", cap, rows[:1], {c1}, source_identity="pin-src")
    # Cache holds a newer different revision covering D2 and D1.
    _reg_cache, _ = _seed_revision(
        tmp_path, "cache2", cap, rows, {c1, c2}, source_identity="pin-src"
    )
    from joseph_dal import role_from_preflight_manifest

    ref = _bundle(tmp_path, {cap: role_from_preflight_manifest(m1)})
    before_sha = sha256((tmp_path / "bundle.json").read_bytes()).hexdigest()

    fetch_calls = []

    def forbidden_fetch(demand):
        fetch_calls.append(frozenset(demand))
        return rows

    provider_id = reg_pin.provider_id
    reg_spy = register_row_provider(
        _spec(cap, provider_id, forbidden_fetch, source_identity="pin-src"),
        registry=default_registry(),
    )
    for policy, allow in [
        ("local_first", False),
        ("strict_local", False),
        ("strict_local", True),
        ("local_first", True),
    ]:
        with pytest.raises((AdmissionError, ValueError, GapError)):
            admit_capabilities(
                _request(
                    tmp_path,
                    f"out-{policy}-{allow}",
                    {cap: {c1, c2}},
                    {cap: [provider_id]},
                    {provider_id: reg_spy},
                    ref,
                    cache_dir=tmp_path / "cache-cache2",
                    read_policy=policy,
                    allow_partial=allow,
                )
            )
    assert fetch_calls == []

    # Missing content_digest in a role ref is rejected before any provider fetch even with new sha256.
    doc = json.loads((tmp_path / "bundle.json").read_text())
    del doc["roles"][cap]["revisions"][0]["content_digest"]
    p = tmp_path / "missing-digest.json"
    p.write_text(json.dumps(doc), encoding="utf-8")
    mref = ManifestRef(path=p, sha256=sha256(p.read_bytes()).hexdigest())
    with pytest.raises((AdmissionError, ValueError)):
        admit_capabilities(
            _request(
                tmp_path, "mdig", {cap: {c1}}, {cap: [provider_id]}, {provider_id: reg_spy}, mref
            )
        )
    assert fetch_calls == []
    assert sha256((tmp_path / "bundle.json").read_bytes()).hexdigest() == before_sha

    # Subset inside scope never picks up newer cached rows for same cells: cache_dir is ignored.
    res = admit_capabilities(
        _request(
            tmp_path,
            "cache-sub",
            {cap: {c1}},
            {cap: [provider_id]},
            {provider_id: reg_pin},
            ref,
            cache_dir=tmp_path / "cache-cache2",
        )
    )
    got = _rows_from(res.capability(cap).window)
    assert [r["close"] for r in got] == [100.0]
    assert fetch_calls == []


def test_manifest_multi_product_terms_isolated_from_outer_if_only_binding(tmp_path):
    cap = "execution-terms"
    rows = [
        _term_row(D1, "CFFEX.IF2501", 0.0001),
        _term_row(D1, "CFFEX.IC2501", 0.0002),
        _term_row(D2, "CFFEX.IF2501", 0.0003),
        _term_row(D2, "CFFEX.IC2501", 0.0004),
    ]
    cells = {CoverageCell(cap, D1, None), CoverageCell(cap, D2, None)}
    reg, m1 = _seed_revision(tmp_path, "terms", cap, rows, cells, source_identity="terms-src")
    from joseph_dal import role_from_preflight_manifest

    ref = _bundle(tmp_path, {cap: role_from_preflight_manifest(m1)})
    cell = CoverageCell(cap, D1, None)
    outer_binding = ContractBinding(
        {("CFFEX.IF", D1): ("CFFEX.IF2501",), ("CFFEX.IF", D2): ("CFFEX.IF2501",)}
    )

    with contract_binding_scope(outer_binding):
        result = admit_capabilities(
            _request(
                tmp_path,
                "terms-outer",
                {cap: {cell}},
                {cap: [reg.provider_id]},
                {reg.provider_id: reg},
                ref,
            )
        )
        got = list(result.capability(cap).events())
        # Explicit IF-only binding projects the verified storage scope for the consumer.
        result2 = admit_capabilities(
            _request(
                tmp_path,
                "terms-ctx",
                {cap: {cell}},
                {cap: [reg.provider_id]},
                {reg.provider_id: reg},
                ref,
                context=AdmissionContext(contract_binding=outer_binding),
            )
        )
        got2 = list(result2.capability(cap).events())

    assert sorted(r["symbol"] for r in got) == ["CFFEX.IC2501", "CFFEX.IF2501"]
    assert sorted(r["symbol"] for r in got2) == ["CFFEX.IF2501"]


def test_open_export_and_open_revision_ignore_outer_binding(tmp_path):
    cap = "execution-terms"
    rows = [
        _term_row(D1, "CFFEX.IF2501", 0.0001),
        _term_row(D1, "CFFEX.IC2501", 0.0002),
    ]
    cell = CoverageCell(cap, D1, None)
    reg, m1 = _seed_revision(tmp_path, "exp-terms", cap, rows, {cell}, source_identity="exp-src")
    rev_root = m1["revisions"][0]["root"]
    chunk = dict(m1)
    chunk["window"] = {"start": D1.isoformat(), "end": D1.isoformat()}
    export_doc = {
        "status": "complete",
        "capability": cap,
        "provider": reg.provider_id,
        "chunks": [chunk],
        "expected_chunks": [{"start": D1.isoformat(), "end": D1.isoformat()}],
    }
    outer = ContractBinding({("CFFEX.IF", D1): ("CFFEX.IF2501",)})

    def drain(stream):
        out = []
        try:
            while True:
                try:
                    out.append(dict(stream.next()))
                except StopIteration:
                    break
        finally:
            stream.close()
        return out

    with contract_binding_scope(outer):
        s1 = open_export(export_doc, work_dir=tmp_path / "exp-work")
        got_export = drain(s1)
        s2 = open_revision(rev_root, provider_id=reg.provider_id, work_dir=tmp_path / "rev-work")
        got_rev = drain(s2)

    assert sorted(r["symbol"] for r in got_export) == ["CFFEX.IC2501", "CFFEX.IF2501"]
    assert sorted(r["symbol"] for r in got_rev) == ["CFFEX.IC2501", "CFFEX.IF2501"]


def test_non_fixed_strict_local_binding_negative_and_needs_auto_binding(tmp_path):
    cap = "future-bar"
    reg, _ = _seed_revision(
        tmp_path,
        "nonfixed",
        cap,
        [_bar_row(D1, "CFFEX.IF2501", 100.0)],
        {CoverageCell(cap, D1, "CFFEX.IF2501")},
    )
    product_cell = CoverageCell(cap, D1, "CFFEX.IF")
    with pytest.raises(GapError) as caught:
        admit_capabilities(
            AdmissionRequest(
                demands={cap: {product_cell}},
                sources={cap: [reg.provider_id]},
                providers={reg.provider_id: reg},
                work_dir=tmp_path / "nf-work",
                read_policy="strict_local",
                context=AdmissionContext(session_days=frozenset({D1}), instrument_kind="futures"),
            )
        )
    assert caught.value.payload.get("type") == "catalog_binding_gap"

    # _needs_auto_binding: explicit fixed sources never auto-bind; non-fixed day-only terms still do.
    ctx = AdmissionContext(instrument_kind="futures")
    day_cell = {CoverageCell("execution-terms", D1, None)}
    assert (
        _needs_auto_binding("execution-terms", ctx, day_cell, pinned=False, manifest=None) is True
    )
    assert (
        _needs_auto_binding("execution-terms", ctx, day_cell, pinned=True, manifest=None) is False
    )
    assert _needs_auto_binding("execution-terms", ctx, day_cell, pinned=False, manifest={}) is False


def test_manifest_relative_root_resolved_against_manifest_dir(tmp_path):
    cap = "future-bar"
    cell = CoverageCell(cap, D1, "CFFEX.IF2501")
    reg, m1 = _seed_revision(tmp_path, "rel", cap, [_bar_row(D1, "CFFEX.IF2501", 100.0)], {cell})
    from joseph_dal import role_from_preflight_manifest, write_bundle_manifest

    root = Path(m1["revisions"][0]["root"])
    role = role_from_preflight_manifest(m1)
    bundle_dir = tmp_path / "bundle-dir"
    bundle_dir.mkdir()
    role["revisions"][0]["root"] = os.path.relpath(root, bundle_dir)
    ref = write_bundle_manifest(bundle_dir / "rel-bundle.json", {cap: role})
    result = admit_capabilities(
        _request(
            tmp_path, "rel-ok", {cap: {cell}}, {cap: [reg.provider_id]}, {reg.provider_id: reg}, ref
        )
    )
    assert [r["close"] for r in _rows_from(result.capability(cap).window)] == [100.0]


def test_manifest_same_namespace_newer_cache_never_replaces_pin(tmp_path):
    cap = "future-bar"
    c1 = CoverageCell(cap, D1, "CFFEX.IF2501")
    old_row = _bar_row(D1, "CFFEX.IF2501", 100.0)
    new_row = _bar_row(D1, "CFFEX.IF2501", 999.0)
    cache_dir = tmp_path / "shared-cache"
    provider_id = "cache-shared-pid"

    def make_reg(price_row):
        return register_row_provider(
            _spec(cap, provider_id, lambda demand: [price_row], source_identity="same-source"),
            registry=default_registry(),
        )

    reg_old = make_reg(old_row)
    _, res_old = select_preflight(
        {c1},
        [provider_id],
        {provider_id: reg_old},
        work_dir=tmp_path / "seed-old-work",
        cache_dir=cache_dir,
        persist_manifest=True,
    )
    # Write a newer different revision into the exact same provider cache namespace.
    reg_new = make_reg(new_row)
    old_root = Path(res_old.manifest["revisions"][0]["root"])
    new_roots = list(reg_new.provider().acquire(frozenset({c1}), target_dir=old_root.parent))
    assert new_roots and len(new_roots) == 1
    old_id = res_old.manifest["revisions"][0]["record"]["revision_id"]
    from joseph_dal.verify import admit_receipt_file

    new_id = admit_receipt_file(new_roots[0], "receipt.json").record.revision_id
    assert old_id != new_id

    from joseph_dal import (
        role_from_preflight_manifest,
        validate_admission_config,
        write_bundle_manifest,
    )

    ref = write_bundle_manifest(
        tmp_path / "pin-old.json", {cap: role_from_preflight_manifest(res_old.manifest)}
    )
    validate_admission_config(sources={cap: [provider_id]}, manifest=ref, cache_dir=cache_dir)
    # Direct non-manifest replay with same cache_dir picks cache (may be newer); manifest mode must not.
    res_manifest = admit_capabilities(
        AdmissionRequest(
            demands={cap: {c1}},
            sources={cap: [provider_id]},
            providers={provider_id: reg_old},
            work_dir=tmp_path / "m-work",
            cache_dir=cache_dir,
            manifest=ref,
        )
    )
    got_rows = list(res_manifest.capability(cap).events())
    got_ids = {
        r.revision.record.revision_id
        for r in res_manifest.capability(cap).window.candidates[0].result.revisions
    }
    assert [r["close"] for r in got_rows] == [100.0]
    assert got_ids == {old_id}


@pytest.mark.parametrize("missing_key", ["root", "revision_id", "content_digest", "scope"])
def test_manifest_each_missing_ref_key_fails_before_fetch(tmp_path, missing_key):
    cap = "future-bar"
    c1 = CoverageCell(cap, D1, "CFFEX.IF2501")
    reg, m1 = _seed_revision(
        tmp_path, f"miss-{missing_key}", cap, [_bar_row(D1, "CFFEX.IF2501", 1.0)], {c1}
    )
    from joseph_dal import role_from_preflight_manifest

    role = role_from_preflight_manifest(m1)
    del role["revisions"][0][missing_key]
    path = tmp_path / f"missing-{missing_key}.json"
    raw = json.dumps({"version": 1, "roles": {cap: role}}).encode()
    path.write_bytes(raw)
    ref = ManifestRef(path=path, sha256=sha256(raw).hexdigest())
    fetch_calls = []
    spy = register_row_provider(
        _spec(cap, reg.provider_id, lambda cells: fetch_calls.append(cells) or []),
        registry=default_registry(),
    )
    with pytest.raises((AdmissionError, ValueError)):
        admit_capabilities(
            _request(
                tmp_path,
                f"mk-{missing_key}",
                {cap: {c1}},
                {cap: [spy.provider_id]},
                {spy.provider_id: spy},
                ref,
            )
        )
    assert fetch_calls == []


def test_manifest_live_policy_rejected_before_fetch(tmp_path):
    cap = "future-bar"
    c1 = CoverageCell(cap, D1, "CFFEX.IF2501")
    reg, m1 = _seed_revision(
        tmp_path, "live-refuse", cap, [_bar_row(D1, "CFFEX.IF2501", 1.0)], {c1}
    )
    from joseph_dal import role_from_preflight_manifest

    ref = _bundle(tmp_path, {cap: role_from_preflight_manifest(m1)})
    fetch_calls = []
    spy = register_row_provider(
        _spec(cap, reg.provider_id, lambda cells: fetch_calls.append(cells) or []),
        registry=default_registry(),
    )
    with pytest.raises((AdmissionError, ValueError)):
        admit_capabilities(
            _request(
                tmp_path,
                "live-pol",
                {cap: {c1}},
                {cap: [spy.provider_id]},
                {spy.provider_id: spy},
                ref,
                read_policy="live",
            )
        )
    assert fetch_calls == []


def test_read_export_clears_outer_binding(tmp_path):
    from joseph_dal.export import read_export

    cap = "execution-terms"
    rows = [_term_row(D1, "CFFEX.IF2501", 0.0001), _term_row(D1, "CFFEX.IC2501", 0.0002)]
    cell = CoverageCell(cap, D1, None)
    reg, m1 = _seed_revision(tmp_path, "re-export", cap, rows, {cell}, source_identity="re-src")
    chunk = dict(m1)
    chunk["window"] = {"start": D1.isoformat(), "end": D1.isoformat()}
    export_doc = {
        "status": "complete",
        "capability": cap,
        "provider": reg.provider_id,
        "chunks": [chunk],
        "expected_chunks": [{"start": D1.isoformat(), "end": D1.isoformat()}],
    }
    outer = ContractBinding({("CFFEX.IF", D1): ("CFFEX.IF2501",)})
    with contract_binding_scope(outer):
        got = read_export(export_doc, {reg.provider_id: reg}, work_dir=tmp_path / "re-work")
    assert sorted(r["symbol"] for r in got) == ["CFFEX.IC2501", "CFFEX.IF2501"]


def test_manifest_explicit_empty_evidence_consistent_across_subsets(tmp_path):
    cap = "future-bar"
    c1 = CoverageCell(cap, D1, "CFFEX.IF2501")
    c2 = CoverageCell(cap, D2, "CFFEX.IF2501")
    reg = register_row_provider(
        _spec(
            cap,
            "empty-bar-reg",
            lambda demand: [_bar_row(D1, "CFFEX.IF2501", 100.0)] if c1 in demand else [],
            source_identity="empty-src",
        ),
        registry=default_registry(),
        covered_empty=lambda demand, rows: (
            frozenset(demand) - frozenset(_spec_cell(cap, r) for r in rows)
        ),
    )
    _, pre = select_preflight(
        {c1, c2},
        [reg.provider_id],
        {reg.provider_id: reg},
        work_dir=tmp_path / "empty-work",
        cache_dir=tmp_path / "empty-cache",
        persist_manifest=True,
    )
    from joseph_dal import role_from_preflight_manifest

    ref = _bundle(tmp_path, {cap: role_from_preflight_manifest(pre.manifest)})
    # Overlap request containing both rows day and empty-attested day.
    w_sub = (
        admit_capabilities(
            _request(
                tmp_path,
                "empty-sub",
                {cap: {c1, c2}},
                {cap: [reg.provider_id]},
                {reg.provider_id: reg},
                ref,
            )
        )
        .capability(cap)
        .window
    )
    w_full = (
        admit_capabilities(
            _request(
                tmp_path,
                "empty-full",
                {cap: {c1, c2}},
                {cap: [reg.provider_id]},
                {reg.provider_id: reg},
                ref,
            )
        )
        .capability(cap)
        .window
    )
    assert c2 in w_sub.scope and c2 in w_full.scope
    assert list(w_sub.events()) == list(w_full.events())

    # Explicit empty proof preserved on pinned revision across subset reads.
    def empties(window):
        out = set()
        for item in window.candidates[0].result.revisions:
            cb = getattr(item.provider, "covered_empty", None)
            if callable(cb):
                out |= set(cb(item.revision))
        return out

    assert empties(w_sub) == empties(w_full) == {c2}


def test_manifest_cross_swapped_role_refs_fail_with_sources_configured(tmp_path):
    bar_cap = "future-bar"
    cal_cap = "trading-calendar"
    bc = CoverageCell(bar_cap, D1, "CFFEX.IF2501")
    cc = CoverageCell(cal_cap, D1, None)
    bar_reg, bar_m = _seed_revision(
        tmp_path, "sw-b", bar_cap, [_bar_row(D1, "CFFEX.IF2501", 10.0)], {bc}
    )
    cal_reg, cal_m = _seed_revision(
        tmp_path,
        "sw-c",
        cal_cap,
        [
            {
                "day": D1.isoformat(),
                "timestamp": STAMP.isoformat(),
                "known_at": STAMP.isoformat(),
                "is_trading": True,
            }
        ],
        {cc},
    )
    from joseph_dal import role_from_preflight_manifest

    # Both roles bound to canonical role keys but refs swapped between them.
    roles = {
        bar_cap: role_from_preflight_manifest(cal_m),
        cal_cap: role_from_preflight_manifest(bar_m),
    }
    path = tmp_path / "swapped-roles.json"
    raw = json.dumps({"version": 1, "roles": roles}).encode()
    path.write_bytes(raw)
    ref = ManifestRef(path=path, sha256=sha256(raw).hexdigest())
    fetch_calls = []

    def spy_fetch(rows, tag):
        def fetch(cells):
            fetch_calls.append((tag, cells))
            return rows

        return fetch

    p1 = register_row_provider(
        _spec(bar_cap, bar_reg.provider_id, spy_fetch([_bar_row(D1, "CFFEX.IF2501", 10.0)], "b")),
        registry=default_registry(),
    )
    p2 = register_row_provider(
        _spec(
            cal_cap,
            cal_reg.provider_id,
            spy_fetch(
                [
                    {
                        "day": D1.isoformat(),
                        "timestamp": STAMP.isoformat(),
                        "known_at": STAMP.isoformat(),
                        "is_trading": True,
                    }
                ],
                "c",
            ),
        ),
        registry=default_registry(),
    )
    with pytest.raises((AdmissionError, ValueError)):
        admit_capabilities(
            _request(
                tmp_path,
                "swapped-roles",
                {bar_cap: {bc}, cal_cap: {cc}},
                {bar_cap: [p1.provider_id], cal_cap: [p2.provider_id]},
                {p1.provider_id: p1, p2.provider_id: p2},
                ref,
            )
        )
    assert fetch_calls == []


def test_manifest_allow_partial_in_scope_still_full_coverage(tmp_path):
    cap = "future-bar"
    rows = [_bar_row(D1, "CFFEX.IF2501", 10.0), _bar_row(D2, "CFFEX.IF2501", 11.0)]
    c1, c2 = CoverageCell(cap, D1, "CFFEX.IF2501"), CoverageCell(cap, D2, "CFFEX.IF2501")
    reg, m1 = _seed_revision(tmp_path, "ap", cap, rows, {c1, c2})
    from joseph_dal import role_from_preflight_manifest

    ref = _bundle(tmp_path, {cap: role_from_preflight_manifest(m1)})
    result = admit_capabilities(
        _request(
            tmp_path,
            "ap-sub",
            {cap: {c2}},
            {cap: [reg.provider_id]},
            {reg.provider_id: reg},
            ref,
            allow_partial=True,
        )
    )
    window = result.capability(cap).window
    assert window.scope == frozenset({c2}) and window.gaps == frozenset()
    assert [r["close"] for r in window.events()] == [11.0]


def test_manifest_window_passes_context_cutoff_to_stream(tmp_path):
    cap = "future-bar"
    c1 = CoverageCell(cap, D1, "CFFEX.IF2501")
    c2 = CoverageCell(cap, D2, "CFFEX.IF2501")
    r1 = _bar_row(D1, "CFFEX.IF2501", 10.0)
    r2 = _bar_row(D2, "CFFEX.IF2501", 20.0)
    t_early = "2025-01-02T06:00:00+00:00"
    t_late = "2025-01-03T06:00:00+00:00"
    r1["timestamp"] = r1["known_at"] = t_early
    r2["timestamp"] = r2["known_at"] = t_late
    # Seed scope includes both cells (preflight coverage covers both), cutoff hides later bar at read.
    reg = register_row_provider(
        _spec(cap, "cutoff-seed", lambda demand: [r1, r2], source_identity="cutoff-src"),
        registry=default_registry(),
    )
    from joseph_dal.batch import select_preflight as sp

    _, pre = sp(
        {c1, c2},
        [reg.provider_id],
        {reg.provider_id: reg},
        work_dir=tmp_path / "cs-work",
        cache_dir=tmp_path / "cs-cache",
        persist_manifest=True,
    )
    from joseph_dal import role_from_preflight_manifest

    ref = _bundle(tmp_path, {cap: role_from_preflight_manifest(pre.manifest)})
    cut = datetime.fromisoformat("2025-01-02T12:00:00+00:00")
    with pytest.raises(AdmissionError, match="point-in-time validation failed"):
        admit_capabilities(
            _request(
                tmp_path,
                "cs-too-early",
                {cap: {c1, c2}},
                {cap: [reg.provider_id]},
                {reg.provider_id: reg},
                ref,
                context=AdmissionContext(cutoff=cut),
            )
        )
    only_first = admit_capabilities(
        _request(
            tmp_path,
            "cs-first",
            {cap: {c1}},
            {cap: [reg.provider_id]},
            {reg.provider_id: reg},
            ref,
            context=AdmissionContext(cutoff=cut),
        )
    )
    assert [r["close"] for r in only_first.capability(cap).events()] == [10.0]
    admitted_cut = datetime.fromisoformat("2025-01-03T12:00:00+00:00")
    result = admit_capabilities(
        _request(
            tmp_path,
            "cs-adm",
            {cap: {c1, c2}},
            {cap: [reg.provider_id]},
            {reg.provider_id: reg},
            ref,
            context=AdmissionContext(cutoff=admitted_cut),
        )
    )
    window = result.capability(cap).window
    later = datetime.fromisoformat("2025-01-04T00:00:00+00:00")
    assert window._effective_cutoff(later) == admitted_cut
    assert sorted(r["close"] for r in window.events(cutoff=later)) == [10.0, 20.0]
    with pytest.raises(ValueError, match="unavailable|no row available"):
        list(window.events(cutoff=cut))


def _lake_env(tmp_path):
    import joseph_dal_lake
    from test_futures_schema import DAY as LDAY
    from test_futures_schema import STAMP as LSTAMP
    from test_v2_export import snapshot

    from joseph_dal.batch import discover_batch_providers

    lake_root = tmp_path / "lake-src"
    pin_hex, cell = snapshot(lake_root, "future-bar")
    provider_id = "lake_future_bar"
    providers = discover_batch_providers(
        [joseph_dal_lake],
        provider_ids={provider_id},
        schemas=default_registry(),
        provider_settings={provider_id: {"root": str(lake_root), "pin": pin_hex}},
    )
    return lake_root, pin_hex, cell, providers, provider_id, LDAY, LSTAMP


def _snap_role(root, pin_hex, cells):
    from joseph_dal.preflight import _cells

    return {"root": str(root), "pin": pin_hex, "scope": _cells(cells)}


def test_manifest_snapshot_pin_role_admission_pin_binding_and_cutoff(tmp_path):
    lake_root, pin_hex, cell, providers, pid, _lday, lstamp = _lake_env(tmp_path)
    role = _snap_role(lake_root, pin_hex, {cell})
    ref = _bundle(tmp_path, {"future-bar": role}, name="snap.json")
    before_sha = sha256((tmp_path / "snap.json").read_bytes()).hexdigest()
    cutoff = lstamp + timedelta(hours=1)

    res = admit_capabilities(
        _request(
            tmp_path,
            "snap-ok",
            {"future-bar": {cell}},
            {"future-bar": [pid]},
            providers,
            ref,
            context=AdmissionContext(cutoff=cutoff),
        )
    )
    window = res.capability("future-bar").window
    assert window.scope == frozenset({cell})
    assert res.provenance["future-bar"]["lake_snapshot"] == pin_hex
    assert set(res.provenance) == {"future-bar"}
    got = list(res.capability("future-bar").events())
    assert len(got) == 1 and got[0]["close"] == 11.0
    assert sha256((tmp_path / "snap.json").read_bytes()).hexdigest() == before_sha

    early_cutoff = lstamp - timedelta(hours=1)
    with pytest.raises((AdmissionError, ValueError)):
        admit_capabilities(
            _request(
                tmp_path,
                "snap-late",
                {"future-bar": {cell}},
                {"future-bar": [pid]},
                providers,
                ref,
                context=AdmissionContext(cutoff=early_cutoff),
            )
        )


def test_manifest_snapshot_role_rejects_mixed_form_wrong_pin_wrong_provider_pin_and_out_of_scope(
    tmp_path,
):
    lake_root, pin_hex, cell, providers, pid, lday, _lstamp = _lake_env(tmp_path)
    from joseph_dal.preflight import _cells

    mixed_entry = dict(_snap_role(lake_root, pin_hex, {cell}))
    mixed_entry["revisions"] = [
        {
            "root": str(lake_root),
            "revision_id": "a" * 64,
            "content_digest": "b" * 64,
            "scope": _cells({cell}),
        }
    ]
    path1 = tmp_path / "mix-entry.json"
    raw1 = json.dumps({"version": 1, "roles": {"future-bar": mixed_entry}}).encode()
    path1.write_bytes(raw1)
    ref1 = ManifestRef(path=path1, sha256=sha256(raw1).hexdigest())
    with pytest.raises((AdmissionError, ValueError)):
        admit_capabilities(
            _request(
                tmp_path, "mx-e", {"future-bar": {cell}}, {"future-bar": [pid]}, providers, ref1
            )
        )

    bad_pin_role = _snap_role(lake_root, "0" * 64, {cell})
    path2 = tmp_path / "bad-pin.json"
    raw2 = json.dumps({"version": 1, "roles": {"future-bar": bad_pin_role}}).encode()
    path2.write_bytes(raw2)
    ref2 = ManifestRef(path=path2, sha256=sha256(raw2).hexdigest())
    with pytest.raises((AdmissionError, ValueError)):
        admit_capabilities(
            _request(
                tmp_path, "bad-pin", {"future-bar": {cell}}, {"future-bar": [pid]}, providers, ref2
            )
        )

    other_lake = tmp_path / "other-lake"
    from test_v2_export import snapshot as mk_snap

    other_pin, _ = mk_snap(other_lake, "future-bar")
    import joseph_dal_lake

    from joseph_dal.batch import discover_batch_providers

    other_providers = discover_batch_providers(
        [joseph_dal_lake],
        provider_ids={pid},
        schemas=default_registry(),
        provider_settings={pid: {"root": str(other_lake), "pin": other_pin}},
    )
    good_ref = _bundle(
        tmp_path, {"future-bar": _snap_role(lake_root, pin_hex, {cell})}, name="good-snap.json"
    )
    with pytest.raises((AdmissionError, ValueError)):
        admit_capabilities(
            _request(
                tmp_path,
                "prov-mismatch",
                {"future-bar": {cell}},
                {"future-bar": [pid]},
                other_providers,
                good_ref,
            )
        )

    other_cell = CoverageCell("future-bar", lday + timedelta(days=1), "CFFEX.IF2401")
    with pytest.raises((AdmissionError, ValueError)):
        admit_capabilities(
            _request(
                tmp_path,
                "snap-oos",
                {"future-bar": {other_cell}},
                {"future-bar": [pid]},
                providers,
                good_ref,
            )
        )

    with pytest.raises((AdmissionError, ValueError)):
        admit_capabilities(
            _request(tmp_path, "no-src", {"future-bar": {cell}}, {}, providers, good_ref)
        )
    with pytest.raises((AdmissionError, ValueError)):
        admit_capabilities(
            _request(
                tmp_path,
                "two-src",
                {"future-bar": {cell}},
                {"future-bar": [pid, "other"]},
                providers,
                good_ref,
            )
        )


def test_manifest_mixed_snapshot_and_receipt_roles_each_single_source(tmp_path):
    lake_root, pin_hex, snap_cell, providers, pid, lday, _lstamp = _lake_env(tmp_path)
    t_cells = [
        CoverageCell("trading-calendar", lday + timedelta(days=offset), None)
        for offset in (1, 2, 3)
    ]
    cal_rows = [
        {
            "day": (lday + timedelta(days=offset)).isoformat(),
            "timestamp": STAMP.isoformat(),
            "known_at": STAMP.isoformat(),
            "is_trading": True,
        }
        for offset in (1, 2, 3)
    ]
    cal_reg, cal_m = _seed_revision(tmp_path, "mix-cal", "trading-calendar", cal_rows, set(t_cells))
    from joseph_dal import role_from_preflight_manifest

    roles = {
        "future-bar": _snap_role(lake_root, pin_hex, {snap_cell}),
        "trading-calendar": role_from_preflight_manifest(cal_m),
    }
    ref = _bundle(tmp_path, roles, name="mixed-bundle.json")
    bundle_bytes = (tmp_path / "mixed-bundle.json").read_bytes()
    sources = {"future-bar": [pid], "trading-calendar": [cal_reg.provider_id]}
    provs = {**providers, cal_reg.provider_id: cal_reg}
    demands = {"future-bar": {snap_cell}, "trading-calendar": {t_cells[0], t_cells[1]}}

    res = admit_capabilities(_request(tmp_path, "mixed-1", demands, sources, provs, ref))
    assert res.capability("future-bar").window.scope == frozenset({snap_cell})
    assert res.capability("trading-calendar").window.scope == frozenset({t_cells[0], t_cells[1]})
    assert res.provenance["future-bar"].get("lake_snapshot") == pin_hex
    assert "lake_snapshot" not in res.provenance["trading-calendar"]
    bar_rows = list(res.capability("future-bar").events())
    cal_out1 = list(res.capability("trading-calendar").events())
    assert len(bar_rows) == 1 and len(cal_out1) == 2

    res2 = admit_capabilities(
        _request(
            tmp_path,
            "mixed-2",
            {"future-bar": {snap_cell}, "trading-calendar": {t_cells[1], t_cells[2]}},
            sources,
            provs,
            ref,
        )
    )
    assert res2.capability("future-bar").window.scope == frozenset({snap_cell})
    cal_out2 = list(res2.capability("trading-calendar").events())
    assert len(cal_out2) == 2 and {r["day"] for r in cal_out2} == {t_cells[1].day, t_cells[2].day}
    assert (tmp_path / "mixed-bundle.json").read_bytes() == bundle_bytes


@pytest.mark.parametrize(
    "bad_doc",
    [
        "bare_roles",
        "no_version",
        "bool_version",
        "str_version",
        "version_2",
        "extra_top",
        "roles_list",
    ],
)
def test_manifest_bundle_strict_version_and_roles_mapping(tmp_path, bad_doc):
    cap = "future-bar"
    cell = CoverageCell(cap, D1, "CFFEX.IF2501")
    reg, m1 = _seed_revision(
        tmp_path, f"strict-{bad_doc}", cap, [_bar_row(D1, "CFFEX.IF2501", 1.0)], {cell}
    )
    from joseph_dal import role_from_preflight_manifest

    role = role_from_preflight_manifest(m1)
    good = {"version": 1, "roles": {cap: role}}
    if bad_doc == "bare_roles":
        doc = {cap: role}
    elif bad_doc == "no_version":
        doc = {"roles": {cap: role}}
    elif bad_doc == "bool_version":
        doc = {**good, "version": True}
    elif bad_doc == "str_version":
        doc = {**good, "version": "1"}
    elif bad_doc == "version_2":
        doc = {**good, "version": 2}
    elif bad_doc == "extra_top":
        doc = {**good, "spot-bar": role}
    else:
        doc = {**good, "roles": []}
    path = tmp_path / f"bad-{bad_doc}.json"
    raw = json.dumps(doc).encode()
    path.write_bytes(raw)
    ref = ManifestRef(path=path, sha256=sha256(raw).hexdigest())
    fetch_calls = []
    spy = register_row_provider(
        _spec(cap, reg.provider_id, lambda cells: fetch_calls.append(cells) or []),
        registry=default_registry(),
    )
    with pytest.raises((AdmissionError, ValueError)):
        admit_capabilities(
            _request(
                tmp_path,
                f"sd-{bad_doc}",
                {cap: {cell}},
                {cap: [spy.provider_id]},
                {spy.provider_id: spy},
                ref,
            )
        )
    assert fetch_calls == []


def test_manifest_vacuum_empty_subset_c2_exact_scope_and_evidence(tmp_path):
    cap = "future-bar"
    c1 = CoverageCell(cap, D1, "CFFEX.IF2501")
    c2 = CoverageCell(cap, D2, "CFFEX.IF2501")
    reg = register_row_provider(
        _spec(
            cap,
            "vacuum-c2-reg",
            lambda demand: [_bar_row(D1, "CFFEX.IF2501", 100.0)] if c1 in demand else [],
            source_identity="vac-src",
        ),
        registry=default_registry(),
        covered_empty=lambda demand, rows: (
            frozenset(demand) - frozenset(_spec_cell(cap, r) for r in rows)
        ),
    )
    _, pre = select_preflight(
        {c1, c2},
        [reg.provider_id],
        {reg.provider_id: reg},
        work_dir=tmp_path / "vac-work",
        cache_dir=tmp_path / "vac-cache",
        persist_manifest=True,
    )
    from joseph_dal import role_from_preflight_manifest

    ref = _bundle(tmp_path, {cap: role_from_preflight_manifest(pre.manifest)})
    sha_before = sha256((tmp_path / "bundle.json").read_bytes()).hexdigest()

    # Request the vacuum cell c2 ALONE as an exact {c2} subset.
    w_only_c2 = (
        admit_capabilities(
            _request(
                tmp_path,
                "only-c2",
                {cap: {c2}},
                {cap: [reg.provider_id]},
                {reg.provider_id: reg},
                ref,
            )
        )
        .capability(cap)
        .window
    )
    assert w_only_c2.scope == frozenset({c2})
    assert list(w_only_c2.events()) == []

    # Full {c1, c2} read is non-vacuous on c1 and empty on c2 with same empty evidence.
    w_full = (
        admit_capabilities(
            _request(
                tmp_path,
                "full-c12",
                {cap: {c1, c2}},
                {cap: [reg.provider_id]},
                {reg.provider_id: reg},
                ref,
            )
        )
        .capability(cap)
        .window
    )
    assert w_full.scope == frozenset({c1, c2})
    assert len(list(w_full.events())) == 1

    def empties(window):
        out = set()
        for item in window.candidates[0].result.revisions:
            cb = getattr(item.provider, "covered_empty", None)
            if callable(cb):
                out |= set(cb(item.revision))
        return frozenset(out)

    assert empties(w_only_c2) == empties(w_full) == frozenset({c2})
    assert sha256((tmp_path / "bundle.json").read_bytes()).hexdigest() == sha_before


def test_manifest_valid_snapshot_pin_does_not_exempt_bad_receipt_role(tmp_path):
    lake_root, pin_hex, snap_cell, providers, pid, _, _ = _lake_env(tmp_path)
    # Receipt role under a DIFFERENT role key capability with deliberately wrong content_digest.
    cal_cap = "trading-calendar"
    cal_cell = CoverageCell(cal_cap, D1, None)
    cal_rows = [
        {
            "day": D1.isoformat(),
            "timestamp": STAMP.isoformat(),
            "known_at": STAMP.isoformat(),
            "is_trading": True,
        }
    ]
    cal_reg, cal_m = _seed_revision(tmp_path, "no-exempt-cal", cal_cap, cal_rows, {cal_cell})
    from joseph_dal import role_from_preflight_manifest

    bad_role = role_from_preflight_manifest(cal_m)
    bad_role["revisions"][0]["content_digest"] = "f" * 64
    path = tmp_path / "pin-plus-bad-receipt.json"
    raw = json.dumps(
        {
            "version": 1,
            "roles": {"future-bar": _snap_role(lake_root, pin_hex, {snap_cell}), cal_cap: bad_role},
        }
    ).encode()
    path.write_bytes(raw)
    ref = ManifestRef(path=path, sha256=sha256(raw).hexdigest())
    fetch_calls = []

    def spy_cal(demand):
        fetch_calls.append(frozenset(demand))
        return cal_rows

    cal_spy = register_row_provider(
        _spec(cal_cap, cal_reg.provider_id, spy_cal),
        registry=default_registry(),
    )
    sources = {"future-bar": [pid], cal_cap: [cal_spy.provider_id]}
    provs = {**providers, cal_spy.provider_id: cal_spy}
    with pytest.raises((AdmissionError, ValueError)):
        admit_capabilities(
            _request(
                tmp_path,
                "no-exempt",
                {"future-bar": {snap_cell}, cal_cap: {cal_cell}},
                sources,
                provs,
                ref,
                context=AdmissionContext(cutoff=datetime(2025, 12, 1, tzinfo=UTC)),
            )
        )
    assert fetch_calls == []


def test_four_security_roles_are_independent_in_fixed_replay(tmp_path):
    from joseph_dal import role_from_preflight_manifest

    stamp = datetime(2025, 1, 2, 8, tzinfo=UTC)
    symbol = "SSE.510050"
    common = {"day": D1.isoformat(), "symbol": symbol, "timestamp": stamp, "known_at": stamp}
    fixtures = {
        "spot-bar": (("close",), {**common, "close": 10.0}),
        "trading-calendar": (("is_trading",), {**common, "symbol": None, "is_trading": True}),
        "corporate-action": (
            ("event_id", "event_type", "publication_date"),
            {
                **common,
                "event_id": "dividend-1",
                "event_type": "dividend",
                "publication_date": D1,
            },
        ),
        "security-status": (
            ("listing_date", "listed", "tradable"),
            {
                **common,
                "listing_date": date(2020, 1, 2),
                "field_known_at": dict.fromkeys(("listing_date", "listed", "tradable"), stamp),
                "listed": True,
                "tradable": True,
            },
        ),
    }
    calls = []

    def seed(cap, fields, row, tag):
        cell = CoverageCell(cap, D1, None if cap == "trading-calendar" else symbol)
        provider_id = f"{cap}-{tag}"
        schema = default_registry().for_capability(cap)

        def fetch(_):
            calls.append(provider_id)
            return [row]

        spec = RowProviderSpec(
            provider_id,
            cap,
            fields,
            tuple(f for f in fields if f in schema.pit_fields),
            lambda row: cell,
            fetch,
        )
        registration = register_row_provider(spec, registry=default_registry())
        _, result = select_preflight(
            {cell},
            [provider_id],
            {provider_id: registration},
            work_dir=tmp_path / f"w-{provider_id}",
            cache_dir=tmp_path / f"c-{provider_id}",
            persist_manifest=True,
        )
        return cell, registration, role_from_preflight_manifest(result.manifest)

    seeded = {cap: seed(cap, fields, row, "one") for cap, (fields, row) in fixtures.items()}
    alternate = seed("spot-bar", ("close",), {**common, "close": 11.0}, "two")
    roles = {cap: value[2] for cap, value in seeded.items()}
    switched = {**roles, "spot-bar": alternate[2]}
    cutoff = datetime(2025, 1, 2, 9, tzinfo=UTC)
    calls.clear()
    for tag, active in (("one", seeded), ("two", {**seeded, "spot-bar": alternate})):
        ref = _bundle(tmp_path, roles if tag == "one" else switched, name=f"{tag}.json")
        result = admit_capabilities(
            _request(
                tmp_path,
                tag,
                {cap: {item[0]} for cap, item in active.items()},
                {cap: [item[1].provider_id] for cap, item in active.items()},
                {item[1].provider_id: item[1] for item in active.values()},
                ref,
                read_policy="strict_local",
                context=AdmissionContext(cutoff=cutoff),
            )
        )
        (bar,) = list(result.capability("spot-bar").events())
        assert bar["close"] == (10 if tag == "one" else 11)
        (status,) = list(result.capability("security-status").events())
        assert status["listing_date"] == date(2020, 1, 2) and status["listed"] is True
        (action,) = list(result.capability("corporate-action").events())
        assert type(action["publication_date"]) is date
    assert calls == []
    for cap in ("trading-calendar", "corporate-action", "security-status"):
        assert roles[cap] == switched[cap]


def test_fixed_terms_verify_all_then_project_requested_contracts(tmp_path):
    from joseph_dal import role_from_preflight_manifest

    cap = "execution-terms"
    cell = CoverageCell(cap, D1, None)
    symbols = ("CFFEX.IF2501", "CFFEX.IC2501", "CFFEX.IM2501")
    rows = [_term_row(D1, s, 0.0001 * (i + 1)) for i, s in enumerate(symbols)]
    reg, manifest = _seed_revision(
        tmp_path, "three-products", cap, rows, {cell}, source_identity="three"
    )
    ref = _bundle(tmp_path, {cap: role_from_preflight_manifest(manifest)})
    binding = ContractBinding({("CFFEX.IF", D1): (symbols[0],)})
    full = admit_capabilities(
        _request(
            tmp_path,
            "full-three",
            {cap: {cell}},
            {cap: [reg.provider_id]},
            {reg.provider_id: reg},
            ref,
        )
    )
    full_rows = list(full.capability(cap).events())
    assert {r["symbol"] for r in full_rows} == set(symbols)
    only = admit_capabilities(
        _request(
            tmp_path,
            "if-three",
            {cap: {cell}},
            {cap: [reg.provider_id]},
            {reg.provider_id: reg},
            ref,
            context=AdmissionContext(contract_binding=binding),
        )
    )
    if_rows = list(only.capability(cap).events())
    assert if_rows == [r for r in full_rows if r["symbol"] == symbols[0]]


def test_fixed_terms_tampering_unrequested_product_rejected(tmp_path):
    from joseph_dal import role_from_preflight_manifest

    cap = "execution-terms"
    cell = CoverageCell(cap, D1, None)
    symbols = ("CFFEX.IF2501", "CFFEX.IC2501", "CFFEX.IM2501")
    rows = [_term_row(D1, s) for s in symbols]
    reg, manifest = _seed_revision(
        tmp_path, "tamper-other", cap, rows, {cell}, source_identity="three"
    )
    ref = _bundle(tmp_path, {cap: role_from_preflight_manifest(manifest)})
    role = role_from_preflight_manifest(manifest)
    revision = role["revisions"][0]
    root = Path(revision["root"])
    record = revision.get("record")
    if record is None:
        record = json.loads((root / "receipt.json").read_text())
    data = root / record["files"][0]["path"]
    content = data.read_bytes()
    data.write_bytes(content + b"tamper")
    binding = ContractBinding({("CFFEX.IF", D1): (symbols[0],)})
    with pytest.raises((AdmissionError, ValueError, OSError)):
        admit_capabilities(
            _request(
                tmp_path,
                "tampered-if",
                {cap: {cell}},
                {cap: [reg.provider_id]},
                {reg.provider_id: reg},
                ref,
                context=AdmissionContext(contract_binding=binding),
            )
        )


@pytest.mark.parametrize("bad_clock", [None, "2025-01-02T12:00:00+00:00", "valid"])
def test_fixed_unrequested_product_terms_clock_must_be_verified(tmp_path, bad_clock):

    cap = "execution-terms"
    cell = CoverageCell(cap, D1, None)
    rows = [_term_row(D1, "CFFEX.IF2501"), _term_row(D1, "CFFEX.IC2501")]
    fields = default_registry().for_capability(cap).pit_fields
    for row in rows:
        row["field_known_at"] = dict.fromkeys(fields, STAMP.isoformat())
    if bad_clock is None:
        del rows[1]["field_known_at"][fields[0]]
        rows[1].pop("known_at", None)
        rows[1].pop("availability", None)
    elif bad_clock != "valid":
        rows[1]["field_known_at"][fields[0]] = bad_clock
        rows[1]["timestamp"] = bad_clock
        rows[1]["known_at"] = bad_clock
    from test_capability_admission import _event_revision, _file_provider

    events = [(cell, STAMP, row) for row in rows]
    root = tmp_path / "raw-revision"
    record = _event_revision(root, cap, events, schema_version="1")
    reg = _file_provider("terms-clock", cap, events, schema_version="1")
    ref = _bundle(
        tmp_path,
        {
            cap: {
                "revisions": [
                    {
                        "root": str(root),
                        "revision_id": record.revision_id,
                        "content_digest": record.content_digest,
                        "scope": [{"capability_id": cap, "day": D1.isoformat(), "symbol": None}],
                    }
                ]
            }
        },
    )
    context = AdmissionContext(
        cutoff=STAMP, contract_binding=ContractBinding({("CFFEX.IF", D1): ("CFFEX.IF2501",)})
    )
    if bad_clock == "valid":
        result = admit_capabilities(
            _request(
                tmp_path,
                "valid-clock-if",
                {cap: {cell}},
                {cap: [reg.provider_id]},
                {reg.provider_id: reg},
                ref,
                context=context,
            )
        )
        assert [row["symbol"] for row in result.capability(cap).events()] == ["CFFEX.IF2501"]
        return
    with pytest.raises(
        AdmissionError, match="point-in-time validation failed:.*(explicit|unavailable)"
    ):
        result = admit_capabilities(
            _request(
                tmp_path,
                "bad-clock-if",
                {cap: {cell}},
                {cap: [reg.provider_id]},
                {reg.provider_id: reg},
                ref,
                context=context,
            )
        )
        list(result.capability(cap).events())


def _cat_terms_lake_roles(tmp_path, *, extra_late=False):
    import joseph_dal_lake
    from test_export import calendar_provider, providers_map
    from test_lake_snapshot import (
        CAT_C1,
        CAT_CLOCK1,
        CAT_D1,
        make_catalog_lake_export,
    )

    from joseph_dal.batch import discover_batch_providers
    from joseph_dal.export import export_window
    from joseph_dal.lake_snapshot import Cutover, LakeExport, publish_snapshot
    from joseph_dal.row_provider import RowFetchResult
    from joseph_dal.row_registration import register_row_provider

    cat_root = tmp_path / "cat-snap"
    cat_item = make_catalog_lake_export(cat_root, "src-cat", CAT_D1, CAT_D1, {CAT_D1}, set())
    cat_pin = publish_snapshot(
        cat_root,
        [cat_item],
        [CAT_C1],
        cutover=Cutover("CN", "future-contract-catalog", None, CAT_D1, "src-cat", "src-cat"),
        parent=None,
    )

    terms_root = tmp_path / "terms-snap"
    terms_cell = CoverageCell("execution-terms", CAT_D1, None)
    in_symbol = f"CFFEX.ZZ{CAT_D1.strftime('%y%m')}"
    out_symbol = "CFFEX.ZZ2599"
    late_clock = CAT_CLOCK1 + timedelta(days=2)
    good_row = _term_row(CAT_D1, in_symbol, 0.0001)
    good_row["timestamp"] = good_row["known_at"] = CAT_CLOCK1.isoformat()
    out_row = _term_row(CAT_D1, out_symbol, 0.0009)
    stamp = late_clock if extra_late else CAT_CLOCK1
    out_row["timestamp"] = out_row["known_at"] = stamp.isoformat()
    schema = default_registry().for_capability("execution-terms")
    trows = [good_row, out_row]

    def tfetch(cells):
        return RowFetchResult(list(trows))

    tspec = RowProviderSpec(
        provider_id="src-terms",
        capability_id="execution-terms",
        fields=schema.fields,
        pit_fields=schema.pit_fields,
        cell_key=lambda r: terms_cell,
        fetch=tfetch,
        source_identity="src-terms",
        transports=("file",),
    )
    treg = register_row_provider(tspec, registry=default_registry(), transports=("file",))
    tdoc = export_window(
        "src-terms",
        "execution-terms",
        start=CAT_D1,
        end=CAT_D1,
        providers=providers_map(calendar_provider()) | {"src-terms": treg},
        sources={"trading-calendar": ["fixture-cal"]},
        lake_dir=terms_root / "_staging",
    )
    rids = {rev["record"]["revision_id"] for ch in tdoc["chunks"] for rev in ch["revisions"]}
    titem = LakeExport(tdoc, {r: CAT_CLOCK1 for r in rids}, "UTC", "fraction", "v1", "identity")
    tpin = publish_snapshot(
        terms_root,
        [titem],
        [terms_cell],
        cutover=Cutover("CN", "execution-terms", None, CAT_D1, "src-terms", "src-terms"),
        parent=None,
    )

    settings = {
        "lake_future_contract_catalog": {"root": str(cat_root), "pin": cat_pin},
        "lake_execution_terms": {"root": str(terms_root), "pin": tpin},
    }
    providers = discover_batch_providers(
        [joseph_dal_lake],
        provider_ids=set(settings),
        schemas=default_registry(),
        provider_settings=settings,
    )
    sources = {
        "future-contract-catalog": ["lake_future_contract_catalog"],
        "execution-terms": ["lake_execution_terms"],
    }
    roles = {
        "future-contract-catalog": _snap_role(cat_root, cat_pin, {CAT_C1}),
        "execution-terms": _snap_role(terms_root, tpin, {terms_cell}),
    }
    cutoff = late_clock - timedelta(hours=1) if extra_late else CAT_CLOCK1 + timedelta(hours=2)
    return (
        roles,
        providers,
        sources,
        {CAT_C1},
        {terms_cell},
        {CAT_D1},
        cutoff,
        in_symbol,
        out_symbol,
    )


def test_manifest_cat_and_snapshot_terms_group_strict_local_admits(tmp_path):
    roles, providers, sources, cat_cells, terms_cells, days, cutoff, in_sym, out_sym = (
        _cat_terms_lake_roles(tmp_path)
    )
    ref = _bundle(tmp_path, roles, name="cat-terms-bundle.json")
    ctx = AdmissionContext(
        instrument_kind="futures",
        session_days=frozenset(days),
        catalog_products=frozenset({"CFFEX.ZZ"}),
        cutoff=cutoff,
    )
    res = admit_capabilities(
        _request(
            tmp_path,
            "cat-terms-snap",
            {"future-contract-catalog": cat_cells, "execution-terms": terms_cells},
            sources,
            providers,
            ref,
            context=ctx,
            read_policy="strict_local",
        )
    )
    assert res.capability("future-contract-catalog").window.scope == frozenset(cat_cells)
    assert res.capability("execution-terms").window.scope == frozenset(terms_cells)
    assert res.provenance["future-contract-catalog"].get("lake_snapshot")
    assert res.provenance["execution-terms"].get("lake_snapshot")
    trows = list(res.capability("execution-terms").events())
    assert [r["symbol"] for r in trows] == [in_sym]
    assert all(r["symbol"] != out_sym for r in trows)


def test_manifest_non_roster_terms_clock_verified_and_missing_catalog_rejected(tmp_path):
    roles, providers, sources, cat_cells, terms_cells, days, cutoff, _, _ = _cat_terms_lake_roles(
        tmp_path / "late", extra_late=True
    )
    ref = _bundle(tmp_path / "late", roles, name="late-cat-terms.json")
    ctx = AdmissionContext(
        instrument_kind="futures",
        session_days=frozenset(days),
        catalog_products=frozenset({"CFFEX.ZZ"}),
        cutoff=cutoff,
    )
    # Non-roster row carries a clock after cutoff: storage verification must still reject it.
    with pytest.raises((AdmissionError, ValueError)):
        admit_capabilities(
            _request(
                tmp_path / "late",
                "late-cat-terms",
                {"future-contract-catalog": cat_cells, "execution-terms": terms_cells},
                sources,
                providers,
                ref,
                context=ctx,
                read_policy="strict_local",
            )
        )

    # catalog_products declared without admitted manifest catalog role -> cannot verify roster -> reject.
    roles2, providers2, sources2, _, terms_cells2, _, cutoff2, _, _ = _cat_terms_lake_roles(
        tmp_path / "terms-only"
    )
    ref2 = _bundle(tmp_path / "terms-only", {"execution-terms": roles2["execution-terms"]})
    with pytest.raises((AdmissionError, ValueError)):
        admit_capabilities(
            _request(
                tmp_path / "terms-only",
                "terms-only",
                {"execution-terms": terms_cells2},
                {"execution-terms": sources2["execution-terms"]},
                {k: v for k, v in providers2.items() if k == "lake_execution_terms"},
                ref2,
                context=AdmissionContext(
                    instrument_kind="futures",
                    session_days=frozenset(days),
                    catalog_products=frozenset({"CFFEX.ZZ"}),
                    cutoff=cutoff2,
                ),
            )
        )


def test_non_fixed_strict_local_terms_without_pin_still_rejected_no_fetch(tmp_path):
    cap = "execution-terms"
    day = date(2022, 7, 20)
    cell = CoverageCell(cap, day, None)
    rows = [_term_row(day, "CFFEX.IF2208", 0.0001)]
    fetch_calls = []
    reg = register_row_provider(
        _spec(
            cap,
            "unpinned-terms",
            lambda demand: fetch_calls.append(demand) or rows,
            source_identity="unpinned-terms",
        ),
        registry=default_registry(),
    )
    with pytest.raises(GapError) as caught:
        admit_capabilities(
            AdmissionRequest(
                demands={cap: {cell}},
                sources={cap: [reg.provider_id]},
                providers={reg.provider_id: reg},
                work_dir=tmp_path / "nf-terms-work",
                read_policy="strict_local",
                context=AdmissionContext(
                    instrument_kind="futures",
                    session_days=frozenset({day}),
                    catalog_products=frozenset({"CFFEX.IF"}),
                ),
            )
        )
    assert caught.value.payload.get("type") == "catalog_binding_gap"
    assert caught.value.payload.get("target_capability_id") == cap
    assert fetch_calls == []


def _zero_row_cat_case(tmp_path, *, completeness_mode="all"):
    import joseph_dal_lake
    from test_export import calendar_provider, providers_map
    from test_lake_snapshot import CAT_C1, CAT_CLOCK1, CAT_D1, make_catalog_lake_export

    from joseph_dal.batch import discover_batch_providers
    from joseph_dal.export import export_window
    from joseph_dal.lake_snapshot import Cutover, LakeExport, publish_snapshot

    cat_root = tmp_path / "cat-zero"
    cat_item = make_catalog_lake_export(
        cat_root, "src-cat", CAT_D1, CAT_D1, set(), {CAT_D1}, completeness_mode="all"
    )
    cat_pin = publish_snapshot(
        cat_root,
        [cat_item],
        [CAT_C1],
        cutover=Cutover("CN", "future-contract-catalog", None, CAT_D1, "src-cat", "src-cat"),
        parent=None,
    )

    terms_root = tmp_path / "terms-on-cat-day"
    terms_cell = CoverageCell("execution-terms", CAT_D1, None)
    in_symbol = f"CFFEX.ZZ{CAT_D1.strftime('%y%m')}"
    trow = _term_row(CAT_D1, in_symbol, 0.0001)
    t_clock = CAT_CLOCK1 - timedelta(hours=3)
    trow["timestamp"] = trow["known_at"] = t_clock.isoformat()
    schema = default_registry().for_capability("execution-terms")
    tspec = RowProviderSpec(
        provider_id="src-terms",
        capability_id="execution-terms",
        fields=schema.fields,
        pit_fields=schema.pit_fields,
        cell_key=lambda r: terms_cell,
        fetch=lambda cells: [trow],
        source_identity="src-terms",
        transports=("file",),
    )
    from joseph_dal.row_registration import register_row_provider

    treg = register_row_provider(tspec, registry=default_registry(), transports=("file",))
    tdoc = export_window(
        "src-terms",
        "execution-terms",
        start=CAT_D1,
        end=CAT_D1,
        providers=providers_map(calendar_provider()) | {"src-terms": treg},
        sources={"trading-calendar": ["fixture-cal"]},
        lake_dir=terms_root / "_staging",
    )
    rids = {rev["record"]["revision_id"] for ch in tdoc["chunks"] for rev in ch["revisions"]}
    titem = LakeExport(tdoc, {r: CAT_CLOCK1 for r in rids}, "UTC", "fraction", "v1", "identity")
    tpin = publish_snapshot(
        terms_root,
        [titem],
        [terms_cell],
        cutover=Cutover("CN", "execution-terms", None, CAT_D1, "src-terms", "src-terms"),
        parent=None,
    )

    settings = {
        "lake_future_contract_catalog": {"root": str(cat_root), "pin": cat_pin},
        "lake_execution_terms": {"root": str(terms_root), "pin": tpin},
    }
    providers = discover_batch_providers(
        [joseph_dal_lake],
        provider_ids=set(settings),
        schemas=default_registry(),
        provider_settings=settings,
    )
    sources = {
        "future-contract-catalog": ["lake_future_contract_catalog"],
        "execution-terms": ["lake_execution_terms"],
    }
    roles = {
        "future-contract-catalog": _snap_role(cat_root, cat_pin, {CAT_C1}),
        "execution-terms": _snap_role(terms_root, tpin, {terms_cell}),
    }
    return roles, providers, sources, {CAT_C1}, {terms_cell}, CAT_D1, CAT_CLOCK1, t_clock


def test_manifest_verified_explicit_empty_catalog_projects_no_eligible_terms(tmp_path):

    roles, providers, sources, cat_cells, tcells, day, cat_clock, _t_clock = _zero_row_cat_case(
        tmp_path
    )
    ref = _bundle(tmp_path, roles, name="empty-cat-bundle.json")
    cutoff = cat_clock + timedelta(hours=2)
    res = admit_capabilities(
        _request(
            tmp_path,
            "empty-cat-ok",
            {"future-contract-catalog": cat_cells, "execution-terms": tcells},
            sources,
            providers,
            ref,
            context=AdmissionContext(
                instrument_kind="futures",
                session_days=frozenset({day}),
                catalog_products=frozenset({"CFFEX.ZZ"}),
                cutoff=cutoff,
            ),
            read_policy="strict_local",
        )
    )
    assert res.capability("future-contract-catalog").window.scope == frozenset(cat_cells)
    assert res.capability("execution-terms").window.scope == frozenset(tcells)
    assert list(res.capability("execution-terms").events()) == []


@pytest.mark.parametrize("bad_kind", ["no_empty_proof", "late_completeness", "no_cutoff"])
def test_manifest_unproven_empty_catalog_cannot_clear_terms(tmp_path, bad_kind):

    if bad_kind == "no_empty_proof":
        from test_capability_admission import _event_revision, _file_provider

        cat, terms = "future-contract-catalog", "execution-terms"
        day = date(2025, 1, 2)
        stamp = datetime(2025, 1, 2, 8, tzinfo=UTC)
        cut = datetime(2025, 1, 2, 10, tzinfo=UTC)
        cc = CoverageCell(cat, day, "CFFEX.IF")
        tc = CoverageCell(terms, day, None)
        croot = tmp_path / "cat0"
        _event_revision(
            croot, cat, [], source="fixture", schema_version="2", revision_id="cat-0row"
        )
        crec = json.loads((croot / "receipt.json").read_text())
        trow = _term_row(day, "CFFEX.IF2501", 0.0001)
        troot = tmp_path / "t1"
        _event_revision(
            troot,
            terms,
            [(tc, stamp, trow)],
            source="fixture",
            schema_version="1",
            revision_id="t-r1",
        )
        trec = json.loads((troot / "receipt.json").read_text())
        roles = {
            cat: {
                "revisions": [
                    {
                        "root": str(croot),
                        "revision_id": "cat-0row",
                        "content_digest": crec["content_digest"],
                        "scope": [
                            {"capability_id": cat, "day": day.isoformat(), "symbol": cc.symbol}
                        ],
                    }
                ]
            },
            terms: {
                "revisions": [
                    {
                        "root": str(troot),
                        "revision_id": "t-r1",
                        "content_digest": trec["content_digest"],
                        "scope": [{"capability_id": terms, "day": day.isoformat(), "symbol": None}],
                    }
                ]
            },
        }
        ref = _bundle(tmp_path, roles, name="ce2-bundle.json")
        creg = _file_provider("cat0-p", cat, [], source="fixture", schema_version="2")
        creg.provider.coverage = staticmethod(
            lambda rev: Coverage("fixture", "2", frozenset({cc}), True)
        )
        treg = _file_provider(
            "t1-p", terms, [(tc, stamp, trow)], source="fixture", schema_version="1"
        )
        ctx = AdmissionContext(
            instrument_kind="futures",
            cutoff=cut,
            session_days=frozenset({day}),
            catalog_products=frozenset({"CFFEX.IF"}),
        )
        with pytest.raises((AdmissionError, ValueError)):
            admit_capabilities(
                _request(
                    tmp_path,
                    "ce2-neg",
                    {cat: {cc}, terms: {tc}},
                    {cat: [creg.provider_id], terms: [treg.provider_id]},
                    {creg.provider_id: creg, treg.provider_id: treg},
                    ref,
                    context=ctx,
                    read_policy="strict_local",
                )
            )
        return

    roles, providers, sources, cat_cells, tcells, day, cat_clock, _t_clock = _zero_row_cat_case(
        tmp_path
    )
    ref = _bundle(tmp_path, roles, name=f"{bad_kind}.json")
    # late_completeness: cutoff passes TERMS row clock (t_clock) but precedes CAT completeness clock (cat_clock).
    cut = (cat_clock - timedelta(hours=1)) if bad_kind == "late_completeness" else None
    with pytest.raises((AdmissionError, ValueError)):
        admit_capabilities(
            _request(
                tmp_path,
                bad_kind,
                {"future-contract-catalog": cat_cells, "execution-terms": tcells},
                sources,
                providers,
                ref,
                context=AdmissionContext(
                    instrument_kind="futures",
                    session_days=frozenset({day}),
                    catalog_products=frozenset({"CFFEX.ZZ"}),
                    cutoff=cut,
                ),
                read_policy="strict_local",
            )
        )


def test_manifest_snapshot_role_never_reads_seeded_cache_revision(tmp_path, monkeypatch):
    from dataclasses import replace

    from joseph_dal import manifest_replay
    from joseph_dal.row_provider import RowFetchResult
    from joseph_dal.row_registration import register_row_provider

    lake_root, pin_hex, cell, providers, pid, _lday, lstamp = _lake_env(tmp_path)
    base_spec = providers[pid].provider.row_spec
    settings = {pid: {"root": str(lake_root), "pin": pin_hex}}

    def spoof_fetch(cells):
        out = base_spec.fetch(cells)
        rows = [{**row, "volume": 555.0} for row in out.rows]
        return RowFetchResult(rows, covered_empty=out.covered_empty, completeness=out.completeness)

    spoof_reg = register_row_provider(
        replace(base_spec, fetch=spoof_fetch), registry=default_registry()
    )
    seeded_cache = tmp_path / "seeded-cache"
    _s, seeded = select_preflight(
        {cell},
        [pid],
        {pid: spoof_reg},
        work_dir=tmp_path / "seed-work",
        cache_dir=seeded_cache,
        provider_settings=settings,
        read_policy="local_first",
    )
    assert seeded.manifest["status"] == "success"
    _s2, probe = select_preflight(
        {cell},
        [pid],
        {pid: providers[pid]},
        work_dir=tmp_path / "probe-work",
        cache_dir=seeded_cache,
        provider_settings=settings,
        read_policy="local_first",
    )
    assert probe.revisions and not probe.gaps
    assert (
        probe.manifest["revisions"][0]["record"]["revision_id"]
        == seeded.manifest["revisions"][0]["record"]["revision_id"]
    )
    assert (
        Path(probe.manifest["revisions"][0]["root"])
        .resolve()
        .is_relative_to(seeded_cache.resolve())
    )

    role = _snap_role(lake_root, pin_hex, {cell})
    ref = _bundle(tmp_path, {"future-bar": role}, name="snap-cache.json")
    calls = []
    real_select = manifest_replay.select_preflight

    def spy_select(*args, **kwargs):
        calls.append((args, kwargs))
        return real_select(*args, **kwargs)

    monkeypatch.setattr(manifest_replay, "select_preflight", spy_select)
    cutoff = lstamp + timedelta(hours=1)
    preexisting_roots = {p.parent.resolve() for p in seeded_cache.rglob("receipt.json")}
    res = admit_capabilities(
        _request(
            tmp_path,
            "snap-no-cache",
            {"future-bar": {cell}},
            {"future-bar": [pid]},
            providers,
            ref,
            context=AdmissionContext(cutoff=cutoff),
            cache_dir=seeded_cache,
            provider_settings=settings,
        )
    )
    rows = list(res.capability("future-bar").events())
    assert [r["volume"] for r in rows] == [10.0]
    assert res.capability("future-bar").result.manifest.get("strict_local_zero_host_live") is True
    assert not calls  # the fixed reader already passed source preflight
    manifest = res.capability("future-bar").result.manifest
    assert manifest["read_policy"] == "strict_local"
    assert manifest["snapshot"]["pin"] == pin_hex
    (item,) = manifest["revisions"]
    assert Path(item["root"]).parent == lake_root / "objects"
    assert Path(item["root"]).resolve() not in preexisting_roots


def test_manifest_snapshot_partial_demand_aligns_pin_scope_with_role_scope(tmp_path, monkeypatch):
    from test_export import calendar_provider, providers_map
    from test_v2_export import bar_row

    from joseph_dal.export import export_window
    from joseph_dal.lake_admission import LakeChecks
    from joseph_dal.lake_snapshot import Cutover, LakeExport, publish_snapshot

    cap = "future-bar"
    r1 = bar_row() | {"day": D1.isoformat()}
    r2 = bar_row() | {"day": D2.isoformat(), "volume": 20.0}
    c1 = CoverageCell(cap, D1, r1["symbol"])
    c2 = CoverageCell(cap, D2, r2["symbol"])
    spec = _spec(
        cap, "two-bar-src", lambda cells: [r for c, r in ((c1, r1), (c2, r2)) if c in cells]
    )
    reg = register_row_provider(spec, registry=default_registry())
    doc = export_window(
        reg.provider_id,
        cap,
        start=date.fromisoformat(r1["day"]),
        end=D1 + timedelta(days=1),
        providers=providers_map(calendar_provider()) | {reg.provider_id: reg},
        symbols=[r1["symbol"]],
        sources={"trading-calendar": ["fixture-cal"]},
        lake_dir=tmp_path / "two-lake" / "batch",
    )
    revisions = doc["chunks"][0]["revisions"]
    pin_hex = publish_snapshot(
        tmp_path / "two-lake",
        [
            LakeExport(
                doc,
                {rev["record"]["revision_id"]: STAMP for rev in revisions},
                "UTC",
                "fraction",
                "v1",
                "identity",
            )
        ],
        [c1, c2],
        cutover=Cutover("test", cap, None, c2.day, reg.provider_id, "later"),
        parent=None,
    )
    import joseph_dal_lake

    from joseph_dal.batch import discover_batch_providers

    pid = "lake_future_bar"
    providers = discover_batch_providers(
        [joseph_dal_lake],
        provider_ids={pid},
        schemas=default_registry(),
        provider_settings={pid: {"root": str(tmp_path / "two-lake"), "pin": pin_hex}},
    )
    role = _snap_role(tmp_path / "two-lake", pin_hex, {c1, c2})
    ref = _bundle(tmp_path, {"future-bar": role}, name="partial-snap.json")
    pin_scopes = []
    real_verify = LakeChecks.verify

    def track_verify(self, cap_arg, result, cells, cutoff):
        pin_scopes.append(self.pins[cap_arg].scope)
        return real_verify(self, cap_arg, result, cells, cutoff)

    monkeypatch.setattr(LakeChecks, "verify", track_verify)
    cutoff = STAMP + timedelta(hours=1)
    res = admit_capabilities(
        _request(
            tmp_path,
            "partial-snap",
            {cap: {c1}},
            {cap: [pid]},
            providers,
            ref,
            context=AdmissionContext(cutoff=cutoff),
        )
    )
    assert res.capability(cap).window.scope == frozenset({c1})
    assert pin_scopes and all(s == frozenset({c1, c2}) for s in pin_scopes)
    assert sorted(r["volume"] for r in res.events(cap)) == [10.0]


def test_manifest_snapshot_role_revisions_survive_workdir_removal_for_replay(tmp_path):
    import shutil
    from dataclasses import replace as dc_replace

    from joseph_dal.row_provider import RowFetchResult
    from joseph_dal.row_registration import register_row_provider

    lake_root, pin_hex, cell, providers, pid, _lday, lstamp = _lake_env(tmp_path)
    base_spec = providers[pid].provider.row_spec
    settings = {pid: {"root": str(lake_root), "pin": pin_hex}}

    def spoof_fetch(cells):
        out = base_spec.fetch(cells)
        rows = [{**row, "volume": 555.0} for row in out.rows]
        return RowFetchResult(rows, covered_empty=out.covered_empty, completeness=out.completeness)

    spoof_reg = register_row_provider(
        dc_replace(base_spec, fetch=spoof_fetch), registry=default_registry()
    )
    cache_root = tmp_path / "cache"
    _s, seeded = select_preflight(
        {cell},
        [pid],
        {pid: spoof_reg},
        work_dir=tmp_path / "seed-work",
        cache_dir=cache_root,
        provider_settings=settings,
        read_policy="local_first",
    )
    preexisting_roots = {Path(r["root"]).resolve() for r in seeded.manifest["revisions"]}

    role = _snap_role(lake_root, pin_hex, {cell})
    ref = _bundle(tmp_path, {"future-bar": role}, name="snap-lifetime.json")
    temp_work = tmp_path / "temp-prepare-work"
    cutoff = lstamp + timedelta(hours=1)
    req = dc_replace(
        _request(
            tmp_path,
            "snap-lifetime",
            {"future-bar": {cell}},
            {"future-bar": [pid]},
            providers,
            ref,
            context=AdmissionContext(cutoff=cutoff),
            cache_dir=cache_root,
            provider_settings=settings,
        ),
        work_dir=temp_work,
    )
    prepared = admit_capabilities(req)
    assert [r["volume"] for r in prepared.events("future-bar")] == [10.0]
    manifest_path = tmp_path / "prepared-manifest.json"
    manifest_path.write_text(json.dumps(prepared.capability("future-bar").result.manifest))
    saved = json.loads(manifest_path.read_text())
    recorded_roots = [Path(item["root"]).resolve() for item in saved["revisions"]]
    assert recorded_roots
    assert not any(root in preexisting_roots for root in recorded_roots)

    shutil.rmtree(temp_work, ignore_errors=True)

    replay = admit_capabilities(
        dc_replace(
            req,
            work_dir=tmp_path / "replay-work",
            cache_dir=None,
            manifest=None,
            replay_manifests={"future-bar": saved},
            read_policy="strict_local",
        )
    )
    assert [r["volume"] for r in replay.events("future-bar")] == [10.0]


def _calendar_bundle(tmp_path, bar_root, bar_pin, bar_cells, bar_providers, pid, lday, lstamp):
    import joseph_dal_lake
    from test_export import calendar_provider, providers_map

    from joseph_dal.batch import discover_batch_providers
    from joseph_dal.export import export_window
    from joseph_dal.lake_snapshot import Cutover, LakeExport, publish_snapshot

    cal_cap = "trading-calendar"
    cal_cell = CoverageCell(cal_cap, lday, None)
    late_stamp = lstamp + timedelta(days=2)
    cal_row = {
        "day": lday.isoformat(),
        "symbol": None,
        "is_trading": True,
        "timestamp": late_stamp.isoformat(),
        "known_at": late_stamp.isoformat(),
    }
    cal_provider = calendar_provider("cal-fixture", fetch=lambda cells: [cal_row])
    cal_root = tmp_path / "cal-lake"
    doc = export_window(
        cal_provider.provider_id,
        cal_cap,
        start=lday,
        end=lday,
        providers=providers_map(cal_provider),
        sources={cal_cap: [cal_provider.provider_id]},
        lake_dir=cal_root / "batch",
    )
    rid = doc["chunks"][0]["revisions"][0]["record"]["revision_id"]
    cal_pin = publish_snapshot(
        cal_root,
        [LakeExport(doc, {rid: late_stamp}, "UTC", "boolean", "v1", "identity")],
        [cal_cell],
        cutover=Cutover("test", cal_cap, None, lday, cal_provider.provider_id, "later"),
        parent=None,
    )
    cal_pid = "lake_trading_calendar"
    cal_providers = discover_batch_providers(
        [joseph_dal_lake],
        provider_ids={cal_pid},
        schemas=default_registry(),
        provider_settings={cal_pid: {"root": str(cal_root), "pin": cal_pin}},
    )
    providers = {**bar_providers, **cal_providers}
    sources = {"future-bar": [pid], cal_cap: [cal_pid]}
    roles = {
        "future-bar": _snap_role(bar_root, bar_pin, bar_cells),
        cal_cap: _snap_role(cal_root, cal_pin, {cal_cell}),
    }
    ref = _bundle(tmp_path, roles, name="non-demand-cutoff.json")
    return providers, sources, ref, cal_root, cal_cell


def test_oversized_undemanded_role_reuses_only_verified_scope(tmp_path, monkeypatch):
    from test_futures_schema import STAMP as ROW_STAMP
    from test_lake_snapshot import track_select

    from joseph_dal import lake_snapshot

    root, pin, first, second, bars, pid = _two_cell_lake(tmp_path)
    providers, sources, ref, _, calendar = _calendar_bundle(
        tmp_path, root, pin, {first, second}, bars, pid, D1, ROW_STAMP
    )
    lake_snapshot._clear_snapshot_pure_cache()
    monkeypatch.setattr(lake_snapshot, "_PURE_CACHE_MAX_ROWS", 1)
    selects = track_select(monkeypatch)

    def read(tag, cell):
        cap = cell.capability_id
        request = _request(
            tmp_path, tag, {cap: {cell}}, sources, providers, ref, read_policy="strict_local"
        )
        return list(admit_capabilities(request).events(cap))

    cold = read("cold", calendar)
    assert cold[0]["is_trading"] is True
    checks = []
    original = lake_snapshot._changed_identity

    def checked(identities):
        checks.append(identities[0][0])
        return original(identities)

    monkeypatch.setattr(lake_snapshot, "_changed_identity", checked)
    assert read("warm", calendar) == cold
    # The deferred layout comparison cannot stand in for scope verification.
    assert checks.count(root.resolve()) == 1
    assert [r for r, _, _ in selects].count(root) == 1
    assert read("first", first)[0]["volume"] == 10.0
    assert read("second", second)[0]["volume"] == 20.0
    assert read("again", calendar) == cold
    next((root / "objects").rglob("*.parquet")).write_bytes(b"changed")
    with pytest.raises(ValueError, match="changed"):
        read("changed", calendar)
    with pytest.raises(ValueError, match="snapshot file changed"):
        lake_snapshot.recheck_identity(root, pin)


def test_manifest_non_demand_snapshot_role_not_bound_by_other_demand_cutoff(tmp_path, monkeypatch):
    from joseph_dal import lake_snapshot
    from joseph_dal.lake_admission import LakeChecks

    lake_root, pin_hex, cell, bar_providers, pid, lday, lstamp = _lake_env(tmp_path)
    providers, sources, ref, cal_root, cal_cell = _calendar_bundle(
        tmp_path, lake_root, pin_hex, {cell}, bar_providers, pid, lday, lstamp
    )
    cal_cap = cal_cell.capability_id
    reads = []
    real_select = lake_snapshot._select

    def track_select(root, doc, requested, **kwargs):
        reads.append((root, frozenset(requested)))
        return real_select(root, doc, requested, **kwargs)

    verified = []
    real_verify = LakeChecks.verify

    def track_verify(self, cap_arg, result, cells, cutoff):
        verified.append((cap_arg, frozenset(cells), cutoff))
        return real_verify(self, cap_arg, result, cells, cutoff)

    monkeypatch.setattr(lake_snapshot, "_select", track_select)
    monkeypatch.setattr(LakeChecks, "verify", track_verify)
    res = admit_capabilities(
        _request(
            tmp_path,
            "non-demand-cutoff",
            {"future-bar": {cell}},
            sources,
            providers,
            ref,
            context=AdmissionContext(cutoff=lstamp + timedelta(hours=1)),
        )
    )
    assert res.capability("future-bar").window.scope == frozenset({cell})
    # The late calendar row lies beyond the bar demand cutoff; the non-demand pin is read
    # directly at full scope instead of passing through a demand-window verification.
    cal_reads = [requested for root, requested in reads if root == cal_root.resolve()]
    assert cal_reads == [frozenset({cal_cell})]
    assert not any(cap_arg == cal_cap for cap_arg, _, _ in verified)
    assert any(cap_arg == "future-bar" and cells == {cell} for cap_arg, cells, _ in verified)


def _two_cell_lake(tmp_path):
    """Publish one two-cell future-bar pin so every strict-subset demand leaves remaining scope."""
    import joseph_dal_lake
    from test_export import calendar_provider, providers_map
    from test_v2_export import bar_row

    from joseph_dal.batch import discover_batch_providers
    from joseph_dal.export import export_window
    from joseph_dal.lake_snapshot import Cutover, LakeExport, publish_snapshot

    cap = "future-bar"
    r1 = bar_row() | {"day": D1.isoformat()}
    r2 = bar_row() | {"day": D2.isoformat(), "volume": 20.0}
    c1 = CoverageCell(cap, D1, r1["symbol"])
    c2 = CoverageCell(cap, D2, r2["symbol"])
    reg = register_row_provider(
        _spec(cap, "two-bar-src", lambda cells: [r for c, r in ((c1, r1), (c2, r2)) if c in cells]),
        registry=default_registry(),
    )
    doc = export_window(
        reg.provider_id,
        cap,
        start=D1,
        end=D2,
        providers=providers_map(calendar_provider()) | {reg.provider_id: reg},
        symbols=[r1["symbol"]],
        sources={"trading-calendar": ["fixture-cal"]},
        lake_dir=tmp_path / "two-lake" / "batch",
    )
    revisions = doc["chunks"][0]["revisions"]
    pin_hex = publish_snapshot(
        tmp_path / "two-lake",
        [
            LakeExport(
                doc,
                {rev["record"]["revision_id"]: STAMP for rev in revisions},
                "UTC",
                "fraction",
                "v1",
                "identity",
            )
        ],
        [c1, c2],
        cutover=Cutover("test", cap, None, c2.day, reg.provider_id, "later"),
        parent=None,
    )
    pid = "lake_future_bar"
    providers = discover_batch_providers(
        [joseph_dal_lake],
        provider_ids={pid},
        schemas=default_registry(),
        provider_settings={pid: {"root": str(tmp_path / "two-lake"), "pin": pin_hex}},
    )
    return tmp_path / "two-lake", pin_hex, c1, c2, providers, pid


def test_manifest_remaining_scope_reads_full_scope_once_without_materialization(
    tmp_path, monkeypatch
):
    from importlib import import_module

    from test_futures_schema import STAMP as ROW_STAMP

    from joseph_dal import lake_snapshot, manifest_replay

    preflight_module = import_module("joseph_dal.preflight")
    from joseph_dal.lake_admission import LakeChecks
    from joseph_dal.lake_snapshot import _clear_snapshot_pure_cache

    cap = "future-bar"
    lake_root, pin_hex, c1, c2, providers, pid = _two_cell_lake(tmp_path)
    pin_scope = frozenset({c1, c2})
    ref = _bundle(tmp_path, {cap: _snap_role(lake_root, pin_hex, pin_scope)}, name="remaining.json")
    _clear_snapshot_pure_cache()
    selects = []
    real_select = lake_snapshot._select

    def spy_select(root, doc, requested, **kwargs):
        selects.append(frozenset(requested))
        return real_select(root, doc, requested, **kwargs)

    materialized = []
    real_revisions = manifest_replay.snapshot_revisions

    def spy_revisions(capability, cells, *args, **kwargs):
        materialized.append(frozenset(cells))
        return real_revisions(capability, cells, *args, **kwargs)

    preflights = []
    real_preflight = preflight_module._preflight

    def spy_preflight(*args, **kwargs):
        if kwargs.get("snapshot_selection"):
            preflights.append(frozenset(args[0]))
        return real_preflight(*args, **kwargs)

    verified = []
    real_verify = LakeChecks.verify

    def spy_verify(self, cap_arg, result, cells, cutoff):
        verified.append((cap_arg, frozenset(cells), cutoff))
        return real_verify(self, cap_arg, result, cells, cutoff)

    monkeypatch.setattr(lake_snapshot, "_select", spy_select)
    monkeypatch.setattr(manifest_replay, "snapshot_revisions", spy_revisions)
    monkeypatch.setattr(preflight_module, "_preflight", spy_preflight)
    monkeypatch.setattr(LakeChecks, "verify", spy_verify)
    cutoff = ROW_STAMP + timedelta(hours=1)

    def admit(tag, cell, at):
        return admit_capabilities(
            _request(
                tmp_path,
                tag,
                {cap: {cell}},
                {cap: [pid]},
                providers,
                ref,
                context=AdmissionContext(cutoff=at),
            )
        )

    first = admit("remaining-c1", c1, cutoff)
    assert [r["volume"] for r in first.events(cap)] == [10.0]
    assert [requested for requested in selects if requested == pin_scope] == [pin_scope]
    second = admit("remaining-c2", c2, cutoff)
    assert [r["volume"] for r in second.events(cap)] == [20.0]
    assert [requested for requested in selects if requested == pin_scope] == [pin_scope]
    assert materialized == []
    assert preflights == [frozenset({c1}), frozenset({c2})]

    early_cutoff = ROW_STAMP - timedelta(hours=1)
    with pytest.raises(AdmissionError):
        admit("remaining-early", c1, early_cutoff)
    assert materialized == []
    assert preflights == [frozenset({c1}), frozenset({c2}), frozenset({c1})]
    assert verified == [
        (cap, frozenset({c1}), cutoff),
        (cap, frozenset({c2}), cutoff),
        (cap, frozenset({c1}), early_cutoff),
    ]


def test_manifest_remaining_scope_catalog_requires_complete_clocks(tmp_path, monkeypatch):
    import joseph_dal_lake
    from test_lake_snapshot import (
        CAT_C1,
        CAT_C2,
        CAT_CLOCK2,
        CAT_D1,
        CAT_D2,
        make_catalog_lake_export,
    )

    from joseph_dal import lake_snapshot
    from joseph_dal.batch import discover_batch_providers
    from joseph_dal.lake_snapshot import Cutover, publish_snapshot

    cap = "future-contract-catalog"
    cat_root = tmp_path / "cat-lake"
    item = make_catalog_lake_export(cat_root, "src-cat", CAT_D1, CAT_D2, {CAT_D2}, {CAT_D1})
    cat_pin = publish_snapshot(
        cat_root,
        [item],
        [CAT_C1, CAT_C2],
        cutover=Cutover("CN", cap, None, CAT_D2, "src-cat", "src-cat"),
        parent=None,
    )
    pid = "lake_future_contract_catalog"
    providers = discover_batch_providers(
        [joseph_dal_lake],
        provider_ids={pid},
        schemas=default_registry(),
        provider_settings={pid: {"root": str(cat_root), "pin": cat_pin}},
    )
    ref = _bundle(tmp_path, {cap: _snap_role(cat_root, cat_pin, {CAT_C1, CAT_C2})}, name="cat.json")
    real_inputs = lake_snapshot._snapshot_inputs

    def incomplete_clocks(root, pin, demand, **kwargs):
        rows, clocks, empty = real_inputs(root, pin, demand, **kwargs)
        if frozenset(demand) == frozenset({CAT_C1, CAT_C2}):
            assert kwargs["scope_only"] and not rows
            clocks.pop(CAT_C1)
        return rows, clocks, empty

    monkeypatch.setattr(lake_snapshot, "_snapshot_inputs", incomplete_clocks)
    with pytest.raises(AdmissionError, match="catalog clocks"):
        admit_capabilities(
            _request(
                tmp_path,
                "remaining-cat",
                {cap: {CAT_C2}},
                {cap: [pid]},
                providers,
                ref,
                context=AdmissionContext(cutoff=CAT_CLOCK2 + timedelta(hours=1)),
            )
        )


def _minute_bundle(
    tmp_path,
    monkeypatch,
    bars_per_cell=2,
    *,
    combine=False,
    groups=None,
    interval=5,
    cap="spot-bar-minute",
):
    from test_export import calendar_provider, make_row_provider, providers_map
    from test_lake_admission import request_for
    from test_lake_snapshot import FETCH

    from joseph_dal.export import export_window
    from joseph_dal.lake_snapshot import Cutover, LakeExport, publish_snapshot

    symbols = ["AAA", "BBB"]
    groups = groups or ((D1,), (D2,), (D3,))
    days = tuple(day for group in groups for day in group)
    scope = [CoverageCell(cap, day, symbol, interval) for day in days for symbol in symbols]
    root = tmp_path / "minute"

    def fetch(cells):
        rows = []
        for index in range(bars_per_cell):
            for cell in sorted(cells, key=lambda c: (c.day, c.symbol)):
                stamp = datetime.combine(cell.day, datetime.min.time(), UTC) + timedelta(
                    hours=9, minutes=30 + interval * (index + 1)
                )
                rows.append(
                    {
                        "day": cell.day.isoformat(),
                        "symbol": cell.symbol,
                        "interval": interval,
                        "close": 10.0 + index,
                        "known_at": stamp.isoformat(),
                        "timestamp": stamp.isoformat(),
                        "bar_timestamp": stamp.isoformat(),
                    }
                )
                if cap == "future-bar-minute":
                    rows[-1].update(
                        instrument=cell.symbol,
                        open=10.0,
                        high=11.0 + index,
                        low=9.0,
                        volume=100.0,
                        field_known_at={
                            name: stamp.isoformat()
                            for name in ("open", "high", "low", "close", "volume")
                        },
                    )
        return rows

    bars = make_row_provider("early", cap, fetch=fetch)
    batches = []
    for group in groups:
        doc = export_window(
            "early",
            cap,
            start=group[0],
            end=group[-1],
            symbols=symbols,
            interval=interval,
            providers=providers_map(calendar_provider(), bars),
            sources={"trading-calendar": ["fixture-cal"]},
            lake_dir=root / str(group[0]),
        )
        stamps = {
            rev["record"]["revision_id"]: FETCH
            for chunk in doc["chunks"]
            for rev in chunk["revisions"]
        }
        batches.append(LakeExport(doc, stamps, "UTC", "fraction", "v1", "identity", "09:30"))
    if combine:
        from joseph_dal.preflight import _cells

        # Exercise revision pruning even when one export chunk covers all days.
        revisions = []
        for batch in batches:
            revisions.extend(batch.manifest["chunks"][0]["revisions"])
        window = {"start": D1.isoformat(), "end": D3.isoformat()}
        chunk = dict(doc["chunks"][0], revisions=revisions, demand=_cells(scope), window=window)
        merged = dict(doc, effective_location=str(root), chunks=[chunk], expected_chunks=[window])
        stamps = {rev["record"]["revision_id"]: FETCH for rev in revisions}
        batches = [LakeExport(merged, stamps, "UTC", "fraction", "v1", "identity", "09:30")]
    pin = publish_snapshot(
        root,
        batches,
        scope,
        cutover=Cutover("test", cap, interval, days[-1], "early", "late"),
        parent=None,
    )
    req = request_for(tmp_path, monkeypatch, root, pin, scope[0])
    ref = _bundle(tmp_path, {cap: _snap_role(root, pin, scope)})

    def request(tag, day, cutoff=None):
        return _request(
            tmp_path,
            tag,
            {cap: {c for c in scope if c.day == day}},
            req.sources,
            req.providers,
            ref,
            read_policy="strict_local",
            context=AdmissionContext(
                instrument_kind="index", authority_binding="futures", cutoff=cutoff
            ),
        )

    return root, pin, scope, request


@pytest.mark.parametrize("combine", [False, True])
def test_minute_projection_reuses_verified_rows_and_checks_other_batches(
    tmp_path, monkeypatch, combine
):
    from joseph_dal import lake_snapshot

    root, pin, scope, request = _minute_bundle(tmp_path, monkeypatch, combine=combine)
    cap = scope[0].capability_id
    lake_snapshot._clear_snapshot_pure_cache()
    monkeypatch.setattr(lake_snapshot, "_PURE_CACHE_MAX_ROWS", 4)
    original = lake_snapshot._rows
    decoded = []

    def counted(*args, **kwargs):
        for item in original(*args, **kwargs):
            decoded.append(item[0].day)
            yield item

    monkeypatch.setattr(lake_snapshot, "_rows", counted)

    def events(tag, day):
        return list(admit_capabilities(request(tag, day)).events(cap))

    cold = events("cold", D1)
    assert [row["symbol"] for row in cold] == ["AAA", "BBB"] * 2
    assert len(decoded) == 12
    cold[0]["close"] = -1
    assert events("warm", D1)[0]["close"] == 10.0
    with pytest.raises(AdmissionError, match="cutoff"):
        admit_capabilities(request("early", D1, STAMP))
    assert len(decoded) == 12
    decoded.clear()
    second = events("second", D2)
    assert all(row["day"] == D2 for row in second)
    assert decoded == [D2] * 4
    assert events("again", D2) == second
    assert decoded == [D2] * 4
    assert len(lake_snapshot.read_snapshot(root, pin, scope[2:3])) == 2
    assert decoded == [D2] * 4
    doc = json.loads((root / f"{pin}.json").read_bytes())
    other = doc["batches"][-1]["manifest"]["chunks"][0]["revisions"][-1]
    next((root / other["root"]).rglob("*.parquet")).write_bytes(b"corrupt")
    with pytest.raises(ValueError, match="changed"):
        events("tampered", D2)
    with pytest.raises(ValueError, match="changed"):
        lake_snapshot.recheck_identity(root, pin)


def test_projection_budget_and_independent_verification(tmp_path, monkeypatch):
    from joseph_dal import lake_snapshot
    from joseph_dal.lake_admission import LakeRows

    root, pin, scope, request = _minute_bundle(tmp_path, monkeypatch)
    lake_snapshot._clear_snapshot_pure_cache()
    monkeypatch.setattr(lake_snapshot, "_PURE_CACHE_MAX_ROWS", 8)
    monkeypatch.setattr(lake_snapshot, "_MAX_PROJECTION_ROWS", 3)
    lake_snapshot._snapshot_inputs(root, pin, scope, scope_only=True)
    assert len(lake_snapshot.read_snapshot(root, pin, scope[:2])) == 4
    (entry,) = lake_snapshot._PURE_CACHE.values()
    assert entry.rows is None and not entry.row_scope
    monkeypatch.setattr(lake_snapshot, "_MAX_PROJECTION_ROWS", 4)
    assert len(lake_snapshot.read_snapshot(root, pin, scope[:2])) == 4
    fetch = LakeRows.__call__

    def forged(self, cells):
        result = fetch(self, cells)
        result.rows[0]["close"] = 999.0
        return result

    monkeypatch.setattr(LakeRows, "__call__", forged)
    with pytest.raises(AdmissionError, match="decoded revisions disagree"):
        admit_capabilities(request("forged", D1))
    assert lake_snapshot.read_snapshot(root, pin, scope[:2])[0]["close"] == 10.0


def test_prepared_snapshot_plan_rechecks_bindings_and_manifest(tmp_path, monkeypatch):
    from dataclasses import replace

    from joseph_dal import manifest_replay

    root, pin, first, second, bars, pid = _two_cell_lake(tmp_path)
    providers, sources, ref, _, calendar = _calendar_bundle(
        tmp_path, root, pin, {first, second}, bars, pid, D1, STAMP
    )
    cap = calendar.capability_id
    parses = []
    original = manifest_replay._parse_scope

    def count(raw, role):
        parses.append(role)
        return original(raw, role)

    monkeypatch.setattr(manifest_replay, "_parse_scope", count)
    req = _request(tmp_path, "cold", {cap: {calendar}}, sources, providers, ref)
    cold = list(admit_capabilities(req).events(cap))
    warm = replace(req, work_dir=tmp_path / "warm")
    assert list(admit_capabilities(warm).events(cap)) == cold
    assert sorted(parses) == ["future-bar", cap]
    with pytest.raises(AdmissionError, match="no configured source"):
        admit_capabilities(replace(warm, sources={cap: sources[cap]}))
    with pytest.raises(AdmissionError, match="outside fixed scope"):
        admit_capabilities(replace(warm, demands={cap: {CoverageCell(cap, D3, None)}}))
    with pytest.raises(AdmissionError, match="identity mismatch"):
        admit_capabilities(
            replace(warm, provider_settings={pid: {"root": str(root), "pin": "0" * 64}})
        )
    ref.path.write_bytes(ref.path.read_bytes() + b" ")
    with pytest.raises(AdmissionError, match="sha256 mismatch"):
        admit_capabilities(warm)
    assert len(parses) == 2


def test_prepared_plan_isolates_equal_relative_manifests(tmp_path, monkeypatch):
    from dataclasses import replace

    from joseph_dal import write_bundle_manifest

    root, pin, cells, request = _minute_bundle(tmp_path, monkeypatch)
    cap = cells[0].capability_id
    roles = {cap: _snap_role(root.name, pin, cells)}
    ref = write_bundle_manifest(tmp_path / "relative.json", roles)
    req = replace(request("first", D1), manifest=ref)
    assert len(list(admit_capabilities(req).events(cap))) == 4
    other = tmp_path / "other"
    other.mkdir()
    alternate = write_bundle_manifest(other / "relative.json", roles)
    assert alternate.sha256 == ref.sha256
    with pytest.raises(AdmissionError, match="snapshot pin invalid"):
        admit_capabilities(replace(request("other", D1), manifest=alternate))
