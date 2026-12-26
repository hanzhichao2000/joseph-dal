from datetime import UTC, date, datetime
from types import SimpleNamespace

import pytest
from test_lake_admission import request_for
from test_v2_export import DAY, bar_row, snapshot

from joseph_dal import (
    AdmissionContext,
    AdmissionError,
    AdmissionRequest,
    CoverageCell,
    admit_capabilities,
)
from joseph_dal.batch import select_preflight
from joseph_dal.coverage import Coverage
from joseph_dal.lake_admission import LakeChecks
from joseph_dal.row_provider import RowFetchResult, RowProviderSpec
from joseph_dal.row_registration import register_row_provider
from joseph_dal.row_store import coverage_from_manifest
from joseph_dal.schemas import default_registry

CAT = "future-contract-catalog"
C_DAY = date(2024, 2, 1)
C1 = CoverageCell(CAT, C_DAY, "CFFEX.IF")
C2 = CoverageCell(CAT, C_DAY, "CFFEX.IC")
STAMP = datetime(2024, 2, 1, 8, 0, tzinfo=UTC)


def _chain_text(exc: BaseException) -> str:
    parts = []
    seen = set()
    cur: BaseException | None = exc
    while cur is not None and id(cur) not in seen:
        seen.add(id(cur))
        parts.append(f"{type(cur).__name__}: {cur}")
        cur = cur.__cause__ if cur.__cause__ is not None else cur.__context__
    return "\n".join(parts)


def _cat_row(product: str) -> dict:
    schema = default_registry().for_capability(CAT)
    return {
        "day": C_DAY,
        "product": product,
        "symbol": f"{product}2402",
        "listing_date": date(2023, 1, 1),
        "maturity_date": date(2025, 1, 1),
        "multiplier": 300.0,
        "tick_size": 0.2,
        "timestamp": STAMP,
        "known_at": STAMP,
        "field_known_at": {f: STAMP for f in schema.pit_fields},
    }


def _direct_cat_admit(tmp_path, mode: str, tag: str):
    schema = default_registry().for_capability(CAT)

    def fetch(cells):
        if mode == "empty_dict":
            empty = frozenset(cells)
            return RowFetchResult([], covered_empty=empty, completeness={})
        if mode == "partial_missing":
            rows = [_cat_row("CFFEX.IC") for c in cells if c == C2]
            empty = frozenset(c for c in cells if c == C1)
            return RowFetchResult(rows, covered_empty=empty, completeness={C2: STAMP})
        if mode == "naive_clock":
            empty = frozenset(cells)
            return RowFetchResult(
                [], covered_empty=empty, completeness={c: STAMP.replace(tzinfo=None) for c in cells}
            )
        rows = [_cat_row("CFFEX.IC") for c in cells if c == C2]
        empty = frozenset(c for c in cells if c == C1)
        comp = {c: STAMP for c in cells}
        return RowFetchResult(rows, covered_empty=empty, completeness=comp)

    spec = RowProviderSpec(
        provider_id=f"cat-{tag}",
        capability_id=CAT,
        fields=schema.fields,
        pit_fields=(),
        cell_key=lambda r: CoverageCell(CAT, r["day"], r["product"]),
        fetch=fetch,
        transports=("file",),
    )
    reg = register_row_provider(spec, registry=default_registry())
    demand = {C1} if mode in ("empty_dict", "naive_clock", "valid_empty") else {C1, C2}
    return admit_capabilities(
        AdmissionRequest(
            demands={CAT: demand},
            sources={CAT: [reg.provider_id]},
            providers={reg.provider_id: reg},
            work_dir=tmp_path / f"w-{tag}",
            cache_dir=tmp_path / f"c-{tag}",
            context=AdmissionContext(
                instrument_kind="futures", cutoff=datetime(2024, 2, 1, 12, tzinfo=UTC)
            ),
        )
    )


@pytest.mark.parametrize("mode", ["empty_dict", "partial_missing", "naive_clock"])
def test_direct_catalog_empty_without_trusted_clock_rejected(tmp_path, mode):
    with pytest.raises(AdmissionError) as info:
        _direct_cat_admit(tmp_path, mode, f"bad-{mode}")
    assert "completeness" in _chain_text(info.value)


@pytest.mark.parametrize("mode", ["valid_empty", "valid_mixed"])
def test_direct_catalog_empty_with_valid_completeness_admitted(tmp_path, mode):
    res = _direct_cat_admit(tmp_path, mode, f"ok-{mode}")
    expected = {C1} if mode == "valid_empty" else {C1, C2}
    assert res.capability(CAT).scope == expected


def test_stored_catalog_coverage_marks_unproven_empty_incomplete():
    from joseph_dal.partitioned import PartitionManifest

    schema = default_registry().for_capability(CAT)
    spec = RowProviderSpec(
        provider_id="p",
        capability_id=CAT,
        fields=schema.fields,
        pit_fields=(),
        cell_key=lambda r: C1,
        fetch=lambda c: [],
    )

    def fake_rev(completeness_payload):
        files = [SimpleNamespace(path="catalog-completeness.json")]
        return SimpleNamespace(
            record=SimpleNamespace(revision_id="rev1", content_digest="cd", files=files),
            read_bytes=lambda name: completeness_payload,
        )

    manifest = PartitionManifest(
        coverage=Coverage("src", "2", frozenset({C1, C2}), True),
        partitions=(),
        empty_cells=frozenset({C1, C2}),
    )
    for payload in (b"[]", b'[["2024-02-01", "CFFEX.IC", "2024-02-01T08:00:00+00:00"]]'):
        cov = coverage_from_manifest(
            manifest, spec=spec, schema_version="2", revision=fake_rev(payload)
        )
        assert cov.complete is False
        assert cov.catalog_completeness == ()

    manifest = PartitionManifest(
        coverage=Coverage("src", "2", frozenset({C1}), True),
        partitions=(),
        empty_cells=frozenset({C1}),
    )
    good = coverage_from_manifest(
        manifest,
        spec=spec,
        schema_version="2",
        revision=fake_rev(b'[["2024-02-01", "CFFEX.IF", "2024-02-01T08:00:00+00:00"]]'),
    )
    assert good.complete is True
    assert any(item.cell == C1 for item in good.catalog_completeness)


def test_preflight_covered_empty_error_keeps_reason(tmp_path, monkeypatch):
    schema = default_registry().for_capability("future-bar")
    row = bar_row()

    def cell_key(r):
        d = r["day"]
        return CoverageCell(
            "future-bar", date.fromisoformat(d) if isinstance(d, str) else d, r["symbol"]
        )

    spec = RowProviderSpec(
        provider_id="barsrc",
        capability_id="future-bar",
        fields=schema.fields,
        pit_fields=tuple(f for f in schema.pit_fields if f in schema.fields),
        cell_key=cell_key,
        fetch=lambda cells: [row],
        transports=("file",),
    )
    reg = register_row_provider(spec, registry=default_registry())
    cell = CoverageCell("future-bar", DAY, row["symbol"])
    _, pre = select_preflight(
        [cell],
        ["barsrc"],
        {"barsrc": reg},
        work_dir=tmp_path / "seedw",
        cache_dir=tmp_path / "seedc",
        persist_manifest=True,
    )
    roots = [rev["root"] for rev in pre.manifest["revisions"]]
    assert roots

    def boom(*args):
        raise RuntimeError("marker-cause-12345")

    monkeypatch.setattr(reg.provider, "covered_empty", staticmethod(boom))
    with pytest.raises(AdmissionError) as info:
        admit_capabilities(
            AdmissionRequest(
                demands={"future-bar": {cell}},
                sources={"future-bar": ["barsrc"]},
                providers={"barsrc": reg},
                work_dir=tmp_path / "fail-w",
                revisions={"future-bar": roots},
                context=AdmissionContext(
                    instrument_kind="futures", cutoff=datetime(2025, 1, 2, tzinfo=UTC)
                ),
            )
        )
    text = _chain_text(info.value)
    assert "marker-cause-12345" in text and "covered_empty" in text


def test_lake_checks_finish_only_checks_snapshot_derived_keys(tmp_path, monkeypatch):
    root = tmp_path / "lake"
    cap = "future-bar"
    pin, cell = snapshot(root, cap)
    req = request_for(tmp_path, monkeypatch, root, pin, cell)
    full = admit_capabilities(req)
    pre = full.capability(cap).window.candidates[0].result

    lc = LakeChecks(req, req.sources)
    assert not hasattr(lc, "comparisons")
    lc.verify(cap, pre, frozenset({cell}), None)
    lc.finish({"receipt-other-cap": {CoverageCell("execution-terms", cell.day, None)}})

    unseen = LakeChecks(req, req.sources)
    with pytest.raises(AdmissionError, match="scope|derived"):
        unseen.finish({"receipt-other-cap": {CoverageCell("execution-terms", cell.day, None)}})


def test_covered_empty_only_legacy_non_partition_without_declaration_returns_empty():
    import threading
    from types import SimpleNamespace

    from joseph_dal.exceptions import RevisionVerificationError

    def fake_rev(paths):
        return SimpleNamespace(
            record=SimpleNamespace(files=[SimpleNamespace(path=p) for p in paths]),
            _partition_manifest_lock=threading.RLock(),
            _partition_manifest=None,
            verify_file=lambda path: None,
        )

    reg = _std_reg()
    for paths in (["data"], ["data", "rows.json"]):
        assert reg.provider.covered_empty(fake_rev(paths)) == frozenset()

    # Declared partitions.json but missing/corrupt bytes must raise.
    bad_rev = fake_rev(["partitions.json", "row-format.json"])
    bad_rev.read_bytes = lambda name: (_ for _ in ()).throw(ValueError("missing file"))
    with pytest.raises(RevisionVerificationError):
        reg.provider.covered_empty(bad_rev)

    # Partition row-format declared but partitions.json missing from declaration must raise.
    bad_layout = fake_rev(["row-format.json"])
    bad_layout.read_bytes = lambda name: (_ for _ in ()).throw(ValueError("missing partitions"))
    with pytest.raises(RevisionVerificationError):
        reg.provider.covered_empty(bad_layout)


def _std_reg():
    from joseph_dal.row_registration import register_row_provider

    schema = default_registry().for_capability("future-bar")
    spec = RowProviderSpec(
        provider_id="empty-check",
        capability_id="future-bar",
        fields=schema.fields,
        pit_fields=schema.pit_fields,
        cell_key=lambda r: C1,
        fetch=lambda c: [],
    )
    return register_row_provider(spec, registry=default_registry())


def test_non_partition_nonempty_self_reported_adapter_rejected(tmp_path, monkeypatch):
    from types import SimpleNamespace

    from joseph_dal.batch import _BatchSource
    from joseph_dal.coverage import Coverage
    from joseph_dal.exceptions import DalHostError

    reg = _std_reg()
    declaration = reg.capabilities["future-bar"]
    src = _BatchSource(reg, declaration, "strict_local", tmp_path / "w", tmp_path / "t")
    cell = CoverageCell("future-bar", date(2024, 1, 2), "CFFEX.IF2401")

    def fake_rev():
        return SimpleNamespace(
            record=SimpleNamespace(files=[SimpleNamespace(path="data")], schema_version="1"),
            _coverage_memo={},
        )

    rev = fake_rev()
    fake_offline = SimpleNamespace(
        covered_empty=lambda r: frozenset({cell}),
        coverage=lambda r: Coverage(src.source, r.record.schema_version, frozenset({cell}), True),
    )
    src.offline = fake_offline
    with pytest.raises(DalHostError, match="invalid empty coverage proof"):
        src.covered_empty(rev)

    assert reg.trusted_local is False
    # Self-reported legacy_adapter attribute without host trusted_local must still reject.
    monkeypatch.setattr(type(src), "legacy_adapter", property(lambda self: {"id": "self"}))
    with pytest.raises(DalHostError, match="invalid empty coverage proof"):
        src.covered_empty(fake_rev())
