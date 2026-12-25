from dataclasses import replace
from datetime import timedelta

import pytest
from test_daily_selection import CELL, CUTOFF, PREV, PRODUCT, A, B, bar, catalog_row

from joseph_dal import AdmissionContext, AdmissionRequest, CoverageCell, admit_capabilities
from joseph_dal.preflight import GapError
from joseph_dal.row_provider import RowFetchResult, RowProviderSpec
from joseph_dal.row_registration import register_row_provider
from joseph_dal.schemas import default_registry

CAP = "future-bar"
CAT = "future-contract-catalog"


def make_request(tmp_path, calls, *, partial=False, late=False):
    registry = default_registry(futures_v2=True)

    def catalog(cells):
        assert cells == {CELL}
        rows = []
        for cell in (A, B):
            row = catalog_row(cell)
            rows.append(
                row
                | {
                    "day": PREV.isoformat(),
                    "timestamp": CUTOFF,
                    "known_at": CUTOFF,
                    "field_known_at": dict.fromkeys(row, CUTOFF),
                }
            )
        return RowFetchResult(rows, completeness={CELL: CUTOFF})

    def bars(cells):
        calls.append(cells)
        rows = []
        for cell in cells:
            if partial and len(calls) == 1 and cell == B:
                continue
            row = bar(cell)
            row.pop("missing")
            row.update(
                {k: None for k in registry.for_capability(CAP).conditional_fields if k not in row}
            )
            clocks = dict.fromkeys(row, CUTOFF)
            stamp = CUTOFF
            if late and cell == B:
                stamp = CUTOFF + timedelta(minutes=1)
                clocks["volume"] = stamp
            rows.append(
                row
                | {
                    "day": PREV.isoformat(),
                    "timestamp": stamp,
                    "known_at": stamp,
                    "field_known_at": clocks,
                }
            )
        return rows

    def register(cap, key, fetch):
        schema = registry.for_capability(cap)
        return register_row_provider(
            RowProviderSpec(
                provider_id="example-" + cap,
                capability_id=cap,
                fields=schema.fields,
                pit_fields=schema.pit_fields,
                cell_key=key,
                fetch=fetch,
            ),
            registry=registry,
            transports=("file",),
        )

    cat = register(CAT, lambda row: CELL, catalog)
    data = register(CAP, lambda row: CoverageCell(CAP, PREV, row["symbol"]), bars)
    return AdmissionRequest(
        demands={CAP: {A, PRODUCT}},
        sources={CAP: [data.provider_id], CAT: [cat.provider_id]},
        providers={reg.provider_id: reg for reg in (cat, data)},
        work_dir=tmp_path / "work",
        cache_dir=tmp_path / "cache",
        context=AdmissionContext(session_days=frozenset({PREV}), cutoff=CUTOFF),
        allow_partial=False,
        futures_v2=True,
    )


@pytest.mark.parametrize("partial", [True, False])
def test_daily_admission(tmp_path, partial):
    calls = []
    req = make_request(tmp_path, calls, partial=partial)
    if partial:
        with pytest.raises(GapError) as error:
            admit_capabilities(req)
        assert PRODUCT in error.value.gaps
        first = admit_capabilities(
            replace(req, work_dir=tmp_path / "partial", allow_partial=True)
        ).capability(CAP)
    else:
        first = admit_capabilities(req).capability(CAP)
    assert calls == [{A, B}]
    if partial:
        assert first.scope == {A}
        assert first.gaps == {PRODUCT}
        assert "IF2402" in str(first.provenance["daily_gaps"])
    else:
        assert first.scope == {A, PRODUCT}
    second = admit_capabilities(replace(req, work_dir=tmp_path / "warm")).capability(CAP)
    assert second.scope == {A, PRODUCT}
    assert calls == ([{A, B}, {B}] if partial else [{A, B}])
    assert second.provenance["catalog_binding"]["catalog"]["revisions"]
    assert len(list(second.events({A}))) == 1
    rows = list(second.events({PRODUCT}))
    assert {r["symbol"] for r in rows} == {A.symbol, B.symbol}
    assert all(r["subject"] == PRODUCT.symbol for r in rows)
    assert len(list(second.events())) == 2
    assert sum(len(rev.scope) for rev in second.candidates[0].result.revisions) == 2


def test_late_sibling(tmp_path):
    calls = []
    req = make_request(tmp_path, calls, late=True)
    with pytest.raises(GapError) as error:
        admit_capabilities(req)
    assert PRODUCT in error.value.gaps
    first = admit_capabilities(
        replace(req, work_dir=tmp_path / "partial", allow_partial=True)
    ).capability(CAP)
    assert first.scope == {A}
    assert first.gaps == {PRODUCT}


def test_daily_replay(tmp_path):
    calls = []
    req = replace(make_request(tmp_path, calls), demands={CAT: {CELL}, CAP: {PRODUCT, A}})
    warm = admit_capabilities(req)
    manifests = {cap: window.candidates[0].result.manifest for cap, window in warm.windows.items()}
    replay = replace(
        req,
        cache_dir=None,
        work_dir=tmp_path / "replay",
        read_policy="strict_local",
        replay_manifests=manifests,
    )
    admission = admit_capabilities(replay).capability(CAP)
    assert admission.scope == {PRODUCT, A}
    assert len(list(admission.events())) == 2
    assert calls == [{A, B}]
    from test_daily_selection import DAY

    from joseph_dal.futures_universe import FuturesUniverseFilter

    inputs = {
        "catalog": warm.capability(CAT).result,
        "daily_bars": admission.candidates[0].daily_views.groups[PRODUCT],
        "cutoff": CUTOFF,
    }
    assert (
        FuturesUniverseFilter(futures_v2=True)
        .resolve(DAY, PREV, inputs, "CFFEX.IF$1", "i", {})
        .contract
        == B.symbol
    )


def test_catalog_binding_drift(tmp_path):
    from copy import deepcopy

    from joseph_dal import AdmissionError

    calls = []
    req = replace(make_request(tmp_path, calls), demands={CAT: {CELL}, CAP: {PRODUCT, A}})
    first = admit_capabilities(req)
    manifests = {
        cap: deepcopy(window.candidates[0].result.manifest) for cap, window in first.windows.items()
    }
    manifests[CAP]["catalog_binding"]["catalog"]["revisions"][0]["revision_id"] = "other"
    replay = replace(
        req,
        cache_dir=None,
        work_dir=tmp_path / "replay",
        read_policy="strict_local",
        replay_manifests=manifests,
    )
    with pytest.raises(AdmissionError, match="catalog binding"):
        admit_capabilities(replay)
    assert calls == [{A, B}]
