from datetime import UTC, date, datetime, timedelta

import pytest

from joseph_dal import CoverageCell, row_registration
from joseph_dal.batch import select_preflight
from joseph_dal.row_provider import RowFetchResult, RowProviderError, RowProviderSpec
from joseph_dal.row_registration import register_row_provider
from joseph_dal.schemas import CONTRACT_CATALOG, default_registry
from joseph_dal.universe_filter import admitted_catalog

DAY = date(2024, 1, 3)
STAMP = datetime(2024, 1, 3, 7, tzinfo=UTC)
CUTOFF = datetime(2024, 1, 3, 8, tzinfo=UTC)
CELL = CoverageCell("future-contract-catalog", DAY, "CFFEX.IF")
OTHER = CoverageCell("future-contract-catalog", DAY, "SHFE.au")


def _rows(cell):
    return [
        {
            "day": cell.day.isoformat(),
            "product": cell.symbol,
            "symbol": f"{cell.symbol}2406",
            "listing_date": date(2023, 12, 1),
            "maturity_date": date(2024, 6, 21),
            "timestamp": STAMP,
            "known_at": STAMP,
        }
    ]


def _provider(evidence):
    def fetch(cells):
        rows = [row for cell in sorted(cells, key=lambda c: c.symbol) for row in _rows(cell)]
        stamps = {cell: evidence(cell) for cell in cells if evidence(cell) is not None}
        return RowFetchResult(rows=rows, completeness=stamps)

    spec = RowProviderSpec(
        provider_id="cat",
        capability_id="future-contract-catalog",
        fields=CONTRACT_CATALOG.fields,
        pit_fields=(),
        cell_key=lambda row: CoverageCell(
            "future-contract-catalog", date.fromisoformat(row["day"]), row["product"]
        ),
        fetch=fetch,
    )
    return register_row_provider(spec, registry=default_registry())


def _preflight(tmp_path, provider, cells):
    return select_preflight(
        cells,
        ["cat"],
        {"cat": provider},
        work_dir=tmp_path / "pre",
        cache_dir=tmp_path / "cache",
    )[1]


def test_row_catalog_with_evidence_is_admitted(tmp_path):
    result = _preflight(tmp_path, _provider(lambda cell: STAMP), {CELL, OTHER})
    scoped = result.revisions[0]
    coverage = scoped.provider.coverage(scoped.revision)
    assert coverage.complete is True
    assert {item.cell for item in coverage.catalog_completeness} == {CELL, OTHER}
    assert all(
        item.revision_id == scoped.revision.record.revision_id
        and item.content_digest == scoped.revision.record.content_digest
        for item in coverage.catalog_completeness
    )
    rows, _ = admitted_catalog(result, CELL, CUTOFF)
    assert [row["symbol"] for row in rows] == ["CFFEX.IF2406"]


def test_evidence_after_cutoff_is_rejected(tmp_path):
    result = _preflight(tmp_path, _provider(lambda cell: CUTOFF + timedelta(seconds=1)), {CELL})
    with pytest.raises(ValueError, match="invalid catalog completeness evidence"):
        admitted_catalog(result, CELL, CUTOFF)


def test_partial_evidence_stays_incomplete(tmp_path):
    result = _preflight(
        tmp_path, _provider(lambda cell: STAMP if cell == CELL else None), {CELL, OTHER}
    )
    scoped = result.revisions[0]
    coverage = scoped.provider.coverage(scoped.revision)
    assert coverage.complete is False and coverage.catalog_completeness == ()
    with pytest.raises(ValueError, match="incomplete admitted catalog"):
        admitted_catalog(result, CELL, CUTOFF)


def test_no_evidence_is_unchanged(tmp_path):
    result = _preflight(tmp_path, _provider(lambda cell: None), {CELL})
    scoped = result.revisions[0]
    assert not any(f.path == "catalog-completeness.json" for f in scoped.revision.record.files)
    coverage = scoped.provider.coverage(scoped.revision)
    assert coverage.complete is False and coverage.catalog_completeness == ()


@pytest.mark.parametrize(
    "bad", [{OTHER: STAMP}, {CELL: datetime(2024, 1, 3, 7)}], ids=["unrequested", "naive"]
)
def test_invalid_evidence_fails_closed(bad):
    spec = RowProviderSpec(
        provider_id="cat",
        capability_id="future-contract-catalog",
        fields=CONTRACT_CATALOG.fields,
        pit_fields=(),
        cell_key=lambda row: CELL,
        fetch=lambda cells: RowFetchResult(rows=_rows(CELL), completeness=bad),
    )
    with pytest.raises(RowProviderError, match="completeness"):
        row_registration._fetch(spec, frozenset({CELL}))


def test_other_capability_rejects_evidence():
    cell = CoverageCell("future-bar", DAY, "CFFEX.IF")
    spec = RowProviderSpec(
        provider_id="bars",
        capability_id="future-bar",
        fields=(),
        pit_fields=(),
        cell_key=lambda row: cell,
        fetch=lambda cells: RowFetchResult(rows=[], completeness={cell: STAMP}),
    )
    with pytest.raises(RowProviderError, match="completeness"):
        row_registration._fetch(spec, frozenset({cell}))
