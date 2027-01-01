import hashlib
import json
import tempfile
from datetime import UTC, date, datetime, timedelta
from pathlib import Path

import pytest
from joseph_api import RevisionFile, RevisionRecord

from joseph_dal import CoverageCell
from joseph_dal.coverage import CatalogCompleteness, Coverage
from joseph_dal.daily_selection import DailyBars
from joseph_dal.futures_universe import FuturesUniverseFilter, admitted_observations
from joseph_dal.preflight import PreflightResult, _cells
from joseph_dal.row_provider import RowProviderSpec
from joseph_dal.row_registration import register_row_provider
from joseph_dal.schemas import CONTRACT_CATALOG_V2, CONTRACT_DAY_V2, CONTRACT_OBSERVATION
from joseph_dal.streaming import ScopedRevision
from joseph_dal.universe_filter import DataDemand, DataError, Resolved
from joseph_dal.verify import admit_revision

DAY = date(2024, 1, 3)
PREV = date(2024, 1, 2)
STAMP = datetime(2024, 1, 2, 7, tzinfo=UTC)
CUTOFF = datetime(2024, 1, 3, 8, tzinfo=UTC)
CAT_CELL = CoverageCell("future-contract-catalog", PREV, "CFFEX.IF")
BAR_CELL = CoverageCell("future-bar", PREV, "CFFEX.IF2406")
PRODUCT_CELL = CoverageCell("future-bar", PREV, "CFFEX.IF")


def _inmem_result(cap, schema_version, events):
    root = Path(tempfile.mkdtemp(prefix="inmem-row-")) / "rev"
    root.mkdir()
    data = repr(events).encode()
    (root / "data").write_bytes(data)
    files = (RevisionFile(path="data", size=len(data), digest=hashlib.sha256(data).hexdigest()),)
    source = "src-" + cap
    record = RevisionRecord(
        capability_id=cap,
        schema_version=schema_version,
        source=source,
        revision_id="rev1",
        content_digest=RevisionRecord.compute_content_digest(cap, schema_version, source, files),
        files=files,
    )
    rev = admit_revision(root, record.to_json(), record)
    scope = frozenset(cell for cell, _ in events)

    class Provider:
        def coverage(self, revision):
            return Coverage(
                source,
                schema_version,
                scope,
                True,
                complete=True,
                catalog_completeness=(
                    (CatalogCompleteness(CAT_CELL, "rev1", record.content_digest, STAMP),)
                    if cap == "future-contract-catalog"
                    else ()
                ),
            )

        def iter_events(self, revision, capability):
            for cell, row in events:
                yield cell, STAMP, dict(row, known_at=row.get("known_at", STAMP))

    manifest = {
        "status": "success",
        "capability_id": cap,
        "source": source,
        "schema_version": schema_version,
        "demand": _cells(scope),
        "gaps": [],
        "revisions": [{"record": json.loads(record.to_json()), "scope": _cells(scope)}],
    }
    return PreflightResult((ScopedRevision(rev, scope, Provider()),), [], manifest)


def _catalog():
    row = {
        "day": PREV,
        "product": "CFFEX.IF",
        "symbol": "CFFEX.IF2406",
        "listing_date": date(2023, 12, 1),
        "maturity_date": date(2024, 6, 21),
        "multiplier": 300.0,
        "tick_size": 0.2,
        "field_known_at": dict.fromkeys(("symbol", *CONTRACT_CATALOG_V2.pit_fields), STAMP),
    }
    return _inmem_result("future-contract-catalog", "2", [(CAT_CELL, row)])


def _daily_bars(*, field_clocks=None):
    catalog = _catalog()
    bars = DailyBars(catalog, CAT_CELL, CUTOFF, "src-future-bar")

    def admit(cells):
        events = []
        for cell in sorted(cells, key=lambda c: (c.symbol or "", str(c.day))):
            sym = "CFFEX.IF2406"
            row = {
                "day": PREV,
                "symbol": sym,
                "product": "CFFEX.IF",
                "open": 3.0,
                "high": 4.0,
                "low": 2.0,
                "close": 3.0,
                "volume": 4.0,
                "open_interest": 10.0,
                "settle": 3.0,
                "amount": 30.0,
                "amount_basis": "vendor_reported",
                "field_known_at": (
                    dict(field_clocks)
                    if field_clocks is not None
                    else dict.fromkeys(CONTRACT_DAY_V2.pit_fields, STAMP)
                ),
            }
            events.append((cell, row))
        return _inmem_result("future-bar", "2", events)

    bars.prepare(DataDemand(frozenset({BAR_CELL})), admit)
    return bars


def _resolve(**kwargs):
    return FuturesUniverseFilter().resolve(
        DAY,
        PREV,
        {
            "catalog": _catalog(),
            "daily_bars": _daily_bars(**kwargs),
            "cutoff": CUTOFF,
        },
        "CFFEX.IF%1",
        "i",
        {},
    )


def test_row_provider_observation_resolves_selector():
    result = _resolve()
    assert isinstance(result, Resolved)
    assert result.contract == "CFFEX.IF2406"


def test_missing_field_clock_fails_closed():
    clocks = dict.fromkeys(CONTRACT_DAY_V2.pit_fields, STAMP)
    clocks.pop("open_interest")
    result = _resolve(field_clocks=clocks)
    assert isinstance(result, DataError)


def test_field_clock_after_cutoff_is_rejected():
    result = _resolve(
        field_clocks=dict.fromkeys(CONTRACT_DAY_V2.pit_fields, CUTOFF + timedelta(seconds=1))
    )
    assert isinstance(result, DataError)


def test_row_day_must_match_cell(tmp_path, monkeypatch):
    from conftest import v1_test_registry

    from joseph_dal.batch import select_preflight
    from joseph_dal.row_provider import RowFetchResult

    original = __import__("joseph_dal.streaming", fromlist=["_decode_scoped"])._decode_scoped
    from joseph_dal import streaming

    def mislabeled(provider, revision, capability, cells):
        for cell, timestamp, event in original(provider, revision, capability, cells):
            yield cell, timestamp, dict(event, day=DAY)

    obs_cell = CoverageCell("contract-observation", PREV, "CFFEX.IF2406")
    obs_spec = RowProviderSpec(
        provider_id="obs",
        capability_id="contract-observation",
        fields=CONTRACT_OBSERVATION.fields,
        pit_fields=CONTRACT_OBSERVATION.pit_fields,
        cell_key=lambda r: obs_cell,
        fetch=lambda cells: RowFetchResult(
            rows=[
                {
                    "day": PREV,
                    "symbol": "CFFEX.IF2406",
                    "open_interest": 1.0,
                    "volume": 1.0,
                    "close": 1.0,
                }
            ]
        ),
    )
    provider = register_row_provider(obs_spec, registry=v1_test_registry())
    result = select_preflight(
        {obs_cell},
        ["obs"],
        {"obs": provider},
        work_dir=tmp_path / "opre",
        cache_dir=tmp_path / "ocache",
    )[1]
    with monkeypatch.context() as patch:
        patch.setattr(streaming, "_decode_scoped", mislabeled)
        with pytest.raises(ValueError):
            admitted_observations(result, frozenset({obs_cell}))
