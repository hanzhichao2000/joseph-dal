from datetime import UTC, date, datetime, timedelta

import pytest

from joseph_dal import CoverageCell
from joseph_dal.batch import select_preflight
from joseph_dal.futures_universe import FuturesUniverseFilter
from joseph_dal.row_provider import RowFetchResult, RowProviderSpec
from joseph_dal.row_registration import register_row_provider
from joseph_dal.schemas import CONTRACT_CATALOG, CONTRACT_OBSERVATION, default_registry
from joseph_dal.universe_filter import DataError, Resolved, admitted_observations

DAY = date(2024, 1, 3)
PREV = date(2024, 1, 2)
STAMP = datetime(2024, 1, 2, 7, tzinfo=UTC)
CUTOFF = datetime(2024, 1, 3, 8, tzinfo=UTC)
CAT_CELL = CoverageCell("future-contract-catalog", PREV, "CFFEX.IF")
OBS_CELL = CoverageCell("contract-observation", PREV, "CFFEX.IF2406")


def _catalog(tmp_path):
    clocks = dict.fromkeys(("symbol", "product", "listing_date", "maturity_date"), STAMP)
    row = {
        "day": PREV.isoformat(),
        "product": "CFFEX.IF",
        "symbol": "CFFEX.IF2406",
        "listing_date": date(2023, 12, 1),
        "maturity_date": date(2024, 6, 21),
        "timestamp": STAMP,
        "known_at": STAMP,
        "field_known_at": clocks,
    }
    spec = RowProviderSpec(
        provider_id="cat",
        capability_id="future-contract-catalog",
        fields=CONTRACT_CATALOG.fields,
        pit_fields=(),
        cell_key=lambda r: CAT_CELL,
        fetch=lambda cells: RowFetchResult(rows=[row], completeness={CAT_CELL: STAMP}),
    )
    provider = register_row_provider(spec, registry=default_registry())
    return select_preflight(
        {CAT_CELL},
        ["cat"],
        {"cat": provider},
        work_dir=tmp_path / "cpre",
        cache_dir=tmp_path / "ccache",
    )[1]


def _observations(tmp_path, *, day=PREV, clocks=None, field_stamp=STAMP):
    if clocks is None:
        clocks = dict.fromkeys(CONTRACT_OBSERVATION.fields, field_stamp)
    row = {
        "day": day,
        "symbol": "CFFEX.IF2406",
        "timestamp": STAMP,
        "known_at": STAMP,
        "open_interest": 10.0,
        "volume": 4.0,
        "close": 3.0,
        "field_known_at": clocks,
    }
    spec = RowProviderSpec(
        provider_id="obs",
        capability_id="contract-observation",
        fields=CONTRACT_OBSERVATION.fields,
        pit_fields=CONTRACT_OBSERVATION.pit_fields,
        cell_key=lambda r: OBS_CELL,
        fetch=lambda cells: RowFetchResult(rows=[row]),
    )
    provider = register_row_provider(spec, registry=default_registry())
    return select_preflight(
        {OBS_CELL},
        ["obs"],
        {"obs": provider},
        work_dir=tmp_path / "opre",
        cache_dir=tmp_path / "ocache",
    )[1]


def _resolve(tmp_path, **kwargs):
    return FuturesUniverseFilter().resolve(
        DAY,
        PREV,
        {
            "catalog": _catalog(tmp_path),
            "observations": _observations(tmp_path, **kwargs),
            "cutoff": CUTOFF,
        },
        "CFFEX.IF%1",
        "i",
        {},
    )


def test_row_provider_observation_resolves_selector(tmp_path):
    result = _resolve(tmp_path)
    assert isinstance(result, Resolved)
    assert result.contract == "CFFEX.IF2406"


def test_missing_field_clock_fails_closed(tmp_path):
    clocks = {"volume": STAMP, "close": STAMP}
    result = _resolve(tmp_path, clocks=clocks)
    assert isinstance(result, DataError)


def test_field_clock_after_cutoff_is_rejected(tmp_path):
    result = _resolve(tmp_path, field_stamp=CUTOFF + timedelta(seconds=1))
    assert isinstance(result, DataError)


def test_row_day_must_match_cell(tmp_path, monkeypatch):
    from joseph_dal import streaming

    original = streaming._decode_scoped

    def mislabeled(provider, revision, capability, cells):
        for cell, timestamp, event in original(provider, revision, capability, cells):
            yield cell, timestamp, dict(event, day=DAY)

    result = _observations(tmp_path)
    with monkeypatch.context() as patch:
        patch.setattr(streaming, "_decode_scoped", mislabeled)
        with pytest.raises(ValueError, match="observation identity mismatch"):
            admitted_observations(result, frozenset({OBS_CELL}))
