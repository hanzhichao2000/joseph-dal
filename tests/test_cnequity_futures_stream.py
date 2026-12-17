from __future__ import annotations

import math
from datetime import UTC, date, datetime
from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq
import pytest
from joseph_api import Bar
from joseph_dal_cnequity import CnequityProvider
from joseph_dal_cnequity.futures import CnequityFuturesReader

from joseph_dal.batch import discover_batch_providers, select_preflight
from joseph_dal.coverage import CoverageCell
from joseph_dal.exceptions import RevisionVerificationError
from joseph_dal.preflight import SourceSpec, preflight
from joseph_dal.protocols import Window
from joseph_dal.streaming import open_stream


def _label(day: date) -> tuple[datetime, datetime]:
    stamp = datetime.combine(day, datetime.min.time(), tzinfo=UTC)
    return stamp, stamp


def _revision(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> Path:
    provider = CnequityProvider(source_version="0.25.0")
    rows = [
        {
            "trade_date": date(2024, 1, 3),
            "exchange": "CFE",
            "exchange_code": "IC2401",
            "open": None,
            "high": 5.0,
            "low": 3.0,
            "close": 4.5,
            "volume": None,
            "open_interest": None,
            "settle": None,
            "pre_settle": None,
        },
        {
            "trade_date": date(2024, 1, 2),
            "exchange": "CFE",
            "exchange_code": "IC2401",
            "open": 3.0,
            "high": 4.0,
            "low": 2.0,
            "close": 3.5,
            "volume": 12,
            "open_interest": 0,
            "settle": 3.7,
            "pre_settle": 2.5,
        },
    ]

    def export_raw(out: Path, window: Window | None, datasets: list[str]) -> dict:
        directory = out / "futures_bars"
        directory.mkdir()
        pq.write_table(pa.Table.from_pylist(rows), directory / "data.parquet")
        return {"exported": [{"dataset": "futures_bars", "revision_id": "synthetic"}]}

    monkeypatch.setattr(provider, "_export_raw", export_raw)
    root = tmp_path / "revision"
    provider.export("futures_bars", Window(start=date(2024, 1, 2), end=date(2024, 1, 3)), root)
    return root


def test_futures_batch_cold_and_warm_cache(tmp_path, monkeypatch):
    import joseph_dal_cnequity as plugin

    root = _revision(tmp_path, monkeypatch)
    providers = discover_batch_providers(
        [plugin],
        offline_config={
            "CNEQUITY_FUTURES_ROOT": str(root),
            "CNEQUITY_FUTURES_CLOSED_WEEK_BEFORE": "2024-01-08",
        },
    )
    name = "cnequity_futures"
    assert name in providers
    cell = CoverageCell("futures_bars", date(2024, 1, 2), "CFFEX.IC2401")
    results = []
    for _ in range(2):
        _, result = select_preflight(
            [cell, cell],
            [name],
            providers,
            work_dir=tmp_path / "work",
            cache_dir=tmp_path / "cache",
        )
        stream = open_stream(result.revisions, "futures_bars")
        results.append((result, stream.next()))
        stream.close()
    first, second = (bar.model_dump(mode="json") for _, bar in results)
    assert first.keys() == second.keys()
    for key in first:
        if isinstance(first[key], float) and math.isnan(first[key]):
            assert math.isnan(second[key])
        else:
            assert first[key] == second[key]
    assert first["close"] == 3.5
    assert results[0][0].manifest["host_counters"]["dispatch_attempts"] == 1
    assert results[1][0].manifest["host_counters"]["dispatch_attempts"] == 0
    assert results[0][0].manifest["revisions"][0]["record"]["source"] == "cnequity@0.25.0"
    assert (
        results[0][0].manifest["revisions"][0]["record"]["schema_version"] == "cne-contract-0.25.0"
    )

    missing = CoverageCell("futures_bars", date(2024, 1, 4), "CFFEX.IC2401")
    from joseph_dal.preflight import GapError

    with pytest.raises(GapError) as error:
        select_preflight(
            [missing], [name], providers, work_dir=tmp_path / "work", cache_dir=tmp_path / "cache"
        )
    assert error.value.gaps == {missing}
    missing_symbol = CoverageCell("futures_bars", date(2024, 1, 2), "CFFEX.IC9999")
    with pytest.raises(GapError) as error:
        select_preflight(
            [missing_symbol],
            [name],
            providers,
            work_dir=tmp_path / "work",
            cache_dir=tmp_path / "cache",
        )
    assert error.value.gaps == {missing_symbol}


def test_preflight_streams_standard_bars_from_verified_revision(tmp_path, monkeypatch):
    root = _revision(tmp_path, monkeypatch)
    reader = CnequityFuturesReader("cnequity@0.25.0", _label)
    demand = {CoverageCell("futures_bars", date(2024, 1, day), "CFFEX.IC2401") for day in (2, 3)}
    result = preflight(demand, SourceSpec(reader, revisions=(root,)))
    stream = open_stream(result.revisions, "futures_bars")
    first, second = stream.next(), stream.next()
    with pytest.raises(StopIteration):
        stream.next()
    stream.close()

    assert isinstance(first, Bar) and first.symbol == "CFFEX.IC2401"
    assert first.start == _label(date(2024, 1, 2))[0]
    assert first.close == 3.5 and first.open_interest == 0
    assert first.extra == {"settle": 3.7, "pre_settle": 2.5}
    assert second.start == _label(date(2024, 1, 3))[0]
    assert math.isnan(second.open_interest) and math.isnan(second.volume)
    assert math.isnan(second.open)
    assert second.extra == {} and math.isnan(second.adj_close)


def test_stream_rejects_changed_revision(tmp_path, monkeypatch):
    root = _revision(tmp_path, monkeypatch)
    reader = CnequityFuturesReader("cnequity@0.25.0", _label)
    demand = {CoverageCell("futures_bars", date(2024, 1, 2), "CFFEX.IC2401")}
    result = preflight(demand, SourceSpec(reader, revisions=(root,)))
    (root / "futures_bars" / "data.parquet").write_bytes(b"changed")
    with pytest.raises(RevisionVerificationError):
        open_stream(result.revisions, "futures_bars").peek()


def test_futures_batch_rejects_wrong_identity(tmp_path, monkeypatch):
    import joseph_dal_cnequity as plugin

    from joseph_dal.exceptions import DalHostError

    root = _revision(tmp_path, monkeypatch)
    receipt = root / "futures_bars.revision.json"
    receipt.write_text(receipt.read_text().replace("cnequity@0.25.0", "cnequity@0.24.0"))
    providers = discover_batch_providers(
        [plugin],
        offline_config={
            "CNEQUITY_FUTURES_ROOT": str(root),
            "CNEQUITY_FUTURES_CLOSED_WEEK_BEFORE": "2024-01-08",
        },
    )
    cell = CoverageCell("futures_bars", date(2024, 1, 2), "CFFEX.IC2401")
    with pytest.raises(DalHostError):
        select_preflight(
            [cell],
            ["cnequity_futures"],
            providers,
            work_dir=tmp_path / "work",
            cache_dir=tmp_path / "cache",
        )


def test_futures_batch_closed_week_boundary(tmp_path, monkeypatch):
    import joseph_dal_cnequity as plugin

    root = _revision(tmp_path, monkeypatch)
    providers = discover_batch_providers(
        [plugin],
        offline_config={
            "CNEQUITY_FUTURES_ROOT": str(root),
            "CNEQUITY_FUTURES_CLOSED_WEEK_BEFORE": "2024-01-03",
        },
    )
    counts = []
    for _ in range(2):
        cell = CoverageCell("futures_bars", date(2024, 1, 3), "CFFEX.IC2401")
        _, result = select_preflight(
            [cell],
            ["cnequity_futures"],
            providers,
            work_dir=tmp_path / "work",
            cache_dir=tmp_path / "cache",
        )
        counts.append(result.manifest["host_counters"]["dispatch_attempts"])
    assert counts == [1, 1]
