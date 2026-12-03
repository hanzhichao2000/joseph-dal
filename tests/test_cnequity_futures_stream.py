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
