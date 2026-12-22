import io
import json
from datetime import date
from types import SimpleNamespace

import pyarrow as pa
import pyarrow.parquet as pq
import pytest
from joseph_api import resolve_auth
from joseph_dal_cnequity import CnequityProvider
from joseph_dal_tiingo import InstrumentMapping, TiingoProvider

from joseph_dal.coverage import CoverageCell
from joseph_dal.preflight import GapError

DAYS = [date(2020, 1, d) for d in (2, 3, 6)]


def test_lake_daily_exact_coverage(tmp_path, monkeypatch):
    provider = CnequityProvider(source_version="0.25.0")
    calls = []
    current = {"dataset": "daily_bars", "current": True, "revision_id": "one"}

    def inspect(*args, **kwargs):
        return SimpleNamespace(stdout=json.dumps({"meta_root": "local", "objects": [current]}))

    def export(root, window, datasets):
        calls.append((window.start, window.end))
        folder = root / "daily_bars"
        folder.mkdir()
        rows = [
            {"symbol": "A", "trade_date": d, "close": 10, "volume": 10}
            for d in DAYS
            if window.start <= d <= window.end
        ]
        pq.write_table(pa.Table.from_pylist(rows), folder / "bars.parquet")
        return {"exported": [current]}

    monkeypatch.setattr("joseph_dal_cnequity.daily.subprocess.run", inspect)
    monkeypatch.setattr(provider, "_export_raw", export)

    def read(days):
        return provider.daily(symbols=["A"], days=set(days), cache_dir=tmp_path)

    assert len(read(DAYS[1:2])) == 1
    assert len(read(DAYS)) == 3
    assert calls == [(DAYS[i], DAYS[i]) for i in (1, 0, 2)]
    assert len(read(DAYS)) == 3 and len(calls) == 3
    receipts = list(tmp_path.rglob("receipt.json"))
    assert receipts and all(
        json.loads(path.read_text())["capability_id"] == "spot-bar" for path in receipts
    )
    partition = next(
        path
        for path in tmp_path.rglob("partitions/*.parquet")
        if sum(
            len(part["cells"])
            for part in json.loads((path.parent.parent / "partitions.json").read_text())[
                "partitions"
            ]
        )
        == 1
    )
    partition.write_bytes(b"broken")
    assert len(read(DAYS)) == 3 and len(calls) == 4
    current["revision_id"] = "two"
    assert read(DAYS)[0]["revision_id"] == "daily_bars@lake:two"
    assert len(calls) == 5
    with pytest.raises(GapError):
        provider.daily(symbols=["A", "B"], days=set(DAYS), cache_dir=tmp_path)
    assert (
        len(
            provider.daily(
                symbols=["A", "B"],
                days=set(DAYS),
                excluded={("B", d) for d in DAYS},
                cache_dir=tmp_path,
            )
        )
        == 3
    )


def test_daily_mappings(monkeypatch):
    payload = [
        {
            "date": DAYS[0].isoformat(),
            "open": 10,
            "close": 10,
            "high": 11,
            "low": 9,
            "volume": 1,
            "divCash": 0,
            "splitFactor": 1,
        }
    ]
    opener = SimpleNamespace(open=lambda *a, **kw: io.BytesIO(json.dumps(payload).encode()))
    monkeypatch.setattr("joseph_dal_tiingo.build_opener", lambda *_: opener)
    provider = TiingoProvider(resolve_auth(TiingoProvider.auth, explicit={"token": "fixture"}))
    symbols = [InstrumentMapping("NYSE." + s, s, DAYS[0], DAYS[-1]) for s in ("A", "B")]
    with pytest.warns(UserWarning):
        rows = provider.daily(symbols=symbols, days={DAYS[0]}, include_actions=True, interval=0)
    assert [row["symbol"] for row in rows] == ["NYSE.A", "NYSE.B"]
    assert rows[0]["extra"] == {"dividend": 0, "split": 1}


@pytest.mark.parametrize(
    "close,volume",
    [(None, 1), (float("nan"), 1), (0, 1), (-1, 1), (1, None), (1, float("inf")), (1, -1)],
)
def test_bad_daily_values_never_cover_demand(tmp_path, monkeypatch, close, volume):
    provider = CnequityProvider(source_version="0.25.0")
    current = {"dataset": "daily_bars", "current": True, "revision_id": "one"}
    catalog = json.dumps({"meta_root": "local", "objects": [current]})
    monkeypatch.setattr(
        "joseph_dal_cnequity.daily.subprocess.run", lambda *a, **kw: SimpleNamespace(stdout=catalog)
    )

    def export(root, window, datasets):
        folder = root / "daily_bars"
        folder.mkdir()
        rows = [
            {"symbol": "A", "trade_date": DAYS[0], "close": 10.0, "volume": 1.0},
            {"symbol": "B", "trade_date": DAYS[0], "close": close, "volume": volume},
        ]
        pq.write_table(pa.Table.from_pylist(rows), folder / "bars.parquet")
        return {"exported": [current]}

    monkeypatch.setattr(provider, "_export_raw", export)
    request = {"days": {DAYS[0]}, "cache_dir": tmp_path}
    assert len(provider.daily(symbols=["A"], **request)) == 1
    excluded = {("B", DAYS[0])}
    assert len(provider.daily(symbols=["A", "B"], excluded=excluded, **request)) == 1
    with pytest.raises(GapError) as exc:
        provider.daily(symbols=["A", "B"], **request)
    assert exc.value.gaps == {CoverageCell("spot-bar", DAYS[0], "B")}


def test_lake_daily_rejects_revision_changed_during_export(tmp_path, monkeypatch):
    from joseph_dal.exceptions import DalHostError

    provider = CnequityProvider(source_version="0.25.0")
    current = {"dataset": "daily_bars", "current": True, "revision_id": "one"}
    catalog = json.dumps({"meta_root": "local", "objects": [current]})
    monkeypatch.setattr(
        "joseph_dal_cnequity.daily.subprocess.run", lambda *a, **kw: SimpleNamespace(stdout=catalog)
    )
    monkeypatch.setattr(
        provider,
        "_export_raw",
        lambda *args: {"exported": [{"dataset": "daily_bars", "revision_id": "two"}]},
    )
    with pytest.raises(DalHostError, match="failed acquisition"):
        provider.daily(symbols=["A"], days={DAYS[0]}, cache_dir=tmp_path)
    assert not list(tmp_path.rglob("receipt.json"))
