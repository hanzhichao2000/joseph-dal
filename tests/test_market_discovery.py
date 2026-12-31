from datetime import UTC, date, datetime
from pathlib import Path

import pytest

pa = pytest.importorskip("pyarrow")
pq = pytest.importorskip("pyarrow.parquet")
duckdb = pytest.importorskip("duckdb")

from joseph_dal_cnequity.market_discovery import _COLUMNS, load


def _fixture(root: Path) -> None:
    clock = datetime(2026, 1, 2, tzinfo=UTC)
    data = {
        "instruments": [
            {
                "symbol": "510050.SH",
                "name": "fund",
                "exchange": "SSE",
                "asset_type": "etf",
                "list_date": date(2004, 12, 30),
                "delist_date": date(2025, 12, 31),
                "prev_symbol": None,
                "source": "cne",
                "data_version": "v",
                "fetched_at": clock,
            },
            {
                "symbol": "159001.SZ",
                "name": "fund",
                "exchange": "SZSE",
                "asset_type": "etf",
                "list_date": None,
                "delist_date": None,
                "prev_symbol": None,
                "source": "cne",
                "data_version": "v",
                "fetched_at": clock,
            },
        ],
        "trading_calendar": [
            {
                "trade_date": date(2026, 1, 1),
                "is_trading": False,
                "source": "cne",
                "data_version": "v",
                "fetched_at": clock,
            },
            {
                "trade_date": date(2026, 1, 2),
                "is_trading": True,
                "source": "cne",
                "data_version": "v",
                "fetched_at": clock,
            },
        ],
    }
    (root / "duckdb").mkdir(parents=True)
    con = duckdb.connect(str(root / "duckdb" / "cnequity.duckdb"))
    try:
        for name, rows in data.items():
            path = root / "lake" / "data" / "main" / name / "part.parquet"
            path.parent.mkdir(parents=True)
            pq.write_table(pa.Table.from_pylist(rows), path)
            fields = ", ".join(
                f"CAST({chr(34) + col + chr(34) if col in {'name', 'close', 'source'} else col} AS {typ}) AS {chr(34) + col + chr(34) if col in {'name', 'close', 'source'} else col}"
                for col, typ in _COLUMNS[name]
            )
            con.execute(
                f"CREATE VIEW {name} AS SELECT * FROM (SELECT {fields} FROM read_parquet(list_value('{path}'), union_by_name=true, hive_partitioning=false))"
            )
    finally:
        con.close()


def test_read_only_counts_and_boundaries(tmp_path):
    _fixture(tmp_path)
    before = {p: p.read_bytes() for p in tmp_path.rglob("*") if p.is_file()}
    result = load(tmp_path)
    assert len(result["calendar"]) == len(result["candidates"]) == 2
    assert result["calendar"][0]["is_trading"] is False
    assert result["candidates"][0]["start"] is None
    assert result["candidates"][1]["end"] == "2026-01-01"
    assert result["candidates"][1]["known_at"].startswith("2026-01-02")
    assert len(result["revision"]) == 64
    assert result == load(tmp_path)
    assert before == {p: p.read_bytes() for p in tmp_path.rglob("*") if p.is_file()}


def test_reject_untrusted_view(tmp_path):
    _fixture(tmp_path)
    con = duckdb.connect(str(tmp_path / "duckdb" / "cnequity.duckdb"))
    con.execute("CREATE OR REPLACE VIEW instruments AS SELECT 1 AS symbol")
    con.close()
    with pytest.raises(ValueError, match="untrusted"):
        load(tmp_path)


def test_reject_symlink(tmp_path):
    _fixture(tmp_path)
    path = tmp_path / "lake" / "data" / "main" / "instruments" / "part.parquet"
    target = path.with_name("real.parquet")
    path.rename(target)
    path.symlink_to(target)
    with pytest.raises(ValueError, match="symlink"):
        load(tmp_path)


def test_observed_entry_real_evidence(tmp_path, monkeypatch):
    from importlib.metadata import entry_points, version

    from joseph_dal_cnequity import pull

    _fixture(tmp_path)
    entries = entry_points(group="joseph_dal.discovery", name="cnequity-observed")
    assert len(entries) == 1
    factory = next(iter(entries)).load()
    binding = {"directory": str(tmp_path), "cne_version": version("joseph-dal-cnequity")}
    adapter = factory(binding, str(tmp_path))
    scope = {
        "dataset": {"asset": "etf", "exchanges": ["SSE"]},
        "start": "2026-01-01",
        "end": "2026-01-02",
    }
    for role in ("calendar", "catalog"):
        scoped = dict(scope, role=role)
        report = adapter.inspect(scoped)
        assert report["observation_only"] is True
        assert report["historical_complete"] is False
        assert adapter.readback(scoped, report["partitions"][0])["parent"] == report["revision"]
        assert adapter.inspect(dict(scoped, start="2027-01-01", end="2027-01-02"))["ready"] is False
    original = pull.market_discovery.load
    monkeypatch.setattr(
        pull.market_discovery, "load", lambda root: dict(original(root), candidates=[])
    )
    assert adapter.inspect(dict(scope, role="catalog"))["ready"] is False
    with pytest.raises(ValueError, match="version"):
        factory(dict(binding, cne_version="invalid"), str(tmp_path))
