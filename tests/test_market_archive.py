from __future__ import annotations

import pytest
from joseph_dal_cnequity.market_archive import load
from test_observations import _make

pytest_plugins = ("test_cnequity_etf",)


def test_enumerates_archive_without_symbol_list(monkeypatch, etf_request, tmp_path):
    root = _make(monkeypatch, etf_request, tmp_path)
    rows = load(root, "2030-01-07", "2030-01-08", "SSE")
    assert [(r["symbol"], r["day"]) for r in rows] == [
        ("510050.SH", "2030-01-07"),
        ("510050.SH", "2030-01-08"),
    ]
    assert rows[0]["open"] == 10.0
    assert load(root, "2030-01-07", "2030-01-08", "SZSE") == []
    assert load(root, "2030-02-01", "2030-02-02", "SSE") == []


@pytest.mark.parametrize(
    ("start", "end", "exchange"),
    [
        ("20300107", "2030-01-08", "SSE"),
        ("2030-01-09", "2030-01-08", "SSE"),
        ("2030-01-07", "2030-01-08", "SH"),
    ],
)
def test_invalid_request(tmp_path, start, end, exchange):
    with pytest.raises(ValueError):
        load(tmp_path, start, end, exchange)


def test_empty_match_still_rejects_corruption(monkeypatch, etf_request, tmp_path):
    root = _make(monkeypatch, etf_request, tmp_path)
    (root / "daily-bars.parquet").write_bytes(b"broken")
    with pytest.raises(ValueError, match="hash"):
        load(root, "2030-01-07", "2030-01-08", "SZSE")
