from importlib.metadata import entry_points, version

import pytest
from joseph_dal_cnequity import pull


def evidence():
    return {
        "revision": "revision-1",
        "calendar": [
            {"day": "2024-01-02", "is_trading": True},
            {"day": "2024-01-03", "is_trading": False},
            {"day": "2024-01-04", "is_trading": True},
        ],
        "candidates": [
            {
                "symbol": "510000.SH",
                "exchange": "SSE",
                "start": None,
                "end": "2024-01-04",
                "known_at": "2024-01-01T16:30:00+00:00",
            },
            {
                "symbol": "159001.SZ",
                "exchange": "SZSE",
                "start": "2024-01-02",
                "end": None,
                "known_at": "2024-01-01T00:00:00+00:00",
            },
        ],
    }


def test_observed_days_listing_and_exchange():
    assert pull.etf_days(evidence(), "2024-01-02", "2024-01-04", ["SSE"]) == {
        "510000.SH": ["2024-01-02"]
    }


def test_installed_entry_readback_and_changed_evidence(tmp_path, monkeypatch):
    entries = entry_points(group="joseph_dal.discovery", name="cnequity-observed")
    assert len(entries) == 1
    data = evidence()
    monkeypatch.setattr(pull.market_discovery, "load", lambda root: data)
    adapter = next(iter(entries)).load()(
        {"directory": str(tmp_path), "cne_version": version("joseph-dal-cnequity")}, str(tmp_path)
    )
    scope = {
        "role": "catalog",
        "dataset": {"asset": "etf", "exchanges": ["SSE"]},
        "start": "2024-01-02",
        "end": "2024-01-04",
    }
    report = adapter.inspect(scope)
    assert report["historical_complete"] is False
    part = report["partitions"][0]
    assert adapter.readback(scope, part)["parent"] == "revision-1"
    data["revision"] = "revision-2"
    with pytest.raises(ValueError, match="changed"):
        adapter.guard(scope, part)
    with pytest.raises(ValueError, match="read-only"):
        adapter.fetch(scope, part, {}, lambda: None)
