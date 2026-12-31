import json

import pytest
from joseph_dal_lake import etf_sync, observations

from joseph_dal import cli, sync

DAY = "2025-01-02"


def row(symbol):
    return {
        "symbol": symbol,
        "day": DAY,
        "open": 10,
        "high": 11,
        "low": 9,
        "close": 10,
        "volume": 2,
        "amount": 20,
        "received_at": "2025-01-02T16:00:00+08:00",
        "revision": "synthetic-v1",
    }


@pytest.fixture
def scenario(tmp_path, monkeypatch, capsys):
    symbols = [f"{510000 + i:06d}.SH" for i in range(20)]
    available = {symbol: row(symbol) for symbol in symbols}
    config = tmp_path / "config.json"
    root = tmp_path / "lake"

    def configure(selected):
        config.write_text(
            json.dumps(
                {
                    "symbols": selected,
                    "days": [DAY],
                    "calendar_start": DAY,
                    "calendar_end": DAY,
                    "cne_roots": [str(tmp_path / "cne")],
                    "ak_ledger": str(tmp_path / "ak"),
                }
            )
        )

    def load(roots, scope):
        assert roots == [tmp_path / "cne"]
        return [available[s] for s, day in sorted(scope) if day == DAY and s in available]

    from joseph_dal_cnequity import observations as cne

    monkeypatch.setattr(cne, "load", load)
    monkeypatch.setattr(sync, "_driver", lambda dataset: etf_sync.Driver)

    def invoke(mode, *extra):
        args = [
            "sync",
            mode,
            "--dataset",
            "etf-local",
            "--source",
            "cne",
            "--config",
            str(config),
            "--root",
            str(root),
            "--start",
            DAY,
            "--end",
            DAY,
            "--json",
            *extra,
        ]
        code = cli.main(args)
        captured = capsys.readouterr()
        assert captured.out, captured.err
        return code, json.loads(captured.out)

    def apply(mode):
        code, preview = invoke(mode)
        assert code == 0
        assert preview["stage"] == "preview"
        return invoke(mode, "--live", "--plan-digest", preview["plan_digest"])

    return symbols, available, root, configure, invoke, apply


def test_twenty_symbols_through_cli_and_real_lake(scenario):
    symbols, available, root, configure, invoke, apply = scenario
    configure(symbols)
    code, preview = invoke("full")
    assert code == 0 and preview["result"]["expected"] == 20
    assert not preview["result"]["gaps"] and not root.exists()
    code, result = apply("full")
    assert code == 0 and result["result"]["complete"]
    pin, rows = observations.read(root, "cne", "SSE")
    assert pin and rows == [available[s] for s in symbols]


def test_partial_update_and_old_pin_through_cli_and_real_lake(scenario):
    symbols, available, root, configure, invoke, apply = scenario
    first, second, missing = symbols[:3]
    configure([first, second, missing])
    del available[second]
    del available[missing]
    code, result = apply("full")
    assert code == 2 and not result["result"]["complete"]
    assert result["result"]["gaps"] == [
        {"symbol": second, "day": DAY, "field": "bar"},
        {"symbol": missing, "day": DAY, "field": "bar"},
    ]
    old_pin, old_rows = observations.read(root, "cne", "SSE")
    assert old_pin and old_rows == [row(first)]

    available[second] = row(second)
    code, result = apply("update")
    assert code == 2 and not result["result"]["complete"]
    assert result["result"]["gaps"] == [{"symbol": missing, "day": DAY, "field": "bar"}]
    new_pin, rows = observations.read(root, "cne", "SSE")
    assert new_pin != old_pin and rows == [row(first), row(second)]
    assert observations.read(root, "cne", "SSE", pin=old_pin) == (old_pin, old_rows)

    code, preview = invoke("update")
    assert code == 0 and sum(leaf["insert"] for leaf in preview["result"]["leaves"]) == 0
    code, result = apply("update")
    assert code == 2 and not result["result"]["complete"]
    assert result["result"]["gaps"] == [{"symbol": missing, "day": DAY, "field": "bar"}]
    assert observations.read(root, "cne", "SSE") == (new_pin, rows)
    assert observations.read(root, "cne", "SSE", pin=old_pin) == (old_pin, old_rows)
