from __future__ import annotations

import hashlib
import json
import shutil
from datetime import UTC, datetime
from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq
import pytest
import test_cnequity_etf as native
from joseph_dal_cnequity import CnequityProvider
from joseph_dal_cnequity.observations import load

pytest_plugins = ("test_cnequity_etf",)


def _make(
    monkeypatch: pytest.MonkeyPatch,
    request: object,
    base: Path,
    *,
    clock: object = None,
    bad: bool = False,
) -> Path:
    monkeypatch.setattr(native, "_SYMBOL", "510050.SH")
    original = native._write_native

    def write(config: object, destination: Path, scenario: str) -> dict[str, str]:
        revisions = original(config, destination, scenario)
        path = destination / "daily_bars" / "native.parquet"
        table = pq.read_table(path)
        count = table.num_rows
        for name, values in {
            "open": [10.0, 11.0, 20.0],
            "high": [10.0, 11.0, 20.0],
            "low": [10.0 if not bad else 12.0, 11.0, 20.0],
            "volume": [100, 101, 200],
            "amount": [None, 1100.0, 4000.0],
            "fetched_at": [clock if clock is not None else datetime(2030, 1, 9, tzinfo=UTC)]
            * count,
        }.items():
            table = table.append_column(name, pa.array(values))
        pq.write_table(table, path)
        return revisions

    monkeypatch.setattr(native, "_write_native", write)
    from dataclasses import replace

    inventory = json.loads(request.inventory_path.read_text())
    inventory["coverage"][0]["symbol"] = "510050.SH"
    request.inventory_path.write_text(json.dumps(inventory))
    config = replace(
        request,
        symbols=("510050.SH",),
        inventory_digest=hashlib.sha256(request.inventory_path.read_bytes()).hexdigest(),
    )
    native._install_source(monkeypatch, config)
    root = base / "etf_daily_inputs"
    record = CnequityProvider(cne_bin="native-cne", etf_bundle=config).export(
        native._CAPABILITY, native._WINDOW, root
    )
    preserved = {
        "revision": record.model_dump(mode="json"),
        "files_sha256": {
            p.name: hashlib.sha256(p.read_bytes()).hexdigest() for p in root.iterdir()
        },
    }
    (base / "preservation.json").write_text(json.dumps(preserved))
    return root


def test_load_real_dal_bundle(
    monkeypatch: pytest.MonkeyPatch, etf_request: object, tmp_path: Path
) -> None:
    root = _make(monkeypatch, etf_request, tmp_path)
    rows = load([root], {("510050.SH", "2030-01-07"), ("159934.SZ", "2030-01-07")})
    assert len(rows) == 1
    assert rows[0] == {
        "symbol": "510050.SH",
        "day": "2030-01-07",
        "open": 10.0,
        "high": 10.0,
        "low": 10.0,
        "close": 10.0,
        "volume": 100,
        "amount": None,
        "received_at": "2030-01-09T00:00:00+00:00",
        "revision": rows[0]["revision"],
    }
    assert rows[0]["revision"]


def test_empty_scope_does_not_access_roots(tmp_path: Path) -> None:
    assert load([tmp_path / "missing"], set()) == []
    with pytest.raises(ValueError, match="scope"):
        load([], {("bad", "2030-01-07")})


def test_corruption_and_duplicate_roots(
    monkeypatch: pytest.MonkeyPatch, etf_request: object, tmp_path: Path
) -> None:
    root = _make(monkeypatch, etf_request, tmp_path)
    scope = {("510050.SH", "2030-01-07")}
    other = tmp_path / "copy"
    other.mkdir()
    shutil.copytree(root, other / root.name)
    shutil.copy(root.parent / "preservation.json", other / "preservation.json")
    with pytest.raises(ValueError, match="duplicate"):
        load([root, other / root.name], scope)
    (root / "daily-bars.parquet").write_bytes(b"broken")
    with pytest.raises(ValueError, match="hash"):
        load([root], scope)


@pytest.mark.parametrize(("clock", "bad"), [(datetime(2030, 1, 9), False), (None, True)])
def test_rejects_bad_clock_and_price(
    monkeypatch: pytest.MonkeyPatch, etf_request: object, tmp_path: Path, clock: object, bad: bool
) -> None:
    root = _make(monkeypatch, etf_request, tmp_path, clock=clock, bad=bad)
    with pytest.raises(ValueError):
        load([root], {("510050.SH", "2030-01-07")})
