from __future__ import annotations

from datetime import date
from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq
import pytest
from fake_cne import COVERAGE_START, LakeConfigurer, default_lake
from joseph_dal_cnequity import CnequityProvider, load_receipt

from joseph_dal import verify_revision
from joseph_dal.protocols import Window


def test_export_produces_verifiable_revision(cne: LakeConfigurer, tmp_path: Path) -> None:
    provider = CnequityProvider(cne_bin=cne(default_lake()))
    out = tmp_path / "out"
    rec = provider.export("option_bars", Window(start=date(2024, 1, 2), end=date(2024, 3, 29)), out)
    assert rec.source == "cnequity@0.25.0"
    assert {f.path for f in rec.files} == {
        "option_bars/year=2024/month=1/data_0.parquet",
        "option_bars/year=2024/month=2/data_0.parquet",
        "option_bars/year=2024/month=3/data_0.parquet",
    }
    assert all(not p.startswith("/") for p in (f.path for f in rec.files))
    verify_revision(out, rec)
    assert load_receipt(out / "option_bars.revision.json") == rec
    assert rec.revision_id == "option_bars@lake:dd97f8582206451f831c53f4cc6afce2"


def test_undated_dataset_exports_without_window(cne: LakeConfigurer, tmp_path: Path) -> None:
    provider = CnequityProvider(cne_bin=cne(default_lake()))
    out = tmp_path / "out2"
    rec = provider.export("option_contracts", None, out)
    assert (
        rec.window is None
        and rec.revision_id == "option_contracts@lake:dd97f8582206451f831c53f4cc6afce2"
    )
    verify_revision(out, rec)


def test_dated_dataset_requires_a_window(cne: LakeConfigurer, tmp_path: Path) -> None:
    provider = CnequityProvider(cne_bin=cne(default_lake()))
    with pytest.raises(ValueError, match="window is required"):
        provider.export("option_bars", None, tmp_path / "out3")


def test_capabilities_declare_source_and_history_mode(cne: LakeConfigurer) -> None:
    provider = CnequityProvider(cne_bin=cne(default_lake()))
    caps = {c.capability_id: c for c in provider.capabilities}
    assert caps["option_bars"].source == "cnequity@0.25.0"
    assert caps["option_bars"].history_mode == "by_date"
    assert caps["option_bars"].coverage_start == COVERAGE_START
    assert provider.replay_policy == "idempotent_refetch"


def test_futures_export_preserves_source_fields(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    provider = CnequityProvider(source_version="test")
    source = {
        "trade_date": [date(2024, 1, 2)],
        "open_interest": [0],
        "settle": [3.5],
        "pre_settle": [2.5],
    }

    def export_raw(out: Path, window: Window | None, datasets: list[str]) -> dict:
        target = out / "futures_bars"
        target.mkdir()
        pq.write_table(pa.table(source), target / "data.parquet")
        return {"exported": [{"dataset": "futures_bars", "revision_id": "synthetic"}]}

    monkeypatch.setattr(provider, "_export_raw", export_raw)
    root = tmp_path / "revision"
    record = provider.export(
        "futures_bars", Window(start=date(2024, 1, 2), end=date(2024, 1, 2)), root
    )
    verify_revision(root, record)
    row = pq.read_table(root / record.files[0].path).to_pylist()[0]
    assert row["open_interest"] == 0
    assert row["settle"] == 3.5 and row["pre_settle"] == 2.5
