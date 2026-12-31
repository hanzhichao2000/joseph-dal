from __future__ import annotations

import json
import shutil
from pathlib import Path

import pytest
from joseph_dal_cnequity.etf_calendar import EVIDENCE, verify
from test_observations import _make

pytest_plugins = ("test_cnequity_etf",)


def test_verified_calendar(
    monkeypatch: pytest.MonkeyPatch, etf_request: object, tmp_path: Path
) -> None:
    root = _make(monkeypatch, etf_request, tmp_path)
    assert (verify([root], "2030-01-07", "2030-01-08", ["2030-01-07", "2030-01-08"])).startswith(
        EVIDENCE
    )
    assert verify([root], "2030-01-07", "2030-01-07", ["2030-01-07"]).startswith(EVIDENCE)
    for days in (
        ["2030-01-07"],
        ["2030-01-07", "2030-01-07"],
        ["2030-01-08", "2030-01-07"],
        ["2030-01-09"],
    ):
        with pytest.raises(ValueError):
            verify([root], "2030-01-07", "2030-01-08", days)
    with pytest.raises(ValueError, match="coverage"):
        verify([root], "2030-01-06", "2030-01-08", ["2030-01-07", "2030-01-08"])
    with pytest.raises(ValueError):
        verify([], "2030-01-07", "2030-01-08", [])
    with pytest.raises(ValueError):
        verify([root], "20300107", "2030-01-08", [])


def test_preservation_checks(
    monkeypatch: pytest.MonkeyPatch, etf_request: object, tmp_path: Path
) -> None:
    root = _make(monkeypatch, etf_request, tmp_path)
    copy = tmp_path / "copy"
    copy.mkdir()
    shutil.copytree(root, copy / root.name)
    shutil.copy(root.parent / "preservation.json", copy / "preservation.json")
    assert (
        verify(
            [root, copy / root.name],
            "2030-01-07",
            "2030-01-08",
            ["2030-01-07", "2030-01-08"],
        )
    ).startswith(EVIDENCE)
    record = json.loads((copy / "preservation.json").read_text())
    record["revision"]["revision_id"] = "other"
    (copy / "preservation.json").write_text(json.dumps(record))
    with pytest.raises(ValueError, match="identity"):
        verify([copy / root.name], "2030-01-07", "2030-01-08", ["2030-01-07", "2030-01-08"])
    (root / "trading-calendar.parquet").write_bytes(b"corrupt")
    with pytest.raises(ValueError, match="hash"):
        verify([root], "2030-01-07", "2030-01-08", ["2030-01-07", "2030-01-08"])


def test_evidence_binds_preservation_and_range(
    monkeypatch: pytest.MonkeyPatch, etf_request: object, tmp_path: Path
) -> None:
    root = _make(monkeypatch, etf_request, tmp_path)
    args = ("2030-01-07", "2030-01-08", ["2030-01-07", "2030-01-08"])
    original = verify([root], *args)
    assert original == verify([root], *args)
    assert original != verify([root], "2030-01-07", "2030-01-07", ["2030-01-07"])
    path = root.parent / "preservation.json"
    record = json.loads(path.read_text())
    record["note"] = "different preservation provenance"
    path.write_text(json.dumps(record))
    assert original != verify([root], *args)
