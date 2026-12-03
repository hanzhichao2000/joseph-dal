from __future__ import annotations

import hashlib
import shutil
from pathlib import Path

import pytest
from joseph_api import RevisionFile, RevisionRecord

EXPECTED = [
    {"date": "2024-01-02", "symbol": "DEMO-A", "close": "100"},
    {"date": "2024-01-02", "symbol": "DEMO-B", "close": "200"},
    {"date": "2024-01-03", "symbol": "DEMO-A", "close": "110"},
    {"date": "2024-01-03", "symbol": "DEMO-B", "close": "180"},
]


def sample_copy(tmp_path: Path) -> Path:
    from joseph_dal import quickstart

    source = Path(quickstart.__file__).parent / "data" / "quickstart"
    return shutil.copytree(source, tmp_path / "sample")


def test_load_sample_returns_ordered_synthetic_closes() -> None:
    from joseph_dal.quickstart import load_sample

    rows = load_sample()
    assert rows == EXPECTED
    assert all(list(row) == ["date", "symbol", "close"] for row in rows)


@pytest.mark.parametrize("damage", ["receipt", "missing", "modified"])
def test_sample_failure_names_recovery_without_output(
    tmp_path, monkeypatch, capsys, damage
) -> None:
    from joseph_dal import quickstart

    root = sample_copy(tmp_path)
    if damage == "receipt":
        (root / "quickstart.revision.json").unlink()
    elif damage == "missing":
        (root / "closes.csv").unlink()
    else:
        (root / "closes.csv").write_text("changed")
    with pytest.raises(ValueError, match="same.*version"):
        quickstart._read_sample(root)
    monkeypatch.setattr(quickstart, "load_sample", lambda: quickstart._read_sample(root))
    assert quickstart.main() != 0
    out = capsys.readouterr()
    assert out.out == ""
    assert "same" in out.err and "version" in out.err


@pytest.mark.parametrize(
    "data",
    [b"wrong,symbol,close\na,b,c\n", b"date,symbol,close\n\xff,b,c\n", b"date,symbol,close\na,b\n"],
)
def test_sample_rejects_verified_but_invalid_csv(tmp_path, data, monkeypatch) -> None:
    from joseph_dal import quickstart

    root = sample_copy(tmp_path)
    (root / "closes.csv").write_bytes(data)
    files = (
        RevisionFile(path="closes.csv", size=len(data), digest=hashlib.sha256(data).hexdigest()),
    )
    record = RevisionRecord(
        capability_id="quickstart",
        schema_version="1",
        source="synthetic",
        revision_id="1",
        content_digest=RevisionRecord.compute_content_digest("quickstart", "1", "synthetic", files),
        files=files,
    )
    (root / "quickstart.revision.json").write_text(record.to_json())
    monkeypatch.setattr(quickstart, "_SAMPLE_PIN", record)
    with pytest.raises(ValueError, match="same.*version") as exc:
        quickstart._read_sample(root)
    assert isinstance(exc.value.__cause__, (UnicodeDecodeError, ValueError))
    assert not isinstance(exc.value.__cause__, quickstart.RevisionVerificationError)


def test_rejects_jointly_replaced_sample_and_receipt(tmp_path) -> None:
    from joseph_dal.quickstart import _read_sample

    root = sample_copy(tmp_path)
    data = (root / "closes.csv").read_bytes().replace(b",100\n", b",101\n")
    (root / "closes.csv").write_bytes(data)
    files = (
        RevisionFile(path="closes.csv", size=len(data), digest=hashlib.sha256(data).hexdigest()),
    )
    record = RevisionRecord(
        capability_id="quickstart",
        schema_version="1",
        source="synthetic-original",
        revision_id="1",
        content_digest=RevisionRecord.compute_content_digest(
            "quickstart", "1", "synthetic-original", files
        ),
        files=files,
    )
    (root / "quickstart.revision.json").write_text(record.to_json())
    with pytest.raises(ValueError, match="same.*version"):
        _read_sample(root)


def test_main_prints_csv(capsys) -> None:
    from joseph_dal.quickstart import main

    assert main() == 0
    out = capsys.readouterr()
    assert out.err == ""
    assert (
        out.out
        == "date,symbol,close\n2024-01-02,DEMO-A,100\n2024-01-02,DEMO-B,200\n2024-01-03,DEMO-A,110\n2024-01-03,DEMO-B,180\n"
    )
