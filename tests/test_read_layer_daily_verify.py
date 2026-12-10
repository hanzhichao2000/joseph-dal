"""Reads on the day of a revision's verification check identity instead of hashing."""

from __future__ import annotations

import hashlib
import os
from datetime import timedelta
from pathlib import Path
from types import SimpleNamespace

import pytest
from joseph_api import RevisionFile, RevisionRecord

from joseph_dal import verify as verify_module
from joseph_dal.batch import _BatchSource
from joseph_dal.coverage import Coverage
from joseph_dal.exceptions import RevisionVerificationError
from joseph_dal.verify import admit_receipt_file


def _revision(root: Path, content: bytes):
    root.mkdir()
    (root / "data").write_bytes(content)
    files = (
        RevisionFile(path="data", size=len(content), digest=hashlib.sha256(content).hexdigest()),
    )
    record = RevisionRecord(
        capability_id="bars",
        schema_version="1",
        source="fixture",
        revision_id="r1",
        files=files,
        content_digest=RevisionRecord.compute_content_digest("bars", "1", "fixture", files),
    )
    (root / "receipt").write_text(record.to_json())
    return admit_receipt_file(root, "receipt")


@pytest.fixture
def hashed():
    count = [0]
    token = verify_module._HASH_COUNTER.set(count)
    try:
        yield count
    finally:
        verify_module._HASH_COUNTER.reset(token)


def test_same_day_reads_check_identity_without_hashing(tmp_path: Path, hashed) -> None:
    content = b"payload"
    revision = _revision(tmp_path / "rev", content)
    assert revision._verified_on == verify_module._local_date()
    revision.verify_file("data")
    with revision.open_verified("data") as handle:
        assert handle.read() == content
    assert revision.read_bytes("data") == content
    assert hashed[0] == len(content)  # only the admission itself hashed


def test_changed_file_fails_closed_on_read(tmp_path: Path, hashed) -> None:
    path = tmp_path / "rev"
    revision = _revision(path, b"payload")
    target = path / "data"
    before = target.stat()
    target.write_bytes(b"xayload")  # same size, different bytes
    os.utime(target, ns=(before.st_atime_ns, before.st_mtime_ns))  # mtime restored
    with pytest.raises(RevisionVerificationError):
        revision.read_bytes("data")
    assert hashed[0] > 0  # the identity check noticed the change time and hashed in full


def test_new_day_hashes_again(tmp_path: Path, hashed, monkeypatch: pytest.MonkeyPatch) -> None:
    revision = _revision(tmp_path / "rev", b"payload")
    tomorrow = verify_module._local_date() + timedelta(days=1)
    monkeypatch.setattr(verify_module, "_local_date", lambda: tomorrow)
    revision.verify_file("data")
    assert hashed[0] > 0


def test_full_verification_mode_hashes_on_every_read(
    tmp_path: Path, hashed, monkeypatch: pytest.MonkeyPatch
) -> None:
    revision = _revision(tmp_path / "rev", b"payload")
    monkeypatch.setenv("JOSEPH_DAL_FULL_VERIFICATION", "1")
    admission = hashed[0]
    revision.verify_file("data")
    revision.read_bytes("data")
    assert hashed[0] == admission + 2 * len(b"payload")


def test_unknown_file_and_replaced_root_still_fail(tmp_path: Path, hashed) -> None:
    root = tmp_path / "rev"
    revision = _revision(root, b"payload")
    with pytest.raises(RevisionVerificationError):
        revision.verify_file("missing")
    moved = tmp_path / "elsewhere"
    root.rename(moved)
    root.mkdir()
    with pytest.raises(RevisionVerificationError):
        revision.verify_file("data")


def test_coverage_is_computed_once_per_revision(tmp_path: Path) -> None:
    revision = _revision(tmp_path / "rev", b"payload")
    calls = []
    coverage = Coverage(source="fixture", schema_version="1", cells=frozenset(), supported=True)

    def compute(rev):
        calls.append(rev)
        return coverage

    source = SimpleNamespace(
        offline=SimpleNamespace(coverage=compute),
        registration=SimpleNamespace(provider_id="fixture"),
        source="fixture",
        schema_version="1",
        declaration=SimpleNamespace(capability_id="bars"),
        _failed=lambda *args: RuntimeError("unreachable"),
    )
    assert _BatchSource.coverage(source, revision) is coverage
    assert _BatchSource.coverage(source, revision) is coverage
    assert len(calls) == 1
    other = _revision(tmp_path / "other", b"payload")
    assert _BatchSource.coverage(source, other) is coverage
    assert len(calls) == 2
