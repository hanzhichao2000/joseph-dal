from __future__ import annotations

import hashlib
import os
from pathlib import Path
from types import SimpleNamespace

import pytest
from joseph_api import RevisionFile, RevisionRecord

from joseph_dal import RevisionVerificationError, admit_revision, verify


def admitted(root: Path, data: bytes):
    (root / "data").write_bytes(data)
    files = (RevisionFile(path="data", size=len(data), digest=hashlib.sha256(data).hexdigest()),)
    record = RevisionRecord(
        capability_id="daily",
        schema_version="1",
        source="source",
        revision_id="r1",
        content_digest=RevisionRecord.compute_content_digest("daily", "1", "source", files),
        files=files,
    )
    return admit_revision(root, record.to_json(), record)


def test_verified_stream_rewinds_and_closes(tmp_path: Path) -> None:
    reader = admitted(tmp_path, b"hello world")
    with reader.open_verified("data") as stream:
        assert stream.tell() == 0
        assert stream.read(5) == b"hello"
        assert stream.read() == b" world"
    assert stream.closed


def test_verified_stream_rejects_changed_and_unknown_files(tmp_path: Path) -> None:
    reader = admitted(tmp_path, b"hello")
    with pytest.raises(RevisionVerificationError), reader.open_verified("unknown"):
        pytest.fail("unlisted file opened")
    (tmp_path / "data").write_bytes(b"HELLO")
    with pytest.raises(RevisionVerificationError), reader.open_verified("data"):
        pytest.fail("modified file opened")


def test_verified_stream_rejects_replacement_with_same_content(tmp_path: Path) -> None:
    reader = admitted(tmp_path, b"hello")
    (tmp_path / "new").write_bytes(b"hello")
    (tmp_path / "new").replace(tmp_path / "data")
    with pytest.raises(RevisionVerificationError, match="replaced"), reader.open_verified("data"):
        pytest.fail("replacement opened")


def test_verified_stream_rejects_mutation_while_hashing(tmp_path: Path, monkeypatch) -> None:
    reader = admitted(tmp_path, b"hello")
    target = tmp_path / "data"
    before = target.stat()

    class MutatingHash:
        def __init__(self):
            self.digest = hashlib.sha256()

        def update(self, chunk):
            self.digest.update(chunk)
            target.write_bytes(b"HELLO")
            os.utime(target, ns=(before.st_atime_ns, before.st_mtime_ns))

        def hexdigest(self):
            return self.digest.hexdigest()

    monkeypatch.setattr(verify, "hashlib", SimpleNamespace(sha256=MutatingHash))
    with (
        pytest.raises(RevisionVerificationError, match="size or digest mismatch"),
        reader.open_verified("data"),
    ):
        pytest.fail("file modified during hashing was handed to the decoder")
    assert target.read_bytes() == b"HELLO"


def test_verified_stream_closes_on_consumer_exception(tmp_path: Path) -> None:
    reader = admitted(tmp_path, b"hello")
    with pytest.raises(RuntimeError), reader.open_verified("data") as stream:
        raise RuntimeError("consumer")
    assert stream.closed


def test_verified_stream_rejects_symlink(tmp_path: Path) -> None:
    reader = admitted(tmp_path, b"hello")
    (tmp_path / "data").rename(tmp_path / "other")
    (tmp_path / "data").symlink_to("other")
    with pytest.raises(RevisionVerificationError), reader.open_verified("data"):
        pytest.fail("symlink opened")
