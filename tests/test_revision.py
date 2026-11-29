from __future__ import annotations

import json
import os
import shutil
from datetime import date
from pathlib import Path

import pytest
from joseph_api import RevisionFile, RevisionRecord, RevisionWindow

import joseph_dal.verify as verify_module
from joseph_dal import RevisionVerificationError, admit_revision, verify_revision


def record(root: Path) -> RevisionRecord:
    import hashlib

    (root / "a").write_bytes(b"hello")
    (root / "b").write_bytes(b"world")
    files = tuple(
        RevisionFile(path=p, size=5, digest=hashlib.sha256(data).hexdigest())
        for p, data in (("a", b"hello"), ("b", b"world"))
    )
    return RevisionRecord(
        capability_id="daily",
        schema_version="1",
        source="source",
        revision_id="r1",
        content_digest=RevisionRecord.compute_content_digest("daily", "1", "source", files),
        files=files,
    )


def test_pinned_reads_and_mutation(tmp_path: Path) -> None:
    rec = record(tmp_path)
    reader = admit_revision(tmp_path, rec.to_json(), rec)
    assert reader.read_bytes("a") == b"hello"
    with pytest.raises(RevisionVerificationError):
        reader.read_bytes("other")
    (tmp_path / "a").write_bytes(b"HELLO")
    with pytest.raises(RevisionVerificationError):
        reader.read_bytes("a")


@pytest.mark.parametrize(
    "field", ["capability_id", "schema_version", "source", "revision_id", "content_digest"]
)
def test_identity_must_match(tmp_path: Path, field: str) -> None:
    rec = record(tmp_path)
    pin = rec.model_copy(update={field: "different"})
    with pytest.raises(RevisionVerificationError):
        admit_revision(tmp_path, rec.to_json(), pin)


@pytest.mark.parametrize("path", ["./a", "x/../a", "/tmp/a", "a//b", "a/", ""])
def test_unsafe_paths_rejected(tmp_path: Path, path: str) -> None:
    rec = record(tmp_path)
    raw = json.loads(rec.to_json())
    raw["files"][0]["path"] = path
    with pytest.raises(RevisionVerificationError):
        admit_revision(tmp_path, json.dumps(raw), rec)


def test_symlink_and_missing_other_file_rejected(tmp_path: Path) -> None:
    rec = record(tmp_path)
    (tmp_path / "a").unlink()
    (tmp_path / "a").symlink_to(tmp_path / "b")
    with pytest.raises(RevisionVerificationError):
        admit_revision(tmp_path, rec.to_json(), rec)


def test_unknown_field_and_duplicate_paths_rejected(tmp_path: Path) -> None:
    rec = record(tmp_path)
    raw = json.loads(rec.to_json())
    raw["unknown"] = 1
    with pytest.raises(RevisionVerificationError):
        admit_revision(tmp_path, json.dumps(raw), rec)
    del raw["unknown"]
    raw["files"].append(raw["files"][0])
    with pytest.raises(RevisionVerificationError):
        admit_revision(tmp_path, json.dumps(raw), rec)


def test_missing_second_file_rejects_whole_revision(tmp_path: Path) -> None:
    rec = record(tmp_path)
    (tmp_path / "b").unlink()
    with pytest.raises(RevisionVerificationError):
        admit_revision(tmp_path, rec.to_json(), rec)


def test_new_revision_does_not_change_reader(tmp_path: Path) -> None:
    old = tmp_path / "old"
    old.mkdir()
    rec = record(old)
    reader = admit_revision(old, rec.to_json(), rec)
    new = tmp_path / "new"
    new.mkdir()
    record(new)
    assert reader.read_bytes("b") == b"world"


def test_file_replacement_rejected(tmp_path: Path) -> None:
    rec = record(tmp_path)
    reader = admit_revision(tmp_path, rec.to_json(), rec)
    (tmp_path / "a").unlink()
    (tmp_path / "a").symlink_to(tmp_path / "b")
    with pytest.raises(RevisionVerificationError):
        reader.read_bytes("a")


def test_empty_file_list_is_rejected(tmp_path: Path) -> None:
    rec = record(tmp_path)
    empty = rec.model_copy(
        update={
            "files": (),
            "content_digest": RevisionRecord.compute_content_digest(
                rec.capability_id, rec.schema_version, rec.source, ()
            ),
        }
    )
    with pytest.raises(RevisionVerificationError):
        admit_revision(tmp_path, empty.to_json(), empty)
    with pytest.raises(RevisionVerificationError):
        verify_revision(tmp_path, empty)


@pytest.mark.parametrize(
    "raw",
    [
        "{",
        "null",
        "[]",
        '{"files":null}',
        '{"files":[null]}',
        '{"files":[{}]}',
        '{"files":[],"files":[]}',
    ],
)
def test_malformed_receipt_is_rejected(tmp_path: Path, raw: str) -> None:
    rec = record(tmp_path)
    with pytest.raises(RevisionVerificationError):
        admit_revision(tmp_path, raw, rec)


def test_receipt_roundtrip_and_relocation(tmp_path: Path) -> None:
    original = tmp_path / "original"
    original.mkdir()
    rec = record(original)
    assert RevisionRecord.from_json(rec.to_json()) == rec
    moved = tmp_path / "moved"
    shutil.copytree(original, moved)
    shutil.rmtree(original)
    reader = admit_revision(moved, rec.to_json(), rec)
    assert reader.record == rec
    assert reader.read_bytes("a") == b"hello"
    assert reader.read_bytes("b") == b"world"


def test_window_roundtrip_and_admission(tmp_path: Path) -> None:
    rec = record(tmp_path).model_copy(
        update={"window": RevisionWindow(start=date(2024, 1, 1), end=date(2024, 1, 31))}
    )
    assert RevisionRecord.from_json(rec.to_json()) == rec
    assert admit_revision(tmp_path, rec.to_json(), rec).record == rec


def test_invalid_content_digest_rejected_even_when_pinned(tmp_path: Path) -> None:
    rec = record(tmp_path).model_copy(update={"content_digest": "0" * 64})
    with pytest.raises(RevisionVerificationError):
        admit_revision(tmp_path, rec.to_json(), rec)


def test_different_source_is_not_interchangeable(tmp_path: Path) -> None:
    rec = record(tmp_path)
    other = rec.model_copy(
        update={
            "source": "other",
            "content_digest": RevisionRecord.compute_content_digest(
                rec.capability_id, rec.schema_version, "other", rec.files
            ),
        }
    )
    with pytest.raises(RevisionVerificationError, match="source"):
        admit_revision(tmp_path, other.to_json(), rec)


def test_existing_unlisted_file_cannot_be_read(tmp_path: Path) -> None:
    rec = record(tmp_path)
    (tmp_path / "other").write_bytes(b"secret")
    reader = admit_revision(tmp_path, rec.to_json(), rec)
    with pytest.raises(RevisionVerificationError, match="not in admitted"):
        reader.read_bytes("other")


def test_same_inode_content_mutation_rejected(tmp_path: Path) -> None:
    rec = record(tmp_path)
    reader = admit_revision(tmp_path, rec.to_json(), rec)
    path = tmp_path / "a"
    inode = path.stat().st_ino
    path.write_bytes(b"HELLO")
    assert path.stat().st_ino == inode
    with pytest.raises(RevisionVerificationError, match="digest"):
        reader.read_bytes("a")


def test_symlinked_parent_directory_rejected(tmp_path: Path) -> None:
    root = tmp_path / "root"
    root.mkdir()
    outside = tmp_path / "outside"
    outside.mkdir()
    (outside / "a").write_bytes(b"hello")
    (root / "link").symlink_to(outside, target_is_directory=True)
    rec = record(root)
    files = (rec.files[0].model_copy(update={"path": "link/a"}), *rec.files[1:])
    rec = rec.model_copy(
        update={
            "files": files,
            "content_digest": RevisionRecord.compute_content_digest(
                rec.capability_id, rec.schema_version, rec.source, files
            ),
        }
    )
    with pytest.raises(RevisionVerificationError):
        admit_revision(root, rec.to_json(), rec)


def test_strict_receipt_rejects_coerced_size(tmp_path: Path) -> None:
    rec = record(tmp_path)
    raw = json.loads(rec.to_json())
    raw["files"][0]["size"] = "5"
    with pytest.raises(RevisionVerificationError):
        admit_revision(tmp_path, json.dumps(raw), rec)


def test_digest_depends_on_file_order(tmp_path: Path) -> None:
    rec = record(tmp_path)
    reversed_files = tuple(reversed(rec.files))
    assert (
        RevisionRecord.compute_content_digest(
            rec.capability_id, rec.schema_version, rec.source, reversed_files
        )
        != rec.content_digest
    )
    reversed_record = rec.model_copy(
        update={
            "files": reversed_files,
            "content_digest": RevisionRecord.compute_content_digest(
                rec.capability_id, rec.schema_version, rec.source, reversed_files
            ),
        }
    )
    assert (
        admit_revision(tmp_path, reversed_record.to_json(), reversed_record).read_bytes("a")
        == b"hello"
    )


def test_same_bytes_replacement_after_admission_rejected(tmp_path: Path) -> None:
    rec = record(tmp_path)
    reader = admit_revision(tmp_path, rec.to_json(), rec)
    replacement = tmp_path / "replacement"
    replacement.write_bytes(b"hello")
    replacement.replace(tmp_path / "a")
    with pytest.raises(RevisionVerificationError, match="replaced"):
        reader.read_bytes("a")


def test_receipt_and_files_use_same_root_when_root_is_swapped(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    root = tmp_path / "root"
    root.mkdir()
    rec = record(root)
    (root / "receipt.json").write_text(rec.to_json())
    replacement = tmp_path / "replacement"
    replacement.mkdir()
    record(replacement)
    (root / "b").unlink()
    original_open = os.open
    swapped = False

    def swap_after_receipt(path: object, flags: int, *args: object, **kwargs: object) -> int:
        nonlocal swapped
        fd = original_open(path, flags, *args, **kwargs)
        if path == "receipt.json" and not swapped:
            root.rename(tmp_path / "old")
            replacement.rename(root)
            swapped = True
        return fd

    monkeypatch.setattr(verify_module.os, "open", swap_after_receipt)
    with pytest.raises(RevisionVerificationError):
        verify_module.admit_receipt_file(root, "receipt.json", rec)
    assert swapped


def test_root_replacement_after_admission_rejected_with_hardlinked_files(tmp_path: Path) -> None:
    root = tmp_path / "root"
    root.mkdir()
    rec = record(root)
    reader = admit_revision(root, rec.to_json(), rec)
    replacement = tmp_path / "replacement"
    replacement.mkdir()
    for name in ("a", "b"):
        os.link(root / name, replacement / name)
    root.rename(tmp_path / "old")
    replacement.rename(root)
    with pytest.raises(RevisionVerificationError):
        reader.read_bytes("a")
