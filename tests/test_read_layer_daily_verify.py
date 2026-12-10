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


def _revision(root: Path, content: bytes, *, extra_files: tuple[str, ...] = ()):
    root.mkdir()
    for path in ("data", *extra_files):
        target = root / path
        target.parent.mkdir(parents=True, exist_ok=True)
        target.write_bytes(content)
    files = tuple(
        RevisionFile(path=path, size=len(content), digest=hashlib.sha256(content).hexdigest())
        for path in ("data", *extra_files)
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


def test_whole_receipt_checks_each_file_with_two_root_opens(
    tmp_path: Path, hashed, monkeypatch: pytest.MonkeyPatch
) -> None:
    contents = b"payload"
    revision = _revision(tmp_path / "rev", contents, extra_files=("nested/first", "nested/second"))
    root_opens = []
    open_root = verify_module._root_fd

    def record_open(path):
        root_opens.append(path)
        return open_root(path)

    monkeypatch.setattr(verify_module, "_root_fd", record_open)
    before = hashed[0]
    revision._verify_files()
    assert root_opens == [tmp_path / "rev"] * 2
    assert hashed[0] == before

    monkeypatch.setenv("JOSEPH_DAL_FULL_VERIFICATION", "1")
    root_opens.clear()
    revision._verify_files()
    assert root_opens == [tmp_path / "rev"] * 2
    assert hashed[0] == before + 3 * len(contents)


def test_whole_receipt_uses_the_original_admitted_file_digests(tmp_path: Path) -> None:
    root = tmp_path / "rev"
    revision = _revision(root, b"payload", extra_files=("unrequested",))
    target = root / "unrequested"
    original_inode = target.stat().st_ino
    changed = b"changed"
    target.write_bytes(changed)
    assert target.stat().st_ino == original_inode
    original = revision.record
    substituted_digest = hashlib.sha256(changed).hexdigest()
    files = tuple(
        entry.model_copy(update={"digest": substituted_digest})
        if entry.path == "unrequested"
        else entry
        for entry in original.files
    )
    revision.record = original.model_copy(
        update={
            "files": files,
            "content_digest": RevisionRecord.compute_content_digest(
                original.capability_id, original.schema_version, original.source, files
            ),
        }
    )

    with pytest.raises(RevisionVerificationError):
        revision._verify_files()


def test_whole_receipt_rejects_root_replaced_mid_check(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    root = tmp_path / "rev"
    revision = _revision(root, b"payload", extra_files=("other",))
    verify_entry = revision._verify_entry

    def replace_root_after_first_file(fd, entry):
        verify_entry(fd, entry)
        if entry.path == "data":
            root.rename(tmp_path / "moved")
            root.mkdir()

    monkeypatch.setattr(revision, "_verify_entry", replace_root_after_first_file)
    with pytest.raises(RevisionVerificationError, match="revision root replaced"):
        revision._verify_files()


def test_whole_receipt_rejects_nested_directory_replaced_mid_check(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    root = tmp_path / "rev"
    revision = _revision(root, b"payload", extra_files=("nested/first", "nested/second"))
    verify_entry = revision._verify_entry

    def replace_after_first_nested_file(fd, entry, directory_fd=None):
        verify_entry(fd, entry, directory_fd)
        if entry.path == "nested/first":
            (root / "nested").rename(root / "moved")
            (root / "nested").mkdir()

    monkeypatch.setattr(revision, "_verify_entry", replace_after_first_nested_file)
    with pytest.raises(RevisionVerificationError, match="revision directory replaced"):
        revision._verify_files()


def test_pinned_replay_checks_only_its_registered_receipts_at_boundaries(tmp_path, monkeypatch):
    one = _revision(tmp_path / "one", b"one")
    two = _revision(tmp_path / "two", b"two")
    counts = []

    original = verify_module._unchanged

    def count(fd, revision):
        counts.append(revision)
        return original(fd, revision)

    monkeypatch.setattr(verify_module, "_unchanged", count)
    checked = []
    verify = two._verify_receipt

    def check_unregistered():
        checked.append(two)
        verify()

    monkeypatch.setattr(two, "_verify_receipt", check_unregistered)

    with verify_module.replay_verification([one, one]):
        one._verify_files()
        one._verify_files()
        two._verify_files()
    assert counts == [one, one]
    assert checked == [two]


def test_pinned_replay_rejects_a_changed_unread_file_before_publication(tmp_path):
    root = tmp_path / "rev"
    revision = _revision(root, b"payload", extra_files=("unused",))
    with (
        pytest.raises(RevisionVerificationError),
        verify_module.replay_verification([revision]),
    ):
        (root / "unused").write_bytes(b"changed")
        assert revision.read_bytes("data") == b"payload"


def test_pinned_replay_still_rejects_a_changed_file_on_read(tmp_path):
    root = tmp_path / "rev"
    revision = _revision(root, b"payload")
    with (
        pytest.raises(RevisionVerificationError, match="changed during replay"),
        verify_module.replay_verification([revision]),
    ):
        (root / "data").write_bytes(b"changed")
        with pytest.raises(RevisionVerificationError):
            revision.read_bytes("data")
        (root / "data").write_bytes(b"payload")


def test_pinned_replay_rejects_a_changed_and_restored_unread_file(tmp_path):
    root = tmp_path / "rev"
    revision = _revision(root, b"payload", extra_files=("unused",))
    with (
        pytest.raises(RevisionVerificationError, match="changed during replay"),
        verify_module.replay_verification([revision]),
    ):
        (root / "unused").write_bytes(b"changed")
        (root / "unused").write_bytes(b"payload")


def test_pinned_replay_does_not_leak_to_a_copied_context(tmp_path):
    from contextvars import copy_context

    root = tmp_path / "rev"
    revision = _revision(root, b"payload")
    with verify_module.replay_verification([revision]):
        context = copy_context()
    (root / "data").write_bytes(b"changed")
    with pytest.raises(RevisionVerificationError):
        context.run(revision._verify_files)


def test_pinned_replay_does_not_coalesce_forced_verification(tmp_path, monkeypatch):
    root = tmp_path / "rev"
    revision = _revision(root, b"payload", extra_files=("unused",))
    monkeypatch.setenv("JOSEPH_DAL_FULL_VERIFICATION", "1")
    with verify_module.replay_verification([revision]):
        (root / "unused").write_bytes(b"changed")
        with pytest.raises(RevisionVerificationError):
            revision._verify_files()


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
