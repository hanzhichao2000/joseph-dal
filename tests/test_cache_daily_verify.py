from __future__ import annotations

import fcntl
import hashlib
import json
import os
import subprocess
import sys
import time
from datetime import date, timedelta
from types import ModuleType

import pytest
from joseph_api import RevisionRecord
from test_batch_preflight import CELL, OTHER, _namespace, _publish
from test_batch_preflight import plugins as provider_plugins  # noqa: F401
from test_partitioned import JAN_31, STAMP, _batch
from test_partitioned import _publish as publish_partitioned
from test_partitioned import overlap_cache as partitioned_cache  # noqa: F401

from joseph_dal import (
    DalHostError,
    cache_publication_hook,
    discover_batch_providers,
    select_preflight,
    verify,
)
from joseph_dal import _cache_store as store
from joseph_dal.coverage import CoverageCell
from joseph_dal.exceptions import RevisionVerificationError
from joseph_dal.streaming import open_stream
from joseph_dal.verify import (
    _AdmissionMemo,
    _admit_receipt_file,
    admit_receipt_file,
    count_admissions,
    count_hash_bytes,
)

TODAY = date(2026, 12, 10)
TOMORROW = TODAY + timedelta(days=1)
NOW = 1_800_000_000
DAY = 86400
FIELDS = ("size", "mtime_ns", "ctime_ns", "inode", "device")


@pytest.fixture(autouse=True)
def machine_day(monkeypatch):
    monkeypatch.setattr(verify, "_local_date", lambda: TODAY)
    monkeypatch.delenv("JOSEPH_DAL_FULL_VERIFICATION", raising=False)
    store._protected.clear()
    yield
    store._protected.clear()


def managed(tmp_path, request, cells=CELL):
    """Publish one entry the way acquisition does: through the verified publication hook."""
    modules, _ = request.getfixturevalue("provider_plugins")
    cache = tmp_path / "cache"
    root = _publish(_namespace(cache, "preferred"), "preferred", {cells})
    registrations = discover_batch_providers(modules)
    record = admit_receipt_file(root, "receipt.json").record
    cache_publication_hook(registrations["preferred"], "daily", cache)(root, record)
    store._protected.clear()
    return root, cache, modules


def admit(root, memo=None):
    """Admit as a cache candidate. A missing memo stands for a process that has no evidence."""
    with count_hash_bytes() as hashed, count_admissions() as attempts:
        reader = _admit_receipt_file(
            root, "receipt.json", None, _AdmissionMemo() if memo is None else memo
        )
    return attempts[0], hashed[0], reader


def size(root):
    return (root / "data").stat().st_size


def recorded(root):
    return json.loads((root / ".dal-verified").read_bytes().split(b"\n", 1)[1])


def rewrite(root, payload):
    (root / ".dal-verified").write_bytes(store._VERIFIED_MAGIC + json.dumps(payload).encode())


def select(tmp_path, cache, modules, name):
    """Run one batch selection with its own registrations, as a separate session would."""
    _, result = select_preflight(
        {CELL},
        ["preferred"],
        discover_batch_providers(modules),
        work_dir=tmp_path / name,
        cache_dir=cache,
    )
    return result


def tick():
    """Let the kernel's coarse file clock advance so a metadata change is observable."""
    time.sleep(0.03)


def test_same_day_admission_hashes_nothing_and_returns_the_first_result(tmp_path, request):
    root, _, _ = managed(tmp_path, request)
    attempts, hashed, first = admit(root)
    assert (attempts, hashed) == (1, size(root))
    info = (root / "data").stat()
    assert recorded(root) == {
        "version": 1,
        "receipt": hashlib.sha256((root / "receipt.json").read_bytes()).hexdigest(),
        "day": TODAY.isoformat(),
        "files": [
            ["data", info.st_size, info.st_mtime_ns, info.st_ctime_ns, info.st_ino, info.st_dev]
        ],
    }
    attempts, hashed, second = admit(root)
    assert (attempts, hashed) == (0, 0)
    assert second.record == first.record
    assert second._identities == first._identities
    assert second._signatures == first._signatures
    assert second.read_bytes("data") == first.read_bytes("data") == (root / "data").read_bytes()


def test_new_day_hashes_again_in_a_new_or_the_same_process(tmp_path, request, monkeypatch):
    root, _, _ = managed(tmp_path, request)
    memo = _AdmissionMemo()
    assert admit(root, memo)[:2] == (1, size(root))
    assert admit(root, memo)[:2] == (0, 0)
    monkeypatch.setattr(verify, "_local_date", lambda: TOMORROW)
    assert admit(root, memo)[:2] == (1, size(root))
    assert admit(root)[:2] == (0, 0)


def test_record_is_read_by_another_process(tmp_path, request):
    root, _, _ = managed(tmp_path, request)
    admit(root)
    script = """
import sys
from datetime import date
from pathlib import Path
from joseph_dal import verify
from joseph_dal.verify import _AdmissionMemo, _admit_receipt_file, count_hash_bytes
verify._local_date = lambda: date.fromisoformat(sys.argv[2])
with count_hash_bytes() as hashed:
    _admit_receipt_file(Path(sys.argv[1]), "receipt.json", None, _AdmissionMemo())
print(hashed[0])
"""

    def hashed_in_process(day):
        return int(
            subprocess.run(
                [sys.executable, "-c", script, str(root), day],
                check=True,
                capture_output=True,
                text=True,
            ).stdout
        )

    assert hashed_in_process(TODAY.isoformat()) == 0
    assert hashed_in_process(TOMORROW.isoformat()) == size(root)
    assert hashed_in_process(TOMORROW.isoformat()) == 0


def test_missing_record_verifies_in_full(tmp_path, request):
    root, _, _ = managed(tmp_path, request)
    assert not (root / ".dal-verified").exists()
    assert admit(root)[:2] == (1, size(root))
    (root / ".dal-verified").unlink()
    assert admit(root)[:2] == (1, size(root))
    assert admit(root)[:2] == (0, 0)


@pytest.mark.parametrize(
    "damage",
    [
        "truncated",
        "version",
        "extra-key",
        "missing-key",
        "other-day",
        "other-receipt",
        "missing-file",
        "duplicate-file",
        "bool",
        "float",
    ],
)
def test_unusable_record_verifies_in_full(tmp_path, request, damage):
    root, _, _ = managed(tmp_path, request)
    admit(root)
    payload = recorded(root)
    if damage == "truncated":
        (root / ".dal-verified").write_bytes(store._VERIFIED_MAGIC + b'{"version":1,"rece')
    else:
        if damage == "version":
            payload["version"] = 2
        elif damage == "extra-key":
            payload["extra"] = None
        elif damage == "missing-key":
            del payload["files"]
        elif damage == "other-day":
            payload["day"] = TOMORROW.isoformat()
        elif damage == "other-receipt":
            payload["receipt"] = "0" * 64
        elif damage == "missing-file":
            payload["files"] = []
        elif damage == "duplicate-file":
            payload["files"] *= 2
        elif damage == "bool":
            payload["files"][0][1] = True
        elif damage == "float":
            payload["files"][0][1] = 1.5
        rewrite(root, payload)
    assert admit(root)[:2] == (1, size(root))
    assert admit(root)[:2] == (0, 0)


def test_foreign_record_is_neither_used_nor_replaced(tmp_path, request):
    root, cache, _ = managed(tmp_path, request)
    (root / ".dal-verified").write_bytes(b"external")
    assert admit(root)[:2] == (1, size(root))
    assert admit(root)[:2] == (1, size(root))
    assert (root / ".dal-verified").read_bytes() == b"external"
    os.utime(root / ".dal-access", (NOW - 31 * DAY,) * 2)
    assert not store.maintain_cache_root(cache, clock=lambda: NOW)
    assert root.exists()


def test_unmanaged_entry_has_no_record_and_is_always_verified(tmp_path, request):
    request.getfixturevalue("provider_plugins")
    cache = tmp_path / "cache"
    root = _publish(_namespace(cache, "preferred"), "preferred", {CELL})
    assert admit(root)[:2] == (1, size(root))
    assert admit(root)[:2] == (1, size(root))
    assert not (root / ".dal-verified").exists()


def test_record_does_not_cover_an_entry_that_lost_its_ownership_marker(tmp_path, request):
    root, _, _ = managed(tmp_path, request)
    admit(root)
    # Only a managed entry may skip: the record alone is not evidence of ownership.
    (root / ".dal-managed.json").unlink()
    assert (root / ".dal-verified").is_file()
    assert admit(root)[:2] == (1, size(root))
    assert admit(root)[:2] == (1, size(root))


def test_non_regular_file_is_never_admitted_by_identity(tmp_path, request):
    root, _, _ = managed(tmp_path, request)
    admit(root)
    os.mkfifo(root / "fifo")
    os.replace(root / "fifo", root / "data")
    info = (root / "data").stat()
    payload = recorded(root)
    payload["files"][0][1:] = [
        info.st_size,
        info.st_mtime_ns,
        info.st_ctime_ns,
        info.st_ino,
        info.st_dev,
    ]
    rewrite(root, payload)
    with pytest.raises(RevisionVerificationError, match="invalid file"):
        admit(root)


@pytest.mark.parametrize("field", FIELDS)
def test_changed_identity_verifies_in_full(tmp_path, request, field):
    root, _, _ = managed(tmp_path, request)
    admit(root)
    payload = recorded(root)
    payload["files"][0][1 + FIELDS.index(field)] += 1
    rewrite(root, payload)
    assert admit(root)[:2] == (1, size(root))
    assert root.is_dir()
    assert admit(root)[:2] == (0, 0)


@pytest.mark.parametrize("field", FIELDS)
def test_changed_identity_with_mismatching_content_is_retired(tmp_path, request, field):
    root, _, _ = managed(tmp_path, request)
    admit(root)
    data = root / "data"
    data.write_bytes(b"!" * size(root))
    info = data.stat()
    row = [info.st_size, info.st_mtime_ns, info.st_ctime_ns, info.st_ino, info.st_dev]
    # Exactly one recorded field no longer describes the file.
    row[FIELDS.index(field)] += 1
    payload = recorded(root)
    payload["files"][0][1:] = row
    rewrite(root, payload)
    with pytest.raises(RevisionVerificationError, match="size or digest mismatch"):
        admit(root)
    assert store.retire_corrupt(root, "receipt.json", "preferred", "1", "daily")
    assert not root.exists()


def test_real_file_changes_are_verified_again(tmp_path, request):
    root, _, _ = managed(tmp_path, request)
    admit(root)
    path = root / "data"
    content = path.read_bytes()
    before = path.stat()
    # Modification time only: the content still matches, so the entry stays usable.
    tick()
    os.utime(path, ns=(before.st_atime_ns, before.st_mtime_ns + 1_000_000_000))
    assert admit(root)[:2] == (1, size(root))
    # Change time, moved by a permission change that no writer can avoid recording.
    tick()
    os.chmod(path, before.st_mode & ~0o222)
    assert path.stat().st_ctime_ns != recorded(root)["files"][0][3]
    assert admit(root)[:2] == (1, size(root))
    os.chmod(path, before.st_mode)
    # Inode: identical bytes in a new file with the same size and modification time.
    tick()
    state = path.stat()
    replacement = tmp_path / "replacement"
    replacement.write_bytes(content)
    os.chmod(replacement, state.st_mode)
    os.utime(replacement, ns=(state.st_atime_ns, state.st_mtime_ns))
    os.replace(replacement, path)
    assert path.stat().st_ino != state.st_ino
    assert path.stat().st_size == state.st_size and path.stat().st_mtime_ns == state.st_mtime_ns
    assert admit(root)[:2] == (1, size(root))
    assert admit(root)[:2] == (0, 0)


def test_record_never_covers_a_replaced_receipt(tmp_path, request):
    root, _, _ = managed(tmp_path, request)
    admit(root)
    original = admit_receipt_file(root, "receipt.json").record
    files = (original.files[0].model_copy(update={"digest": "0" * 64}),)
    forged = original.model_copy(
        update={
            "files": files,
            "content_digest": RevisionRecord.compute_content_digest(
                original.capability_id, original.schema_version, original.source, files
            ),
        }
    )
    (root / "receipt.json").write_text(forged.to_json())
    with pytest.raises(RevisionVerificationError, match="size or digest mismatch"):
        admit(root)


def test_reserialized_receipt_is_verified_again(tmp_path, request):
    root, _, _ = managed(tmp_path, request)
    first = admit(root)[2].record
    receipt = root / "receipt.json"
    receipt.write_text(json.dumps(json.loads(receipt.read_text()), indent=2))
    attempts, hashed, reader = admit(root)
    assert (attempts, hashed) == (1, size(root))
    assert reader.record == first
    assert admit(root)[:2] == (0, 0)


def test_skipped_admission_still_enforces_the_pin(tmp_path, request):
    root, _, _ = managed(tmp_path, request)
    pin = admit(root)[2].record
    with count_hash_bytes() as hashed:
        reader = _admit_receipt_file(root, "receipt.json", pin, _AdmissionMemo())
    assert hashed[0] == 0 and reader.record == pin
    for field in ("capability_id", "schema_version", "source", "revision_id", "content_digest"):
        with pytest.raises(RevisionVerificationError):
            _admit_receipt_file(
                root, "receipt.json", pin.model_copy(update={field: "different"}), _AdmissionMemo()
            )


def test_busy_entry_admits_without_a_record(tmp_path, request):
    root, _, _ = managed(tmp_path, request)
    holder = os.open(root, os.O_RDONLY | os.O_DIRECTORY)
    try:
        fcntl.flock(holder, fcntl.LOCK_EX)
        assert admit(root)[:2] == (1, size(root))
        assert not (root / ".dal-verified").exists()
    finally:
        os.close(holder)
    assert admit(root)[:2] == (1, size(root))
    assert admit(root)[:2] == (0, 0)


def test_full_verification_mode_hashes_on_every_use(tmp_path, request, monkeypatch):
    root, _, _ = managed(tmp_path, request)
    monkeypatch.setenv("JOSEPH_DAL_FULL_VERIFICATION", "1")
    memo = _AdmissionMemo()
    assert admit(root, memo)[:2] == (1, size(root))
    assert admit(root, memo)[:2] == (1, size(root))
    assert not (root / ".dal-verified").exists()
    monkeypatch.setenv("JOSEPH_DAL_FULL_VERIFICATION", "0")
    assert admit(root)[:2] == (1, size(root))
    assert admit(root)[:2] == (0, 0)
    monkeypatch.setenv("JOSEPH_DAL_FULL_VERIFICATION", "1")
    assert admit(root)[:2] == (1, size(root))
    monkeypatch.setenv("JOSEPH_DAL_FULL_VERIFICATION", "")
    assert admit(root)[:2] == (0, 0)


@pytest.mark.parametrize("value", ["yes", "true", "2", "01", " 1"])
def test_mistyped_full_verification_switch_is_refused(tmp_path, request, monkeypatch, value):
    root, _, _ = managed(tmp_path, request)
    monkeypatch.setenv("JOSEPH_DAL_FULL_VERIFICATION", value)
    with pytest.raises(DalHostError, match="JOSEPH_DAL_FULL_VERIFICATION must be 0 or 1"):
        admit(root)
    assert not (root / ".dal-verified").exists()


def test_batch_selection_verifies_once_per_machine_day(tmp_path, request, monkeypatch):
    root, cache, modules = managed(tmp_path, request)
    first = select(tmp_path, cache, modules, "first")
    assert first.manifest["host_counters"]["admissions"] == 1
    assert first.manifest["host_counters"]["hash_bytes_admission"] == size(root)
    second = select(tmp_path, cache, modules, "second")
    assert second.manifest["host_counters"]["admissions"] == 0
    assert second.manifest["host_counters"]["hash_bytes_admission"] == 0
    assert second.manifest["revisions"] == first.manifest["revisions"]
    monkeypatch.setattr(verify, "_local_date", lambda: TOMORROW)
    third = select(tmp_path, cache, modules, "third")
    assert third.manifest["host_counters"]["admissions"] == 1
    assert third.manifest["host_counters"]["hash_bytes_admission"] == size(root)
    assert third.manifest["revisions"] == first.manifest["revisions"]


def test_full_verification_mode_hashes_in_a_later_session(tmp_path, request, monkeypatch):
    root, cache, modules = managed(tmp_path, request)
    select(tmp_path, cache, modules, "recorded")
    before = (root / ".dal-verified").read_bytes()
    monkeypatch.setenv("JOSEPH_DAL_FULL_VERIFICATION", "1")
    strict = select(tmp_path, cache, modules, "strict")
    assert strict.manifest["host_counters"]["admissions"] == 1
    assert strict.manifest["host_counters"]["hash_bytes_admission"] == size(root)
    # The mode reads no record and leaves the one on disk untouched.
    assert (root / ".dal-verified").read_bytes() == before


def test_selection_reverifies_and_retires_a_changed_entry(tmp_path, request):
    root, cache, modules = managed(tmp_path, request)
    select(tmp_path, cache, modules, "first")
    assert (root / ".dal-verified").is_file()
    data = root / "data"
    content = data.read_bytes()
    identity = root.stat()
    tick()
    data.write_bytes(b"!" * len(content))
    _, calls = request.getfixturevalue("provider_plugins")
    calls.clear()
    result = select(tmp_path, cache, modules, "second")
    # The entry was retired, then acquired again under the same name.
    assert (root.stat().st_dev, root.stat().st_ino) != (identity.st_dev, identity.st_ino)
    assert data.read_bytes() == content
    assert ("preferred", frozenset({CELL})) in calls
    assert result.manifest["status"] == "success"
    # One full attempt for the changed entry and one for its acquired replacement.
    assert result.manifest["host_counters"]["admissions"] == 2


def test_selection_reverifies_a_replaced_file_and_keeps_a_valid_entry(tmp_path, request):
    root, cache, modules = managed(tmp_path, request)
    first = select(tmp_path, cache, modules, "first")
    data = root / "data"
    content, before = data.read_bytes(), data.stat()
    replacement = tmp_path / "replacement"
    replacement.write_bytes(content)
    os.utime(replacement, ns=(before.st_atime_ns, before.st_mtime_ns))
    os.replace(replacement, data)
    assert data.stat().st_ino != before.st_ino
    second = select(tmp_path, cache, modules, "second")
    assert second.manifest["host_counters"]["admissions"] == 1
    assert second.manifest["host_counters"]["hash_bytes_admission"] == len(content)
    assert second.manifest["revisions"] == first.manifest["revisions"]
    assert select(tmp_path, cache, modules, "third").manifest["host_counters"]["admissions"] == 0


def test_verification_record_keeps_the_recorded_last_access(tmp_path, request):
    root, cache, _ = managed(tmp_path, request)
    marker = root / ".dal-access"
    os.utime(marker, (NOW - 31 * DAY,) * 2)
    before = marker.stat()
    assert admit(root)[0] == 1
    after = marker.stat()
    assert (after.st_ino, after.st_size, after.st_mtime_ns) == (
        before.st_ino,
        before.st_size,
        before.st_mtime_ns,
    )
    assert marker.read_bytes() == store._ACCESS_MAGIC
    # A candidate that was only verified, not selected, is still idle.
    assert store.maintain_cache_root(cache, clock=lambda: NOW)
    assert not root.exists()


def test_maintenance_evicts_by_last_access_with_records_present(tmp_path, request):
    older, cache, _ = managed(tmp_path, request)
    newer, _, _ = managed(tmp_path, request, OTHER)
    assert admit(older)[0] == admit(newer)[0] == 1
    os.utime(older / ".dal-access", (NOW - DAY,) * 2)
    os.utime(newer / ".dal-access", (NOW - 1,) * 2)
    keep = sum(path.stat().st_size for path in newer.rglob("*") if path.is_file())
    assert store.maintain_cache_root(cache, clock=lambda: NOW, limit=keep)
    assert not older.exists() and newer.exists()
    assert (newer / ".dal-verified").is_file()


def test_partitioned_entry_skips_hashing_and_parses_its_manifest_lazily(request):
    namespace, provider, preflight, _, _ = request.getfixturevalue("partitioned_cache")
    root, left = publish_partitioned(namespace, _batch((JAN_31, "A", STAMP, 1)), name="a")
    module = ModuleType("fixture_plugin")
    module.DAL_PROVIDERS = {"fixture": provider}
    registration = discover_batch_providers((module,))["fixture"]
    cache_publication_hook(registration, "bars", namespace.parent)(root, left)
    store._protected.clear()
    scope = frozenset({CoverageCell("bars", JAN_31, "A")})
    first = preflight(provider, scope, trusted={"fixture": provider})
    assert first.manifest["host_counters"]["admissions"] == 1
    # Every file is hashed exactly once: the manifest read inside the admission
    # checks identity instead of hashing again.
    assert first.manifest["host_counters"]["hash_bytes_admission"] >= sum(
        entry.size for entry in left.files
    )
    second = preflight(provider, scope, trusted={"fixture": provider})
    assert second.manifest["host_counters"]["admissions"] == 0
    assert second.manifest["host_counters"]["hash_bytes_admission"] == 0
    assert second.revisions[0].revision.record == left
    cursor = open_stream(second.revisions, "bars")
    try:
        assert cursor.next() == 1
        assert cursor.peek() is None
    finally:
        cursor.close()
