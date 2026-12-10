from __future__ import annotations

import os
import subprocess
import sys

from test_batch_preflight import CELL, OTHER, _namespace, _publish
from test_batch_preflight import plugins as provider_plugins  # noqa: F401

from joseph_dal import _cache_store as store
from joseph_dal import cache_publication_hook, discover_batch_providers
from joseph_dal.verify import admit_receipt_file

NOW = 1_800_000_000
DAY = 86400


def setup_entry(tmp_path, request, cells=CELL):
    modules, _ = request.getfixturevalue("provider_plugins")
    cache = tmp_path / "cache"
    root = _publish(_namespace(cache, "preferred"), "preferred", {cells})
    registrations = discover_batch_providers(modules)
    record = admit_receipt_file(root, "receipt.json").record
    cache_publication_hook(registrations["preferred"], "daily", cache)(root, record)
    store._protected.clear()
    return root


def maintain(roots, now=NOW, limit=128 * 1000**3):
    return store.maintain_cache_root(roots[0].parent.parent, clock=lambda: now, limit=limit)


def access(root, timestamp):
    marker = root / ".dal-access"
    os.utime(marker, (timestamp, timestamp))


def test_expiry_boundary_and_receipt_fallback(tmp_path, request):
    root = setup_entry(tmp_path, request)
    (root / ".dal-access").unlink()
    os.utime(root / "receipt.json", (NOW - 30 * DAY, NOW - 30 * DAY))
    assert not maintain([root])
    assert maintain([root], now=NOW + 1)
    assert not root.exists()


def test_lru_protection_and_unindexed(tmp_path, request):
    old = setup_entry(tmp_path, request)
    newer = setup_entry(tmp_path, request, OTHER)
    unindexed = _publish(_namespace(tmp_path / "cache", "preferred"), "preferred", {CELL, OTHER})
    access(old, NOW - DAY)
    access(newer, NOW - 1)
    size_newer = sum(p.stat().st_size for p in newer.rglob("*") if p.is_file())
    assert maintain([old, newer], limit=size_newer)
    assert not old.exists() and newer.exists() and unindexed.exists()
    identity = newer.stat()
    store._protected.add((identity.st_dev, identity.st_ino))
    assert not maintain([newer], now=NOW + 31 * DAY, limit=0)
    assert newer.exists()


def test_admission_refresh_survives_other_process(tmp_path, request):
    root = setup_entry(tmp_path, request)
    access(root, NOW - 31 * DAY)
    script = "from pathlib import Path; from joseph_dal._cache_store import record_access; from joseph_dal.verify import admit_receipt_file; import sys; p=Path(sys.argv[1]); r=admit_receipt_file(p,'receipt.json'); record_access(p,r._root_identity,'receipt.json',r.record,now=float(sys.argv[2]))"
    subprocess.run([sys.executable, "-c", script, str(root), str(NOW)], check=True)
    assert not maintain([root], now=NOW + 29 * DAY)
    assert maintain([root], now=NOW + 31 * DAY)


def test_unknown_content_is_preserved(tmp_path, request):
    root = setup_entry(tmp_path, request)
    access(root, NOW - 31 * DAY)
    (root / "external").write_text("keep")
    assert not maintain([root])
    assert (root / "external").read_text() == "keep"


def test_batch_start_expires_and_reacquires(tmp_path, request):
    from joseph_dal import select_preflight

    root = setup_entry(tmp_path, request)
    access(root, 1)
    modules, calls = request.getfixturevalue("provider_plugins")
    calls.clear()
    select_preflight(
        {CELL},
        ["preferred"],
        discover_batch_providers(modules),
        work_dir=tmp_path / "run",
        cache_dir=tmp_path / "cache",
    )
    assert ("preferred", frozenset({CELL})) in calls
    assert root.exists()


def test_access_change_during_retirement_is_not_deleted(tmp_path, request, monkeypatch):
    root = setup_entry(tmp_path, request)
    access(root, NOW - 31 * DAY)
    original = store._retire_lifecycle

    def refresh(path, *args, **kwargs):
        access(path, NOW)
        return original(path, *args, **kwargs)

    monkeypatch.setattr(store, "_retire_lifecycle", refresh)
    assert not maintain([root])
    assert root.exists()


def test_publication_runs_maintenance_without_namespace_rebuild(tmp_path, request, monkeypatch):
    import shutil

    from joseph_dal import batch, publish_revision, select_preflight

    modules, _ = request.getfixturevalue("provider_plugins")
    cache = tmp_path / "cache"
    namespace = _namespace(cache, "preferred")
    old = _publish(namespace, "preferred", {CELL})
    registrations = discover_batch_providers(modules)
    hook = cache_publication_hook(registrations["preferred"], "daily", cache)
    hook(old, admit_receipt_file(old, "receipt.json").record)
    select_preflight(
        {CELL}, ["preferred"], registrations, work_dir=tmp_path / "run", cache_dir=cache
    )
    store._protected.clear()
    access(old, 1)
    source = _publish(tmp_path / "source", "preferred", {OTHER})
    record = admit_receipt_file(source, "receipt.json").record

    class Exporter:
        def export(self, capability, window, out_dir):
            shutil.copyfile(source / "data", out_dir / "data")
            return record

    root = namespace / "new"
    pin = publish_revision(Exporter(), "daily", None, root, receipt_name="receipt.json")
    original = batch.maintain_cache_root
    sweeps = []

    def counted(path):
        sweeps.append(path)
        return original(path)

    monkeypatch.setattr(batch, "maintain_cache_root", counted)
    hook(root, pin)
    assert not old.exists() and root.exists()
    assert sweeps == [cache]


def test_unrecognized_access_marker_is_preserved(tmp_path, request):
    import pytest

    from joseph_dal import DalHostError

    root = setup_entry(tmp_path, request)
    marker = root / ".dal-access"
    marker.write_text("external")
    revision = admit_receipt_file(root, "receipt.json")
    with pytest.raises(DalHostError, match="unrecognized cache access marker"):
        store.record_access(root, revision._root_identity, "receipt.json", revision.record, now=NOW)
    assert marker.read_text() == "external"
    assert not maintain([root], now=NOW + 100 * DAY, limit=0)
    assert root.exists()


def test_access_marker_write_failure_can_retry(tmp_path, request, monkeypatch):
    import pytest

    root = setup_entry(tmp_path, request)
    (root / ".dal-access").unlink()
    revision = admit_receipt_file(root, "receipt.json")
    original = store.os.fsync
    calls = []

    def fail_once(fd):
        if not calls:
            calls.append(True)
            raise OSError("injected")
        return original(fd)

    monkeypatch.setattr(store.os, "fsync", fail_once)
    with pytest.raises(OSError, match="injected"):
        store.record_access(root, revision._root_identity, "receipt.json", revision.record, now=NOW)
    assert not (root / ".dal-access").exists()
    assert store.record_access(
        root, revision._root_identity, "receipt.json", revision.record, now=NOW
    )


def test_maintenance_under_limit_does_not_enumerate_payload_files(tmp_path, request, monkeypatch):
    root = setup_entry(tmp_path, request)
    access(root, NOW - DAY)

    def no_walk(*args, **kwargs):
        raise AssertionError("warm maintenance enumerated payload files")

    monkeypatch.setattr(store.os, "walk", no_walk)
    assert not maintain([root])
    assert root.exists()


def test_root_wide_limit_includes_prior_process_and_preserves_unindexed(tmp_path, request):
    from joseph_api import RevisionRecord

    cache = tmp_path / "cache"
    protected = setup_entry(tmp_path, request)
    protected_revision = admit_receipt_file(protected, "receipt.json")
    store.record_access(
        protected,
        protected_revision._root_identity,
        "receipt.json",
        protected_revision.record,
        now=NOW,
    )
    namespace = _namespace(cache, "secondary")
    older = _publish(namespace, "secondary", {OTHER})
    original = admit_receipt_file(older, "receipt.json").record
    fields = original.model_dump()
    fields["capability_id"] = "another-capability"
    fields["content_digest"] = RevisionRecord.compute_content_digest(
        fields["capability_id"], original.schema_version, original.source, original.files
    )
    replacement = RevisionRecord.model_validate(fields)
    (older / "receipt.json").write_text(replacement.to_json())
    script = (
        "from pathlib import Path; import sys; "
        "from joseph_dal.verify import admit_receipt_file; "
        "from joseph_dal._cache_store import mark_managed, record_access; "
        "p=Path(sys.argv[1]); r=admit_receipt_file(p,'receipt.json'); "
        "mark_managed(p,'receipt.json',r.record,r._root_identity); "
        "record_access(p,r._root_identity,'receipt.json',r.record,now=float(sys.argv[2]))"
    )
    subprocess.run([sys.executable, "-c", script, str(older), str(NOW - DAY)], check=True)
    unindexed = _publish(namespace, "secondary", {CELL})
    protected_size = sum(p.stat().st_size for p in protected.rglob("*") if p.is_file())
    older_size = sum(p.stat().st_size for p in older.rglob("*") if p.is_file())
    assert store.maintain_cache_root(
        cache, clock=lambda: NOW, limit=max(protected_size, older_size)
    )
    assert not older.exists()
    assert protected.exists() and unindexed.exists()


def test_root_wide_ignores_unsafe_markers_and_symlink_namespaces(tmp_path, request):
    import json
    import shutil

    root = setup_entry(tmp_path, request)
    cache = tmp_path / "cache"
    marker = root / ".dal-managed.json"
    data = json.loads(marker.read_text())
    data["receipt"] = "../outside"
    marker.write_text(json.dumps(data))
    access(root, NOW - 31 * DAY)
    outside = tmp_path / "outside"
    shutil.copytree(root.parent, outside)
    link = _namespace(cache, "third")
    link.symlink_to(outside, target_is_directory=True)
    assert not store.maintain_cache_root(cache, clock=lambda: NOW, limit=0)
    assert root.exists() and link.is_symlink() and (outside / root.name).exists()


def test_root_wide_ignores_entry_refreshed_during_sweep(tmp_path, request, monkeypatch):
    root = setup_entry(tmp_path, request)
    access(root, NOW - 31 * DAY)
    retire = store._retire_lifecycle

    def refresh(path, *args, **kwargs):
        access(root, NOW)
        return retire(path, *args, **kwargs)

    monkeypatch.setattr(store, "_retire_lifecycle", refresh)
    assert not store.maintain_cache_root(tmp_path / "cache", clock=lambda: NOW)
    assert root.exists()


def test_root_wide_preserves_entry_if_cache_root_is_replaced(tmp_path, request, monkeypatch):
    root = setup_entry(tmp_path, request)
    access(root, NOW - 31 * DAY)
    cache = tmp_path / "cache"
    saved = tmp_path / "moved-cache"
    retire = store._retire_lifecycle

    def replace_root(path, *args, **kwargs):
        cache.rename(saved)
        cache.mkdir()
        return retire(path, *args, **kwargs)

    monkeypatch.setattr(store, "_retire_lifecycle", replace_root)
    assert not store.maintain_cache_root(cache, clock=lambda: NOW)
    assert (saved / root.parent.name / root.name).exists()


def test_root_wide_sweeps_are_serialized(tmp_path, request, monkeypatch):
    from concurrent.futures import ThreadPoolExecutor
    from threading import Event

    root = setup_entry(tmp_path, request)
    access(root, NOW - DAY)
    entered = Event()
    second_entered = Event()
    release = Event()
    original = store._candidate_state
    calls = []

    def gated(*args):
        calls.append(1)
        if len(calls) == 1:
            entered.set()
            assert release.wait(2)
        else:
            second_entered.set()
        return original(*args)

    monkeypatch.setattr(store, "_candidate_state", gated)
    with ThreadPoolExecutor(max_workers=2) as executor:
        first = executor.submit(store.maintain_cache_root, tmp_path / "cache", clock=lambda: NOW)
        assert entered.wait(2)
        second = executor.submit(store.maintain_cache_root, tmp_path / "cache", clock=lambda: NOW)
        try:
            assert not second_entered.wait(0.1)
        finally:
            release.set()
        assert not first.result(timeout=2)
        assert not second.result(timeout=2)
    assert second_entered.is_set()


def test_valid_in_place_replacement_is_not_retired_after_subsequent_read(tmp_path, request):
    import shutil

    from joseph_dal import select_preflight

    root = setup_entry(tmp_path, request)
    original = admit_receipt_file(root, "receipt.json").record
    proof = (root / ".dal-receipt-proof").read_bytes()
    replacement = _publish(tmp_path / "outside", "preferred", {OTHER})
    new_record = admit_receipt_file(replacement, "receipt.json").record
    assert original.content_digest != new_record.content_digest
    identity = root.stat().st_ino
    shutil.copyfile(replacement / "data", root / "data")
    shutil.copyfile(replacement / "receipt.json", root / "receipt.json")
    assert root.stat().st_ino == identity
    assert admit_receipt_file(root, "receipt.json").record == new_record
    assert not maintain([root], limit=0)
    modules, _ = request.getfixturevalue("provider_plugins")
    _, result = select_preflight(
        {OTHER},
        ["preferred"],
        discover_batch_providers(modules),
        work_dir=tmp_path / "run",
        cache_dir=tmp_path / "cache",
    )
    assert result.revisions[0].revision.record == new_record
    store._protected.clear()
    assert not maintain([root], limit=0)
    assert root.is_dir() and (root / ".dal-receipt-proof").read_bytes() == proof


def test_legacy_owner_requires_verified_publication_for_retirement(tmp_path, request):
    from joseph_dal import select_preflight

    root = setup_entry(tmp_path, request)
    (root / ".dal-receipt-proof").unlink()
    access(root, NOW - 31 * DAY)
    assert not maintain([root], limit=0)
    modules, _ = request.getfixturevalue("provider_plugins")
    registrations = discover_batch_providers(modules)
    _, result = select_preflight(
        {CELL},
        ["preferred"],
        registrations,
        work_dir=tmp_path / "run",
        cache_dir=tmp_path / "cache",
    )
    assert result.revisions[0].revision.record == admit_receipt_file(root, "receipt.json").record
    record = admit_receipt_file(root, "receipt.json").record
    cache_publication_hook(registrations["preferred"], "daily", tmp_path / "cache")(root, record)
    _, warm = select_preflight(
        {CELL},
        ["preferred"],
        registrations,
        work_dir=tmp_path / "again",
        cache_dir=tmp_path / "cache",
    )
    assert warm.manifest["host_counters"]["index_entries_read"] == 0
    store._protected.clear()
    assert maintain([root], now=NOW + 31 * DAY, limit=0)
    assert not root.exists()


def test_existing_unrecognized_receipt_proof_is_never_overwritten(tmp_path, request):
    import pytest

    from joseph_dal import DalHostError

    root = setup_entry(tmp_path, request)
    proof = root / ".dal-receipt-proof"
    proof.write_bytes(b"external")
    modules, _ = request.getfixturevalue("provider_plugins")
    registrations = discover_batch_providers(modules)
    record = admit_receipt_file(root, "receipt.json").record
    with pytest.raises(DalHostError, match="unrecognized cache receipt proof marker"):
        cache_publication_hook(registrations["preferred"], "daily", tmp_path / "cache")(
            root, record
        )
    assert proof.read_bytes() == b"external"
    assert not maintain([root], limit=0)


def test_receipt_proof_install_failure_is_retryable(tmp_path, request, monkeypatch):
    import pytest

    modules, _ = request.getfixturevalue("provider_plugins")
    cache = tmp_path / "cache"
    root = _publish(_namespace(cache, "preferred"), "preferred", {CELL})
    record = admit_receipt_file(root, "receipt.json").record
    registrations = discover_batch_providers(modules)
    hook = cache_publication_hook(registrations["preferred"], "daily", cache)
    original = store.os.link
    failures = []

    def fail_proof(source, destination, **kwargs):
        if destination == ".dal-receipt-proof" and not failures:
            failures.append(True)
            raise OSError("injected proof failure")
        return original(source, destination, **kwargs)

    monkeypatch.setattr(store.os, "link", fail_proof)
    with pytest.raises(OSError, match="injected proof failure"):
        hook(root, record)
    assert (root / ".dal-managed.json").exists()
    assert not (root / ".dal-receipt-proof").exists()
    assert not list(root.glob(".dal-managed-*.tmp"))
    hook(root, record)
    assert (root / ".dal-receipt-proof").is_file()


def test_publication_rejects_receipt_changed_after_admission(tmp_path, request, monkeypatch):
    import json

    import pytest

    from joseph_dal import DalHostError

    modules, _ = request.getfixturevalue("provider_plugins")
    cache = tmp_path / "cache"
    root = _publish(_namespace(cache, "preferred"), "preferred", {CELL})
    record = admit_receipt_file(root, "receipt.json").record
    provider = modules[0].DAL_PROVIDERS["preferred"]

    def changed(_revision):
        receipt = root / "receipt.json"
        receipt.write_text(json.dumps(json.loads(receipt.read_text()), indent=2))
        return True

    monkeypatch.setattr(provider, "compatible", staticmethod(changed))
    registrations = discover_batch_providers(modules)
    with pytest.raises(DalHostError, match="receipt changed"):
        cache_publication_hook(registrations["preferred"], "daily", cache)(root, record)
    assert not (root / ".dal-receipt-proof").exists()
