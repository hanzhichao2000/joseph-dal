from __future__ import annotations

import os
import shutil
from pathlib import Path

import pytest
from test_batch_preflight import CELL, OTHER, _namespace, _publish
from test_batch_preflight import plugins as provider_plugins  # noqa: F401

from joseph_dal import (
    DalHostError,
    cache_publication_hook,
    discover_batch_providers,
    publish_revision,
    select_preflight,
)
from joseph_dal._cache_store import retire_corrupt
from joseph_dal.verify import admit_receipt_file


@pytest.fixture
def managed(tmp_path, request):
    modules, _ = request.getfixturevalue("provider_plugins")
    namespace = _namespace(tmp_path / "cache", "preferred")
    root = _publish(namespace, "preferred", {CELL})
    registrations = discover_batch_providers(modules)
    record = admit_receipt_file(root, "receipt.json").record
    hook = cache_publication_hook(registrations["preferred"], "daily", tmp_path / "cache")
    hook(root, record)
    return root, hook, record


def retire(root):
    return retire_corrupt(root, "receipt.json", "preferred", "1", "daily")


def test_valid_managed_entry_is_not_retired(managed):
    root, hook, record = managed
    hook(root, record)
    assert not retire(root)
    assert root.is_dir()


def test_marker_write_failure_is_retryable(tmp_path, request, monkeypatch):
    from joseph_dal import _cache_store

    modules, _ = request.getfixturevalue("provider_plugins")
    cache = tmp_path / "cache"
    root = _publish(_namespace(cache, "preferred"), "preferred", {CELL})
    record = admit_receipt_file(root, "receipt.json").record
    registrations = discover_batch_providers(modules)
    hook = cache_publication_hook(registrations["preferred"], "daily", cache)
    original = _cache_store.os.fsync
    calls = []

    def fail_once(fd):
        if not calls:
            calls.append(True)
            raise OSError("injected write failure")
        return original(fd)

    monkeypatch.setattr(_cache_store.os, "fsync", fail_once)
    with pytest.raises(OSError, match="injected"):
        hook(root, record)
    assert not (root / ".dal-managed.json").exists()
    assert not list(root.glob(".dal-managed-*.tmp"))
    hook(root, record)
    hook(root, record)
    assert (root / ".dal-managed.json").is_file()


def test_concurrent_marker_install_and_unknown_marker(tmp_path, request):
    from concurrent.futures import ThreadPoolExecutor

    modules, _ = request.getfixturevalue("provider_plugins")
    cache = tmp_path / "cache"
    namespace = _namespace(cache, "preferred")
    root = _publish(namespace, "preferred", {CELL})
    record = admit_receipt_file(root, "receipt.json").record
    registrations = discover_batch_providers(modules)
    hook = cache_publication_hook(registrations["preferred"], "daily", cache)
    with ThreadPoolExecutor(max_workers=4) as pool:
        list(pool.map(lambda _: hook(root, record), range(8)))
    assert not list(root.glob(".dal-managed-*.tmp"))
    unknown = _publish(namespace, "preferred", {OTHER})
    marker = unknown / ".dal-managed.json"
    marker.write_text("unknown")
    unknown_record = admit_receipt_file(unknown, "receipt.json").record
    with pytest.raises(DalHostError, match="unrecognized cache ownership marker"):
        hook(unknown, unknown_record)
    assert marker.read_text() == "unknown"


@pytest.mark.parametrize("change", ["receipt", "missing", "payload"])
def test_corrupt_managed_entry_is_retired(managed, change):
    root, _, _ = managed
    if change == "receipt":
        (root / "receipt.json").write_text("invalid")
    elif change == "missing":
        (root / "receipt.json").unlink()
    else:
        (root / "data").write_text("corrupt")
    assert retire(root)
    assert not root.exists()


def test_selection_retires_corrupt_managed_entry_and_dispatches(tmp_path, request):
    modules, calls = request.getfixturevalue("provider_plugins")
    cache = tmp_path / "cache"
    namespace = _namespace(cache, "preferred")
    root = _publish(namespace, "preferred", {CELL})
    registrations = discover_batch_providers(modules)
    record = admit_receipt_file(root, "receipt.json").record
    cache_publication_hook(registrations["preferred"], "daily", cache)(root, record)
    (root / "data").write_text("corrupt")
    calls.clear()
    _, result = select_preflight(
        {CELL}, ["preferred"], registrations, work_dir=tmp_path / "run", cache_dir=cache
    )
    assert result.manifest["status"] == "success"
    assert any(call == ("preferred", frozenset({CELL})) for call in calls)
    assert (root / "data").read_text() != "corrupt"


def test_permission_failure_is_not_evidence_of_corruption(managed, monkeypatch):
    from joseph_dal import _cache_store
    from joseph_dal.exceptions import RevisionVerificationError

    root, _, _ = managed

    def denied(*args):
        try:
            raise PermissionError(13, "denied")
        except PermissionError as exc:
            raise RevisionVerificationError("unreadable") from exc

    monkeypatch.setattr(_cache_store, "admit_receipt_file", denied)
    assert not retire(root)
    assert root.is_dir()


def test_unmanaged_and_other_capability_are_preserved(tmp_path, managed):
    managed_root, _, _ = managed
    (managed_root / "data").write_text("corrupt")
    assert not retire_corrupt(managed_root, "receipt.json", "preferred", "1", "other")
    root = _publish(tmp_path / "unmanaged", "preferred", {OTHER})
    (root / "receipt.json").write_text("invalid")
    assert not retire(root)
    assert managed_root.exists() and root.exists()


def test_incompatible_managed_entry_is_preserved(tmp_path, managed, request, monkeypatch):
    root, _, _ = managed
    modules, _ = request.getfixturevalue("provider_plugins")
    provider = modules[0].DAL_PROVIDERS["preferred"]
    monkeypatch.setattr(provider, "compatible", staticmethod(lambda revision: False))

    def reject(self, demand, *, target_dir):
        from joseph_dal.preflight import GapError

        raise GapError(demand)

    monkeypatch.setattr(provider, "acquire", reject)
    from joseph_dal.preflight import GapError

    with pytest.raises(GapError):
        select_preflight(
            {CELL},
            ["preferred"],
            discover_batch_providers(modules),
            work_dir=tmp_path / "run",
            cache_dir=tmp_path / "cache",
        )
    assert root.is_dir()


def test_symlink_is_never_retired(tmp_path, managed):
    root, _, _ = managed
    (root / "receipt.json").write_text("invalid")
    link = tmp_path / "linked"
    link.symlink_to(root, target_is_directory=True)
    assert not retire(link)
    assert link.is_symlink() and root.is_dir()


def test_retirement_does_not_follow_links_inside_entry(tmp_path, managed):
    root, _, _ = managed
    external = tmp_path / "external"
    external.mkdir()
    (external / "keep").write_text("keep")
    (root / "linked").symlink_to(external, target_is_directory=True)
    (root / "receipt.json").write_text("invalid")
    assert retire(root)
    assert (external / "keep").read_text() == "keep"


def test_replacement_during_quarantine_is_restored(tmp_path, managed, monkeypatch):
    from joseph_dal import _cache_store

    root, _, _ = managed
    (root / "receipt.json").write_text("invalid")
    backup = tmp_path / "original"
    original = _cache_store._publish_no_replace
    swaps = []

    def swap(source, destination):
        if source.name == root.name and not swaps:
            swaps.append(True)
            os.rename(root, backup)
            root.mkdir()
            (root / "other").write_text("preserve")
        return original(source, destination)

    monkeypatch.setattr(_cache_store, "_publish_no_replace", swap)
    with pytest.raises(DalHostError, match="changed during retirement"):
        retire(root)
    assert (root / "other").read_text() == "preserve"
    assert backup.is_dir()


def test_replacement_that_cannot_be_restored_is_preserved(tmp_path, managed, monkeypatch):
    from joseph_dal import _cache_store

    root, _, _ = managed
    (root / "receipt.json").write_text("invalid")
    backup = tmp_path / "original"
    original = _cache_store._publish_no_replace
    swaps = []

    def swap(source, destination):
        if source.name == root.name and not swaps:
            swaps.append(True)
            os.rename(root, backup)
            root.mkdir()
            (root / "other").write_text("preserve")
            result = original(source, destination)
            root.mkdir()
            (root / "winner").write_text("preserve")
            return result
        return original(source, destination)

    monkeypatch.setattr(_cache_store, "_publish_no_replace", swap)
    with pytest.raises(DalHostError, match="quarantine preserved"):
        retire(root)
    assert (root / "winner").read_text() == "preserve"
    assert backup.is_dir()
    quarantined = list(root.parent.glob(".dal-retire-*/revision/other"))
    assert len(quarantined) == 1 and quarantined[0].read_text() == "preserve"


def test_real_atomic_publication_and_idempotent_hook_do_not_rescan(tmp_path, request, monkeypatch):
    modules, _ = request.getfixturevalue("provider_plugins")
    cache = tmp_path / "cache"
    namespace = _namespace(cache, "preferred")
    _publish(namespace, "preferred", {CELL})
    registrations = discover_batch_providers(modules)
    select_preflight({CELL}, ["preferred"], registrations, work_dir=tmp_path / "a", cache_dir=cache)
    source = _publish(tmp_path / "source", "preferred", {OTHER})
    record = admit_receipt_file(source, "receipt.json").record

    class Exporter:
        def export(self, capability, window, out_dir):
            shutil.copyfile(source / "data", out_dir / "data")
            return record

    destination = namespace / "new-revision"
    pin = publish_revision(Exporter(), "daily", None, destination, receipt_name="receipt.json")
    hook = cache_publication_hook(registrations["preferred"], "daily", cache)
    hook(destination, pin)
    hook(destination, pin)
    original = Path.iterdir

    def no_scan(path):
        assert path != namespace
        return original(path)

    monkeypatch.setattr(Path, "iterdir", no_scan)
    select_preflight(
        {OTHER}, ["preferred"], registrations, work_dir=tmp_path / "b", cache_dir=cache
    )
