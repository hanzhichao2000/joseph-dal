import os
from datetime import date
from pathlib import Path

import pytest
from test_batch_preflight import _namespace, _publish
from test_preflight import CELL, OTHER

from joseph_dal import cache_publication_hook, discover_batch_providers, select_preflight
from joseph_dal.protocols import Window
from joseph_dal.republication import publish_files
from joseph_dal.verify import admit_receipt_file

pytest_plugins = ("test_batch_preflight",)


def test_real_publish_hook_no_scan(plugins, tmp_path, monkeypatch):
    modules, calls = plugins
    cache = tmp_path / "cache"
    namespace = _namespace(cache, "preferred")
    _publish(namespace, "preferred", {CELL})
    source_root = _publish(tmp_path / "input", "preferred", {OTHER})
    source = admit_receipt_file(source_root, "receipt.json")
    regs = discover_batch_providers(modules)
    select_preflight({CELL}, ["preferred"], regs, work_dir=tmp_path / "first", cache_dir=cache)
    index = next(iter(regs["preferred"]._cache_indexes.values()))
    orig_events = index._events
    events = []

    def record_events():
        value = orig_events()
        events.append(value)
        return value

    monkeypatch.setattr(index, "_events", record_events)
    original_scandir = os.scandir
    original_listdir = os.listdir
    scans = []

    def counted_scandir(path):
        if isinstance(path, (str, bytes, os.PathLike)) and Path(path) == namespace:
            scans.append(("scandir", str(path)))
        return original_scandir(path)

    def counted_listdir(path="."):
        if isinstance(path, (str, bytes, os.PathLike)) and Path(path) == namespace:
            scans.append(("listdir", str(path)))
        return original_listdir(path)

    monkeypatch.setattr(os, "scandir", counted_scandir)
    monkeypatch.setattr(os, "listdir", counted_listdir)
    calls.clear()
    record = publish_files(
        source,
        "daily",
        Window(start=date(2024, 1, 3), end=date(2024, 1, 3)),
        namespace / "published",
        payload={"data": "data"},
        metadata={},
        source_name="preferred",
        schema_version="1",
        receipt_name="receipt.json",
        on_published=cache_publication_hook(regs["preferred"], "daily", cache),
    )
    # Publication maintenance may enumerate namespaces, but the warm lookup must not.
    scans.clear()
    _, result = select_preflight(
        {OTHER}, ["preferred"], regs, work_dir=tmp_path / "second", cache_dir=cache
    )
    assert result.revisions[0].revision.record == record
    assert result.revisions[0].revision.read_bytes("data") == source.read_bytes("data")
    assert result.revisions[0].scope == frozenset({OTHER})
    assert result.manifest["host_counters"]["index_entries_read"] == 0
    assert not calls
    assert scans == [], f"namespace enumerated: {scans}; register events={events!r}"


def test_real_publish_retry_after_callback_failure(plugins, tmp_path):
    modules, calls = plugins
    cache = tmp_path / "cache"
    namespace = _namespace(cache, "preferred")
    _publish(namespace, "preferred", {CELL})
    source = admit_receipt_file(_publish(tmp_path / "input", "preferred", {OTHER}), "receipt.json")
    regs = discover_batch_providers(modules)
    select_preflight({CELL}, ["preferred"], regs, work_dir=tmp_path / "first", cache_dir=cache)
    hook = cache_publication_hook(regs["preferred"], "daily", cache)
    attempts = []

    def fail_once(root, record):
        attempts.append(record)
        if len(attempts) == 1:
            raise RuntimeError("index unavailable")
        hook(root, record)

    def publish():
        return publish_files(
            source,
            "daily",
            Window(start=date(2024, 1, 3), end=date(2024, 1, 3)),
            namespace / "published",
            payload={"data": "data"},
            metadata={},
            source_name="preferred",
            schema_version="1",
            receipt_name="receipt.json",
            on_published=fail_once,
        )

    with pytest.raises(RuntimeError, match="index unavailable"):
        publish()
    assert (namespace / "published" / "receipt.json").exists()
    result_record = publish()
    assert attempts == [result_record, result_record]
    calls.clear()
    _, result = select_preflight(
        {OTHER}, ["preferred"], regs, work_dir=tmp_path / "second", cache_dir=cache
    )
    assert result.revisions[0].revision.record == result_record
    assert result.revisions[0].scope == frozenset({OTHER})
    assert result.manifest["host_counters"]["index_entries_read"] == 0
    assert calls == []


def test_real_publish_does_not_hide_unrelated_visible_changes(plugins, tmp_path):
    from joseph_dal.coverage import CoverageCell

    modules, calls = plugins
    cache = tmp_path / "cache"
    namespace = _namespace(cache, "preferred")
    _publish(namespace, "preferred", {CELL})
    source = admit_receipt_file(_publish(tmp_path / "input", "preferred", {OTHER}), "receipt.json")
    regs = discover_batch_providers(modules)
    select_preflight({CELL}, ["preferred"], regs, work_dir=tmp_path / "first", cache_dir=cache)
    external_cell = CoverageCell("daily", date(2024, 1, 4), "A")
    external = _publish(namespace, "preferred", {external_cell})
    publish_files(
        source,
        "daily",
        Window(start=date(2024, 1, 3), end=date(2024, 1, 3)),
        namespace / "published",
        payload={"data": "data"},
        metadata={},
        source_name="preferred",
        schema_version="1",
        receipt_name="receipt.json",
        on_published=cache_publication_hook(regs["preferred"], "daily", cache),
    )
    calls.clear()
    _, result = select_preflight(
        {external_cell}, ["preferred"], regs, work_dir=tmp_path / "second", cache_dir=cache
    )
    assert (
        result.revisions[0].revision.record == admit_receipt_file(external, "receipt.json").record
    )
    assert result.revisions[0].scope == frozenset({external_cell})
    assert result.manifest["host_counters"]["index_entries_read"] == 3
    assert not calls
