import copy
import hashlib
import json
import os
import shutil
import time
from concurrent.futures import ThreadPoolExecutor
from unittest.mock import patch

import pytest
from joseph_api import RevisionFile, RevisionRecord
from test_preflight_cache_fixture import FixtureProvider, cell, document

from joseph_dal.exceptions import RevisionVerificationError
from joseph_dal.preflight import GapError, SourceSpec, preflight
from joseph_dal.preflight_cache import cached_preflight
from joseph_dal.verify import (
    AdmittedRevision,
    _AdmissionMemo,
    _admit_receipt_file,
    admit_receipt_file,
)

ROWS = (
    {"day": "2024-01-02", "symbol": "A", "close": 10},
    {"day": "2024-01-03", "symbol": "A", "close": 11},
)
DAYS = ("2024-01-02", "2024-01-03")


def with_unused_file(root):
    """Add a receipt-bound file that no coverage or compatibility callback reads."""
    receipt = root / "receipt.json"
    record = RevisionRecord.model_validate_json(receipt.read_text(), strict=True)
    (root / "unused").write_bytes(b"unused")
    files = (
        *record.files,
        RevisionFile(path="unused", size=6, digest=hashlib.sha256(b"unused").hexdigest()),
    )
    record = record.model_copy(
        update={
            "files": files,
            "content_digest": RevisionRecord.compute_content_digest(
                record.capability_id, record.schema_version, record.source, files
            ),
        }
    )
    receipt.write_text(record.to_json())
    return root


def revision_with_unused(tmp_path):
    provider = FixtureProvider(tmp_path)
    root = provider.publish("one", [{"day": "2024-01-02", "symbol": "A", "close": 1}])
    return with_unused_file(root)


def test_repeat_receipt_and_altered_receipt(tmp_path):
    root = revision_with_unused(tmp_path)
    memo = _AdmissionMemo()
    from joseph_dal import verify

    with patch.object(verify, "_read", wraps=verify._read) as read:
        first = _admit_receipt_file(root, "receipt.json", None, memo)
        assert read.call_count == 2
        second = _admit_receipt_file(root, "receipt.json", None, memo)
        assert second.record == first.record
        assert read.call_count == 2
        receipt = root / "receipt.json"
        receipt.write_text(json.dumps(json.loads(receipt.read_text()), indent=2))
        _admit_receipt_file(root, "receipt.json", None, memo)
        assert read.call_count == 4
    (root / "data.json").write_text("corrupt")
    with pytest.raises(RevisionVerificationError):
        second.read_bytes("data.json")


@pytest.mark.parametrize("change", ["mutate", "delete", "replace", "symlink"])
def test_changed_unused_file_fails_admission(tmp_path, change):
    root = revision_with_unused(tmp_path)
    memo = _AdmissionMemo()
    _admit_receipt_file(root, "receipt.json", None, memo)
    path = root / "unused"
    if change == "mutate":
        path.write_bytes(b"broken")
    elif change == "delete":
        path.unlink()
    elif change == "replace":
        path.unlink()
        path.write_bytes(b"broken")
    else:
        path.unlink()
        path.symlink_to("data.json")
    with pytest.raises(RevisionVerificationError):
        _admit_receipt_file(root, "receipt.json", None, memo)


def test_independent_memos_and_direct_admission(tmp_path):
    root = revision_with_unused(tmp_path)
    from joseph_dal import verify

    with patch.object(verify, "_read", wraps=verify._read) as read:
        first, second = _AdmissionMemo(), _AdmissionMemo()
        _admit_receipt_file(root, "receipt.json", None, first)
        _admit_receipt_file(root, "receipt.json", None, second)
        admit_receipt_file(root, "receipt.json")
        admit_receipt_file(root, "receipt.json")
        assert read.call_count == 8


def test_memo_hit_still_checks_unselected_overlap(tmp_path):
    provider = FixtureProvider(tmp_path)
    provider._admission_memo = _AdmissionMemo()
    provider.publish(
        "a",
        [
            {"day": "2024-01-02", "symbol": "A", "close": 1},
            {"day": "2024-01-03", "symbol": "A", "close": 2},
        ],
    )
    provider.publish("b", [{"day": "2024-01-02", "symbol": "A", "close": 9}])
    for _ in range(2):
        with pytest.raises(ValueError, match="cache overlap conflict.*a.*b"):
            cached_preflight([cell("2024-01-02"), cell("2024-01-03")], provider, tmp_path)


def test_counters_are_per_preflight_and_concurrent(tmp_path):
    provider = FixtureProvider(tmp_path)
    provider._admission_memo = _AdmissionMemo()
    provider.work_dir = None
    provider.publish("a", [{"day": "2024-01-02", "symbol": "A", "close": 1}])

    def run():
        return cached_preflight([cell("2024-01-02")], provider, tmp_path).manifest["host_counters"]

    first = run()
    assert first["admissions"] == 1 and first["hash_bytes_admission"] > 0
    with ThreadPoolExecutor(max_workers=2) as pool:
        results = list(pool.map(lambda _: run(), range(2)))
    for counters in results:
        assert counters["admissions"] == 0 and counters["hash_bytes_admission"] == 0
        # Same-day reads check identity instead of hashing, and coverage is computed
        # once per admitted revision, so a warm select hashes nothing.
        assert counters["hash_bytes_compatible"] == 0 and counters["hash_bytes_coverage"] == 0


def test_memo_does_not_accept_a_different_pin(tmp_path):
    root = revision_with_unused(tmp_path)
    memo = _AdmissionMemo()
    record = _admit_receipt_file(root, "receipt.json", None, memo).record
    for field in ("capability_id", "schema_version", "source", "revision_id", "content_digest"):
        with pytest.raises(RevisionVerificationError):
            _admit_receipt_file(
                root, "receipt.json", record.model_copy(update={field: "different"}), memo
            )


def test_unchanged_bytes_after_replacement_rehashes(tmp_path):
    root = revision_with_unused(tmp_path)
    memo = _AdmissionMemo()
    _admit_receipt_file(root, "receipt.json", None, memo)
    (root / "unused").unlink()
    (root / "unused").write_bytes(b"unused")
    from joseph_dal import verify

    with patch.object(verify, "_read", wraps=verify._read) as read:
        _admit_receipt_file(root, "receipt.json", None, memo)
        assert read.call_count == 2


def test_memo_is_bounded(tmp_path):
    root = revision_with_unused(tmp_path)
    memo = _AdmissionMemo(limit=1)
    _admit_receipt_file(root, "receipt.json", None, memo)
    receipt = root / "receipt.json"
    receipt.write_text(json.dumps(json.loads(receipt.read_text()), indent=2))
    _admit_receipt_file(root, "receipt.json", None, memo)
    assert len(memo.entries) == 1


def test_memo_separates_roots_and_reverifies_evicted_entries(tmp_path):
    from joseph_dal import verify

    (tmp_path / "first").mkdir()
    root = revision_with_unused(tmp_path / "first")
    other = tmp_path / "second" / "one"
    other.parent.mkdir()
    shutil.copytree(root, other)
    memo = _AdmissionMemo(limit=1)
    with patch.object(verify, "_read", wraps=verify._read) as read:
        _admit_receipt_file(root, "receipt.json", None, memo)
        _admit_receipt_file(other, "receipt.json", None, memo)
        _admit_receipt_file(root, "receipt.json", None, memo)
    assert read.call_count == 6
    assert len(memo.entries) == 1


def test_concurrent_independent_memos_do_not_share_evidence(tmp_path):
    root = revision_with_unused(tmp_path)
    from joseph_dal.verify import count_hash_bytes

    def run(memo):
        with count_hash_bytes() as count:
            _admit_receipt_file(root, "receipt.json", None, memo)
        return count[0]

    with ThreadPoolExecutor(max_workers=2) as pool:
        values = list(pool.map(run, (_AdmissionMemo(), _AdmissionMemo())))
    assert values[0] == values[1] > 0


def test_counter_counts_reverification_on_invalidation(tmp_path):
    provider = FixtureProvider(tmp_path)
    provider._admission_memo = _AdmissionMemo()
    provider.work_dir = None
    root = provider.publish("a", [{"day": "2024-01-02", "symbol": "A", "close": 1}])

    def run():
        return cached_preflight([cell("2024-01-02")], provider, tmp_path).manifest["host_counters"]

    cold = run()
    warm = run()
    path = root / "data.json"
    contents = path.read_bytes()
    path.unlink()
    path.write_bytes(contents)
    invalidated = run()
    assert cold["admissions"] == 1 and cold["hash_bytes_admission"] == len(contents)
    assert warm["admissions"] == 0 and warm["hash_bytes_admission"] == 0
    assert invalidated["admissions"] == 1 and invalidated["hash_bytes_admission"] == len(contents)


def test_concurrent_cold_preflights_attribute_single_verification(tmp_path):
    provider = FixtureProvider(tmp_path)
    provider._admission_memo = _AdmissionMemo()
    provider.work_dir = None
    root = provider.publish("a", [{"day": "2024-01-02", "symbol": "A", "close": 1}])

    def run():
        return cached_preflight([cell("2024-01-02")], provider, tmp_path).manifest["host_counters"]

    with ThreadPoolExecutor(max_workers=2) as pool:
        results = list(pool.map(lambda _: run(), range(2)))
    assert sorted(item["admissions"] for item in results) == [0, 1]
    assert sorted(item["hash_bytes_admission"] for item in results) == [
        0,
        (root / "data.json").stat().st_size,
    ]


def pinned_provider(tmp_path, provider_class=FixtureProvider, **revisions):
    """A strict-local provider admitted through explicit revisions, owning one run memo."""
    retained = tmp_path / "retained"
    retained.mkdir()
    provider = provider_class(retained)
    provider.read_policy = "strict_local"
    provider._admission_memo = _AdmissionMemo()
    return provider, {name: provider.publish(name, rows) for name, rows in revisions.items()}


def pinned_select(provider, roots, days=DAYS):
    return preflight([cell(day) for day in days], SourceSpec(provider, revisions=tuple(roots)))


def memo_hit(provider, roots, days=DAYS):
    """Select again and pin that the registration memo answered without a full admission."""
    counters = pinned_select(provider, roots, days).manifest["host_counters"]
    assert counters["admissions"] == 0 and counters["hash_bytes_admission"] == 0
    return counters


def replay_select(provider, manifest, days=DAYS):
    return preflight([cell(day) for day in days], SourceSpec(provider, manifest=manifest))


def after_timestamp_gap(path):
    """Let a coarse kernel clock advance so an in-place edit cannot keep its ctime."""
    deadline = path.stat().st_ctime_ns + 20_000_000
    while time.time_ns() < deadline:
        time.sleep(0.002)


def different_digit(data):
    index = data.index(b'"close": ') + len(b'"close": ')
    return data[:index] + (b"7" if data[index : index + 1] != b"7" else b"8") + data[index + 1 :]


def test_explicit_revisions_admit_once_per_receipt_and_keep_evidence(tmp_path):
    provider, roots = pinned_provider(
        tmp_path, a=ROWS, b=[{"day": "2024-01-09", "symbol": "A", "close": 12}]
    )
    days = (*DAYS, "2024-01-09")
    size = sum((roots[name] / "data.json").stat().st_size for name in ("a", "b"))

    def select():
        return pinned_select(provider, (roots["a"], roots["b"]), days)

    first, second = select(), select()
    cold, warm = (item.manifest["host_counters"] for item in (first, second))
    assert cold["admissions"] == 2 and cold["hash_bytes_admission"] == size
    assert warm["admissions"] == 0 and warm["hash_bytes_admission"] == 0
    assert second.manifest["revisions"] == first.manifest["revisions"]
    assert [item.scope for item in second.revisions] == [
        frozenset(map(cell, DAYS)),
        {cell("2024-01-09")},
    ]
    for key in ("hash_bytes_compatible", "hash_bytes_coverage"):
        assert warm[key] == cold[key] == 0  # same-day reads hash nothing
    assert [document(item.revision)["rows"] for item in second.revisions] == [
        document(item.revision)["rows"] for item in first.revisions
    ]
    assert second.revisions[0].revision is not first.revisions[0].revision
    provider._admission_memo = _AdmissionMemo()
    fresh = select().manifest["host_counters"]
    assert fresh["admissions"] == 2 and fresh["hash_bytes_admission"] == size


@pytest.mark.parametrize("change", ["same_size_restored_mtime", "unselected_file", "delete"])
def test_explicit_select_fails_closed_on_changed_bytes_after_memo_entry(tmp_path, change):
    provider, roots = pinned_provider(tmp_path, a=ROWS)
    root = with_unused_file(roots["a"])
    first = pinned_select(provider, (root,))
    memo_hit(provider, (root,))
    path = root / ("unused" if change == "unselected_file" else "data.json")
    before, original = path.stat(), path.read_bytes()
    after_timestamp_gap(path)
    if change == "same_size_restored_mtime":
        path.write_bytes(different_digit(original))
        os.utime(path, ns=(before.st_atime_ns, before.st_mtime_ns))
        assert (path.stat().st_size, path.stat().st_mtime_ns) == (
            before.st_size,
            before.st_mtime_ns,
        )
    elif change == "unselected_file":
        path.write_bytes(b"broken")
    else:
        path.unlink()
    if path.exists():
        assert path.stat().st_ctime_ns != before.st_ctime_ns
    with pytest.raises(RevisionVerificationError) as failure:
        pinned_select(provider, (root,))
    assert failure.value.manifest["status"] == "failure"
    counters = failure.value.manifest["host_counters"]
    assert counters["admissions"] == 1
    if change == "delete":
        assert failure.value.missing == "data.json"
    else:
        assert counters["hash_bytes_admission"] > 0
    with pytest.raises(RevisionVerificationError):
        first.revisions[0].revision.read_bytes(path.name)


def test_explicit_select_refuses_a_file_corrupted_inside_a_callback(tmp_path):
    class CorruptingProvider(FixtureProvider):
        """Rewrites the selected file after its own verified coverage read."""

        def __init__(self, retained):
            super().__init__(retained)
            self.target = None

        def coverage(self, reader):
            value = super().coverage(reader)
            if self.target is not None:
                self.target.write_bytes(different_digit(self.target.read_bytes()))
                self.target = None
            return value

    provider, roots = pinned_provider(tmp_path, CorruptingProvider, a=ROWS)
    root = roots["a"]
    pinned_select(provider, (root,))
    provider.target = root / "data.json"
    with (
        patch.object(
            AdmittedRevision,
            "verify_file",
            autospec=True,
            side_effect=AdmittedRevision.verify_file,
        ) as verify_file,
        pytest.raises(RevisionVerificationError, match="size or digest mismatch") as failure,
    ):
        pinned_select(provider, (root,))
    counters = failure.value.manifest["host_counters"]
    assert counters["admissions"] == 0
    assert counters["hash_bytes_compatible"] == 0 and counters["hash_bytes_coverage"] == 0
    # The final per-select pass refuses the file; the failure evidence then rechecks it.
    assert [call.args[1] for call in verify_file.call_args_list] == ["data.json", "data.json"]
    assert failure.value.manifest["status"] == "failure"
    assert failure.value.manifest["revisions"] == []
    with pytest.raises(RevisionVerificationError) as again:
        pinned_select(provider, (root,))
    assert again.value.manifest["host_counters"]["admissions"] == 1


@pytest.mark.parametrize(
    "field", ("capability_id", "schema_version", "source", "revision_id", "content_digest")
)
def test_explicit_replay_pin_mismatch_fails_after_memo_entry(tmp_path, field):
    provider, roots = pinned_provider(tmp_path, a=ROWS)
    original = pinned_select(provider, (roots["a"],))
    honest = replay_select(provider, original.manifest)
    assert honest.manifest["host_counters"]["admissions"] == 0
    forged = copy.deepcopy(original.manifest)
    forged["revisions"][0]["record"][field] = "different"
    with pytest.raises(RevisionVerificationError):
        replay_select(provider, forged)


def test_explicit_select_rejects_rewritten_receipt_after_memo_entry(tmp_path):
    provider, roots = pinned_provider(tmp_path, a=ROWS)
    pinned_select(provider, (roots["a"],))
    memo_hit(provider, (roots["a"],))
    receipt = roots["a"] / "receipt.json"
    record = RevisionRecord.model_validate_json(receipt.read_text(), strict=True)
    receipt.write_text(record.model_copy(update={"content_digest": "0" * 64}).to_json())
    with pytest.raises(RevisionVerificationError, match="content digest mismatch"):
        pinned_select(provider, (roots["a"],))


@pytest.mark.parametrize("replacement", ["symlink", "tampered_copy", "identical_copy"])
def test_explicit_select_rechecks_replaced_root_after_memo_entry(tmp_path, replacement):
    provider, roots = pinned_provider(tmp_path, a=ROWS)
    root = roots["a"]
    first = pinned_select(provider, (root,))
    memo_hit(provider, (root,))
    kept = tmp_path / "kept"
    root.rename(kept)
    if replacement == "symlink":
        root.symlink_to(kept, target_is_directory=True)
    else:
        shutil.copytree(kept, root)
        if replacement == "tampered_copy":
            (root / "data.json").write_bytes(b"tampered")
    if replacement == "identical_copy":
        counters = pinned_select(provider, (root,)).manifest["host_counters"]
        assert counters["admissions"] == 1
        assert counters["hash_bytes_admission"] == (root / "data.json").stat().st_size
    else:
        with pytest.raises(RevisionVerificationError) as failure:
            pinned_select(provider, (root,))
        assert failure.value.manifest["status"] == "failure"
    with pytest.raises(RevisionVerificationError) as replaced:
        first.revisions[0].revision.read_bytes("data.json")
    if replacement != "symlink":
        assert "root replaced" in str(replaced.value)


def test_explicit_memo_is_bounded_and_isolated_per_root(tmp_path):
    provider, roots = pinned_provider(tmp_path, a=ROWS)
    root = roots["a"]
    other = tmp_path / "copy" / "a"
    other.parent.mkdir()
    shutil.copytree(root, other)
    assert (other / "receipt.json").read_bytes() == (root / "receipt.json").read_bytes()
    size = (root / "data.json").stat().st_size

    def admissions(memo):
        provider._admission_memo = memo
        selects = [pinned_select(provider, (item,)) for item in (root, other, root, other)]
        return [item.manifest["host_counters"]["hash_bytes_admission"] for item in selects]

    assert admissions(_AdmissionMemo()) == [size, size, 0, 0]
    assert admissions(_AdmissionMemo(limit=1)) == [size, size, size, size]


def test_replay_manifest_shares_memo_and_keeps_exact_demand_validation(tmp_path):
    provider, roots = pinned_provider(tmp_path, a=ROWS)
    original = pinned_select(provider, (roots["a"],))
    first = replay_select(provider, original.manifest)
    second = replay_select(provider, original.manifest)
    assert first.manifest["revisions"] == second.manifest["revisions"]
    assert first.manifest["revisions"] == original.manifest["revisions"]
    for counters in (first.manifest["host_counters"], second.manifest["host_counters"]):
        assert counters["admissions"] == counters["hash_bytes_admission"] == 0
        for key in ("hash_bytes_compatible", "hash_bytes_coverage"):
            assert counters[key] == original.manifest["host_counters"][key] == 0
    uncovered = {"capability_id": "daily", "day": "2024-01-04", "symbol": "A"}
    wider = copy.deepcopy(original.manifest)
    wider["demand"].append(uncovered)
    wider["revisions"][0]["scope"].append(uncovered)
    with pytest.raises(ValueError, match="manifest scope mismatch"):
        replay_select(provider, wider, (*DAYS, "2024-01-04"))
    gapped = copy.deepcopy(original.manifest)
    gapped["demand"].append(uncovered)
    with pytest.raises(GapError) as gap:
        replay_select(provider, gapped, (*DAYS, "2024-01-04"))
    assert gap.value.gaps == {cell("2024-01-04")}


def test_concurrent_explicit_selects_attribute_single_admission(tmp_path):
    provider, roots = pinned_provider(tmp_path, a=ROWS)
    with ThreadPoolExecutor(max_workers=2) as pool:
        counters = [
            item.manifest["host_counters"]
            for item in pool.map(lambda _: pinned_select(provider, (roots["a"],)), range(2))
        ]
    assert sorted(item["admissions"] for item in counters) == [0, 1]
    assert sorted(item["hash_bytes_admission"] for item in counters) == [
        0,
        (roots["a"] / "data.json").stat().st_size,
    ]
