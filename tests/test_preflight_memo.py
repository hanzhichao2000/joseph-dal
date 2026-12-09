import hashlib
import json
from concurrent.futures import ThreadPoolExecutor
from unittest.mock import patch

import pytest
from joseph_api import RevisionFile, RevisionRecord
from test_preflight_cache_fixture import FixtureProvider, cell

from joseph_dal.exceptions import RevisionVerificationError
from joseph_dal.preflight_cache import cached_preflight
from joseph_dal.verify import _AdmissionMemo, _admit_receipt_file, admit_receipt_file


def revision_with_unused(tmp_path):
    provider = FixtureProvider(tmp_path)
    root = provider.publish("one", [{"day": "2024-01-02", "symbol": "A", "close": 1}])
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
        assert counters["admissions"] == 1 and counters["hash_bytes_admission"] == 0
        assert counters["hash_bytes_compatible"] > 0 and counters["hash_bytes_coverage"] > 0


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
