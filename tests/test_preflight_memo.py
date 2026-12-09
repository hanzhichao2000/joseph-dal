import json
from concurrent.futures import ThreadPoolExecutor
from unittest.mock import patch

import pytest
from test_preflight_cache_fixture import FixtureProvider, cell

from joseph_dal.exceptions import RevisionVerificationError
from joseph_dal.preflight_cache import cached_preflight
from joseph_dal.verify import admit_receipt_file, clear_admission_memo


def test_repeat_receipt_and_altered_receipt(tmp_path):
    provider = FixtureProvider(tmp_path)
    root = provider.publish("one", [{"day": "2024-01-02", "symbol": "A", "close": 1}])
    clear_admission_memo()
    from joseph_dal import verify

    with patch.object(verify, "_read", wraps=verify._read) as read:
        first = admit_receipt_file(root, "receipt.json")
        assert read.call_count == 1
        second = admit_receipt_file(root, "receipt.json")
        assert second.record == first.record
        assert read.call_count == 1
        receipt = root / "receipt.json"
        receipt.write_text(json.dumps(json.loads(receipt.read_text()), indent=2))
        admit_receipt_file(root, "receipt.json")
        assert read.call_count == 2
    (root / "data.json").write_text("corrupt")
    with pytest.raises(RevisionVerificationError):
        second.read_bytes("data.json")


def test_memo_hit_still_checks_unselected_overlap(tmp_path):
    provider = FixtureProvider(tmp_path)
    provider.publish(
        "a",
        [
            {"day": "2024-01-02", "symbol": "A", "close": 1},
            {"day": "2024-01-03", "symbol": "A", "close": 2},
        ],
    )
    provider.publish("b", [{"day": "2024-01-02", "symbol": "A", "close": 9}])
    clear_admission_memo()
    for _ in range(2):
        with pytest.raises(ValueError, match="cache overlap conflict.*a.*b"):
            cached_preflight([cell("2024-01-02"), cell("2024-01-03")], provider, tmp_path)


def test_counters_are_per_preflight_and_concurrent(tmp_path):
    provider = FixtureProvider(tmp_path)
    provider.work_dir = None
    provider.publish("a", [{"day": "2024-01-02", "symbol": "A", "close": 1}])
    clear_admission_memo()

    def run():
        return cached_preflight([cell("2024-01-02")], provider, tmp_path).manifest["host_counters"]

    first = run()
    assert first["admissions"] == 1
    assert first["hash_bytes_admission"] > 0
    with ThreadPoolExecutor(max_workers=2) as pool:
        results = list(pool.map(lambda _: run(), range(2)))
    for counters in results:
        assert counters["admissions"] == 1
        assert counters["hash_bytes_admission"] == 0
        assert counters["hash_bytes_compatible"] > 0
        assert counters["hash_bytes_coverage"] > 0


def test_memo_does_not_accept_a_different_pin(tmp_path):
    provider = FixtureProvider(tmp_path)
    root = provider.publish("one", [{"day": "2024-01-02", "symbol": "A", "close": 1}])
    clear_admission_memo()
    record = admit_receipt_file(root, "receipt.json").record
    for field in ("capability_id", "schema_version", "source", "revision_id", "content_digest"):
        with pytest.raises(RevisionVerificationError):
            admit_receipt_file(root, "receipt.json", record.model_copy(update={field: "different"}))
