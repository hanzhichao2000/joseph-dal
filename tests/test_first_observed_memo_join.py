from unittest.mock import patch

import pytest
from test_partitioned import FEB_1, JAN_31, SCHEMA, STAMP, _batch

from joseph_dal import partitioned
from joseph_dal.coverage import CoverageCell
from joseph_dal.exceptions import RevisionVerificationError
from joseph_dal.protocols import Window
from joseph_dal.publish import publish_revision
from joseph_dal.verify import _AdmissionMemo, _admit_receipt_file


def test_memo_reuses_first_observed_proof_but_not_rows(tmp_path):
    root = tmp_path / "revision"
    record = publish_revision(
        partitioned.PartitionedExport(
            "fixture",
            "1",
            SCHEMA,
            [_batch((FEB_1, "A", STAMP, 2))],
            covered_empty=[(JAN_31, "A")],
            first_observed={"A": (FEB_1, "clock", None)},
        ),
        "bars",
        Window(start=JAN_31, end=FEB_1),
        root,
        receipt_name="receipt.json",
    )
    memo = _AdmissionMemo()
    with patch.object(
        partitioned, "_verify_first_observed", wraps=partitioned._verify_first_observed
    ) as scan:
        first = _admit_receipt_file(root, "receipt.json", record, memo)
        cell = CoverageCell("bars", FEB_1, "A")
        assert cell in partitioned.read_partition_manifest(first).coverage.cells
        assert list(partitioned.iter_partitioned_rows(first, cells=frozenset({cell}), columns=()))
        second = _admit_receipt_file(root, "receipt.json", record, memo)
        assert first is not second
        assert not second._partition_rows
        assert cell in partitioned.read_partition_manifest(second).coverage.cells
        assert list(partitioned.iter_partitioned_rows(second, cells=frozenset({cell}), columns=()))
        assert scan.call_count == 1
        path = root / "partitions/2025-02.parquet"
        path.write_bytes(path.read_bytes()[:-10])
        with pytest.raises(RevisionVerificationError):
            _admit_receipt_file(root, "receipt.json", record, memo)
        with pytest.raises(RevisionVerificationError):
            list(partitioned.iter_partitioned_rows(second, cells=frozenset({cell}), columns=()))
