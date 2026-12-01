import json
from datetime import date

import pytest
from test_preflight import revision
from test_preflight_api import OfflineProvider

from joseph_dal.coverage import CoverageCell
from joseph_dal.exceptions import RevisionVerificationError
from joseph_dal.preflight import SourceSpec, preflight


@pytest.mark.parametrize("evidence", ["gaps", "revisions", "progress", "journal"])
def test_failed_final_verification_only_reports_verified_coverage(tmp_path, capsys, evidence):
    good_cell = CoverageCell("daily", date(2024, 1, 2), "A")
    bad_cell = CoverageCell("daily", date(2024, 1, 3), "A")
    good = revision(tmp_path / "good", ["2024-01-02"])
    bad = revision(tmp_path / "bad", ["2024-01-03"])
    for item in (good, bad):
        (item.root / "receipt.json").write_text(item.receipt)

    class Provider(OfflineProvider):
        work_dir = tmp_path / "run"

        def acquire(self, gaps):
            return [good.root, bad.root]

        def coverage(self, reader):
            result = super().coverage(reader)
            if reader.record == bad.pin:
                (bad.root / "data").write_text("tampered")
            return result

    with pytest.raises(RevisionVerificationError) as failure:
        preflight({good_cell, bad_cell}, SourceSpec(Provider()))

    manifest = json.loads((tmp_path / "run" / "manifest.json").read_text())
    assert manifest == failure.value.manifest
    if evidence == "gaps":
        assert manifest["gaps"] == [{"capability_id": "daily", "day": "2024-01-03", "symbol": "A"}]
    elif evidence == "revisions":
        assert [row["root"] for row in manifest["revisions"]] == [str(good.root)]
    elif evidence == "progress":
        assert "verified=1 remaining=1" in capsys.readouterr().err
    else:
        assert [event["type"] for event in failure.value.journal] == ["asked", "partial"]
        assert failure.value.journal[-1]["observed_cells"] == [
            {"capability_id": "daily", "day": "2024-01-02", "symbol": "A"}
        ]
