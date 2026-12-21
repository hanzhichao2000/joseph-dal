import json
from datetime import UTC, date, datetime

import pytest
from test_preflight import revision

from joseph_dal.batch import _BatchSource
from joseph_dal.coverage import Coverage, CoverageCell
from joseph_dal.exceptions import RevisionVerificationError
from joseph_dal.legacy_adapter import LegacyAdapter, register_legacy_adapter
from joseph_dal.preflight import SourceSpec, preflight
from joseph_dal.publish import publish_revision


def test_legacy_adapter_pinned_admission_scoped_read_and_provenance(tmp_path):
    root = tmp_path / "pin"
    pin = revision(root, ["2024-01-02", "2024-01-03"], source="source")
    (root / "receipt.json").write_text(pin.receipt)
    first = CoverageCell("daily", date(2024, 1, 2), "A")
    other = CoverageCell("daily", date(2024, 1, 3), "A")

    def rows(admitted, cells):
        for day in json.loads(admitted.read_bytes("data")):
            cell = CoverageCell("daily", date.fromisoformat(day), "A")
            if cell in cells:
                yield cell, datetime(2024, 1, 2, tzinfo=UTC), {"day": day}

    adapter = LegacyAdapter(
        "fixture-adapter",
        "fixture",
        "source",
        "1",
        "daily",
        lambda revision: Coverage("source", "1", frozenset({first, other}), True),
        rows,
    )
    registration = register_legacy_adapter(adapter)
    source = _BatchSource(
        registration, registration.capabilities["daily"], "strict_local", tmp_path, tmp_path
    )
    result = preflight(
        {first},
        SourceSpec(source, revisions=(root,)),
        expected_record=pin.pin,
        persist_manifest=False,
    )
    assert result.manifest["legacy_adapter"] == {"id": "fixture-adapter"}
    assert [
        cell
        for cell, _, _ in source.iter_events_scoped(
            result.revisions[0].revision, "daily", cells=frozenset({first})
        )
    ] == [first]
    with pytest.raises(ValueError, match="expected record"):
        preflight({first}, SourceSpec(source, revisions=(root,)), persist_manifest=False)
    with pytest.raises((ValueError, RevisionVerificationError)):
        preflight(
            {first},
            SourceSpec(source, revisions=(root,)),
            expected_record=pin.pin.model_copy(update={"revision_id": "bad"}),
            persist_manifest=False,
        )
    with pytest.raises(Exception, match="read.only"):
        list(registration.provider().acquire(frozenset({first}), target_dir=tmp_path))
    with pytest.raises((AttributeError, TypeError)):
        publish_revision(registration.provider(), "daily", None, tmp_path / "forbidden")
    (root / "data").write_bytes(b"corrupt")
    with pytest.raises(RevisionVerificationError):
        preflight(
            {first},
            SourceSpec(source, revisions=(root,)),
            expected_record=pin.pin,
            persist_manifest=False,
        )
