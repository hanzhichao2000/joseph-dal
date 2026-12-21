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


def test_legacy_optional_callbacks_validate_and_use_admitted_revision(tmp_path):
    from dataclasses import replace

    root = tmp_path / "pin"
    pin = revision(root, ["2024-01-02"], source="source")
    (root / "receipt.json").write_text(pin.receipt)
    cell = CoverageCell("daily", date(2024, 1, 2), "A")
    seen = []
    adapter = LegacyAdapter(
        "legacy",
        "fixture",
        "source",
        "1",
        "daily",
        lambda rev: Coverage("source", "1", frozenset({cell}), True),
        lambda rev, cells: (),
        covered_empty=lambda rev: seen.append(rev.read_bytes("data")) or frozenset({cell}),
        closed_week_before_for_revision=lambda rev: date(2024, 1, 15),
    )
    reg = register_legacy_adapter(adapter)
    source = _BatchSource(reg, reg.capabilities["daily"], "strict_local", tmp_path, tmp_path)
    result = preflight(
        {cell},
        SourceSpec(source, revisions=(root,)),
        expected_record=pin.pin,
        persist_manifest=False,
    )
    admitted = result.revisions[0].revision
    assert source.covered_empty(admitted) == frozenset({cell})
    assert source.closed_week_before_for_revision(admitted) == date(2024, 1, 15)
    assert seen
    bad = register_legacy_adapter(replace(adapter, covered_empty=lambda rev: {cell}))
    with pytest.raises(ValueError, match="invalid empty coverage"):
        bad.provider.covered_empty(admitted)
    outside = CoverageCell("daily", date(2024, 1, 3), "A")
    bad = register_legacy_adapter(replace(adapter, covered_empty=lambda rev: frozenset({outside})))
    bad_source = _BatchSource(bad, bad.capabilities["daily"], "strict_local", tmp_path, tmp_path)
    with pytest.raises(Exception, match="empty coverage proof"):
        bad_source.covered_empty(admitted)
    bad = register_legacy_adapter(
        replace(adapter, closed_week_before_for_revision=lambda rev: datetime.now(UTC))
    )
    with pytest.raises(ValueError, match="invalid closed week"):
        bad.provider.closed_week_before_for_revision(admitted)


def test_legacy_preflight_exposes_partition_empty_proof(tmp_path):
    from test_row_registration import CELL_A, CELL_B, make_spec, registry, rows_for

    from joseph_dal.row_registration import register_row_provider
    from joseph_dal.verify import admit_receipt_file

    spec, _ = make_spec(fetch=lambda cells: rows_for({CELL_A}))
    original = register_row_provider(
        spec, registry=registry(), covered_empty=lambda demand, rows: {CELL_B}
    )
    (root,) = original.provider().acquire(frozenset({CELL_A, CELL_B}), target_dir=tmp_path)
    pin = admit_receipt_file(root, "receipt.json").record
    adapter = LegacyAdapter(
        "legacy",
        spec.provider_id,
        spec.source,
        "1",
        "daily_bars",
        original.provider.coverage,
        lambda rev, cells: original.provider.iter_events_scoped(rev, "daily_bars", cells=cells),
        covered_empty=original.provider.covered_empty,
        closed_week_before_for_revision=lambda rev: date(2024, 1, 15),
    )
    reg = register_legacy_adapter(adapter)
    source = _BatchSource(reg, reg.capabilities["daily_bars"], "strict_local", tmp_path, tmp_path)
    result = preflight(
        {CELL_A, CELL_B},
        SourceSpec(source, revisions=(root,)),
        expected_record=pin,
        persist_manifest=False,
    )
    admitted = result.revisions[0].revision
    assert source.covered_empty(admitted) == frozenset({CELL_B})
    assert source.closed_week_before_for_revision(admitted) == date(2024, 1, 15)
    from dataclasses import replace

    bad = register_legacy_adapter(replace(adapter, covered_empty=lambda rev: frozenset({CELL_A})))
    bad_source = _BatchSource(
        bad, bad.capabilities["daily_bars"], "strict_local", tmp_path, tmp_path
    )
    with pytest.raises(Exception, match="empty coverage proof"):
        bad_source.covered_empty(admitted)
