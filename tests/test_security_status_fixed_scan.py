from dataclasses import replace
from datetime import UTC, date, datetime

import pytest
from test_capability_admission import _event_revision, _file_provider

from joseph_dal.batch import select_preflight
from joseph_dal.coverage import CoverageCell

DAY = date(2025, 1, 2)
STAMP = datetime(2025, 1, 2, 8, tzinfo=UTC)
CAP = "security-status"
A = CoverageCell(CAP, DAY, "A")
B = CoverageCell(CAP, DAY, "B")


def _row(symbol, **changes):
    return {
        "day": DAY.isoformat(),
        "symbol": symbol,
        "listing_date": "2020-01-01",
        "listed": True,
        "tradable": True,
        "known_at": STAMP.isoformat(),
        "field_known_at": dict.fromkeys(("listing_date", "listed", "tradable"), STAMP.isoformat()),
        **changes,
    }


def _provider(events):
    reg = _file_provider("status-fixed", CAP, events)
    parent = reg.provider

    class FixedProvider(parent):
        @staticmethod
        def iter_events(revision, requested):
            for cell, stamp, row in parent.iter_events(revision, requested):
                if isinstance(row.get("listing_date"), str):
                    row["listing_date"] = date.fromisoformat(row["listing_date"])
                yield cell, stamp, row

    return replace(reg, provider=FixedProvider)


def _select(tmp_path, reg, revisions, cells):
    return select_preflight(
        cells,
        [reg.provider_id],
        {reg.provider_id: reg},
        work_dir=tmp_path / "work",
        revisions=revisions,
        read_policy="strict_local",
    )


def test_fixed_scope_validator_checks_unrequested_bad_type(tmp_path):
    events = [(A, STAMP, _row("A")), (B, STAMP, _row("B", listed="yes"))]
    reg = _provider(events)
    root = tmp_path / "revision"
    _event_revision(root, CAP, events)
    with pytest.raises(ValueError, match="listed and tradable as bool"):
        _select(tmp_path, reg, [root], {A})


def test_fixed_revisions_reject_duplicate_cell(tmp_path):
    events = [(A, STAMP, _row("A"))]
    reg = _provider(events)
    roots = [tmp_path / "one", tmp_path / "two"]
    for i, root in enumerate(roots):
        _event_revision(root, CAP, events, revision_id=f"r{i}")
    with pytest.raises(ValueError, match="duplicate row"):
        _select(tmp_path, reg, roots, {A})


def test_fixed_status_requires_explicit_field_clocks(tmp_path):
    row = _row("A")
    row["field_known_at"].pop("listed")
    events = [(A, STAMP, row)]
    reg = _provider(events)
    root = tmp_path / "revision"
    _event_revision(root, CAP, events)
    with pytest.raises(ValueError, match="field_known_at missing for listed"):
        _select(tmp_path, reg, [root], {A})


def test_fixed_status_positive_and_late_field_clock(tmp_path):
    events = [(A, STAMP, _row("A"))]
    reg = _provider(events)
    root = tmp_path / "good"
    _event_revision(root, CAP, events)
    _, result = _select(tmp_path, reg, [root], {A})
    assert not result.gaps
    late = _row("A")
    late["field_known_at"]["listed"] = "2025-01-02T09:00:00+00:00"
    bad_events = [(A, STAMP, late)]
    bad_root = tmp_path / "bad"
    _event_revision(bad_root, CAP, bad_events)
    with pytest.raises(ValueError, match="unavailable"):
        _select(tmp_path, _provider(bad_events), [bad_root], {A})


def test_fixed_status_covered_scope_without_row_rejected(tmp_path):
    events = [(A, STAMP, _row("A")), (B, STAMP, _row("B"))]
    reg = _provider(events)
    root = tmp_path / "revision"
    _event_revision(root, CAP, events[:1])
    with pytest.raises(ValueError, match="missing row for covered cell"):
        _select(tmp_path, reg, [root], {A})
