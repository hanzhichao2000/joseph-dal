from datetime import date

import pytest
from test_preflight_cache_fixture import FixtureProvider, compare, extract

from joseph_dal import publish_revision
from joseph_dal.coverage import CoverageCell
from joseph_dal.journal import RequestJournal
from joseph_dal.preflight import PinInput, TrustedExtractors
from joseph_dal.preflight_cache import CoverageCache, cached_preflight


@pytest.mark.parametrize("kind", ["reused-new", "new-new", "current-week"])
@pytest.mark.parametrize("equal", [False, True])
def test_returned_pins_require_equal_requested_overlap(tmp_path, kind, equal):
    retained = tmp_path / "retained"
    retained.mkdir()
    old_day = "2024-01-02"
    overlap_day = "2024-01-15" if kind == "current-week" else old_day
    gap_day = "2024-01-16" if kind == "current-week" else "2024-01-03"
    overlap = CoverageCell("daily", date.fromisoformat(overlap_day), "A")
    gap = CoverageCell("daily", date.fromisoformat(gap_day), "A")
    old = CoverageCell("daily", date.fromisoformat(old_day), "A")
    bindings = {}

    def pin(name, rows, cached=False):
        root = retained / name
        record = publish_revision(
            FixtureProvider(name, rows), "daily", None, root, receipt_name="receipt.json"
        )
        if cached:
            bindings[root] = record
        return PinInput(root, record.to_json(), record)

    def row(day, value):
        return {"day": day, "symbol": "A", "close": value}

    first_rows = [row(overlap_day, 10)]
    if kind == "current-week":
        first_rows.append(row(old_day, 1))
    first = pin("first", first_rows, kind != "new-new")
    second = pin("second", [row(overlap_day, 10 if equal else 99), row(gap_day, 2)])
    comparisons = []

    def tracked_compare(left, right, cells):
        comparisons.append(cells)
        return compare(left, right, cells)

    cache = CoverageCache(
        tmp_path / "index", retained, receipt_name="receipt.json", trusted_pin=bindings.get
    )
    args = {"cache": cache, "today": date(2024, 1, 16), "week_start": lambda day: date(2024, 1, 15)}
    args.update(
        demand=[old, overlap, gap], source="fixture", schema_version="1", capability_id="daily"
    )
    args.update(extractors=TrustedExtractors({("fixture", "1", "daily"): extract}))
    args.update(compatible=lambda reader: True, compare=tracked_compare)
    args.update(journal=RequestJournal(tmp_path / "journal"), manifest_path=tmp_path / "manifest")
    args.update(run_id="run", request_id="request")
    args["adapter_factory"] = lambda: (
        lambda gaps: [first, second] if kind == "new-new" else [second]
    )
    if equal or kind == "current-week":
        result = cached_preflight(**args)
        assert {reader.record.revision_id for reader in result} == {"first", "second"}
        assert comparisons == ([] if kind == "current-week" else [frozenset({overlap})])
    else:
        with pytest.raises(ValueError, match="first.*second"):
            cached_preflight(**args)
        assert comparisons == [frozenset({overlap})]
        assert '"status": "failure"' in (tmp_path / "manifest").read_text()
