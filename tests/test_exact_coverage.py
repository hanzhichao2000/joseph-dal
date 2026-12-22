from __future__ import annotations

import hashlib
import json
from datetime import date
from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq
import pytest
from joseph_api import RevisionFile, RevisionRecord
from joseph_dal_cnequity.coverage import extract_coverage

from joseph_dal import RevisionVerificationError, admit_revision
from joseph_dal.coverage import Coverage, CoverageCell, coverage_gaps


def admitted(tmp_path: Path, capability: str, table: pa.Table, *, prefix: dict | None = None):
    data = tmp_path / f"{capability}.parquet"
    pq.write_table(table, data)
    paths = [data]
    if prefix is not None:
        declaration = tmp_path / f"{capability}.coverage.json"
        declaration.write_text(json.dumps({"calendar_unverified": prefix}))
        paths.append(declaration)
    files = tuple(
        RevisionFile(
            path=p.name, size=p.stat().st_size, digest=hashlib.sha256(p.read_bytes()).hexdigest()
        )
        for p in paths
    )
    rec = RevisionRecord(
        capability_id=capability,
        schema_version="cne-contract-0.25.0",
        source="cnequity@0.25.0",
        revision_id="r1",
        content_digest=RevisionRecord.compute_content_digest(
            capability, "cne-contract-0.25.0", "cnequity@0.25.0", files
        ),
        files=files,
    )
    return admit_revision(tmp_path, rec.to_json(), rec)


def test_calendar_batch_discovery_preflight_scoped_stream_and_pin(tmp_path: Path) -> None:
    import joseph_dal_cnequity

    from joseph_dal.batch import discover_batch_providers, select_preflight

    d1, d2 = date(2024, 1, 1), date(2024, 1, 2)
    rev = admitted(
        tmp_path,
        "trading_calendar",
        pa.table({"trade_date": [d1, d2], "is_trading": [False, True]}),
    )
    (tmp_path / "trading_calendar.revision.json").write_text(rev.record.to_json())
    provider = joseph_dal_cnequity.DAL_PROVIDERS["cnequity_calendar"]
    registrations = discover_batch_providers(
        [joseph_dal_cnequity], trusted_local_providers={"cnequity_calendar": provider}
    )
    cell = CoverageCell("trading-calendar", d2, None)
    with pytest.raises(ValueError, match="expected record"):
        select_preflight(
            {cell}, ["cnequity_calendar"], registrations, work_dir=tmp_path, revisions=(tmp_path,)
        )
    _, result = select_preflight(
        {cell},
        ["cnequity_calendar"],
        registrations,
        work_dir=tmp_path,
        revisions=(tmp_path,),
        expected_record=rev.record,
    )
    assert result.manifest["status"] == "success"
    rows = list(provider.iter_events_scoped(rev, "trading-calendar", cells=frozenset({cell})))
    assert len(rows) == 1 and rows[0][0] == cell and rows[0][2]["is_trading"] is True
    with pytest.raises(RevisionVerificationError):
        select_preflight(
            {cell},
            ["cnequity_calendar"],
            registrations,
            work_dir=tmp_path,
            revisions=(tmp_path,),
            expected_record=rev.record.model_copy(update={"source": "wrong"}),
        )


@pytest.mark.parametrize("reverse", [False, True])
def test_calendar_rejects_conflicting_known_at(tmp_path: Path, reverse: bool) -> None:
    from joseph_dal_cnequity import CnequityCalendarBatchProvider

    day = date(2024, 1, 2)
    known = ["2024-01-01T00:00:00Z", "2024-01-02T00:00:00Z"]
    if reverse:
        known.reverse()
    rev = admitted(
        tmp_path,
        "trading_calendar",
        pa.table({"trade_date": [day, day], "is_trading": [True, True], "known_at": known}),
    )
    with pytest.raises(ValueError, match="conflicting calendar rows"):
        list(CnequityCalendarBatchProvider.iter_events(rev, "trading_calendar"))


@pytest.mark.parametrize("reverse", [False, True])
@pytest.mark.parametrize(
    "values,conflict", [((True, 1), True), ((float("nan"), float("nan")), False)]
)
def test_calendar_duplicate_values_across_files(
    tmp_path: Path, reverse: bool, values: tuple, conflict: bool
) -> None:
    from joseph_dal_cnequity import CnequityCalendarBatchProvider

    day = date(2024, 1, 2)
    if reverse:
        values = values[::-1]
    paths = []
    for index, value in enumerate(values):
        path = tmp_path / f"calendar-{index}.parquet"
        pq.write_table(
            pa.table({"trade_date": [day], "is_trading": [True], "extra": [value]}), path
        )
        paths.append(path)
    files = tuple(
        RevisionFile(
            path=p.name, size=p.stat().st_size, digest=hashlib.sha256(p.read_bytes()).hexdigest()
        )
        for p in paths
    )
    capability, schema, source = "trading_calendar", "cne-contract-0.25.0", "cnequity@0.25.0"
    record = RevisionRecord(
        capability_id=capability,
        schema_version=schema,
        source=source,
        revision_id="r1",
        content_digest=RevisionRecord.compute_content_digest(capability, schema, source, files),
        files=files,
    )
    revision = admit_revision(tmp_path, record.to_json(), record)
    if conflict:
        with pytest.raises(ValueError, match="conflicting calendar rows"):
            list(CnequityCalendarBatchProvider.iter_events(revision, capability))
    else:
        assert len(list(CnequityCalendarBatchProvider.iter_events(revision, capability))) == 1


@pytest.mark.parametrize("reverse", [False, True])
@pytest.mark.parametrize("values", [([True], [False]), ({"value": True}, {"value": False})])
def test_calendar_preflight_rejects_nested_fields(
    tmp_path: Path, reverse: bool, values: tuple
) -> None:
    import joseph_dal_cnequity

    from joseph_dal.batch import discover_batch_providers, select_preflight
    from joseph_dal.exceptions import DalHostError

    day = date(2024, 1, 2)
    if reverse:
        values = values[::-1]
    revision = admitted(
        tmp_path,
        "trading_calendar",
        pa.table({"trade_date": [day, day], "is_trading": [True, True], "extra": values}),
    )
    (tmp_path / "trading_calendar.revision.json").write_text(revision.record.to_json())
    with pytest.raises(ValueError, match="calendar fields must be scalar"):
        extract_coverage(revision)
    provider = joseph_dal_cnequity.DAL_PROVIDERS["cnequity_calendar"]
    registrations = discover_batch_providers(
        [joseph_dal_cnequity], trusted_local_providers={"cnequity_calendar": provider}
    )
    with pytest.raises(DalHostError, match="failed coverage check \\(ValueError\\)"):
        select_preflight(
            {CoverageCell("trading-calendar", day, None)},
            ["cnequity_calendar"],
            registrations,
            work_dir=tmp_path,
            revisions=(tmp_path,),
            expected_record=revision.record,
        )


def test_calendar_allows_identical_rows(tmp_path: Path) -> None:
    from joseph_dal_cnequity import CnequityCalendarBatchProvider

    day = date(2024, 1, 2)
    rev = admitted(
        tmp_path,
        "trading_calendar",
        pa.table(
            {
                "trade_date": [day, day],
                "is_trading": [True, True],
                "known_at": ["2024-01-01T00:00:00Z"] * 2,
            }
        ),
    )
    assert len(list(CnequityCalendarBatchProvider.iter_events(rev, "trading_calendar"))) == 1


def test_host_preserves_interior_symbol_gap() -> None:
    day = date(2024, 1, 2)
    coverage = Coverage(
        "source",
        "schema",
        frozenset({CoverageCell("bars", day, "A"), CoverageCell("bars", day, "C")}),
        True,
    )
    demand = {CoverageCell("bars", day, symbol) for symbol in ("A", "B", "C")}
    assert coverage_gaps(demand, [coverage], source="source", schema_version="schema") == {
        CoverageCell("bars", day, "B")
    }


def test_host_matches_supported_snapshot_cell_exactly() -> None:
    snapshot = CoverageCell("instruments", None, None)
    coverage = Coverage("source", "schema", frozenset({snapshot}), True)
    demand = {
        snapshot,
        CoverageCell("other", None, None),
        CoverageCell("instruments", date(2024, 1, 2), None),
    }
    assert coverage_gaps(demand, [coverage], source="source", schema_version="schema") == {
        CoverageCell("other", None, None),
        CoverageCell("instruments", date(2024, 1, 2), None),
    }


def test_calendar_rows_only_cover_exact_verified_days(tmp_path: Path) -> None:
    d1, d2, d3 = date(2024, 1, 1), date(2024, 1, 2), date(2024, 1, 3)
    rev = admitted(
        tmp_path,
        "trading_calendar",
        pa.table({"trade_date": [d1, d3], "is_trading": [False, True]}),
    )
    coverage = extract_coverage(rev)
    demand = {CoverageCell("trading_calendar", d, None) for d in (d1, d2, d3)}
    assert coverage_gaps(
        demand, [coverage], source=rev.record.source, schema_version=rev.record.schema_version
    ) == {CoverageCell("trading_calendar", d2, None)}


def test_calendar_unverified_prefix_is_not_covered(tmp_path: Path) -> None:
    d1, d2 = date(2024, 1, 1), date(2024, 1, 2)
    rev = admitted(
        tmp_path,
        "trading_calendar",
        pa.table({"trade_date": [d1, d2], "is_trading": [True, True]}),
        prefix={"start": d1.isoformat(), "end": d1.isoformat()},
    )
    assert extract_coverage(rev).cells == frozenset({CoverageCell("trading_calendar", d2, None)})


def test_unsupported_symbol_rows_and_snapshot_are_not_coverage(tmp_path: Path) -> None:
    rev = admitted(
        tmp_path, "option_bars", pa.table({"trade_date": [date(2024, 1, 1)], "symbol": ["X"]})
    )
    result = extract_coverage(rev)
    demand = {
        CoverageCell("option_bars", date(2024, 1, 1), "X"),
        CoverageCell("option_bars", None, None),
    }
    assert not result.supported
    assert (
        coverage_gaps(
            demand, [result], source=rev.record.source, schema_version=rev.record.schema_version
        )
        == demand
    )


@pytest.mark.parametrize("capability", ["option_bars", "instruments", "sparse_events"])
def test_non_calendar_datasets_cannot_claim_coverage(tmp_path: Path, capability: str) -> None:
    day = date(2024, 1, 2)
    rev = admitted(tmp_path, capability, pa.table({"trade_date": [day], "symbol": ["X"]}))
    coverage = extract_coverage(rev)
    demand = {
        CoverageCell(capability, day, "X"),
        CoverageCell(capability, day, None),
        CoverageCell(capability, None, None),
    }
    assert not coverage.supported
    assert (
        coverage_gaps(
            demand, [coverage], source=rev.record.source, schema_version=rev.record.schema_version
        )
        == demand
    )


def test_source_and_schema_mismatch_rejected(tmp_path: Path) -> None:
    rev = admitted(
        tmp_path,
        "trading_calendar",
        pa.table({"trade_date": [date(2024, 1, 1)], "is_trading": [True]}),
    )
    result = extract_coverage(rev)
    for source, schema in [("other", rev.record.schema_version), (rev.record.source, "other")]:
        with pytest.raises(ValueError):
            coverage_gaps(set(), [result], source=source, schema_version=schema)


def test_changed_admitted_file_does_not_produce_coverage(tmp_path: Path) -> None:
    rev = admitted(
        tmp_path,
        "trading_calendar",
        pa.table({"trade_date": [date(2024, 1, 1)], "is_trading": [True]}),
    )
    (tmp_path / "trading_calendar.parquet").write_bytes(b"changed")
    with pytest.raises(RevisionVerificationError):
        extract_coverage(rev)


def test_conflicting_calendar_rows_fail_closed(tmp_path: Path) -> None:
    day = date(2024, 1, 1)
    rev = admitted(
        tmp_path,
        "trading_calendar",
        pa.table({"trade_date": [day, day], "is_trading": [True, False]}),
    )
    with pytest.raises(ValueError):
        extract_coverage(rev)


def test_calendar_coverage_does_not_read_parquet_into_memory(tmp_path, monkeypatch):
    from joseph_dal.verify import AdmittedRevision

    day = date(2024, 1, 2)
    rev = admitted(
        tmp_path, "trading_calendar", pa.table({"trade_date": [day], "is_trading": [True]})
    )

    def refuse(self, name):
        raise AssertionError("whole-file read forbidden")

    monkeypatch.setattr(AdmittedRevision, "read_bytes", refuse)
    assert extract_coverage(rev).cells == frozenset({CoverageCell("trading_calendar", day, None)})
