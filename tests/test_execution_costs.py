import hashlib
import json
import traceback
from datetime import UTC, date, datetime
from pathlib import Path

import pytest
from joseph_api import RevisionFile, RevisionRecord

from joseph_dal import admit_revision


def revision(root: Path, rows: list[dict]):
    data = json.dumps(rows).encode()
    (root / "execution-costs.json").write_bytes(data)
    files = (
        RevisionFile(
            path="execution-costs.json", size=len(data), digest=hashlib.sha256(data).hexdigest()
        ),
    )
    rec = RevisionRecord(
        capability_id="execution-costs",
        schema_version="1",
        source="test",
        revision_id="r1",
        content_digest=RevisionRecord.compute_content_digest("execution-costs", "1", "test", files),
        files=files,
    )
    return admit_revision(root, rec.to_json(), rec)


def row(**updates):
    result = {
        "symbol": "IF",
        "trading_date": "2026-01-02",
        "known_at": "2026-01-02T01:00:00+00:00",
        "rate": 0.001,
        "fixed_per_lot": 2,
        "multiplier": 300,
    }
    result.update(updates)
    return result


def test_cost_interface_returns_record_and_receipt(tmp_path):
    from joseph_dal.execution_costs import CostRecord, ExecutionCostInputs

    admitted = revision(tmp_path, [row()])
    costs = ExecutionCostInputs(admitted)
    result = costs.cost("IF", date(2026, 1, 2), datetime(2026, 1, 2, 2, tzinfo=UTC))
    assert isinstance(result, CostRecord)
    assert (result.rate, result.fixed_per_lot, result.multiplier) == (0.001, 2, 300)
    assert costs.receipt == admitted.record
    with pytest.raises(ValueError):
        costs.cost("OTHER", date(2026, 1, 2), datetime(2026, 1, 2, 2, tzinfo=UTC))


def test_receipt_cannot_be_replaced(tmp_path):
    from joseph_dal.execution_costs import ExecutionCostInputs

    admitted = revision(tmp_path, [row()])
    costs = ExecutionCostInputs(admitted)
    with pytest.raises(AttributeError):
        costs.receipt = admitted.record.model_copy(update={"revision_id": "other"})
    assert costs.receipt == admitted.record
    assert costs.cost("IF", date(2026, 1, 2), datetime(2026, 1, 2, 2, tzinfo=UTC)).rate == 0.001


@pytest.mark.parametrize("field", ["trading_date", "known_at"])
def test_invalid_datetime_traceback_hides_input(tmp_path, field):
    from joseph_dal.execution_costs import ExecutionCostInputs

    canary = "sensitive-canary-83127"
    admitted = revision(tmp_path, [row(**{field: canary})])
    with pytest.raises(ValueError) as caught:
        ExecutionCostInputs(admitted)
    formatted = "".join(traceback.format_exception(caught.value))
    assert canary not in formatted


def test_reads_admitted_costs_and_identity(tmp_path):
    from joseph_dal.execution_costs import ExecutionCostInputs

    admitted = revision(tmp_path, [row(close_rate=0.002, close_today_fixed_per_lot=3)])
    costs = ExecutionCostInputs(admitted)
    value = costs.fee("IF", date(2026, 1, 2), datetime(2026, 1, 2, 2, tzinfo=UTC))
    assert (value.rate, value.fixed_per_lot, value.close_rate, value.close_today_fixed_per_lot) == (
        0.001,
        2,
        0.002,
        3,
    )
    assert costs.multiplier("IF", date(2026, 1, 2), datetime(2026, 1, 2, 2, tzinfo=UTC)) == 300
    assert costs.receipt == admitted.record


@pytest.mark.parametrize(
    "rows,symbol,day,at",
    [
        ([row()], "OTHER", date(2026, 1, 2), datetime(2026, 1, 2, 2, tzinfo=UTC)),
        ([row()], "IF", date(2026, 1, 3), datetime(2026, 1, 3, 2, tzinfo=UTC)),
        ([row()], "IF", date(2026, 1, 2), datetime(2026, 1, 2, 0, tzinfo=UTC)),
        (
            [row(), row(rate=0.002)],
            "IF",
            date(2026, 1, 2),
            datetime(2026, 1, 2, 2, tzinfo=UTC),
        ),
    ],
)
def test_missing_late_or_conflicting_inputs_fail_closed(tmp_path, rows, symbol, day, at):
    from joseph_dal.execution_costs import ExecutionCostInputs

    costs = ExecutionCostInputs(revision(tmp_path, rows))
    with pytest.raises(ValueError):
        costs.fee(symbol, day, at)


@pytest.mark.parametrize(
    "field,value",
    [
        ("rate", -1),
        ("fixed_per_lot", float("nan")),
        ("multiplier", 0),
        ("close_rate", float("inf")),
    ],
)
def test_invalid_numeric_fields_fail_closed(tmp_path, field, value):
    from joseph_dal.execution_costs import ExecutionCostInputs

    with pytest.raises(ValueError):
        ExecutionCostInputs(revision(tmp_path, [row(**{field: value})]))


def test_latest_visible_version_and_no_future_leak(tmp_path):
    from joseph_dal.execution_costs import ExecutionCostInputs

    costs = ExecutionCostInputs(
        revision(tmp_path, [row(), row(known_at="2026-01-02T03:00:00+00:00", rate=0.003)])
    )
    assert costs.fee("IF", date(2026, 1, 2), datetime(2026, 1, 2, 2, tzinfo=UTC)).rate == 0.001
    assert costs.fee("IF", date(2026, 1, 2), datetime(2026, 1, 2, 4, tzinfo=UTC)).rate == 0.003


def test_naive_query_fails(tmp_path):
    from joseph_dal.execution_costs import ExecutionCostInputs

    costs = ExecutionCostInputs(revision(tmp_path, [row()]))
    with pytest.raises(ValueError):
        costs.fee("IF", date(2026, 1, 2), datetime(2026, 1, 2, 2))


def test_serves_the_admitted_snapshot_after_file_mutation(tmp_path):
    from joseph_dal.execution_costs import ExecutionCostInputs

    costs = ExecutionCostInputs(revision(tmp_path, [row()]))
    (tmp_path / "execution-costs.json").write_text("[]")
    assert costs.fee("IF", date(2026, 1, 2), datetime(2026, 1, 2, 2, tzinfo=UTC)).rate == 0.001


def test_fee_reads_the_revision_once(tmp_path, monkeypatch):
    from joseph_dal.execution_costs import ExecutionCostInputs

    admitted = revision(tmp_path, [row(), row(symbol="IC", rate=0.002)])
    costs = ExecutionCostInputs(admitted)
    reads = []
    original = admitted.read_bytes
    monkeypatch.setattr(
        admitted, "read_bytes", lambda path: (reads.append(path), original(path))[1]
    )
    at = datetime(2026, 1, 2, 2, tzinfo=UTC)
    for _ in range(5):
        assert costs.fee("IF", date(2026, 1, 2), at).rate == 0.001
        assert costs.fee("IC", date(2026, 1, 2), at).rate == 0.002
    assert reads == []


def test_row_registration_matches_legacy_cost_demand(tmp_path):
    from joseph_dal.batch import select_preflight
    from joseph_dal.coverage import CoverageCell
    from joseph_dal.execution_costs import ExecutionCostInputs
    from joseph_dal.row_provider import RowProviderSpec
    from joseph_dal.row_registration import register_row_provider
    from joseph_dal.schemas import default_registry

    day = date(2026, 1, 2)
    cell = CoverageCell("execution-costs", day, None)
    records = [row(), row(known_at="2026-01-02T03:00:00+00:00", rate=0.003)]
    fields = ("rate", "fixed_per_lot", "multiplier")

    def fetch(cells):
        return [
            {
                "day": item["trading_date"],
                **item,
                "cell_symbol": None,
                "timestamp": item["known_at"],
            }
            for item in records
        ]

    spec = RowProviderSpec("cost-test", "execution-costs", fields, fields, lambda r: cell, fetch)
    reg = register_row_provider(spec, registry=default_registry())
    _, result = select_preflight(
        {cell},
        ["cost-test"],
        {"cost-test": reg},
        work_dir=tmp_path / "work",
        cache_dir=tmp_path / "cache",
    )
    admitted = result.revisions[0].revision
    legacy_dir = tmp_path / "legacy"
    legacy_dir.mkdir()
    legacy = ExecutionCostInputs(revision(legacy_dir, records))
    modern = ExecutionCostInputs(admitted)
    for hour in (2, 4):
        at = datetime(2026, 1, 2, hour, tzinfo=UTC)
        assert modern.fee("IF", day, at) == legacy.fee("IF", day, at)
    for symbol, at in (
        ("OTHER", datetime(2026, 1, 2, 2, tzinfo=UTC)),
        ("IF", datetime(2026, 1, 2, 0, tzinfo=UTC)),
    ):
        for costs in (legacy, modern):
            with pytest.raises(ValueError, match="missing or unavailable execution costs"):
                costs.fee(symbol, day, at)
