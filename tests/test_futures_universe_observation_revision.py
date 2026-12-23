import hashlib
import json
from datetime import UTC, date, datetime
from typing import ClassVar

import pytest
from joseph_api import RevisionFile, RevisionRecord
from test_futures_universe_admitted_catalog import CUTOFF, DAY, PREV, admitted

from joseph_dal.coverage import Coverage, CoverageCell
from joseph_dal.futures_universe import FuturesUniverseFilter
from joseph_dal.preflight import SourceSpec, preflight
from joseph_dal.universe_filter import DataError, Resolved


class Observations:
    source = "test"
    schema_version = "1"
    read_policy = "strict_local"
    decoded_days: ClassVar[list[date]] = []

    @staticmethod
    def coverage(revision):
        data = json.loads(revision.read_bytes("data"))
        return Coverage(
            "test",
            "1",
            frozenset(
                CoverageCell(
                    "contract-observation", date.fromisoformat(row["trading_date"]), row["symbol"]
                )
                for row in data
            ),
            True,
        )

    @staticmethod
    def iter_events(revision, capability):
        for row in json.loads(revision.read_bytes("data")):
            Observations.decoded_days.append(date.fromisoformat(row["trading_date"]))
            for field in ("open_interest", "volume", "close", "amount"):
                if field in row:
                    row[field]["known_at"] = datetime.fromisoformat(row[field]["known_at"])
            yield (
                CoverageCell(capability, date.fromisoformat(row["trading_date"]), row["symbol"]),
                CUTOFF,
                row,
            )


def observations_for_rows(tmp_path, rows):
    root = tmp_path / "observation"
    root.mkdir()
    data = [
        {
            "symbol": row["symbol"],
            "trading_date": row.get("trading_date", PREV).isoformat(),
            **{
                key: {
                    "value": row[key],
                    "known_at": row["known_at"].isoformat(),
                    **(
                        {"basis": row["amount_basis"]}
                        if key == "amount" and "amount_basis" in row
                        else {}
                    ),
                }
                for key in ("open_interest", "volume", "close", "amount")
                if key in row
            },
        }
        for row in rows
    ]
    payload = json.dumps(data).encode()
    (root / "data").write_bytes(payload)
    files = (
        RevisionFile(path="data", size=len(payload), digest=hashlib.sha256(payload).hexdigest()),
    )
    record = RevisionRecord(
        capability_id="contract-observation",
        schema_version="1",
        source="test",
        revision_id="observation",
        content_digest=RevisionRecord.compute_content_digest(
            "contract-observation", "1", "test", files
        ),
        files=files,
    )
    (root / "receipt.json").write_text(record.to_json())
    return preflight(
        {CoverageCell("contract-observation", PREV, row["symbol"]) for row in rows},
        SourceSpec(Observations(), revisions=(root,)),
    )


def run(tmp_path, known_at):
    rows = [
        {
            "symbol": "A",
            "product": "CFFEX.IF",
            "listing_date": "2020-01-01",
            "maturity_date": "2024-02-01",
            "known_at": "2024-01-02T00:00:00+00:00",
        }
    ]
    return FuturesUniverseFilter().resolve(
        DAY,
        PREV,
        {
            "catalog": admitted(tmp_path, rows, True),
            "observations": observations_for_rows(
                tmp_path,
                [
                    {
                        "symbol": "A",
                        "known_at": known_at,
                        "open_interest": 10,
                        "volume": 4,
                        "close": 3,
                    }
                ],
            ),
            "cutoff": CUTOFF,
        },
        "CFFEX.IF%1",
        "i",
        {},
    )


def test_independent_admitted_observation_selects_candidate(tmp_path):
    result = run(tmp_path, CUTOFF)
    assert isinstance(result, Resolved)
    assert result.contract == "A"
    assert len(result.receipt.input_identities) == 2


def test_future_listed_contract_does_not_require_observation(tmp_path):
    rows = [
        {
            "symbol": "A",
            "product": "CFFEX.IF",
            "listing_date": "2020-01-01",
            "maturity_date": "2024-02-01",
            "known_at": CUTOFF.isoformat(),
        },
        {
            "symbol": "B",
            "product": "CFFEX.IF",
            "listing_date": "2024-02-01",
            "maturity_date": "2024-03-01",
            "known_at": CUTOFF.isoformat(),
        },
    ]
    result = FuturesUniverseFilter().resolve(
        DAY,
        PREV,
        {
            "catalog": admitted(tmp_path, rows, True),
            "observations": observations_for_rows(
                tmp_path,
                [{"symbol": "A", "known_at": CUTOFF, "open_interest": 10, "volume": 4, "close": 3}],
            ),
            "cutoff": CUTOFF,
        },
        "CFFEX.IF%1",
        "i",
        {},
    )
    assert isinstance(result, Resolved)
    assert result.contract == "A"


def test_overlapping_observation_revisions_are_rejected(tmp_path):
    from joseph_dal.preflight import PreflightResult

    (tmp_path / "a").mkdir()
    (tmp_path / "b").mkdir()
    row = {"symbol": "A", "known_at": CUTOFF, "open_interest": 10, "volume": 4, "close": 3}
    first = observations_for_rows(tmp_path / "a", [row])
    second = observations_for_rows(tmp_path / "b", [row])
    combined = PreflightResult(first.revisions + second.revisions, [], {})
    import pytest

    from joseph_dal.universe_filter import admitted_observations

    with pytest.raises(ValueError, match="overlapping observation revisions"):
        admitted_observations(
            combined, frozenset({CoverageCell("contract-observation", PREV, "A")})
        )


def test_observation_payload_day_must_match_admitted_cell(tmp_path, monkeypatch):
    original = Observations.iter_events

    def mislabeled(revision, capability):
        for cell, timestamp, event in original(revision, capability):
            event["trading_date"] = DAY.isoformat()
            yield cell, timestamp, event

    monkeypatch.setattr(Observations, "iter_events", staticmethod(mislabeled))
    assert isinstance(run(tmp_path, CUTOFF), DataError)


def test_late_field_clock_is_fatal(tmp_path):
    assert isinstance(run(tmp_path, datetime(2024, 1, 3, 9, tzinfo=UTC)), DataError)


def test_observation_demand_uses_admitted_catalog_and_eligible_symbols(tmp_path):
    rows = [
        {
            "symbol": "A",
            "product": "CFFEX.IF",
            "listing_date": "2020-01-01",
            "maturity_date": "2024-02-01",
            "known_at": CUTOFF.isoformat(),
        },
        {
            "symbol": "B",
            "product": "CFFEX.IF",
            "listing_date": "2024-02-01",
            "maturity_date": "2024-03-01",
            "known_at": CUTOFF.isoformat(),
        },
    ]
    demand = FuturesUniverseFilter().observation_demand(
        DAY, PREV, admitted(tmp_path, rows, True), CUTOFF, "CFFEX.IF%1"
    )
    assert demand.items == frozenset({CoverageCell("contract-observation", PREV, "A")})


def test_receipt_records_revision_identity(tmp_path):
    result = run(tmp_path, CUTOFF)
    assert isinstance(result, Resolved)
    assert any(
        "future-contract-catalog" in identity and "test" in identity and "catalog" in identity
        for identity in result.receipt.input_identities
    )
    assert any(
        "contract-observation" in identity and "observation" in identity
        for identity in result.receipt.input_identities
    )


def test_observation_cell_symbol_must_match_payload(tmp_path, monkeypatch):
    original = Observations.iter_events

    def wrong_cell(revision, capability):
        for cell, timestamp, event in original(revision, capability):
            yield CoverageCell(capability, cell.day, "B"), timestamp, event

    rows = [
        {"symbol": "A", "known_at": CUTOFF, "open_interest": 10, "volume": 4, "close": 3},
        {"symbol": "B", "known_at": CUTOFF, "open_interest": 1, "volume": 1, "close": 1},
    ]
    catalog = [
        {
            "symbol": symbol,
            "product": "CFFEX.IF",
            "listing_date": "2020-01-01",
            "maturity_date": "2024-02-01",
            "known_at": CUTOFF.isoformat(),
        }
        for symbol in ("A", "B")
    ]
    obs = observations_for_rows(tmp_path, rows)
    monkeypatch.setattr(Observations, "iter_events", staticmethod(wrong_cell))
    result = FuturesUniverseFilter().resolve(
        DAY,
        PREV,
        {"catalog": admitted(tmp_path, catalog, True), "observations": obs, "cutoff": CUTOFF},
        "CFFEX.IF%1",
        "i",
        {},
    )
    assert isinstance(result, DataError)


def test_observation_demand_rejects_catalog_alias_collision(tmp_path):
    rows = [
        {
            "symbol": code,
            "product": "CFFEX.IF",
            "listing_date": "2020-01-01",
            "maturity_date": "2024-02-01",
            "known_at": CUTOFF.isoformat(),
        }
        for code in ("IF2401.CFE", "CFFEX.IF2401")
    ]
    with pytest.raises(ValueError, match="conflicting contract metadata"):
        FuturesUniverseFilter().observation_demand(
            DAY, PREV, admitted(tmp_path, rows, True), CUTOFF, "CFFEX.IF%1"
        )
