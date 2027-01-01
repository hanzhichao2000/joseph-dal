from __future__ import annotations

import json
from datetime import date
from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq
import pytest
from joseph_dal_cnequity.daily_batch import (
    CnequityDailyBatchProvider,
)

from joseph_dal.verify import admit_receipt_file


@pytest.fixture
def evidence(tmp_path: Path) -> tuple[Path, Path, Path, Path]:
    lake, notices = tmp_path / "lake", tmp_path / "notices"
    notices.mkdir()
    days = [date(2030, 1, i) for i in (7, 8, 9)]
    groups = {
        "daily_bars": [
            {
                "symbol": "000001.SH",
                "trade_date": days[0],
                "close": 10.0,
                "volume": 100,
            },
            {"symbol": "000001.SH", "trade_date": days[1], "close": 9.9, "volume": 100},
            {"symbol": "000001.SH", "trade_date": days[2], "close": 9.9, "volume": 100},
            {"symbol": "000002.SH", "trade_date": days[1], "close": 20.0, "volume": 10},
        ],
        "instruments": [
            {
                "symbol": "000001.SH",
                "list_date": days[0],
                "delist_date": None,
                "asset_type": "etf",
            },
            {
                "symbol": "000002.SH",
                "list_date": days[1],
                "delist_date": None,
                "asset_type": "etf",
            },
        ],
        "trading_calendar": [{"trade_date": day, "is_trading": True} for day in days],
        "trading_status": [{"symbol": "000002.SH", "trade_date": days[2], "is_trading": False}],
    }
    for group, rows in groups.items():
        directory = lake / group
        directory.mkdir(parents=True)
        pq.write_table(pa.Table.from_pylist(rows), directory / "part.parquet")
    (notices / "000001.html").write_text(
        "000001<table><tr>权益登记日 除息日</tr><tr>2030-01-07 2030-01-08 每10份派现金1元 2030-01-09</tr></table>"
    )
    (notices / "000002.html").write_text("000002<table><tr>权益登记日 除息日</tr></table>")
    interval = {"start": "2030-01-07", "end": "2030-01-09"}
    metadata = {
        "symbols": {"SSE.000001": "000001.SH", "SSE.000002": "000002.SH"},
        "halts": [{"symbol": "SSE.000002", "day": "2030-01-09"}],
        "conversions": [],
        "price_tolerance": 0.11,
        "coverage": {name: {**interval, "complete": True} for name in ("halts", "conversions")},
    }
    inventory = {
        "symbols": {
            "SSE.000001": {
                **interval,
                "complete": True,
                "archive": "notices/000001.html",
                "conversions": [],
                "events": [
                    {
                        "record": "2030-01-07",
                        "ex": "2030-01-08",
                        "cash": 0.1,
                        "payment": "2030-01-09",
                    }
                ],
            },
            "SSE.000002": {
                **interval,
                "complete": True,
                "archive": "notices/000002.html",
                "events": [],
                "conversions": [],
            },
        }
    }
    m, i = tmp_path / "metadata.json", tmp_path / "inventory.json"
    m.write_text(json.dumps(metadata))
    i.write_text(json.dumps(inventory))
    return lake, notices, m, i


def _validated_source(evidence, destination):
    import hashlib
    import shutil

    from joseph_api import RevisionFile, RevisionRecord, RevisionWindow
    from joseph_dal_cnequity.daily_batch import _normalize_source

    lake, notices, metadata, inventory = evidence
    destination.mkdir(parents=True)
    shutil.copytree(lake, destination / "lake")
    shutil.copytree(notices, destination / "notices")
    shutil.copyfile(metadata, destination / "daily-metadata.json")
    shutil.copyfile(inventory, destination / "action-inventory.json")
    files = tuple(
        RevisionFile(
            path=p.relative_to(destination).as_posix(),
            digest=hashlib.sha256(p.read_bytes()).hexdigest(),
            size=p.stat().st_size,
        )
        for p in sorted(destination.rglob("*"))
        if p.is_file()
    )
    digest = RevisionRecord.compute_content_digest("source-test", "1", "fixture", files)
    record = RevisionRecord(
        capability_id="source-test",
        schema_version="1",
        source="fixture",
        revision_id=digest,
        content_digest=digest,
        files=files,
        window=RevisionWindow(start=date(2030, 1, 7), end=date(2030, 1, 9)),
    )
    (destination / "source.json").write_text(record.to_json())
    revision = admit_receipt_file(destination, "source.json", record)
    return _normalize_source(revision)


def publish(evidence: tuple[Path, Path, Path, Path], dest: Path):
    from cne_legacy_fixture import restore

    source = dest.parent / (dest.name + "-source")
    _validated_source(evidence, source)
    record = restore("daily", dest)
    for entry in record.files:
        assert (source / entry.path).read_bytes() == (dest / entry.path).read_bytes()
    return record


def test_published_daily_subset_and_order(
    evidence: tuple[Path, Path, Path, Path], tmp_path: Path
) -> None:
    root = tmp_path / "daily"
    record = publish(evidence, root)
    expected = tmp_path / "expected.json"
    expected.write_text(record.to_json())
    config = {
        "universe": [{"symbol": "SSE.000002"}],
        "dal": {
            "revisions": {"daily_bars": [root]},
            "expected_records": {"daily_bars": expected},
        },
    }
    assert CnequityDailyBatchProvider.validate_daily_universe(config)
    listings, terms = CnequityDailyBatchProvider.daily_terms(config)
    assert CnequityDailyBatchProvider.verified_daily_terms(config) == (listings, terms, record)
    assert listings == {"SSE.000002": date(2030, 1, 8)}
    assert terms == {(date(2030, 1, 9), "SSE.000002"): {"tradable": False}}
    rev = admit_receipt_file(root, "daily_bars.revision.json", record)
    events = list(CnequityDailyBatchProvider.iter_events(rev, "daily_bars"))
    assert len(events) == 4
    assert type(events[0][2]["volume"]) is int
    assert [e[1] for e in events] == sorted(e[1] for e in events)
    from cne_legacy_fixture import restore

    calendar = restore("calendar", tmp_path / "calendar")
    assert calendar.capability_id == "trading_calendar"


@pytest.mark.parametrize(
    "case",
    [
        "missing_event",
        "unknown_row",
        "duplicate_event",
        "missing_archive",
        "halt",
        "gap",
        "conversion",
        "window",
    ],
)
def test_incomplete_or_conflicting_evidence_is_rejected(
    evidence: tuple[Path, Path, Path, Path], tmp_path: Path, case: str
) -> None:
    lake, notices, meta_path, inventory_path = evidence
    meta = json.loads(meta_path.read_text())
    inv = json.loads(inventory_path.read_text())
    if case == "missing_event":
        inv["symbols"]["SSE.000001"]["events"] = []
    elif case == "unknown_row":
        page = notices / "000001.html"
        page.write_text(page.read_text().replace("派现金", "派发现金"))
        inv["symbols"]["SSE.000001"]["events"] = []
    elif case == "duplicate_event":
        inv["symbols"]["SSE.000001"]["events"] *= 2
    elif case == "missing_archive":
        (notices / "000001.html").unlink()
    elif case == "halt":
        meta["halts"] = []
    elif case == "gap":
        path = lake / "daily_bars" / "part.parquet"
        pq.write_table(pq.read_table(path).slice(1), path)
    elif case == "conversion":
        meta["conversions"] = [
            {
                "day": "2030-01-09",
                "symbol": "SSE.000001",
                "split": 0.25,
                "round_up": False,
            }
        ]
    else:
        inv["symbols"]["SSE.000001"]["end"] = "2030-01-08"
    meta_path.write_text(json.dumps(meta))
    inventory_path.write_text(json.dumps(inv))
    with pytest.raises((ValueError, OSError)):
        publish(evidence, tmp_path / "bad")


def test_published_archive_tamper_is_refused(
    evidence: tuple[Path, Path, Path, Path], tmp_path: Path
) -> None:
    root = tmp_path / "daily"
    record = publish(evidence, root)
    (root / "notices" / "000001.html").write_text("tampered")
    with pytest.raises(Exception, match="digest|changed|verification|size"):
        admit_receipt_file(root, "daily_bars.revision.json", record)


def test_record_day_precedes_ex_date_across_holidays(
    evidence: tuple[Path, Path, Path, Path], tmp_path: Path
) -> None:
    lake, notices, _, inventory = evidence
    calendar = lake / "trading_calendar" / "part.parquet"
    table = pq.read_table(calendar)
    extra = pa.Table.from_pylist([{"trade_date": date(2030, 1, 4), "is_trading": True}])
    pq.write_table(pa.concat_tables([table, extra]), calendar)
    page = notices / "000001.html"
    page.write_text(
        "000001<table><tr>权益登记日 除息日</tr><tr>2030-01-04 2030-01-07 每10份派现金1元 2030-01-09</tr></table>"
    )
    data = json.loads(inventory.read_text())
    data["symbols"]["SSE.000001"]["events"][0].update(record="2030-01-04", ex="2030-01-07")
    inventory.write_text(json.dumps(data))
    _validated_source(evidence, tmp_path / "daily-source")
    data["symbols"]["SSE.000001"]["events"][0]["record"] = "2030-01-05"
    inventory.write_text(json.dumps(data))
    with pytest.raises(ValueError):
        _validated_source(evidence, tmp_path / "bad-source")


@pytest.mark.parametrize("alias", ["receipt", "symlink", "hardlink", "internal-copy"])
def test_expected_record_cannot_alias_or_reside_in_revision(
    evidence: tuple[Path, Path, Path, Path], tmp_path: Path, alias: str
) -> None:
    root = tmp_path / "daily"
    record = publish(evidence, root)
    receipt = root / "daily_bars.revision.json"
    if alias == "receipt":
        pin = receipt
    elif alias == "internal-copy":
        pin = root / "expected.json"
        pin.write_text(record.to_json())
    else:
        pin = tmp_path / "alias.json"
        if alias == "symlink":
            pin.symlink_to(receipt)
        else:
            import os

            os.link(receipt, pin)
    config = {
        "universe": [{"symbol": "SSE.000001"}],
        "dal": {"revisions": {"daily_bars": [root]}, "expected_records": {"daily_bars": pin}},
    }
    assert not CnequityDailyBatchProvider.validate_daily_universe(config)
    with pytest.raises(ValueError, match="independent"):
        CnequityDailyBatchProvider.daily_terms(config)


def test_missing_small_conversion_is_caught_by_independent_inventory(
    evidence: tuple[Path, Path, Path, Path], tmp_path: Path
) -> None:
    inventory = evidence[3]
    data = json.loads(inventory.read_text())
    data["symbols"]["SSE.000001"]["conversions"] = [
        {"day": "2030-01-09", "split": 1.05, "round_up": False}
    ]
    inventory.write_text(json.dumps(data))
    with pytest.raises(ValueError, match="conversion inventory"):
        publish(evidence, tmp_path / "bad")


def test_retired_publishers_refuse_before_reading_source(tmp_path):
    from joseph_dal_cnequity.daily_batch import publish_calendar_revision, publish_daily_revision

    day = date(2024, 1, 2)
    destination = tmp_path / "destination"
    with pytest.raises(ValueError, match="cnequity_daily_rows with spot-bar"):
        publish_daily_revision(
            tmp_path, tmp_path, tmp_path, tmp_path, destination, start=day, end=day
        )
    with pytest.raises(ValueError, match="cnequity_calendar_rows with trading-calendar"):
        publish_calendar_revision(tmp_path, destination, start=day, end=day)
    assert not destination.exists()


def test_dividend_uses_verified_per_unit_cash(evidence, tmp_path: Path) -> None:
    _, notices, _, inventory = evidence
    page = notices / "000001.html"
    page.write_text(page.read_text().replace("派现金1元", "派现金0.35元"))
    with pytest.raises(ValueError, match="action inventory differs"):
        _validated_source(evidence, tmp_path / "conflict")

    data = json.loads(inventory.read_text())
    data["symbols"]["SSE.000001"]["events"][0]["cash"] = "0.035"
    inventory.write_text(json.dumps(data))
    _, _, terms = _validated_source(evidence, tmp_path / "verified")
    dividend = terms[date(2030, 1, 8), "SSE.000001"]["dividend"]
    assert dividend == 0.035
    assert 4 * dividend == 0.14


@pytest.mark.parametrize("high", [11.0, 9.0, float("nan"), None])
def test_daily_raw_prices_are_preserved_only_when_valid(evidence, tmp_path, high):
    path = evidence[0] / "daily_bars" / "part.parquet"
    rows = pq.read_table(path).to_pylist()
    rows[0].update(open=9.75, high=high, low=9.5)
    pq.write_table(pa.Table.from_pylist(rows), path)
    if high != 11.0:
        with pytest.raises(ValueError, match="OHLC"):
            _validated_source(evidence, tmp_path / "invalid")
        return
    bars, _, _ = _validated_source(evidence, tmp_path / "valid")
    assert bars["SSE.000001", date(2030, 1, 7)] == {
        "open": 9.75,
        "high": 11.0,
        "low": 9.5,
        "close": 10.0,
        "volume": 100,
    }
    assert "open" not in bars["SSE.000001", date(2030, 1, 8)]


@pytest.mark.parametrize("cash", [0.035, "0.035"])
def test_action_cash_is_numeric_at_publication(evidence, tmp_path, cash):
    from datetime import datetime, timedelta

    from joseph_api import RevisionRecord
    from joseph_dal_cnequity.rows import corporate_action

    from joseph_dal.coverage import CoverageCell
    from joseph_dal.preflight import SourceSpec, preflight
    from joseph_dal.row_registration import register_row_provider
    from joseph_dal.schemas import default_registry
    from joseph_dal.streaming import open_stream

    _, notices, _, inventory = evidence
    page = notices / "000001.html"
    page.write_text(page.read_text().replace("派现金1元", "派现金0.35元"))
    data = json.loads(inventory.read_text())
    moment = datetime.fromisoformat("2030-01-06T14:30:00+08:00")
    data["symbols"]["SSE.000001"]["events"][0].update(
        cash=cash, event_id="notice-001", publication_timestamp=moment.isoformat()
    )
    inventory.write_text(json.dumps(data))
    source = tmp_path / "verified"
    _validated_source(evidence, source)
    record = RevisionRecord.model_validate_json((source / "source.json").read_text())
    spec = corporate_action(admit_receipt_file(source, "source.json", record))
    cell = CoverageCell("corporate-action", moment.date(), "SSE.000001")
    provider = register_row_provider(spec, registry=default_registry()).provider
    roots = tuple(provider().acquire(frozenset({cell}), target_dir=tmp_path))
    result = preflight({cell}, SourceSpec(provider, revisions=roots), persist_manifest=False)
    assert all(
        "cash_dividend" not in gap["missing_fields"] for gap in result.manifest["field_gaps"]
    )
    early = open_stream(
        result.revisions, "corporate-action", provider, cutoff=moment - timedelta(microseconds=1)
    )
    assert early.peek() is None
    visible = open_stream(result.revisions, "corporate-action", provider, cutoff=moment)
    row = visible.next()
    assert row["event_id"] == "notice-001"
    assert type(row["cash_dividend"]) is float
    assert row["cash_dividend"] == 0.035
