from __future__ import annotations

import importlib.util
import shutil
from datetime import date, datetime, timedelta
from pathlib import Path

import pytest
from joseph_api import RevisionRecord
from joseph_dal_cnequity.daily_batch import CnequityDailyBatchProvider
from joseph_dal_cnequity.rows import spot_bar, trading_calendar

from joseph_dal.batch import _BatchSource, discover_batch_providers
from joseph_dal.coverage import CoverageCell
from joseph_dal.preflight import SourceSpec, preflight
from joseph_dal.row_store import write_rows
from joseph_dal.schemas import default_registry
from joseph_dal.streaming import open_stream
from joseph_dal.verify import admit_receipt_file


@pytest.fixture
def sample_module():
    path = Path(__file__).resolve().parents[3] / "tests/test_cnequity_daily_batch.py"
    spec = importlib.util.spec_from_file_location("daily_sample", path)
    assert spec and spec.loader
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def test_rows_match_original_pin_and_dal_writer(sample_module, tmp_path: Path):
    root = tmp_path / "revision"
    from cne_legacy_fixture import restore

    sample_module.evidence.__wrapped__(tmp_path)
    record = restore("daily", root)
    revision = admit_receipt_file(root, "daily_bars.revision.json", record)
    legacy = list(CnequityDailyBatchProvider.iter_events(revision, "daily_bars"))
    from joseph_dal_cnequity.legacy_adapter import daily_adapter

    bridge = daily_adapter()
    original_cells = frozenset(
        CoverageCell("spot-bar", cell.day, cell.symbol) for cell, _, _ in legacy
    )
    checked = preflight(
        original_cells,
        SourceSpec(bridge.provider, revisions=(root,)),
        expected_record=record,
        persist_manifest=False,
    )
    assert not checked.gaps
    bridged = list(
        bridge.provider.iter_events_scoped(
            checked.revisions[0].revision, "spot-bar", cells=original_cells
        )
    )
    assert [(cell.day, cell.symbol, stamp, row) for cell, stamp, row in bridged] == [
        (cell.day, cell.symbol, stamp, row) for cell, stamp, row in legacy
    ]

    # A separate source record covers raw files, without publishing a legacy DAL revision.
    source = tmp_path / "source"
    source.mkdir()
    shutil.copytree(tmp_path / "lake", source / "lake")
    shutil.copytree(tmp_path / "notices", source / "notices")
    shutil.copyfile(tmp_path / "metadata.json", source / "daily-metadata.json")
    shutil.copyfile(tmp_path / "inventory.json", source / "action-inventory.json")
    import hashlib

    from joseph_api import RevisionFile

    entries = tuple(
        RevisionFile(
            path=p.relative_to(source).as_posix(),
            digest=hashlib.sha256(p.read_bytes()).hexdigest(),
            size=p.stat().st_size,
        )
        for p in sorted(source.rglob("*"))
        if p.is_file()
    )
    digest = RevisionRecord.compute_content_digest("source-test", "1", "cne-test", entries)
    source_record = RevisionRecord(
        capability_id="source-test",
        schema_version="1",
        source="cne-test",
        revision_id=f"source-test:{digest}",
        content_digest=digest,
        files=entries,
        window=record.window,
    )
    (source / "source.json").write_text(source_record.to_json())
    expected = tmp_path / "source-expected.json"
    expected.write_text(source_record.to_json())
    import joseph_dal_cnequity.rows as module

    settings = {
        name: {"root": str(source), "receipt": "source.json", "expected_record": str(expected)}
        for name in module.DAL_PROVIDERS
    }
    registrations = discover_batch_providers(
        [module], schemas=default_registry(), provider_settings=settings, controlled=True
    )
    provider = spot_bar(revision)
    cells = frozenset(CoverageCell("spot-bar", cell.day, cell.symbol) for cell, _, _ in legacy)
    assert provider.pit_fields == ("close",)
    assert provider.source != f"cnequity-daily:{revision.record.content_digest}"
    rows = list(provider.fetch(cells))
    assert len(rows) == len(legacy)
    for row, (cell, timestamp, old) in zip(rows, legacy, strict=True):
        assert (row["symbol"], row["day"], row["bar_timestamp"]) == (
            cell.symbol,
            cell.day,
            timestamp,
        )
        assert row["known_at"] == row["timestamp"] and row["availability_basis"] == "assumed"
        assert datetime.fromisoformat(old["known_at"]) == timestamp
        assert (row["close"], row["volume"], row["asset_type"]) == (
            old["close"],
            old["volume"],
            old["asset_type"],
        )
    write_rows(
        ((provider.cell_key(row), row) for row in rows),
        spec=provider,
        schema_version="1",
        out_dir=tmp_path / "dal",
    )
    for name, demand in (("cnequity_daily_rows", cells),):
        registration = registrations[name]
        batch = _BatchSource(
            registration,
            registration.capabilities["spot-bar"],
            "local_first",
            tmp_path / "work",
            tmp_path / "target",
        )
        roots = tuple(batch.acquire(demand))
        result = preflight(
            demand, SourceSpec(registration.provider, revisions=roots), persist_manifest=False
        )
        assert not result.gaps
        admitted = result.revisions[0].revision
        scoped = list(
            registration.provider.iter_events_scoped(
                admitted, "spot-bar", cells=frozenset({next(iter(cells))})
            )
        )
        assert len(scoped) == 1
        actual = list(registration.provider.iter_events_scoped(admitted, "spot-bar", cells=cells))
        assert all(
            r["known_at"] == t and r["availability_basis"] == "assumed" for _, t, r in actual
        )
        assert {
            (c.symbol, c.day, t - timedelta(hours=3), row["close"], row["volume"])
            for c, t, row in actual
        } == {(c.symbol, c.day, t, row["close"], row["volume"]) for c, t, row in legacy}
    calendar = trading_calendar(revision)
    requested = frozenset(
        CoverageCell("trading-calendar", date(2030, 1, day), None) for day in (7, 8, 9)
    )
    assert calendar.pit_fields == ()
    assert calendar.source != f"cnequity-calendar:{revision.record.content_digest}"
    calendar_rows = list(calendar.fetch(requested))
    assert all("known_at" not in r and r["availability_basis"] == "assumed" for r in calendar_rows)
    assert [row["is_trading"] for row in calendar_rows] == [True, True, True]
    write_rows(
        ((calendar.cell_key(row), row) for row in calendar_rows),
        spec=calendar,
        schema_version="1",
        out_dir=tmp_path / "calendar",
    )

    registration = registrations["cnequity_calendar_rows"]
    batch = _BatchSource(
        registration,
        registration.capabilities["trading-calendar"],
        "local_first",
        tmp_path / "work-cal",
        tmp_path / "target-cal",
    )
    roots = tuple(batch.acquire(requested))
    result = preflight(
        requested, SourceSpec(registration.provider, revisions=roots), persist_manifest=False
    )
    assert not result.gaps
    admitted = result.revisions[0].revision
    assert (
        len(
            list(
                registration.provider.iter_events_scoped(
                    admitted, "trading-calendar", cells=frozenset({next(iter(requested))})
                )
            )
        )
        == 1
    )

    action_cell = CoverageCell("corporate-action", date(2030, 1, 6), "SSE.000001")
    action = registrations["cnequity_action_rows"].provider.row_spec
    with pytest.raises(ValueError, match="event_id"):
        list(action.fetch(frozenset({action_cell})))
    import json

    inventory = source / "action-inventory.json"
    document = json.loads(inventory.read_text())
    event = document["symbols"]["SSE.000001"]["events"][0]
    event["event_id"] = "notice-001"
    inventory.write_text(json.dumps(document))

    def attest_source():
        files = tuple(
            RevisionFile(
                path=p.relative_to(source).as_posix(),
                digest=hashlib.sha256(p.read_bytes()).hexdigest(),
                size=p.stat().st_size,
            )
            for p in sorted(source.rglob("*"))
            if p.is_file() and p.name != "source.json"
        )
        digest = RevisionRecord.compute_content_digest("source-test", "1", "cne-test", files)
        new_record = source_record.model_copy(
            update={
                "files": files,
                "content_digest": digest,
                "revision_id": f"source-test:{digest}",
            }
        )
        (source / "source.json").write_text(new_record.to_json())
        expected.write_text(new_record.to_json())
        return module.action_source(
            root=str(source), receipt="source.json", expected_record=str(expected)
        )

    with pytest.raises(ValueError, match="timezone-aware"):
        list(attest_source().fetch(frozenset({action_cell})))
    event["publication_timestamp"] = "2030-01-06T14:30:00+08:00"
    inventory.write_text(json.dumps(document))
    action = attest_source()
    (event_row,) = action.fetch(frozenset({action_cell}))
    assert event_row["cash_dividend"] == 0.1
    assert event_row["record_date"] == date(2030, 1, 7)
    assert event_row["known_at"] == datetime.fromisoformat("2030-01-06T14:30:00+08:00")
    from joseph_dal.row_registration import register_row_provider

    registration = register_row_provider(action, registry=default_registry())
    batch = _BatchSource(
        registration,
        registration.capabilities["corporate-action"],
        "local_first",
        tmp_path / "work-action",
        tmp_path / "target-action",
    )
    roots = tuple(batch.acquire(frozenset({action_cell})))
    result = preflight(
        {action_cell}, SourceSpec(registration.provider, revisions=roots), persist_manifest=False
    )
    assert not result.gaps
    moment = event_row["known_at"]
    early = open_stream(
        result.revisions,
        "corporate-action",
        registration.provider,
        cutoff=moment - timedelta(microseconds=1),
    )
    assert early.peek() is None
    visible = open_stream(
        result.revisions, "corporate-action", registration.provider, cutoff=moment
    )
    assert visible.next()["event_id"] == "notice-001"
    metadata = source / "daily-metadata.json"
    meta = json.loads(metadata.read_text())
    conversion = {"day": "2030-01-09", "split": 1.05, "round_up": False}
    document["symbols"]["SSE.000001"]["conversions"].append(
        {
            **conversion,
            "event_id": "conversion-001",
            "publication_timestamp": "2030-01-06T15:00:00+08:00",
        }
    )
    meta["conversions"].append({**conversion, "symbol": "SSE.000001"})
    inventory.write_text(json.dumps(document))
    metadata.write_text(json.dumps(meta))
    action = attest_source()
    facts = list(action.fetch(frozenset({action_cell})))
    assert [fact["event_id"] for fact in facts] == ["notice-001", "conversion-001"]
    assert facts[1]["conversion_ratio"] == 1.05
    assert facts[1]["missing"] == ["record_date", "payment_date", "cash_dividend"]
    conversion_registration = register_row_provider(action, registry=default_registry())
    conversion_batch = _BatchSource(
        conversion_registration,
        conversion_registration.capabilities["corporate-action"],
        "local_first",
        tmp_path / "work-conversion",
        tmp_path / "target-conversion",
    )
    conversion_roots = tuple(conversion_batch.acquire(frozenset({action_cell})))
    conversion_result = preflight(
        {action_cell},
        SourceSpec(conversion_registration.provider, revisions=conversion_roots),
        persist_manifest=False,
    )
    assert not conversion_result.gaps
    document["symbols"]["SSE.000001"]["conversions"].clear()
    meta["conversions"].clear()
    metadata.write_text(json.dumps(meta))
    event["publication_timestamp"] = "2030-01-07T14:30:00+08:00"
    inventory.write_text(json.dumps(document))
    with pytest.raises(ValueError, match="publication must precede"):
        list(attest_source().fetch(frozenset({action_cell})))

    # Keep archive and independent inventory consistent while making event order illegal.
    import json

    inventory = source / "action-inventory.json"
    document = json.loads(inventory.read_text())
    document["symbols"]["SSE.000001"]["events"][0]["payment"] = "2030-01-07"
    inventory.write_text(json.dumps(document))
    notice = source / "notices/000001.html"
    notice.write_text(notice.read_text().replace("2030-01-09", "2030-01-07"))
    entries = tuple(
        RevisionFile(
            path=p.relative_to(source).as_posix(),
            digest=hashlib.sha256(p.read_bytes()).hexdigest(),
            size=p.stat().st_size,
        )
        for p in sorted(source.rglob("*"))
        if p.is_file() and p.name != "source.json"
    )
    digest = RevisionRecord.compute_content_digest("source-test", "1", "cne-test", entries)
    invalid = source_record.model_copy(
        update={"files": entries, "content_digest": digest, "revision_id": f"source-test:{digest}"}
    )
    (source / "source.json").write_text(invalid.to_json())
    expected.write_text(invalid.to_json())
    provider = module.spot_bar_source(
        root=str(source), receipt="source.json", expected_record=str(expected)
    )
    with pytest.raises(ValueError, match="invalid distribution"):
        list(provider.fetch(cells))
    with pytest.raises(ValueError, match="outside the source"):
        module.spot_bar_source(
            root=str(source), receipt="source.json", expected_record=str(source / "source.json")
        )


@pytest.mark.parametrize("hour", [None, 8, 11])
def test_live_lake_rows_distinguish_assumed_availability(tmp_path, monkeypatch, hour):
    import json
    from datetime import UTC
    from types import SimpleNamespace

    import pyarrow as pa
    import pyarrow.parquet as pq
    from joseph_dal_cnequity import CnequityProvider
    from joseph_dal_cnequity.daily import DailySource

    day = date(2024, 1, 2)
    current = {"dataset": "daily_bars", "current": True, "revision_id": "one"}
    report = json.dumps({"meta_root": "local", "objects": [current]})
    monkeypatch.setattr(
        "joseph_dal_cnequity.daily.subprocess.run",
        lambda *args, **kwargs: SimpleNamespace(stdout=report),
    )

    def export(root, window, datasets):
        folder = root / "daily_bars"
        folder.mkdir()
        data = [{"symbol": "510050.SH", "trade_date": day, "close": 10, "volume": 10}]
        if hour is not None:
            data[0]["source_known_at" if hour == 11 else "known_at"] = datetime(
                2024, 1, 2, hour, tzinfo=UTC
            )
        pq.write_table(pa.Table.from_pylist(data), folder / "bars.parquet")
        return {"exported": [current]}

    provider = CnequityProvider(source_version="0.25.0")
    monkeypatch.setattr(provider, "_export_raw", export)
    source = DailySource(provider, tmp_path, "cne", {day})
    spec = source.row_spec()
    assert spec.pit_fields == ("close",)
    assert spec.source != f"cnequity-daily:{source.work_dir.name}"
    (row,) = spec.fetch(frozenset({CoverageCell("spot-bar", day, "510050.SH")}))
    assert row["known_at"] == row["timestamp"] == datetime(2024, 1, 2, hour or 10, tzinfo=UTC)
    assert (row["availability_basis"] == "assumed") == (hour is None)
