from __future__ import annotations

import math
from datetime import UTC, date, datetime
from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq
import pytest
from joseph_api import Bar
from joseph_dal_cnequity import CnequityProvider
from joseph_dal_cnequity.futures import CnequityFuturesReader, futures_module

from joseph_dal.batch import discover_batch_providers, select_preflight
from joseph_dal.coverage import CoverageCell
from joseph_dal.exceptions import RevisionVerificationError
from joseph_dal.preflight import SourceSpec, preflight
from joseph_dal.protocols import Window
from joseph_dal.streaming import open_stream
from joseph_dal.verify import admit_receipt_file


def _label(day: date) -> tuple[datetime, datetime]:
    stamp = datetime.combine(day, datetime.min.time(), tzinfo=UTC)
    return stamp, stamp


def _revision(tmp_path: Path, monkeypatch: pytest.MonkeyPatch, days=(2, 3)) -> Path:
    provider = CnequityProvider(source_version="0.25.0")
    rows = [
        {
            "trade_date": date(2024, 1, 3),
            "exchange": "CFE",
            "exchange_code": "IC2401",
            "open": None,
            "high": 5.0,
            "low": 3.0,
            "close": 4.5,
            "volume": None,
            "open_interest": None,
            "settle": None,
            "pre_settle": None,
        },
        {
            "trade_date": date(2024, 1, 2),
            "exchange": "CFE",
            "exchange_code": "IC2401",
            "open": 3.0,
            "high": 4.0,
            "low": 2.0,
            "close": 3.5,
            "volume": 12,
            "open_interest": 0,
            "settle": 3.7,
            "pre_settle": 2.5,
        },
    ]

    rows = [row for row in rows if row["trade_date"].day in days]

    def export_raw(out: Path, window: Window | None, datasets: list[str]) -> dict:
        directory = out / "futures_bars"
        directory.mkdir()
        pq.write_table(pa.Table.from_pylist(rows), directory / "data.parquet")
        return {"exported": [{"dataset": "futures_bars", "revision_id": "synthetic"}]}

    monkeypatch.setattr(provider, "_export_raw", export_raw)
    root = tmp_path / "revision"
    provider.export("futures_bars", Window(start=date(2024, 1, 2), end=date(2024, 1, 3)), root)
    return root


def _module(root: Path):
    return futures_module(admit_receipt_file(root, CnequityFuturesReader.receipt_name))


def test_plugin_offline_declarations_register_with_runtime_registry():
    from joseph_api.env import Registry
    from joseph_dal_cnequity import DAL_PROVIDERS

    registry = Registry()
    for provider in DAL_PROVIDERS.values():
        for declaration in getattr(provider, "offline_declarations", ()):
            registry.reserve(declaration.owner, f"JOSEPH_{declaration.owner.upper()}_")
            registry.register(declaration)
    registry.finalize()


@pytest.mark.parametrize(
    "legacy", ["CNEQUITY_FUTURES_CLOSED_WEEK_BEFORE", "CNEQUITY_FUTURES_BAR_TIMES"]
)
@pytest.mark.parametrize("location", ["environment", "offline_config"])
@pytest.mark.parametrize("mixed", [False, True])
@pytest.mark.parametrize("bound", [False, True])
def test_futures_rejects_legacy_configuration(
    tmp_path, monkeypatch, legacy, location, mixed, bound
):
    import joseph_dal_cnequity as plugin

    from joseph_dal.exceptions import ProviderDiscoveryError

    config = {}
    if mixed:
        config = {
            "JOSEPH_CNEQUITY_FUTURES_CLOSED_WEEK_BEFORE": "2024-01-08",
            "JOSEPH_CNEQUITY_FUTURES_BAR_TIMES": "{}",
        }
    module = _module(_revision(tmp_path, monkeypatch)) if bound else plugin
    if location == "environment":
        monkeypatch.setenv(legacy, "secret-canary")
    else:
        config[legacy] = "secret-canary"
    with pytest.raises(ProviderDiscoveryError, match=legacy) as exc:
        discover_batch_providers([module], offline_config=config)
    assert "secret-canary" not in str(exc.value)


def test_futures_requires_admission_and_freezes_times(tmp_path, monkeypatch):
    import joseph_dal_cnequity as plugin

    from joseph_dal.exceptions import DalHostError

    root = _revision(tmp_path, monkeypatch)
    config = {
        "JOSEPH_CNEQUITY_FUTURES_CLOSED_WEEK_BEFORE": "2024-01-08",
        "JOSEPH_CNEQUITY_FUTURES_BAR_TIMES": '{"2024-01-02":["2024-01-02T01:00:00+00:00","2024-01-02T07:00:00+00:00"]}',
    }
    name = "cnequity_futures"
    unbound = discover_batch_providers([plugin], offline_config=config)
    assert {field.name for field in unbound[name].provider.offline_declarations} == set(config)
    with pytest.raises(TypeError, match="admitted revision"):
        futures_module(root)
    with pytest.raises(DalHostError, match="failed offline configuration"):
        select_preflight(
            [CoverageCell("futures_bars", date(2024, 1, 2), "CFFEX.IC2401")],
            [name],
            unbound,
            work_dir=tmp_path / "work",
            cache_dir=tmp_path / "cache",
        )
    bound = discover_batch_providers([_module(root)], offline_config=config)
    session = bound[name].provider.offline_session(config)
    day = date(2024, 1, 2)
    with pytest.raises(TypeError):
        session.times[day] = _label(day)
    assert session.times[day][1] == datetime(2024, 1, 2, 7, tzinfo=UTC)
    (root / "futures_bars" / "data.parquet").write_bytes(b"changed")
    with pytest.raises(DalHostError, match=r"failed acquisition \(RevisionVerificationError\)"):
        select_preflight(
            [CoverageCell("futures_bars", day, "CFFEX.IC2401")],
            [name],
            bound,
            work_dir=tmp_path / "work",
            cache_dir=tmp_path / "cache",
        )


def test_futures_batch_cold_and_warm_cache(tmp_path, monkeypatch):
    root = _revision(tmp_path, monkeypatch)
    providers = discover_batch_providers(
        [_module(root)],
        offline_config={
            "JOSEPH_CNEQUITY_FUTURES_CLOSED_WEEK_BEFORE": "2024-01-08",
            "JOSEPH_CNEQUITY_FUTURES_BAR_TIMES": '{"2024-01-02":["2024-01-02T01:00:00+00:00","2024-01-02T07:00:00+00:00"]}',
        },
    )
    name = "cnequity_futures"
    assert name in providers
    cell = CoverageCell("futures_bars", date(2024, 1, 2), "CFFEX.IC2401")
    results = []
    for _ in range(2):
        _, result = select_preflight(
            [cell, cell],
            [name],
            providers,
            work_dir=tmp_path / "work",
            cache_dir=tmp_path / "cache",
        )
        stream = open_stream(result.revisions, "futures_bars")
        results.append((result, stream.next()))
        stream.close()
    first, second = (bar.model_dump(mode="json") for _, bar in results)
    assert first.keys() == second.keys()
    for key in first:
        if isinstance(first[key], float) and math.isnan(first[key]):
            assert math.isnan(second[key])
        else:
            assert first[key] == second[key]
    assert first["close"] == 3.5
    assert results[0][0].manifest["host_counters"]["dispatch_attempts"] == 1
    assert results[1][0].manifest["host_counters"]["dispatch_attempts"] == 0
    assert results[0][0].manifest["revisions"][0]["record"]["source"] == "cnequity@0.25.0"
    assert (
        results[0][0].manifest["revisions"][0]["record"]["schema_version"] == "cne-contract-0.25.0"
    )

    missing = CoverageCell("futures_bars", date(2024, 1, 4), "CFFEX.IC2401")
    from joseph_dal.preflight import GapError

    with pytest.raises(GapError) as error:
        select_preflight(
            [missing], [name], providers, work_dir=tmp_path / "work", cache_dir=tmp_path / "cache"
        )
    assert error.value.gaps == {missing}
    missing_symbol = CoverageCell("futures_bars", date(2024, 1, 2), "CFFEX.IC9999")
    with pytest.raises(GapError) as error:
        select_preflight(
            [missing_symbol],
            [name],
            providers,
            work_dir=tmp_path / "work",
            cache_dir=tmp_path / "cache",
        )
    assert error.value.gaps == {missing_symbol}


def test_preflight_streams_standard_bars_from_verified_revision(tmp_path, monkeypatch):
    root = _revision(tmp_path, monkeypatch)
    reader = CnequityFuturesReader("cnequity@0.25.0", _label)
    demand = {CoverageCell("futures_bars", date(2024, 1, day), "CFFEX.IC2401") for day in (2, 3)}
    result = preflight(demand, SourceSpec(reader, revisions=(root,)))
    stream = open_stream(result.revisions, "futures_bars")
    first, second = stream.next(), stream.next()
    with pytest.raises(StopIteration):
        stream.next()
    stream.close()

    assert isinstance(first, Bar) and first.symbol == "CFFEX.IC2401"
    assert first.start == _label(date(2024, 1, 2))[0]
    assert first.close == 3.5 and first.open_interest == 0
    assert first.extra == {"settle": 3.7, "pre_settle": 2.5}
    assert second.start == _label(date(2024, 1, 3))[0]
    assert math.isnan(second.open_interest) and math.isnan(second.volume)
    assert math.isnan(second.open)
    assert second.extra == {} and math.isnan(second.adj_close)


def test_stream_rejects_changed_revision(tmp_path, monkeypatch):
    root = _revision(tmp_path, monkeypatch)
    reader = CnequityFuturesReader("cnequity@0.25.0", _label)
    demand = {CoverageCell("futures_bars", date(2024, 1, 2), "CFFEX.IC2401")}
    result = preflight(demand, SourceSpec(reader, revisions=(root,)))
    (root / "futures_bars" / "data.parquet").write_bytes(b"changed")
    with pytest.raises(RevisionVerificationError):
        open_stream(result.revisions, "futures_bars").peek()


def test_futures_batch_rejects_wrong_identity(tmp_path, monkeypatch):
    root = _revision(tmp_path, monkeypatch)
    receipt = root / "futures_bars.revision.json"
    receipt.write_text(receipt.read_text().replace("cnequity@0.25.0", "cnequity@0.24.0"))
    with pytest.raises(RevisionVerificationError):
        _module(root)


def test_futures_batch_does_not_mix_closed_and_open_days(tmp_path, monkeypatch):
    import json

    root = _revision(tmp_path, monkeypatch)
    times = {
        f"2024-01-0{day}": [f"2024-01-0{day}T01:00:00+00:00", f"2024-01-0{day}T07:00:00+00:00"]
        for day in (2, 3)
    }
    providers = discover_batch_providers(
        [_module(root)],
        offline_config={
            "JOSEPH_CNEQUITY_FUTURES_CLOSED_WEEK_BEFORE": "2024-01-03",
            "JOSEPH_CNEQUITY_FUTURES_BAR_TIMES": json.dumps(times),
        },
    )
    cells = [CoverageCell("futures_bars", date(2024, 1, day), "CFFEX.IC2401") for day in (2, 3)]
    for demand, dispatches in ((cells, 1), (cells, 1), (cells[:1], 0)):
        _, result = select_preflight(
            demand,
            ["cnequity_futures"],
            providers,
            work_dir=tmp_path / "work",
            cache_dir=tmp_path / "cache",
        )
        assert result.manifest["host_counters"]["dispatch_attempts"] == dispatches
        assert len(result.revisions) == 1
        assert result.revisions[0].scope == frozenset(demand)


def test_futures_batch_closed_week_boundary(tmp_path, monkeypatch):
    root = _revision(tmp_path, monkeypatch)
    providers = discover_batch_providers(
        [_module(root)],
        offline_config={
            "JOSEPH_CNEQUITY_FUTURES_CLOSED_WEEK_BEFORE": "2024-01-03",
            "JOSEPH_CNEQUITY_FUTURES_BAR_TIMES": '{"2024-01-03":["2024-01-03T01:00:00+00:00","2024-01-03T07:00:00+00:00"]}',
        },
    )
    counts = []
    for _ in range(2):
        cell = CoverageCell("futures_bars", date(2024, 1, 3), "CFFEX.IC2401")
        _, result = select_preflight(
            [cell],
            ["cnequity_futures"],
            providers,
            work_dir=tmp_path / "work",
            cache_dir=tmp_path / "cache",
        )
        counts.append(result.manifest["host_counters"]["dispatch_attempts"])
    assert counts == [1, 1]


def test_futures_batch_uses_caller_times_for_bar_and_peek(tmp_path, monkeypatch):
    import json

    root = _revision(tmp_path, monkeypatch)
    times = {"2024-01-02": ["2024-01-02T01:00:00+00:00", "2024-01-02T07:00:00+00:00"]}
    providers = discover_batch_providers(
        [_module(root)],
        offline_config={
            "JOSEPH_CNEQUITY_FUTURES_CLOSED_WEEK_BEFORE": "2024-01-08",
            "JOSEPH_CNEQUITY_FUTURES_BAR_TIMES": json.dumps(times),
        },
    )
    cell = CoverageCell("futures_bars", date(2024, 1, 2), "CFFEX.IC2401")
    _, result = select_preflight(
        [cell],
        ["cnequity_futures"],
        providers,
        work_dir=tmp_path / "work",
        cache_dir=tmp_path / "cache",
    )
    stream = open_stream(result.revisions, "futures_bars")
    assert stream.peek() == datetime(2024, 1, 2, 7, tzinfo=UTC)
    bar = stream.next()
    assert bar.start == datetime(2024, 1, 2, 1, tzinfo=UTC)
    assert bar.end == datetime(2024, 1, 2, 7, tzinfo=UTC)
    stream.close()


def test_futures_batch_partial_cache_overlap(tmp_path, monkeypatch):
    import json

    a, b = tmp_path / "a", tmp_path / "b"
    a.mkdir()
    b.mkdir()
    root_a = _revision(a, monkeypatch, (2,))
    root_b = _revision(b, monkeypatch)
    times = json.dumps(
        {
            f"2024-01-0{day}": [f"2024-01-0{day}T01:00:00+00:00", f"2024-01-0{day}T07:00:00+00:00"]
            for day in (2, 3)
        }
    )
    cells = [CoverageCell("futures_bars", date(2024, 1, day), "CFFEX.IC2401") for day in (2, 3)]

    def providers(root):
        return discover_batch_providers(
            [_module(root)],
            offline_config={
                "JOSEPH_CNEQUITY_FUTURES_CLOSED_WEEK_BEFORE": "2024-01-08",
                "JOSEPH_CNEQUITY_FUTURES_BAR_TIMES": times,
            },
        )

    select_preflight(
        cells[:1],
        ["cnequity_futures"],
        providers(root_a),
        work_dir=tmp_path / "work",
        cache_dir=tmp_path / "cache",
    )
    _, result = select_preflight(
        cells,
        ["cnequity_futures"],
        providers(root_b),
        work_dir=tmp_path / "work",
        cache_dir=tmp_path / "cache",
    )
    assert result.manifest["host_counters"]["dispatch_attempts"] == 1
    assert len(result.revisions) == 1

    assert (
        result.revisions[0].revision.record
        == admit_receipt_file(root_b, "futures_bars.revision.json").record
    )
    stream = open_stream(result.revisions, "futures_bars")
    assert [stream.next().start.date(), stream.next().start.date()] == [
        date(2024, 1, 2),
        date(2024, 1, 3),
    ]
    stream.close()


def test_futures_cache_distinguishes_records_with_same_content(tmp_path, monkeypatch):
    import shutil

    root_a = _revision(tmp_path, monkeypatch)
    root_b = tmp_path / "revision-b"
    shutil.copytree(root_a, root_b)
    record_a = admit_receipt_file(root_a, "futures_bars.revision.json").record
    record_b = record_a.model_copy(update={"revision_id": "futures_bars@lake:other"})
    (root_b / "futures_bars.revision.json").write_text(record_b.to_json())
    assert admit_receipt_file(root_b, "futures_bars.revision.json").record == record_b
    assert record_a != record_b and record_a.content_digest == record_b.content_digest
    cell = CoverageCell("futures_bars", date(2024, 1, 2), "CFFEX.IC2401")

    def run(root):
        providers = discover_batch_providers(
            [_module(root)],
            offline_config={
                "JOSEPH_CNEQUITY_FUTURES_CLOSED_WEEK_BEFORE": "2024-01-08",
                "JOSEPH_CNEQUITY_FUTURES_BAR_TIMES": '{"2024-01-02":["2024-01-02T01:00:00+00:00","2024-01-02T07:00:00+00:00"]}',
            },
        )
        return select_preflight(
            [cell],
            ["cnequity_futures"],
            providers,
            work_dir=tmp_path / "work",
            cache_dir=tmp_path / "cache",
        )[1]

    a, b, warm = run(root_a), run(root_b), run(root_b)
    assert a.revisions[0].revision.record == record_a
    assert len(b.revisions) == len(warm.revisions) == 1
    assert b.revisions[0].revision.record == warm.revisions[0].revision.record == record_b
    assert [r.manifest["host_counters"]["dispatch_attempts"] for r in (a, b, warm)] == [1, 1, 0]
    stream = open_stream(warm.revisions, "futures_bars")
    assert stream.peek() == datetime(2024, 1, 2, 7, tzinfo=UTC)
    assert stream.next().start == datetime(2024, 1, 2, 1, tzinfo=UTC)
    stream.close()


def test_futures_expected_record_selects_original_root(tmp_path, monkeypatch):
    import json

    a, b = tmp_path / "a", tmp_path / "b"
    a.mkdir()
    b.mkdir()
    root_a = _revision(a, monkeypatch, (2,))
    root_b = _revision(b, monkeypatch)
    record = admit_receipt_file(root_b, "futures_bars.revision.json").record
    times = json.dumps(
        {
            f"2024-01-0{day}": [f"2024-01-0{day}T01:00:00+00:00", f"2024-01-0{day}T07:00:00+00:00"]
            for day in (2, 3)
        }
    )
    cells = [CoverageCell("futures_bars", date(2024, 1, day), "CFFEX.IC2401") for day in (2, 3)]

    def providers(root):
        return discover_batch_providers(
            [_module(root)],
            offline_config={
                "JOSEPH_CNEQUITY_FUTURES_CLOSED_WEEK_BEFORE": "2024-01-08",
                "JOSEPH_CNEQUITY_FUTURES_BAR_TIMES": times,
            },
        )

    select_preflight(
        cells[:1],
        ["cnequity_futures"],
        providers(root_a),
        work_dir=tmp_path / "work",
        cache_dir=tmp_path / "cache",
    )
    _, result = select_preflight(
        cells,
        ["cnequity_futures"],
        providers(root_b),
        work_dir=tmp_path / "work",
        cache_dir=tmp_path / "cache",
        expected_record=record,
    )
    assert len(result.revisions) == 1
    assert result.revisions[0].revision.record == record
    stream = open_stream(result.revisions, "futures_bars")
    assert [stream.next().start.date(), stream.next().start.date()] == [
        date(2024, 1, 2),
        date(2024, 1, 3),
    ]
    stream.close()


@pytest.mark.parametrize(
    "field,value",
    [("source", "cnequity@0.24.0"), ("schema_version", "wrong"), ("capability_id", "other")],
)
def test_futures_rejects_each_record_identity(tmp_path, monkeypatch, field, value):
    from joseph_api import RevisionRecord

    from joseph_dal.exceptions import DalHostError

    root = _revision(tmp_path, monkeypatch)
    config = {
        "JOSEPH_CNEQUITY_FUTURES_CLOSED_WEEK_BEFORE": "2024-01-08",
        "JOSEPH_CNEQUITY_FUTURES_BAR_TIMES": '{"2024-01-02":["2024-01-02T01:00:00+00:00","2024-01-02T07:00:00+00:00"]}',
    }
    providers = discover_batch_providers([_module(root)], offline_config=config)
    cell = CoverageCell("futures_bars", date(2024, 1, 2), "CFFEX.IC2401")
    select_preflight(
        [cell],
        ["cnequity_futures"],
        providers,
        work_dir=tmp_path / "good-work",
        cache_dir=tmp_path / "good-cache",
    )
    record = admit_receipt_file(root, "futures_bars.revision.json").record
    fields = record.model_dump()
    fields[field] = value
    fields["content_digest"] = RevisionRecord.compute_content_digest(
        fields["capability_id"], fields["schema_version"], fields["source"], record.files
    )
    changed = RevisionRecord.model_validate(fields)
    (root / "futures_bars.revision.json").write_text(changed.to_json())
    assert admit_receipt_file(root, "futures_bars.revision.json").record == changed
    providers = discover_batch_providers([_module(root)], offline_config=config)
    with pytest.raises(DalHostError, match=r"failed acquisition \(ValueError\)"):
        select_preflight(
            [cell],
            ["cnequity_futures"],
            providers,
            work_dir=tmp_path / "bad-work",
            cache_dir=tmp_path / "bad-cache",
        )


@pytest.mark.parametrize(
    "times",
    [
        None,
        "{}",
        '{"2024-01-02":["2024-01-02T07:00:00+00:00","2024-01-02T01:00:00+00:00"]}',
        '{"2024-01-02":["2024-01-02T01:00:00","2024-01-02T07:00:00"]}',
    ],
)
def test_futures_requires_valid_caller_times(tmp_path, monkeypatch, times):
    from joseph_dal.exceptions import DalHostError

    root = _revision(tmp_path, monkeypatch)
    config = {
        "JOSEPH_CNEQUITY_FUTURES_CLOSED_WEEK_BEFORE": "2024-01-08",
    }
    if times is not None:
        config["JOSEPH_CNEQUITY_FUTURES_BAR_TIMES"] = times
    providers = discover_batch_providers([_module(root)], offline_config=config)
    cell = CoverageCell("futures_bars", date(2024, 1, 2), "CFFEX.IC2401")
    with pytest.raises(DalHostError):
        _, result = select_preflight(
            [cell],
            ["cnequity_futures"],
            providers,
            work_dir=tmp_path / "work",
            cache_dir=tmp_path / "cache",
        )
        open_stream(result.revisions, "futures_bars").peek()
