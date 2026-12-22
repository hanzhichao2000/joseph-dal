import hashlib
import json
import math
from datetime import date

import pytest
from joseph_api import RevisionFile, RevisionRecord, resolve_auth
from joseph_dal_tiingo import InstrumentMapping, TiingoProvider
from joseph_dal_tiingo import cache as tiingo_cache
from joseph_dal_tiingo.cache import (
    TiingoLegacyLocalReader,
    TiingoLocalReader,
    merged_rows,
    row_provider,
)

from joseph_dal.batch import _BatchSource
from joseph_dal.coverage import CoverageCell
from joseph_dal.preflight import SourceSpec, preflight
from joseph_dal.preflight_cache import cached_preflight
from joseph_dal.protocols import Window
from joseph_dal.publish import publish_revision
from joseph_dal.row_registration import register_row_provider
from joseph_dal.schemas import default_registry
from joseph_dal.streaming import open_stream


def raw_row(mapping, day, **overrides):
    return {
        "symbol": mapping.symbol,
        "date": day.isoformat(),
        "source": "tiingo",
        "price_basis": "unadjusted",
        "open": 10,
        "high": 12,
        "low": 9,
        "close": 11,
        "volume": 100,
        **overrides,
    }


def cached_source(provider, mappings, tmp_path):
    spec = row_provider(provider, mappings, enable_persistent_cache=True)
    registration = register_row_provider(spec, registry=default_registry())
    cache = tmp_path / "cache"
    namespace = cache / f"provider-{hashlib.sha256(b'tiingo').hexdigest()}"
    namespace.mkdir(parents=True, exist_ok=True)
    source = _BatchSource(
        registration,
        registration.capabilities["spot-bar"],
        "local_first",
        tmp_path / "work",
        namespace,
    )
    return registration, source, namespace


def tiingo(tmp_path):
    credentials = resolve_auth(
        TiingoProvider.auth,
        explicit={"token": "test-token"},
        xdg_config_home=str(tmp_path),
        home=tmp_path,
    )
    return TiingoProvider(credentials)


def test_tiingo_declares_one_fetch_and_no_publish_or_reader_surface():
    provider = TiingoProvider(resolve_auth(TiingoProvider.auth, explicit={"token": "t"}))
    mapping = InstrumentMapping("NASDAQ.MSFT", "MSFT", date(2024, 1, 1), date(2024, 1, 10))
    with pytest.raises(ValueError, match="explicit opt-in"):
        row_provider(provider, [mapping])
    spec = row_provider(provider, [mapping], enable_persistent_cache=True)
    assert spec.cache_default is False
    assert spec.pit_fields == ()
    assert spec.source != f"tiingo-{spec.fetch.__self__.mapping_digest}"
    assert not hasattr(tiingo_cache, "publish_revision")
    assert not hasattr(tiingo_cache, "TiingoAcquisition")
    for name in ("acquire", "compatible", "coverage", "iter_events"):
        assert not hasattr(type(spec.fetch.__self__), name)


def test_explicit_cache_and_local_replay(tmp_path, monkeypatch):
    provider = tiingo(tmp_path)
    mapping = InstrumentMapping("NASDAQ.MSFT", "MSFT", date(2024, 1, 1), date(2024, 1, 10))
    registration, source, cache = cached_source(provider, [mapping], tmp_path)
    calls = []

    def fake_daily(mapping, days, **kwargs):
        calls.append(days)
        return [raw_row(mapping, day, adj_close=8.5) for day in sorted(days)]

    monkeypatch.setattr(provider, "_daily", fake_daily)
    first = CoverageCell("spot-bar", date(2024, 1, 2), mapping.symbol)
    second = CoverageCell("spot-bar", date(2024, 1, 3), mapping.symbol)
    result = cached_preflight({first}, source, cache)
    assert result.journal[0]["auth_source"]["kind"] == "explicit"
    assert "test-token" not in json.dumps(result.journal)
    assert "test-token" not in json.dumps(result.manifest)
    repeat = cached_preflight({first}, source, cache)
    assert len(calls) == 1
    assert len(repeat.revisions) == 1
    cached_preflight({first, second}, source, cache)
    assert calls == [{first.day}, {second.day}]
    replay = preflight({first}, SourceSpec(registration.provider, manifest=result.manifest))
    stream = open_stream(replay.revisions, "spot-bar", registration.provider)
    row = stream.next()
    assert row["symbol"] == mapping.symbol
    assert row["close"] == 11 and row["adj_close"] == 8.5
    assert row.get("known_at") is None and row["availability_basis"] == "assumed"
    assert stream.peek() is None


def test_ambiguous_mappings_fail_before_fetch(tmp_path, monkeypatch):
    provider = tiingo(tmp_path)
    one = InstrumentMapping("NASDAQ.MSFT", "MSFT", date(2024, 1, 1), date(2024, 1, 5))
    two = InstrumentMapping("NASDAQ.MSFT", "OTHER", date(2024, 1, 1), date(2024, 1, 5))
    spec = row_provider(provider, [one, two], enable_persistent_cache=True)
    monkeypatch.setattr(provider, "_daily", lambda *a, **k: pytest.fail("fetched"))
    cell = CoverageCell("spot-bar", date(2024, 1, 2), one.symbol)
    with pytest.raises(ValueError, match="ambiguous"):
        spec.fetch(frozenset({cell}))


def test_overlap_conflict_between_cached_revisions(tmp_path, monkeypatch):
    provider = tiingo(tmp_path)
    mapping = InstrumentMapping("NASDAQ.MSFT", "MSFT", date(2024, 1, 1), date(2024, 1, 10))
    _, source, cache = cached_source(provider, [mapping], tmp_path)
    cell = CoverageCell("spot-bar", date(2024, 1, 2), mapping.symbol)
    price = [10]
    monkeypatch.setattr(
        provider,
        "_daily",
        lambda mapping, days, **kwargs: [
            raw_row(mapping, day, open=price[0], close=price[0], high=100, low=1)
            for day in sorted(days)
        ],
    )
    list(source.acquire(frozenset({cell})))
    price[0] = 20
    list(source.acquire(frozenset({cell})))
    with pytest.raises(ValueError, match="cache overlap conflict"):
        cached_preflight({cell}, source, cache)


def test_merged_rows_two_symbols_and_partial_replay(tmp_path, monkeypatch):
    provider = tiingo(tmp_path)
    mappings = [
        InstrumentMapping(symbol, ticker, date(2024, 1, 1), date(2024, 1, 10))
        for symbol, ticker in (("NASDAQ.MSFT", "MSFT"), ("NASDAQ.AAPL", "AAPL"))
    ]
    registration, source, cache = cached_source(provider, mappings, tmp_path)
    monkeypatch.setattr(
        provider,
        "_daily",
        lambda mapping, days, **kwargs: [raw_row(mapping, day) for day in sorted(days)],
    )
    cells = {
        CoverageCell("spot-bar", date(2024, 1, day), mapping.symbol)
        for mapping in mappings
        for day in (2, 3)
    }
    result = cached_preflight(cells, source, cache)
    stream = open_stream(result.revisions, "spot-bar", registration.provider)
    rows = []
    while stream.peek() is not None:
        rows.append(stream.next())
    assert sorted((r["day"], r["symbol"]) for r in rows) == [
        (date(2024, 1, 2), "NASDAQ.AAPL"),
        (date(2024, 1, 2), "NASDAQ.MSFT"),
        (date(2024, 1, 3), "NASDAQ.AAPL"),
        (date(2024, 1, 3), "NASDAQ.MSFT"),
    ]
    replay = preflight(cells, SourceSpec(registration.provider, manifest=result.manifest))
    replayed = open_stream(replay.revisions, "spot-bar", registration.provider)
    replay_rows = []
    while replayed.peek() is not None:
        replay_rows.append(replayed.next())
    assert [(r["day"], r["symbol"], r["close"]) for r in replay_rows] == [
        (r["day"], r["symbol"], r["close"]) for r in rows
    ]
    assert all(math.isnan(r["adj_close"]) for r in replay_rows)


def test_standard_export_requires_opt_in_and_publishes_verified_revision(tmp_path, monkeypatch):
    credentials = resolve_auth(TiingoProvider.auth, explicit={"token": "test-token"})
    provider = TiingoProvider(credentials)
    mapping = InstrumentMapping("NASDAQ.MSFT", "MSFT", date(2024, 1, 1), date(2024, 1, 10))
    day = date(2024, 1, 2)
    window = Window(start=day, end=day)
    with pytest.raises(ValueError, match="opt-in"):
        publish_revision(
            provider, "spot-bar", window, tmp_path / "denied", receipt_name="receipt.json"
        )
    assert not (tmp_path / "denied").exists()
    provider.configure_export(mapping, {day}, enable_persistent_cache=True)
    monkeypatch.setattr(
        provider,
        "_daily",
        lambda mapping, days, **kwargs: [
            {
                "symbol": mapping.symbol,
                "date": day.isoformat(),
                "source": "tiingo",
                "price_basis": "unadjusted",
                "open": 10,
                "high": 12,
                "low": 9,
                "close": 11,
                "volume": 100,
            }
        ],
    )
    root = tmp_path / "export"
    record = publish_revision(provider, "spot-bar", window, root, receipt_name="receipt.json")
    assert record.window.start == day and record.window.end == day
    cell = CoverageCell("spot-bar", day, mapping.symbol)
    result = preflight({cell}, SourceSpec(TiingoLocalReader([mapping]), revisions=(root,)))
    assert next(merged_rows(result.revisions))["symbol"] == mapping.symbol


def test_old_raw_revision_remains_readable_without_rewrite(tmp_path):
    mapping = InstrumentMapping("NASDAQ.MSFT", "MSFT", date(2024, 1, 1), date(2024, 1, 5))
    old = {
        "symbol": mapping.symbol,
        "date": "2024-01-02",
        "source": "tiingo",
        "price_basis": "unadjusted",
        "open": 10,
        "high": 12,
        "low": 9,
        "close": 11,
        "volume": 100,
        "mapping": {"ticker": "MSFT", "start": "2024-01-01", "end": "2024-01-05"},
    }
    data = (json.dumps(old, sort_keys=True) + "\n").encode()

    class OldExporter:
        def export(self, capability, window, out_dir):
            (out_dir / "bars.jsonl").write_bytes(data)
            files = (
                RevisionFile(
                    path="bars.jsonl", size=len(data), digest=hashlib.sha256(data).hexdigest()
                ),
            )
            digest = RevisionRecord.compute_content_digest(
                "daily_bars", "tiingo-daily-raw-v1", "tiingo", files
            )
            return RevisionRecord(
                capability_id="daily_bars",
                schema_version="tiingo-daily-raw-v1",
                source="tiingo",
                revision_id=digest,
                content_digest=digest,
                files=files,
            )

    root = tmp_path / "old"
    root.mkdir()
    record = OldExporter().export("daily_bars", None, root)
    (root / "receipt.json").write_text(record.to_json())
    before = (root / "bars.jsonl").read_bytes()
    from joseph_dal.batch import _BatchSource
    from joseph_dal.legacy_adapter import LegacyAdapter, register_legacy_adapter

    reader = TiingoLegacyLocalReader([mapping])
    registration = register_legacy_adapter(
        LegacyAdapter(
            "tiingo-v1",
            "tiingo",
            "tiingo",
            record.schema_version,
            "daily_bars",
            reader.coverage,
            lambda rev, cells: (
                event for event in reader.iter_events(rev, "daily_bars") if event[0] in cells
            ),
        )
    )
    source = _BatchSource(
        registration, registration.capabilities["spot-bar"], "strict_local", tmp_path, tmp_path
    )
    cell = CoverageCell("spot-bar", date(2024, 1, 2), mapping.symbol)
    result = preflight({cell}, SourceSpec(source, revisions=(root,)), expected_record=record)
    row = next(merged_rows(result.revisions))
    assert row["close"] == 11 and math.isnan(row["adj_close"])
    assert row["extra"] == {} and math.isnan(row["open_interest"])
    assert (root / "bars.jsonl").read_bytes() == before
    assert record.schema_version == "tiingo-daily-raw-v1"


def test_identical_missing_adjusted_values_do_not_conflict(tmp_path, monkeypatch):
    provider = tiingo(tmp_path)
    mapping = InstrumentMapping("NASDAQ.MSFT", "MSFT", date(2024, 1, 1), date(2024, 1, 5))
    _, source, cache = cached_source(provider, [mapping], tmp_path)
    row = raw_row(mapping, date(2024, 1, 2), adj_close=math.nan, open_interest=math.nan, extra={})
    monkeypatch.setattr(provider, "_daily", lambda *args, **kwargs: [dict(row)])
    cell = CoverageCell("spot-bar", date(2024, 1, 2), mapping.symbol)
    list(source.acquire(frozenset({cell})))
    list(source.acquire(frozenset({cell})))
    result = cached_preflight({cell}, source, cache)
    assert len(result.revisions) == 1


def test_changed_ticker_mapping_is_not_served_from_the_old_instrument(tmp_path, monkeypatch):
    provider = tiingo(tmp_path)
    mapping = InstrumentMapping("NASDAQ.MSFT", "MSFT", date(2024, 1, 1), date(2024, 1, 10))
    alternate = InstrumentMapping("NASDAQ.MSFT", "OTHER", date(2024, 1, 1), date(2024, 1, 10))
    fetched = []

    def fake_daily(mapping, days, **kwargs):
        fetched.append(mapping.ticker)
        price = 10 if mapping.ticker == "MSFT" else 77
        return [raw_row(mapping, day, open=price, close=price) for day in sorted(days)]

    monkeypatch.setattr(provider, "_daily", fake_daily)
    cell = CoverageCell("spot-bar", date(2024, 1, 2), mapping.symbol)
    _, source, cache = cached_source(provider, [mapping], tmp_path)
    cached_preflight({cell}, source, cache)
    _, other, cache = cached_source(provider, [alternate], tmp_path)
    result = cached_preflight({cell}, other, cache)
    assert fetched == ["MSFT", "OTHER"]
    (revision,) = result.revisions
    stream = open_stream([revision], "spot-bar")
    assert stream.next()["close"] == 77
    _, same, cache = cached_source(provider, [mapping], tmp_path)
    cached_preflight({cell}, same, cache)
    assert fetched == ["MSFT", "OTHER"]


def test_incremental_acquisitions_merge_through_merged_rows(tmp_path, monkeypatch):
    provider = tiingo(tmp_path)
    mappings = [
        InstrumentMapping(symbol, ticker, date(2024, 1, 1), date(2024, 1, 10))
        for symbol, ticker in (("NASDAQ.MSFT", "MSFT"), ("NASDAQ.AAPL", "AAPL"))
    ]
    _, source, cache = cached_source(provider, mappings, tmp_path)
    monkeypatch.setattr(
        provider,
        "_daily",
        lambda mapping, days, **kwargs: [raw_row(mapping, day) for day in sorted(days)],
    )
    msft = {CoverageCell("spot-bar", date(2024, 1, d), "NASDAQ.MSFT") for d in (2, 3)}
    both = msft | {CoverageCell("spot-bar", date(2024, 1, d), "NASDAQ.AAPL") for d in (2, 3)}
    cached_preflight(msft, source, cache)
    result = cached_preflight(both, source, cache)
    assert len(result.revisions) == 2
    rows = list(merged_rows(result.revisions))
    assert [r["day"] for r in rows] == sorted(r["day"] for r in rows)
    assert {(r["day"], r["symbol"]) for r in rows} == {(c.day, c.symbol) for c in both}
    assert len(rows) == 4
    overlapping = [result.revisions[0], result.revisions[0]]
    with pytest.raises(ValueError, match="overlapping revision scopes"):
        list(merged_rows(overlapping))


def test_tiingo_defaults_to_uncached_and_keeps_its_settings(tmp_path, monkeypatch):
    import copy

    from joseph_dal import select_preflight

    provider = tiingo(tmp_path)
    mapping = InstrumentMapping("NASDAQ.MSFT", "MSFT", date(2024, 1, 1), date(2024, 1, 10))
    monkeypatch.setattr(
        provider,
        "_daily",
        lambda mapping, days, **kw: [raw_row(mapping, d, adj_close=8.5) for d in sorted(days)],
    )
    registration = register_row_provider(
        row_provider(provider, [mapping], enable_persistent_cache=True),
        registry=default_registry(),
    )
    settings = {"tiingo": {"calendar": "XNYS", "mappings": [{"symbol": mapping.symbol}]}}
    before = copy.deepcopy(settings)
    cell = CoverageCell("spot-bar", date(2024, 1, 2), mapping.symbol)

    def run(config, name):
        return select_preflight(
            {cell},
            ["tiingo"],
            {"tiingo": registration},
            work_dir=tmp_path / name / "work",
            cache_dir=tmp_path / name / "cache",
            provider_settings=config,
        )[1]

    uncached = run(settings, "off")
    assert uncached.manifest["cache"] == {"effective": False, "source": "provider"}
    assert settings == before and not (tmp_path / "off").exists()
    [(_, row)] = list(uncached.events())
    assert row["close"] == 11 and row["adj_close"] == 8.5

    override = {"tiingo": {**settings["tiingo"], "cache": True}}
    cached = run(override, "on")
    assert cached.manifest["cache"] == {"effective": True, "source": "configuration"}
    assert any((tmp_path / "on" / "cache").rglob("receipt.json"))


def test_nan_rows_have_stable_cached_identity_and_round_trip(tmp_path, monkeypatch):
    provider = tiingo(tmp_path)
    mapping = InstrumentMapping("NASDAQ.MSFT", "MSFT", date(2024, 1, 1), date(2024, 1, 10))
    registration, source, _ = cached_source(provider, [mapping], tmp_path)
    day = date(2024, 1, 2)
    monkeypatch.setattr(
        provider,
        "_daily",
        lambda *args, **kwargs: [
            raw_row(mapping, day, adj_close=math.nan, open_interest=math.nan, extra={})
        ],
    )
    cell = CoverageCell("spot-bar", day, mapping.symbol)
    (first,) = source.acquire(frozenset({cell}))
    (second,) = source.acquire(frozenset({cell}))
    assert first == second
    result = preflight(
        {cell}, SourceSpec(registration.provider, revisions=(first,)), persist_manifest=False
    )
    rows = list(registration.provider.iter_events(result.revisions[0].revision, "spot-bar"))
    assert math.isnan(rows[0][2]["adj_close"])


def test_cached_replay_preserves_date_type_for_day(tmp_path, monkeypatch):
    provider = tiingo(tmp_path)
    mapping = InstrumentMapping("NASDAQ.MSFT", "MSFT", date(2024, 1, 1), date(2024, 1, 10))
    registration, source, cache = cached_source(provider, [mapping], tmp_path)
    day = date(2024, 1, 2)
    monkeypatch.setattr(provider, "_daily", lambda mapping, days, **kwargs: [raw_row(mapping, day)])
    cell = CoverageCell("spot-bar", day, mapping.symbol)
    result = cached_preflight({cell}, source, cache)
    replay = preflight({cell}, SourceSpec(registration.provider, manifest=result.manifest))
    rows = list(merged_rows(replay.revisions))
    assert len(rows) == 1
    assert type(rows[0]["day"]) is date and rows[0]["day"] == day


def test_assumed_rows_refetch_once_after_source_change(tmp_path, monkeypatch):
    from dataclasses import replace

    provider = tiingo(tmp_path)
    mapping = InstrumentMapping("NASDAQ.MSFT", "MSFT", date(2024, 1, 1), date(2024, 1, 10))
    cell = CoverageCell("spot-bar", date(2024, 1, 2), mapping.symbol)
    calls = []

    def daily(mapping, days, **kwargs):
        calls.append(days)
        return [raw_row(mapping, day) for day in days]

    monkeypatch.setattr(provider, "_daily", daily)
    _, current, cache = cached_source(provider, [mapping], tmp_path)
    spec = row_provider(provider, [mapping], enable_persistent_cache=True)
    prior = replace(spec, source_identity=f"tiingo-{spec.fetch.__self__.mapping_digest}")
    registration = register_row_provider(prior, registry=default_registry())
    old = _BatchSource(
        registration, registration.capabilities["spot-bar"], "local_first", tmp_path / "work", cache
    )
    cached_preflight({cell}, old, cache)
    cached_preflight({cell}, current, cache)
    cached_preflight({cell}, current, cache)
    assert calls == [{cell.day}, {cell.day}]
