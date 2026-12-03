import hashlib
import json
import math
from datetime import date

import pytest
from joseph_api import RevisionFile, RevisionRecord, resolve_auth
from joseph_dal_tiingo import InstrumentMapping, TiingoProvider
from joseph_dal_tiingo.cache import (
    TiingoAcquisition,
    TiingoLegacyLocalReader,
    TiingoLocalReader,
    merged_rows,
)

from joseph_dal.coverage import CoverageCell
from joseph_dal.preflight import SourceSpec, preflight
from joseph_dal.preflight_cache import cached_preflight
from joseph_dal.protocols import Window
from joseph_dal.publish import publish_revision
from joseph_dal.streaming import open_stream


def test_explicit_cache_and_local_replay(tmp_path, monkeypatch):
    credentials = resolve_auth(
        TiingoProvider.auth,
        explicit={"token": "test-token"},
        xdg_config_home=str(tmp_path),
        home=tmp_path,
    )
    provider = TiingoProvider(credentials)
    mapping = InstrumentMapping("NASDAQ.MSFT", "MSFT", date(2024, 1, 1), date(2024, 1, 10))
    cache = tmp_path / "cache"
    cache.mkdir()
    work = tmp_path / "work"
    boundary = lambda: date(2024, 1, 15)
    with pytest.raises(ValueError, match="explicit opt-in"):
        TiingoAcquisition(provider, [mapping], cache, work, boundary)
    acquisition = TiingoAcquisition(
        provider, [mapping], cache, work, boundary, enable_persistent_cache=True
    )
    calls = []

    def fake_daily(mapping, days, **kwargs):
        calls.append(days)
        return [
            {
                "symbol": mapping.symbol,
                "date": day.isoformat(),
                "source": "tiingo",
                "price_basis": "unadjusted",
                "open": 10,
                "high": 12,
                "low": 9,
                "close": 11,
                "adj_close": 8.5,
                "volume": 100,
            }
            for day in sorted(days)
        ]

    monkeypatch.setattr(provider, "_daily", fake_daily)
    first = CoverageCell("daily_bars", date(2024, 1, 2), mapping.symbol)
    second = CoverageCell("daily_bars", date(2024, 1, 3), mapping.symbol)
    result = cached_preflight({first}, acquisition, cache)
    assert result.journal[0]["auth_source"]["kind"] == "explicit"
    assert "test-token" not in json.dumps(result.journal)
    assert "test-token" not in json.dumps(result.manifest)
    repeat = cached_preflight({first}, acquisition, cache)
    assert len(calls) == 1
    assert len(repeat.revisions) == 1
    cached_preflight({first, second}, acquisition, cache)
    assert calls == [{first.day}, {second.day}]
    local = TiingoLocalReader([mapping])
    replay = preflight({first}, SourceSpec(local, manifest=result.manifest))
    stream = open_stream(replay.revisions, "daily_bars")
    row = stream.next()
    assert row["symbol"] == mapping.symbol
    assert row["close"] == 11 and row["adj_close"] == 8.5
    assert stream.peek() is None


def test_ambiguous_mappings_fail_before_fetch(tmp_path):
    credentials = resolve_auth(TiingoProvider.auth, explicit={"token": "test-token"})
    provider = TiingoProvider(credentials)
    one = InstrumentMapping("NASDAQ.MSFT", "MSFT", date(2024, 1, 1), date(2024, 1, 5))
    two = InstrumentMapping("NASDAQ.MSFT", "OTHER", date(2024, 1, 1), date(2024, 1, 5))
    acquisition = TiingoAcquisition(
        provider,
        [one, two],
        tmp_path,
        tmp_path,
        lambda: date(2024, 1, 8),
        enable_persistent_cache=True,
    )
    cell = CoverageCell("daily_bars", date(2024, 1, 2), one.symbol)
    with pytest.raises(ValueError, match="ambiguous"):
        list(acquisition.acquire(frozenset({cell})))


def test_overlap_conflict_and_incompatible_mapping(tmp_path, monkeypatch):
    credentials = resolve_auth(TiingoProvider.auth, explicit={"token": "test-token"})
    provider = TiingoProvider(credentials)
    mapping = InstrumentMapping("NASDAQ.MSFT", "MSFT", date(2024, 1, 1), date(2024, 1, 10))
    alternate = InstrumentMapping("NASDAQ.MSFT", "OTHER", date(2024, 1, 1), date(2024, 1, 10))
    cache = tmp_path / "cache"
    cache.mkdir()
    a = TiingoAcquisition(
        provider,
        [mapping],
        cache,
        tmp_path / "work",
        lambda: date(2024, 1, 15),
        enable_persistent_cache=True,
    )
    cell = CoverageCell("daily_bars", date(2024, 1, 2), mapping.symbol)
    price = [10]

    def fetch(mapping, days, **kwargs):
        return [
            {
                "symbol": mapping.symbol,
                "date": day.isoformat(),
                "source": "tiingo",
                "price_basis": "unadjusted",
                "open": price[0],
                "high": 100,
                "low": 1,
                "close": price[0],
                "volume": 100,
            }
            for day in sorted(days)
        ]

    monkeypatch.setattr(provider, "_daily", fetch)
    list(a.acquire(frozenset({cell})))
    price[0] = 20
    list(a.acquire(frozenset({cell})))
    with pytest.raises(ValueError, match="cache overlap conflict"):
        cached_preflight({cell}, a, cache)
    other = TiingoAcquisition(
        provider,
        [alternate],
        cache,
        tmp_path / "other",
        lambda: date(2024, 1, 15),
        enable_persistent_cache=True,
    )
    result = cached_preflight({cell}, other, cache)
    assert len(result.revisions) == 1
    assert result.journal


def test_merged_rows_two_symbols_and_partial_replay(tmp_path, monkeypatch):
    credentials = resolve_auth(TiingoProvider.auth, explicit={"token": "test-token"})
    provider = TiingoProvider(credentials)
    mappings = [
        InstrumentMapping(symbol, ticker, date(2024, 1, 1), date(2024, 1, 10))
        for symbol, ticker in (("NASDAQ.MSFT", "MSFT"), ("NASDAQ.AAPL", "AAPL"))
    ]
    cache = tmp_path / "cache"
    cache.mkdir()
    adapter = TiingoAcquisition(
        provider,
        mappings,
        cache,
        tmp_path / "work",
        lambda: date(2024, 1, 15),
        enable_persistent_cache=True,
    )

    def fetch(mapping, days, **kwargs):
        return [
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
            for day in sorted(days)
        ]

    monkeypatch.setattr(provider, "_daily", fetch)
    cells = {
        CoverageCell("daily_bars", date(2024, 1, day), mapping.symbol)
        for mapping in mappings
        for day in (2, 3)
    }
    result = cached_preflight(cells, adapter, cache)
    rows = list(merged_rows(result.revisions))
    assert [row["date"] for row in rows] == ["2024-01-02", "2024-01-02", "2024-01-03", "2024-01-03"]
    assert {row["symbol"] for row in rows} == {"NASDAQ.MSFT", "NASDAQ.AAPL"}
    local = TiingoLocalReader(mappings)
    replay = preflight(cells, SourceSpec(local, manifest=result.manifest))
    replay_rows = list(merged_rows(replay.revisions))
    assert [(r["date"], r["symbol"], r["close"]) for r in replay_rows] == [
        (r["date"], r["symbol"], r["close"]) for r in rows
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
            provider, "daily_bars", window, tmp_path / "denied", receipt_name="receipt.json"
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
    record = publish_revision(provider, "daily_bars", window, root, receipt_name="receipt.json")
    assert record.window.start == day and record.window.end == day
    cell = CoverageCell("daily_bars", day, mapping.symbol)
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
    record = publish_revision(OldExporter(), "daily_bars", None, root, receipt_name="receipt.json")
    before = (root / "bars.jsonl").read_bytes()
    cell = CoverageCell("daily_bars", date(2024, 1, 2), mapping.symbol)
    result = preflight({cell}, SourceSpec(TiingoLegacyLocalReader([mapping]), revisions=(root,)))
    row = next(merged_rows(result.revisions))
    assert row["close"] == 11 and math.isnan(row["adj_close"])
    assert row["extra"] == {} and math.isnan(row["open_interest"])
    assert (root / "bars.jsonl").read_bytes() == before
    assert record.schema_version == "tiingo-daily-raw-v1"


def test_identical_missing_adjusted_values_do_not_conflict(tmp_path, monkeypatch):
    credentials = resolve_auth(TiingoProvider.auth, explicit={"token": "test-token"})
    provider = TiingoProvider(credentials)
    mapping = InstrumentMapping("NASDAQ.MSFT", "MSFT", date(2024, 1, 1), date(2024, 1, 5))
    cache = tmp_path / "cache"
    cache.mkdir()
    acquisition = TiingoAcquisition(
        provider,
        [mapping],
        cache,
        tmp_path / "work",
        lambda: date(2024, 1, 8),
        enable_persistent_cache=True,
    )
    row = {
        "symbol": mapping.symbol,
        "date": "2024-01-02",
        "source": "tiingo",
        "price_basis": "unadjusted",
        "open": 10,
        "high": 12,
        "low": 9,
        "close": 11,
        "volume": 100,
        "adj_close": math.nan,
        "open_interest": math.nan,
        "extra": {},
    }
    monkeypatch.setattr(provider, "_daily", lambda *args, **kwargs: [dict(row)])
    cell = CoverageCell("daily_bars", date(2024, 1, 2), mapping.symbol)
    list(acquisition.acquire(frozenset({cell})))
    list(acquisition.acquire(frozenset({cell})))
    result = cached_preflight({cell}, acquisition, cache)
    assert len(result.revisions) == 1
