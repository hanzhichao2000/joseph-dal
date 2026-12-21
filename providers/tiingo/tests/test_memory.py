"""In-memory Tiingo rows: explicit sessions, vendor adjustment, actions and no file."""

from __future__ import annotations

import io
import json
from datetime import UTC, date, datetime
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import patch

import pytest
from joseph_api import resolve_auth
from joseph_dal_tiingo import TiingoProvider
from joseph_dal_tiingo import memory as mem

from joseph_dal import (
    CoverageCell,
    ProviderDiscoveryError,
    admit_memory,
    discover_batch_providers,
    select_preflight,
)
from joseph_dal.exceptions import DalHostError, UnsupportedDemand

SPY, BIL = "NYSE_ARCA.SPY", "NYSE_ARCA.BIL"
SETTINGS = {
    "calendar": "XNYS",
    "mappings": [
        {"symbol": SPY, "ticker": "SPY", "start": "2024-11-25", "end": "2024-12-03"},
        {"symbol": BIL, "ticker": "BIL", "start": "2024-11-25", "end": "2024-12-03"},
    ],
}
EARLY, REGULAR = date(2024, 11, 29), date(2024, 12, 2)


def _cells(*days, symbols=(SPY, BIL)):
    return frozenset(CoverageCell("daily_bars", day, symbol) for day in days for symbol in symbols)


def _payload(requests, *, adjusted=True, split=1):
    """A Tiingo daily response for both sessions; one request per ticker."""

    def fetch(request, timeout):
        from datetime import timedelta
        from urllib.parse import parse_qs, urlparse

        requests.append(request)
        ticker = request.full_url.split("/daily/")[1].split("/")[0]
        query = parse_qs(urlparse(request.full_url).query)
        first = date.fromisoformat(query["startDate"][0])
        last = date.fromisoformat(query["endDate"][0])
        rows = []
        scale = 1 if ticker == "SPY" else 8.3
        day = first
        while day <= last:
            if day.weekday() < 5:
                rows.append(
                    {
                        "date": f"{day.isoformat()}T00:00:00Z",
                        "open": 10 * scale,
                        "high": 12 * scale,
                        "low": 9 * scale,
                        "close": 11 * scale,
                        "adjClose": (8.5 * scale) if adjusted else None,
                        "volume": 100,
                        "divCash": 0.25 if ticker == "SPY" and day == REGULAR else 0,
                        "splitFactor": split,
                    }
                )
            day += timedelta(days=1)
        return io.BytesIO(json.dumps(rows).encode())

    return fetch


def _source(**options):
    requests: list = []
    provider = TiingoProvider(resolve_auth(TiingoProvider.auth, explicit={"token": "sentinel"}))
    source = mem.daily_source(provider, SETTINGS)
    return (
        source,
        requests,
        patch(
            "joseph_dal_tiingo.build_opener",
            return_value=SimpleNamespace(open=_payload(requests, **options)),
        ),
    )


def test_daily_rows_carry_raw_close_vendor_adjustment_and_ex_date_actions(tmp_path):
    source, _, opener = _source()
    with opener, pytest.warns(UserWarning):
        result = admit_memory(_cells(EARLY, REGULAR), source)
    events = list(result.events())
    assert [(stamp.isoformat(), row["symbol"]) for stamp, row in events] == [
        ("2024-11-29T18:00:00+00:00", BIL),
        ("2024-11-29T18:00:00+00:00", SPY),
        ("2024-12-02T21:00:00+00:00", BIL),
        ("2024-12-02T21:00:00+00:00", SPY),
    ]
    spy = events[3][1]
    assert (spy["close"], spy["adj_close"], spy["adj_close_basis"], spy["price_basis"]) == (
        11,
        8.5,
        "vendor",
        "unadjusted",
    )
    assert (spy["dividend"], spy["split"], spy["payment"]) == (0.25, 1, "2024-12-02")
    assert "round_up" not in spy and spy["tradable"] is True
    assert spy["known_at"] == spy["timestamp"] == "2024-12-02T21:00:00+00:00"
    assert (spy["subject"], spy["asset_type"], spy["day"], spy["source"]) == (
        SPY,
        "ETF",
        "2024-12-02",
        "tiingo",
    )
    assert events[2][1]["payment"] is None
    record = result.manifest["revisions"][0]["record"]
    assert (record["schema_version"], record["source"]) == (mem.DAILY_SCHEMA, "tiingo")
    assert result.manifest["mode"] == "memory"
    assert list(tmp_path.iterdir()) == []


def test_one_request_per_mapped_symbol_with_explicit_dates():
    source, requests, opener = _source()
    with opener, pytest.warns(UserWarning):
        list(source.rows(_cells(EARLY, REGULAR)))
    assert len(requests) == 2
    assert all("startDate=2024-11-29" in r.full_url for r in requests)
    assert all("endDate=2024-12-02" in r.full_url for r in requests)
    assert {r.full_url.split("/daily/")[1].split("/")[0] for r in requests} == {"SPY", "BIL"}
    assert all("sentinel" not in r.full_url for r in requests)


def test_unmapped_symbols_are_never_requested():
    source, requests, opener = _source()
    with opener, pytest.warns(UserWarning):
        list(source.rows(_cells(REGULAR, symbols=(SPY,))))
    assert [r.full_url.split("/daily/")[1].split("/")[0] for r in requests] == ["SPY"]


def test_missing_adjusted_close_is_rejected_not_copied_from_close():
    source, _, opener = _source(adjusted=False)
    with opener, pytest.warns(UserWarning), pytest.raises(ValueError, match="adjusted close"):
        list(source.rows(_cells(REGULAR, symbols=(SPY,))))


def test_split_in_a_traded_fund_declares_floor_conversion():
    source, _, opener = _source(split=2)
    with opener, pytest.warns(UserWarning):
        rows = [row for _, _, row in source.rows(_cells(REGULAR, symbols=(SPY,)))]
    assert rows[0]["split"] == 2 and rows[0]["round_up"] is False


def test_unmapped_symbol_and_non_session_day_are_rejected_before_any_request():
    source, requests, opener = _source()
    with opener:
        with pytest.raises(ValueError, match="no verified Tiingo mapping"):
            list(source.rows(_cells(REGULAR, symbols=("NYSE_ARCA.AGG",))))
        with pytest.raises(ValueError, match="not a session"):
            list(source.rows(_cells(date(2024, 11, 30), symbols=(SPY,))))
        with pytest.raises(ValueError, match="mapping interval"):
            list(source.rows(_cells(date(2024, 12, 4), symbols=(SPY,))))
    assert requests == []


def test_settings_require_explicit_mappings_and_calendar():
    provider = TiingoProvider(resolve_auth(TiingoProvider.auth, explicit={"token": "sentinel"}))
    for settings in (
        {},
        {"mappings": SETTINGS["mappings"]},
        {"calendar": "XNYS", "mappings": []},
        {"calendar": "XNYS", "mappings": [{"symbol": SPY, "ticker": "SPY"}]},
    ):
        with pytest.raises(ValueError):
            mem.daily_source(provider, settings)
    assert [m.ticker for m in mem.mappings(SETTINGS)] == ["SPY", "BIL"]


def test_calendar_rows_follow_xnys_sessions_and_early_closes():
    pytest.importorskip("exchange_calendars")
    sessions = mem.ExchangeCalendarSessions("XNYS").sessions(date(2024, 11, 28), date(2024, 12, 2))
    assert [day.isoformat() for day in sessions] == ["2024-11-29", "2024-12-02"]
    assert sessions[EARLY] == datetime(2024, 11, 29, 18, tzinfo=UTC)
    assert sessions[REGULAR] == datetime(2024, 12, 2, 21, tzinfo=UTC)
    source = mem.ExchangeCalendarMemorySource("XNYS")
    days = (date(2024, 11, 28), EARLY, date(2024, 11, 30), REGULAR)
    result = admit_memory(
        frozenset(CoverageCell("trading_calendar", day, None) for day in days), source
    )
    rows = [row for _, row in result.events()]
    assert [row["is_trading"] for row in rows] == [False, True, False, True]
    assert [row["day"] for row in rows] == list(days)
    assert all(row["trade_date"] == row["day"] for row in rows)
    assert result.revisions[0].record.capability_id == "trading_calendar"


def test_validate_daily_universe_requires_mappings_for_the_whole_universe():
    def config(dal=None, **changes):
        base = {
            "start": date(2024, 11, 29),
            "end": date(2024, 12, 2),
            "universe": [{"symbol": SPY}, {"symbol": BIL}],
            "dal": {
                "sources": {"daily_bars": ["tiingo"]},
                "providers": {"tiingo": SETTINGS, "exchange_calendars": {"calendar": "XNYS"}},
            },
        }
        base["dal"].update(dal or {})
        base.update(changes)
        return base

    assert TiingoProvider.validate_daily_universe(config()) is True
    assert TiingoProvider.validate_daily_universe(config(universe=[{"symbol": SPY}])) is False
    assert TiingoProvider.validate_daily_universe(config(dal={"cache_dir": "/tmp/x"})) is False
    assert (
        TiingoProvider.validate_daily_universe(
            config(dal={"corporate_actions": {"source": "daily_bars"}})
        )
        is False
    )
    assert (
        TiingoProvider.validate_daily_universe(config(dal={"revisions": {"daily_bars": ["/x"]}}))
        is False
    )
    assert TiingoProvider.validate_daily_universe(config(end=date(2024, 12, 4))) is False
    assert (
        TiingoProvider.validate_daily_universe(
            config(dal={"sources": {"daily_bars": ["tiingo", "other"]}})
        )
        is False
    )
    assert TiingoProvider.validate_daily_universe({"dal": {"sources": {}}}) is False


@pytest.fixture(autouse=True)
def _isolated_credentials(monkeypatch, tmp_path):
    """No shared credential file and no Tiingo token in the environment unless a test sets one."""
    monkeypatch.setenv("HOME", str(tmp_path / "home"))
    monkeypatch.setenv("XDG_CONFIG_HOME", str(tmp_path / "xdg"))
    monkeypatch.delenv(TiingoProvider.auth.key("token"), raising=False)


def test_registration_builds_sources_with_resolved_credentials(monkeypatch, tmp_path):
    import joseph_dal_tiingo

    providers = discover_batch_providers(
        [joseph_dal_tiingo], provider_ids={"tiingo", "exchange_calendars"}
    )
    assert not providers["tiingo"].cache_default
    assert not providers["exchange_calendars"].cache_default
    assert providers["tiingo"].memory_batch is True
    assert providers["exchange_calendars"].memory_batch is True
    monkeypatch.setenv(TiingoProvider.auth.key("token"), "sentinel-secret")
    source = providers["tiingo"].memory_source("daily_bars", SETTINGS)
    assert isinstance(source, mem.TiingoDailyMemorySource) and source.provider_id == "tiingo"
    calendar = providers["exchange_calendars"].memory_source(
        "trading_calendar", {"calendar": "XNYS"}
    )
    assert isinstance(calendar, mem.ExchangeCalendarMemorySource)
    with pytest.raises(UnsupportedDemand, match="has no daily_bars capability"):
        providers["exchange_calendars"].memory_source("daily_bars", {"calendar": "XNYS"})
    with pytest.raises(ProviderDiscoveryError, match="memory only"):
        select_preflight(
            _cells(REGULAR),
            ["tiingo"],
            providers,
            work_dir=tmp_path,
            cache_dir=tmp_path / "cache",
            provider_settings={"tiingo": {"cache": True}},
        )
    assert list(tmp_path.iterdir()) == []
    monkeypatch.delenv(TiingoProvider.auth.key("token"))
    with pytest.raises(DalHostError, match="could not activate"):
        providers["tiingo"].memory_source("daily_bars", SETTINGS)


def test_provider_refuses_a_capability_it_does_not_serve():
    provider = TiingoProvider(resolve_auth(TiingoProvider.auth, explicit={"token": "sentinel"}))
    with pytest.raises(ValueError, match="no trading_calendar"):
        provider.memory_sources("trading_calendar", {"calendar": "XNYS"})


def test_calendar_source_requires_exchange_calendars_installed(monkeypatch):
    import builtins

    original = builtins.__import__

    def refusing(name, *args, **kwargs):
        if name == "exchange_calendars":
            raise ImportError("no exchange_calendars")
        return original(name, *args, **kwargs)

    monkeypatch.setattr(builtins, "__import__", refusing)
    with pytest.raises(ImportError, match="exchange-calendars"):
        mem.ExchangeCalendarSessions("XNYS")
    assert Path(mem.__file__).name == "memory.py"


def test_sparse_demand_uses_only_each_symbols_requested_days(monkeypatch):
    source, requests, opener = _source()
    monkeypatch.setattr("joseph_dal_tiingo.time.sleep", lambda _: None)
    cells = {CoverageCell("daily_bars", EARLY, BIL), CoverageCell("daily_bars", REGULAR, SPY)}
    with opener, pytest.warns(UserWarning):
        result = admit_memory(cells, source)
    assert len(result.rows) == len(cells)
    assert len(requests) == 2
    assert all(
        "startDate=2024-11-29&endDate=2024-11-29" in r.full_url
        for r in requests
        if "/BIL/" in r.full_url
    )
    assert all(
        "startDate=2024-12-02&endDate=2024-12-02" in r.full_url
        for r in requests
        if "/SPY/" in r.full_url
    )


def test_duplicate_mappings_rejected():
    with pytest.raises(ValueError, match="distinct"):
        mem.mappings({"mappings": [SETTINGS["mappings"][0], SETTINGS["mappings"][0]]})


@pytest.mark.parametrize(
    "field,value",
    [("ticker", None), ("ticker", True), ("ticker", 1), ("start", "20241125"), ("end", 20241203)],
)
def test_mapping_does_not_coerce_invalid_values(field, value):
    row = dict(SETTINGS["mappings"][0])
    row[field] = value
    with pytest.raises(ValueError, match="invalid Tiingo mapping"):
        mem.mappings({"mappings": [row]})


@pytest.mark.parametrize("override", [False, None])
def test_select_preflight_uses_registered_uncached_sources(tmp_path, monkeypatch, override):
    import joseph_dal_tiingo

    providers = discover_batch_providers([joseph_dal_tiingo])
    settings = dict(SETTINGS)
    if override is not None:
        settings["cache"] = override
    monkeypatch.setenv(TiingoProvider.auth.key("token"), "sentinel")
    _, _, opener = _source()
    with opener, pytest.warns(UserWarning):
        _, admitted = select_preflight(
            _cells(REGULAR),
            ["tiingo"],
            providers,
            work_dir=tmp_path / "work",
            cache_dir=tmp_path / "cache",
            provider_settings={"tiingo": settings},
        )
    assert len(list(admitted.events())) == 2
    assert admitted.manifest["cache"] == {
        "effective": False,
        "source": "configuration" if override is not None else "provider",
    }
    assert not list(tmp_path.iterdir())
