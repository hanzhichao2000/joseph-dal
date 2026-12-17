import io
import json
import math
from datetime import date
from types import SimpleNamespace
from unittest.mock import patch
from urllib.error import HTTPError

import pytest
from joseph_api import resolve_auth
from joseph_dal_tiingo import InstrumentMapping, TiingoProvider

from joseph_dal import ProviderDiscoveryError, discover_providers, host


def credentials():
    return resolve_auth(TiingoProvider.auth, explicit={"token": "sentinel-secret"})


def mapping():
    return InstrumentMapping("NASDAQ.MSFT", "MSFT", date(2024, 1, 1), date(2024, 1, 5))


def test_daily_memory_mapping_and_warning():
    payload = [
        {
            "date": "2024-01-02T00:00:00Z",
            "open": 10,
            "high": 12,
            "low": 9,
            "close": 11,
            "adjClose": 8.5,
            "volume": 100,
        }
    ]
    seen = []

    def fetch(request, timeout):
        seen.append(request)
        return io.BytesIO(json.dumps(payload).encode())

    with (
        patch("joseph_dal_tiingo.build_opener", return_value=SimpleNamespace(open=fetch)),
        pytest.warns(UserWarning, match="Starter"),
    ):
        rows = TiingoProvider(credentials()).daily(mapping(), {date(2024, 1, 2)}, interval=0)
    assert rows[0]["symbol"] == "NASDAQ.MSFT"
    assert rows[0]["price_basis"] == "unadjusted"
    assert rows[0]["close"] == 11 and rows[0]["adj_close"] == 8.5
    assert math.isnan(rows[0]["open_interest"]) and rows[0]["extra"] == {}
    assert "sentinel-secret" not in seen[0].full_url
    assert seen[0].get_header("Authorization") == "Token sentinel-secret"


def test_missing_adjusted_close_is_nan_not_close():
    payload = [{"date": "2024-01-02", "open": 10, "high": 12, "low": 9, "close": 11, "volume": 100}]
    opener = SimpleNamespace(
        open=lambda *_args, **_kwargs: io.BytesIO(json.dumps(payload).encode())
    )
    with patch("joseph_dal_tiingo.build_opener", return_value=opener), pytest.warns(UserWarning):
        row = TiingoProvider(credentials()).daily(mapping(), {date(2024, 1, 2)}, interval=0)[0]
    assert row["close"] == 11
    assert math.isnan(row["adj_close"])


def test_invalid_identity_or_missing_rows():
    with pytest.raises(ValueError):
        InstrumentMapping("MSFT", "MSFT", date(2024, 1, 1), date(2024, 1, 5))
    with (
        patch(
            "joseph_dal_tiingo.build_opener",
            return_value=SimpleNamespace(open=lambda *args, **kwargs: io.BytesIO(b"[]")),
        ),
        pytest.warns(UserWarning),
        pytest.raises(ValueError, match="incomplete"),
    ):
        TiingoProvider(credentials()).daily(mapping(), {date(2024, 1, 2)}, interval=0)


def test_nyse_arca_identity_is_distinct():
    spy = InstrumentMapping("NYSE_ARCA.SPY", "SPY", date(2024, 1, 2), date(2024, 1, 5))
    assert spy.symbol == "NYSE_ARCA.SPY" and spy.ticker == "SPY"


def test_discovery_and_missing_credentials(monkeypatch, tmp_path):
    monkeypatch.setenv("HOME", str(tmp_path))
    monkeypatch.setenv("XDG_CONFIG_HOME", str(tmp_path))
    monkeypatch.delenv("JOSEPH_TIINGO_TOKEN", raising=False)
    monkeypatch.setattr(
        host,
        "_entry_points",
        lambda group: [SimpleNamespace(name="tiingo", load=lambda: TiingoProvider)],
    )
    provider = discover_providers(explicit={"token": "sentinel-secret"})["tiingo"]
    assert provider.capabilities[0].capability_id == "daily_bars"
    assert "sentinel-secret" not in repr(provider)
    with pytest.raises(ProviderDiscoveryError) as exc:
        discover_providers()
    assert "sentinel-secret" not in str(exc.value)


@pytest.mark.parametrize(
    "rows",
    [
        [{"date": "2024-01-02", "open": 1, "high": 1, "low": 0, "close": 0, "volume": 1}],
        [{"date": "2024-01-02", "open": 1, "high": 1, "low": 0, "close": 1, "volume": 1}],
        [{"date": "2024-01-02", "open": 2, "high": 1, "low": 1, "close": 2, "volume": 1}],
        [
            {"date": "2024-01-02", "open": 1, "high": 2, "low": 1, "close": 2, "volume": 1},
            {"date": "2024-01-02", "open": 1, "high": 2, "low": 1, "close": 2, "volume": 1},
        ],
        [{"date": "2024-01-03", "open": 1, "high": 2, "low": 1, "close": 2, "volume": 1}],
    ],
)
def test_invalid_duplicate_and_out_of_range_rows_fail(rows):
    opener = SimpleNamespace(open=lambda *_args, **_kwargs: io.BytesIO(json.dumps(rows).encode()))
    with (
        patch("joseph_dal_tiingo.build_opener", return_value=opener),
        pytest.warns(UserWarning),
        pytest.raises(ValueError),
    ):
        TiingoProvider(credentials()).daily(mapping(), {date(2024, 1, 2)}, interval=0)


def test_http_error_has_no_secret_or_retry():
    calls = []

    def fail(request, timeout):
        calls.append(1)
        raise HTTPError(request.full_url, 429, "sentinel-secret", {}, None)

    with (
        patch("joseph_dal_tiingo.build_opener", return_value=SimpleNamespace(open=fail)),
        pytest.warns(UserWarning),
        pytest.raises(RuntimeError) as error,
    ):
        TiingoProvider(credentials()).daily(mapping(), {date(2024, 1, 2)}, interval=0)
    assert calls == [1]
    assert str(error.value) == "Tiingo request failed with HTTP 429"


def test_daily_actions_are_opt_in():
    item = {"date": "2024-01-02", "open": 10, "high": 12, "low": 9, "close": 11, "volume": 100}
    opener = SimpleNamespace(open=lambda *a, **kw: io.BytesIO(json.dumps([item]).encode()))
    provider = TiingoProvider(credentials())
    days = {date(2024, 1, 2)}
    with patch("joseph_dal_tiingo.build_opener", return_value=opener):
        for fields in ({}, {"divCash": -1, "splitFactor": 1}, {"divCash": 0, "splitFactor": 0}):
            item.update(fields)
            with pytest.warns(UserWarning), pytest.raises(ValueError, match="corporate actions"):
                provider.daily(mapping(), days, interval=0, include_actions=True)
        item.update(divCash=0.25, splitFactor=2)
        with pytest.warns(UserWarning):
            assert provider.daily(mapping(), days, interval=0)[0]["extra"] == {}
        with pytest.warns(UserWarning):
            row = provider.daily(mapping(), days, interval=0, include_actions=True)[0]
        assert row["extra"] == {"dividend": 0.25, "split": 2}


@pytest.mark.parametrize(
    "second,error",
    [
        (object(), TypeError),
        (mapping(), ValueError),
        (InstrumentMapping("NYSE.OTHER", "OTHER", date(2024, 1, 3), date(2024, 1, 5)), ValueError),
        (InstrumentMapping("NYSE.MSFT", "MSFT", date(2024, 1, 1), date(2024, 1, 5)), ValueError),
    ],
)
def test_batch_rejects_invalid_later_mapping_before_any_request(second, error):
    provider = TiingoProvider(credentials())
    with patch("joseph_dal_tiingo.build_opener") as opener:
        opener.side_effect = AssertionError("unexpected request before validation")
        with pytest.raises(error):
            provider.daily(symbols=[mapping(), second], days={date(2024, 1, 2)}, interval=0)
        opener.assert_not_called()
