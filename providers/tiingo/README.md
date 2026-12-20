# Tiingo daily provider

Install from the repository root with `python -m pip install -e . -e ./providers/tiingo`.

The default `daily` method returns unadjusted OHLCV and `adj_close` in memory and warns that persistent
caching is disabled because Tiingo Starter terms prohibit retaining market data on disk.
The caller must verify the exchange-to-ticker mapping and supply trading dates. A successful
response does not establish historical completeness beyond the explicitly requested cells.

`close` is unadjusted. `adj_close` is Tiingo `adjClose`, which incorporates split and dividend
adjustments according to Tiingo's EOD documentation; when absent it is NaN, never copied from
`close`. `open_interest` is NaN when unavailable and `extra` is an empty object when no extension
is available. Missing numeric values are represented by JSON `null` in retained v2 revisions and
restored to NaN when read.

The default path does not persist source data and does not publish a DAL revision. Tiingo account
terms and plan restrictions govern access and use. In particular, Tiingo's Starter terms do not
permit durable data storage. Persistent acquisition must only be enabled when your Tiingo plan
and applicable terms permit it; the plugin cannot determine your license rights.

```python
import os
from datetime import date

from joseph_api import resolve_auth
from joseph_dal_tiingo import InstrumentMapping, TiingoProvider

credentials = resolve_auth(TiingoProvider.auth, explicit={"token": os.environ["TIINGO_TOKEN"]})
provider = TiingoProvider(credentials)
mapping = InstrumentMapping("NASDAQ.MSFT", "MSFT", date(2024, 1, 2), date(2024, 1, 5))
bars = provider.daily(mapping, {date(2024, 1, day) for day in (2, 3, 4, 5)})
```

The host credential resolver also supports `JOSEPH_TIINGO_TOKEN` when environment input is
allowed. When this plugin is installed, DAL's `discover_providers()` resolves credentials for
all installed declaring providers; discovery fails if the Tiingo token is missing, including when
the caller intends to select a different provider. Treat tokens as secrets and do not paste them
into examples or logs.

## Opt-in persistent cache and replay

For an account and use that permit durable retention, pass `enable_persistent_cache=True` to
`TiingoAcquisition`; omission fails before dispatch. Supply a trustworthy current closed-week
boundary; only dates before it are eligible for shared cache discovery. Protect the cache and
work directories. Revisions include the explicit ticker mapping and only validated rows count as
coverage. Missing dates are not automatically interpreted as market closures.
The reader uses UTC midnight as a synthetic label for a source trading date, not a trade time.

```python
from pathlib import Path
from joseph_dal.coverage import CoverageCell
from joseph_dal.preflight_cache import cached_preflight
from joseph_dal_tiingo.cache import TiingoAcquisition, merged_rows

cache = Path("/path/to/protected/cache")
cache.mkdir(parents=True, exist_ok=True)
adapter = TiingoAcquisition(
    provider,
    [mapping],
    cache,
    Path("/path/to/protected/work"),
    closed_week_before=lambda: date(2024, 1, 8),
    enable_persistent_cache=True,
)
cells = {CoverageCell("daily_bars", date(2024, 1, day), "NASDAQ.MSFT") for day in (2, 3, 4, 5)}
result = cached_preflight(cells, adapter, cache)
for row in merged_rows(result.revisions):
    pass  # consume the verified row
```

The boundary in this historical example is illustrative; for actual use the caller must supply
the correct boundary for the current trading week. `TiingoLocalReader([mapping])` is file-only
and can replay a pinned manifest through DAL `preflight` without creating a live provider.
New revisions use `tiingo-daily-raw-adjusted-v2`. To replay existing unmodified raw-v1
revisions, use `TiingoLegacyLocalReader([mapping])`; its missing adjusted close reads as NaN.
Use `merged_rows` for multi-symbol or fragmented cached revisions: generic DAL `open_stream`
reads revisions sequentially, so overlapping time windows may otherwise fail ordering checks.

For a standard DAL export with a plan permitting retention, call
`provider.configure_export(mapping, days, enable_persistent_cache=True)`, then pass the
configured provider, a `Window`, and destination to DAL `publish_revision`. Without explicit
configuration the export fails before any request or file write.

For in-memory analysis, use `provider.daily(mapping, days, include_actions=True)`.
Each row's `extra` includes the cash dividend per share (`dividend`) and the
split multiplier (`split`). Missing or invalid action fields raise ValueError.
Default reads, exports and persistent cache formats stay unchanged.

For multiple instruments use `provider.daily(symbols=mappings, days=days)`.
Every mapping must cover all requested sessions. The provider checks the
entire batch, including symbol and case-insensitive ticker uniqueness, before
the first request. A date on a price or distribution is not evidence of its
historical publication time.

## In-memory Batch sources

Install `joseph-dal-tiingo[memory]` to include exchange calendar support.

The `joseph_dal_tiingo` module exposes `DAL_PROVIDERS` with `tiingo` and
`exchange_calendars`. Their in-memory source factories accept a calendar name;
Tiingo additionally requires caller-verified mappings with `symbol`, `ticker`,
`start` and `end`. Credentials are resolved by the host, not passed in source
settings. Dates outside the mapping, missing fields, incomplete coverage and
repeated symbols or tickers are rejected. Sparse demands are grouped by symbol.

The source preserves raw close and vendor-adjusted close as distinct fields.
Its dividend payment on the ex-date is an explicit research assumption, and
split rounding is stated when a split is present. Scheduled close is a labelled
historical availability assumption, not evidence of receipt. Admission retains
rows in memory; any downstream logging or persistence is the host's
responsibility and must comply with the caller's data rights.
