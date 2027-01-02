# USD-M perpetual history

The Binance Vision provider supplies separate one-minute trade, mark and index prices, and
published funding events, for the qualified `BINANCE.LINEAR_PERP:BTCUSDT:USDT` and
`BINANCE.LINEAR_PERP:ETHUSDT:USDT` routes. Bare symbols, spot routes and other products are
rejected before transport. A price demand must specify interval `1`; a funding demand has no
minute interval. The registrations bind independently:

| Provider ID | DAL capability |
| --- | --- |
| `binance-vision-perpetual-trade-minute` | `crypto-perpetual-trade-bar-minute` |
| `binance-vision-perpetual-mark-minute` | `crypto-perpetual-mark-bar-minute` |
| `binance-vision-perpetual-index-minute` | `crypto-perpetual-index-bar-minute` |
| `binance-vision-perpetual-funding` | `crypto-perpetual-funding-rate` |

The shared downloader verifies the official SHA-256 sidecar and the sole expected ZIP member.
Each daily price file must contain all 1,440 ordered UTC minutes with millisecond open and
inclusive close. CSV files may omit the header or use the complete 12-column source header in
its original order; unexpected, missing, duplicated or reordered column names are rejected. The exclusive end is one millisecond after the source close. All prices are
stored as decimal text; only the trade series has traded base volume. The index series records
its source pair as the index reference. These prices are not executable quotes.

Funding is read from monthly files, one download per product and month per acquisition. The
entire verified month is checked before selecting the requested UTC days. Each event retains
its millisecond timestamp, source interval in hours, signed fractional rate, original CSV rate
text, archive digest and row locator. Scientific notation is converted exactly to decimal for
the API record while its source spelling remains in row evidence. Funding rates are published
observations, not forecasts or account cash flows.

For each requested product and UTC day, supply an independent schedule mapping event times
(UTC epoch microseconds) to the applicable positive integer interval in hours. Enter the events
in strictly increasing time order. For example, the following synthetic schedule changes the
interval at its second event.

```python
from datetime import date
from joseph_dal_binance_vision.perpetual import perpetual_funding

symbol = "BINANCE.LINEAR_PERP:BTCUSDT:USDT"
day = date(2025, 1, 1)
schedule = {1735689600015000: 8, 1735718400000000: 4}
provider = perpetual_funding(event_inventory={(symbol, day): schedule})
```

Keep the schedule independent of the archive being checked. An effective exchange schedule
or independently verified event records can supply the intervals. Elapsed time between rows
alone cannot establish the interval at a frequency change or on a day with one event.
Missing schedules, empty mappings and time-only tuples fail before download.
After checking the month for malformed rows and invalid or unordered event times, the provider
compares each requested day's exact ordered times and hours against its schedule. Any mismatch
leaves coverage unresolved. No missing event is filled with zero.

For a verified zero-event day, supply a `joseph_dal.crypto_history.FundingZeroEventDay`
as that cell's `event_inventory` value. Its archive fields are `archive_source`
(`binance-vision`), `archive_dataset` (`fundingRate`), `archive_partition` (path
relative to `data/`), and `archive_sha256` (digest of the matching monthly ZIP).
`inventory_receipt` is the exact UTF-8 JSON text of a separately verified coverage
receipt, and `inventory_sha256` is its lowercase SHA-256. The receipt uses the fields below.

| Field | Required value |
| --- | --- |
| `source` | `https://fapi.binance.com/fapi/v1/fundingRate` |
| `product` | Qualified symbol for this cell |
| `start_us`, `end_us` | Integer UTC epoch microseconds for midnight and the next midnight, with the end exclusive |
| `event_times_us` | Empty array for a whole UTC day verified to contain no settled events |
| `coverage_sha256` | Lowercase SHA-256 of the independently verified coverage artifact |

Verify the original request scope, successful response pages, pagination exhaustion
and day boundaries before constructing the receipt. Keep those artifacts alongside
the independent revision expectation. A bare empty HTTP response, failed query or
month slice is insufficient. The plugin verifies the expected ZIP digest, parses
the full archive and rejects a declared zero-event day if any event falls in it.
An explicit zero rate in a real event remains a row and requires its own verified
event time and interval.

Archive event times do not establish when values became known. Records without independent
first-known evidence cannot satisfy point-in-time requests. DAL publishes and verifies each
capability separately; keep independently recorded expected revision records and use fixed pins
for offline reads. A damaged or missing source leaves the affected scope unresolved.
The error identifies the provider, price role or funding role, qualified product, UTC day,
partition and cause. Repair or reacquire and revalidate the affected partition; retain prior pins
and choose a known revision for offline rollback. Never substitute another price role or current
network data.

The provider uses the crypto records supplied by the host's pinned Joseph API v0.2.4.
Review Binance Vision terms before downloading or
redistributing data. The provider uses public read-only endpoints and does not use account keys.

The perpetual integration tests require the crypto record models. For an explicitly selected legacy API,
set `JOSEPH_TEST_LEGACY_API=1` to skip only tests that need those unavailable models while
continuing model-independent checks. A valid demand still fails before transport in that mode.
