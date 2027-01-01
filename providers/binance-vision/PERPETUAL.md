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

A funding acquisition requires an independently established ordered inventory of expected
UTC event times in microseconds for every requested product and day. Supply it to
`perpetual_funding(event_inventory={(symbol, day): (event_us, ...)})`; the archive cannot
supply its own completeness evidence. A missing or mismatching inventory fails the request.
Successful checksum and a comparison against the same archive do not prove that the venue
published every expected event. No unknown event is filled with zero.

Archive event times do not establish when values became known. Records without independent
first-known evidence cannot satisfy point-in-time requests. DAL publishes and verifies each
capability separately; keep independently recorded expected revision records and use fixed pins
for offline reads. A damaged or missing source leaves the affected scope unresolved.
The error identifies the provider, price role or funding role, qualified product, UTC day,
partition and cause. Repair or reacquire and revalidate the affected partition; retain prior pins
and choose a known revision for offline rollback. Never substitute another price role or current
network data.

The provider needs a compatible Joseph API version containing the crypto record models. The
currently declared API release must supply those models before governed integration; a local
verification wheel is not a release pin. Review Binance Vision terms before downloading or
redistributing data. The provider uses public read-only endpoints and does not use account keys.

The perpetual integration tests require the crypto record models. For an explicitly selected legacy API,
set `JOSEPH_TEST_LEGACY_API=1` to skip only tests that need those unavailable models while
continuing model-independent checks. A valid demand still fails before transport in that mode.
