# Binance Vision history provider

This optional plugin reads public Binance Vision archives for the qualified BTCUSDT and ETHUSDT spot and USDT linear-perpetual routes. It does not require credentials or provide trading. Use and retain the data only as permitted by [Binance's public-data terms](https://github.com/binance/binance-public-data/blob/master/TERMS_AND_CONDITIONS.md). Archive bytes and user data should stay outside the source repository.

Six independent `joseph_dal.providers` entries bind one provider to one capability:

| Provider | Capability | Scope |
| --- | --- | --- |
| `binance-vision-spot-minute` | `crypto-spot-bar-minute` | Spot 1m |
| `binance-vision-spot-trades` | `crypto-spot-raw-trade` | Spot individual executions |
| `binance-vision-perpetual-trade-minute` | `crypto-perpetual-trade-bar-minute` | Perpetual trade price, 1m |
| `binance-vision-perpetual-mark-minute` | `crypto-perpetual-mark-bar-minute` | Perpetual mark price, 1m |
| `binance-vision-perpetual-index-minute` | `crypto-perpetual-index-bar-minute` | Perpetual index price, 1m |
| `binance-vision-perpetual-funding` | `crypto-perpetual-funding-rate` | Perpetual published funding events |

The plugin requests the DAL `parquet` extra so publishing revisions works without installing another provider. Install the plugin together with a compatible Joseph DAL and Joseph API release that provides the crypto market records. The existing API release dependency does not by itself establish that those records are available: until an aligned release is confirmed, discovery works but acquisition needs a separately supplied compatible API in an isolated environment. A bare `BTCUSDT` is ambiguous; use `BINANCE.SPOT:BTCUSDT` or `BINANCE.LINEAR_PERP:BTCUSDT:USDT` (and the corresponding ETH route). Minute cells require interval `1`; event cells have no interval.

Discovery creates no network client. Acquisition checks the official SHA-256 sidecar and exact ZIP member before decoding. Spot timestamps, trade IDs and counts must contain only ASCII digits. The final unused kline column must be a valid nonnegative decimal.

The standalone spot verifier checks an explicitly supplied day against both the daily 1m and raw-trade archives: OHLC, base and quote volumes, trade count, and both taker-buy volumes must agree exactly. Single-capability spot acquisition is disabled. DAL’s `acquire_crypto_spot_pair` accepts both registrations and explicit minute and trade demand sets with identical symbol-day scopes. It dispatches their shared callback once, validates both archives per scope, and publishes both revisions together after verification. Millisecond source times apply before 2025-01-01 UTC, microseconds from that date. Inclusive source closes become exclusive half-open windows. The source does not prove when individual values first became known, so they cannot be used as point-in-time evidence without independent availability information. An independently pinned revision and expected record are required for offline replay; strict-local reads cannot acquire live data. A failed partition never establishes an empty day. For readable trade files, diagnostics count each observed defect category and identify its first source row. Missing-ID counts are reported only when every ID can be parsed; if CSV scanning stops early, counts are explicitly partial and the last complete row is reported. Archive checksum or ZIP failures report that row scanning did not start.

For example, after installing compatible host, plugin and API versions, a caller can explicitly request one paired day:

```python
from datetime import date
from pathlib import Path
from joseph_dal.coverage import CoverageCell
from joseph_dal.crypto_history import acquire_crypto_spot_pair
from joseph_dal.row_registration import register_row_provider
from joseph_dal.schemas import default_registry
from joseph_dal_binance_vision.spot import spot_minute, spot_trades

day = date(2025, 1, 1)
symbol = "BINANCE.SPOT:BTCUSDT"
minute = CoverageCell("crypto-spot-bar-minute", day, symbol, 1)
trade = CoverageCell("crypto-spot-raw-trade", day, symbol)
schemas = default_registry()
minute_revision, trade_revision = acquire_crypto_spot_pair(
    register_row_provider(spot_minute(), registry=schemas),
    register_row_provider(spot_trades(), registry=schemas),
    minute_demand={minute},
    trade_demand={trade},
    target_dir=Path("revisions"),
)
```

The current spot mapping uses source identity version `mapping-v2` and pair identity `spot-pair-v2`; earlier experimental revisions remain distinct. Record the resulting revisions and separately retain their expected records before offline use. This example performs live public acquisition and can require substantial memory for a full day.

The helper interface shared by all six roles is `load_archive(Partition(relative_path, member, unit), fetch)`: paths are relative to `data/`, `member` is the single expected CSV name, `unit` is `ms` or `us`, and `fetch` receives the complete URL and returns bytes. The return value contains uncompressed member bytes, the ZIP SHA-256 and the original partition. No files are extracted. The current decoder holds an uncompressed day in memory; paired acquisition encodes one trade record at a time but retains encoded rows until the pair passes, and may require substantial memory. Measure resources before scaling.

The shared downloader sends one request per call and rejects redirects. Spot requests use a 60-second timeout and perpetual requests use 30 seconds. A custom `fetch` must make one attempt per call without hidden retries. DAL counters record sidecar and ZIP attempts separately, including transport failures. Integrity checks happen after transport. The optional CCXT comparison also reports each vendor page call with the requested minute count.

Funding discovery needs no inventory. For acquisition, supply the funding provider's `provider_settings` with an independent `event_inventory` mapping from `(qualified_symbol, date)` to an ordered mapping of UTC epoch microseconds to interval hours. Time-only tuples no longer establish coverage. Never derive the expected inventory from the archive being checked. Funding is a published rate, not an account payment. See [PERPETUAL.md](PERPETUAL.md) for source mapping and limitations.

For an independent public REST check, install CCXT separately in an isolated environment with the compatible API and this plugin, then run `python -m joseph_dal_binance_vision.ccxt_check BTCUSDT 2025-01-01` (or substitute `ETHUSDT`). The command uses the public market-data domain, no credentials or environment proxy, and prints the CCXT version, endpoint, UTC bounds and page requests. The comparison requests at most 1,000 minutes per page, advances by one minute, compares timestamps and the five CCXT numeric OHLCV values, and returns the UTC scope, actual page sizes, row count and SHA-256 of its JSON projection. The command also prints both verified ZIP SHA-256 values. Record the CCXT version, endpoint, command and result; an unavailable endpoint or incomplete overlap leaves this check pending. REST does not modify archive pins and is never invoked by replay.

Disable the affected provider for new acquisition after a source correction or failure. Preserve the previous independently verified expected record and revision pin for offline reads; revalidate both spot archives before publishing a changed pair. Report the product, UTC day, archive and failure without inventing missing rows.
