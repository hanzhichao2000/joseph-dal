# Qualified crypto history

The Binance Vision plugin distribution exposes six entries in `joseph_dal.providers`.
Each entry binds one provider to one independent DAL schema and revision. The host has
no dependency on the plugin.

| Provider ID | Capability | Coverage cell | API record |
| --- | --- | --- | --- |
| `binance-vision-spot-minute` | `crypto-spot-bar-minute` | UTC day, qualified spot symbol, interval 1 | `SpotClosedMinute` |
| `binance-vision-spot-trades` | `crypto-spot-raw-trade` | UTC day, qualified spot symbol | `TradeDelivery` |
| `binance-vision-perpetual-trade-minute` | `crypto-perpetual-trade-bar-minute` | UTC day, qualified perpetual symbol, interval 1 | `PerpetualPriceCandle` with role `trade` |
| `binance-vision-perpetual-mark-minute` | `crypto-perpetual-mark-bar-minute` | UTC day, qualified perpetual symbol, interval 1 | `PerpetualPriceCandle` with role `mark` |
| `binance-vision-perpetual-index-minute` | `crypto-perpetual-index-bar-minute` | UTC day, qualified perpetual symbol, interval 1 | `PerpetualPriceCandle` with role `index` |
| `binance-vision-perpetual-funding` | `crypto-perpetual-funding-rate` | UTC day, qualified perpetual symbol | `PublishedFundingRate` |

Use qualified symbols such as `BINANCE.SPOT:BTCUSDT` and
`BINANCE.LINEAR_PERP:BTCUSDT:USDT`. The plugin supports BTCUSDT and ETHUSDT. The data
contract uses UTC days that include midnight and exclude the following midnight.
Minute bars preserve native open and inclusive close clocks. Funding keeps the actual
event time and declared funding interval. Rates describe published observations.

All six schemas use version `1` and store the validated API record as JSON text in
`record`. The row timestamp is the UTC event or minute-open coordinate. It says nothing
about publication time. A cutoff includes events at or before that instant and
minute bars whose exclusive end is at or before it. Each included observation
requires the API's independent row, field and revision clocks. Inspection without
a cutoff preserves unknown availability.

The legacy `spot-bar-minute` and `future-bar-minute` schemas retain their existing
interval and reader behavior. A lossless revision is admissible only under its
registered crypto capability. Consumers can explicitly project the four prices
and `base_volume` from a decoded `SpotClosedMinute` to OHLCV. Legacy v1 readers
still take revisions published by their own standard capability. Keep the
lossless pin for trade counts, quote volume, buyer-side volume and archive
evidence. Trade, mark, index and funding each retain their own role and pin.

## Publish

Use registered `RowProviderSpec` bindings and DAL revision storage. For perpetual
prices and funding, DAL preflight dispatches one capability and validates its source
evidence, coverage and order before publication. Each registration uses
`RowProviderSpec.archive_binding` with a `CryptoArchiveBinding` to declare its archive
source label, dataset and a partition resolver for the qualified symbol and UTC day.
The resolver works during strict-local replay using the cell alone. DAL checks these
coordinates against the records before publishing and during full revision admission,
even when the reader asks for a subset of the stored days.
Each revision uses one source version and file digest for each source, dataset,
qualified symbol, and archive partition. This applies across all days covered by
a monthly funding archive. A verified correction can be published as a separate revision.

For spot, call `joseph_dal.crypto_history.acquire_crypto_spot_pair` with the minute
and trade registrations, both explicit demand sets, and a `target_dir`. Both demands
must identify the same qualified symbols and UTC days. The minute demand carries
interval 1. The two registrations share one versioned pair source and one callback.
DAL invokes the callback once with both cell sets. The callback reconciles each
authorized archive pair and supplies the reciprocal ZIP hashes as
`evidence.companion_source_revision`. DAL validates both results and publishes both
revisions together. A trade ID must be unique for its qualified product across all
days in the revision. Different products may reuse an ID, and different IDs at
the same instant retain their source order. The returned roots can be read independently.

For funding, the plugin supplies independently
verified UTC event coordinates in `evidence.event_times_us` and the original CSV rate
in `evidence.source_rate_text`. DAL checks both against the decoded events, including
an exact bounded decimal conversion for exponent notation. Archive digests stay
separate from the DAL revision digest. Perpetual archive failures such as a missing
file, checksum mismatch, wrong timestamp unit, incomplete minutes, or an invalid
funding inventory report a fixed reason and the affected capability, product, UTC
day, and registered partition. In a persisted preflight manifest, `archive_failure`
contains the reason code, failure cell, and partition. `gaps` lists all unresolved
cells from the failed request.

Keep the verified expected record outside its revision directory. Record the matching
source and revision identity with the evidence of acquisition. Repeating the same
ordered inputs reuses the revision, while verified corrections produce a new revision.
A failed cell leaves the request unresolved. Use a previously verified pin to roll back.

## Read offline

Supply exactly one registered provider, one revision root or replay manifest, and its
independently retained expected record. This example assumes `provider_registration`,
`revision_root`, `expected_record_path`, and `work_dir` are already configured paths or
objects.

```python
from datetime import date

from joseph_dal import AdmissionRequest, admit_capabilities
from joseph_dal.coverage import CoverageCell
from joseph_dal.crypto_history import decode_crypto_row

capability = "crypto-perpetual-funding-rate"
provider = "binance-vision-perpetual-funding"
cell = CoverageCell(capability, date(2025, 1, 1), "BINANCE.LINEAR_PERP:BTCUSDT:USDT")
session = admit_capabilities(
    AdmissionRequest(
        demands={capability: {cell}},
        sources={capability: [provider]},
        providers={provider: provider_registration},
        revisions={capability: [revision_root]},
        expected_records={capability: expected_record_path},
        work_dir=work_dir,
        read_policy="strict_local",
    )
)
for _, row in session.capability(capability).iter_events():
    funding = decode_crypto_row(capability, row)
```

Pinned replay verifies identity, digests and coverage before reading the selected
capability. A missing cell, altered pin or wrong role fails without a transport call.
For a manifest, provide `replay_manifests` in place of `revisions` and keep the independent
`expected_records` entry. Use a successful preflight result's `manifest` mapping or
its saved JSON path. It must list exactly one receipt with the requested demand and scope.

To replay with a bundle, pass the verified preflight manifest to
`role_from_preflight_manifest` and use `write_bundle_manifest` to store the role
and generate its external SHA-256 pin. The bundle carries the complete expected
record for each crypto role. Store it outside the revision directories and retain
the pin separately. Pass the returned `ManifestRef` as `AdmissionRequest.manifest`
with the demand and source registration. Earlier crypto bundles containing only
the revision ID and content digest require regeneration from retained verified
preflight evidence.
Omit `cache_dir` when replaying a crypto bundle. Both configuration validation and
admission reject that combination.

For exact local cache lookup, call `joseph_dal.preflight_cache.cached_preflight` with
the demand, a local-first row source, the revision's parent directory, and the
independent `RevisionRecord` as `expected_record`. For paired spot publication,
use the immediate parent of the returned root, which is inside the supplied
`target_dir`. An exact match can serve verified scope in the current week.
A missing match or coverage cell returns a gap without acquisition.

For spot minutes, use
`CoverageCell("crypto-spot-bar-minute", day, "BINANCE.SPOT:BTCUSDT", interval=1)`
for pinned reads, exact cache lookup, and manifest replay. A missing interval or
an interval other than `1` is rejected. Raw trades and funding use day-symbol cells
without a minute interval.

The crypto path requires a Joseph API build that provides the shared crypto market
records. Legacy paths continue to work with the existing release pin. Exercise crypto
history in an isolated environment with a separately verified compatible API wheel
until the coordinated API release pin is available.
