# CNE row sources

The experimental `cnequity_daily_rows`, `cnequity_calendar_rows`, and
`cnequity_action_rows` providers
accept `root`, `receipt`, and `expected_record` settings. `root` and the
independent expected record must be absolute paths; the expected record must
be outside the source and must not alias its receipt. DAL verifies the source
receipt against that record before the plugin reads its files. The source record
must cover the observation window and list the daily lake tables, metadata,
action inventory and archived announcements in the existing daily source
layout. The plugin validates their relationships and normalizes source facts;
DAL owns publication, preflight, and reading of resulting rows.

The row sources currently expose close, volume, asset type and calendar flags.
The calendar label remains midnight UTC with assumed timing and no point-in-time
fields. Historical daily rows use the visibility rules below. Calendar rows,
corporate actions and legacy receipts do not inherit the daily bar convention.

The legacy daily replay provider preserves raw open, high and low prices when
present together in the verified source. Prices must be finite, positive and
consistent with the daily range. Close-only records stay close-only. The
provider never substitutes the closing price for a missing opening price.

Legacy daily terms convert the verified per-unit dividend to a float once,
after dividing the announced per-ten-unit cash amount by ten in decimal arithmetic.

Legacy daily and calendar decoders also mark replay labels as assumed. The historical
daily `known_at` value is retained for compatibility only. Explicit cutoff reads
reject those assumptions without modifying the original receipts.

The helpers `publish_daily_revision` and `publish_calendar_revision` are retired.
Use `joseph-dal ingest` with `cnequity_daily_rows` for `spot-bar` and
`cnequity_calendar_rows` for `trading-calendar`. Pass the verified settings
above via `--source-data` and the requested cells via `--cells`. These paths
produce new revisions and cannot recreate historical pins.

For corporate actions, each event or conversion in the independently verified
action inventory must supply a unique `event_id` and an explicit timezone-aware
`publication_timestamp` backed by source evidence. A missing timestamp or ID
refuses the fetch; an empty coverage claim is not inferred. Dividend cash is
exposed as the verified per-unit numeric value, including when the source
inventory records it as a decimal string. Currency is not inferred from this
source. Existing persisted rows retain their original values; this change does
not rewrite them or change source identity.
They do not invent adjusted prices or corporate-action publication times. The
existing replay provider and `verified_daily_terms` remain in use until event
facts and their consumers can migrate without loss. Old bundle pins retain
their original identity and are read through the existing decoder.

The existing provider IDs `cnequity_daily`, `cnequity_calendar`,
`derived_daily_bars`, and `cnequity_index_constituents` discover read-only
adapters for their original pinned revisions. Their canonical demands are
`spot-bar`, `trading-calendar`, `spot-bar`, and `index-constituents`,
respectively. DAL checks each original receipt against an independently supplied
expected record before translating coverage. Decoders retain the original event
contents, and the daily provider retains its universe and verified-terms methods.
The adapters cannot publish or rewrite pins; the separate row factories above
produce new canonical revisions from independently verified source evidence.

The full `cnequity` provider keeps the source datasets `daily_bars`,
`trading_calendar`, `index_bars`, and `index_constituents` available for direct
raw exports and internal acquisition, with their original source receipt
identities. They are not listed as DAL publication capabilities during provider
discovery: their source layouts are not admitted canonical row schemas. DAL's
publication entry refuses their retired names before contacting the source.
Use the corresponding row providers for canonical publication where available;
existing pins remain readable through the legacy adapters.

For a historical `cnequity_daily` pin, `validate_daily_universe`, `daily_terms`,
and `verified_daily_terms` accept `spot-bar` keys in `dal.revisions` and
`dal.expected_records`. The historical `daily_bars` keys remain accepted. If
both names are supplied in the same mapping they must agree; conflicting values
are rejected. The expected record remains independent, and admission verifies
the original `daily_bars` receipt and its event evidence without rewriting it.

### Observed calendar and ETF catalog

The `cnequity-observed` discovery entry point supplies read-only calendar and
ETF catalog roles from a local CNE directory. Bind an absolute `directory` and
an exact installed `cne_version` (the `joseph-dal-cnequity` plugin version,
not the third-party CNE version). Install the optional `duckdb` dependency to read
the local catalog. Inspection returns an observed revision;
readback checks that the revision remains unchanged. These observations do not
establish historical completeness. `joseph_dal_cnequity.pull.etf_days` returns
observed trading days within listing intervals, using the Shanghai observation
date when a listing date is absent and treating the interval end as exclusive.

## Historical daily visibility

Both the pinned daily row factory and the current local daily export retain
15:00 Asia/Shanghai as the close in `bar_timestamp`. The stream `timestamp`
and effective `known_at` indicate when the bar can be consumed. DAL checks
close availability and admits these rows through ordinary Lake and cutoff reads.

- Preserve timezone-aware source `known_at` as `source_known_at`. In its absence,
  an explicitly trusted, verified publication determines visibility.
- Otherwise use 18:00 Asia/Shanghai on the trading date and retain
  `availability_basis="assumed"` and `availability_convention="assumed-shanghai-18"`.
  This research convention cannot establish actual publication or receipt.
- A later publication always delays visibility. A raw `publication_timestamp`
  without verified evidence can delay the bar but cannot advance the fallback.
- Source observation and acquisition are retained separately as `observed_at`,
  `source_observed_at` and `source_fetched_at` when supplied. Lake attaches its
  own revision-level `fetched_at`. A later backfill does not determine publication.

The file factory still accepts `historical_research=true`. Trusting a verified
publication requires that setting, `trust_source_publication=true`, an aware
`historical_publication_at` and a `historical_publication_evidence` file in
the independently pinned receipt. The caller must establish the evidence's
meaning. File integrity alone cannot establish publication. Source identities
separate trust settings and isolate old caches. Existing pins are unchanged.

Raw clock aliases `source_known_at`, `source_publication_at` or `published_at`,
`source_observed_at` and `source_fetched_at` are accepted for the corresponding
source fields. If two representations disagree, the row is rejected. Already
projected availability conventions and source-status metadata cannot be
reinterpreted as raw evidence.

An archive without the historical extension can supply raw clocks or leave them
unknown. If the extension is present, each row needs both
`historical_publication_status` (unknown or verified) and
`historical_observation_status` (unknown or recorded). Recorded observations
require `historical_observed_at`. Lost, contradictory, unsupported field clocks,
naive timestamps and incomplete evidence are refused. The historical helper
and DAL validate the same tagged evidence at the event time. A cutoff before
visibility cannot consume the row, including a 15:00 decision on an assumed bar.
