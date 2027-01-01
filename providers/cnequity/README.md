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
The daily label is 15:00 Asia/Shanghai and the calendar label is midnight UTC.
These labels and the live lake daily date are assumptions. The row sources
mark `availability_basis` as `assumed`, omit `known_at` and declare no
point-in-time fields. Their source identities isolate prior cached rows.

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
