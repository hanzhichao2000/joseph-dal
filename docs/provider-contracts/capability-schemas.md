# Capability schemas

DAL owns these schemas. Providers declare the fields they supply; discovery of installed
providers describes the current environment and does not promise universal coverage. Minute
capabilities (`future-bar-minute` and `spot-bar-minute`) require an explicit positive integer
interval in minutes, supported by the provider. The registry rule of `future-bar-minute` declares
interval 1 next to the framework interval 5; any other interval is rejected, and a demand interval
must equal the interval of the admitted revision. `spot-bar-minute` keeps the full
exchange-qualified symbol as its instrument identity and adds no asset-type dimension.

<!-- registry-directory:start -->
| Capability | Version | Fields and point-in-time rules |
| --- | --- | --- |
| `corporate-action` | `1` | `event_id` (with row), `event_type` (known_at), `publication_date` (known_at), `record_date` (known_at), `ex_date` (known_at), `payment_date` (known_at), `cash_dividend` (known_at), `currency` (known_at), `conversion_ratio` (known_at) |
| `crypto-perpetual-funding-rate` | `1` | `record` (independent source, row and field clocks) |
| `crypto-perpetual-index-bar-minute` | `1` | `record` (independent source, row and field clocks) |
| `crypto-perpetual-mark-bar-minute` | `1` | `record` (independent source, row and field clocks) |
| `crypto-perpetual-trade-bar-minute` | `1` | `record` (independent source, row and field clocks) |
| `crypto-spot-bar-minute` | `1` | `record` (independent source, row and field clocks) |
| `crypto-spot-raw-trade` | `1` | `record` (independent source, row and field clocks) |
| `customized-data` | `local-daily-v2` | `payload` (with row) |
| `execution-costs` | `1` | `rate` (known_at), `fixed_per_lot` (known_at), `multiplier` (known_at), `close_rate` (known_at), `close_today_rate` (known_at), `close_fixed_per_lot` (known_at), `close_today_fixed_per_lot` (known_at) |
| `execution-terms` | `1` | `effective_from` (known_at), `effective_to` (known_at), `rate` (known_at), `fixed_per_lot` (known_at), `close_rate` (known_at), `close_today_rate` (known_at), `close_fixed_per_lot` (known_at), `close_today_fixed_per_lot` (known_at), `margin_rate_long` (known_at), `margin_rate_short` (known_at), `hedge_margin_rate_long` (known_at), `hedge_margin_rate_short` (known_at), `intraday_open_rate` (known_at), `intraday_open_fixed_per_lot` (known_at) |
| `future-bar` | `2` | `product` (with row), `open` (known_at), `high` (known_at), `low` (known_at), `close` (known_at), `volume` (known_at), `open_interest` (known_at), `settle` (known_at), `amount` (known_at), `amount_basis` (with row), `amount_derived_from` (with row), `amount_estimator` (with row), `amount_estimator_version` (with row), `amount_exact` (with row) |
| `future-bar-minute` | `1` | `bar_timestamp` (with row), `instrument` (with row), `open` (known_at), `high` (known_at), `low` (known_at), `close` (known_at), `volume` (known_at) |
| `future-contract-authority` | `1` | `observed_at` (known_at), `fields` (known_at) |
| `future-contract-catalog` | `2` | `product` (known_at), `listing_date` (known_at), `maturity_date` (known_at), `multiplier` (known_at), `tick_size` (known_at) |
| `future-member-positions` | `1` | `observed_at` (known_at), `report_at` (known_at), `available_at` (known_at), `availability_evidence_sha256` (known_at), `evidence_sha256` (known_at), `long` (known_at), `short` (known_at) |
| `futures_open` | `1` | `day` (with row), `subject` (with row), `symbol` (with row), `timestamp` (known_at), `known_at` (known_at), `session_open` (known_at), `tradable` (known_at), `capacity` (known_at), `price` (known_at) |
| `index-constituents` | `1` | `provider_code` (with row), `membership` (known_at), `weights` (known_at) |
| `security-status` | `1` | `listing_date` (known_at), `listed` (known_at), `tradable` (known_at) |
| `spot-bar` | `1` | `open` (with row), `high` (with row), `low` (with row), `close` (known_at), `adj_close` (known_at), `volume` (with row), `amount` (known_at), `dividend` (with row), `split` (with row), `payment` (with row), `tradable` (with row), `asset_type` (with row) |
| `spot-bar-minute` | `1` | `bar_timestamp` (with row), `instrument` (with row), `open` (known_at), `high` (known_at), `low` (known_at), `close` (known_at), `volume` (known_at) |
| `trading-calendar` | `1` | `is_trading` (known_at) |
<!-- registry-directory:end -->

`security-status` covers each requested `(day, symbol)` with exactly one row. Its
`listing_date` is a date and `listed` and `tradable` are booleans. Before listing,
both flags must be false; an unlisted security cannot be tradable. Each field has
its own timezone-aware `field_known_at` clock; row-level `known_at` cannot replace
those field clocks. Missing status is not an unlisted status.

`RETIRED_CAPABILITY_IDS` names retired vocabulary without a canonical replacement
(`futures_bars`, `research-decision-clock`, `research-futures-day`). New configuration,
demand or provider-declaration validation rejects them as unsupported.

## Historical identifiers and migration

These mappings are scoped to the listed scenarios, not generic aliases. Historical
read adaptation applies only to verified pinned revisions and preserves the original
receipt identity. New declarations use the canonical capability and any required
interval explicitly.

| Historical identifier → canonical capability | Scope and consumer evidence | Verification entry |
| --- | --- | --- |
| `trading_calendar` → `trading-calendar` | Historical CNE calendar read adaptation; CNE `rows.trading_calendar` consumes admitted revisions. | `tests/test_cnequity_preflight_integration.py`; `providers/cnequity/tests/test_daily_rows.py` |
| `contract-day` → `future-bar` | Contract daily-bar migration only; current consumer evidence unverified. | Registry: `src/joseph_dal/schemas.py`; consumer verification entry unverified. |
| `index-bars-5m` → `spot-bar-minute`, interval 5 | Index five-minute migration; current consumer evidence unverified. | Registry interval: `src/joseph_dal/schemas.py`; consumer verification entry unverified. |
| `contract-bars-5m` → `future-bar-minute`, interval 5 | Contract five-minute migration; current consumer evidence unverified. | Registry interval: `src/joseph_dal/schemas.py`; consumer verification entry unverified. |

Retirement of `futures_bars` above applies to new declarations, not to the
availability of historical reads. iFinD
`publish_series` is an operation outside the capability vocabulary.

These capabilities represent distinct facts, including distinct instrument and time scopes;
overlapping field names alone do not make one a view of another. Derived view-only
needs use projections. The table describes the capability, not the evidence supplied by every provider.
For `spot-bar`, every supplied field declared in `pit_fields` needs a timezone-aware
`known_at` or field availability no later than its event. A close-only declaration
has the same check as a declaration including optional fields.

| Source | Available timing evidence |
| --- | --- |
| CNE static daily bars and calendar | 07:00 UTC and 00:00 UTC are replay times. The bundle does not establish historical receipt times. |
| Tiingo historical daily cache | Retrospective prices, including adjusted close, do not establish when each value was first available. |

These rows carry `availability_basis="assumed"`. Read them for replay without an explicit
cutoff. A cutoff read rejects assumed timing because it cannot prove historical visibility.
A verified receipt authenticates the snapshot, not its publication time.

For newly normalized Chinese historical `spot-bar` rows only, the explicit
`china-daily-18-v1` convention separates a 15:00 Shanghai close from its
visibility event. A supplied source known time or trusted publication takes
precedence over the 18:00 fallback. Later publication delays the event. DAL
checks the source evidence and requires matching event, effective `known_at`
and research availability. Ordinary Lake and cutoff reads retain the assumed
marker when 18:00 was inferred. Observation and backfill clocks remain separate.
Bare assumed labels and other capabilities receive no such exception.

Daily index observations use `spot-bar`; historical index pins remain read-only and keep
their original receipt identity. Such pins declare `asset_type` as `INDEX` and `tradable`
as false; contradictory identities or unavailable field clocks are refused.
Providers can additionally declare `open`, `high`, `low`, and `volume` as point-in-time
fields for `spot-bar`. Their explicit field availability or row `known_at` must be no later
than the event time; ordinary spot v1 field rules remain unchanged. Index values and clocks
are never inferred from a symbol or filled in when absent. Index rows must not carry
schema fields that the provider did not declare; non-schema metadata remains available.

For current futures bars, contract catalogs, execution terms, futures minute bars,
and index minute rows, every supplied schema point-in-time field requires a
timezone-aware `field_known_at`, `availability`, or row `known_at` clock. The provider's `pit_fields`
declaration cannot disable this rule. A cutoff supplied to admission or reading
is checked against those field clocks; row-level `known_at` remains available to
schemas that allow it as a fallback.

For the bar capabilities the row key `timestamp` is the availability time of the bar
and `bar_timestamp` is the bar's own (bar-end) label; they are different values.
A new minute row must supply a timezone-aware availability `timestamp` or `known_at`.
When both are present, `timestamp` cannot precede `known_at`; availability also cannot
precede a supplied `bar_timestamp`. This admission rule does not rewrite historical pins.
A decoded row's `timestamp`, when present, is the UTC ISO-8601 string of the stream stamp; field clocks keep their offsets.

## `future-bar.amount`

`amount` is the day's turnover in currency units (`CNY` for CFFEX) and is
point-in-time. Providers normalize turnover to the contract currency unit before
delivery. Units live in provenance (`unit`/`units`, plus `source_units`,
`transform` and `conversion_version` when native units were converted);
`amount_basis` records only the value's basis and never expresses units. Vendor
turnover reported in `万元` must therefore be converted by the provider
(`amount * 10000`, with `source_units="万元"` and `units="CNY"`) before delivery;
consumers read `amount` directly and must not multiply by 10,000 again. Each row
records its basis in `amount_basis`:

- `vendor_reported`: the vendor reported turnover. This is the preferred basis.
- `estimated`: a labelled fallback, only when the vendor reports no turnover.

An estimate is computed as `volume × multiplier × (high + low + close) / 3`. Its row
sets `amount_derived_from` to `["volume", "multiplier", "high", "low", "close"]`,
names `amount_estimator` (`typical_price_notional`) and `amount_estimator_version`,
and sets `amount_exact` to `false`. For `vendor_reported` rows `amount_exact`, the
estimate fields and `amount_derived_from` are `None`. `volume` is in lots, so multiplier is required;
an estimate without it is not a money figure and must not be produced.

A row is never allowed to present an estimate as vendor-reported. A consumer that
requires vendor-reported turnover can refuse estimated rows by `amount_basis`.

When neither basis is available, `amount` and `amount_basis` are `None` and `missing` lists `amount`.

`missing` is a `list[str]` naming each field the provider cannot supply (for example
`["amount"]`), and may be omitted when nothing is missing; readers use `row.get("missing") or []`. It is the same row value DAL persists
as named diagnostics, so there is no second diagnostic channel; it carries names only.

Schemas may also declare `optional_fields`. Required fields are the schema fields minus
`optional_fields` and `conditional_fields`; `optional_pit_fields` governs clock stamping only and
does not relax field requirements. Optional fields named in `missing` are not field gaps, and
conditional amount-estimator fields left unset for `amount_basis="vendor_reported"` are not field gaps.
Field presence is coverage policy only: it never enters `source`, `schema_version`, or `CoverageCell`.

File preflight applies those required fields to supplied reader fields on covered cells. A row
whose required field (including `amount`) is absent or named in `missing` is a field gap on
automatic non-partial preflight: it triggers at most one bounded re-query, then a structured
`GapError` if still missing. This changes the earlier cached-preflight behavior that admitted
`amount` absence as a consumer-exclusion diagnostic; uncached memory admission still returns
`missing` rows for consumers to exclude, and read-only `preflight()` of an explicit non-strict pin
still returns original pinned rows with non-complete manifest status and `field_gaps` listed.

A consumer that requires `amount` must treat the
product as excluded for that session, with a reason, and must not invent a value.
The same diagnostic names any other field a provider cannot supply, for
example `margin_rate`.

`future-bar` also carries four optional direction- and account-class-specific margin rates:
`margin_rate_long`, `margin_rate_short`, `hedge_margin_rate_long` and `hedge_margin_rate_short`.
Each is the exchange or vendor published margin rate for that trading day as a ratio of contract
notional (0.12 means 12%), for a speculative (no prefix) or hedging (`hedge_` prefix) account
and a long or short position. They are optional and point-in-time like `margin_rate`, which is
unchanged; adding optional fields does not change the schema version. A consumer that needs
direction-specific margin must use these fields, treat a missing one as a field gap and must not
fall back to `margin_rate`.

## `corporate-action` row contract

This is an independently reviewed fact, not a projection of spot bars: one symbol and
publication date may have several independently identified events. A provider references
this schema with the ordinary `RowProviderSpec.fetch`; it does not add a provider method.
The cell is `(corporate-action, publication_date, exchange-qualified symbol)`.

- `event_id` is a stable nonempty source event identity; `event_type` is a nonempty source
  event classification. IDs must be unique within a cell.
- `publication_date` is the source announcement date and equals the cell day. `record_date`,
  `ex_date` and `payment_date` are the applicable source dates. Vendor-specific ordering
  validation remains with the provider.
- `cash_dividend` is cash per pre-action share in `currency`; `conversion_ratio` is shares
  received per pre-action share. Supply the fields applicable to the event, and name missing
  values in diagnostics when a declared field is unavailable. Consumers must not infer
  currency, cash or conversion terms from a price series. For required-field preflight,
  a `dividend` row without a conversion term does not require `conversion_ratio`, and a
  `conversion` row without a cash amount, currency or payment date does not require
  `cash_dividend` or `currency`. A supplied currency or payment date can indicate a cash
  component even when its amount is missing, so the ordinary checks still apply then.
  Other classifications and rows carrying both terms retain the ordinary required-field
  checks. Dividends require currency when the provider declares it. These rules leave
  the provider projection and the optional status of the three event dates unchanged.
- `event_type`, all dates and economic fields are point-in-time facts available at the row's
  explicit `known_at`. Both `known_at` and `timestamp` must be timezone-aware and identify
  the same actual availability instant, and the local date of `known_at` cannot precede the
  publication date. A date or a guessed midnight is not evidence.

`open_stream(..., "corporate-action", cutoff=...)` requires a timezone-aware cutoff and
hides events whose availability is later. In-memory admission currently fails closed because
its reader has no cutoff interface. `spot-bar` remains an independent capability; adjusted
close and its availability must be supplied by the provider when known, and consumers must
not apply the same adjustment twice.

## Futures schemas, retirement and legacy replay

`default_registry()` registers the schemas in the table above directly; there is
no `futures_v2` boolean switch on `default_registry`, `default_capability_registry`,
`installed_support`, `validate_admission_config`, `AdmissionRequest` or
`FuturesUniverseFilter`. Callers passing the removed `futures_v2` keyword now
get `TypeError`, and installing from `main` after this change drops v1 futures
readability (pin the original lock for legacy replay). Candidate locks use this
unified vocabulary; existing deployments keep their original dependency lock
and default configuration.

`contract-observation` is retired from the current registry and capability
vocabulary; V2 admission refuses it before fetching and points to `future-bar`
projection and catalog-derived selection. Legacy futures `execution-costs` rows
or v1 bar/catalog rows relabelled with a new `schema_version` are refused by
schema version and field checks. Keep the original lock environment, original
registry, reader, source and fixed manifest together for legacy replay; V2
consumption rejects old `schema_version` pins and does not decode them as v2. A
v1 bar or catalog revision cannot fill a v2 cache gap. Coverage keys remain
capability, day, symbol and interval. Futures daily terms use `execution-terms`
and `trading_inputs`; legacy futures `execution-costs` is not the V2 terms path.

Securities daily `execution-costs` remains available for `instrument_kind` in
`tradable_spot`, `etf` or `index` (declared via
`AdmissionContext(instrument_kind=...)`) with zero futures catalog binding. A
missing, ambiguous or `futures` `instrument_kind` for `execution-costs` is
refused before fetching.

For replay of an externally pinned manifest, `AdmissionRequest(manifest=...)` and
`validate_admission_config(..., manifest=...)` accept a `ManifestRef(path, sha256)`
(`joseph_dal.ManifestRef`) or an equivalent mapping with `path` and a 64-hex
`sha256`. `manifest` cannot be combined with non-empty `revisions`,
`replay_manifests`, `lake_snapshots` or `expected_records`; invalid shapes or
such combinations raise `joseph_dal.ConfigError` (a `ValueError`) during config
validation, before admission. Omitting `manifest` keeps the existing pinning
rules. Manifest mode refuses `authority` receipts and the `live` read policy.

A manifest bundle is a JSON object with exactly two top-level keys: `version`
whose value is the integer `1` (booleans, strings and other integers are refused)
and `roles` which must be a mapping; a bare top-level role map or unknown version
is refused. Keys of `roles` are canonical capability role IDs (for example
`future-bar`, `future-contract-catalog`, `execution-terms`, `spot-bar`,
`trading-calendar`). Every role has exactly one configured source provider in
`AdmissionRequest.sources` and exactly one of two mutually exclusive reference
forms:

- Receipt role: only a non-empty `revisions` list. Every item has `root`
  (absolute path or a path relative to the manifest file directory),
  `revision_id`, `content_digest` and `scope` (canonical coverage cell objects
  with `day`, `symbol`, `capability_id`, and `interval` when applicable).
- Snapshot pin role: exactly `pin` (64-char lowercase hex snapshot digest),
  `root` (snapshot root, absolute or relative to the manifest file directory)
  and `scope` (non-empty canonical coverage cells). A role containing both
  `revisions` and snapshot pin keys, or missing any of the three keys, fails
  before data access.

A single bundle may mix receipt roles and snapshot pin roles under different
capability role keys; each role is verified and replayed through its own pinned
channel and each role keeps its own single source.

Provider configuration requirements per role kind are checked before trading:

- Receipt role: the single configured provider for that role capability declares
  the pinned `capability_id`, `source` and `schema_version`, supplies coverage for
  the pinned receipts and decodes those revisions normally. Legacy receipt pin
  and authority rules do not override manifest receipt references.
- Snapshot pin role: the single configured provider must be a file-only
  `RowProviderSpec` provider declaring `evidence_type="snapshot"` and
  `transports=("file",)` whose declared row fields match `snapshot_layout` for
  `pin` and `root`. If the provider `evidence_ref` or `provider_settings` entry
  carries `root`/`pin`, both must match the manifest snapshot role's `root` and
  `pin` exactly; provider settings locate the pinned snapshot only and cannot
  substitute a different pin. Each capability's snapshot proof, verification and
  `lake_snapshot` provenance apply only to that capability's role; a snapshot pin
  on one role never exempts or annotates receipt roles in the same request. Write one with
`joseph_dal.write_bundle_manifest(path, roles)` and convert a successful
preflight manifest with `joseph_dal.role_from_preflight_manifest(doc)`.

Admission first checks the external `sha256` against the manifest file bytes,
then independently admits every pinned revision receipt from its own `root`
(verifying every recorded file digest and partition evidence), matches
`revision_id`, `content_digest`, capability, source and schema version, and checks
each declared fixed `scope` against verified receipt coverage. It never trusts a
manifest to prove its own contents and never falls back to a cache revision,
provider setting or newer local publication: inner preflights always run in
`strict_local` mode with `cache_dir=None` and never dispatch or construct a live
client. Role keys must match their revision capabilities; missing demanded
roles, missing reference fields, out-of-scope requests or digest mismatches fail
before data access or trading.

For each request DAL verifies `requested` is within the role's fixed covered
scope, then takes `scope & requested` on an in-memory copy of each entry. The
bundle file and parent entries are never modified, so overlapping subrange
requests read the same rows, identities and explicit empty evidence from the
same pinned revisions. Fixed manifest roles skip product auto-binding and
catalog-binding demand expansion; inner preflights run with ambient
`ContextVar` `contract_binding` cleared and explicit row-trimming bindings
dropped, and admitted windows and `open_export`/`open_revision`/`read_export`
replay keep that isolation so an outer `IF`-only binding never trims stored
multi-product scope. Non-fixed requests keep their existing binding and pin
rules.

Snapshot pin roles verify the pin against the snapshot manifest digest and leaf
content through the existing snapshot proof path, so a provider's configured
`root`/`pin` can only locate the matching pinned snapshot and cannot replace the
manifest reference. Context `cutoff` is passed to snapshot admission checks
(catalog completeness, event and field clocks must be no later than cutoff), and
on manifest windows a caller-supplied read `cutoff` can only tighten the
admission `context.cutoff` ceiling, never relax it.

- `future-bar` v2 retains product, OHLC, volume, open interest, settlement, amount
  and the existing conditional amount evidence. It drops the eight optional v1 fields.
  Both catalog projection flags target physical `future-bar` cells. Use the previous
  session for selection. No separate `contract-observation` request is needed.
- `future-contract-catalog` v2 adds positive `multiplier` and `tick_size` to product,
  listing and maturity dates. Each physical symbol uses the values effective for that
  day. Preserve historical values when a multiplier changes.
- `execution-terms` v1 uses day-only demand and the day's catalog binding. Supply
  `session_days` and the products via `catalog_products` or catalog demand. Each
  physical symbol has inclusive dates `effective_from` and `effective_to`. Supply
  `rate` and `fixed_per_lot` for opening, plus the same fields prefixed by `close_`
  and `close_today_`. Fixed amounts are currency per lot. Rates are fractions from
  zero to one. Keep source units with the publication. Record actual zero fees explicitly.
  The six rate and fixed-fee fields are not optional (only the four margin fields
  are in `optional_fields`): a `None` value, a field named in `missing`, or a
  missing field clock fails row validation and file preflight admission, and
  `trading_inputs` rejects it as missing. Until a plugin normalizes unavailable
  non-margin fee or fixed-cost quotes into values with clocks, its rows carrying
  `None` on these fields are refused; consumers must never convert a null fee to
  zero silently, which would conflate an unavailable quote with a real zero fee
  or a close-today-free charge.
- Use `joseph_dal.futures_schema.trading_inputs` with admitted catalog and terms rows,
  physical `symbol`, `day`, timezone-aware `cutoff` and `account`. It requires
  `margin_rate_long` and `margin_rate_short` for `speculative` or their `hedge_`
  counterparts for `hedge`. These columns are optional for storage. Unknown values
  cannot supply either required direction. The lookup checks field clocks and
  refuses ambiguous eligible rows. Repeat it for each held contract, including old
  positions after a roll. Price-only consumers need no terms demand.
- For research membership with an unavailable listing date, pass the original
  `PhysicalMemberProof` returned by the same admission as `member_proof` and
  pass an empty catalog iterable. The proof's product, contract, session,
  provenance, decision cutoff and required field clocks are checked again; the
  returned listing date stays `None`. A proof does not establish historical
  publication or listing age. Terms still require all account-specific fields.

Use `AdmissionContext(instrument_kind="futures")` for futures. Securities using
daily `execution-costs` v1 declare `tradable_spot`, `etf` or `index` on that
capability to avoid a futures catalog request. This does not alter securities fees.

Fixed manifest requests may supply `PhysicalMemberDemand(day, product, symbol, cutoff)`
in `AdmissionRequest.physical_member_demands` together with `execution-terms`. DAL
verifies the existing catalog role's complete fixed storage before projecting only
requested members into `AdmissionResult.physical_member_proofs` and terms. A proof
is not a complete or empty product roster. Each member's cutoff applies to its
source field clocks and its catalog `multiplier` and `tick_size`. The proof's
`known_at` is the original timezone-aware catalog row clock; it must be present
and no later than the cutoff. No new pin or caller-supplied binding can substitute
for this evidence.

Failed file preflight manifests retain the outer host error type. For bounded
numeric futures validation diagnostics, `error_reason` records the capability,
physical symbol, day and invalid field. Export failure entries include the same
safe reason in their error text. Other provider exception details are redacted;
field gaps continue to describe coverage rather than these validation failures.

## Offline minute quality checks

The internal `joseph_dal._minute_quality.diagnose` helper returns advisory
`warnings` and evidence `gaps` for one physical futures group. It does no
I/O and has no effect on admission, manifests, prices, clocks or source choice.
There is no automatic batch hook. Use it after a run on an independent row view.

- Supply four distinct physical symbols, one trading day, one verified minute
  source, its immutable evidence reference and an explicit schedule of one-minute
  bar ends in increasing order. Use one local date and UTC offset. Exclude breaks.
  Only `bar_timestamp` determines the event minute. Each row must identify its
  physical symbol, day and interval. Supply positive closes and nonnegative
  per-minute volumes as ordinary numeric values.
- Set `min_minutes` explicitly to at least two. A warning covers a maximal run
  where all four volumes are zero and each close is exactly constant within
  that run. Its first observation counts even at a window boundary. Breaks,
  duplicate, missing and invalid cells reset the run and prior-volume evidence.
  The previous minute and each last positive-volume time can be unknown.
  Quiet trading can produce the same pattern. A warning establishes no cause.
- For separate daily checks supply one `future-bar` row per symbol and day, a
  pinned full-day calendar (`calendar_pin`, `day_grid`) and both `Evidence`
  values. The caller verifies the calendar, contract mapping, provenance and
  bases before supplying them. Pass only safe immutable references. Use
  `unadjusted_points` for comparable closes and `single_sided_lots` for
  comparable whole-lot volumes. Unknown or different bases give field gaps.
  Compare close only at the calendar's final end, and sum volumes only with
  complete full-day coverage. No conversions or historical availability claims.
- At run end, `summarize(reports, limit=n)` retains the first n distinct reports
  with findings. It counts their warnings and gaps once, counts identical
  repeats in `duplicates` and counts clean inputs separately. Nonpositive n
  retains no details. Beyond capacity, omitted report, warning and gap counts
  describe occurrences without deduplication. Each retained scope covers at
  most one local day of whole minutes. See `tests/test_minute_quality.py`.
