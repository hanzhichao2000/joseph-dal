# Capability schemas

DAL owns these schemas. Providers declare the fields they supply; discovery of installed
providers describes the current environment and does not promise universal coverage. Minute
capabilities (`future-bar-minute` and `spot-bar-minute`) require an explicit positive integer
interval in minutes, supported by the provider. `spot-bar-minute` keeps the full
exchange-qualified symbol as its instrument identity and adds no asset-type dimension.

<!-- registry-directory:start -->
| Capability | Version | Fields and point-in-time rules |
| --- | --- | --- |
| `contract-observation` | `1` | `open_interest` (known_at), `volume` (known_at), `close` (known_at) |
| `corporate-action` | `1` | `event_id` (with row), `event_type` (known_at), `publication_date` (known_at), `record_date` (known_at), `ex_date` (known_at), `payment_date` (known_at), `cash_dividend` (known_at), `currency` (known_at), `conversion_ratio` (known_at) |
| `customized-data` | `local-daily-v2` | `payload` (with row) |
| `execution-costs` | `1` | `rate` (known_at), `fixed_per_lot` (known_at), `multiplier` (known_at), `close_rate` (known_at), `close_today_rate` (known_at), `close_fixed_per_lot` (known_at), `close_today_fixed_per_lot` (known_at) |
| `future-bar` | `1` | `product` (with row), `open` (known_at), `high` (known_at), `low` (known_at), `close` (known_at), `volume` (known_at), `open_interest` (known_at), `settle` (known_at), `amount` (known_at), `amount_basis` (with row), `amount_derived_from` (with row), `amount_estimator` (with row), `amount_estimator_version` (with row), `amount_exact` (with row), `listing_date` (known_at), `maturity_date` (known_at), `multiplier` (known_at), `margin_rate` (known_at) |
| `future-bar-minute` | `1` | `bar_timestamp` (with row), `instrument` (with row), `open` (known_at), `high` (known_at), `low` (known_at), `close` (known_at), `volume` (known_at) |
| `future-contract-authority` | `1` | `observed_at` (known_at), `fields` (known_at) |
| `future-contract-catalog` | `1` | `product` (known_at), `listing_date` (known_at), `maturity_date` (known_at) |
| `future-member-positions` | `1` | `observed_at` (known_at), `report_at` (known_at), `available_at` (known_at), `availability_evidence_sha256` (known_at), `evidence_sha256` (known_at), `long` (known_at), `short` (known_at) |
| `futures_open` | `1` | `day` (with row), `subject` (with row), `symbol` (with row), `timestamp` (known_at), `known_at` (known_at), `session_open` (known_at), `tradable` (known_at), `capacity` (known_at), `price` (known_at) |
| `index-constituents` | `1` | `provider_code` (with row), `membership` (known_at), `weights` (known_at) |
| `spot-bar` | `1` | `open` (with row), `high` (with row), `low` (with row), `close` (known_at), `adj_close` (known_at), `volume` (with row), `amount` (known_at), `dividend` (with row), `split` (with row), `payment` (with row), `tradable` (with row), `asset_type` (with row) |
| `spot-bar-minute` | `1` | `bar_timestamp` (with row), `instrument` (with row), `open` (known_at), `high` (known_at), `low` (known_at), `close` (known_at), `volume` (known_at) |
| `trading-calendar` | `1` | `is_trading` (known_at) |
<!-- registry-directory:end -->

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

Daily index observations use `spot-bar`; historical index pins remain read-only and keep
their original receipt identity. Such pins declare `asset_type` as `INDEX` and `tradable`
as false; contradictory identities or unavailable field clocks are refused.
Providers can additionally declare `open`, `high`, `low`, and `volume` as point-in-time
fields for `spot-bar`. Their explicit field availability or row `known_at` must be no later
than the event time; ordinary spot v1 field rules remain unchanged. Index values and clocks
are never inferred from a symbol or filled in when absent. Index rows must not carry
schema fields that the provider did not declare; non-schema metadata remains available.

For the bar capabilities the row key `timestamp` is the availability time of the bar
and `bar_timestamp` is the bar's own (bar-end) label; they are different values.
A new minute row must supply a timezone-aware availability `timestamp` or `known_at`.
When both are present, `timestamp` cannot precede `known_at`; availability also cannot
precede a supplied `bar_timestamp`. This admission rule does not rewrite historical pins.

## `future-bar.amount`

`amount` is the day's turnover in currency units and is point-in-time. Each row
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

A consumer that requires `amount` must treat the
product as excluded for that session, with a reason, and must not invent a value.
The same diagnostic names any other field a provider cannot supply, for
example `margin_rate`.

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
  currency, cash or conversion terms from a price series.
- `event_type`, all dates and economic fields are point-in-time facts available at the row's
  explicit `known_at`. Both `known_at` and `timestamp` must be timezone-aware and identify
  the same actual availability instant, and the local date of `known_at` cannot precede the
  publication date. A date or a guessed midnight is not evidence.

`open_stream(..., "corporate-action", cutoff=...)` requires a timezone-aware cutoff and
hides events whose availability is later. In-memory admission currently fails closed because
its reader has no cutoff interface. `spot-bar` remains an independent capability; adjusted
close and its availability must be supplied by the provider when known, and consumers must
not apply the same adjustment twice.
