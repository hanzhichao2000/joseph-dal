# Capability schemas

DAL declares one row schema per capability id (`joseph_dal.schemas`). A provider
references the capability and supplies a subset of its fields; DAL supplies the
schema version. Row keys (`symbol`, `day`, `timestamp`, `known_at`, `missing`) are never schema
fields. Every schema listed here is version `"1"`. Fields marked (PIT) below are
point-in-time and carry a `known_at` rule; unmarked fields are identity, label or
diagnostic fields with none.

| Capability | Fields (PIT marked) |
| --- | --- |
| `contract-day` | `product`, `open` (PIT), `high` (PIT), `low` (PIT), `close` (PIT), `volume` (PIT), `open_interest` (PIT), `settle` (PIT), `amount` (PIT), `amount_basis`, `amount_derived_from`, `amount_estimator`, `amount_estimator_version`, `amount_exact`, `listing_date` (PIT), `maturity_date` (PIT), `multiplier` (PIT), `margin_rate` (PIT) |
| `contract-catalog` | `product` (PIT), `listing_date` (PIT), `maturity_date` (PIT) |
| `trading_calendar` | `is_trading` (PIT) |
| `execution-costs` | `rate`, `fixed_per_lot`, `multiplier`, `close_rate`, `close_today_rate`, `close_fixed_per_lot`, `close_today_fixed_per_lot` (all PIT) |
| `contract-observation` | `open_interest`, `volume`, `close` (all PIT) |
| `contract-bars-5m`, `index-bars-5m` | `bar_timestamp`, `instrument`, `open` (PIT), `high` (PIT), `low` (PIT), `close` (PIT), `volume` (PIT) |

These capabilities represent distinct facts, including distinct instrument and time scopes;
overlapping field names alone do not make one a view of another. Derived view-only
needs use projections. Each field is available with the provider row at publication;
PIT fields use the observation publication time as `known_at`.

For the bar capabilities the row key `timestamp` is the availability time of the bar
and `bar_timestamp` is the bar's own (bar-end) label; they are different values.

## `contract-day.amount`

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
