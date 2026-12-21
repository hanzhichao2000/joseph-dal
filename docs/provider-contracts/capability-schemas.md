# Capability schemas

DAL declares one row schema per capability id (`joseph_dal.schemas`). A provider
references the capability and supplies a subset of its fields; DAL supplies the
schema version. Row keys (`symbol`, `day`, `timestamp`, `known_at`) are never schema
fields. Every schema is version `"1"`. Fields listed as point-in-time carry a
`known_at` rule.

| Capability | Fields |
| --- | --- |
| `contract-day` | `product`, `open`, `high`, `low`, `close`, `volume`, `open_interest`, `settle`, `amount`, amount basis fields, `listing_date`, `maturity_date`, `multiplier`, `margin_rate`, `missing` |
| `contract-catalog` | `product`, `listing_date`, `maturity_date` |
| `trading_calendar` | `is_trading` |
| `execution-costs` | `rate`, `fixed_per_lot`, `multiplier`, `close_rate`, `close_today_rate`, `close_fixed_per_lot`, `close_today_fixed_per_lot` |
| `contract-observation` | `open_interest`, `volume`, `close` |
| `contract-bars-5m`, `index-bars-5m` | `bar_timestamp`, `instrument`, `open`, `high`, `low`, `close`, `volume` |

## `contract-day.amount`

`amount` is the day's turnover in currency units and is point-in-time. Each row
records its basis in `amount_basis`:

- `vendor_reported`: the vendor reported turnover. This is the preferred basis.
- `estimated`: a labelled fallback, only when the vendor reports no turnover.

An estimate is computed as `volume × multiplier × (high + low + close) / 3`. Its row
sets `amount_derived_from` to `["volume", "multiplier", "high", "low", "close"]`,
names `amount_estimator` (`typical_price_notional`) and `amount_estimator_version`,
and sets `amount_exact` to `false`. `volume` is in lots, so multiplier is required;
an estimate without it is not a money figure and must not be produced.

A row is never allowed to present an estimate as vendor-reported. A consumer that
requires vendor-reported turnover can refuse estimated rows by `amount_basis`.

When neither basis is available, `amount` is absent and `missing` names it
(`"missing"` or `"unsupported"`). A consumer that requires `amount` must treat the
product as excluded for that session, with a reason, and must not invent a value.
The same `missing` diagnostic names any other field a provider cannot supply, for
example `margin_rate`.
