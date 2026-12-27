# Selecting futures from admitted daily bars

Use `FuturesUniverseFilter()` or `activate_filters(["futures"])`
to select from version 2 catalog and daily bar revisions. The filter no longer
requires a schema flag and does not consume legacy `contract-observation` revisions;
legacy observation replay stays in the original lock environment.
Use the same configuration for demand and resolution. The previous session comes
from the trading calendar, including across holidays.

## Grouped admission

With `AdmissionRequest(...)`, submit product and physical
`future-bar` cells together. Configure the session catalog source and supply
`AdmissionContext(session_days=..., cutoff=...)`. The host verifies the catalog,
expands the product and submits the physical union to normal preflight. It checks
the resulting facts and their field clocks before exposing either view.

Use `window.events({product_cell})` for the full roster or
`window.events({physical_cell})` for one requested contract. Reading both
together emits each physical fact once. To reuse the admitted inputs for a
selector, pass `window.candidates[0].daily_views.groups[product_cell]` from
the selected provider as `daily_bars` and the same admitted session catalog as
`catalog`. For replay retain the original physical candidate manifest
(`window.candidates[0].result.manifest`) and the catalog manifest or pin.
The logical product scope alone cannot serve as a physical replay manifest.

On an incomplete acquisition, `GapError.gaps` names affected original cells
and `payload["physical_gaps"]` lists missing constituents. A subsequent
allowed acquisition can reuse cached contracts. For a local file provider,
`allow_partial=True` inspects existing coverage without dispatch. Its
`daily_gaps` provenance lists missing contracts by view.

## Direct use with an admission callback

```python
from joseph_dal.coverage import CoverageCell
from joseph_dal.daily_selection import DailyBars
from joseph_dal.futures_universe import FuturesUniverseFilter
from joseph_dal.universe_filter import union_demands

plugin = FuturesUniverseFilter()
cell = CoverageCell("future-contract-catalog", previous_day, product)
bars = DailyBars(catalog, cell, cutoff, source)
selection = plugin.observation_demand(
    day, previous_day, catalog, cutoff, selector, config=config
)
coverage = bars.prepare(union_demands(selection, other_daily_demand), admit)
inputs = {"catalog": catalog, "cutoff": cutoff, "daily_bars": bars}
decision = plugin.resolve(day, previous_day, inputs, selector, instance, config)
```

Supply the admitted catalog as a `PreflightResult`. The `admit` callback receives
a frozen set of physical daily cells and returns a `PreflightResult` under the
caller's source, revision pins and read policy. It may return partial coverage.
A product batch must carry the product as `subject` and each contract as `symbol`.
Provide typed dates and aware field clocks. A product key by itself proves no coverage.

Share one `DailyBars` instance within a process for the same catalog cell, source
and revision policy. Create a new instance when pins change. Concurrent calls
serialize admission and reuse the verified rows. Persistent storage and replay
remain with the preflight provider. Each original demand key in `coverage.rows`
maps to physical facts with the original row and catalog and source identities.
Check `coverage.gaps` before using a view. It lists the missing physical cells
for each incomplete request. Calling `prepare` again targets only absent facts.

The filter checks the selected fields at the selection cutoff even if another
consumer passed a later cutoff to `prepare`. Open interest drives `%1`, close
times volume drives `$1`, and `*1` uses both. Minimum volume or open interest
also requires that field. Without either threshold, `@1` needs only the catalog.
Contracts newly listed on the decision day need a separate same-day catalog
for fetching that day's prices and cannot enter the previous-session ranking.

## Daily needs after selection

Use the same admitted inputs as `FuturesUniverseFilter.resolve`. For each active
strategy and session, declare the main selector and optionally a far leg.

```python
from joseph_dal.futures_universe import DailyLegRequest, FarRule, FuturesUniverseFilter

plan = FuturesUniverseFilter().daily_leg_demand([
    DailyLegRequest(day, previous_day, inputs, "CFFEX.IF%1", "trend"),
    DailyLegRequest(day, previous_day, inputs, "CFFEX.IF%1", "spread",
                    far_rule=FarRule(target_days=90, tolerance_days=30, min_gap_days=10)),
])
```

The caller supplies the actual preceding session and visible state for each day.
The planner reuses the admitted selection evidence and applies expiry bounds
to the eligible roster relative to the winning main. It never acquires data.
Inspect `plan.legs` in request order for the original resolution, far symbol
and reason. A missing far leg retains the valid main and cannot serve a spread.
`plan.cells` deduplicates the current-session physical future-bar requests across
consumers. Two strategies sharing one main and one far request two cells in
total regardless of roster size. This does not shrink the prior-session evidence
needed to establish the main, nor replace explicit carried/exit demands.
