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
The roster reader isolates its catalog and bar decoding from any outer contract
projection. An outer subset or empty binding therefore cannot hide a catalog
member or change the winner. Catalog events after the decision cutoff reject
the read rather than being filtered out.

On an incomplete acquisition, `GapError.gaps` names affected original cells
and `payload["physical_gaps"]` lists missing constituents. A subsequent
allowed acquisition can reuse cached contracts. For a local file provider,
`allow_partial=True` inspects existing coverage without dispatch. Its
`daily_gaps` provenance lists missing contracts by view.
When an authorized partial admission covers a requested catalog cell, obtain its
target-only successful view with `window.select({catalog_cell})` before using it
for selection. The combined partial result, an empty manifest, a target gap or a
manifest that does not bind the target revision is not a selection input.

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
The callback must return admitted revisions; `DailyBars` additionally retains
each decoded event timestamp. A fact whose event is after the relevant cutoff
remains a gap for that view even if its field clocks appear timely. Selection
checks the event again when a later preparation has populated the cache.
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

## Selection-only original evidence

The selection-only original format is an experimental preparation interface.
It verifies pinned bytes and produces rule-limited facts, but cannot establish
source authorization from a caller-provided policy or pin. The Universe filter
therefore rejects `SelectionEvidence` until a verified admission context can bind
the authorized original, policy, catalog, calendar and intended use together.
Ordinary complete V2 admission and selection remain available. A late row must
not be converted into an early original by removing fields or changing clocks.

The consumer must independently obtain the source owner's authorization and a trusted
pin for the actual original bytes. A pin proves byte identity, not origin, units,
permissions or completeness by itself. `SelectionEvidencePolicy` explicitly names the
approved source, source version, exchange timezone, calendar source and units for all three supported
fields; its version `1` supports only selection and the `research-18` and `actual`
clock conventions. Installation does not authorize any source. `research-18` applies
only when the source owner has established that the original is an ordinary daily
observation under that convention. It does not establish historical actual arrival.
`actual` requires the independent `actual_known_at` clock.

The separately pinned revision has capability `future-bar`, schema
`selection-original-1`, and exactly one file named `original.json`. This is a distinct
original-evidence format, not a V2 daily revision. The original JSON must contain
`schema`, `source`, `source_version`, `product`, ISO `day`, `timezone`, `ordinary`,
`event_at`, `viewpoint`, `observed_at`, `actual_known_at`, `units`, `definitions` and
`rows`. All times are ISO timestamps with timezones. Definitions must be
`{"close":"session-close","volume":"session-volume","open_interest":"session-open-interest"}`.
Each row contains only `symbol` and `fields`; each selected field contains `value`,
`availability` and `known_at`. The two field clocks must describe the same instant.
The original must contain exactly the complete active catalog demanded by the rule;
missing, duplicated or different candidates fail. Field clocks and the source event
must satisfy the original cutoff. `observed_at` is retained in the original and is
not backdated to imply actual historical arrival.

The separately admitted calendar must cover every civil day from the supplied previous
session through the decision day, prove both endpoints are trading days and every
intervening day is closed, and be visible at the cutoff. The preparation object re-verifies the pinned bytes, calendar and catalog when read.
A decision-visible fact digest excludes unused fields and their clocks; the original
revision identity stays in the separate preparation audit context. Changing the
context, catalog, required fields or original file requires new preparation.
A known actual arrival after cutoff, a future viewpoint in actual mode, or a required
field clock after observation is currently rejected pending a defined clock policy. This initial path
does not create a lake revision, supply a generic bar, perform fallback, or establish
that a contract may be traded or settled. Keep the original pin and the independently
admitted catalog and calendar pins together for replay.
