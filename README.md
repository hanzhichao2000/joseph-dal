# joseph-dal

Data layer for the joseph-* family: a plugin host plus provider plugins. Every run reads pinned
revisions (capability, version, source, revision id, digest; receipt plus immutable relative-path
file list with per-file digests). Replay consumers should read admitted pinned revisions rather than
live sources; trusted plugins and callbacks are not sandboxed or globally prevented from networking.

Quickstart is available in the public documentation repository.

Providers ship as separate plugins (e.g. `dal-cnequity`). See the
[crypto history contract](docs/provider-contracts/crypto-history.md) for lossless archive rows
and pinned offline reads.

The cnequity plugin also registers file-only `derived_daily_bars` and
`experimental_execution_costs` providers. Both require independently supplied expected revision
records. The daily cash-universe declaration is limited to `SSE.510050`; these files are derived
experimental inputs, not a general ETF catalogue. A replay must document its own availability,
corporate-action and cost assumptions: synthetic execution costs are not historical fee evidence.

The cnequity provider publishes futures exports as revision files without normalizing rows to
`Bar`. Source fields, including open interest and settlement fields when supplied, remain in
the exported files.

For cnequity datasets with a declared coverage start, that date is the source data start, not
an assurance that the calendar verifies all subsequent data. When an export begins before the
trading calendar's actual start, the revision lists a digest-protected `<capability>.coverage.json`
file containing `calendar_unverified: {start, end}` for the inclusive prefix. This is a declarative
quality downgrade, not an exemption or a completeness claim: consumers must not treat that prefix
as calendar-verified or covered. Remaining dates require a calendar row for every calendar day and
an exported row for every trading day; missing dates or a window beyond the calendar end are refused.
A window entirely before the calendar start is wholly unverified. The declaration records the
calendar's known start, not a measurement of data completeness in the prefix.

The `trading_calendar` export has no fixed start date. Its receipt records the requested window;
actual coverage comes from the dates in its verified revision files. Ordinary exports allow gaps;
`exact_calendar=True` requires every calendar day in the window, while `allow_partial=True`
permits gaps for acquisition. Empty exports fail. The batch calendar provider accepts only scalar
fields; preflight rejects nested fields.

The `industry_members` capability is a sparse industry-mapping snapshot: the lake currently has
only a single snapshot and no historical month-end coverage is promised. A window is optional and
does not imply completeness.

## Query daily contract data from a prepared cache

Start in an environment with trusted plugins installed. Run this command to find
eligible provider IDs, their sources and schemas, the cache root and the fields
the reader can project. Some revisions omit fields or carry nulls.
`installed_capabilities` lists matching batch registrations by provider. Only
the IDs in `providers` can be used for this daily query. For each installed
provider and capability, `capability_details` gives its schema and the applicable
query command (`daily`, `bars`, or null if unsupported). Use the exact Joseph
symbol as illustrated by `symbol_example`. A bar may identify the product by
`subject` or `product`. If both are present they must agree. Daily reads reject
multiple snapshots per symbol and day to avoid guessing which one to use.

```sh
joseph-dal daily --list
```

Choose a listed ID for `PROVIDER`. Replace the illustrative product, exact
provider symbol and trading dates. Run the check first or go straight to the read.

```sh
joseph-dal daily --provider "$PROVIDER" --product A --symbol X.A1 \
  --days 2024-01-02 2024-01-03 --preflight
joseph-dal daily --provider "$PROVIDER" --product A --symbol X.A1 \
  --days 2024-01-02 2024-01-03
```

Both commands verify cached revisions and decode exact contract rows. Preflight
omits prices from the JSON response. The default root is `joseph-dal` under an
absolute `XDG_CACHE_HOME`, otherwise `~/.cache/joseph-dal`. Use `--cache-dir` to
select a prepared root. An empty cache reports a gap and never triggers acquisition.

- `complete` means one row per requested date. Compare `receipts` (including
  revision IDs and file digests) on repeat reads. Automatic selection can change
  if the cache changes. `point_in_time: unverified` means the query does not
  establish when each value became available. Inspect field clocks separately.
- `gap` reports exact `covered_days`, `product_missing_days` and
  `contract_missing_days`. Check the symbol first for contract gaps. A provider
  may emit `EX.PRODUCT1` while the original source uses `PRODUCT1.EX`. The reader
  never guesses aliases or substitutes a close for a missing settlement.
- For `unsupported`, run `joseph-dal daily --list` and check `installed_capabilities`.
  An unknown capability has `reason: unregistered_capability` and `suggestions`
  with a close installed name when available. A registered capability outside
  this command has `reason: unsupported_capability`. Daily reads use `future-bar`.
  For `conflict`, verify overlapping revisions. Failures exit nonzero without
  partial rows.

Repeat `--require-field FIELD` to require non-null values on every target row. A
provider-less `daily --preflight` recommends only providers with all exact rows and
fields; repeat `--provider-priority ID` to order candidates before authentication
readiness. An explicit provider is never replaced. All JSON-compatible row keys are
preserved, and a field gap returns no partial rows.

For prepared five-minute contract bars, use explicit timezone-aware inclusive bounds:

```sh
joseph-dal bars --capability future-bar-minute --interval 5 --provider "$PROVIDER" \
  --product A --symbol X.A1 --start 2024-01-02T09:00:00+00:00 \
  --end 2024-01-02T11:00:00+00:00 --require-field close
```

For `spot-bar-minute`, supply the complete exchange-qualified `--symbol`; `--product`
is optional, and coverage and any supplied instrument must match that symbol exactly.
Futures minute queries still require `--product`.

Both bounds must use the same provider-compatible offset. They expand to their supplied local
calendar dates for cache coverage and may span at most 367 dates; the provider's coverage dates
must use that convention. Rows are filtered to the exact symbol and
interval, sorted by instant, and duplicate target timestamps are conflicts. No target
rows is a gap. For missing fields, `field_gaps` identifies individual bars by UTC instant
and `missing_days` lists each affected provider trading date once.
`rows_verification` reports verified target rows or their absence,
or `unknown` if an error prevents inspection;
`interval_completeness: unknown` does not promise a complete trading interval, and
`point_in_time: unverified` does not establish availability. This reader does not infer
trading calendars, stitch providers, or support arbitrary frequencies. Batch-declared
cross-asset demands remain with Batch preflight.

Listing and capability suggestions import installed provider modules. An explicit
example module limits discovery to that module. A supported read imports the selected entry
point's module. Only matching batch registrations for published-only file
providers without a required external pin are eligible. Neither command
constructs a provider. For an offline audit use a network-isolated environment
without credentials. To select a trusted batch module explicitly, the checkout
[example](examples/daily_query.py) accepts the same arguments plus `--module`
with the matching host version installed.

## Share daily inputs from one local function

Run [the offline sentiment example](examples/daily_inputs.py) with
`python examples/daily_inputs.py`. It shows a missing cache, one authorized
call for two consumers, a warm read, window expansion and a late observation.

- Import `from joseph_dal import local` and register a trusted `fn(symbols, days)` with `feed = local(fn)`. Return
  one mapping per available pair with `symbol`, `day`, JSON data fields and,
  when known, an offset-aware `known_at`. Discovery never calls the function.
  Unresolved field annotations stay unknown until rows arrive.
- Declare each consumer's fields and symbols with `DailyInput`. Nest
  `DailyWindow(price, 2)` inside a window of 20 for 20 daily returns.
  Supply ordered trading sessions including warmup and explicit decision
  cutoffs. For a changing universe pass dated constituent cells from the DAL
  reader via `memberships`. Check `plan.issues` and replan after missing
  snapshots arrive. An allocation rule with no data needs can declare `[]`.
- Call `prepare_daily(plan, [feed])` offline. Only `allow_acquire=True`
  authorizes filling missing keys. Inspect `report.entries` for gaps,
  unknown times, late observations or missing fields. Use
  `report.rows_for(consumer, day)` for a complete decision window.
  Raw replay and Batch coverage alone do not check decision eligibility.
- Registration is isolated by default. For reuse across sessions set both
  `source` and `version`, pass result-affecting JSON arguments as `params`
  and change the version when code or hidden inputs change. Keep credentials
  outside arguments, rows and identifiers. Use distinct source/version pairs
  for distinct feeds in a plan. Automatic reuse covers only dates already in closed
  weeks at acquisition time (UTC weeks start on Monday). Keep the manifest and cache files for exact offline
  replay with `dal.replay_local(manifest)`, including the current week. Pinned revisions in the
  earlier `local-daily-v1` layout remain readable (read-only); new revisions are written as v2.

## Price physical contracts selected by Universe

**Breaking change**. Independent window ranking and its legacy helpers have
been removed. Resolve once per effective session with
`FuturesUniverseFilter.resolve` using the previous trading session's admitted
facts. Retain the original result and receipt for execution and research.
For paired maturity demand, use `daily_leg_demand` with a `FarRule` and
retain the returned main leg. Never infer the winner from pricing data.

The internal window consumes those selections. By default it adjusts earlier
prices using both contracts' traded closes from the previous session. Missing
overlap fails the ratio window. Pass `adjustment="raw"` for unadjusted prices.
Volume and amount always remain raw. Price each window only through its own
cutoff. Execution uses physical prices.

An internal same-process integration candidate builds a window from already
prepared daily facts. The trusted owner admits and captures each prepared context as one operation,
before a result is selected or its facts are reused:

```python
from joseph_dal._resolved_futures_context import _admit_and_capture, _window_from_admitted_facts

admission, context = _admit_and_capture(request, product, session, admission_cutoff)
# The owner retains contexts, original results and their snapshots per day.
window = _window_from_admitted_facts(
    calendar, original_results, snapshots, selection_contexts, price_contexts,
    selector=selector, instance=instance, filters=normalized_filters,
    selection_cutoffs=selection_cutoffs, observation_cutoffs=observation_cutoffs,
    price_cutoffs=price_cutoffs,
)
```

For a fixed physical Lake bundle, request the product catalog and the exact
active physical daily cells for one product and session. After admission, use
`_selection_inputs(context)` from the same private module to supply the
captured catalog and bars to the resolver. Retain its original result and
the matching snapshot. Capture the price session separately at its own cutoff.

When an existing admission is handed to the owner, it must call the private
`_capture_prepared` immediately, before any intervening use. Capture retains the admitted catalog, physical allocation and an immutable
value seal of the prepared facts. The window checks that the owner-held facts,
allocation and catalog still match before use. It checks snapshot and selection
identities against the exact O physical contracts active for D, then builds its
own D price view. It rejects missing, ambiguous, changed or mixed contexts.
Capture reads the admitted catalog locally once; window construction reuses
prepared facts without another provider read, fetch or ranking. A capture made
after facts were already changed cannot detect that earlier change. The owner
must retain the genuine capture, verify calendar adjacency and use independently
established selection and price cutoffs. Execution and old-leg eligibility need
separate checks. This private path does not authenticate a serialized caller.

## Universe filter prototype

The built-in futures filter must be explicitly activated with `activate_filters(["futures"])`. External filters remain discoverable through entry points. The retired `joseph-dal-universe-futures` distribution must be uninstalled before upgrading; an installed copy now collides with the built-in filter. Existing receipts retain their recorded filter versions. Its `expand` accepts actual
previous trading sessions and returns catalog `CoverageCell` demand; `observation_demand` derives
candidate cells from an admitted complete catalog. `preflight_demands` groups cells by capability
and delegates each group to `select_preflight`. Each capability's manifest and journal are stored in
`work_dir/capability-<sha256 of UTF-8 capability ID>/`, including for separate single-capability calls;
reuse of a directory for the same capability replaces its previous manifest. Callers retain fixed and carried contract demand by
unioning those cells. Sparse contract snapshots do not prove catalog completeness. A complete catalog
requires an admitted `future-contract-catalog` revision whose provider coverage explicitly declares complete
and contains the product cell. Its `CatalogCompleteness` evidence must bind that cell, revision ID,
content digest, and a timezone-aware availability time no later than the cutoff. Providers must derive
this evidence from verified revision content, not caller assertions. Observation payloads must carry
`trading_date` as an ISO date string matching their coverage cell. Catalog rows require timezone-aware `known_at` and a `field_known_at`
map with separate timezone-aware clocks for `symbol`, `product`, `listing_date`, and `maturity_date`;
each must be no later than the selection cutoff. Overlapping catalog or observation revisions for a
requested cell fail closed. Resolved and normal-null receipts include selector, instance, filters,
filter version (the DAL version for built-in futures), selection day, previous session, cutoff, and admitted revision identities. Replay pin authenticity
remains the caller's responsibility.

### Futures selectors

Preserve product case. Supply one-based ranks such as `SHFE.rb*1`, `SHFE.rb*2`
and `DCE.m@12`. The filter resolves each selector independently, without
creating trades. Keep auxiliary contracts separate from trading targets.
Union fixed symbols and carried positions into data demand even when they
no longer pass the entry filter. Plugin routing uses `matches_selector` when
provided, otherwise the declared literal suffixes. Exactly one owner must match.

| Selector | Order |
|---|---|
| `@N` | Earliest maturity first |
| `%N` | Descending open interest |
| `$N` | Descending turnover |
| `*N` | Descending sum of population z-scores for open interest and turnover, with zero for a constant component |

Ties use earlier maturity then symbol.
`$N` and `*N` use the previous session close times volume as turnover. The
`turnover` configuration option has been removed; remove it from existing settings.
The `UniverseItem` and `UniverseSymbolsConfig` models validate declarations;
`parse_selector` parses ranked selectors.
Incomplete evidence gives `DataError`. Insufficient eligible contracts
in a verified complete roster give `NormalNull`, never a lower rank.

Optional filters:

- `min_days_before_expiry` counts calendar days. For trading sessions use
  `min_sessions_before_expiry` and supply `admitted_inputs["calendar"]`
  from the verified exchange calendar, strictly increasing and including
  the trading day. Require more than the threshold after that day, through
  expiry inclusive. The calendar must reach session N+1 or cover all candidate
  expiries. Missing evidence is an error. No threshold is implicit.
- To select a distant leg relative to the first eligible maturity, set
  `target_days` and `tolerance_days` together, optionally `min_gap_days`.
  This changes only `@2`. For example 365, 90 and 60 pick the closest expiry
  within 275–455 calendar days and at least 60 days after the near expiry.
  If none qualifies, return `NormalNull` without substituting a liquid month.

### Explain futures selection over a window

`FuturesUniverseFilter.explain_window` shows which contract each session selects and
why. It runs the same evaluation as `resolve` on inputs you already admitted, so
nothing is fetched, published or written, and each session's `result` equals
`resolve`'s. A rejected session reports `resolve`'s cause and the others continue.
Strategies still consume `resolve` through Mini; the explanation returns records only.

```python
sessions = [(day, previous_day, admitted_inputs), ...]  # as passed to resolve
explained = FuturesUniverseFilter().explain_window(sessions, "CFFEX.IF%1", "run", {})
rows = explained.as_rows()  # {"sessions": [...], "candidates": [...]}
for c in rows["candidates"]:
    print(c["day"], c["contract"], c["score"], c["order"], c["excluded_reason"], c["selected"])
```

Candidate rows carry the contract, listing and maturity dates, open interest, volume,
close, score, order, `excluded_reason`, `tied` and `selected`. Reasons are
`inactive_previous_session`, `min_volume`, `min_open_interest`,
`min_days_before_expiry`, `min_sessions_before_expiry`, `target_range` and
`min_gap_days`. Candidates sharing the selected score (the distance to target for the
far leg) are marked `tied`; selection still follows the Universe tie rule. Scores are
absent for `@N` and for a rank above the eligible count.

## Revision layout and integrity

A cnequity publication places exported files under `<revision>/<capability>/`, an optional
`<capability>.coverage.json` at the revision root, and `<capability>.revision.json` at the root.
The receipt is a serialized `RevisionRecord`, not a data file in its own `files` list. Its window
records the request, not a completeness guarantee. Other providers may use different layouts.
All listed paths are relative POSIX paths; the verifier rejects empty, duplicate, absolute, `~`-prefixed,
backslash-containing, NUL-containing, empty-component, `.` and `..` paths. It verifies listed regular
files without following symlinks; unlisted files are not admitted reads.

Each file entry contains its path, byte size and lowercase hexadecimal SHA-256 of its bytes. The
content digest is SHA-256, in lowercase hexadecimal, of UTF-8 encoded JSON constructed as follows:

```python
payload = json.dumps(
    {"capability_id": capability_id, "schema_version": schema_version, "source": source,
     "files": [{"path": f.path, "digest": f.digest, "size": f.size} for f in files]},
    sort_keys=True, separators=(",", ":"),
).encode("utf-8")
content_digest = hashlib.sha256(payload).hexdigest()
```

`json.dumps` uses its default `ensure_ascii=True`; object keys are sorted, but the file array is
**not** sorted by the digest algorithm: its exact order matters. Cnequity builds the list from sorted
exported paths, then appends the coverage declaration if present. Neither `revision_id` nor `window`
is in this digest. Admission with an independently trusted pin compares capability, schema, source,
revision ID and content digest, validates the record and every listed file, and permits reads only
of admitted files, rechecking bytes and file identity. When an expected record is supplied,
`admit_receipt_file` additionally requires the entire receipt record to match it. The receipt is
metadata, not an authentication authority; obtain the pin independently.
Lake admission also compares decoded rows against the pinned snapshot. For a
plain dictionary row, timezone-aware top-level `known_at` timestamps compare by
instant; a different instant or other changed row content fails the comparison.

A revision may be relocated by copying its complete layout, including the receipt, then admitting the
copy against the independent pin. The caller must have exclusive control of the source during copying
and of the destination during copying and subsequent use; verification is not a filesystem snapshot
or protection against concurrent writers. Do not mutate published revisions in place. Keep separate
copies for independent owners, and never treat an in-progress copy as published.

## Execution cost inputs

`ExecutionCostInputs` reads an admitted revision with capability `execution-costs` and schema
version `1`. `ExecutionCostInputs(revision)` reads admitted row partitions using the DAL schema.
Mixed or incomplete layouts are rejected. Legacy pinned revisions may
contain an `execution-costs.json` array. Each record has
`symbol`, ISO `trading_date`, timezone-aware ISO `known_at`, nonnegative `rate` and
`fixed_per_lot`, and strictly positive `multiplier`. Optional nonnegative fields are `close_rate`,
`close_today_rate`, `close_fixed_per_lot`, and `close_today_fixed_per_lot`. Rates are proportional
fees and fixed amounts are fees per lot; both components apply and must be added by the consumer.
Optional fields that are absent remain `None`; this interface does not define fallback rules.

First admit the revision against an independently trusted pin using `admit_revision`, then pass the
admitted revision to `joseph_dal.execution_costs.ExecutionCostInputs`. `cost(symbol, trading_day, at)`
returns a `CostRecord` for the exact symbol and trading date with the latest `known_at` no later than
the timezone-aware query time. Missing or unavailable cells and conflicting latest records fail
closed. `fee(symbol, trading_day, at)` remains a compatibility alias, and
`multiplier(symbol, trading_day, at)` returns the same record's multiplier. `receipt` exposes
the admitted `RevisionRecord` as the input identity. Construction verifies and snapshots the
admitted revision; later queries serve that snapshot and do not detect disk changes, so published
revisions must remain immutable (see `docs/provider-contracts/universe-cost-inputs.md`). Invalid
records fail closed; consumers must not replace errors with zero costs. This `CostRecord` is not the
older `joseph_api.Fee` interface and consumers must explicitly support its fields.


## Staging-only publication

`publish_revision(provider, capability, window, destination, receipt_name=...)` calls the
provider's three-argument `export` in a private adjacent staging directory. The trusted provider
must stop writing before returning its record; run the appropriate host policy preflight first.
DAL verifies the request and data, creates the selected safe relative receipt path without replacing
existing entries, and admits the complete record before an atomic no-replace rename. An existing
winner is reused only when its complete receipt and files match. Unsupported atomic rename fails
closed. This entry point is not a wrapper for providers that already publish their own revisions;
cnequity's direct export and options remain unchanged.

The caller must protect the destination parent against untrusted concurrent modification and keep
published revisions immutable. Verification is not isolation against writers with filesystem access.
Atomic visibility does not guarantee power-loss durability; a process crash may leave private staging
orphans requiring separately controlled cleanup.

## Configured batch providers

`discover_batch_providers(..., provider_ids={...})` limits discovery and validation to the selected
provider IDs; omitting `provider_ids` discovers every registered provider. Callers must check that
all requested IDs were discovered.

`discover_batch_providers(..., offline_config=values)` snapshots a caller-resolved mapping for
file-only providers implementing `offline_session`. Providers declare settings as a nonempty tuple of
`joseph_api.env.Declaration` objects in `offline_declarations`; names must contain only uppercase
ASCII letters, digits and underscores and start with a letter. Conflicting declarations fail
discovery and required fields are checked before session construction. The factory receives a
read-only mapping containing only its declared fields. A configuration exception may expose a
`field` attribute naming a declared setting; the host reports that name but not exception text or
values. The returned session must be a frozen dataclass; providers must also keep its nested state
immutable and must not resolve credentials, connect to a source, or read ambient environment.
Its methods share one session per preflight.
A provider requiring any storage location or path setting must declare
`storage_location_required = True` on its class. Discovery refuses it by provider name
before reading configuration values or credentials or activating providers. Omit the marker
(or set it to `False`) for storage-free providers. This explicit marker cannot infer legacy
unmarked settings; migration must remove those provider-specific paths and their declarations.
The caller is responsible for resolving configuration and protecting trusted provider code.

For cnequity futures, `root` is the caller's revision directory. Admit the revision
before discovery. The unbound provider is discoverable but refuses preflight.
Only the exact admitted record is eligible
for automatic cache reuse. Bind a new module to switch revisions.

```python
from joseph_dal.batch import discover_batch_providers
from joseph_dal.verify import admit_receipt_file
from joseph_dal_cnequity.futures import futures_module

revision = admit_receipt_file(root, "futures_bars.revision.json")
providers = discover_batch_providers(
    [futures_module(revision)],
    offline_config={
        "JOSEPH_CNEQUITY_FUTURES_CLOSED_WEEK_BEFORE": "2024-01-08",
        "JOSEPH_CNEQUITY_FUTURES_BAR_TIMES": '{"2024-01-02":["2024-01-02T01:00:00+00:00","2024-01-02T07:00:00+00:00"]}',
    },
)
```

## In-memory admission

Typed UTC epoch-nanosecond values preserve their precision in admitted row payloads.
See [exact row timestamps](#exact-row-timestamps) for the storage boundaries.

Pass the same `dal.providers` mapping as `provider_settings` to discovery and
`select_preflight`. An explicit `cache` overrides `cache_default`, which defaults
to true. Uncached inputs cannot use pinned revisions, expected records, verified
corporate actions or contract authority. Memory-only sources refuse persistence.
The manifest records the effective policy and its source.

`admit_memory` accepts one capability's dated coverage cells and a `MemorySource`.
It rejects missing, repeated or unrequested cells and returns in-process events
and a digest-based identity without writing a revision or cache. Sources must
state their availability convention; an assumed timestamp is not evidence of
actual reception. The caller is responsible for downstream handling and storage
rights. Memory-only registrations are not admitted through file preflight.

## Preflight API status

The current entry point is `preflight(demand, spec)`, with a `SourceSpec` and a provider
implementing coverage extraction. It returns scoped revisions, a journal and a manifest.
The revision content digest is in each manifest revision's `record.content_digest`; it is not
an event-stream hash. By default explicit revision roots are admitted from their receipts without
an independently supplied expected pin. Providers declaring `requires_expected_record` require
the caller to pass a trusted `expected_record` to `preflight`, `cached_preflight`, or
`select_preflight`; a replay manifest or provider attribute does not replace that expectation.
When supplied, the expected record must match the admitted receipt and any replay manifest record.
For other providers a trusted replay manifest supplies expected records; its authenticity and
protection are the caller's responsibility.

The following runnable example uses the minimal offline `FixtureProvider` in
`tests/test_readme_streaming.py` and the checked-in Parquet fixture. From the repository root,
install the development dependencies (`uv sync --locked --all-packages --extra dev`) and run this Python block:

<!-- fixture-stream-start -->
```python
from datetime import date; from pathlib import Path; import sys; sys.path.insert(0, 'tests')
from test_readme_streaming import FixtureProvider
from joseph_dal.coverage import CoverageCell; from joseph_dal.preflight import SourceSpec, preflight; from joseph_dal.streaming import open_stream
result = preflight({CoverageCell('option_bars', date(2023, 11, 1), 'X')}, SourceSpec(FixtureProvider(), revisions=(Path('tests/fixtures/option-revision'),)))
stream = open_stream(result.revisions, 'option_bars'); events = list(iter(stream.next, None)); stream.close()
print(result.manifest['revisions'][0]['record']['content_digest'])
```
<!-- fixture-stream-end -->

The provider reads the admitted Parquet file via `open_verified`. Its UTC midnight timestamps
are synthetic ordering keys derived from fixture dates, **not actual market timestamps**; the
fixture's coverage declaration also marks its date as calendar-unverified. This example is not a
production streaming decoder. The stream filters events to each revision's scope, requires
timezone-aware UTC nondecreasing timestamps, and must be closed by the caller. Trusted provider
code is not sandboxed.

### Futures daily bars

`joseph_dal_cnequity.futures.CnequityFuturesReader` reads verified `futures_bars` revisions
through the same `preflight` and `open_stream` interfaces and returns shared `Bar` objects. Supply
the exact revision source and a function from each trading date to its UTC `(start, end)` bar
boundaries; the input contains trading dates, not market session timestamps. A synthetic date label
is suitable only where the caller does not require actual bar times. Rows are sorted in memory by
end time, so use bounded revisions. Missing open interest remains NaN; exchange settlement values
are included only when supplied, as `extra.settle` and `extra.pre_settle`.

For example, with an admitted revision directory `root`, its exact source `source`, and a caller's
`bar_times(trade_date)` function, the normal reading path is:

```python
from joseph_dal.coverage import CoverageCell
from joseph_dal.preflight import SourceSpec, preflight
from joseph_dal.streaming import open_stream
from joseph_dal_cnequity.futures import CnequityFuturesReader

reader = CnequityFuturesReader(source, bar_times)
cell = CoverageCell("futures_bars", trade_date, "CFFEX.IC2311")
result = preflight({cell}, SourceSpec(reader, revisions=(root,)))
stream = open_stream(result.revisions, "futures_bars")
bar = stream.next()
stream.close()
```

### Partitioned Parquet revisions

Install the `parquet` extra (`pip install 'joseph-dal[parquet]'`) to write or read the host's
v2 monthly Parquet layout. For a local wheel, install `path/to/joseph_dal-<version>-py3-none-any.whl[parquet]`
instead. The base host does not require PyArrow; an installed provider may require it independently.

Use `joseph_dal.partitioned.PartitionedExport(source, schema_version, schema, batches)` with
`publish_revision` to publish the monthly files and their `partitions.json` manifest atomically.
Supply Arrow record batches in nondecreasing calendar-month order. After admission,
`iter_partitioned_rows(revision, cells=..., columns=...)` reads only the requested cells and
projects the requested columns. The layout version is separate from the provider's schema version.

Pinned Lake `trading-calendar` rows use the civil day for monthly placement. If a later
month's earliest observation precedes the previous nonempty month's latest observation,
DAL starts a new revision at that month. Equality at the boundary needs no split. The stream merges revisions
by UTC event time, preserving the original clocks and cutoff checks. Use `day` to
reconstruct the calendar in civil order.

An exporter can pass `covered_empty` as `(day, symbol)` pairs for cells known to have no rows.
They appear in coverage, including in otherwise empty months, and are recorded separately in the
receipt-hashed manifest as `read_partition_manifest(revision).empty_cells`. A row in an explicitly
empty cell is an error. Readers predating this optional manifest field cannot read such revisions;
the current reader continues to read existing revisions. An offline provider can expose
`covered_empty(revision)` returning a frozenset of those cells; batch forwarding verifies it against
the admitted manifest and provider coverage. Consumers must intersect proof with their own scope.

An exporter may supply `first_observed` as a mapping from coverage subject to
`(source_day, clock_mode, window_day)`, using acquisition or availability records rather than
exported rows. `source_day` is the first source observation; `window_day` is the independent first
observation inside the revision window and is required when `source_day` precedes that window,
otherwise it is `None`. The manifest binds the records and window to the receipt digest. Admission
compares each recorded day with the first event day in the verified partitions. Manifest coverage
and empty proofs exclude subjects with missing or disagreeing evidence, and exclude empty cells on
or after the source day, even if the first event inside the window is later. Legacy manifests retain their existing behavior; readers predating the
field cannot read revisions containing it. Providers must use the manifest coverage and empty proof
for this validation to govern their own coverage declarations.

### Scoped batch preflight

`discover_providers()` eagerly constructs full export providers only.
`daily --list` also lists installed row capabilities and their DAL schema versions
without activating source factories. A row entry that also declares `acquire` or
`export` is rejected. For Batch,
the caller imports the explicitly selected Python modules and passes them to
`discover_batch_providers(modules)`. DAL checks their `DAL_PROVIDERS` mappings without
constructing a provider. Only modules that supply providers need to export this mapping.
Pass the returned registrations to
`select_preflight(demand, provider_ids, registrations, work_dir=..., cache_dir=...)` and receive
the selected provider ID and its preflight result.

For automatic `local_first` selection, omit `cache_dir` to use
`$XDG_CACHE_HOME/joseph-dal`, or `~/.cache/joseph-dal` when `XDG_CACHE_HOME` is
unset or relative. An explicit `cache_dir` overrides this default. Call
`resolve_cache_root(cache_dir)` before starting a batch to obtain the same absolute
path, for example to check that Mini's output directory and the cache are disjoint.
Explicit revision and manifest replay does not use this automatic cache.

For a publisher that atomically places a revision in a provider namespace, bind
`cache_publication_hook(registration, capability, cache_dir)` and call the returned
`(destination, record)` callback after publication. It verifies the receipt, record,
compatibility and coverage before updating an existing process-local index. Concurrent
unrelated filesystem changes invalidate the snapshot and cause a rebuild on selection.
The callback also marks a verified revision as DAL-managed. The mark grants permission
to manage the directory; it does not establish data validity. A managed entry with an
invalid or missing receipt, or a missing or digest-mismatched payload, is quarantined,
checked again and retired. Unmarked entries and entries with incompatible capabilities
or provider configuration are left in place. Inconclusive I/O failures do not establish
corruption. If a directory is replaced during retirement, DAL preserves the quarantined
directory and reports the race if it cannot restore it safely.

A provider module exports a mapping such as `DAL_PROVIDERS = {"example": ExampleProvider}`.
Each class declares the matching `provider_id`, as well as class-level `capabilities` and
`transports`. Batch providers expose `compatible(revision)`,
`coverage(revision)`, `iter_events(revision, capability)`, and, for cache discovery,
`closed_week_before()` as static or class methods. These are offline operations over verified
files and local calendar declarations. For acquisition the host resolves any declared auth
using the normal admission rules, constructs the provider, and calls
`acquire(gaps, target_dir=...)`. The provider publishes immutable revision directories directly
under `target_dir` with `receipt.json` receipts (or its declared `receipt_name`).

A batch provider can also expose `iter_events_scoped(revision, capability, *, cells)` as a
static or class method. `open_stream` prefers it and passes the exact admitted coverage cells;
`None` in a cell is a value, not a wildcard. Providers without this method still use
`iter_events`. DAL filters both decoders' output to the admitted cells and does not retry the
legacy decoder if a scoped decoder fails.

A file-only batch provider may opt in to `published_only = True`. Automatic
`local_first` selection then reads only published cache revisions and reports gaps
without acquisition. Instead of `closed_week_before()`, it supplies
`closed_week_before_for_revision(revision) -> date` as an offline method. The
host calls it for each individually verified, compatible candidate and admits only
covered dates strictly before that candidate's cutoff. A missing or invalid cutoff
fails closed. Explicit replay and strict-local rules are unchanged.

For one file-only provider, automatic selection also accepts `allow_partial=True`.
It returns verified available scopes and `PreflightResult.gaps` without acquiring
missing cells. A result with gaps has manifest status `partial` and is not a
replayable manifest. The default retains whole-demand selection and fallback.

In a durable `work_dir` (with `persist_manifest=True`, the default), `manifest.json` is
atomically written even when gaps remain or preflight fails, with status `partial` or
`failure` and rejected as a complete demand receipt by replay; `persist_manifest=False`
writes no manifest file. Field coverage is evaluated from persisted row values and
`missing` diagnostics against schema-required fields (schema fields minus
`optional_fields` and `conditional_fields`) for the fields a reader supplies; optional
and conditional absences are not field gaps. Required-field preflight enforcement applies to
file publish/cache admissions over supplied reader fields: non-pinned automatic candidates use
the existing scoped decoder (always closed) for row-store and custom streaming decoders, while
`trading-calendar` session flags stay governed by calendar planning. Custom non-`row_spec`
decoders are never streamed on explicit pins, and their field gaps are driven by fields named in
row `missing` diagnostics (plus declared-contract completeness), not by arbitrary null metadata.
Uncached memory admission is unchanged: it performs
no publish or re-query and returns row-level `missing` diagnostics for consumer exclusion. Missing
required fields (including `amount` when the reader supplies it) or a missing physical contract
from a declared per-day contract set (`demanded_contracts` or `contracts_by_day` on the provider)
are field gaps even when `CoverageCell` coverage already holds.

Field-gap outcomes by admission mode:

- Unpinned non-partial `local_first` / dispatch runs evaluate field gaps on every covered
  cell even if cell gaps remain, and run at most one bounded field-gap re-query over only
  those cells (fetching full rows) when `on_gap="dispatch"`. Complete cells are not
  re-queried. For resolved cells, prior manifest scopes are reduced by those cells,
  empty scopes omitted, `superseded_revisions` listed, and `.dal-supersessions.json`
  (version 2) written under the provider cache namespace. Sidecar entries are bound to
  `source` and exclude listed `superseded` revision IDs per cell (they never whitelist a
  single replacement ID, so later valid acquisitions and other `source` identities are
  unaffected). Pass-2 revisions are cache-registered only for resolved cells; pass-2
  revisions covering unresolved cells are recorded in the sidecar's per-cell
  `non_serving` list so later unpinned discovery ignores them for those cells while
  explicit pins can still read their files.
- `strict_local` pins (including `select_preflight(..., revisions=...)`) and
  `on_gap="reject"` runs fail with structured `GapError` on unresolved field gaps with
  zero fetches and a durable failure manifest when persistence is enabled.
- `allow_partial=True` never runs a field-gap re-query: field-gap cells are removed from
  reported scopes, added to `result.gaps` / manifest `gaps`, listed in `field_gaps`, and
  reported with status `partial`, so callers requiring those cells fail at admission.
- Original explicit-pin readback through `preflight()` (`SourceSpec(revisions=...)` with
  non-`strict_local`, `on_gap="dispatch"`, `persist_manifest` caller-chosen) keeps the pinned
  revision's original rows in `revisions` for readback without fetching or applying the sidecar,
  and reports non-complete status `partial` with field-gap cells in both `result.gaps` and
  manifest `gaps` and details in `field_gaps`. Replay rejects it (`status != "success"`).

Unresolved `GapError` carries a JSON-serializable `payload` (`missing_cells`, `field_gaps`,
`passes`, `pass_counts`, `source`, `source_counters`, `host_counters`) consistent with
`gaps` and the attached `manifest`, including when multiple providers fail or a later
provider raises `UnsupportedDemand` (field gaps are aggregated, counters come from the
finalized sink summary and summed host counters). Cache candidates skipped by identity or
compatibility checks and incompatible pins are reported in `incompatible_candidates`
(plus `incompatibility` on the failure manifest for a single offending pin) with actual
and expected `source`, `capability_id` and `schema_version`; they are never treated as
corrupt, merged or retired.

Preflight manifests also carry two descriptive keys that replay and admission ignore:

- `gap_plan` describes the upstream work derived from gaps preflight already computed:
  `demand_cells`, `cached_cells`, `cache_state` (`warm`, `partial` or `cold`) and
  `stages`, each with `cells`, `symbols`, `days` and `batches`. The `initial` stage covers
  cells missing from the cache; a `field_gap_requery` stage, present when the field scan
  ran, covers the field-gap cells (`field_gap_entries`) and has one batch when the bounded
  re-query dispatched. A batch is one provider `acquire` dispatch. Vendor request counts
  stay in `source_counters` and are never estimated. The key is optional: it is written
  once preflight has computed cache gaps, so failures raised earlier (for example replay,
  identity or verification errors) omit it.
- `pit_availability` (successful runs) lists, per admitted revision and cell, the row count,
  `availability_convention` counts and observed `known_at`, `field_known_at` and
  `observed_at` ranges, counted from rows the field scan already decoded.
  `joseph_dal.pit_availability.summarize_pit_availability` aggregates these entries over
  several results, counting a repeated revision cell once (admission that combines several
  providers keeps each provider's entries); rows without a convention count
  under `actual_acquisition_clock`. It decodes only scoped cells without an entry, or
  skips them with `decode_missing=False`. These markers never form field gaps or trigger
  a re-query.

A provider may declare `rejected_environment_names` as a tuple of uppercase
environment field names. Discovery rejects a declared name present in the process
environment or explicit `offline_config`, without reading or displaying its value.
This check runs before provider activation or credential resolution.

Batch cache directories are scoped to provider IDs even when providers declare the same
source, schema, and capability. Each namespace is `<cache_dir>/provider-<SHA-256-of-provider-id>`
and cannot be a symlink. Provider IDs start with an ASCII letter or digit and may also
contain periods, underscores, and hyphens.

For managed indexed revisions, DAL records the last admission in a small file inside the
revision. Once per resolved cache root at the start of a batch, and after a verified
publication, maintenance removes entries idle for more than 30 days. It then evicts least
recently used entries if indexed managed contents across providers and capabilities exceed
the shared 128 GB limit for that cache root.
Entries admitted by the current process and unindexed or unrecognized content are preserved;
these protections can leave the cache above the limit. If the access record is missing, DAL
uses the receipt's modification time. Automatic retirement requires a receipt-bound publication
proof; older entries with only an ownership marker remain readable and become eligible after
their next verified publication registers that proof. Maintenance sums file sizes from receipt metadata and
the entry's small metadata files. For a candidate selected for removal, DAL walks its files
to detect unrelated content and verifies the revision again before retirement. A managed
revision also carries its once-per-day verification record, described below, in a second small
file. Maintenance counts that file's size and, as with any content it does not recognize, never
removes a revision whose record file it did not write.

A managed cache revision is also verified once per machine-day. Its first use in a local
calendar day on the machine, whichever process performs it, hashes every listed file against the
receipt. DAL then stores a verification record inside the revision with that date, the SHA-256 of
the exact receipt bytes, and the identity of every listed file: path, size, modification time,
change time, inode and device. A later use on the same day hashes nothing while every recorded
identity matches; its admission reports zero verification attempts and zero admission bytes and
returns the same record. A new day, a changed identity, a different receipt, or a missing or
damaged record triggers a full verification before use, and a digest mismatch, a missing file or an
unreadable receipt retires the revision as described above. The record never changes the recorded
last access, so a revision that was only verified is not kept alive by it. Unmanaged revisions
carry no record and are verified in full whenever the process has no evidence for them. A host
that does not know the record file treats it as content to preserve. The process-local admission
evidence described below never answers an admission on a later day.

Set `JOSEPH_DAL_FULL_VERIFICATION=1` to hash every listed file on every admission, whatever the
date, the file identities and the process evidence; this is the mode for formal acceptance. Leave
the variable unset or empty, or set `0`, to keep the once-per-day rule. Any other value fails the
admission rather than silently choosing a mode. Verified reads hash the file on every read in both
modes.

For personal offline research with immutable lake snapshots, set
`JOSEPH_DAL_PERSONAL_RESEARCH=1` and use a fixed manifest with
`read_policy="strict_local"`. Once a snapshot passes verification, DAL trusts
that version across processes without expiry. This exception applies only to
the bound snapshot and its source slices. Derived revisions keep their normal
checks. In-place changes may go undetected. Use a private cache and set
`JOSEPH_DAL_FULL_VERIFICATION=1` to force fresh verification. See the
[lake replay rules](providers/lake/README.md) for cache and scope details.

DAL owns the following optional settings in `joseph_dal.verify.VERIFICATION_DECLARATIONS`.

| Setting | Default | Effect |
|---|---|---|
| `JOSEPH_DAL_PERSONAL_RESEARCH` | `0` | Allow indefinite reuse of verified immutable snapshots for fixed, strict-local admissions. |
| `JOSEPH_DAL_FULL_VERIFICATION` | `0` | Force verification even when personal mode is enabled. |
| `JOSEPH_DAL_VERIFY_CACHE` | `~/.cache/joseph-dal/verify` | Select a private directory for verification records. Its path is redacted in runtime reports. |

Flags accept `0` or `1`. Empty values use the defaults. Use a private absolute
directory to keep cache locations independent of the working directory.
Changing directories isolates personal trust even within one process.

Standalone DAL resolves these declarations with `joseph_api.env.Registry`.
The optional shared file is `$XDG_CONFIG_HOME/joseph/.env` for an absolute
XDG location, otherwise `~/.config/joseph/.env`. It must be owned by the
current account and accessible only to that account (mode 0600 or stricter).
Environment values take precedence in ordinary mode and produce diagnostics
without values. Use `with joseph_dal.verify.verification_scope():` around
related standalone operations to resolve the settings once. Pass
`controlled=True` to require the file and reject inherited settings.

A composing host registers the declarations with its other modules before
finalizing the registry. Pass its resolved values to `parse_verification`,
then bind the returned immutable settings with `verification_scope(settings)`
for the run. Leaving the context restores the previous policy.

Each priority is checked for compatible closed-week coverage before verified gaps are requested.
Overlapping cache candidates must agree on each requested overlapping cell's event sequence.
Two empty sequences agree; an empty sequence and a nonempty sequence conflict.
A batch provider explicitly trusted by the caller through `trusted_local_providers` can set
`partition_digest_equivalence = True` on its own class to skip decoding matching whole v2
partitions. Only opt in with a callable offline scoped decoder and when compatible revisions'
pinned manifests accurately list the nonempty cells. For a given source, schema, capability,
and exact scope, the partition bytes must determine each cell's complete ordered event sequence;
it must not depend on the revision ID, window, other partitions, or external state.
DAL verifies both manifests and matching files, and skips decoding only when bounds, exact cells,
size, and digest match and the overlap includes every cell in the partition. Coverage, overlap
checks, and streaming reuse the parsed v2 manifest for the same admitted revision. Each use
still verifies the manifest's digest and file identity; a new admission parses it independently.
The admitted reader retains partition and coverage metadata, not decoded events. Different
digests are not a conflict by themselves: DAL compares remaining cells using the scoped decoder without
accumulating their events in the host. For providers without a scoped decoder, DAL reads each
candidate once per comparison and buffers one side's overlapping events.
Batch scopes assign each cell once. Preflight lists retained
revisions before newly acquired revisions, so a cached later day can precede an earlier fetched gap.
To read a batch result in event-time order, open one scoped revision at a time with
`open_stream((revision,), capability)`. Use each stream's `peek()` timestamp to order events
across revisions and close each stream after reading. Pass multiple revisions to one
`open_stream` only when their scoped events are already globally ordered, because the stream
consumes revisions sequentially.

An acquisition must not return coverage overlapping retained cells in the demand. The
next provider is tried for the entire demand after an unsupported capability, explicit
`UnsupportedDemand`, or remaining coverage gaps. Operational or data errors fail the demand.
As in the underlying cache API, unreadable or unverified on-disk cache candidates do not count
as coverage. Provider errors during compatibility or coverage checks fail preflight.

For exact offline replay, supply `revisions=(...)` or `manifest=...` with one provider ID
and omit `cache_dir`. This path verifies only those supplied revisions and refuses to acquire
missing data. The preflight host counters describe DAL operations summed across all tried
providers in `host_counters`. Plugins report physical source transport attempts and live
client constructions through `joseph_dal.report_transport_attempt` and
`joseph_dal.report_live_client_construction`, which DAL records in `source_counters` next
to `host_counters`: `attempts` is the reported lower bound, and `measured` is true only when
every source dispatch reported at least one transport attempt (`dispatches` and
`observed_dispatches`) or when the request made zero dispatches. Credential resolution and
authentication inside delegated acquisition still need separate observation. Preflight
reports full receipt verification attempts and bytes hashed
during admission, compatibility, and coverage separately in `host_counters`.
When automatic discovery has an `expected_record`, the host counts the full verification
of each candidate, including valid candidates skipped because their records differ.
A matching candidate can reuse that verification within the same request after rechecking
the receipt and file identities. A warm registration can therefore still report admission
work. Explicit revisions and manifest replay bypass this discovery step.

Automatic preparation reuses bounded admission evidence within the lifetime of the
discovered provider registrations,
keyed by resolved root and receipt digest. Each reuse checks the identity,
type, size and timestamps of every listed file; a change triggers full verification again.
Create new registrations for each independent run. Explicit replay through those registrations
reuses the same admission evidence: pin enforcement, identity, compatibility and coverage checks
run on every select, and a changed file drops the entry and is admitted in full. Direct
`admit_receipt_file` admissions still verify files in full. Readers check file identity on every
read: on the day of a revision's verification a file is hashed only at its first use or when its
identity changed, and a file modified while open fails closed. Before scoped streaming, DAL still
checks every receipt file, using one admitted directory descriptor for the checks and confirming
that the directory path still names the admitted directory afterward. An exact-pinned replay
can use `replay_verification` on its admitted revisions to check all receipt files before and
after the batch. Its consumer must defer publishing results until the context exits successfully.
The provider's actual file reads still use the verified read interfaces. Forced full verification
retains the per-stream checks. A revision's coverage is
computed once per admitted revision. Other verification and overlap reads are outside these byte
counters.

Boundaries:

- Batch consumes the caller's selected modules. Eager discovery uses installed entry points.
- Provider declarations identify the sources available for point-in-time margin and commission data.
- Keep run manifests and generated reports out of this repository.
- Public contracts are maintained in the public documentation repository.

## Local hooks

Run `uv sync --locked --all-packages --extra dev`, then `.venv/bin/pre-commit install && .venv/bin/pre-commit install --hook-type pre-push`.
`keywords/public-boundary.txt` holds publishable markers only; private-term scanning runs in the private hub on the PR head.

### CNEquity ETF input bundle

Configure `CnequityProvider` with `EtfBundleConfig` to enable `etf_daily_inputs`.
The setup requires CNEquity 0.25.0, a path to its Python interpreter and an
explicit CNEquity configuration file and expected source lake root. The selected
runtime verifies the resolved lake root before reading and handles native exports
and total-return reads with the same configuration. The CNEquity Python package
runs in its own environment; it is not a DAL dependency.

```python
from pathlib import Path

from joseph_dal_cnequity import CnequityProvider, EtfBundleConfig

# Use trusted revision IDs and the SHA-256 of the reviewed dividend inventory.
provider = CnequityProvider(
    cne_bin="cne",
    etf_bundle=EtfBundleConfig(
        python_bin=str(Path("source-env/bin/python").absolute()),
        config_path=Path("source.toml").absolute(),
        lake_root=Path("source-lake").absolute(),
        source_version="0.25.0",
        symbols=ordered_etf_symbols,
        revision_map={
            "daily_bars": daily_revision,
            "trading_calendar": calendar_revision,
            "instruments": instruments_revision,
            "corporate_actions": actions_revision,
            "adj_factors": factors_revision,
        },
        inventory_path=Path("reviewed-dividends.json"),
        inventory_digest=reviewed_inventory_sha256,
    ),
)
record = provider.export("etf_daily_inputs", window, Path("etf-revision"))
```

Inventory schema version `1` has `corporate_actions_revision` and `coverage`,
`events`, and `boundary_events` lists. Each coverage row records `symbol`,
ISO `start` and `end`, and the nonempty list of `checked_sources`. Each event
has `symbol`, `publication_date`, `record_date`, `ex_date`, `payment_date`,
`cash_yuan_per_unit` as a positive decimal string, `notice_url`, and
`notice_sha256`. Boundary rows in this scope record entitlement in the
requested window with an ex-date and payment after it. They stay in the
inventory and do not enter in-window cash or returns. A pre-window ex-date
with an in-window payment, or a non-cash corporate action in the request,
requires separate qualification.

The bundle includes native bars, ETF identities, the exact calendar,
CNEquity total-return observations and the upstream read receipt. Native
`close` remains the execution price; `adj_close` implements the source's
cash-reinvested return convention. `dividends.json` carries in-window cash
events in CNY per fund unit and `dividend-inventory.json` carries the exact
reviewed inventory. An empty cash file is admissible when the verified
inventory establishes zero for the same scope. A drifted native revision,
missing dependency pin, missing observation, or event disagreement refuses
the bundle before publication.

Replay with the trusted `RevisionRecord` and `admit_receipt_file`; it verifies
the bundle locally without a source interpreter or lake. Receipt validation
and factor coverage do not certify historical availability at a signal cutoff.
The file-only ETF provider requires one trusted revision: preflight rejects multiple
revision specifications or selected scoped revisions. For manually assembled
`open_stream` inputs, pass `single_revision=True` to reject multiple scoped
revisions before any event. A mixed or lazy low-level stream without that explicit
policy is not a trusted ETF replay path; separate streams do not deduplicate
publication events. Distribution events expose `day` as the publication date,
`event_id` as the verified notice SHA-256, and `amount_per_unit` as the validated
positive decimal string in CNY; publication, record, ex-date, payment and symbol
fields remain available. Conflicting supplied generic identity or amount fields
are rejected.

## Provider publication guide

Declare a stable provider ID, transports and replay policy. Give each
`CapabilityDeclaration` its capability ID, schema version, source and history mode.
Set `window_limits`, `coverage_start` and `derived_from` only when applicable.
The caller selects the destination. DAL owns the cache and supplies the staging
directory to `export` and the admitted root to `locate`. Do not configure plugin
storage. Discovery rejects a class declaring `storage_location_required = True`
before construction (see [configured batch providers](#configured-batch-providers)).

### Publish evidence with the files

Use [staging-only publication](#staging-only-publication) for new exports.
Return a `RevisionRecord` binding the declared capability, schema, source, revision ID
and requested window to the file inventory (relative paths, sizes and digests)
and content digest. Keep independent acquisition or availability evidence for
any claim that a product was covered but had no events before its first observation.

For partitioned data, supply `PartitionedExport.first_observed` as a mapping from
product to `(first_day, clock_mode, first_day_in_window)`. The last value is
`None` unless the first observation predates the window, in which case provide
the first witnessed day inside it. DAL writes the window and records to the
receipt-bound `partitions.json`. With this evidence enabled, admission checks the
earliest event day for each product. An absent or mismatched witness leaves a
gap. Only explicit empty cells before the verified first day count as covered empty.

### Republishing verified files

`joseph_dal.republication.publish_files` publishes one capability and window at a time.
The input is an `AdmittedRevision`: `payload` maps its verified file paths to destination
paths and copies their original bytes unchanged. `metadata` maps distinct destination paths
to caller-provided bytes, for example a DAL partition manifest or authority lineage. This
is a file projection, not a decoder or an SDK adapter: a provider must supply payload files
that actually match the declared DAL schema and its metadata, or project the original data
before publication. The original source revision remains separate. Independent fragments
are separate calls with separate destinations and windows; selection still applies the
existing overlap rules. First-observation records must come from independent acquisition or
availability evidence, never inferred from the files being verified. A `partitions.json`
manifest is checked by the existing partition admission; its paths and digests must describe
exactly the published partitions. An optional `auxiliary_files` list names other receipt files,
such as retained original payload and metadata, using unique safe paths outside `partitions/`.
Every receipt file other than the manifest must be classified exactly once as a partition or
auxiliary file. Auxiliary files contribute no coverage or observation claims; their receipt
digests and sizes are checked at admission and on verified access, not on each scoped partition read.

The optional `on_published(destination, record)` callback runs synchronously after the
atomic publication and verification. An exception reaches the caller; the published entry
remains available for an idempotent retry, which calls the callback again. Register the entry
with the cache owner in that callback; this API does not itself maintain an index.

Publish authority lineage as a separate `future-contract-authority` revision with a metadata file
made by `authority_lineage(records)`. `load_authority(root, receipt_name, sources,
lineage_path=...)` admits the authority and checks every source before the caller makes a
decision. Its `provenance()` returns a receipt and `pinned: false`. Lineage identities contain
both the content digest and a SHA-256 of the complete canonical `RevisionRecord` serialization,
including window; whitespace in the raw receipt is not identity. The caller selects and
admits sources, performs overlap checks, and invokes authority validation before consumption.
Downstream integrations must record the provenance and enforce this call at the decision boundary.
A historical `contract-authority` receipt is accepted by `validate_authority` only when the
caller supplies its independently trusted complete `expected_record`. The original receipt and
lineage identities remain unchanged; `load_authority` does not admit an unpinned historical
receipt.

### File provider example

This minimal provider exports a fixed example payload into DAL staging.

<!-- file-provider-start -->
```python
import hashlib
from joseph_api import RevisionFile, RevisionRecord, RevisionWindow
from joseph_dal.protocols import CapabilityDeclaration

class FileProvider:
    provider_id = "example"
    capabilities = (CapabilityDeclaration(capability_id="bars", schema_version="1",
                                           source="example", history_mode="by_date"),)
    replay_policy = "idempotent_refetch"
    transports = ("file",)

    def export(self, capability, window, out_dir):
        data = b"example"
        (out_dir / "data").write_bytes(data)
        files = (RevisionFile(path="data", size=len(data), digest=hashlib.sha256(data).hexdigest()),)
        return RevisionRecord(capability_id=capability, schema_version="1", source="example",
            revision_id="example-v1", window=RevisionWindow(start=window.start, end=window.end) if window else None,
            files=files, content_digest=RevisionRecord.compute_content_digest(capability, "1", "example", files))

    def locate(self, record, root):
        return root / record.files[0].path
```
<!-- file-provider-end -->

Expose the class through the `joseph_dal.providers` entry-point group. The host constructs it
without storage arguments; strict-local discovery also requires a trusted file-only registration.

### Daily ETF research

Both providers accept explicit trading dates, so the caller controls exchange
holidays and the warm-up period. Supply verified instrument mappings for Tiingo
and CNE symbols for the local lake.

```python
china = cne.daily(symbols=local_symbols, days=sessions, cache_dir=cache, excluded=known_gaps)
usa = tiingo.daily(symbols=mappings, days=us_sessions, include_actions=True)
```

Each result contains symbol, ISO date, raw close and volume. Tiingo retains its
single-mapping API and returns adjusted prices and optional actions in memory.
CNE reads the current catalog via `cne storage inspect`, isolates cached exports
by lake root, revision and source version, and uses DAL preflight to acquire
missing session ranges via local export. DAL stores the admitted rows as `spot-bar`
revisions; the source export is temporary and the new cache does not reuse the old
plugin layout. The returned `revision_id` still names the source lake revision.
Only verified rows count as coverage.
For CNE a close must be finite and positive, and volume finite and nonnegative.
Invalid values leave a gap for that requested cell, including on a warm read.
Unrequested and explicitly excluded cells do not need valid prices or volumes.
Provide a dedicated private cache directory and only documented (symbol, date)
exclusions such as pre-listing sessions and suspensions. Other gaps fail.
The current week is refreshed. CNE returns the lake revision ID with each row.
CNE exports can include other symbols in the same lake, so use an authorized
dedicated lake. No remote backfill is triggered.

Tiingo checks all mappings and requested dates before sending the first request.
Use distinct symbols and distinct provider tickers in a batch. Both providers
return retrospective data. A session date, including the CNE cache comparison
key at midnight UTC, does not establish when the close or an action was known.

## Frozen daily securities

Historical CNE daily and calendar revisions retain their original capability IDs.
Read them through a configured legacy adapter with the original expected record.
The retired `publish_daily_revision` and `publish_calendar_revision` helpers
reject new publications. Use `joseph-dal ingest` with `cnequity_daily_rows`
for `spot-bar` or `cnequity_calendar_rows` for `trading-calendar` and a
[verified static source](providers/cnequity/README.md). The new row providers
mark session labels with `availability_basis="assumed"` and omit `known_at`.
Existing pins and verified action terms retain their original evidence.

Use `verified_daily_terms(config)` to get listings, dated actions and the
admitted daily revision record together. Coverage applies to every selected
symbol for the record window, including symbols with no events. The provider
checks the external pin and action inventories before returning this tuple.
The two-value `daily_terms` interface remains available.

The static daily source includes a CNE lake export with the `daily_bars`, `instruments`,
`trading_calendar`, and `trading_status` datasets, a folder of archived
announcement pages, and two caller-supplied JSON files. The metadata file declares
`symbols` as logical-to-native identities, `halts`, `conversions`, an explicit
`price_tolerance`, and complete `coverage` declarations for halts and conversions.
The archive must contain a single distribution table with recognizable rows.
Unknown row formats reject publication even when the supplied inventory is empty.
The caller remains responsible for full page and date coverage.
Each coverage declaration names `start`, `end`, and `complete: true`. Each halt
contains `symbol` and `day`; each conversion also contains `split` and `round_up`.
The action inventory has a `symbols` object, with one entry for every declared
symbol containing `start`, `end`, `complete: true`, an archive path within `notices/`,
and complete `events` and `conversions` lists. Conversion entries contain `day`,
`split`, and `round_up` and must independently agree with the metadata. Every event
gives `record`, `ex`, `cash` per unit, and `payment`. The inventory must be prepared
independently of the archived pages and conversion metadata: an empty list
is an affirmative claim of checked coverage, not a default for missing evidence.

The CNE provider checks archived distributions against the inventory, previous
trading-session record dates, the supplied halts, conversions, listings, and every
expected daily bar before publishing. It also checks adjusted ex-event price moves
against the declared tolerance. Replay verifies both the revision and the caller's
independently retained expected record outside the revision directory; aliases of
the revision receipt are rejected. The caller is responsible for the provenance,
completeness, and authorization of source files and declarations. A retained record
only proves the bytes match that record. A missing action, status, or calendar source
must not be represented as an empty complete inventory.

The provider uses a fixed 15:00 Asia/Shanghai close as an offline replay assumption.
That timestamp is not evidence of actual historical receipt or publication time.
The declared static candidate scope and listing dates do not prove dynamic membership
changes or authorize selling halted holdings.

### Schema version and missing values

Row capabilities admit the current schema and its declared previous version. A previous-version
revision requires a compatible reader registered with `register_row_provider(previous_reader=...)`;
its recorded version remains in the revision provenance. Cached previous-version revisions are
reused within the same window. A configured previous reader uses the offline settings supplied
when that reader was registered. For published-only cache reuse, its per-revision boundary
method determines whether an older revision is eligible. Older versions are refused by name.

The registered `future-bar` amount metadata has explicit applicability rules for fields whose
`None` means not applicable. Other absent or `None` fields require a `missing` diagnostic;
a declaration alone does not establish an applicability rule. `missing` is a reserved row key; use
`row.get("missing") or []` when reading a row. For `future-bar`, an amount requires
`amount_basis`; an estimate additionally requires the declared input list, estimator and version,
and `amount_exact=False`. An amount NaN is treated as missing and needs a diagnostic.

### Selection-only evidence

Selection-only original evidence has an experimental preparation interface.
Selection remains blocked until source authorization and the common admission context
are bound and verified; the complete daily-bar path is unchanged.
See [selection-only original evidence](docs/provider-contracts/daily-selection.md#selection-only-original-evidence)
for the source policy, time conventions, catalog binding, and replay requirements.
Catalog selection uses the complete verified roster independently of any outer
contract projection. For partial admission, select a covered catalog cell from
the admitted window before passing it to the selector.

### Batch catalog proofs

In strict local replay, each product and trading day in an `AdmitItem` has
its own cutoff. A roster proof names the admitted snapshot pin or the actual
revision covering that cell, including when the roster is explicitly empty.
A missing or ambiguous identity cannot produce a proof. Relative revision
paths use the request's `base_dir`.

### Ingesting rows and reading older layouts

For a shared Lake, use `joseph-dal-lake ROOT preflight request.json` to inspect
coverage, then [ingest missing cells](providers/lake/README.md#check-coverage-and-ingest-in-one-step)
with explicit source and target authorization.

`joseph-dal ingest --provider ID --capability ID --cells '[{"day":"2024-01-02","symbol":"EXAMPLE"}]'`
fetches the exact JSON array of dated cells and publishes one DAL-layout revision under
`dal-revisions/ID`. A `null` symbol names a non-symbol cell. `--cache` publishes to the
standard DAL provider cache and indexes the admitted revision. An explicit source
setting of `cache: false` conflicts with `--cache` and is rejected before fetching. The command verifies the
complete result through preflight; missing cells fail. Providers must be installed row
registrations. Layout selection belongs to DAL and no layout option is accepted.

`register_row_provider(..., covered_empty=callback)` optionally accepts an explicit empty-cell
attestation: `callback(requested_cells, fetched_rows)` returns the subset proved empty by the
provider's acquisition evidence. It must not infer emptiness merely from absent rows. DAL
rejects unrequested or populated cells, records the evidence in the revision's partition
manifest and verifies it on admission, including empty proofs in all partitions. Scoped row reads
reverify only the partitions they select. Without the callback absent cells remain gaps. This
option applies to file and in-memory admission. Alternatively, `fetch(cells)` may return
`RowFetchResult(rows, covered_empty=frozenset(...))` to return the attestation with the rows;
a plain iterable of rows remains valid. Multiple rows may share a coverage cell, including when
the row symbol differs from the coverage subject. The reserved `day` returned on a row is the
coverage cell's `datetime.date`; other string fields retain their original types. A row may carry
an aware `timestamp` (datetime
or ISO string); DAL orders events by that clock in UTC. Without it, DAL uses the cell-day start.
`known_at` remains availability evidence and is not the event clock. Row metadata and nested
field values use a receipt-bound encoded representation, including a distinct tagged NaN;
unsupported metadata types fail closed.
Row metadata and missing diagnostics are stored in each month partition, so scoped reads decode
only selected cells. Older revisions with revision-wide metadata remain readable in full; a scoped
subset is refused because it cannot satisfy bounded reading.

For already pinned layouts, `LegacyAdapter(adapter_id, provider_id, source, schema_version,
capability_id, coverage, decode, receipt_name="receipt.json")` and
`register_legacy_adapter(adapter)` construct a read-only file registration. `coverage` receives
an `AdmittedRevision` and returns `Coverage`; `decode` receives that revision and a frozen set
of requested cells and yields `(CoverageCell, UTC datetime, row)` triples for that scope. Read
only through the admitted revision's verified methods. The caller supplies the complete trusted
`expected_record` to preflight, which verifies all receipt files before either callback. The
manifest records `legacy_adapter: {"id": adapter_id}`; replay requires the same adapter identity.
Optional `covered_empty` and `closed_week_before_for_revision` callbacks receive the admitted
revision and return a frozen set of cells and a date, respectively. For partitioned revisions,
empty cells must also have a verified partition proof; legacy non-partition decoders attest them
from verified revision files. Callbacks are trusted local code, not a sandbox. The registration
cannot acquire or publish. The index-constituents reader also validates stored row dictionaries
as observation models before applying its existing scope and availability rules.

The [capability directory](docs/provider-contracts/capability-schemas.md) lists the
registry's canonical IDs and schema versions. `installed_support(registrations)` from
`joseph_dal.schemas` reports declarations from the supplied discovery result, including declared
minute intervals; it does not claim providers are installed in another environment. New
publications and requests use those IDs.
A `future-bar-minute` or `spot-bar-minute` `CoverageCell` requires a positive integer
`interval` in minutes; a row provider declares its `supported_intervals` on `RowProviderSpec`.
The provider returns the interval in each row so its `cell_key` can reproduce the requested
`CoverageCell`. One acquisition contains a single interval. The interval is part of coverage
and revision identity; unsupported values fail before fetch. Other capabilities reject it.
`spot-bar-minute` keeps the full exchange-qualified symbol as the instrument identity and adds
no asset-type dimension. New minute rows require an explicit timezone-aware availability
`timestamp` or `known_at`; when both are supplied, `timestamp` cannot precede `known_at`
or a supplied `bar_timestamp`. This does not change daily row timestamps or historical pins.
For `ingest`, include `interval` in each minute cell. Legacy adapters
retain the original receipt and map only a verified `contract-bars-5m` pin to `future-bar-minute`
or an `index-bars-5m` pin to `spot-bar-minute`, read-only at interval 5. A verified
`index-bar-minute` pin retains its recorded interval when read as `spot-bar-minute`.
A historical ID cannot be used to acquire new data.

Installed row sources may expose a `RowProviderFactory(provider_id, capability_id, create)`
in `DAL_PROVIDERS` and as the matching entry point. Its provider-owned `create` callable
accepts named source settings and returns a matching `RowProviderSpec`; it validates its own
settings and binds source identity before any fetch. Python callers pass typed objects through
`discover_batch_providers(..., schemas=default_registry(), provider_settings={"source": {...}})`.
Import `default_registry` from `joseph_dal.schemas`. File-backed specs can declare
`transports=("file",)`. Factory `rejected_environment_names` are checked before
binding settings. For ingest,
`--source-data source.json` reads JSON such as
`{"dal":{"providers":{"source":{"root":"/data/input","mapping":{"A":"B"}}}}}`.
The reserved `cache` setting belongs to DAL, and the spec retains its cache default. Factories
requiring admitted revisions, governed records, or verifier callables must receive those typed
objects from Python; JSON does not represent or validate those objects.

A row factory with a `credential_declaration` receives a host-owned lazy
`credentials()` callable. It uses the batch registry, explicit credentials and
controlled mode. The factory must defer lookup until acquisition, and may return
`credentials().auth_source.as_dict()` through the spec's `auth_source` hook.
The reserved argument cannot be supplied in source settings.

### Exporting a window to a durable lake

`joseph-dal export` admits one provider's by-date capability over a window into a lake
location that uses the cache layout, so large windows are fetched once and read back offline:

```sh
joseph-dal export --provider PROVIDER --capability spot-bar \
  --source-data source.json --start 2024-01-01 --end 2024-03-31 \
  --symbols EXAMPLE.S1,EXAMPLE.S2 --lake-dir /srv/lake
```

Flags mirror `ingest` for `--provider`, `--capability` and `--source-data`, and add required
`--start` and `--end` ISO dates plus `--symbols` (comma-separated), `--interval` (minutes) and
`--lake-dir`. `--symbols` is required for symbol-scoped shapes (catalog cells use scope IDs such
as `CFFEX.IF`) and rejected for day-only shapes such as `execution-costs`, which run with
`symbol=None`. Interval-scoped capabilities require a positive `--interval`.

Location resolution: `--lake-dir`, else `dal.lake_dir` in the source-data JSON, supplies the
default lake location; otherwise `resolve_cache_root()` is used. A provider's
`dal.providers.<id>.location` setting overrides the default for that provider and is resolved in
`select_preflight`'s provider-namespace block; `location` is a DAL setting and is not passed to
row-provider factories. Revisions and `receipt.json` live under
`<effective-location>/provider-<sha256(provider_id)>/` in the ordinary cache payload and receipt
layout. `<default-location>/export-manifest.json` lives under the default location and records
both the default and each provider's effective location.

Cells follow the capability's demand shape and the admitted trading calendar of the configured
`dal.sources["trading-calendar"]` providers (a non-empty priority list of provider IDs). The
calendar is admitted over all civil days in the window; decoded rows with `is_trading` true and
inside the window supply the trading days for every other capability, so non-trading days produce
no cells. Exporting `trading-calendar` itself keeps every civil day in the window with its
`is_trading` value. Calendar admission runs in its own `select_preflight` call and its
`source_counters` are recorded separately under `calendar_admission`, never folded into the
target capability's counters. Event-scoped, snapshot-only, authority-receipt and non-by-date
capabilities, missing symbols for symbol-scoped shapes, invalid intervals, a missing
`trading-calendar` source and providers without a calendar capability are all refused before any
data access. Every participating provider — target and configured calendar sources alike — must
resolve to `cache: true`, and the requested interval must be in the target's declared
`supported_intervals` when non-empty; all of these are also refused before any calendar call.

The window is split into calendar-month chunks and processed in order; months with no cells are
skipped. Each chunk calls `select_preflight` with `local_first` against the lake location, an
isolated temporary work directory and `persist_manifest=False`. Covered closed-week cells are
discovered by receipt with zero dispatches, gaps alone are dispatched and published, and
current-week cells follow ordinary `local_first` behavior (re-fetched each run). A failing chunk
stops the run, records its failure status and keeps completed chunks in the manifest; re-running
the same command completes the remaining chunks and updates closed-week chunks with zero-attempt
results. Once two conflicting versions for one cell both fall before the closed-week boundary,
export fails with the existing overlap-conflict diagnostic naming both revisions before any
fetch for that chunk; it never picks a newer version automatically. A provider identity change
makes old chunks non-covering: they are fetched and published under the new identity side by side
and old revision directories are left in place.

Every revision referenced by the export manifest — cache hits from ordinary cache runs as well
as newly published lake revisions — receives a `.dal-protected` marker file beside its receipt.
`maintain_cache_root` in any process skips protected revisions, so later cache maintenance
(idle age or size limit) never evicts exported revisions. Lake runs pass `maintain=False` through
`select_preflight` and `_BatchSource` so lake roots skip both the startup/maintenance sweeps and
new `.dal-managed.json` ownership marking; `maintain=False` alone does not protect cache-hit
revisions, which is why the durable marker is required. `.dal-protected` is host maintenance
metadata like `.dal-access`, not part of the payload and receipt file set.

`export-manifest.json` is rewritten atomically after each chunk and merges chunks by `(window.start,
window.end)`. If the file already exists, its provider, capability, full window start/end, symbols,
interval and effective location must match the current request; any mismatch is refused before data
access rather than mixed or overwritten. Each run regenerates expected chunk windows from the
current admitted calendar (months with no current cells are not expected and carry no stale
entries), persists an initial top-level `status: "incomplete"` manifest with an `expected_chunks`
list before admission, updates it as chunks complete, and only flips to `status: "complete"` in
one final atomic write after every expected chunk succeeds. An all-non-trading target window
therefore writes a `complete` manifest with `chunks: []`. An interruption or failure leaves
`status: "incomplete"` on disk (completed chunks kept for inspection, and a failed chunk entry
recording its failure). `read_export` refuses any manifest whose top-level status is not
`complete` or whose chunks do not cover every expected chunk with `status: "success"`, so partial
results or superseded chunks are never replayed as complete. Failed chunk `source_counters` keep
the measured attempts, outcomes and client constructions attached to the failure's preflight
manifest without double counting; if an exception carries no counter observation, the fallback
sets `measured: false` rather than claiming a measured zero. A failed calendar admission
likewise persists `calendar_admission` with `status: "failure"`, `error` and its measured
`source_counters` while leaving the run `incomplete` with no target chunks. Each successful chunk stores its `window`, `cells`, `status`, `source`, `schema_version`,
`capability_id`, the successful preflight's `demand` and `revisions` entries (`root`, `record`,
`scope`), and `source_counters`. Resumed closed-week chunks show `attempts: 0`, `dispatches: 0`
and `measured: true`. DAL's own dispatch counts stay in `host_counters`
(`dispatch_attempts`/`dispatch_successes`) and are never reported as provider calls; transport
attempts reported by the provider appear in `source_counters`.

Read back offline by replaying each saved chunk manifest with `manifest=` under `strict_local`
and no cache directory, for example with `joseph_dal.export.read_export(manifest, providers)` or
directly:

```python
from datetime import date
from joseph_dal import select_preflight

for chunk in manifest["chunks"]:
    demand = [
        CoverageCell(c["capability_id"], date.fromisoformat(c["day"]), c["symbol"], c.get("interval"))
        for c in chunk["demand"]
    ]
    _, result = select_preflight(
        demand,
        [manifest["provider"]],
        providers,
        work_dir=work,
        manifest=chunk,
        read_policy="strict_local",
        persist_manifest=False,
    )
```

Replaying the saved `scope` bindings ensures each revision serves exactly the cells it was
admitted for; passing bare revision roots can assign cells to the wrong revision when one chunk
contains two versions. Offline replay constructs no live client and returns rows equal to the
exported rows.

### Reloading revisions through the vendor-neutral local reader

`joseph_dal.file_reader` builds published-only, file-only registrations from a complete,
nonempty export manifest or one same-layout revision directory. It uses the current registered
schema and the existing partitioned row decoder; no vendor provider, credentials or network
client is involved. Acquisition always refuses. `open_export` defaults its local provider ID to
the manifest's provider. `open_revision` requires a caller-assigned local provider ID and keeps
the receipt's original `source` unchanged.

```python
from contextlib import closing
from joseph_dal.file_reader import load_local_readers, open_export, open_revision

stream = open_export("/srv/lake/export-manifest.json")
with closing(stream):
    while (timestamp := stream.peek()) is not None:
        event = stream.next()
        # Consume the UTC timestamp and unchanged event payload.

revision_stream = open_revision("/srv/lake/revision", provider_id="local-replay")
readers = load_local_readers(
    {"z-local": "/srv/lake/export-manifest.json", "a-local": "/srv/lake/revision"},
    provider_order=["z-local", "a-local"],
)
```

`load_local_readers` returns registrations in the explicitly configured order, or alphabetically
by caller-assigned local provider ID when no order is supplied. Duplicate, missing and unknown
order entries are rejected. Direct reads accept an optional timezone-aware `cutoff`; event-scoped
capabilities such as `corporate-action` require it and pass it to `open_stream`.

The local reader preserves saved revision scopes and exposes the existing `Stream.peek()` /
`next()` interface without reshaping events. Contract and universe selection, roll choices and
Mini observer scheduling remain with the caller and their owning modules.


Row publication directories distinguish the source identity, capability, schema
version, boundary and rows. Equal values from different source configurations
can coexist. Historical revisions are replayed only from explicit pins.
The receipt binds the supplied field names. A cached revision is reusable only
when it contains every requested field. Older revisions use their Parquet
column names for this check.

### Intraday opening terms

For a fixed, strict-local research catalog request with explicit physical members
and receipt-backed execution terms,
only a proved leg can consume an applicable fee and margin schedule recorded after
its cutoff. The reader keeps the recorded event time and emits
`research_execution_terms_clock_assumed`. This assumption cannot establish
historical availability. Missing, contradictory or duplicate economics fail.
Ordinary requests and snapshot verification retain their point-in-time checks.

Before publication of a session's research receipt, an explicit previous session
can support a positive contract proof only from the adjacent covered catalog.
The effective previous session must agree for the catalog and execution terms;
capability-specific values override the global value and conflicts fail.
The listing and maturity dates must cover the execution day and all source
clocks must be visible at the requested cutoff. This does not grant access to
the unpublished roster or override a visible exclusion.

`execution-terms` accepts optional `intraday_open_rate` (fraction of notional)
and `intraday_open_fixed_per_lot` (currency per lot). Each has its own visibility
clock. A provider may omit both from its projection. Providers declaring them
must report unavailable values in `missing`. Zero is a value. No fee is inferred.

### Single-source preparation and request limits

Use `joseph_dal.preparation.resolve_profile(request)` before grouped admission to
restrict each capability to the first configured provider. Different capabilities
can have different providers. For an authorized alternative, pass explicit
`selections` and a separately approved `allowed` mapping. Recompute the full
window, configuration identity, budget and pins. Never fill an individual cell
from a second provider. Unresolved dependencies remain gaps. The ordinary
priority API retains its existing behavior.

`joseph_dal.preflight.plan_preflight` checks explicitly supplied file revisions
through trusted local callbacks. It neither discovers live sources nor authorizes
acquisition. Read `manifest["offline_plan"]` for estimates and unknowns. Use
existing local discovery for eligible closed-week coverage. For durable replay
retain the original revision roots and convert each complete successful manifest
with `role_from_preflight_manifest`. Use `write_bundle_manifest` on a fresh path
and keep its external digest. Replay each canonical role with exactly one
configured provider. Preserve original acquisition times when available and
label missing history unknown. An assumed publication time for ordinary bar
research cannot override known later availability or prove historical release.

For a reviewed request-count-only transport, provision one
`joseph_dal.budget.Authorization` per grant with source limits and scopes from
`TransportBudget.scope_for(provider_id, cells, requests, revision)`. The execution owner must fix a
single protected ledger directory and immutable grant identity across all
batches, replans and processes. Call `BudgetLedger.create(path, authorization)`
once, then reopen with `BudgetLedger(path, authorization)`. Never recreate lost
state. The file and its checkpoint require local cross-process locking, durable
sync and protection against deletion or joint rollback. Refuse execution when
these guarantees, exact scopes or any additional cost limits cannot be enforced.

Pass the same `TransportBudget(ledger, source, provider_id, cells, requests, revision)` object in
`provider_settings[provider_id]["transport_budget"]` at discovery and preflight.
Build the approved set of physical requests with `TransportBudget.request_key(endpoint, payload)`
including authentication (null payload) and any extra history window. Never include secrets.
Pass `trusted_budget_factories={provider_id: (reviewed_factory, revision)}` to
`discover_batch_providers` from an independent, version-verified registration.
An unverified factory or unknown page must stop before transmission.
Use only audited factories that surround every physical attempt, including
authentication, pagination and retries, with `with transport_budget.attempt(endpoint, payload):`.
Do not construct external sessions for restricted work. Unsupported paths,
including unmetered exports, must stay offline. The ledger summary separates
reserved, finished, pending and remaining counts. Finished attempts do not prove a physical send. Uncertain attempts remain
charged. Source counters are separate evidence and unmeasured counts cannot
establish zero traffic. See the Lake provider README for explicit target grants.

### Dataset commands

An operator can install a trusted dataset distribution and register its
`joseph_dal.datasets` entry point in the environment's
`etc/joseph-dal/datasets.json`. Each key is a dataset name. Its value must
match the installed entry point's `entry` (module and factory), `distribution`
and `version`. Keep the environment and registry under deployment control.
The registry identifies trusted code and does not sandbox it. A demand file
cannot select a Python module.

Use `joseph-dal capabilities --dataset NAME` to inspect declarations.
Use `joseph-dal inventory --dataset NAME --config FILE --root ROOT` to
inspect local inputs. Preview with `joseph-dal sync full --dataset NAME
--config FILE --root ROOT` or replace `full` with `update`. Drivers define
supported sources, cohorts, date windows, limits and evidence requirements.
For legacy datasets, the commands `joseph-dal pull all` and `joseph-dal pull update`
accept the same options and defaults as `sync full` and `sync update`.

**Data use.** Check each provider's terms for collection, storage, display
and redistribution rights. Public code and free access grant no additional
data rights. Keep personal, noncommercial research data in an owner-only
Lake. Do not share those records, receipts or credentials in repositories,
shared datasets or customer-facing reports.

`all` means the configured scope of the selected dataset. Sources, dates
and request limits remain subject to the active profile.
The default source is `all` and cohort is `pilot`. Review the returned
plan and pass both `--live --plan-digest SHA256` on the same sync command
only when authorized. The host recomputes the plan before execution.
A successful preview can report blocked work. Exit 2 on an executed plan
indicates incomplete delivery. See the result and driver receipts for details.

## Offline ETF observations

Install the Lake, CNE and AKShare workspace packages. Register the following
entry alongside other enabled datasets in the installation's
`etc/joseph-dal/datasets.json`:

```json
{"etf-local":{"entry":"joseph_dal_lake.etf_sync:Driver","distribution":"joseph-dal-lake","version":"0.1.14"}}
```

To enable short sync commands, install a separate
`etc/joseph-dal/sync-defaults.json` with absolute operator-owned paths:

```json
{"dataset":"etf-local","config":"/srv/data/etf.json","root":"/srv/data/lake"}
```

Explicit `--dataset` still requires both `--config` and `--root`. A profile
contains up to twenty unique ETF symbols, the verified trading dates within
an inclusive calendar window, and authorized local input paths. Example:

```json
{
  "symbols":["510050.SH","159901.SZ"],
  "days":["2025-01-02","2025-01-03"],
  "calendar_start":"2025-01-02",
  "calendar_end":"2025-01-03",
  "cne_roots":["/srv/data/preserved/etf_daily_inputs"],
  "ak_ledger":"/srv/data/receipts/ledger.sqlite3"
}
```

For preserved CNE inputs, set `"calendar_verification": "cne-preserved"` to check
the entire configured date list against the preserved calendar before applying.
This does not establish historical availability. With no verification setting,
the operator must verify the date list and extend it before requesting a
later window. Missing dates inside the configured range are treated as closed.
With no dates supplied, the window starts one calendar year before the
Shanghai run date and ends yesterday before 15:05 or today thereafter.
For a frozen calendar, pass explicit dates on both preview and apply.

```sh
joseph-dal sync full --start 2025-01-02 --end 2025-01-03
joseph-dal sync update --start 2025-01-02 --end 2025-01-03
```

Inspect the preview, then run the complete POSIX command on its last line.
It repeats the preview with the matching
`--live --plan-digest SHA256` arguments. Only the etf-local profile is
described here. Applying this profile writes directly to native Lake snapshots
without upstream requests. Use `--json` for per-key gaps and source coverage.
Use `--source cne` or `--source akshare` to select one adapter. By default
CNE is preferred, and a missing bar or absent amount permits an AKShare
receipt for that key. An AKShare bar stays in its own leaf.

CNE consumes preserved native etf_daily_inputs revisions with a sibling
preservation.json file containing files_sha256. The AKShare reader accepts
only compatible sealed unadjusted ETF daily receipts in the read-only request
ledger. A missing ledger contributes no observations. Neither reader downloads
data. Retain the input materials and verify rights before importing.

Full rechecks available source rows for the window. Update checks missing
source keys throughout the window and reuses previous observations. Neither
overwrites a changed existing key. Reconcile conflicting revisions separately.
Each source/exchange commits independently. Exit 2 means gaps remain or a
leaf failed. Inspect each status and pin before retrying with a fresh preview.
After interruption a retry checks the current pin, publication intent and
registration and can repair a missing registration or index without republishing.

The native paths are `daily-observations-{cne,akshare}/CN/{SSE,SZSE}/customized-data`.
Use `joseph_dal_lake.observations.read(root, source, exchange, pin)` for
pinned replay. The raw payload retains source values, optional amount,
receipt time and revision. These leaves do not assert trade eligibility,
verified units, historical visibility or research readiness. The Lake metadata
index and input request ledger do not serve as the bar store.

### Local market discovery

An installer can enable local discovery in a separate environment. The host
reads `etc/joseph-dal/discovery.json` under that environment's prefix. Keep
this policy under operator control. It binds the absolute TOML path, allowed
purposes, markets, maximum window, local inputs, dependency destination and
exact distribution, version and entry for each `joseph_dal.discovery` plugin.
The directory adapter requires a local DuckDB installation (tested with
2.0.1 on Python 3.12). Use a private, stable, read-only source snapshot.
The operator must check rights before storing data. Keep personal research
observations private. Never distribute them or use adjusted prices as fills.

Use `config show` to locate the demand file. A minimal example follows.

```toml
version = 1
[[demand]]
id = "cn-etf"
enabled = true
asset = "etf"
market = "CN"
exchanges = ["SSE", "SZSE"]
timezone = "Asia/Shanghai"
frequency = "1d"
fields = ["open","high","low","close","volume","amount"]
adjustment = "raw"
universe = "all"
sources = ["cne", "akshare"]
purpose = "research"
```

```sh
joseph-dal config validate
joseph-dal plugin capabilities
joseph-dal calendar status --start 2010-01-01 --end 2026-12-29
joseph-dal universe show --asset etf --json
joseph-dal pull all --discover
joseph-dal pull etf --source cne --preview
joseph-dal pull update --discover
joseph-dal lake gaps --json
joseph-dal calendar update --start 2025-12-30 --end 2026-12-29
```

With this sample TOML, only `calendar update` can write. Review the emitted command
before applying it. It stores local calendar and current directory observations
in versioned Lake leaves, rechecks the input and publishes a collection receipt.
Use explicit dates to resume across days. After interruption preview again
and use the new digest. Conflicting calendar changes require reconciliation.
Missing days block dependency import. Data requests remain disabled.
Re-preview after updating dependencies. A zero exit on a query indicates
successful inspection. Inspect `complete`, `ready` and `operation` separately.

With `discover_default` enabled in the installation policy, plain `pull all`
and `pull update` use discovery. Explicit legacy datasets still use the original
driver. Without this policy keep the existing fixed dataset commands.
Default dates span the local run date minus one calendar year through today.
Source selection narrows bars only. Calendar and directory inputs have
independent bindings. The local directory reports current candidates.
Unknown historical membership yields a null expected count. A strict
`--as-of` requires independently verified clocks. Index and futures selections
require their own enabled demands and bindings. No assumption of shared
sessions, constituent coverage or physical contract coverage is made.

### Import local observations

The installation must explicitly enable both `discover_default` and
`auto_local`. A demand can opt in with a list such as
`local_imports = ["preserved-etf"]` inside its TOML table. Each name must
match an installation binding. Review the active configuration and the
separate source purposes and price conventions before applying.

```sh
joseph-dal config show
joseph-dal plugin capabilities
joseph-dal pull all --preview
joseph-dal pull all
joseph-dal pull update
```

In this profile, bare pulls import the available local rows directly.
Use `--preview` or `--discover` for read-only inspection. **Adding
`--json` only changes the output format.** Use `--source` to select
a single binding source. Both modes check the entire selected window,
including earlier gaps, and append new cells to each source and exchange
independently. They never call a vendor. The operator may also disable a
binding by removing its name from the demand. Restoring the previous
installation preserves legacy dataset routing.

Inspect `observations` per leaf. The readback total counts source rows
and can include overlapping dates. Missing amounts remain missing.
Adjusted private samples do not satisfy raw bar demand. No market-wide
delivery is issued. Exit 2 indicates incomplete market coverage even
when the local import succeeded. Exit 1 indicates an error. Earlier
leaves may have been retained. Inspect the preview and rerun with the
same dates after resolving the error. Conflicting revisions require
separate reconciliation. Keep all personal observations in their
authorized private Lake. Never redistribute them or use them as fills.

### Acquire observations from a free online source

With an online profile enabled, **both bare pull commands can send real
requests and write to the Lake**. The operator must enable the source
and its free access in the installation policy. The demand must name
the same approved binding in both `local_imports` and `online_imports`.
Removing `online_imports` restores local operation. An installed
`pull_window` pair fixes the default start and end for repeat runs.

```sh
joseph-dal pull all --preview --json
joseph-dal pull all --max-requests 1
joseph-dal pull update --offline
```

Preview makes no requests or writes. JSON alone still executes.
Offline mode can import sealed responses after an interruption.
A run checks the source budget, waits for rate limits and verifies each
new batch in the Lake before requesting another. The lower of the
installed cap and remaining allowance applies. Rerun after quota renewal.
Inspect missing receipt rows or unresolved requests before resuming.
Exit 2 can accompany successful imports while overall coverage is partial.
Respect the provider's usage terms. Personal adjusted observations stay
private for noncommercial research and cannot be redistributed or used
as execution prices.

### Discover the ETF observation scope

An installation can set `calendar_window` to true with one matching
directory binding and no fixed `pull_window`. Bare pulls then use the
earliest local calendar date through yesterday in the market timezone.
Explicit dates override those defaults. The online adapter must implement
directory discovery too. Check the reported candidate count, effective
dates and missing listing dates with `joseph-dal pull all --preview`.
The private observation adapter prioritizes recent gaps across instruments.
Where a listing date is unknown it starts at the directory observation date.
Current directory coverage cannot prove historical delisting coverage.

### Select a profile per invocation

```sh
joseph-dal config show --config ./funds.toml
joseph-dal pull all --config ./funds.toml --preview
joseph-dal pull all --config ./funds.toml
joseph-dal pull update --config ./funds.toml
```

Pull logs the active TOML path to stderr before planning, including when
using the installed default. JSON stays on stdout.
A TOML path selects demand for this run. The resume command retains
its absolute path. Omit it to use the installed default. Include each
selected import provider in `sources` and remove unrelated imports.
The file cannot enable a missing adapter, grant network rights or change
a Lake destination. Use `joseph-dal plugin capabilities` to check bindings.
Legacy JSON profiles continue to use dataset routing.

### Provider-specific ETF observation imports

Select one installed profile using `pull all --config PATH` or
`pull update --config PATH`. Inspect `--preview --json` first. A managed
source can plan gaps and replay local material with zero network allowance.
Check `online.access`, `online.planned` and `online.needed`. The demand file
does not confer download or storage rights. Live collection requires a
matching installation grant, transport, account budget and authorization.
A pending call blocks additional requests until reconciled. Local archives
and new receipts must agree for every overlapping key. Native observations
remain isolated by source and cannot establish execution eligibility,
adjustment semantics or historical publication time. Never redistribute
restricted data. Exit 2 denotes incomplete market coverage.

### Installed pull drivers

An installation can bind a dedicated, single-demand TOML profile to an exact
`joseph_dal.discovery` entry point through `pull_drivers`. The installation
pins the normalized demand digest, earliest allowed date and apply permission.
A user TOML cannot select executable code. Use `joseph-dal config validate
--config PATH` and `joseph-dal pull all --config PATH --preview` first.
With apply enabled, `pull all` and `pull update` run the driver for the
configured window through the latest verified session up to local yesterday. Both dates can
be overridden within bounds. For these drivers `--offline`, `--discover`
and `--preview` only inspect local coverage. Unsupported request limits and
point-in-time overrides fail closed. Coverage does not certify strategy readiness.

A deployment can set per-import date bounds in `profile_windows` using
an inclusive pair of ISO dates. A bounded profile must be selected alone.
Omitting dates reuses its approved interval even across midnight. Explicit
dates cannot expand the bounds. A driver with an `apply_with_local` hook
can hold the same account lock across local import and remote acquisition.
Interactive progress is driver specific. Use `--preview --json` to inspect
the selected source, approved window and any pause reason before applying.

For bounded imports, `--offline` is read-only and skips local publication.

### Optional composed pull profiles

See [the operator guide](docs/composed-pull.md) for ordered v2 datasets,
read-only inspection, explicit migration, role admission and recovery.
The synthetic examples require compatible installed adapters.

### Research settlement estimates

An authorized research preparation may use
`joseph_dal.research_settlement.decide` for a daily futures settlement.
The caller verifies the expected contract, day, original evidence digest,
permission, clocks and matching native price basis first. The explicit policy
accepts an eligible positive settlement before considering the same report's
close for a documented missing or zero settlement. Keep each decision with
its estimated flag and identity. Never modify the source snapshot. Use
`reconcile` only for the matching next trading session from a verified calendar.
It returns a warning on a visible discrepancy and never changes a booking.

When preparing a separate local research snapshot, retain the original
close, use the decision price for the research settlement, and carry
`settlement_estimated`, `settlement_basis` and `settlement_evidence` on
each estimated row. Keep its independently pinned bundle and decision
receipts together. Only the authorized research runner may enter
`joseph_dal.research_read_guard.research_close_context` with those
paths and their expected SHA-256 digests. The scope covers marked
future-bar rows read through the Lake snapshot reader, including warm
reads. The digests identify the files and do not establish authority.
Do not mix strict requests with this scope or distribute the derived
snapshot to old readers, raw revision readers or independent consumers.

### Exact row timestamps

Declared payload fields and row metadata encode exact UTC epoch nanoseconds as a decimal
string in the `utc-epoch-nanosecond-decimal-v1` tag. This preserves all digits through
JSON readers that use binary floating-point numbers. DAL continues to read existing
integer-tagged nanosecond records and existing microsecond datetime records.
The ordinary partition event clock, top-level availability clock and catalog
completeness clock require microsecond precision on write and replay. This also applies
to catalog evidence times, including the optional fetch time. Use built-in datetimes for
microsecond clocks. Other datetime subclasses are rejected unless they are the API's
exact clock type in a tagged payload field or metadata.
Tick scheduling uses its source-specific exact clock contract.
Readers without the decimal tag reject revisions using it. Keep the compatible
reader and the original revision together when rolling back.
