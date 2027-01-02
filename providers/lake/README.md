# Local snapshot reader

Install `joseph-dal-lake` alongside its matching DAL host. Each
`joseph_dal.providers` entry is a file-only batch factory. Select only the
needed entries and pass a root path string and an externally pinned
manifest SHA-256 for each. One entry spans both sides of a source cutover.

Lake also supports the DAL 0.4.12 snapshot reader without the optional
`populate_cache` keyword. Rebuilding with that reader retains its normal
cache behavior and verifies the same inputs. Publication checks the reader
signature before advancing `CURRENT`. Reader errors propagate without retry.

```python
from joseph_dal.batch import select_preflight
from joseph_dal.export import discover_export_providers

name = "lake_spot_bar"
providers = discover_export_providers(
    [name], provider_settings={name: {"root": str(root), "pin": pin}}
)
_, prepared = select_preflight(demand, [name], providers, work_dir=work, cache_dir=cache)
_, replay = select_preflight(
    demand,
    [name],
    providers,
    work_dir=replay_work,
    manifest=prepared.manifest,
    read_policy="strict_local",
)
```

Other entries are `lake_spot_bar_minute`, `lake_future_bar`,
`lake_future_bar_minute`, `lake_future_contract_catalog`,
`lake_execution_terms` and `lake_trading_calendar`. Use a single field layout
and interval per pin. The default reader retains legacy schema support.
For version 2 daily futures and catalogs or version 1 execution terms
use explicit batch registration with the matching registry and factory
settings. For example, given a pinned terms snapshot, register it with

```python
import joseph_dal_lake
from joseph_dal.batch import discover_batch_providers
from joseph_dal.schemas import default_registry

name = "lake_execution_terms"
providers = discover_batch_providers(
    [joseph_dal_lake],
    provider_ids={name},
    schemas=default_registry(),
    provider_settings={name: {"root": str(root), "pin": pin}},
)
```

The plugin never falls back to a live source. A missing pin, conflicting layout,
invalid partition or out-of-scope fetch fails closed.

The plugin has no cache. Every fetch validates the pinned snapshot.
The DAL host requires its normal file preparation cache. Keep the
host's cache and work directories outside the source lake. The host
can reuse prepared revisions under the same pin and strict replay
reads those revisions. The source identity includes the pin. Original
source, acquisition time and revision remain in the row metadata.
This reader confers no exception to governed admission checks.

## Shared local lake directory

`joseph_dal_lake.LakeLibrary` manages one local lake root that several offline
strategies can read concurrently while at most one local writer publishes.
The lake directory holds data and metadata only (never migration scripts).

Layout is `<source-family>/<market>/<exchange>/<capability>[/<interval>m]`:

- `feed_a/CN/CFFEX/future-bar-minute/5m` (minute dataset with interval 5)
- `feed_b/CN/SSE/spot-bar` (daily dataset, no interval segment)

Each leaf is a standard DAL snapshot root (`LakePin.root`) with its own
`.publish.lock`, `CURRENT`, parent digest and `objects/` store. A leaf binds
exactly one receipt `source`: `cutover.history == cutover.increment == source`,
every chunk and receipt `record.source` equals it, and every row `data_provider`
equals it. Cross-source mixing inside one leaf is rejected. Exchange is recorded
in the registration. Fixed-source reads use a specific pin and never substitute
another source.

```python
from datetime import date
from pathlib import Path

from joseph_dal.lake_snapshot import read_snapshot
from joseph_dal_lake import LakeLibrary

lib = LakeLibrary(Path("local-lake"))

# Incremental publication from LakeExport batches (default native_download).
# export_window must write each batch to its own staging subdirectory inside
# the leaf, e.g. lake_dir=leaf / "_staging" / batch_id. Objects already staged
# in leaf/objects/ are reused on retries. parent defaults to current CURRENT.
reg = lib.publish("feed_a", "CN", "CFFEX", exports, demand, cutover=cutover)

# Or register an existing leaf directory (default legacy_import), pinned to
# CURRENT unless pin=... is given. Leaf files are left unchanged.
reg = lib.register_leaf(
    "feed_b/CN/SSE/spot-bar",
    source_family="feed_b",
    market="CN",
    exchange="SSE",
    acquisition_origin="legacy_import",
)

found = lib.discover(
    market="CN",
    exchange="SSE",
    capability="spot-bar",
    start_day=date(2024, 1, 1),
    end_day=date(2024, 12, 31),
)
for item in found:
    pin = item.pin  # immutable snapshot digest
    lake_pin = item.lake_pin()  # LakePin(root, digest, scope)
    rows = read_snapshot(item.root, item.pin, cells)  # full offline validation
    # Batch factories keep working with {"root": str(item.root), "pin": item.pin}
```

### Locks, registrations, index and failure recovery

- The library root holds `.writer.lock` with a nonblocking exclusive `flock`.
  A competing writer (`publish`, `register_leaf`, `rebuild_index` or an explicit
  `writer_lock()` block) fails immediately with `LakeLockError`. The writer
  re-checks parent and contents inside the lock; staging and validation finish
  before a short SQLite transaction updates the index.
- Each pin has an immutable registration record at
  `.lake-meta/registrations/<leaf-path>/<pin>.json` recording exact `source`,
  `source_family`, `market`, `exchange`, `capability`, `interval`, `parent`,
  `acquisition_origin` (`legacy_import` or `native_download`), original
  `fetched_at` range and a separate `imported_at` timestamp. Re-registering an
  identical record is idempotent and keeps the first `imported_at`; a different
  record for the same pin is rejected. Original `fetched_at` is never replaced
  with the import time, and missing original `fetched_at` fails closed.
- The SQLite WAL index is `.lake-meta/index.sqlite3`, with coverage rows by
  date and symbol and lookups by market, exact source, capability, interval,
  exchange and `acquisition_origin`. It is derived metadata, not data proof:
  pins without a completed registration are never discoverable, even if
  `CURRENT` or `<pin>.json` already exists after an interrupted publish. Index
  rows are cross-checked against the on-disk registration and manifest digest,
  and returned `scope` is read from the digest-verified manifest.
- `discover()` is read-only: it never takes `.writer.lock` and never writes or
  unlinks the index. It closes its SQLite read transaction before checking any
  manifest or market data. When the index is missing, corrupt or incomplete,
  including while another writer holds `.writer.lock`, `discover()` recovers
  read-only from verified registration files whose source, capability and
  interval match the pinned manifest cutover. Writers update a healthy index
  in short upsert transactions; a rebuild commits schema, rows, `user_version`
  and completion marker in one transaction (`rebuild_index()` rebuilds
  explicitly). Rebuild still verifies all registered snapshots, including
  historical pins. On a cold rebuild, verification consumes the decoded rows
  directly without warming the replay cache. Budget for a cold first read
  after recovery. Symlinks in metadata, registration, index, lock or leaf paths
  are rejected before writes and never followed on reads. Readers holding an
  old pin keep reproducing the old snapshot after `CURRENT` advances.

Explicit rebuilds use `backend="auto"` by default. With one compatible installed
native plugin they use its verifier, otherwise they use Python. Absence is silent.
A failed compatibility probe or multiple candidates produce a RuntimeWarning
before Python verification. Force `backend="python"` to skip discovery entirely,
or `backend="native"` to require the plugin. The CLI accepts the same choices
with `--backend`. The result remains an integer (CLI JSON field `indexed`).
Automatic index recovery, incremental writes and reads do not probe plugins.
Once selected, executor startup, verification and worker failures propagate
without a second attempt. A native verifier may use the ordinary decoder for
unsupported partitions.

Install only trusted plugins. A single entry point named `native` in group
`joseph_dal_lake.rebuild` must expose a factory accepting API version 1. It
checks compatibility before receiving data and returns two callables. The
first accepts the worker count and creates an isolated executor supporting
the concurrent.futures context and submit protocol, including one-worker
and interactive use. The second verifies a library root and registration path
and returns a complete Registration with the same semantics as Python.
The host controls enumeration, ordering, writer exclusion and publication.

For a large explicit rebuild, pass `--workers 12` to `rebuild-index` or use
`lib.rebuild_index(workers=12)`. Choose 1–32 according to available cores and
memory. The default is 1, including automatic recovery. With multiple workers,
each spawned interpreter verifies complete registrations independently and
uses its own memory. Only the parent holds the writer lock and updates SQLite,
in sorted registration order after all workers succeed. A verification error
or worker crash aborts before index publication. In Python, start parallel
rebuilds from an importable script guarded by `if __name__ == "__main__":`.
Use the CLI or one worker in interactive environments.

Migration CLI (packaged in Lake, no scripts added to storage):

```sh
joseph-dal-lake ROOT register-leaf feed_b/CN/SSE/spot-bar \
  --source-family feed_b --market CN --exchange SSE
joseph-dal-lake ROOT discover --market CN --capability spot-bar
joseph-dal-lake ROOT rebuild-index
```

### Check coverage and ingest in one step

Use the [request format below](#explicit-backfill) with an existing library root.
Configure the provider and trading calendar for export. Preview the exact target
and the missing date and symbol batches before granting write access.

```sh
joseph-dal-lake ROOT preflight request.json
joseph-dal-lake ROOT ingest request.json --authorize-acquisition \
  --authorize-target ROOT/feed_a/CN/SSE/spot-bar
```

Preflight reads the local snapshot without acquiring data or writing the library.
Both commands print JSON with `target`, `pin` and `missing`. Exit 0 means covered,
2 with a JSON report means gaps remain, and 1 indicates a request, permission or
data error. A covered request reuses its pin without calling the provider.
Ingest plans again, fills only missing cells and applies the same publication
checks as explicit backfill. An assumed close time cannot replace proven
`known_at` for a bar. Use the two-step workflow below to approve a pinned plan.
Neither workflow enforces acquisition budgets.

When upgrading, install the host and Lake provider together. Requests without
a fixed calendar work with host 0.4.12. Upgrade to a host whose export API supports fixed calendars
before supplying `fixed_calendar`. Preflight rejects unsupported calendar
bindings before contacting providers or changing the active snapshot.

### Explicit backfill

Backfill plans a single leaf from a JSON request. Create the library root first.
The request declares the exact cells (including capability, ISO day, symbol and
interval), provider ID, exact receipt source, leaf coordinates and layout. It
also supplies the normal `dal.providers` and `dal.sources` configuration used by
`joseph-dal export`. Request files and printed plans must not contain secrets;
configure credentials through the provider's environment instead.

```json
{
  "source_family": "feed_a", "market": "CN", "exchange": "SSE",
  "source": "feed_a-v1", "provider": "feed_a", "capability": "spot-bar",
  "cells": [
    {"capability_id": "spot-bar", "day": "2024-01-02", "symbol": "AAA", "interval": null},
    {"capability_id": "spot-bar", "day": "2024-02-01", "symbol": "AAA", "interval": null}
  ],
  "timezone": "UTC", "units": "fraction", "transform": "v1",
  "symbol_mapping": "identity",
  "dal": {"sources": {"trading-calendar": ["calendar_provider"]}}
}
```

Use layout values matching the provider's actual data; minute data also needs
`interval` and `session_open`. Optional `source_units` and `instrument_kind` are
passed through. Add any required provider settings and calendar source to `dal`.

```sh
joseph-dal-lake ROOT backfill-plan request.json > plan.json
joseph-dal-lake ROOT backfill-execute plan.json --strict-local
joseph-dal-lake ROOT backfill-execute plan.json --authorize-acquisition \
  --authorize-target ROOT/feed_a/CN/SSE/spot-bar
```

Missing files, malformed JSON and invalid top-level input objects produce a command-prefixed diagnostic on stderr and exit code 1. Success writes JSON to stdout.

Planning reads and verifies the current parent and returns a stable plan with its
pin and missing cells. Each batch groups identical symbol rosters on consecutive
calendar days within one month; different rosters and date gaps split batches.
It never expands a sparse request to extra symbols or dates. Execution that fills a gap
requires both explicit acquisition authorization and authorization for the exact target
leaf before any acquisition. Existing callers must add `--authorize-target` or pass
`authorized_target=Path(...)` to `backfill.execute` when filling gaps. Planning,
strict-local execution and already covered requests do not require target authorization.
This path does not enforce per-request acquisition budgets and must not be used for
restricted acquisition requiring such enforcement. Strict-local does not acquire external data; it reads
and validates the full existing parent and reports remaining cells.
An already covered request reads back the full scope and returns its pin.

For `execution-terms`, use a separate library root per product and include
`catalog_binding` with `product`, `root`, `digest`, and `cutoffs`. The cutoff
mapping uses ISO dates as keys and timezone-aware ISO timestamps as values; it
must cover every retained parent day as well as every requested day. The catalog
is read from the fixed digest using the file provider and checked before the
planner compares days or execution reuses a batch. An explicitly covered empty
catalog produces an empty roster; unknown coverage remains a gap. An empty roster
alone does not establish pre-listing status or fill an execution-terms day. Strict-local
may materialize this fixed catalog locally but never invokes a live provider.
To use a research catalog snapshot, explicitly set `"research_mode": true` in
`catalog_binding`. Each product-day cutoff then governs both fixed, offline
admission passes; the clock remains a research assumption rather than historical
publication evidence. Omitting this option retains strict historical admission.
Existing terms plans without the binding must be replanned. Catalog identity
validation checks consistency with the admitted product and exchange; it does
not independently establish historical listing status.

The root writer lock covers parent validation, acquisition and publication.
Execution refuses stale or modified plans. It validates saved batch identities,
receipts, contents and coverage before acquiring any missing batches. A failed
run can resume with the same plan: completed verified batches are reused; the
published snapshot retains the complete parent scope plus the requested scope.
After success, make a new plan for a subsequent run. Staging remains inside the
leaf and is not itself a published registration. The command validates the
complete published snapshot before returning its pin.

For newly created revisions, the DAL records a UTC timestamp when the provider's
acquisition returns. Evidence is durably stored in a plan-specific sidecar outside
the provider cache, so a failed run can reuse its acquired revisions. A cache hit
is never assigned a new acquisition time. To use pre-existing cached revisions,
set optional `acquisition_log` in the request to a JSON file mapping revision IDs
to their original UTC acquisition times, such as `{ "revision-id":
"2024-01-02T10:00:00+00:00" }`. Missing, conflicting or non-UTC evidence fails
closed. The file may be supplied before the run or updated by the producer during
export; it is read after each export. Verified checkpoints retain their timestamps.

Research catalog registration and cumulative backfill require an explicit aware
`research_catalog_cutoff`. Pass it to `LakeLibrary.register_leaf` or
`LakeLibrary.publish`; registration accepts a zero-row scope only when every
cell has a verified empty roster and completeness clock. Discovery returns
registered pins but does not authorize research reads: pass the cutoff again to
`read_snapshot` or the pinned offline admission request. Index rebuild verifies
research evidence at the recorded export clocks without granting access.

### Repeated admission with fixed snapshots

Use the same pinned manifest and providers with `admit_capabilities` in one
process. Supply each window's own demand, cutoff, member proofs and work
directory. The host reuses one immutable plan for snapshot-only bundles up
to 16 MiB. It authenticates the bundle bytes and checks the current roots,
sources, schemas, scope and permissions on each request. Receipt roles still
require fresh receipt verification. A plan never grants access to any rows.

The first read verifies the entire pinned snapshot. Above 1,000,000 selected
rows the host keeps integrity evidence and at most one window of 8,192 rows
per pin. For minute bars it can retain other cells from the same decoded
revisions, including only cells with all overlapping sources present. A
request returns isolated rows for its own cells in original order. Each
admission checks timestamps and independently verifies materialized revisions.
A larger window falls back to caching only the requested subset if it fits.

On a miss, ordinary snapshots reopen complete intersecting revisions.
A minute index uses up to 32 MiB of serialized revision descriptions per
pin, charged alongside input files against the shared 512 MiB budget.
If the index cannot fit, the reader finds revisions in the snapshot
manifest again. The process cache still holds at most 32 snapshots and
1,000,000 rows in total. Inputs above the byte limit are admitted and
evicted oldest first by the same budget.
For a pinned bundle, comparing a cached layout declaration and choosing
the catalog verifier do not require separate file walks. Reads, independent
verification and final role checks still check file identities, including
roles outside the request. Standalone layout discovery checks them too.

Fixed snapshot bundles can reuse full role coverage when all current pins
still cover the declared cells. This includes checking complete catalog clock
keys. Every request retains its own scope, cutoff and roster checks.

A completed verification also records every pinned file's size,
timestamps, inode and resolved path in a cache record keyed by the pin,
under the directory named by `JOSEPH_DAL_VERIFY_CACHE`, by default
`~/.cache/joseph-dal/verify`. A later process that finds a matching
record skips the file hash pass; any file whose recorded identity
drifted is rehashed and the record is rewritten. Setting
`JOSEPH_DAL_FULL_VERIFICATION=1` ignores records and always rehashes.
This also bypasses already decoded rows in the current process. Normal warm
reads recheck the pinned file identities on every access, including after
a disk cache hit. A changed file invalidates the in-memory entry and the
read fails. Records are written atomically and a failed write never fails a read.
Forked children can use the same records. Catalog snapshots always
take the cold path.

For disjoint minute batches a cold scope check validates timestamps,
coordinates and provenance during the field scan. Results remain private
until the scan finishes, the selected revisions and scopes match, and
file identities are checked again. A selection mismatch falls back to
the ordinary stream. Overlapping sources use the full conflict check.
Published counts only guide retention. Oversized snapshots discard row
payloads and keep duplicate coordinates only within each batch.
The first row request for an oversized snapshot reads intersecting revisions.
Cold row requests and large individual batches may need substantial memory.

During replay the host can reuse the full catalog decoded at recorded export
times in its bounded process cache. Entries bind the resolved root, digest,
capability and schema version. Each hit checks file and directory identities.
A changed identity fails the read. Each consumer still verifies the requested
receipts at its own cutoff, including membership and explicit empty rosters.
Integrity checks for other bundle roles never authorize consumption. Returned
rows and evidence are isolated from the cache.

For a single user's trusted, immutable local data, set
`JOSEPH_DAL_PERSONAL_RESEARCH=1` with a fixed manifest and `strict_local`.
On the first verified read the host writes an atomic JSON record under
`JOSEPH_DAL_VERIFY_CACHE/personal-v1`. Records bind the bundle digest, resolved
root, snapshot pin, capability and schema. They contain coverage metadata
including research catalog clocks, so keep the directory private.
A matching record has no expiry. Later processes can reuse it without a file
identity walk or another source integrity pass. Missing or unreadable records
fall back to verification. A new bundle or snapshot version needs its own proof.
The consumer still authorizes each catalog request at its actual cutoff.

In-place edits may remain undetected indefinitely. Publish changed data under
a new pin. Do not enable this mode on a shared or mutable lake. To check all
files, set `JOSEPH_DAL_FULL_VERIFICATION=1`, which takes precedence. To return
to ordinary checks, unset `JOSEPH_DAL_PERSONAL_RESEARCH` and start a new run.

If the shared file also enables personal research, remove that setting or
explicitly set the environment flag to `0` for an ordinary run. DAL resolves
all three [verification settings](../../README.md) together. Each private
verification directory has its own personal trust records.

For a research catalog backfill, set the ISO timestamp in the request as
`research_catalog_cutoff`, and pass the same pinned `AdmissionRequest` as the
`research_request` keyword to both `backfill.plan` and `backfill.execute`. The
request must use strict-local catalog and calendar revisions, cover the planned
cells, and use a matching decision cutoff; other admission options are rejected.
The plan binds fixed receipts, source settings and demand, and each staged batch
is verified against them before reuse. Supply the original UTC acquisition log;
no acquisition time is synthesized. Each requested date must be a trading day in
the pinned calendar. Publication preserves the complete parent scope and rejects
a stale parent. Ordinary calls retain their existing defaults.

## Correcting a legacy market label

New publications use the path market (for example CN) for `cutover.market`.
Keep the exchange in its own field. Old pins remain readable. For an existing
registered single-source leaf, first confirm that its registration and path
are correct. Preview against a reviewed current pin before publishing.

```sh
joseph-dal-lake "$root" repair-market "$leaf" --expected-pin "$old"
joseph-dal-lake "$root" repair-market "$leaf" --expected-pin "$old" --apply
```

Use the canonical relative leaf path. The successor retains the batches,
coverage and origin. Only the parent and market change in its manifest.
A stale parent, an already matching label or a research catalog is rejected.
Check the new registration and run backfill-plan for the original cells.
Consumers pinned to the old snapshot continue to use it.

For local ETF observations, the reader accepts the matching historical exchange
label or the market label on the same exchange path. New observations use CN.
A correction does not infer units or tradability, or fill missing amounts.
If a durability error occurs after pointer replacement, check the current pin
and its registration before retrying with an old expected pin.
Private native observations may use a monthly source suffix YYYYMM. Each partition retains its own immutable pins under the same approved root. Rows outside the named month are rejected. Use the delivery index to locate the pins and check actual coverage.

### Selecting a fixed daily snapshot

`joseph_dal_lake.selection.select_snapshot` evaluates an explicit single library,
source family, source, market, exchange, capability and exact daily cells. Supply
calendar cells separately; daily bar cells must already exclude ineligible dates
and securities. The caller's `qualify(registration)` supplies independent field,
unit, mapping, provenance and point-in-time evidence (`True`, `False`, or `None`
for unknown); registration alone is not that evidence. Full-coverage candidates
are read with the existing snapshot verifier before selection.

Pass `preferred=(root, pin)` to bind a known revision. Its exact registration is
verified directly even without an index, and no other pin is substituted. A unique
result returns only the existing snapshot role `root`, `pin`, `scope`; use ordinary
strict admission with the actual cutoff before consumption. Without a preferred
pin, the selector checks registration files in that one exact leaf to recover
candidates omitted by discovery. An invalid registration leaves selection evidence
insufficient. A single qualified candidate returns `unique`, two or more return
`ambiguous`; these conclusions apply to the registrations observed in that leaf at
selection time and require no concurrent registration changes. An index miss is
never proof of missing data. No whole-library record-scan fallback is used. `partial` reports declared scope of a qualified
candidate, not proof that its objects are intact. `missing_object` means a verified
candidate's failed read or qualification was traced to a missing pinned file; other invalid or
unavailable evidence remains `insufficient_evidence`. No candidates are combined.
