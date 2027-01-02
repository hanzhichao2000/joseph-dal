# Pinned local snapshots

Use one existing directory per market, capability and interval. Run
`export_window` into separate subdirectories for each source and batch.
For `future-contract-catalog` only, a scope cell may be explicitly empty
when its receipt-bound partition manifest records it in `empty_cells`
with zero rows and `catalog-completeness.json` records an enumeration clock
for it. Such a cell is selected as zero rows (never backfilled or synthesized)
and still returns its original completeness clock through `snapshot_inputs`.
All other capabilities and catalog cells without both proofs still require
at least one decoded row per requested cell.
Supply complete returned manifests, the exact required session cells and
the acquisition log from each producer. Source names below are receipt
source identities. The log maps revision IDs to actual UTC datetimes.

```python
from joseph_dal.lake_snapshot import Cutover, LakeExport, publish_snapshot, read_snapshot

pin = publish_snapshot(
    root,
    [
        LakeExport(history, first_fetch, "UTC", "USD", "v1", "identity"),
        LakeExport(increment, next_fetch, "UTC", "USD", "v1", "identity"),
    ],
    cells,
    cutover=Cutover("example", "spot-bar", None, last_history_day, "early", "late"),
    parent=None,
)
rows = read_snapshot(root, pin, cells)
```

Research catalogs require a separate, explicit path. Pass a fixed offline
`AdmissionRequest` as `research_request` to `export_window`; the request must pin
both the catalog revision and the trading calendar, so export performs no calendar
acquisition. Pass the aware `research_catalog_cutoff` to `publish_snapshot` and
`read_snapshot`, and to the pinned `AdmissionRequest` for subsequent admission.
The snapshot keeps the source revision and independent roster evidence; it requires
the source evidence and `LakeExport.fetched_at` to agree on an actual UTC acquisition
time. A missing acquisition time cannot be replaced with a publication time. Default
readers reject these snapshots, and research provenance does not assert historical
publication availability. A research snapshot containing several sessions may be
read one session at a time at that session's own cutoff. The complete retained
revision is verified at its recorded export cutoff, and every requested session is
then independently checked against its actual decision cutoff. Research reads
are not reused as strict historical cache entries. When a fixed bundle includes
unrequested research sessions, its final scope check verifies every retained
batch at that batch's recorded export cutoff. Only explicitly requested sessions
are checked against the consumer cutoff; the scope check does not authorize
unrequested sessions for consumption. A strict-local product daily-bar request
may use a pinned catalog snapshot for automatic binding when its declared scope
covers every requested product and session. DAL verifies the fixed snapshot,
source and cutoff before deriving physical contracts; a missing or narrower pin
is a coverage gap.

All batches must declare identical canonical output `units`, `symbol_mapping`,
schema version and fields, even on disjoint days. Supply the original
`source_units` when the producer converted inputs, otherwise the declared
output units also describe the input. Record the conversion in `transform`.
The publisher performs no conversion.

History includes the cutover day. Overlapping batches from different
sources must agree on coordinates, values and availability. Ambiguous,
missing and duplicate rows fail validation. For completed minute bars
supply a local `session_open` such as `"09:30"` and explicit timezone-aware
`bar_timestamp` values on the interval grid. This single-open policy does
not certify exchange breaks, complete intraday grids or overnight sessions.

The v1 manifest records the scope, cutover, parent digest, transformations,
relative object paths and export receipts. The publisher copies whole verified
revision files into `objects/` independently of cache retention. Only stage
revisions authorized for storage in full. Publication uses a cooperative POSIX
lock and atomic pointer replacement. Failed attempts may leave unreferenced
objects. Use `current_snapshot(root)` when planning a complete successor,
pass that digest as parent and replan on a stale parent error. Preserve the
returned SHA-256 pin externally. Reuse an earlier pin for rollback.

Reads validate the entire pinned snapshot in memory through the offline
export reader and return only requested cells in event order. Reader schema
support follows `file_reader.open_export`. Each row carries `data_provider`,
`source_revision` and UTC `fetched_at` alongside original availability.
Split inputs when a revision has multiple acquisition times. Acquisition
metadata comes from the producer and cannot establish historical visibility.
Trading calendar clocks are provenance only. Consumers still apply their
decision cutoff, field and authority checks. An ordinary file or a digest
alone cannot grant an authority exemption.

## Governed admission

V2 futures bars and catalogs and v1 execution terms are the default schemas in
`default_registry()`, so `discover_export_providers`, `export_window` and the
offline readers `open_export`, `open_revision` and `load_local_readers` need no
schema flag. The export CLI accepts `--instrument-kind`. When a provider needs a session roster,
pass its admitted `contract_binding` to the Python export function. Use separate
roots for incompatible export versions.

Configure the file-only lake provider with the root, fixed digest and registry
selection. Bind the same inputs independently at admission. For example, given
a discovered registration, an externally saved pin and a physical bar demand:

```python
from joseph_dal import AdmissionContext, AdmissionRequest, admit_capabilities
from joseph_dal.lake_admission import LakePin

scope = frozenset(cells)
result = admit_capabilities(AdmissionRequest(
    demands={"future-bar": scope},
    sources={"future-bar": [registration.provider_id]},
    providers={registration.provider_id: registration},
    work_dir=work_dir,
    cache_dir=cache_dir,
    context=AdmissionContext(authority_binding="futures", cutoff=cutoff),
    lake_snapshots={"future-bar": LakePin(root, pin, scope)},
))
```

Snapshot readers declare `evidence_type="snapshot"` on `RowProviderSpec`
(the default is `"receipt"`) with opaque `evidence_ref={"root": ..., "pin": ...}`
and `root`/`pin` provider settings. Admission selects snapshot proof from that
declared evidence type rather than provider names, fetch classes or `source`
strings, and keeps the registered provider spec without rebuilding its reader.
When `lake_snapshots` is omitted, snapshot providers in the same request must
all declare snapshot evidence with agreeing `root`/`pin` locators; mixed or
ambiguous sources, non-file transports, pin mismatches and explicit authority
or revision pins with lake proof are refused. Snapshot checks verify layout and
field digests, manifest byte SHA-256 against the pin, exact rows, single-leaf
source and cutover rules, disjoint `covered_empty`/`empty_cells` with zero rows,
and catalog completeness clocks covering every demanded cell at or before
cutoff. `covered_empty` verification errors fail admission.

Use `joseph_dal.lake_snapshot.compare_deliveries` to compare two snapshot pins.
It returns `DeliveryComparison` with `raw_digest_equal`, `business_equal` and
`unit_semantics_equal` reported separately: normalized business rows exclude
delivery provenance fields, units and key layouts must match for business
equality, and business equivalence never replaces locked pin identity.

Supply one pin per source capability. Scope is the exact physical cell union,
including warm-up, catalog bindings and any derived selection cells. Include
the selection and warm-up demands in the request. For governed minute indices
set `instrument_kind="index"` in the capability context. The default local-first
policy fills a separate cache from verified files only. Strict-local replay uses
existing cache or replay manifests and still requires the original pinned files.
Keep work and cache directories outside the lake.

DAL revalidates snapshot receipts, decoded rows, clocks and scope even on cache
hits. The returned capability provenance carries `lake_snapshot`.
For ordinary dictionary rows, the snapshot comparison treats timezone-aware
top-level `known_at` values representing the same instant as equal. Other row
contents remain part of the comparison, and changed instants are rejected.
Calendar `known_at` is provenance only. Mixed authority proofs, caller-supplied bindings,
partial windows, fallback sources and ordinary file registrations cannot use
this path. Without lake inputs, ordinary authority and expected-record checks
remain in force.

### Direct references in fixed bundles

For ordinary daily `future-bar` windows, DAL can reuse the source reader
admitted during snapshot selection. This requires a native file-only Lake
registration and a single verified batch, chunk and revision. The current
request must fit the role, selected source and pin. DAL applies the same
source metadata and checks the scoped rows and clocks before delivery.
No derived revision is written on this path. A new admission can still
write verification metadata and an optional work manifest.

In a successful direct preflight manifest, `source` names the Lake provider
identity. The sole `revisions` entry identifies the actual Lake object and
source receipt, scoped to the demand. The `snapshot` link records the original
bundle path and SHA-256, resolved root, provider ID and pin. Retain that
bundle and the pinned Lake files. Use grouped admission with
`replay_manifests` for the same physical demand. The link is checked against
the original role and the configured snapshot, independently of `CURRENT`.
`role_from_preflight_manifest` returns a narrowed snapshot role.

Fresh fixed bundles use ordinary materialization for other layouts, wrappers,
personal trust, full verification or unavailable reader evidence. A saved
direct manifest requires direct evidence and fails if unavailable. In those
modes use the original fixed bundle. Invalid pins, changed files and scope or
clock violations fail admission. Legacy receipt manifests still require their
original revision directories. Automatic acquisition is unchanged.

### Catalog completeness

A catalog producer supplies an aware enumeration timestamp for each product
and session via `RowFetchResult.completeness`. The export receipt binds the
resulting `catalog-completeness.json`. The lake reader copies each timestamp
from the revision selected by the cutover, independently of row availability
and acquisition time. Each product and session needs one catalog revision
per source. A receipt without enumeration evidence can be inspected offline
but cannot establish a complete roster for governed admission or selection.
Cache hits and strict replay must retain the same evidence. Rebuild stale
derived caches from the pinned snapshot if their evidence is missing.

## Shared local lake registry

The Lake plugin also ships `joseph_dal_lake.LakeLibrary` for one local library
root shared by concurrent readers and a single writer at a time. Leaves follow
`<source-family>/<market>/<exchange>/<capability>[/<interval>m]` and must each
bind one exact receipt source (no mixed-source cutover inside a registered leaf).

Publication and registration of an existing leaf use a nonblocking exclusive
`.writer.lock` at the library root; competing writers fail immediately with
`LakeLockError` while leaf `.publish.lock`, `parent` checks and `CURRENT` keep
their semantics above. Each pin gets an immutable registration record containing
exact `source`, `exchange`, `acquisition_origin` (`legacy_import` or
`native_download`), original `fetched_at` bounds and a separate `imported_at`.

Treat `acquisition_origin` as a caller declaration. Even a locally registered
provider can supply `native_download`. Use `Registration.production` or the
`production` field in register-leaf, discover, preflight, ingest and
backfill-execute output to see the evidence boundary. The v1 record cannot
establish the actual writer, production qualification, raw request or response
traceability, or data quality. These fields remain `unknown` even with a complete
snapshot and no missing cells. Keep such pins out of selections requiring
proven production qualification. Existing registration bytes and pinned reads
are unchanged.

For a new export, discovery requires a single installed entry per requested
provider and checks its loaded object against the module registration.
Backfill checks the registered provider, capability, schema and configured
source against the request before export and checks the returned manifest
before publication. The execution report includes `production.current_export`
for this invocation only. Its `entry_point` lists distribution, version, group,
name and value when available, otherwise null. These are installed declarations.
The caller must independently trust the installed code and its configuration.
`observed_revisions` lists only target revision IDs whose full receipts matched
new acquisitions observed during that export. Each newly exported batch also
lists its date bounds, a digest of its planned scope, its verified batch snapshot
pin and the revisions observed in that batch. The digest identifies the exact
planned batch without printing its symbols. It does not prove the writer or
an original request or response. An empty list of observed revisions means no new
receipt was matched. Writer declaration conflicts identify
the mismatched field without printing its value. Parent coverage, resumed batches
and cache hits inherit no writer evidence. Fixed research replay and calls
with no new export omit `current_export`. A plan or acquisition timestamp cannot
replace independently retained, redacted requests and linked raw responses.

A rebuildable SQLite WAL index supports bounded discovery by market, source,
capability, interval, exchange, date and symbol. Index contents do not establish
coverage: discovery ends its read transaction before manifest checks, verifies
per-pin registrations and manifest digests, requires registration source to match
the pinned cutover, and checks requested date/symbol filters against manifest
scope. Symlinks in metadata, registration, index, lock or leaf paths are rejected
before writes and not followed on reads. `discover()` is read-only (never takes
`.writer.lock` or unlinks the index); a missing, corrupt or incomplete index falls
back to verified registrations on disk even while a writer holds the lock, and
rebuilds commit schema, rows, `user_version` and completion marker in one
transaction. Pins without completed registration remain undiscoverable. Reads
through `read_snapshot` and the `lake_*` factories are unchanged.

The first request in each process verifies the full immutable snapshot, even
for a subset. The cache indexes rows by coverage cell under the resolved root,
pin, capability and schema version. Warm reads recheck every tracked file and
directory identity and copy only the requested rows in their original order.
Scope verification can read coverage and catalog clocks without copying rows.
Reuse a worker for multiple segments to amortize decoding. Forked workers start
cold. Cache retention is limited to 32 pins, one million rows and 512 MiB of
tracked input files in total. These limits do not bound Python heap size.
Oversized pins are verified normally on each read.

This relies on immutable publication and trustworthy local filesystem identity
and change times. A changed or missing tracked file evicts the entry and fails
closed; it does not silently serve the cached rows. After a change, restore the immutable pinned files and retry so the
cache can be rebuilt by verifying the pin and its objects. A changed object
cannot be repaired by trusting the cache or by changing `CURRENT`.

### Advisory minute quality

After publishing and verifying the snapshot, backfill checks the one-minute
futures rows read from new or resumed batches. It compares all visible physical
contracts for each day with at least two contracts. All must have zero volume
and individually unchanged closes for five consecutive observed minutes to
trigger a warning. An active contract can mask a stall in a subset. The Python
logger reports the snapshot pin and observed ranges. Missing bars break a run.
Gaps, unknown clocks,
and the absence of a warning do not establish quality. No trading calendar,
daily comparison, completeness claim, or volume unit is inferred. Above 100,000
rows the run is marked unevaluated. Logs show up to three ranges with affected
cell counts and the total number of ranges. Diagnostic failures do not change
the result or publication. Parent-only and strict-local returns do not run this check.

### Explicit private rebuild

The Lake provider's private `backfill._rebuild` is an explicit, single-source
correction path. The caller supplies the exact existing parent pin, target leaf,
provider registrations and all affected cells, and explicitly authorizes that
leaf. It must prepare and verify the provider's evidence and retain the old and
new pins for readers. The call creates a fresh row-cache directory for every
selected cell, disregards caller cache locations, retains unaffected complete
revisions, and publishes through the existing library writer lock and snapshot
validation. Ordinary append and replay do not invoke this path or compare
historical evidence.

The selection must cover each intersecting old revision in full.
A partial revision is rejected before acquisition. The caller must decide the
complete affected scope and, when necessary, use a different separately designed
migration. Research snapshots and execution-terms are not supported by this
private path. It does not discover upstream corrections, authenticate a provider,
or validate the authority of the supplied evidence.

On an error during export, publication or registration,
`RebuildError` identifies the stage and the observed current pin. The observed
pin may reflect a concurrent publisher or be unavailable. Verify the snapshot
and registration before recovery. Never automatically retry against the old
parent or switch readers. Existing pinned snapshots remain
readable if their underlying objects are retained.

### Controlled catalog production

Use `joseph_dal_lake.backfill.produce_catalog` with an explicit product-day
request, a trusted preparation callback and an independently authorized target.
The callback runs under the library writer lock before coverage reuse. It takes
the previous evidence path and SHA-256 (both `None` initially) and returns a
registered catalog writer together with the exact bytes it prepared. It must
verify the supplied evidence for every requested day, including old overlaps,
and bind the same mode, scopes and interpretation to the writer. The caller
authenticates the original files and retains them. The host checks the returned
selection against the requested cells and the pinned parent.

```python
result = produce_catalog(
    library, request, prepare=prepare, mode="append",
    parent=previous["pin"] if previous else None,
    parent_evidence_sha256=previous["evidence_sha256"] if previous else None,
    providers={calendar.provider_id: calendar},
    authorize=True, authorized_target=approved_leaf,
)
```

First publication requires an empty dedicated leaf with no registrations.
Pass the boolean `True` only after authorization. A missing current pointer
on an existing leaf requires manual reconciliation. Use the ordinary backfill request
including calendar sources. Provider and source default to the prepared writer.
Evidence is version 1 JSON with `rules` and cumulative `scopes` keyed by ISO
`day` and canonical `product`. The provider defines all other scope fields.
`rules.layout` must match timezone, units, transform and symbol_mapping.
This path assumes identical source and output units and no session override.
Research snapshot inputs and execution terms use their existing separate paths.

Append preserves all old scope evidence and fetches only uncovered cells.
Use `mode="rebuild"` for declared corrections to complete existing revisions.
Both modes isolate every new product-day export from caller cache locations.
Retain the returned pin and evidence digest together. The evidence file at
`_backfill/catalog-<pin>.json` is permanent and must travel with its leaf.
An interrupted write can leave a registered snapshot without usable evidence.
On `RebuildError`, check the stage, observed current pin, registration and
evidence against the retained inputs before recovery. Keep readers pinned to
the previous verified result. Never infer a selection from the current pointer.
