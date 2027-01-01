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
