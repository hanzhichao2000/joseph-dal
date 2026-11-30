# joseph-dal

Data layer for the joseph-* family: a plugin host plus provider plugins. Every run reads pinned
revisions (capability, version, source, revision id, digest; receipt plus immutable relative-path
file list with per-file digests). Replay consumers should read admitted pinned revisions rather than
live sources; trusted plugins and callbacks are not sandboxed or globally prevented from networking.

Providers ship as separate plugins (e.g. `dal-cnequity`).

For cnequity datasets with a declared coverage start, that date is the source data start, not
an assurance that the calendar verifies all subsequent data. When an export begins before the
trading calendar's actual start, the revision lists a digest-protected `<capability>.coverage.json`
file containing `calendar_unverified: {start, end}` for the inclusive prefix. This is a declarative
quality downgrade, not an exemption or a completeness claim: consumers must not treat that prefix
as calendar-verified or covered. Remaining dates require a calendar row for every calendar day and
an exported row for every trading day; missing dates or a window beyond the calendar end are refused.
A window entirely before the calendar start is wholly unverified. The declaration records the
calendar's known start, not a measurement of data completeness in the prefix.

The `industry_members` capability is a sparse industry-mapping snapshot: the lake currently has
only a single snapshot and no historical month-end coverage is promised. A window is optional and
does not imply completeness.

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
is in this digest. Receipt admission compares capability, schema, source, revision ID and content
digest with an independently trusted pin, validates the record and every listed file, and permits
reads only of admitted files, rechecking bytes and file identity. `admit_receipt_file` additionally
requires the entire receipt record to equal the expected record. The receipt is metadata, not an
authentication authority; obtain the pin independently.

A revision may be relocated by copying its complete layout, including the receipt, then admitting the
copy against the independent pin. The caller must have exclusive control of the source during copying
and of the destination during copying and subsequent use; verification is not a filesystem snapshot
or protection against concurrent writers. Do not mutate published revisions in place. Keep separate
copies for independent owners, and never treat an in-progress copy as published.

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

## Pinned calendar preflight

The following checks one exact calendar cell using an existing trusted pin and its receipt. Install
the host and cnequity plugin first. Set `REVISION_ROOT` to the revision directory, `PIN_JSON` to
an independently obtained pinned `RevisionRecord` JSON file, `RECEIPT_JSON` to the receipt in
that revision directory, and `OUTPUT_DIR` to an existing writable directory outside the revision.
The pin and receipt are separate inputs: do not derive the trusted pin from the receipt being
checked. The example assumes the pin is a cnequity trading-calendar revision containing the
requested day. It performs no export or dispatch.

```python
import os
from datetime import date
from pathlib import Path

from joseph_api import RevisionRecord
from joseph_dal.coverage import CoverageCell
from joseph_dal.journal import RequestJournal
from joseph_dal.preflight import PinInput, TrustedExtractors, preflight
from joseph_dal_cnequity.coverage import extract_coverage

root = Path(os.environ["REVISION_ROOT"])
pin = RevisionRecord.model_validate_json(Path(os.environ["PIN_JSON"]).read_text())
receipt = Path(os.environ["RECEIPT_JSON"]).read_text()
output = Path(os.environ["OUTPUT_DIR"])
assert pin.capability_id == "trading_calendar"
readers = preflight(
    demand={CoverageCell("trading_calendar", date(2024, 1, 2), None)},
    source=pin.source,
    schema_version=pin.schema_version,
    pins=[PinInput(root, receipt, pin)],
    extractors=TrustedExtractors({(pin.source, pin.schema_version, pin.capability_id): extract_coverage}),
    journal=RequestJournal(output / "requests.jsonl"),
    manifest_path=output / "manifest.json",
    run_id="example-run",
    request_id="example-request",
    read_policy="strict_local",
    on_gap="reject",
)
print([reader.record.revision_id for reader in readers])
```

A pin must come from an independently trusted authority; digest verification checks integrity
against that pin, not authenticity. Extractor registrations and adapters are trusted local code,
not sandboxed. The cnequity extractor supports only `trading_calendar` with schema
`cne-contract-0.25.0` and a `cnequity@` source: other capabilities do not establish coverage.
Coverage is exact `(capability, day, symbol)` cells, isolated by source and schema; calendar cells
have `symbol=None`, and only actual validated calendar rows count. An unverified prefix does not
count. Calendar coverage does not establish per-symbol or market-data coverage.

Preflight reuses admitted pins even for `live`; with gaps, `strict_local` or `on_gap="reject"`
raises `GapError` without constructing an adapter. `live` and `local_first` with dispatch require
an adapter factory. Host counters cover only calls made by preflight, not nested live activity in
trusted callbacks. For strict-local provider discovery, every entry point must have a caller-owned
exact distribution/version/group/name/value registration of `("file",)` before plugin loading;
the operator must also trust the installed code. Provider admission after construction is not a
substitute for this discovery boundary.

Dispatch records `asked` durably before constructing an adapter and records verified outcomes
when available. An interrupted request may remain unresolved; the journal is evidence, not coverage
or an automatic replay instruction. Recompute gaps from admitted pins and use a new request ID.
Journal locking and durability require working advisory locks and fsync; malformed or truncated
journals fail closed. The manifest records status, gaps, pins and host counters. A successful
strict-local run reports `strict_local_zero_host_live=true` only for these host counters;
`nested_live_transport` and `strict_local_zero_live` are null because trusted callbacks are not
monitored. This is a local engineering diagnostic, not a guarantee of zero nested live activity.
Its temporary-file replacement is atomic only under filesystem rename semantics; it is
not a transaction with the journal or publication, and a manifest write failure can mask another
error. Use an existing parent directory and separate output paths per concurrent run.

## Experimental local-first discovery

`joseph_dal.preflight_cache.cached_preflight` opts into discovery separately from `preflight`.
`CoverageCache` scans direct children of a caller-controlled retained-publication directory, using
an explicit safe receipt name and a trusted `trusted_pin(root)` callback that obtains each complete
pin independently of its receipt. The directory and retained revisions must be protected against
untrusted or concurrent writers; a receipt or index is not an authentication authority. The callback
must reject unpublished or untrusted directories. Invalid receipts and data do not establish coverage.
`trusted_manifest_pins` can load caller-trusted successful manifests with explicit revision-ID to
root bindings; the caller must protect and independently trust both the manifest and those bindings.
The manifest alone does not authenticate a root, and discovery still verifies its receipt and payload.
Conflicting records for a revision ID across trusted manifests, discovered candidates, or newly
dispatched pins are rejected. A missing retained directory is treated as empty on cold start.

The index argument names a caller-controlled directory, created if needed. DAL uses its dedicated
`preflight-coverage-index.json` file, with format `joseph-dal.preflight-coverage-index` and version 1, as a
disposable discovery-order hint. Missing, unreadable, or corrupt indexes are cache misses; files
with a different or unrecognizable format are not overwritten. The format is not proof of ownership:
the caller must reserve this path and protect the directory against external writers. Writes use a
temporary file in the same directory and atomic replacement; concurrent cache writers are
last-writer-wins, not a transaction or merge. The index cannot establish coverage or suppress
scanning newly retained revisions.

The caller supplies trusted extractors and a required compatibility callback that checks the fixed
value contract (fields, adjustment, point-in-time/as-of and trading calendar), including newly
acquired pins. These callbacks are trusted code, not sandboxed. The caller must provide `week_start`
from the relevant trusted trading calendar; there is no natural-week default. Only requested
cells earlier than that boundary are shared. Overlapping historical cells require a trusted comparator
that proves equality of the overlapping values; disagreement or inability to compare fails discovery
with both revision IDs. Explicit replay, `live`, and `strict_local` use the original preflight path.
Progress is written to stderr, not stdout. Verified counts cover requested cells extracted from
compatible, admitted pins whose files pass revalidation at reporting time; remaining counts requested
cells not so verified. Counts on failure do not promise final success or a committed transaction.
Fixture behavior does not establish real-source speed.

For provider exports, `exact_calendar=True` is available only for `trading_calendar`; it checks
row types, date bounds, conflicting duplicates and, by default, every day in the window.
`allow_partial=True` requires exact-calendar mode and permits missing days, but not an empty result;
only present validated rows can establish coverage. Publication stages and verifies a revision before
an atomic no-replace rename. It requires filesystem support for `renameat2` no-replace; no fallback
is promised. If the destination exists, the existing receipt and files must match the new pin.
Atomic visibility is not a guarantee of crash durability or a multi-artifact transaction.

Boundaries:

- The host imports no provider plugin; providers are discovered by entry points.
- Provider declarations identify the sources available for point-in-time margin and commission data.
- Keep run manifests and generated reports out of this repository.
- Public contracts: https://github.com/hanzhichao2000/joseph-docs-public

## Local hooks

`pip install -e ".[dev]" && pre-commit install && pre-commit install --hook-type pre-push`.
`keywords/public-boundary.txt` holds publishable markers only; private-term scanning runs in the private hub on the PR head.
