# joseph-dal

Data layer for the joseph-* family: a plugin host plus provider plugins. Every run reads pinned
revisions (capability, version, source, revision id, digest; receipt plus immutable relative-path
file list with per-file digests). Replay consumers should read admitted pinned revisions rather than
live sources; trusted plugins and callbacks are not sandboxed or globally prevented from networking.

Providers ship as separate plugins (e.g. `dal-cnequity`).

The cnequity `futures_bar(row, start=..., end=...)` adapter converts an already-read futures row
to the shared `Bar`. The caller supplies the bar times; available official `settle` and
`pre_settle` values appear in `extra`, and missing keys stay absent. It does not rewrite the
source revision. This adapter requires a `joseph-api` version exposing `Bar.extra`.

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
is in this digest. Admission with an independently trusted pin compares capability, schema, source,
revision ID and content digest, validates the record and every listed file, and permits reads only
of admitted files, rechecking bytes and file identity. When an expected record is supplied,
`admit_receipt_file` additionally requires the entire receipt record to match it. The receipt is
metadata, not an authentication authority; obtain the pin independently.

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

## Preflight API status

The current entry point is `preflight(demand, spec)`, with a `SourceSpec` and a provider
implementing coverage extraction. It returns scoped revisions, a journal and a manifest.
The revision content digest is in each manifest revision's `record.content_digest`; it is not
an event-stream hash. Explicit revision roots are admitted from their receipts without an
independently supplied expected pin. A trusted replay manifest supplies expected records, but
its authenticity and protection are the caller's responsibility.

The following runnable example uses the minimal offline `FixtureProvider` in
`tests/test_readme_streaming.py` and the checked-in Parquet fixture. From the repository root,
install the development dependencies (`pip install -e '.[dev]'`) and run this Python block:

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

Boundaries:

- The host imports no provider plugin; providers are discovered by entry points.
- Provider declarations identify the sources available for point-in-time margin and commission data.
- Keep run manifests and generated reports out of this repository.
- Public contracts: https://github.com/hanzhichao2000/joseph-docs-public

## Local hooks

`pip install -e ".[dev]" && pre-commit install && pre-commit install --hook-type pre-push`.
`keywords/public-boundary.txt` holds publishable markers only; private-term scanning runs in the private hub on the PR head.
