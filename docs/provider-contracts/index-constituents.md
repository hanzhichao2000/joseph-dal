# Index constituent history

Use `joseph_dal.index_constituents.read_index_constituents` to read multiple indices and
sessions from a selected DAL batch provider. Each `IndexConstituentCoordinate` names a
canonical index or source alias, a trading session and a timezone-aware decision
cutoff. Supply the selected `BatchProviderRegistration` from
`discover_batch_providers` and a versioned `IndexDirectory` whose mappings
contain the canonical index, issuer, venue, source, provider code and inclusive
validity dates.
Both canonical IDs and aliases are resolved within the selected source and
session. If they identify different mappings there, the request is ambiguous.

The result returns the qualified members, weight evidence when available, and a
revision and observation for each covered coordinate. Uncovered requests carry a
specific gap such as `ambiguous_index`, `late_availability`, or
`incomplete_membership`. Set `require_complete=True` to reject a batch with any
gap. Set `require_weights=True` if membership alone cannot satisfy the request.
A membership-only result indicates missing weights with `weights=None`.

## Provider evidence

A batch provider declares the `index_constituents` capability and exposes its
existing offline revision methods. Coverage cells use the canonical index as
`symbol` and trading session as `day`. The provider reports exact coordinates
with raw observations and decodes an `IndexConstituentObservation` from verified revision
bytes for each reported coordinate. Its `provider_code` must match the dated
directory assignment. Record qualified clocks and references to the supporting
evidence in the revision output. Use the ordinary verified revision publication
flow for acquisition.

An `IndexConstituentSnapshot` has a source snapshot date, an effective interval, an
acquisition time, an optional historical known-at time and a completeness
assertion. Certify the effective interval only when the evidence covers it.
Monthly snapshots alone provide evidence on their evidenced dates. A retrospective
snapshot with unknown availability remains recorded in its revision and yields an
explicit availability gap.

An `IndexConstituentChangeSeries` combines a complete baseline with a complete inventory
of regular and temporary changes through an evidenced date. The inventory and the
applicable changes each need historical availability evidence by the read
cutoff. Changes apply in effective-session order. A temporary change with an
`effective_until` reverses at the start of that session. Use explicit effective
events if a later adjustment modifies the expiry behavior. Conflicting changes
fail closed. Simultaneously eligible complete observations with different
memberships also fail with their revision identities. Eligibility is evaluated
at each cutoff even when requests share a single raw acquisition coordinate.

Optional `IndexConstituentWeights` describe the source session, weight semantics, availability,
and per-member values separately. A qualified weight set covers every member of
the selected membership and is available by the same cutoff.

## Local acquisition and pinned replay

Pass `revisions` to read explicitly selected revision roots or `cache_dir` to
search the selected provider's DAL cache. The reader reuses qualifying local
data before dispatch. Acquisition is opt-in through `authorized`, a set of
canonical `CoverageCell` values. A provider supporting acquisition implements
`acquire_index_constituents(gaps, *, target_dir)`. The mapping `gaps` contains only
deduplicated, authorized raw cells and their resolved provider codes for the
requested dates. Publish into `target_dir` and return the revision roots. Use the
supplied codes for upstream queries and preserve canonical cells in the decoded
revision. Return partial revisions when fields or dates are missing in the
response. Raise `UnsupportedDemand` to decline the attempted scope. Only the
remaining gaps in that scope become `unsupported`. Keep the provider's runtime
and account policy in the adapter.
For a provider with a single-revision policy, the local and acquired revisions
used by a read together must satisfy that policy, including on pinned replay.

To reproduce a read in a fresh process, store both fields of its
`IndexConstituentsPin` and pass that pin with the same coordinates, directory and
weight requirement. Pins include the normalized directory identity, provider
and schema, exact cutoff coordinates, verified revisions and qualified result
identity. Replay verifies the previously selected revision and evidence bytes
without activating acquisition. Directory, cutoff, weights or result mismatches
fail the read. Keep the recorded digest with the handoff so an edited manifest
cannot silently replace the selected revision set.

The existing lake export interface continues to use its own revision format.
The history reader consumes the observation protocol above through batch
provider discovery.

### CNE dated snapshots

The CNE plugin registers the file-only batch provider `cnequity_index_constituents`
for existing `index_constituents.revision.json` exports from `cnequity@0.25.0`.
Use the CNE index symbol as both the directory's canonical index ID and provider
code (for example, `399006.SZ`), since the pinned files store that symbol.
Supply explicit pinned revisions; cache-based lookup is unsupported because the
source has no verified closed-week boundary. A stored snapshot establishes only its date and members. Neither completeness
nor historical availability is attested, so the PIT reader reports
`incomplete_membership`; it does not return these members as covered data.

For retrospective inspection, call
`joseph_dal_cnequity.index_constituents.read_published_index_constituents(root, index=..., day=..., expected_record=...)`
with an independently retained `RevisionRecord`. It verifies the revision and
returns the exact dated observation, or `None` when absent. This lookup does not
prove that the snapshot was complete or available at the historical cutoff.
