# Offline capability metadata

`PYTHONPATH=src python tools/capability_metadata.py` emits a single-source protocol
1.0 document for `spot-bar-minute`, using the canonical registry and the checked-out
repository's declared version, origin and HEAD. The command verifies that tracked host
source, version and lock files match HEAD; it does not claim the adapter itself is
committed. Run it from a trusted checkout with its locked dependencies installed.
`PYTHONPATH=src python tools/capability_metadata.py directory` calls the existing
`render_directory()` and emits the complete directory. Neither command performs
provider discovery or changes admission.

The first slice validates only the `spot-bar-minute` record. Its `extensions.dal`
has exactly `version: "1.0"` and `data`. The data has:

- `interval`: positive integer `framework_minutes`, distinct positive integer
  `additional_minutes`, and `provider_minutes`, which must be null in this slice.
  The registry values are not a provider coverage claim. A provider declaration
  alone also does not establish the interval of an admitted revision.
- `discovery` and `historical_visibility`: exactly `status`, nonempty `reason`,
  and `conditions`.
- `readable_window`: exactly `status`, `start`, `end`, `reason`. Supported windows
  have inclusive ISO dates in order; unknown windows have null dates.
- `policy_evidence`: a list of objects with nonempty `policy`, `reference`,
  `status`, and `conditions`. An empty list is not positive evidence.

Status values are supported, conditional, unsupported, unknown, and not_applicable;
readable windows allow supported or unknown. A conditional declaration requires
a nonempty conditions list; all other statuses require an empty list. Each condition
is exactly `{field, operator, value}` with operator `equals`: `field` is `provider_id`
or `revision_id` with a nonempty string value, or `interval_minutes` with a positive
integer value. These predicates describe conditions; they do not prove they were met.
The conditions are combined with AND: all must hold. A field may occur only once,
so repeated predicates and conflicting values for the same field are rejected.
Validation does not resolve the conditions against a provider or revision.

This slice rejects provider interval lists and positive or conditional record status
because it cannot bind the declaration to both a provider and an admitted revision.
Unknown provider intervals are null, not an empty set. A future schema can support
positive interval claims only with independently validated provider and revision
bindings. A discovered provider is not proof that a particular pinned window
is readable. Reading bars within a window does not prove execution terms were visible
before a decision; that requires separately scoped evidence. This adapter produces no
such evidence and does not replace the existing evidence-dependent admission policy.
Policy entries are declarations, not independently verified evidence; exact evidence
bindings belong in the common envelope. The input consumer must validate this owner
schema in addition to the shared envelope and review public values independently;
the shared implementation may not yet accept nonempty extensions.
