# Design

## Context

`joseph_api.RevisionRecord` already supplies identity, ordered files and canonical content digest. `verify_revision` checks files and content digest but currently does not establish a caller-pinned full identity or safe path containment. The cnequity provider currently exports directly into the requested output directory and its window is explicitly not a completeness guarantee. Host discovery instantiates entry points before `admit`, and the provider declares both live and file transports. These behaviors must not be mistaken for strict-local enforcement.

## Goals / Non-Goals

**Goals:** Extend the DAL host and existing provider using their existing ownership boundaries; make data and execution evidence independently checkable and portable.

**Non-Goals:** Consumer integration, live service changes, orders/fills parity, external zero-copy and holds, a new lake or catalog, and changes to joseph-api. If the pinned API cannot represent the required contract, stop and report the dependency rather than silently changing another repository.

## Decisions

### Identity, admission and pinned reads

Reuse the existing JSON-safe record and canonical digest instead of inventing a competing model. Pin all five identity fields in the run input and manifest and compare them against the parsed receipt; validate strict schema, canonical ordering, unique safe relative paths, and each file's size and digest before exposing data. The content digest remains the existing model's computation; revision id and other identity fields are separately compared, not presumed covered by it. Reject path traversal, absolute paths and escaping symlinks before reading; protect against path substitution between checking and opening using directory-relative no-follow operations or equivalent secure handles. Retain stable admitted file handles or enforce immutable storage plus re-verification at consumption to fail closed on mutation. Reading a mutable latest pointer or only the first file is insufficient. Whole-revision verification may read bytes for hashing but must not expose data before all checks pass.

### Discovery and replay separation

Classify transport from host-controlled static registration metadata before loading entry-point code or constructing a provider; reject absent, ambiguous or live/mixed metadata under strict-local. A file-only host reader opens verified receipts directly, without instantiating cnequity or any other live provider. Count live construction attempts and calls made by host preflight; if host counts cannot be established, strict-local fails. Trusted callback activity is not instrumented. This replaces the existing post-construction `admit` guard, which is too late. Live remains default, and `on_gap` defaults to dispatch; reject builds no physical request. Unknown policy fails before discovery. No source-specific literals belong in generic host orchestration.

### Exact coverage and durable outcomes

Represent demand and coverage at capability/date/symbol granularity, with an explicit non-symbol or snapshot key where applicable. Coverage must derive from validated revision evidence and actual contents, never just the receipt window, footer bounds, or a calendar-unverified prefix. Missing, unknown, empty and partial cells remain uncovered unless a capability-specific verified proof establishes coverage. Write a durable per-run append-only asked event before dispatch and append correlated outcomes after response; a crash leaves asked unresolved, not an authorization to replay the old request. Subsequent runs independently compute fresh gaps. Preserve exact returned and missing cells; partial results cannot claim a whole cell.

### Local-first and manifests

Verify existing pins, compute gaps, fetch only uncovered cells, publish new source-specific revisions, admit those revisions, recompute exact coverage, and only then replay. Failed admission, incomplete coverage or publication prevents replay; no in-flight source fallback or mutation of an old revision. Persist a run manifest for every policy with policy, full pins, reused/new provenance, exact gap report, construction and call counts; strict-local asserts zero host live constructions only when host instrumentation is complete. The manifest does not prove network isolation. A failed or interrupted run retains available failure/asked evidence rather than claiming success.

### Copy-export transaction

Create a unique private staging directory under the same publication filesystem. Export all data and coverage evidence there, construct the receipt, verify whole revision and coverage, then atomically publish using a no-replace operation. Existing destination reuse requires verifying full identity and bytes; any mismatch fails. Cleanup only the operation's own staging directory; crash remnants are not published and are not automatically trusted. Concurrent writers must never replace a winner. Copy ownership avoids needing an external retention hold. The current calendar-unverified limitations remain honest; exact coverage is not inferred from date bounds.

### Real checkpoint and scope

Use an operator-provided real cnequity source, a named supported dataset and bounded demand for one first publish. Record sanitized source version, full revision identity, actual verified coverage, and commands/results; run pinned replay of the published bytes with the live service stopped and network access disconnected. Fake provider tests establish deterministic failure paths but do not replace real evidence. No remote operation is authorized by this proposal itself; inability or lack of authorization leaves the checkpoint blocked. Consumer wiring, batch CLI, service changes and business-result parity are excluded. External zero-copy and hold require a separately authorized future design and retention/host qualification.

## Risks / Trade-offs

- [Exact cell proof may not exist for every cnequity dataset] → report gaps or unsupported coverage; do not infer from a window.
- [Metadata registration or immutable file handles may require protocol changes] → keep compatibility explicit and fail closed for strict-local; do not silently edit joseph-api.
- [Concurrent mutation and path races invalidate admission] → use secure handles or equivalent immutable verified reads, and test race and symlink cases.
- [Real source and network may be unavailable] → keep the checkpoint incomplete with the precise blocker; fixtures are not evidence of real publication.
- [Atomic rename durability differs by filesystem] → stage on the destination filesystem, use no-replace semantics and document/test crash boundaries; reject unsupported environments rather than overwrite.

## Migration Plan

1. Add compatible host admission, publication and tests alongside existing exports; document the policy and any API changes.
2. Exercise synthetic end-to-end paths, then the separately authorized real source checkpoint. Publish only fully verified copies.
3. Keep `live` default for existing callers. Roll back by stopping use of the new host orchestration; never delete or rewrite published revisions as a rollback shortcut.
