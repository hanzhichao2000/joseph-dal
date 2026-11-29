# Proposal

## Why

Daily and metadata inputs need reproducible, verified local replay rather than implicit live refetch. The DAL already has a revision record, file verification and a copy-export provider, but lacks atomic publication, exact coverage admission and an enforced replay orchestration boundary.

## What Changes

- Reuse the existing revision record and verifier, hardening full identity, safe paths, whole-revision admission and receipt-pinned reads.
- Add DAL-host preflight, exact coverage and gap planning, append-only request outcomes, policy enforcement and replay manifests.
- Make cnequity copy-export stage and atomically publish verified revisions; prove a first real publish as an implementation checkpoint.
- Keep `live` as the default; provide `strict_local` and `local_first` without changing consumer applications.
- Defer external zero-copy and holds. No changes to consumer applications or live services and no consumer-side wiring are included.

## Capabilities

### New Capabilities

- `published-dal-revision`: immutable copy-owned revision publication, identity, admission and pinned reads.
- `dal-preflight`: exact coverage, gap handling and durable request outcomes.
- `pinned-dal-replay`: host policy enforcement and manifest-backed local replay.

### Modified Capabilities

None; this repository has no existing OpenSpec capability inventory.

## Impact

DAL host protocols, discovery, verification and tests; the cnequity provider's copy-export and tests; DAL documentation. The existing `joseph-api` revision model is an external dependency: retain its current contract or explicitly block if required behavior cannot be achieved without an API change. No new consumer, live service, lake service, zero-copy or hold implementation is authorized.
Output and evidence must not expose private paths, credentials or proprietary data.
