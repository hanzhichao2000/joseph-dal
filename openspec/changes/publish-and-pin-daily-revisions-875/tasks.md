# Tasks

All tasks are DAL host or cnequity provider only. Existing revision model, verifier and copy-export are starting points, not greenfield replacements. External operations require separate authorization.

## 1. Revision identity and admission

- [x] 1.1 Reuse the existing revision model and harden receipt parsing, full five-field pin comparison and canonical digest validation; verify round trips, unknown fields, mismatched identity and source isolation with tests.
- [x] 1.2 Enforce normalized safe relative paths, duplicate rejection and secure containment through verification and opening; verify absolute paths, traversal, symlink escapes, substitutions and relocation with tests.
- [x] 1.3 Admit whole revisions before exposing data and read only pinned files with mutation-safe handling; verify missing/tampered files, post-admission mutations, unlisted files and concurrent newer publication fail or remain pinned as specified.
- [x] 1.4 Document receipt identity, digest, layout, immutable storage and admission API in DAL documentation; verify examples against actual test fixtures.

## 2. Host preflight and policy

- [x] 2.1 Implement exact demand and admitted coverage representation including capability-specific non-symbol and snapshot cells; test interior date/symbol gaps, unsupported coverage and unverified calendar prefixes.
- [x] 2.2 Add dispatch/reject planning, default dispatch and invalid-policy rejection before discovery; test exact gap reporting, no physical request under reject and unchanged live default.
- [x] 2.3 Enforce trustworthy transport classification prior to entry-point loading and provider construction, with a separate file-only reader; test live, mixed and unknown metadata rejection and constructor/entry-point side-effect sentinels.
- [x] 2.4 Persist append-only durable asked and correlated received/empty/partial events with exact cells; test interruption, empty and partial outcomes and fresh gap computation.
- [x] 2.5 Add a per-policy manifest with full pins, coverage gaps and reused/new distinction. Assert zero host live constructions under strict-local and fail closed on unknown host counts. Do not assert zero activity inside callbacks.
- [x] 2.6 Document policies, coverage semantics, transport registration and manifest/event contracts; verify runnable DAL examples and default compatibility tests.

## 3. Cnequity publication and local-first

- [x] 3.1 Change copy-export to unique same-filesystem staging, complete validation and atomic no-replace publication; test failure, interruption, concurrent publishers, same-identity reuse and conflicting destination without exposing partial output.
- [ ] 3.2 Derive honest exact coverage from validated export evidence without inferring completeness from window or calendar-unverified prefix; test missing symbol/date, partial, sparse and unsupported datasets.
- [x] 3.3 Implement local-first orchestration: reuse verified revisions, fetch only gaps, publish and admit new revisions, recompute coverage and replay; test partial fills, failed publication, remaining gaps and distinct sources.
- [x] 3.4 Document provider copy ownership, publication transaction, recovery limits and unsupported coverage; verify examples against provider integration tests.

## 4. DAL integration and real checkpoint

- [x] 4.1 Exercise fixed-input live versus offline strict-local DAL row and coverage parity, zero host live constructions, plus missing-cell and corrupt-file rejection; verify end-to-end tests and manifests.
- [ ] 4.2 With separately authorized real source access, publish the first real cnequity dataset for a named bounded demand, verify whole revision, and replay it offline with the live service stopped and network access disconnected; record sanitized source version, identity, verified coverage and command results. If unavailable, retain this task unchecked and report the blocker; fixtures do not substitute.
- [x] 4.3 Run repository local checks and fresh wheel installation checks from AGENTS.md, plus the public keyword check; record commands and results and inspect resulting worktree status.

## Workflow follow-up

- Consumer-side and live service changes are out of scope. Zero-copy and external holds need a separate authorized change.
