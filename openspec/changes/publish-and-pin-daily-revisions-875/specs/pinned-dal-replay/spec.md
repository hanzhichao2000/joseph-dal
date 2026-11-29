# Pinned DAL replay

## Purpose

Defines DAL-host read policies, admitted revision replay and verifiable run manifests without consumer-specific behavior.

## ADDED Requirements

### Requirement: Explicit host read policy
The DAL host SHALL accept `live`, `strict_local` and `local_first` read policies, defaulting to `live`. It SHALL reject an unknown value before provider construction or source I/O. The default live path SHALL preserve existing live dispatch behavior.

#### Scenario: Default and invalid policy
- **WHEN** the caller omits the policy
- **THEN** the host SHALL use live dispatch.
- **WHEN** the caller specifies an unknown policy
- **THEN** the host SHALL reject it before provider construction or I/O.

### Requirement: Strict local preconstruction enforcement
Under `strict_local`, provider discovery SHALL use trustworthy transport metadata available without constructing or invoking the provider. A live, mixed live/file, unknown or unclassified provider SHALL be rejected before provider construction and I/O. A separately classified file-only reader SHALL consume admitted revisions without constructing a live provider.

#### Scenario: Mixed provider entry point
- **WHEN** strict-local discovery encounters a provider with live and file transports
- **THEN** it SHALL reject that provider before its constructor or entry-point loading can cause source I/O.

### Requirement: Strict local rejects gaps
Strict-local replay SHALL admit all pinned revisions as whole units and reject every uncovered demanded cell before physical request construction. Host preflight SHALL NOT construct or dispatch a live adapter.

#### Scenario: Required cell missing
- **WHEN** a required cell is not covered by admitted revisions
- **THEN** preflight SHALL report its identity and stop before dispatch or live provider construction.

### Requirement: Local first fills only gaps
Local-first SHALL verify and admit reusable revisions, compute exact gaps, fetch only those gaps from the configured source, publish immutable new revisions, verify and admit them, then recompute coverage before replay. Any remaining gap or failed publication SHALL block replay. Existing revisions SHALL NOT be modified or combined across sources into one revision.

#### Scenario: Partial existing coverage
- **WHEN** admitted revisions cover only part of the demand
- **THEN** only uncovered cells are fetched and published, and replay starts only after all demand is covered by admitted revisions.

### Requirement: Replay manifest and zero host live constructions
Every run SHALL produce a manifest recording policy, full admitted identities, reused versus newly published revisions, exact gap report and host live counters. Strict-local success SHALL record a verifiable assertion of zero host live constructions; missing or unreliable host counters SHALL fail closed. Activity inside trusted callbacks is not asserted.

#### Scenario: Strict local replay offline
- **WHEN** all demand is covered, the live service is stopped and network access is disconnected
- **THEN** replay SHALL succeed from admitted files and its manifest SHALL assert zero host live constructions.

#### Scenario: Unprovable live count
- **WHEN** the host cannot establish the strict-local host live counters
- **THEN** the run SHALL fail and SHALL NOT assert zero.

### Requirement: DAL data parity
For identical fixed source bytes and demand, live and admitted strict-local paths SHALL return equivalent normalized DAL data and coverage. Application orders, fills and account results are outside this DAL change.

#### Scenario: Same fixed input
- **WHEN** identical data is read live and from an admitted revision
- **THEN** normalized rows and declared coverage SHALL match.
