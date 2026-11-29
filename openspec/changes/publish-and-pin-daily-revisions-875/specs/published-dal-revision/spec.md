# Published DAL revision

## Purpose

Defines portable, immutable, verifiable daily and metadata revisions owned by the DAL copy-export boundary.

## ADDED Requirements

### Requirement: Complete immutable revision identity
A revision SHALL pin capability id, schema version, exactly one source, revision id and content digest. Its immutable receipt SHALL list ordered relative file paths, sizes and per-file digests. The content digest SHALL use the existing revision model's canonical computation over capability id, schema version, source and ordered file list.

#### Scenario: Identity changes
- **WHEN** a receipt identity field or file entry is changed without updating its expected pinned identity
- **THEN** admission SHALL reject it before replay.

### Requirement: Safe relocatable paths
Receipt paths SHALL be nonempty normalized relative paths beneath the revision root, with no absolute paths, traversal, duplicate paths or symlinks escaping the root. Admission and reading SHALL enforce containment and reject unsafe paths before accessing their targets.

#### Scenario: Malicious paths
- **WHEN** a receipt contains an absolute path, parent traversal, duplicate or escaping symlink
- **THEN** admission SHALL fail without reading outside the revision root.

#### Scenario: Relocation
- **WHEN** an intact published revision is copied to another root
- **THEN** it SHALL admit with the same pinned identity and no source access.

### Requirement: Whole revision admission
Before exposing any replay data, admission SHALL validate the complete pinned identity, receipt and every listed file's existence, size and digest. Failure SHALL identify the offending entry where applicable and SHALL expose no partial revision.

#### Scenario: Missing or modified file
- **WHEN** any listed file is missing or has different bytes
- **THEN** admission SHALL reject the entire revision and name the file.

### Requirement: Pinned file reads
A replay SHALL read only the files from its admitted receipt, never a mutable latest pointer or an unlisted file. Published contents SHALL remain immutable for the lifetime of an admitted reader; mutation or replacement SHALL fail closed rather than return unverified bytes.

#### Scenario: Concurrent newer publication
- **WHEN** a newer revision appears after admission
- **THEN** the reader SHALL continue using only its originally admitted files.

### Requirement: Atomic cnequity copy publication
The cnequity provider SHALL export into a fresh isolated staging directory on the publication filesystem, validate the entire receipt and files, and publish the completed revision atomically without overwriting an existing revision. Failed or interrupted exports SHALL NOT expose a partial published revision.

#### Scenario: Failure before publication
- **WHEN** export, coverage validation or verification fails before the atomic publish
- **THEN** no final revision is visible and any existing revision remains unchanged.

#### Scenario: Concurrent or repeated identity
- **WHEN** the final revision destination already exists
- **THEN** publication SHALL NOT replace it and SHALL only reuse it after verifying identical complete identity and bytes; otherwise it SHALL fail.

### Requirement: Real source publication checkpoint
Implementation completion SHALL require a first real cnequity copy-publication with an explicitly named dataset and bounded request, full verification and replay from the published files. The checkpoint SHALL record source version, revision identity, coverage limits and sanitized evidence; unavailable source access SHALL leave this checkpoint blocked, not substituted with fixtures.

#### Scenario: Source unavailable
- **WHEN** the real source cannot be accessed or its output cannot be verified
- **THEN** the real publication checkpoint remains incomplete and the blocker is reported.
