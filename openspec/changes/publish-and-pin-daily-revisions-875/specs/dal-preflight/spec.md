# DAL preflight

## Purpose

Defines exact demand coverage, fail-closed gap planning and durable source request evidence at the DAL host boundary.

## ADDED Requirements

### Requirement: Exact coverage and gaps
Preflight SHALL compare each demanded capability, date and symbol cell, or the explicit capability-specific equivalent for non-symbol or snapshot data, against verified admitted coverage. Requested windows, date bounds and unverified calendar prefixes alone SHALL NOT establish coverage. Unknown or partial coverage SHALL be a gap.

#### Scenario: Missing interior cell
- **WHEN** a revision spans the requested dates but lacks a required symbol on an interior date
- **THEN** preflight SHALL report that exact uncovered cell.

#### Scenario: Unverified calendar prefix
- **WHEN** a provider marks part of its requested window calendar-unverified
- **THEN** preflight SHALL NOT infer complete coverage for that prefix.

### Requirement: Gap dispatch policy
The planner SHALL accept `on_gap` values `dispatch` and `reject`, defaulting to `dispatch`. Reject SHALL report all uncovered cell identities before building a physical request; dispatch SHALL plan only uncovered cells.

#### Scenario: Reject gap
- **WHEN** reject planning finds missing cells
- **THEN** it SHALL name their dataset, date and symbol where applicable and build no physical request.

### Requirement: Append-only request outcomes
Before dispatch, preflight SHALL durably append an `asked` event identifying run, request and exact cells. It SHALL append, never overwrite, correlated `received`, `empty` or `partial` outcomes after response, including exact observed coverage. An interruption SHALL leave the prior asked event intact.

#### Scenario: Interrupted request
- **WHEN** execution stops after dispatch but before a response
- **THEN** its durable asked event remains and its unresolved cells are not assumed covered.

#### Scenario: Partial or empty response
- **WHEN** only part or none of the requested coverage is proven
- **THEN** the outcome SHALL be partial or empty respectively and unproven cells SHALL remain gaps for later preflight.

### Requirement: Coverage comes from admitted data
Only coverage proved from an admitted revision and its validated coverage metadata or contents SHALL satisfy replay demand. Preflight SHALL report invalid revisions as admission failures rather than silently treating their contents as covered.

#### Scenario: Damaged revision
- **WHEN** a pinned revision fails its whole-revision verification
- **THEN** preflight SHALL reject it, identify the failure, and not admit partial coverage.
