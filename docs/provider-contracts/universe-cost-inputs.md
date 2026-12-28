# Universe and execution-cost provider inputs

These contracts describe inputs published as verified revisions for batch consumers.
See `tests/test_universe_cost_provider_contract.py` for an executable reference.
Coverage cells are matched exactly, including their symbol.

## Execution costs

The capability is `execution-costs` and its schema version must be `"1"`.
`ExecutionCostInputs(revision)` reads admitted row partitions directly. Rows use `day` for the
trading date, `symbol` for the instrument, and `known_at` for the visibility time.
Legacy pinned revisions use a bare `execution-costs.json` array. Each record contains:

- `symbol`: nonempty string; `trading_date`: `YYYY-MM-DD` string.
- `known_at`: ISO-8601 datetime with an offset.
- `rate`, `fixed_per_lot`: finite numbers at least zero; `multiplier`: finite number greater than zero.
- Optional `close_rate`, `close_today_rate`, `close_fixed_per_lot`,
  `close_today_fixed_per_lot`: finite numbers at least zero.

No other keys are allowed. Rates and fixed-per-lot values without a close
qualifier describe opening fees; the close and close-today fields describe their
respective closing fees. `fee(symbol, day, at)` selects the latest record known
at or before the aware query time and fails if none is available. Records are
parsed and validated once when the inputs are constructed from the admitted
revision; later lookups serve that verified snapshot without re-reading the file.

Coverage is `Coverage(source, "1", frozenset({CoverageCell("execution-costs", day, None)}), True)`.
The cost coverage cell has `symbol=None`. `iter_events` yields
`(CoverageCell("execution-costs", day, None), known_at, record)` with the event timestamp converted to UTC. All stream event timestamps must be aware UTC datetimes; field clocks may retain their offsets.

## Contract catalog

Each ordinary streamed row contains `symbol` and `product` strings, `listing_date`
and `maturity_date` as `date` values, `known_at` as an aware `datetime`, and
`field_known_at` mapping each present field to its own aware `datetime`.

Coverage is `Coverage(source, schema, cells, True, complete=True,
catalog_completeness=tuple(CatalogCompleteness(cell, revision_id, content_digest,
known_at) ...))`. There must be exactly one completeness evidence item for each
cell, bound to that revision's ID and digest. A product with no contracts still
has complete coverage and completeness evidence, but yields zero rows.

`RowFetchResult` accepts `research_mode=True` with `catalog_members`, a mapping from
each product-session catalog cell to the independent, complete tuple of canonical
contracts. Supply `catalog_evidence` for the same cells: each entry contains a
nonempty `source`, a lowercase 64-character `receipt_sha256`, an independently
extracted sorted `contracts` tuple, `fetched_at` as an actual UTC datetime or None,
and a nonempty `availability_convention`. The producer verifies its original
source closure before supplying this projection; DAL does not parse that source.
The evidence, member tuple and rows must match exactly, including an explicit empty
tuple for a covered empty session. DAL binds this set to the revision and verifies it again
on explicit `iter_research_catalog` reads at a timezone-aware cutoff. Those reads
may preserve a missing listing date; normal reads refuse research revisions. The
research clock is an assumption, not historical publication evidence.

To admit a pinned research catalog offline, set `read_policy="strict_local"`,
provide the catalog revision or a fixed bundle, and explicitly set
`research_catalog_cutoff` on `AdmissionRequest` to an aware decision cutoff.
The cutoff must not exceed any consumer cutoff. Admission verifies the pinned
product-session set before selection or a physical member proof can use it.
An absent listing date stays absent, cannot establish listing age, and is valid
only for the evidenced session. Standard admission without this option rejects
research revisions, including after the same revision was used for research.
A fixed bundle may expose an unrelated ordinary role, such as a trading calendar,
without a research cutoff. DAL still verifies any unrequested research catalog
at its recorded export cutoff, but that integrity check does not admit catalog
rows, member proofs or execution terms. A later catalog or trading request must
explicitly supply its own research cutoff and the required proof. An execution-terms
request in a bundle containing a research catalog must request physical member
proofs, even if it supplies a contract binding. Ordinary independent terms remain
available under their existing rules.

Research provenance warns that historical availability is unknown. Lake snapshot
inputs require actual UTC acquisition evidence; unknown acquisition remains unknown
and cannot be published as a snapshot.

A row provider supplies this evidence through `RowFetchResult.completeness`, a mapping
from each fetched cell to the aware time its enumeration was known complete. It is accepted
only for `future-contract-catalog`, is stored in the revision as `catalog-completeness.json`
(covered by the content digest), and coverage is complete only when every covered cell has
evidence; revisions without it report incomplete coverage as before.

## Contract observations

Each streamed row is a Python object with `symbol` as a string and
`trading_date` as a `YYYY-MM-DD` string. `open_interest`, `volume`, and `close`
are objects with `known_at` as an aware `datetime` and `value` as a finite,
nonnegative number; open interest is normally an integer. The row's symbol and
date must equal the corresponding observation cell's symbol and day.
Row providers may instead emit the row shape: `day` as a `datetime.date`
equal to the cell day, flat `open_interest`, `volume`, and `close` values, and
a `field_known_at` mapping with one aware clock per field. Admission wraps each
flat field with its own clock; a field without a clock is not usable.
Coverage is `Coverage(source, schema, cells, True)`.

## Visibility

All clocks must be timezone-aware. At a decision cutoff, catalog completeness,
the catalog row clock, each catalog field clock, and each required observation
field clock must be at or before the cutoff (`known_at <= cutoff`). A provider
should report missing field clocks as coverage gaps rather than emit `None`.
The futures filter rejects late or missing required field clocks. Admission of
catalog and observation rows alone does not perform all field-clock checks.

Cost rows can retain a `provenance` mapping for source evidence. It remains
available through the row reader and is excluded from fee calculations.

Fixed research catalog receipts follow the same scope separation as snapshots:
DAL verifies the complete revision and its independent evidence, then applies the
consumer cutoff only to requested product-session cells. Pinned revisions with no
visible cells still undergo integrity verification and contribute empty coverage.
A bundle may verify an
unrequested research receipt for integrity without admitting its rows; execution
terms in that bundle still require explicit research admission and member proofs.
