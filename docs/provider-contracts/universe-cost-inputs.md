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

Each streamed row is a Python object containing `symbol` and `product` strings,
`listing_date` and `maturity_date` as `date` values, `known_at` as an aware
`datetime`, and `field_known_at` mapping each of `symbol`, `product`,
`listing_date`, and `maturity_date` to its own aware `datetime`.

Coverage is `Coverage(source, schema, cells, True, complete=True,
catalog_completeness=tuple(CatalogCompleteness(cell, revision_id, content_digest,
known_at) ...))`. There must be exactly one completeness evidence item for each
cell, bound to that revision's ID and digest. A product with no contracts still
has complete coverage and completeness evidence, but yields zero rows.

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
