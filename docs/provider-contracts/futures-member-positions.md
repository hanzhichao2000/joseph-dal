# Futures member positions

The capability is `futures-member-positions` and its schema version is `"1"`.
Use the exact exchange trading date and canonical internal physical symbol. Schema 1
accepts the shared `EXCHANGE.<letter root><YYMM>` format with a valid delivery month.
For example, use `CFFEX.IF2506` and normalize native three-digit exchange codes to
their four-digit internal suffix before publishing or reading. Product and
continuous aliases are outside this schema. Admission matches the entire physical
symbol and date. The publisher must verify the listing and trading date at source.

## Payload and coverage

Include `futures-member-positions.json` in the revision receipt. It is a JSON array
with at most one report for each symbol and trading date. A report contains:

- `symbol` and `trading_date` in `YYYY-MM-DD` format. Each pair defines one coverage cell.
- `observed_at`, the actual acquisition time as an ISO-8601 datetime with an offset.
- Optional `report_at`, the source report time as an ISO-8601 datetime with an offset.
- Optional `available_at` and `availability_evidence_sha256`, supplied together when
  evidence establishes availability under the consumer's policy. Keep them null or
  omit them when that evidence is unavailable.
- `evidence_sha256`, a nonempty list of lowercase SHA-256 digests for retained source
  evidence. The receipt digest binds these references and the normalized reports.
- `long` and `short`, the independently reported sides.

Each side contains `outcome` (`top20`, `short`, or `unproven`), `unit` (a nonblank
string when quantities are known), `ranking` (`source`, `derived`, or null), and
`rows`. A row contains a nonblank `member` identifier or name, `quantity` (a finite
nonnegative number or null), and optional positive integer `source_rank`. Duplicate
members and duplicate source ranks in a side fail validation. Zero is a quantity.
Only null represents an unknown quantity.

A `source` Top-20 side requires all ranks 1 through 20 with known quantities.
Known quantities for source-ranked rows must be nonincreasing in rank order.
A known unranked row cannot exceed the quantity at rank 20. Tied quantities
and unknown quantities outside the Top-20 may be retained.
A `derived` Top-20 side requires a `completeness_evidence_sha256` digest and the complete
eligible set with known quantities and at least 20 rows. DAL sorts that side by
descending quantity with ascending member identifier or name as the tie-break.
It preserves any supplied source rank separately. A `short` side requires the
completeness digest and fewer than 20 eligible rows, possibly zero. Quantities can
be unknown for members of a source-confirmed short side. Preserve incomplete
coverage as `unproven`. Consumers should check that both sides use the same unit
before combining their quantities.

Publish with the existing DAL revision publisher. The file provider's static or
class methods can delegate extraction to `member_positions_coverage` and streaming
to `iter_member_position_events`. The optional stream's UTC event timestamp is the
acquisition clock. A read requiring availability at a cutoff must use the
separate availability clock and evidence.

## Pinned offline read

Use `discover_batch_providers` with an explicitly trusted file provider for this
capability. Select the exact provider ID and pass the previously recorded receipt
as `pin`. For example, given `providers`, `provider_id`, `revision_root`, `pin`
and `run_dir` from the consumer's configuration:

```python
from datetime import date

from joseph_dal.futures_member_positions import read_member_positions

result = read_member_positions(
    [("CFFEX.IF2506", date(2025, 5, 20))],
    provider_id=provider_id,
    providers=providers,
    revision=revision_root,
    pin=pin,
    work_dir=run_dir,
)
report, = result.reports
print(result.revision.revision_id, report.long.outcome, report.short.outcome)
```

The result preserves request order and carries the admitted revision record.
A supplied timezone-aware `cutoff` requires evidence of availability no later
than that cutoff. Missing coordinates and unavailable reports raise the DAL's
`GapError`. A source, schema, or integrity mismatch fails the selected pin.
