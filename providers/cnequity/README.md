# CNE row migration helpers

The `joseph_dal_cnequity.rows` functions accept an independently admitted legacy
revision and return a DAL `RowProviderSpec`. Register the spec with DAL's
`register_row_provider` before publishing rows. These helpers migrate data already
present in a pinned revision; they do not acquire new data from the lake. Source
identity includes the input revision digest. The index helper retains incomplete
membership and acquisition evidence. DAL decodes the stored observation for its
index consumer, which still refuses to treat incomplete membership as PIT data.

`register_etf_bundle_adapter()` returns DAL's read-only legacy adapter for the
existing ETF parquet bundle. Admission requires the caller's independent expected
record. Existing provider readers remain available during migration.
