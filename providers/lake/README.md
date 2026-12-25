# Local snapshot reader

Install `joseph-dal-lake` alongside its matching DAL host. Each
`joseph_dal.providers` entry is a file-only batch factory. Select only the
needed entries and pass a root path string and an externally pinned
manifest SHA-256 for each. One entry spans both sides of a source cutover.

```python
from joseph_dal.batch import select_preflight
from joseph_dal.export import discover_export_providers

name = "lake_spot_bar"
providers = discover_export_providers(
    [name], provider_settings={name: {"root": str(root), "pin": pin}}
)
_, prepared = select_preflight(demand, [name], providers, work_dir=work, cache_dir=cache)
_, replay = select_preflight(
    demand,
    [name],
    providers,
    work_dir=replay_work,
    manifest=prepared.manifest,
    read_policy="strict_local",
)
```

Other entries are `lake_spot_bar_minute`, `lake_future_bar`,
`lake_future_bar_minute`, `lake_future_contract_catalog`,
`lake_execution_terms` and `lake_trading_calendar`. Use a single field layout
and interval per pin. The default reader retains legacy schema support.
For version 2 daily futures and catalogs or version 1 execution terms
use explicit batch registration with the matching registry and factory
settings. For example, given a pinned terms snapshot, register it with

```python
import joseph_dal_lake
from joseph_dal.batch import discover_batch_providers
from joseph_dal.schemas import default_registry

name = "lake_execution_terms"
providers = discover_batch_providers(
    [joseph_dal_lake],
    provider_ids={name},
    schemas=default_registry(futures_v2=True),
    provider_settings={name: {"root": str(root), "pin": pin, "futures_v2": True}},
)
```

The plugin never falls back to a live source. A missing pin, conflicting layout,
invalid partition or out-of-scope fetch fails closed.

The plugin has no cache. Every fetch validates the pinned snapshot.
The DAL host requires its normal file preparation cache. Keep the
host's cache and work directories outside the source lake. The host
can reuse prepared revisions under the same pin and strict replay
reads those revisions. The source identity includes the pin. Original
source, acquisition time and revision remain in the row metadata.
This reader confers no exception to governed admission checks.
