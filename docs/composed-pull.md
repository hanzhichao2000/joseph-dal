# Composed pull profiles

This optional interface needs an installation policy and version-matched role
adapters. Adding a file under datasets.d never enables it. Installing the
host alone leaves the default unchanged. The examples under examples/composed
use synthetic bindings. They grant no rights.

## Inspection and migration

Run these in a provisioned, isolated installation with an approved profile path.
The first group only reads configuration and local evidence.

```sh
joseph-dal config validate --config config.toml
joseph-dal config show --config config.toml --json
joseph-dal config diff --config config.toml
joseph-dal pull all --config config.toml --preview
joseph-dal lake gaps --config config.toml --json
```

Inspect both sides of the diff, especially the end date, target, purpose and
dependency providers. Preserve fixed legacy dates unless deliberately changing
them. Use a separate profile directory for each active version. In-place edits
can invalidate the current or rollback digest. Activation and rollback affect
future invocations. They require explicit commands and an audited installation.

```sh
joseph-dal config activate --config config.toml
joseph-dal pull all
joseph-dal pull update
joseph-dal config rollback
```

Use an explicit v2 path to run without changing the default. For v2, preview,
discover and offline are read-only. Legacy offline behavior remains specific
to the legacy driver. With no read-only flag the command can incur charges.

| Selector | Output |
| --- | --- |
| all | Enabled IDs in declaration order |
| update | Same inventory with prior start and internal gaps |
| etf, futures, index | Exact asset category |
| index-futures or other nonreserved ID | One enabled dataset |
| --source ID | Matching outputs and their required dependencies |

Daily fund observations require calendar and catalog. Futures daily also
requires membership and lifecycle evidence. Minute data needs sessions and
the five-minute baseline for one-minute work. Terms are a separate output.
An explicit daily source never authorizes another provider to refresh the
calendar. A fixed roster does not establish all historical listings.

## Operator contract

The installation owns etc/joseph-dal/composition.json under the Python prefix.
Its directories constrain main files. It supplies canonical real principals,
cumulative limits, a private state directory, target aliases mapped to absolute
roots, parent control files, pending markers and exact discovery entry-point
distribution, version and value. The binding lookup is provider → asset → role.
Each binding declares fields, dependencies, the account and target, date and
market bounds, exchanges, products, frequencies, universes, purposes and
separate read, write and online permissions with expiry. Automatic grants
require explicit installation authorization. Digest grants use the per-partition
plan digest after dependencies have been verified. Keep secrets out of profiles.
See the isolated test harness in tests/test_pull_composed.py for the schema.

A separate installation audit, entry-isolation.json, binds the approved state,
principals, targets and plugins to the policy digest. It records an operator's
verified isolation of external entry points. A file alone cannot disable an
old scheduler or executable. Never supply that audit while another command
can bypass the gate. All participating processes must share the coordination
root. The first implementation also serializes disjoint writes. The STOP file
under state blocks execution. Do not remove unresolved journal records to retry.

## Data flow and verification

The resolver validates all enabled references before dispatch. The host orders
roles, checks the window and fixed evidence, compares field revisions and records
request intent before fetch. Each admitted discovery factory accepts a binding
and target. Its RoleAdapter must inspect and read back locally, supply canonical
keys and schedule evidence, enforce every send guard including child processes,
close the session before returning, conditionally publish against the parent,
and verify the exact registered, indexed version. Reconciliation must prove a
child's lineage and exact sealed contents. Unexplained parent drift blocks resume.
The journal is private and retains response data. Plan for its space and repeated
validation cost. Partitions must be bounded by the adapter.

Exit 0 means valid inspection or verified execution, 2 means incomplete and
1 means failure. JSON reports individual roles, expected field keys, gaps,
versions and requests. A null denominator leaves history uncertified. Counts
refer to adapter calls. Physical requests and provider quotas need separate
adapter validation. An observed row does not establish historical visibility,
adjustment convention, units or strategy readiness. The included synthetic
adapter exercises a temporary observation Lake and simulated futures leaves.
Live provider integrations and operational isolation require separate validation.

## Bounded provider calls

A partition may return next_keys in inventory and after each readback. Supply a
unique subset of the remaining fetchable keys. The preview shows the next
batch. Apply continues while readback makes progress and authorization and
budget hold. The adapter reports request_units per call (default 1). The
journal reserves the entire cost before authentication. The request count
still describes logical adapter calls. A provider needing authentication and
a separate query can charge two units.

A trusted manifest may supply first_listing per product. Earlier sessions
require explicit empty membership from each applicable evidence set.
For research ETF daily bindings only, allow_observed_inputs can allow a
verified local catalog and calendar even when historical coverage is unknown.
The adapter must report observed_material_satisfied. A fully processed
observation window can advance while history remains uncertified (exit 2).
Sealed gaps remain unknown and require separate reconciliation.

## Single-provider rollout

An installation can select one explicit refresh object with provider, plugin,
binding, target, dataset, start, end and lookback_days. Apply via ordinary
pull all or update. The host checks the stage's dataset, date bounds,
installation provenance and writer admission. The plugin owns the guarded
account lease and metering. A refresh returns its own status with exit 2 and
does not enter the regular planner. Live legacy commands in that installation
are excluded while the stage is present. Preview, offline and discovery skip
live refresh. Configurations without refresh retain their prior routing.
