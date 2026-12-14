"""Read dated cnequity constituent snapshots without inventing PIT eligibility."""

from __future__ import annotations

from collections import defaultdict
from collections.abc import Iterator
from datetime import UTC, date, datetime
from pathlib import Path

import pyarrow.parquet as pq
from joseph_api import RevisionRecord

from joseph_dal.coverage import Coverage, CoverageCell
from joseph_dal.index_constituents import IndexConstituentObservation, IndexConstituentSnapshot
from joseph_dal.protocols import CapabilityDeclaration
from joseph_dal.verify import AdmittedRevision, admit_revision

_CAPABILITY = "index_constituents"
_SOURCE = "cnequity@0.25.0"
_SCHEMA = "cne-contract-0.25.0"
_RECEIPT = "index_constituents.revision.json"


def _snapshots(revision: AdmittedRevision) -> dict[tuple[date, str], IndexConstituentObservation]:
    if (revision.record.capability_id, revision.record.source, revision.record.schema_version) != (
        _CAPABILITY,
        _SOURCE,
        _SCHEMA,
    ):
        raise ValueError("incompatible cnequity constituent revision")
    files = [item.path for item in revision.record.files if item.path.endswith(".parquet")]
    if not files:
        raise ValueError("constituent revision has no Parquet files")
    grouped: dict[tuple[date, str], list[tuple[str, datetime]]] = defaultdict(list)
    for path in files:
        with revision.open_verified(path) as data:
            for batch in pq.ParquetFile(data).iter_batches(
                columns=["index_symbol", "symbol", "as_of_date", "fetched_at"]
            ):
                for row in batch.to_pylist():
                    index, symbol, day, fetched = (
                        row[k] for k in ("index_symbol", "symbol", "as_of_date", "fetched_at")
                    )
                    if (
                        not isinstance(index, str)
                        or not index
                        or not isinstance(symbol, str)
                        or not symbol
                        or type(day) is not date
                    ):
                        raise ValueError("invalid constituent coordinate")
                    if not isinstance(fetched, datetime) or fetched.utcoffset() is None:
                        raise ValueError("missing constituent acquisition time")
                    grouped[(day, index)].append((symbol, fetched.astimezone(UTC)))
    result = {}
    for (day, index), rows in grouped.items():
        members = tuple(sorted(symbol for symbol, _ in rows))
        if len(set(members)) != len(members):
            raise ValueError("duplicate constituent in dated snapshot")
        snapshot = IndexConstituentSnapshot(
            snapshot_date=day,
            effective_from=day,
            effective_through=day,
            acquired_at=max(fetched for _, fetched in rows),
            known_at=None,
            members=members,
            complete=False,
            evidence_ref=f"{revision.record.revision_id}:{index}:{day.isoformat()}",
        )
        result[(day, index)] = IndexConstituentObservation(
            provider_code=index, membership=snapshot, weights=None
        )
    return result


class CnequityIndexConstituentsProvider:
    """File-only registration; coverage identifies stored snapshots, not PIT completeness."""

    provider_id = "cnequity_index_constituents"
    transports = ("file",)
    published_only = True
    receipt_name = _RECEIPT
    capabilities = (
        CapabilityDeclaration(
            capability_id=_CAPABILITY,
            source=_SOURCE,
            schema_version=_SCHEMA,
            history_mode="snapshot_with_backfill",
        ),
    )

    @staticmethod
    def compatible(revision: AdmittedRevision) -> bool:
        r = revision.record
        return (r.capability_id, r.source, r.schema_version) == (_CAPABILITY, _SOURCE, _SCHEMA)

    @staticmethod
    def coverage(revision: AdmittedRevision) -> Coverage:
        return Coverage(
            _SOURCE,
            _SCHEMA,
            frozenset(CoverageCell(_CAPABILITY, day, index) for day, index in _snapshots(revision)),
            True,
        )

    @staticmethod
    def iter_events(
        revision: AdmittedRevision, capability: str
    ) -> Iterator[tuple[CoverageCell, datetime, IndexConstituentObservation]]:
        if capability != _CAPABILITY:
            raise ValueError("unsupported capability")
        events = []
        for (day, index), obs in _snapshots(revision).items():
            membership = obs.membership
            assert isinstance(membership, IndexConstituentSnapshot)
            events.append((CoverageCell(capability, day, index), membership.acquired_at, obs))
        yield from sorted(events, key=lambda e: (e[1], e[0].day, e[0].symbol))


def read_published_index_constituents(
    root: Path, *, index: str, day: date, expected_record: RevisionRecord
) -> IndexConstituentObservation | None:
    """Read one pinned historical snapshot; this does not establish PIT completeness."""
    if not isinstance(index, str) or not index or type(day) is not date:
        raise ValueError("index and date are required")
    root = Path(root)
    revision = admit_revision(root, (root / _RECEIPT).read_text(), expected_record)
    return _snapshots(revision).get((day, index))
