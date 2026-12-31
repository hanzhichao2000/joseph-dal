"""Vendor-neutral offline readers for DAL revision layouts."""

from __future__ import annotations

import json
from collections.abc import Callable, Iterator, Mapping, Sequence
from dataclasses import replace
from datetime import datetime, timedelta
from pathlib import Path
from typing import Any

from joseph_api import RevisionRecord

from joseph_dal.batch import BatchProviderRegistration, select_preflight
from joseph_dal.capability_ids import MINUTE_CAPABILITY_IDS
from joseph_dal.contract_binding import contract_binding_scope
from joseph_dal.coverage import CoverageCell
from joseph_dal.export import _chunk_work_dir, _demand_from_json
from joseph_dal.partitioned import read_partition_manifest
from joseph_dal.row_provider import RowProviderSpec
from joseph_dal.row_registration import register_row_provider
from joseph_dal.schemas import default_registry
from joseph_dal.streaming import Stream, _plan_segments, open_stream
from joseph_dal.verify import AdmittedRevision, admit_receipt_file

_VECTOR_BATCH_ROWS = 8192


def _document(manifest: Mapping[str, Any] | str | Path) -> dict[str, Any]:
    if isinstance(manifest, (str, Path)):
        value = json.loads(Path(manifest).read_text())
    else:
        value = dict(manifest)
    if not isinstance(value, dict) or value.get("status") != "complete":
        raise ValueError("local reader requires a complete export manifest")
    chunks = value.get("chunks")
    if not isinstance(chunks, list) or not chunks:
        raise ValueError("local reader requires a nonempty export")
    if any(not isinstance(chunk, dict) or chunk.get("status") != "success" for chunk in chunks):
        raise ValueError("local reader requires successful export chunks")
    expected = value.get("expected_chunks")
    if not isinstance(expected, list):
        raise TypeError("export manifest lacks expected chunks")
    expected_keys = [(item["start"], item["end"]) for item in expected]
    chunk_keys = [(chunk["window"]["start"], chunk["window"]["end"]) for chunk in chunks]
    if len(set(expected_keys)) != len(expected_keys) or len(set(chunk_keys)) != len(chunk_keys):
        raise ValueError("duplicate export chunk window")
    if sorted(expected_keys) != sorted(chunk_keys) or len(expected_keys) != len(chunk_keys):
        raise ValueError("export manifest does not cover all expected chunks")
    demand = [cell for chunk in chunks for cell in _demand_from_json(chunk["demand"])]
    if len(set(demand)) != len(demand):
        raise ValueError("duplicate export demand cell")
    return value


def _registration(
    provider_id: str,
    record: RevisionRecord,
    admitted: Any,
    demand: list[Any],
) -> BatchProviderRegistration:
    fields = json.loads(admitted.read_bytes("row-fields.json"))
    intervals = tuple(sorted({cell.interval for cell in demand if cell.interval is not None}))
    registry = default_registry()
    schema = registry.for_capability(record.capability_id)

    def refuse(_: Any) -> list[Any]:
        raise PermissionError("local reader cannot acquire data")

    spec = RowProviderSpec(
        provider_id=provider_id,
        capability_id=record.capability_id,
        fields=tuple(fields),
        pit_fields=tuple(name for name in schema.pit_fields if name in fields),
        cell_key=lambda _: (_ for _ in ()).throw(
            PermissionError("local reader has no cell mapper")
        ),
        fetch=refuse,
        source_identity=record.source,
        transports=("file",),
        supported_intervals=intervals,
    )
    if record.schema_version != schema.schema_version:
        raise ValueError(f"unsupported revision schema: {record.schema_version}")
    return register_row_provider(
        spec,
        registry=registry,
        transports=("file",),
        published_only=True,
    )


def _export_registration(
    doc: Mapping[str, Any], provider_id: str | None = None
) -> BatchProviderRegistration:
    chunks = doc["chunks"]
    identities = {
        (chunk.get("source"), chunk.get("schema_version"), chunk.get("capability_id"))
        for chunk in chunks
    }
    if len(identities) != 1:
        raise ValueError("local reader requires one revision identity")
    source, schema_version, capability = next(iter(identities))
    if doc.get("capability") != capability:
        raise ValueError("export capability does not match its chunks")
    first = chunks[0]["revisions"][0]
    record = RevisionRecord.model_validate(first["record"])
    if (record.source, record.schema_version, record.capability_id) != (
        source,
        schema_version,
        capability,
    ):
        raise ValueError("export chunk identity does not match its receipt")
    admitted = admit_receipt_file(Path(first["root"]), "receipt.json", record)
    demand = [cell for chunk in chunks for cell in _demand_from_json(chunk["demand"])]
    return _registration(provider_id or doc["provider"], record, admitted, demand)


def open_export(
    manifest: Mapping[str, Any] | str | Path,
    *,
    work_dir: Path | None = None,
    research_catalog_cutoff: datetime | None = None,
) -> Stream[Any, Any]:
    doc = _document(manifest)
    research = doc.get("research_catalog_cutoff")
    if research is not None and (
        doc["capability"] != "future-contract-catalog" or research_catalog_cutoff is None
    ):
        raise ValueError("research export requires an explicit research cutoff")
    if research is None and research_catalog_cutoff is not None:
        raise ValueError("research cutoff requires a research catalog export")
    registration = _export_registration(doc)
    if research is not None:
        assert research_catalog_cutoff is not None
        if not isinstance(research, str) or datetime.fromisoformat(research).utcoffset() is None:
            raise ValueError("invalid research export cutoff")
        from joseph_dal.row_registration import _research_catalog_registration

        registration = _research_catalog_registration(registration, research_catalog_cutoff)
    revisions = _prepare_export(doc, registration, work_dir)
    return open_stream(
        revisions, doc["capability"], cutoff=research_catalog_cutoff, isolate_binding=True
    )


def _prepare_export(
    doc: dict[str, Any], registration: BatchProviderRegistration, work_dir: Path | None
) -> list[Any]:
    provider_id = registration.provider_id
    revisions: list[Any] = []
    for chunk in doc["chunks"]:
        demand = _demand_from_json(chunk["demand"])
        with _chunk_work_dir(work_dir) as replay_work, contract_binding_scope(None):
            _, result = select_preflight(
                demand,
                [provider_id],
                {provider_id: registration},
                work_dir=replay_work,
                manifest=chunk,
                read_policy="strict_local",
                persist_manifest=False,
                contract_binding=None,
            )
        revisions.extend(result.revisions)
    return revisions


def _scan_minute_export(
    manifest: Mapping[str, Any],
    check: Callable[[datetime, dict[str, Any]], None],
    check_batch: Callable[[list[tuple[datetime, dict[str, Any]]]], None] | None = None,
) -> bool:
    """Fuse scope-only checks with the local decoder. Publish no events.

    The observer belongs to this registration only. Preflight may scan a
    different physical scope from the final selection. In that case discard
    all observations and fall back to the ordinary stream.
    """
    doc = _document(manifest)
    if (
        doc.get("research_catalog_cutoff") is not None
        or doc["capability"] not in MINUTE_CAPABILITY_IDS
    ):
        return False
    registration = _export_registration(doc)
    original = registration.provider
    scans: list[
        tuple[AdmittedRevision, frozenset[CoverageCell], datetime | None, datetime | None]
    ] = []
    errors: list[ValueError] = []
    observer: Callable[[datetime, dict[str, Any]], None] | None = check

    class Observed(original):  # type: ignore[valid-type,misc]
        @staticmethod
        def iter_events_scoped(
            revision: AdmittedRevision, capability: str, *, cells: frozenset[CoverageCell]
        ) -> Iterator[tuple[CoverageCell, datetime, Any]]:
            assert observer is not None
            first = last = None
            buffer: list[tuple[datetime, dict[str, Any]]] = []
            for cell, stamp, row in original.iter_events_scoped(revision, capability, cells=cells):
                yield cell, stamp, row
                if cell not in cells or errors:
                    continue
                try:
                    if not isinstance(stamp, datetime) or stamp.utcoffset() != timedelta(0):
                        raise ValueError("event time must be timezone-aware UTC")
                    if last is not None and stamp < last:
                        raise ValueError("event time decreased")
                    first = first or stamp
                    last = stamp
                    if check_batch is None:
                        check(stamp, row)
                    else:
                        buffer.append((stamp, row))
                        if len(buffer) >= _VECTOR_BATCH_ROWS:
                            pending = buffer
                            buffer = []
                            check_batch(pending)
                except ValueError as exc:
                    failure = exc
                    if check_batch is not None and buffer:
                        # Buffered rows precede this failure and the row path
                        # would have validated them first.
                        pending = buffer
                        buffer = []
                        try:
                            check_batch(pending)
                        except ValueError as earlier:
                            failure = earlier
                    errors.append(failure)
            if check_batch is not None and buffer and not errors:
                pending = buffer
                buffer = []
                try:
                    check_batch(pending)
                except ValueError as exc:
                    errors.append(exc)
            scans.append((revision, cells, first, last))

    try:
        revisions = _prepare_export(doc, replace(registration, provider=Observed), None)
        if len(scans) != len(revisions) or any(
            item.revision is not revision or item.scope != cells
            for item, (revision, cells, _, _) in zip(revisions, scans, strict=True)
        ):
            return False
        if errors:
            raise errors[0]
        # Match Stream._iter_one and peek without buffering or emitting rows.
        # A merge of monotone runs is monotone. Sequential runs must also
        # agree across boundaries. Export demand cells are disjoint.
        segments = _plan_segments(tuple(revisions))
        if len(segments) != 1:
            return False
        previous = None
        for revision, cells, first, last in scans:
            if (
                not isinstance(revision, AdmittedRevision)
                or revision.record.capability_id != doc["capability"]
                or any(cell.capability_id != doc["capability"] for cell in cells)
            ):
                raise ValueError("minute revision capability mismatch")
            revision._verify_files()
            if first is not None and segments[0][0] == "sequential":
                if previous is not None and first < previous:
                    raise ValueError("event time decreased")
                previous = last
        return True
    finally:
        # The temporary provider class may outlive this call until cyclic GC.
        # Detach both the observer and its revision buffers immediately.
        observer = None
        scans.clear()
        errors.clear()


def _revision_registration(
    root: str | Path, provider_id: str
) -> tuple[BatchProviderRegistration, Any, list[Any]]:
    revision_root = Path(root)
    admitted = admit_receipt_file(revision_root, "receipt.json")
    cells = list(read_partition_manifest(admitted).coverage.cells)
    registration = _registration(provider_id, admitted.record, admitted, cells)
    return registration, admitted, cells


def open_revision(
    root: str | Path,
    *,
    provider_id: str,
    cutoff: datetime | None = None,
    work_dir: Path | None = None,
) -> Stream[Any, Any]:
    if cutoff is not None and (not isinstance(cutoff, datetime) or cutoff.utcoffset() is None):
        raise ValueError("local reader cutoff must be timezone-aware")
    revision_root = Path(root)
    registration, admitted, cells = _revision_registration(revision_root, provider_id)
    record = admitted.record
    if record.capability_id == "corporate-action" and cutoff is None:
        raise ValueError("corporate-action local reads require an explicit cutoff")
    with _chunk_work_dir(work_dir) as replay_work, contract_binding_scope(None):
        _, result = select_preflight(
            cells,
            [provider_id],
            {provider_id: registration},
            work_dir=replay_work,
            revisions=(revision_root,),
            expected_record=record,
            persist_manifest=False,
            contract_binding=None,
        )
    return open_stream(result.revisions, record.capability_id, cutoff=cutoff, isolate_binding=True)


def load_local_readers(
    inputs: Mapping[str, Mapping[str, Any] | str | Path],
    *,
    provider_order: Sequence[str] | None = None,
) -> dict[str, BatchProviderRegistration]:
    if provider_order is None:
        ordered = sorted(inputs)
    else:
        ordered = list(provider_order)
        if len(set(ordered)) != len(ordered) or set(ordered) != set(inputs):
            raise ValueError("provider order must contain every reader exactly once")
    readers = {}
    for provider_id in ordered:
        source = inputs[provider_id]
        if isinstance(source, (str, Path)) and Path(source).is_dir():
            registration, _, _ = _revision_registration(source, provider_id)
        else:
            doc = _document(source)
            registration = _export_registration(doc, provider_id)
        readers[provider_id] = registration
    return readers
