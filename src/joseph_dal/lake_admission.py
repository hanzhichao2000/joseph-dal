"""Request-scoped proof of immutable lake inputs, including cached physical rows."""

from __future__ import annotations

import json
from collections import Counter
from collections.abc import Mapping
from dataclasses import dataclass, replace
from datetime import datetime
from functools import partial
from pathlib import Path
from types import MappingProxyType
from typing import TYPE_CHECKING

from joseph_dal.coverage import CoverageCell
from joseph_dal.preflight import PreflightResult
from joseph_dal.row_provider import Row, RowFetchResult, RowProviderSpec, _clocked_fields
from joseph_dal.row_store import _pack, _timestamp
from joseph_dal.streaming import _decode_scoped

if TYPE_CHECKING:
    from joseph_dal.admission import AdmissionRequest


@dataclass(frozen=True)
class LakePin:
    """Expected digest and physical cells, including derived and warm-up sessions."""

    root: Path
    digest: str
    scope: frozenset[CoverageCell]


@dataclass(frozen=True)
class LakeRows:
    """File-only fetch implementation shared by discovery and DAL verification."""

    root: Path
    pin: str

    def __call__(self, cells: frozenset[CoverageCell]) -> RowFetchResult:
        from joseph_dal.lake_snapshot import _snapshot_inputs

        rows, clocks, covered_empty = _snapshot_inputs(self.root, self.pin, cells)
        return RowFetchResult(rows, covered_empty=covered_empty, completeness=clocks)


def _key(row: Row) -> str:
    return json.dumps(_pack(row), sort_keys=True)


class LakeChecks:
    """Keep proof local to the admission. Never reuse a prior verification decision."""

    def __init__(self, request: AdmissionRequest, sources: Mapping[str, tuple[str, ...]]) -> None:
        from joseph_dal.admission import AdmissionError
        from joseph_dal.lake_snapshot import snapshot_cell, snapshot_layout
        from joseph_dal.row_registration import register_row_provider
        from joseph_dal.schemas import default_registry

        self.request = request
        self.seen: dict[str, set[CoverageCell]] = {}
        self.pins = dict(request.lake_snapshots)
        specs = {
            name: getattr(request.providers[name].provider, "row_spec", None)
            for ids in sources.values()
            for name in ids
        }
        if not self.pins:
            if any(isinstance(getattr(spec, "fetch", None), LakeRows) for spec in specs.values()):
                raise AdmissionError("lake providers require explicit lake_snapshots")
            return
        if (
            set(self.pins) != set(sources)
            or request.authority is not None
            or request.expected_records
            or request.revisions
            or request.allow_partial
            or request.read_policy == "live"
            or any(
                ctx.contract_binding is not None
                for ctx in (request.context, *request.capability_contexts.values())
            )
        ):
            raise AdmissionError(
                "lake requires complete, unmixed snapshot proof and offline sources"
            )
        providers = {}
        registry = default_registry(futures_v2=request.futures_v2)
        for cap, pin in self.pins.items():
            if (
                len(sources[cap]) != 1
                or type(pin) is not LakePin
                or not isinstance(pin.root, Path)
                or not isinstance(pin.digest, str)
                or not pin.scope
                or not isinstance(pin.scope, frozenset)
            ):
                raise AdmissionError(f"invalid lake pin or ambiguous source for {cap}")
            name = sources[cap][0]
            spec = specs[name]
            if (
                not isinstance(spec, RowProviderSpec)
                or type(spec.fetch) is not LakeRows
                or spec.fetch != LakeRows(pin.root.resolve(), pin.digest)
                or spec.capability_id != cap
                or spec.provider_id != name
                or spec.transports != ("file",)
                or request.providers[name].transports != ("file",)
                or spec.source != f"{name}.{pin.digest}"
                or name in providers
            ):
                raise AdmissionError(f"lake reader identity mismatch for {cap}")
            try:
                fields, interval = snapshot_layout(
                    pin.root, pin.digest, cap, futures_v2=request.futures_v2
                )
                if spec.fields != fields or any(
                    c.capability_id != cap or c.interval != interval for c in pin.scope
                ):
                    raise ValueError("layout or scope mismatch")
                schema = registry.for_capability(cap)
                # Reconstruct the reader without accepting provider callbacks or auth.
                trusted = RowProviderSpec(
                    provider_id=name,
                    capability_id=cap,
                    fields=fields,
                    pit_fields=tuple(f for f in schema.pit_fields if f in fields),
                    cell_key=partial(snapshot_cell, cap, futures_v2=request.futures_v2),
                    fetch=LakeRows(pin.root.resolve(), pin.digest),
                    source_identity=spec.source,
                    transports=("file",),
                    supported_intervals=(interval,) if interval is not None else (),
                )
                providers[name] = register_row_provider(trusted, registry=registry)
            except (ValueError, TypeError, KeyError, OSError) as exc:
                raise AdmissionError(f"invalid lake snapshot {cap}: {exc}") from exc
            self.seen[cap] = set()
        self.request = replace(
            request, providers=providers, lake_snapshots=MappingProxyType(self.pins)
        )

    def verify(
        self,
        cap: str,
        result: PreflightResult,
        cells: frozenset[CoverageCell],
        cutoff: datetime | None,
    ) -> None:
        from joseph_dal.admission import AdmissionError
        from joseph_dal.lake_snapshot import _snapshot_inputs, catalog_clocks, snapshot_cell

        if not self.pins:
            return
        pin = self.pins[cap]
        try:
            if result.gaps or not cells or not cells <= pin.scope:
                raise ValueError("scope mismatch")
            expected: Counter[tuple[CoverageCell, datetime, str]] = Counter()
            rows, clocks, covered_empty = _snapshot_inputs(pin.root, pin.digest, cells)
            if cap == "future-contract-catalog" and (
                set(clocks) != cells
                or (cutoff is not None and any(at > cutoff for at in clocks.values()))
            ):
                raise ValueError("missing or late catalog completeness evidence")
            for row in rows:
                cell = snapshot_cell(cap, row, futures_v2=self.request.futures_v2)
                stamp = _timestamp(cell, row)
                if cutoff is not None:
                    if stamp > cutoff:
                        raise ValueError(f"event after cutoff: {cell}")
                    if cap != "trading-calendar":
                        _clocked_fields(
                            row,
                            cutoff,
                            set(row.get("availability", {})) | set(row.get("field_known_at", {})),
                        )
                expected[(cell, stamp, _key(row))] += 1
            actual: Counter[tuple[CoverageCell, datetime, str]] = Counter()
            for item in result.revisions:
                if cap == "future-contract-catalog":
                    cached = catalog_clocks(item.revision)
                    if any(cached.get(c) != clocks.get(c) for c in item.scope):
                        raise ValueError("catalog completeness differs from selected lake receipts")
                for cell, stamp, row in _decode_scoped(
                    item.provider, item.revision, cap, item.scope
                ):
                    actual[(cell, stamp, _key(row))] += 1
            if expected != actual or ({key[0] for key in actual} | covered_empty) != cells:
                raise ValueError("decoded revisions disagree with snapshot")
        except (ValueError, TypeError, KeyError, OSError) as exc:
            raise AdmissionError(f"invalid lake snapshot {cap}: {exc}") from exc
        self.seen[cap].update(cells)

    def finish(self, derived: Mapping[str, frozenset[CoverageCell]]) -> None:
        from joseph_dal.admission import AdmissionError

        if self.pins and (
            any(self.seen[cap] != pin.scope for cap, pin in self.pins.items())
            or any(not cells <= self.seen.get(cap, set()) for cap, cells in derived.items())
        ):
            raise AdmissionError("lake snapshot scope differs from selected or derived demand")
