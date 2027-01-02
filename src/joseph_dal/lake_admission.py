"""Request-scoped proof of immutable snapshot inputs, independent of plugin names."""

from __future__ import annotations

import json
import re
from collections import Counter
from collections.abc import Iterator, Mapping
from dataclasses import dataclass, replace
from datetime import UTC, datetime
from pathlib import Path
from typing import TYPE_CHECKING, Any

from joseph_dal.coverage import Coverage, CoverageCell
from joseph_dal.preflight import PreflightResult
from joseph_dal.row_provider import Row, RowFetchResult, RowProviderSpec, _clocked_fields
from joseph_dal.row_store import _pack, _timestamp
from joseph_dal.streaming import ScopedRevision, _decode_scoped
from joseph_dal.verify import AdmittedRevision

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
    research_catalog_cutoff: datetime | None = None

    def __call__(self, cells: frozenset[CoverageCell]) -> RowFetchResult:
        from joseph_dal.lake_snapshot import _snapshot_inputs

        evidence: dict[CoverageCell, dict[str, Any]] = {}
        rows, clocks, covered_empty = _snapshot_inputs(
            self.root,
            self.pin,
            cells,
            research_catalog_cutoff=self.research_catalog_cutoff,
            research_evidence=evidence,
            predicate=_lake_predicate(cells),
        )
        if self.research_catalog_cutoff is not None:
            members = {cell: item["contracts"] for cell, item in evidence.items()}
            return RowFetchResult(rows, covered_empty, clocks, members, True, evidence)
        return RowFetchResult(rows, covered_empty=covered_empty, completeness=clocks)


def _lake_predicate(cells: frozenset[CoverageCell]) -> Any:
    """Build a row predicate for requested cells; None falls back to full decode."""
    if not cells:
        return None
    try:
        import pyarrow.compute as pc

        from joseph_dal.schemas import capability_descriptor, default_registry

        capabilities = {cell.capability_id for cell in cells}
        if len(capabilities) != 1:
            return None
        capability = capabilities.pop()
        days = {cell.day for cell in cells}
        if None in days:
            return None
        day_list = sorted(day for day in days if day is not None)
        predicate = pc.field("day").isin(day_list)
        if capability_descriptor(capability).demand_shape.symbol_scoped:
            symbols = {cell.symbol for cell in cells}
            if None in symbols:
                return None
            symbol_list = sorted(symbol for symbol in symbols if symbol is not None)
            column = "product" if capability == "future-contract-catalog" else "symbol"
            matching = pc.field(column).isin(symbol_list)
            if "subject" in default_registry().for_capability(capability).fields:
                subject = pc.field("subject")
                chosen = pc.and_kleene(pc.is_valid(subject), pc.not_equal(subject, ""))
                matching = pc.if_else(chosen, pc.field("subject").isin(symbol_list), matching)
            predicate = pc.and_(predicate, matching)
        return predicate
    except (ImportError, ValueError, TypeError, KeyError):
        return None


def _key(row: Row) -> str:
    if type(row) is dict:
        known_at = row.get("known_at")
        if isinstance(known_at, datetime) and known_at.utcoffset() is not None:
            row = {**row, "known_at": known_at.astimezone(UTC)}
    return json.dumps(_pack(row), sort_keys=True)


def provider_evidence_type(registration: Any, spec: Any) -> str:
    """Read the declared evidence kind from registration/spec metadata, never names."""
    if isinstance(spec, RowProviderSpec):
        return spec.evidence_type
    declared = getattr(registration, "row_spec", None)
    if isinstance(declared, RowProviderSpec):
        return declared.evidence_type
    return "receipt"


def _locator_from_mapping(value: Mapping[str, Any] | None) -> tuple[Any, Any] | None:
    if not isinstance(value, Mapping):
        return None
    has_root, has_pin = "root" in value, "pin" in value
    if has_root and has_pin:
        return value["root"], value["pin"]
    if has_root or has_pin:
        return (value.get("root"), value.get("pin"))
    return None


class LakeChecks:
    """Keep proof local to the admission. Never reuse a prior verification decision."""

    def __init__(
        self,
        request: AdmissionRequest,
        sources: Mapping[str, tuple[str, ...]],
        *,
        snapshot_pins: Mapping[str, LakePin] | None = None,
    ) -> None:
        from joseph_dal.admission import AdmissionError
        from joseph_dal.lake_snapshot import _bundle_layout, _load, snapshot_layout
        from joseph_dal.schemas import default_registry

        self.request = request
        self.seen: dict[str, set[CoverageCell]] = {}
        self.direct_candidates: set[str] = set()
        raw_pins = (
            dict(snapshot_pins) if snapshot_pins is not None else dict(request.lake_snapshots)
        )
        provider_settings = request.provider_settings or {}

        demand_cells: dict[str, set[CoverageCell]] = {cap: set() for cap in sources}
        for raw_values in request.demands.values():
            if isinstance(raw_values, (str, bytes)):
                continue
            for cell in raw_values:
                if isinstance(cell, CoverageCell) and cell.capability_id in demand_cells:
                    demand_cells[cell.capability_id].add(cell)

        def provider_kind(name: str) -> tuple[str, Any, Any]:
            registration = request.providers[name]
            spec = getattr(registration.provider, "row_spec", None)
            return provider_evidence_type(registration, spec), registration, spec

        snapshot_caps: set[str] = set()
        for cap, names in sources.items():
            for name in names:
                if name not in request.providers:
                    continue
                kind, _, _ = provider_kind(name)
                if kind == "snapshot":
                    snapshot_caps.add(cap)

        if not raw_pins and not snapshot_caps:
            self.pins: dict[str, LakePin] = {}
            return

        pins: dict[str, LakePin] = {}
        if raw_pins:
            if set(raw_pins) != set(sources) or not snapshot_caps >= set(raw_pins):
                if set(raw_pins) != set(sources):
                    raise AdmissionError(
                        "lake requires complete, unmixed snapshot proof and offline sources"
                    )
                bad = sorted(set(raw_pins) - snapshot_caps)
                raise AdmissionError(
                    f"snapshot evidence_type is required for pinned capability {bad[0]!r}"
                )
            for cap, pin in raw_pins.items():
                if not isinstance(pin, LakePin):
                    raise AdmissionError(f"invalid lake pin for {cap}")
                if not isinstance(pin.scope, frozenset) or not pin.scope:
                    raise AdmissionError(f"invalid lake pin scope for {cap}")
                pins[cap] = LakePin(Path(pin.root), pin.digest, pin.scope)
        else:
            if snapshot_caps != set(sources):
                raise AdmissionError(
                    "lake requires complete, unmixed snapshot proof and offline sources"
                )
            for cap, names in sources.items():
                if len(names) != 1:
                    raise AdmissionError(f"ambiguous source for snapshot capability {cap}")
                name = names[0]
                _, _, spec = provider_kind(name)
                settings = (
                    provider_settings.get(name) if isinstance(provider_settings, Mapping) else None
                )
                settings_loc = _locator_from_mapping(
                    settings if isinstance(settings, Mapping) else None
                )
                ref_loc = _locator_from_mapping(
                    spec.evidence_ref if isinstance(spec, RowProviderSpec) else None
                )
                if settings_loc is not None and ref_loc is not None:
                    if settings_loc[0] is None or settings_loc[1] is None:
                        raise AdmissionError(
                            f"snapshot provider {name!r} requires root and pin configuration"
                        )
                    if (
                        ref_loc[0] is None
                        or ref_loc[1] is None
                        or Path(settings_loc[0]).resolve() != Path(ref_loc[0]).resolve()
                        or settings_loc[1] != ref_loc[1]
                    ):
                        raise AdmissionError(f"snapshot pin identity mismatch for {cap}")
                locator = settings_loc or ref_loc
                if locator is None or locator[0] is None or locator[1] is None:
                    raise AdmissionError(
                        f"snapshot provider {name!r} requires root and pin configuration"
                    )
                root, digest = locator
                scope = frozenset(demand_cells.get(cap, ()))
                if not scope:
                    doc = _load(Path(root), str(digest))
                    from joseph_dal.export import _demand_from_json

                    scope = frozenset(_demand_from_json(doc["scope"]))
                pins[cap] = LakePin(Path(root), str(digest), scope)

        if (
            request.authority is not None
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

        registry = default_registry()
        used_names: set[str] = set()
        for cap, pin in pins.items():
            if (
                re.fullmatch(r"[0-9a-f]{64}", pin.digest) is None
                or not isinstance(pin.scope, frozenset)
                or not pin.scope
            ):
                raise AdmissionError(f"invalid lake pin or scope for {cap}")
            names = sources.get(cap, ())
            if len(names) != 1:
                raise AdmissionError(f"ambiguous source for snapshot pin on {cap}")
            name = names[0]
            if name in used_names or name not in request.providers:
                raise AdmissionError(f"snapshot provider identity mismatch for {cap}")
            used_names.add(name)
            kind, registration, spec = provider_kind(name)
            if (
                kind != "snapshot"
                or not isinstance(spec, RowProviderSpec)
                or spec.capability_id != cap
                or spec.provider_id != name
                or tuple(spec.transports) != ("file",)
                or tuple(registration.transports) != ("file",)
            ):
                raise AdmissionError(
                    f"snapshot reader identity or evidence_type mismatch for {cap}"
                )
            for locator in (
                _locator_from_mapping(
                    spec.evidence_ref if isinstance(spec, RowProviderSpec) else None
                ),
                _locator_from_mapping(
                    provider_settings.get(name) if isinstance(provider_settings, Mapping) else None
                ),
            ):
                if locator is not None:
                    loc_root, loc_digest = locator
                    if (
                        loc_root is None
                        or loc_digest is None
                        or Path(loc_root).resolve() != pin.root.resolve()
                        or loc_digest != pin.digest
                    ):
                        raise AdmissionError(f"snapshot pin identity mismatch for {cap}")
            try:
                # Manifest roles always pass through row verification or the
                # final complete scope check before admission can succeed.
                if snapshot_pins is not None:
                    (fields, interval), candidate = _bundle_layout(pin.root, pin.digest, cap)
                    if candidate:
                        self.direct_candidates.add(cap)
                else:
                    fields, interval = snapshot_layout(pin.root, pin.digest, cap)
                if tuple(spec.fields) != tuple(fields) or any(
                    c.capability_id != cap or c.interval != interval for c in pin.scope
                ):
                    raise ValueError("layout or scope mismatch")
                registry.for_capability(cap)
            except (ValueError, TypeError, KeyError, OSError) as exc:
                raise AdmissionError(f"invalid lake snapshot {cap}: {exc}") from exc
            pins[cap] = pin
            self.seen[cap] = set()

        self.pins = pins
        self.request = request

    def provenance_for(self, cap: str) -> dict[str, Any]:
        if cap not in self.pins:
            return {}
        return {"lake_snapshot": self.pins[cap].digest, "evidence_type": "snapshot"}

    def _verify_empty_evidence(
        self, item: Any, covered_empty: frozenset[CoverageCell], scope: frozenset[CoverageCell]
    ) -> None:
        from joseph_dal.partitioned import read_partition_manifest

        manifest = read_partition_manifest(item.revision)
        method = getattr(item.provider, "covered_empty", None)
        if callable(method):
            reported = method(item.revision)
        else:
            reported = manifest.empty_cells
        if not isinstance(reported, frozenset):
            raise TypeError("covered_empty proof must be a frozenset")
        if not reported <= manifest.coverage.cells:
            raise ValueError("covered_empty proof outside partition coverage")
        if {c for c in reported if c in scope} != {c for c in covered_empty if c in scope}:
            raise ValueError("covered_empty proof differs from snapshot empty_cells")

    def verify(
        self,
        cap: str,
        result: PreflightResult,
        cells: frozenset[CoverageCell],
        cutoff: datetime | None,
    ) -> None:
        from joseph_dal.admission import AdmissionError
        from joseph_dal.lake_snapshot import (
            _snapshot_inputs,
            catalog_clocks,
            snapshot_cell,
        )

        if not self.pins or cap not in self.pins:
            return
        pin = self.pins[cap]
        try:
            if result.gaps or not cells or not cells <= pin.scope:
                raise ValueError("scope mismatch")
            expected: Counter[tuple[CoverageCell, datetime, str]] = Counter()
            research_cutoff = (
                self.request.research_catalog_cutoff if cap == "future-contract-catalog" else None
            )
            expected_evidence: dict[CoverageCell, dict[str, Any]] | None = (
                {} if research_cutoff is not None else None
            )
            rows, clocks, covered_empty = _snapshot_inputs(
                pin.root,
                pin.digest,
                cells,
                research_catalog_cutoff=research_cutoff,
                research_evidence=expected_evidence,
            )
            if cap == "future-contract-catalog" and (
                set(clocks) != cells
                or (cutoff is not None and any(at > cutoff for at in clocks.values()))
            ):
                raise ValueError("missing or late catalog completeness evidence")
            for row in rows:
                cell = snapshot_cell(cap, row)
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
            actual_evidence: dict[CoverageCell, dict[str, Any]] = {}
            actual: Counter[tuple[CoverageCell, datetime, str]] = Counter()
            verified_scope: set[CoverageCell] = set()
            for item in result.revisions:
                if cap == "future-contract-catalog":
                    cached = catalog_clocks(item.revision)
                    if any(cached.get(c) != clocks.get(c) for c in item.scope):
                        raise ValueError("catalog completeness differs from selected lake receipts")
                item_scope = frozenset(item.scope) & cells & pin.scope
                if expected_evidence is not None:
                    from joseph_dal.row_store import _read_research_catalog_evidence

                    _, stored, _ = _read_research_catalog_evidence(item.revision)
                    for cell in item_scope:
                        if cell in actual_evidence or cell not in stored:
                            raise ValueError("ambiguous materialized research source evidence")
                        actual_evidence[cell] = stored[cell]
                self._verify_empty_evidence(item, covered_empty, item_scope)
                verified_scope.update(item_scope)
                for cell, stamp, row in _decode_scoped(
                    item.provider, item.revision, cap, item.scope
                ):
                    actual[(cell, stamp, _key(row))] += 1
            if expected_evidence is not None and actual_evidence != expected_evidence:
                raise ValueError("materialized research source evidence differs from snapshot")
            if verified_scope != cells:
                raise ValueError("selected revisions do not cover snapshot scope")
            actual_cells = {key[0] for key in actual}
            if actual_cells & covered_empty:
                raise ValueError("covered_empty cell carries decoded rows")
            if expected != actual or (actual_cells | covered_empty) != cells:
                raise ValueError("decoded revisions disagree with snapshot")
        except AdmissionError:
            raise
        except Exception as exc:
            raise AdmissionError(f"invalid lake snapshot {cap}: {exc}") from exc
        self.seen[cap].update(cells)

    def finish(self, derived: Mapping[str, frozenset[CoverageCell]]) -> None:
        from joseph_dal.admission import AdmissionError

        if not self.pins:
            return
        scope_mismatch = any(self.seen[cap] != pin.scope for cap, pin in self.pins.items())
        derived_missing = any(
            not cells <= self.seen.get(cap, set())
            for cap, cells in derived.items()
            if cap in self.pins
        )
        if scope_mismatch or derived_missing:
            raise AdmissionError("lake snapshot scope differs from selected or derived demand")


_NATIVE_LAKE_CALL = LakeRows.__call__


def direct_revision(
    registration: Any, pin: LakePin, cells: frozenset[CoverageCell]
) -> ScopedRevision[AdmittedRevision] | None:
    """Use a reader retained by the ordinary verification of this exact pin."""
    from joseph_dal import lake_snapshot, vector_validate

    root = Path(pin.root).resolve()
    cells = frozenset(cells)
    if not cells or not cells <= pin.scope:
        raise ValueError("requested cells are outside snapshot role scope")
    spec = getattr(registration.provider, "row_spec", None)
    if not isinstance(spec, RowProviderSpec) or type(spec.fetch) is not LakeRows:
        return None
    fetch = spec.fetch
    if LakeRows.__call__ is not _NATIVE_LAKE_CALL or fetch.research_catalog_cutoff is not None:
        return None
    if (Path(fetch.root).resolve(), fetch.pin) != (root, pin.digest):
        raise ValueError("snapshot fetch does not match pinned role")
    if (
        spec.evidence_type != "snapshot"
        or spec.transports != ("file",)
        or registration.transports != ("file",)
    ):
        return None
    if (Path(spec.evidence_ref.get("root", "")).resolve(), spec.evidence_ref.get("pin")) != (
        root,
        pin.digest,
    ):
        raise ValueError("snapshot evidence does not match pinned role")
    if any(c.capability_id != "future-bar" or c.interval is not None for c in cells):
        return None
    if spec.capability_id != "future-bar":
        raise ValueError("snapshot capability mismatch")
    declaration = registration.capabilities.get("future-bar")
    if declaration is None or declaration.source != spec.source:
        raise ValueError("snapshot source declaration mismatch")
    key = lake_snapshot._pure_cache_key(root, pin.digest, cells)
    proof = lake_snapshot._cached_snapshot(key)
    if proof is None or proof.personal is not None or proof.direct_source is None:
        return None
    if not cells <= proof.scope:
        raise ValueError("snapshot role or request outside verified scope")
    if proof.receipts or proof.empty & cells:
        return None
    if declaration.schema_version != proof.layout_version or tuple(spec.fields) != proof.layout[0]:
        raise ValueError("snapshot schema or fields mismatch")
    selected = proof.direct_source
    scoped = selected.scoped
    revision = scoped.revision
    if type(revision) is not AdmittedRevision or not cells <= scoped.scope:
        raise ValueError("source revision does not cover requested cells")
    if (revision.record.capability_id, revision.record.schema_version) != (
        "future-bar",
        declaration.schema_version,
    ):
        raise ValueError("source revision identity mismatch")
    from joseph_dal.verify import _local_date

    if revision._verified_on != _local_date():
        return None
    source = revision.record.source
    validator = vector_validate.make_scope(
        "future-bar",
        {cell: (revision.record.revision_id, selected.fetched_at) for cell in cells},
        source,
        selected.timezone,
        selected.session_open,
        None,
        False,
    )
    identities = proof.identities
    provider: Any = scoped.provider

    # A disk verification hit may have populated only a predicate-specific
    # partition cache. Preserve that projection, without leaking a predicate
    # into another stream while this generator is suspended.
    predicate = _lake_predicate(cells) if selected.projected else None

    def decode(wanted: frozenset[CoverageCell]) -> Iterator[tuple[CoverageCell, datetime, Row]]:
        from joseph_dal.partitioned import PartitionPushdown, partition_predicate_scope

        events = provider.iter_events_scoped(revision, "future-bar", cells=wanted)
        if predicate is None:
            yield from events
            return
        projection = PartitionPushdown(predicate, cells)
        try:
            while True:
                with partition_predicate_scope(projection):
                    event = next(events, None)
                if event is None:
                    return
                yield event
        finally:
            events.close()

    class DirectReader:
        @staticmethod
        def coverage(actual: AdmittedRevision) -> Coverage:
            if actual is not revision or lake_snapshot._changed_identity(identities):
                raise ValueError("changed direct snapshot coverage")
            coverage: Coverage = provider.coverage(actual)
            if not coverage.supported or not cells <= coverage.cells:
                raise ValueError("direct revision lacks selected coverage")
            return replace(coverage, cells=cells)

        @staticmethod
        def iter_events_scoped(
            actual: AdmittedRevision, capability: str, *, cells: frozenset[CoverageCell]
        ) -> Iterator[tuple[CoverageCell, datetime, Row]]:
            if (
                actual is not revision
                or capability != "future-bar"
                or not cells <= validator.cells.keys()
            ):
                raise ValueError("direct revision scope mismatch")
            if changed := lake_snapshot._changed_identity(identities):
                raise ValueError(f"snapshot file changed since verification: {changed}")
            for cell, stamp, row in decode(cells):
                checked, stamp, metadata = validator.check(stamp, row)
                if checked != cell or cell not in cells:
                    raise ValueError("direct revision returned an unexpected cell")
                yield cell, stamp, {**row, **metadata}
            if changed := lake_snapshot._changed_identity(identities):
                raise ValueError(f"snapshot file changed during reading: {changed}")

    return ScopedRevision(revision, cells, DirectReader)
