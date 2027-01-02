"""Admit pinned and replayed demands with shared authority, scope and revision checks."""

from __future__ import annotations

import errno
import json
import os
from collections.abc import Iterable, Iterator, Mapping, Sequence
from contextlib import closing
from dataclasses import dataclass, field, replace
from datetime import date, datetime, timedelta
from functools import partial
from hashlib import sha256
from pathlib import Path
from types import MappingProxyType
from typing import Any, cast

from joseph_api import RevisionRecord

from joseph_dal import admission_batch as b
from joseph_dal import manifest_replay as m
from joseph_dal._cache_store import retire_corrupt
from joseph_dal.batch import (
    BatchProviderRegistration,
    _BatchSource,
    resolve_cache_root,
    select_preflight,
)
from joseph_dal.cache_policy import CachePolicy, check_uncached_features, resolve_cache_policy
from joseph_dal.capability_ids import retired_replacement
from joseph_dal.contract_binding import (
    ContractBinding,
    ManifestRef,
    _require_fixed_catalog,
    _resolve_catalog_binding,
    check_manifest_pin,
    current_contract_binding,
    is_canonical_product_name,
)
from joseph_dal.coverage import CoverageCell
from joseph_dal.crypto_history import validate_paired_archives
from joseph_dal.daily_selection import DailyPlan, DailyViews, needs_daily_catalog
from joseph_dal.exceptions import DalHostError, RevisionVerificationError
from joseph_dal.futures_schema import (
    _BINDING_BAR_CAPABILITIES,
    _BINDING_CATALOG_CAPABILITY,
    _binding_products,
    _canonical_contract_symbol,  # noqa: F401 - kept for callers importing from admission
    _is_canonical_product_cell_symbol,
    _needs_auto_binding,
    validate_request,
)
from joseph_dal.lake_admission import LakeChecks, LakePin
from joseph_dal.physical_member import (
    PhysicalMemberDemand,
    PhysicalMemberProof,
    _research_terms,
    prepare_member_proofs,
    validate_member_request,
    verify_member_terms,
)
from joseph_dal.preflight import (
    GapError,
    LegacyIntervalError,
    PreflightResult,
    SourceSpec,
    _cells,
    _preflight,
)
from joseph_dal.protocols import ReadPolicy
from joseph_dal.republication import revision_identity, validate_authority
from joseph_dal.row_provider import (
    CapabilityDescriptor,
    CapabilityDescriptorRegistry,
    ProviderPolicyFlags,
    _historical_daily,
    _observation_after_cutoff,
    _schema_clocked_fields,
)
from joseph_dal.row_registration import _prepare_research_request, _research_catalog_provenance
from joseph_dal.schemas import (
    collect_capability_declarations,
    default_capability_registry,
    validate_capability_id,
)
from joseph_dal.streaming import ScopedRevision, Stream, open_stream
from joseph_dal.verify import AdmittedRevision, admit_receipt_file
from joseph_dal.verify_cache import personal_replay


class AdmissionError(ValueError):
    """A designed admission diagnostic safe at the caller boundary."""


@dataclass(frozen=True)
class AdmissionContext:
    """Caller-declared context used by descriptor policy rules and projections."""

    instrument_kind: str | None = None
    authority_binding: str | None = None
    corporate_actions: bool = False
    project_catalog_to_observation: bool = False
    project_catalog_to_future_bar: bool = False
    session_days: frozenset[date] | None = None
    derived_session_days: Mapping[str, frozenset[date]] | None = None
    provider_policy_flags: Mapping[str, bool] = field(default_factory=dict)
    selector: str | None = None
    previous_session: date | None = None
    cutoff: datetime | None = None
    scope: frozenset[CoverageCell] | None = None
    contract_binding: ContractBinding | None = None
    catalog_products: frozenset[str] | None = None

    def __post_init__(self) -> None:
        if self.contract_binding is not None and not isinstance(
            self.contract_binding, ContractBinding
        ):
            raise AdmissionError("admission context contract_binding must be a ContractBinding")
        if self.catalog_products is not None:
            if isinstance(self.catalog_products, (str, bytes)) or not isinstance(
                self.catalog_products, Iterable
            ):
                raise AdmissionError("admission context catalog_products must be product names")
            if any(not is_canonical_product_name(p) for p in self.catalog_products):
                raise AdmissionError(
                    "admission context catalog_products require canonical products"
                )
            object.__setattr__(self, "catalog_products", frozenset(self.catalog_products))
        for name in ("instrument_kind", "authority_binding", "selector"):
            value = getattr(self, name)
            if value is not None and (not isinstance(value, str) or not value.strip()):
                raise AdmissionError(f"admission context {name} must be nonempty text")
        if self.session_days is not None:
            if any(type(day) is not date for day in self.session_days):
                raise AdmissionError("admission context session_days must be dates")
            object.__setattr__(self, "session_days", frozenset(self.session_days))
        if self.derived_session_days is not None:
            if not isinstance(self.derived_session_days, Mapping):
                raise AdmissionError("admission context derived_session_days must be a mapping")
            derived_targets = {
                rule.target_capability_id
                for descriptor in default_capability_registry().descriptors()
                for rule in descriptor.policy.derived_demands
            }
            normalized_days: dict[str, frozenset[date]] = {}
            for target, days in self.derived_session_days.items():
                if not isinstance(target, str) or not target.strip():
                    raise AdmissionError(
                        "admission context derived_session_days keys must be capability IDs"
                    )
                try:
                    validate_capability_id(target)
                except ValueError as exc:
                    raise AdmissionError(f"admission context derived_session_days: {exc}") from None
                if target not in derived_targets:
                    raise AdmissionError(
                        f"admission context derived_session_days target {target!r} "
                        "is not a declared derived target capability"
                    )
                if isinstance(days, (str, bytes)) or not isinstance(days, Iterable):
                    raise AdmissionError(
                        "admission context derived_session_days must map targets to dates"
                    )
                normalized = frozenset(days)
                if any(type(day) is not date for day in normalized):
                    raise AdmissionError(
                        "admission context derived_session_days must contain dates"
                    )
                normalized_days[target] = normalized
            object.__setattr__(self, "derived_session_days", MappingProxyType(normalized_days))
        if self.previous_session is not None and type(self.previous_session) is not date:
            raise AdmissionError("admission context previous_session must be a date")
        if self.cutoff is not None and (
            not isinstance(self.cutoff, datetime) or self.cutoff.utcoffset() is None
        ):
            raise AdmissionError("admission context cutoff must be timezone-aware")
        if self.scope is not None:
            if any(not isinstance(cell, CoverageCell) for cell in self.scope):
                raise AdmissionError("admission context scope must contain CoverageCell values")
            object.__setattr__(self, "scope", frozenset(self.scope))
        object.__setattr__(
            self, "provider_policy_flags", MappingProxyType(dict(self.provider_policy_flags))
        )
        if any(
            not isinstance(name, str) or not name.strip() or type(value) is not bool
            for name, value in self.provider_policy_flags.items()
        ):
            raise AdmissionError("admission context provider policy flags must map names to bools")


@dataclass(frozen=True)
class AuthorityContext:
    """Verified authority receipt and the lineage validation context."""

    revision: AdmittedRevision
    pinned: bool = False
    expected_record: RevisionRecord | None = None
    provider_id: str | None = None
    root: Path | None = None
    receipt_name: str = "receipt.json"

    def provenance(self) -> dict[str, Any]:
        # Preserve the existing authority marker shape exactly.
        return {
            "capability": _authority_capability_id(),
            "pinned": self.pinned,
            "receipt": self.revision.record.model_dump(mode="json"),
        }


@dataclass(frozen=True)
class AdmissionRequest:
    """One grouped admission across capabilities and fixed-revision/manifest paths."""

    demands: Mapping[str, Iterable[CoverageCell]]
    sources: Mapping[str, Sequence[str]]
    providers: Mapping[str, BatchProviderRegistration]
    work_dir: Path
    base_dir: Path | None = None
    cache_dir: Path | None = None
    revisions: Mapping[str, Any] = field(default_factory=dict)
    replay_manifests: Mapping[str, Any] = field(default_factory=dict)
    expected_records: Mapping[str, Any] = field(default_factory=dict)
    provider_settings: Mapping[str, Mapping[str, Any]] | None = None
    authority: AuthorityContext | None = None
    context: AdmissionContext = field(default_factory=AdmissionContext)
    capability_contexts: Mapping[str, AdmissionContext] = field(default_factory=dict)
    declared_capabilities: Any | None = None
    read_policy: ReadPolicy = "local_first"
    allow_partial: bool = False
    required_demands: Mapping[str, Iterable[CoverageCell]] | None = None
    persist_manifest: bool = False
    manifest: ManifestRef | None = None
    lake_snapshots: Mapping[str, LakePin] = field(default_factory=dict)
    physical_member_demands: tuple[PhysicalMemberDemand, ...] = ()
    research_catalog_cutoff: datetime | None = None
    items: tuple[b.AdmitItem, ...] | None = None

    def __post_init__(self) -> None:
        b.validate_request(self)


@dataclass(frozen=True)
class AdmittedCandidate:
    """One provider candidate for a capability's admitted window."""

    provider_id: str
    result: PreflightResult
    gaps: frozenset[CoverageCell] = frozenset()
    daily_views: DailyViews | None = None

    @property
    def scope(self) -> frozenset[CoverageCell]:
        if self.daily_views is not None:
            return frozenset(self.daily_views.members) - self.gaps
        return _result_scope(self.result) - self.gaps


class _MemoryEventStream:
    """Duck-compatible stream over explicitly in-memory admitted rows."""

    def __init__(self, events: Iterable[tuple[datetime, Any]]) -> None:
        self._events = iter(events)
        self._pending: tuple[datetime, Any] | None = None
        self._closed = False
        self._done = False

    def peek(self) -> datetime | None:
        if self._closed:
            raise ValueError("stream is closed")
        if self._pending is not None:
            return self._pending[0]
        if self._done:
            return None
        try:
            self._pending = next(self._events)
        except StopIteration:
            self._done = True
            return None
        return self._pending[0]

    def next(self) -> Any:
        if self.peek() is None:
            raise StopIteration
        assert self._pending is not None
        _, event = self._pending
        self._pending = None
        return event

    def close(self) -> None:
        if self._closed:
            return
        self._closed = True
        close = getattr(self._events, "close", None)
        if callable(close):
            close()


@dataclass(frozen=True)
class AdmittedWindow:
    """A capability's admitted window; scoped reads never re-run preflight."""

    capability_id: str
    demand: frozenset[CoverageCell]
    candidates: tuple[AdmittedCandidate, ...]
    mode: str
    expected_record: RevisionRecord | None = None
    source: str = ""
    schema_version: str = ""
    context: AdmissionContext | None = None
    catalog_binding: Mapping[str, Any] | None = None
    lake_snapshot: str | None = None
    isolate_binding: bool = False

    def _selections(
        self, requested: frozenset[CoverageCell]
    ) -> list[tuple[AdmittedCandidate, frozenset[CoverageCell]]]:
        remaining = set(requested)
        selections: list[tuple[AdmittedCandidate, frozenset[CoverageCell]]] = []
        for candidate in self.candidates:
            if not remaining:
                break
            # Scope already excludes gaps. Earlier candidates own overlapping cells.
            matched = candidate.scope.intersection(remaining)
            if matched:
                selections.append((candidate, matched))
                remaining.difference_update(matched)
        if remaining:
            raise AdmissionError(
                f"insufficient coverage for capability {self.capability_id!r}: "
                f"{len(remaining)} missing cells"
            ) from GapError(remaining)
        return selections

    def _check_requested(self, cells: Iterable[CoverageCell]) -> frozenset[CoverageCell]:
        requested = frozenset(cells)
        if not requested:
            raise AdmissionError(
                f"invalid scoped demand for capability {self.capability_id!r}: empty demand"
            )
        if any(
            not isinstance(cell, CoverageCell) or cell.capability_id != self.capability_id
            for cell in requested
        ):
            raise AdmissionError(
                f"invalid scoped demand for capability {self.capability_id!r}: capability mismatch"
            )
        if not requested <= self.demand:
            raise AdmissionError(
                f"invalid scoped demand for capability {self.capability_id!r}: outside window"
            )
        return requested

    def _scope_result(
        self, candidate: AdmittedCandidate, requested: frozenset[CoverageCell]
    ) -> PreflightResult:
        if self.mode == "memory":
            if requested != self.demand:
                raise AdmissionError(
                    f"in-memory admission for capability {self.capability_id!r} cannot be narrowed"
                )
            from joseph_dal.memory_batch import MemoryPreflight

            result = candidate.result
            memory_manifest = dict(result.manifest)
            memory_manifest.setdefault("capability_id", self.capability_id)
            memory_manifest.update(demand=_cells(self.demand), gaps=[], status="success")
            return MemoryPreflight(
                result.revisions,
                list(result.journal),
                memory_manifest,
                frozenset(),
                getattr(result, "_rows", ()),
            )
        result = candidate.result
        manifest_rows = result.manifest.get("revisions", ())
        revisions: list[ScopedRevision[Any]] = []
        rows: list[dict[str, Any]] = []
        paired = list(zip(result.revisions, manifest_rows, strict=False))
        for scoped, row in paired:
            if candidate.daily_views is not None:
                scoped = candidate.daily_views.scoped(scoped, requested)
            scope = scoped.scope & requested
            if not scope:
                continue
            revisions.append(ScopedRevision(scoped.revision, frozenset(scope), scoped.provider))
            if isinstance(row, Mapping):
                copied = dict(row)
                copied["scope"] = _cells(scope)
                rows.append(copied)
        manifest: dict[str, Any] = {
            key: value for key, value in result.manifest.items() if key != "revisions"
        }
        manifest["capability_id"] = manifest.get("capability_id", self.capability_id)
        manifest.update(demand=_cells(requested), gaps=[], status="success", revisions=rows)
        return PreflightResult(tuple(revisions), [], manifest, frozenset())

    def _combined_result(
        self, selections: Sequence[tuple[AdmittedCandidate, frozenset[CoverageCell]]]
    ) -> PreflightResult:
        if not selections:
            base = self.candidates[0].result.manifest if self.candidates else {}
            manifest = {key: value for key, value in base.items() if key != "revisions"}
            manifest["capability_id"] = manifest.get("capability_id", self.capability_id)
            manifest.update(demand=[], gaps=[], status="success", revisions=[])
            return PreflightResult((), [], manifest, frozenset())
        if len(selections) == 1:
            candidate, requested = selections[0]
            return self._scope_result(candidate, requested)
        if self.mode == "memory":
            raise AdmissionError(
                f"in-memory admission for capability {self.capability_id!r} "
                "cannot combine multiple providers"
            )
        base_result = selections[0][0].result
        revisions: list[ScopedRevision[Any]] = []
        rows: list[dict[str, Any]] = []
        requested_union: set[CoverageCell] = set()
        for candidate, requested in selections:
            scoped = self._scope_result(candidate, requested)
            revisions.extend(scoped.revisions)
            revision_rows = scoped.manifest.get("revisions", ())
            rows.extend(dict(row) for row in revision_rows if isinstance(row, Mapping))
            requested_union.update(requested)
        manifest = {key: value for key, value in base_result.manifest.items() if key != "revisions"}
        manifest["capability_id"] = manifest.get("capability_id", self.capability_id)
        manifest.update(
            demand=_cells(frozenset(requested_union)), gaps=[], status="success", revisions=rows
        )
        pit = [e for c, _ in selections for e in c.result.manifest.get("pit_availability") or ()]
        manifest.pop("pit_availability", None)
        manifest.update({"pit_availability": pit} if pit else {})
        return PreflightResult(tuple(revisions), [], manifest, frozenset())

    def select(self, cells: Iterable[CoverageCell]) -> PreflightResult:
        requested = self._check_requested(cells)
        return self._combined_result(self._selections(requested))

    def scoped(self, cells: Iterable[CoverageCell]) -> tuple[str, PreflightResult]:
        requested = self._check_requested(cells)
        selections = self._selections(requested)
        return selections[0][0].provider_id, self._combined_result(selections)

    def _validate_memory_read(
        self, cells: Iterable[CoverageCell] | None, cutoff: datetime | None
    ) -> frozenset[CoverageCell] | None:
        requested = None if cells is None else self._check_requested(cells)
        if cells is not None:
            assert requested is not None
            if requested != self.demand:
                raise AdmissionError(
                    f"in-memory admission for capability {self.capability_id!r} cannot be narrowed"
                )
        if cutoff is not None and (not isinstance(cutoff, datetime) or cutoff.utcoffset() is None):
            raise ValueError("cutoff must be timezone-aware")
        if self.capability_id == "corporate-action" and cutoff is None:
            raise ValueError("corporate-action reads require an explicit cutoff")
        if cutoff is not None:
            availability = self.candidates[0].result.manifest.get("availability")
            if isinstance(availability, str) and availability.startswith("assumed"):
                raise ValueError("assumed replay times cannot establish cutoff availability")
        return requested

    def _memory_rows(self, cutoff: datetime | None) -> Iterator[tuple[datetime, Any]]:
        result = cast(Any, self.candidates[0].result)
        for stamp, row in result.events():
            if not isinstance(stamp, datetime) or stamp.utcoffset() != timedelta(0):
                raise ValueError("memory event time must be timezone-aware UTC")
            if (
                cutoff is not None
                and isinstance(row, Mapping)
                and not _historical_daily(self.capability_id, row, stamp)
                and row.get("availability_basis") == "assumed"
            ):
                raise ValueError("assumed replay times cannot establish cutoff availability")
            if cutoff is not None and stamp > cutoff:
                continue
            if cutoff is not None and isinstance(row, Mapping):
                _schema_clocked_fields(
                    self.capability_id,
                    dict(row),
                    cutoff,
                    index_context=self.context is not None
                    and self.context.instrument_kind == "index",
                )
            yield stamp, row

    def _effective_cutoff(self, cutoff: datetime | None) -> datetime | None:
        admitted = self.context.cutoff if self.context is not None else None
        if cutoff is None:
            return admitted
        return min(cutoff, admitted) if admitted is not None else cutoff

    def _check_cutoff_rows(
        self, cells: Iterable[CoverageCell] | None, cutoff: datetime | None
    ) -> None:
        if cutoff is None:
            return
        from joseph_dal.schemas import default_registry

        schema = default_registry().for_capability(self.capability_id)
        index_context = self.context is not None and self.context.instrument_kind == "index"
        descriptor = default_capability_registry().descriptors_by_id.get(self.capability_id)
        check_clocks = descriptor is not None and descriptor.policy.check_observation_clocks
        clocked = schema.require_field_clocks or (schema.index_field_clocks and index_context)
        if not (check_clocks or clocked):
            return
        if any(candidate.daily_views is not None for candidate in self.candidates):
            return
        requested = self.scope if cells is None else self._check_requested(cells)
        late: set[CoverageCell] = set()
        visible: set[CoverageCell] = set()
        for candidate, scope in self._selections(requested):
            events = _cutoff_events(candidate.result, self.capability_id, scope)
            for cell, stamp, row in events:
                if cell not in scope:
                    continue
                if check_clocks and _observation_after_cutoff(self.capability_id, stamp, cutoff):
                    late.add(cell)
                    continue
                if not isinstance(row, Mapping):
                    raise TypeError("point-in-time row must be a mapping")
                _schema_clocked_fields(
                    self.capability_id, dict(row), cutoff, index_context=index_context
                )
                if stamp > cutoff:
                    late.add(cell)
                    continue
                visible.add(cell)
        if missing := late - visible:
            raise ValueError(f"no row available by cutoff for {len(missing)} cells")

    def _memory_events(
        self,
        cells: Iterable[CoverageCell] | None = None,
        *,
        cutoff: datetime | None = None,
    ) -> Iterator[tuple[datetime, Any]]:
        self._validate_memory_read(cells, cutoff)
        yield from self._memory_rows(cutoff)

    def iter_events(
        self,
        cells: Iterable[CoverageCell] | None = None,
        *,
        cutoff: datetime | None = None,
    ) -> Iterator[tuple[datetime, Any]]:
        cutoff = self._effective_cutoff(cutoff)
        if cells is not None:
            cells = frozenset(cells)
        self._check_cutoff_rows(cells, cutoff)
        yield from self._iter_events_checked(cells, cutoff=cutoff)

    def _iter_events_checked(
        self,
        cells: frozenset[CoverageCell] | None,
        *,
        cutoff: datetime | None,
        binding: ContractBinding | None = None,
        check_binding: bool = False,
    ) -> Iterator[tuple[datetime, Any]]:
        if check_binding and current_contract_binding() is not binding:
            self._check_cutoff_rows(cells, cutoff)
        if self.mode == "memory":
            yield from self._memory_events(cells, cutoff=cutoff)
            return
        requested = self.scope if cells is None else self._check_requested(cells)
        result = self._combined_result(self._selections(requested))
        stream: Stream[Any, Any] = m.window_stream_for(self, result, cutoff)
        first = True
        try:
            while (stamp := stream.peek()) is not None:
                first = False
                row = stream.next()
                if cutoff is not None and isinstance(row, Mapping):
                    _schema_clocked_fields(
                        self.capability_id,
                        dict(row),
                        cutoff,
                        index_context=self.context is not None
                        and self.context.instrument_kind == "index",
                    )
                yield stamp, row
        except RevisionVerificationError:
            if check_binding and first:
                self._check_cutoff_rows(cells, cutoff)
            raise
        finally:
            stream.close()

    def events(
        self,
        cells: Iterable[CoverageCell] | None = None,
        *,
        cutoff: datetime | None = None,
    ) -> Iterator[Any]:
        for _, event in self.iter_events(cells, cutoff=cutoff):
            yield event

    def open_stream(
        self, cells: Iterable[CoverageCell] | None = None, *, cutoff: datetime | None = None
    ) -> Stream[Any, Any] | _MemoryEventStream:
        cutoff = self._effective_cutoff(cutoff)
        if cells is not None:
            cells = frozenset(cells)
        binding = current_contract_binding()
        self._check_cutoff_rows(cells, cutoff)
        if self.mode == "memory":
            self._validate_memory_read(cells, cutoff)
            return _MemoryEventStream(self._memory_rows(cutoff))
        if (
            cutoff is not None
            and self.context is not None
            and self.context.instrument_kind == "index"
        ):
            return _MemoryEventStream(
                self._iter_events_checked(cells, cutoff=cutoff, binding=binding, check_binding=True)
            )
        requested = self.scope if cells is None else self._check_requested(cells)
        result = self._combined_result(self._selections(requested))
        return m.window_stream_for(self, result, cutoff)

    def provenance_for(self, cells: Iterable[CoverageCell] | None = None) -> dict[str, Any]:
        requested = self.scope if cells is None else self._check_requested(cells)
        selections = self._selections(requested)
        result = self._combined_result(selections)
        provider_id = (
            selections[0][0].provider_id
            if selections
            else self.candidates[0].provider_id
            if self.candidates
            else ""
        )
        provenance = _provenance(
            self.capability_id,
            provider_id,
            result,
            source=self.source,
            expected_record=self.expected_record,
            mode=self.mode,
        )
        if self.lake_snapshot:
            provenance["lake_snapshot"] = self.lake_snapshot
        provenance.update(_research_catalog_provenance(result.revisions))
        if len(selections) > 1:
            provenance["providers"] = [candidate.provider_id for candidate, _ in selections]
        selector = _selector_metadata(self.context)
        if selector:
            provenance["selector"] = selector
        if self.catalog_binding is not None:
            provenance["catalog_binding"] = json.loads(json.dumps(self.catalog_binding))
        if self.candidates and (daily := self.candidates[0].daily_views) is not None:
            provenance["daily_gaps"] = daily.diagnostics()
        return provenance

    @property
    def provider_id(self) -> str:
        return self.candidates[0].provider_id

    @property
    def providers(self) -> tuple[str, ...]:
        if not self.candidates or not self.scope:
            return (self.candidates[0].provider_id,) if self.candidates else ()
        return tuple(
            dict.fromkeys(candidate.provider_id for candidate, _ in self._selections(self.scope))
        )

    @property
    def result(self) -> PreflightResult:
        return self._combined_result(self._selections(self.scope))

    @property
    def gaps(self) -> frozenset[CoverageCell]:
        return self.demand - self.scope

    @property
    def scope(self) -> frozenset[CoverageCell]:
        return frozenset(cell for candidate in self.candidates for cell in candidate.scope)

    @property
    def provenance(self) -> dict[str, Any]:
        return self.provenance_for(None)


@dataclass(frozen=True)
class CapabilityAdmission:
    """The admitted result, window and provenance for one capability."""

    capability_id: str
    provider_id: str
    window: AdmittedWindow
    provenance: Mapping[str, Any]
    context: AdmissionContext | None = None

    @property
    def result(self) -> PreflightResult:
        return self.window.result

    @property
    def demand(self) -> frozenset[CoverageCell]:
        return self.window.demand

    @property
    def scope(self) -> frozenset[CoverageCell]:
        return self.window.scope

    @property
    def gaps(self) -> frozenset[CoverageCell]:
        return self.window.gaps

    @property
    def mode(self) -> str:
        return self.window.mode

    @property
    def expected_record(self) -> RevisionRecord | None:
        return self.window.expected_record

    @property
    def candidates(self) -> tuple[AdmittedCandidate, ...]:
        return self.window.candidates

    @property
    def providers(self) -> tuple[str, ...]:
        return self.window.providers

    def iter_events(
        self,
        cells: Iterable[CoverageCell] | None = None,
        *,
        cutoff: datetime | None = None,
    ) -> Iterator[tuple[datetime, Any]]:
        return self.window.iter_events(cells, cutoff=cutoff)

    def events(
        self,
        cells: Iterable[CoverageCell] | None = None,
        *,
        cutoff: datetime | None = None,
    ) -> Iterator[Any]:
        return self.window.events(cells, cutoff=cutoff)

    def stream(
        self,
        cells: Iterable[CoverageCell] | None = None,
        *,
        cutoff: datetime | None = None,
    ) -> Stream[Any, Any] | _MemoryEventStream:
        return self.window.open_stream(cells, cutoff=cutoff)


@dataclass(frozen=True)
class AdmissionResult:
    """Admitted capabilities, scoped windows/streams, derived demands and provenance."""

    capabilities: Mapping[str, CapabilityAdmission]
    windows: Mapping[str, AdmittedWindow]
    derived_demands: Mapping[str, frozenset[CoverageCell]] = field(default_factory=dict)
    authority: AuthorityContext | None = None
    physical_member_proofs: Mapping[tuple[date, str, str, datetime], PhysicalMemberProof] = field(
        default_factory=dict
    )
    items: tuple[b.AdmitItemResult, ...] | None = None

    def __post_init__(self) -> None:
        object.__setattr__(
            self, "physical_member_proofs", MappingProxyType(dict(self.physical_member_proofs))
        )
        object.__setattr__(self, "capabilities", MappingProxyType(dict(self.capabilities)))
        object.__setattr__(self, "windows", MappingProxyType(dict(self.windows)))
        object.__setattr__(self, "derived_demands", MappingProxyType(dict(self.derived_demands)))

    @property
    def results(self) -> Mapping[str, CapabilityAdmission]:
        return self.capabilities

    @property
    def provenance(self) -> dict[str, Mapping[str, Any]]:
        return {key: value.provenance for key, value in sorted(self.capabilities.items())}

    @property
    def authority_provenance(self) -> dict[str, Any] | None:
        return None if self.authority is None else self.authority.provenance()

    def capability(self, capability_id: str) -> CapabilityAdmission:
        try:
            return self.capabilities[capability_id]
        except KeyError:
            raise AdmissionError(f"capability {capability_id!r} was not admitted") from None

    def window(self, capability_id: str) -> AdmittedWindow:
        try:
            return self.windows[capability_id]
        except KeyError:
            raise AdmissionError(f"capability {capability_id!r} was not admitted") from None

    def scoped(
        self, capability_id: str, cells: Iterable[CoverageCell]
    ) -> tuple[str, PreflightResult]:
        return self.window(capability_id).scoped(cells)

    def stream(
        self,
        capability_id: str,
        cells: Iterable[CoverageCell] | None = None,
        *,
        cutoff: datetime | None = None,
    ) -> Stream[Any, Any] | _MemoryEventStream:
        return self.window(capability_id).open_stream(cells, cutoff=cutoff)

    def iter_events(
        self,
        capability_id: str,
        cells: Iterable[CoverageCell] | None = None,
        *,
        cutoff: datetime | None = None,
    ) -> Iterator[tuple[datetime, Any]]:
        return self.window(capability_id).iter_events(cells, cutoff=cutoff)

    def events(
        self,
        capability_id: str,
        cells: Iterable[CoverageCell] | None = None,
        *,
        cutoff: datetime | None = None,
    ) -> Iterator[Any]:
        return self.window(capability_id).events(cells, cutoff=cutoff)

    def provenance_for(
        self, capability_id: str, cells: Iterable[CoverageCell] | None = None
    ) -> dict[str, Any]:
        return self.window(capability_id).provenance_for(cells)


def _authority_capability_id() -> str:
    for descriptor in default_capability_registry().descriptors():
        if descriptor.policy.provider_flags.authority_receipt:
            return descriptor.capability_id
    raise AdmissionError("DAL has no declared authority capability")


def _cutoff_events(
    result: PreflightResult, capability: str, scope: frozenset[CoverageCell] | None = None
) -> Iterator[tuple[CoverageCell, datetime, Any]]:
    from joseph_dal.streaming import _decode_scoped

    if _is_memory(result):
        memory = cast(Any, result)
        for cell, (stamp, row) in zip(memory._cells, memory.events(), strict=True):
            yield cell, stamp, row
        return
    for scoped in result.revisions:
        cells = scoped.scope if scope is None else scoped.scope & scope
        yield from _decode_scoped(scoped.provider, scoped.revision, capability, cells)


def _is_memory(result: PreflightResult) -> bool:
    return result.manifest.get("mode") == "memory"


def _result_scope(result: PreflightResult) -> frozenset[CoverageCell]:
    cells: set[CoverageCell] = set()
    for item in result.revisions:
        scope = getattr(item, "scope", None)
        if isinstance(scope, Iterable) and not isinstance(scope, (str, bytes)):
            cells.update(cell for cell in scope if isinstance(cell, CoverageCell))
    return frozenset(cells)


def _result_records(result: PreflightResult) -> list[RevisionRecord]:
    records: list[RevisionRecord] = []
    for item in result.revisions:
        revision = getattr(item, "revision", item)
        record = getattr(revision, "record", None)
        if isinstance(record, RevisionRecord):
            records.append(record)
    return records


def _provider_declared_flags(registration: BatchProviderRegistration) -> ProviderPolicyFlags:
    declared = getattr(registration.provider, "provider_policy_flags", None)
    if declared is None:
        return ProviderPolicyFlags()
    if isinstance(declared, ProviderPolicyFlags):
        return declared
    if isinstance(declared, Mapping):
        try:
            return ProviderPolicyFlags(declared=declared)
        except Exception as exc:  # noqa: BLE001
            raise AdmissionError(
                f"provider {registration.provider_id!r} has invalid policy flags ({exc})"
            ) from None
    if isinstance(declared, (tuple, list, frozenset)):
        if any(not isinstance(name, str) or not name.strip() for name in declared):
            raise AdmissionError(f"provider {registration.provider_id!r} has invalid policy flags")
        return ProviderPolicyFlags(declared={name: True for name in declared})
    raise AdmissionError(f"provider {registration.provider_id!r} has invalid policy flags")


def _effective_flags(
    descriptor: CapabilityDescriptor, registration: BatchProviderRegistration
) -> ProviderPolicyFlags:
    return descriptor.policy.provider_flags.merged(_provider_declared_flags(registration))


def _merge_context(base: AdmissionContext, override: AdmissionContext | None) -> AdmissionContext:
    if override is None:
        return base
    flags = dict(base.provider_policy_flags)
    for name, value in override.provider_policy_flags.items():
        flags[name] = flags.get(name, False) or value
    derived_session_days: Mapping[str, frozenset[date]] | None
    if override.derived_session_days is None:
        derived_session_days = base.derived_session_days
    elif base.derived_session_days is None:
        derived_session_days = override.derived_session_days
    else:
        derived_session_days = MappingProxyType(
            {**base.derived_session_days, **override.derived_session_days}
        )
    return AdmissionContext(
        instrument_kind=override.instrument_kind or base.instrument_kind,
        authority_binding=override.authority_binding or base.authority_binding,
        corporate_actions=base.corporate_actions or override.corporate_actions,
        project_catalog_to_observation=base.project_catalog_to_observation
        or override.project_catalog_to_observation,
        project_catalog_to_future_bar=base.project_catalog_to_future_bar
        or override.project_catalog_to_future_bar,
        session_days=override.session_days
        if override.session_days is not None
        else base.session_days,
        derived_session_days=derived_session_days,
        provider_policy_flags=flags,
        selector=override.selector or base.selector,
        previous_session=override.previous_session
        if override.previous_session is not None
        else base.previous_session,
        cutoff=override.cutoff if override.cutoff is not None else base.cutoff,
        scope=override.scope if override.scope is not None else base.scope,
        contract_binding=override.contract_binding
        if override.contract_binding is not None
        else base.contract_binding,
        catalog_products=override.catalog_products
        if override.catalog_products is not None
        else base.catalog_products,
    )


def _context_for(request: AdmissionRequest, capability: str) -> AdmissionContext:
    return _merge_context(request.context, request.capability_contexts.get(capability))


def _predicate_values(value: str | tuple[str, ...] | None) -> frozenset[str]:
    if value is None:
        return frozenset()
    if isinstance(value, str):
        return frozenset({value})
    return frozenset(value)


def _validate_context_vocabulary(
    context: AdmissionContext,
    registry: CapabilityDescriptorRegistry,
    *,
    capability: str | None = None,
) -> None:
    instrument_kinds: set[str] = set()
    authority_bindings: set[str] = set()
    for descriptor in registry.descriptors():
        for rule in descriptor.policy.policy_rules:
            instrument_kinds.update(_predicate_values(rule.predicate.instrument_kind))
            authority_bindings.update(_predicate_values(rule.predicate.authority_binding))
    where = f" for capability {capability!r}" if capability else ""
    if context.instrument_kind is not None and context.instrument_kind not in instrument_kinds:
        raise AdmissionError(
            f"admission context instrument_kind {context.instrument_kind!r}{where} "
            "is not declared by any capability policy"
        )
    if (
        context.authority_binding is not None
        and context.authority_binding not in authority_bindings
    ):
        raise AdmissionError(
            f"admission context authority_binding {context.authority_binding!r}{where} "
            "is not declared by any capability policy"
        )


def _corporate_actions_active(context: AdmissionContext, flags: ProviderPolicyFlags) -> bool:
    if not flags.enabled("corporate_action_verification"):
        return False
    requested = (
        context.corporate_actions
        or context.provider_policy_flags.get("corporate_actions", False)
        or context.provider_policy_flags.get("corporate_action_verification", False)
    )
    return bool(requested)


def _declared_ids(request: AdmissionRequest) -> dict[str, Any]:
    declared = collect_capability_declarations(request.providers)
    source = request.declared_capabilities
    if source is not None:
        for name, value in collect_capability_declarations(source).items():
            declared.setdefault(name, value)
    return declared


def _join_path(value: Any, base_dir: Path | None, *, capability: str | None, label: str) -> Path:
    if not isinstance(value, (str, Path)):
        who = f" for capability {capability!r}" if capability else ""
        raise AdmissionError(f"{label}{who} must be a path, got {value!r}")
    path = Path(value)
    if path.is_absolute():
        return path
    if base_dir is None:
        who = f" for capability {capability!r}" if capability else ""
        raise AdmissionError(f"{label}{who} requires a base directory for relative path {value!r}")
    return base_dir / path


def _path_sequence(
    value: Any, *, capability: str, label: str, base_dir: Path | None
) -> tuple[Path, ...]:
    if isinstance(value, (str, Path)):
        raw: list[Any] = [value]
    elif isinstance(value, Sequence) and not isinstance(value, (str, bytes)):
        raw = list(value)
    else:
        raise AdmissionError(f"capability {capability!r} {label} must be a path or path sequence")
    if not raw:
        raise AdmissionError(f"capability {capability!r} {label} requires at least one path")
    return tuple(_join_path(item, base_dir, capability=capability, label=label) for item in raw)


def resolve_expected_record(
    capability: str,
    path: Path | str,
    revisions: Sequence[Path | str] | Path | str,
    provider_ids: Sequence[str] = (),
    providers: Mapping[str, BatchProviderRegistration] | None = None,
    *,
    base_dir: Path | None = None,
    declared: Any | None = None,
) -> RevisionRecord:
    """Validate an independent record for exactly one pinned revision.
    Resolve against ``base_dir`` outside the revision directory. Reject aliases
    of the provider receipt, including symbolic and hard links."""
    registry = default_capability_registry(declared=declared)
    registry.validate(capability)
    raw = [revisions] if isinstance(revisions, (str, Path)) else list(revisions)
    if len(raw) != 1:
        raise AdmissionError(
            f"invalid expected record for capability {capability!r}: "
            "expected record requires exactly one pinned revision"
        )
    try:
        paths = tuple(
            _join_path(item, base_dir, capability=capability, label="revision") for item in raw
        )
    except AdmissionError as exc:
        raise AdmissionError(
            f"invalid expected record for capability {capability!r}: {exc}"
        ) from None
    record = _resolve_expected_record(
        capability=capability,
        path=path,
        revisions=paths,
        provider_ids=provider_ids,
        providers=providers or {},
        base_dir=base_dir,
    )
    _expected_identity_for_provider(capability, record, provider_ids, providers or {})
    return record


def _resolve_expected_record(
    *,
    capability: str,
    path: Any,
    revisions: tuple[Path, ...],
    provider_ids: Sequence[str],
    providers: Mapping[str, BatchProviderRegistration],
    base_dir: Path | None,
) -> RevisionRecord:
    if len(revisions) != 1:
        raise AdmissionError(
            f"expected record for capability {capability!r} requires exactly one pinned revision"
        )
    if base_dir is not None and not isinstance(base_dir, Path):
        raise AdmissionError(
            f"invalid expected record for capability {capability!r}: base directory is invalid"
        )
    if not isinstance(path, (str, Path)):
        raise AdmissionError(
            f"invalid expected record for capability {capability!r}: "
            f"expected record path must be a path, got {path!r}"
        )
    record_path = Path(path)
    if not record_path.is_absolute():
        if base_dir is None:
            raise AdmissionError(
                f"invalid expected record for capability {capability!r}: "
                f"base directory is unavailable for relative path {path!r}"
            )
        record_path = base_dir / record_path
    try:
        resolved = record_path.resolve(strict=True)
    except OSError as exc:
        raise AdmissionError(
            f"invalid expected record for capability {capability!r}: "
            f"missing or unreadable expected record {record_path} ({exc})"
        ) from None
    root_path = revisions[0]
    try:
        root = root_path.resolve(strict=True)
    except OSError as exc:
        raise AdmissionError(
            f"invalid expected record for capability {capability!r}: "
            f"cannot resolve pinned revision {root_path} ({exc})"
        ) from None
    receipt_names = {
        getattr(providers[provider_id].provider, "receipt_name", "receipt.json")
        for provider_id in provider_ids
        if provider_id in providers
    }
    try:
        m.check_expected_location(
            record_path, resolved, root, (root / name for name in receipt_names or {"receipt.json"})
        )
    except (OSError, ValueError) as exc:
        raise AdmissionError(
            f"invalid expected record for capability {capability!r}: {exc}"
        ) from None
    try:
        text = resolved.read_text(encoding="utf-8")
        return RevisionRecord.model_validate_json(text)
    except (OSError, UnicodeError, ValueError, TypeError) as exc:
        raise AdmissionError(
            f"invalid expected record for capability {capability!r}: "
            f"malformed expected record ({exc})"
        ) from None


def _expected_identity_for_provider(
    capability: str,
    record: RevisionRecord,
    provider_ids: Sequence[str],
    providers: Mapping[str, BatchProviderRegistration],
) -> None:
    if not provider_ids:
        return
    provider_id = provider_ids[0]
    registration = providers.get(provider_id)
    if registration is None:
        return
    declaration = registration.capabilities.get(capability)
    legacy_id = getattr(registration.provider, "legacy_capability_id", None)
    allowed = {capability}
    if isinstance(legacy_id, str) and legacy_id:
        allowed.add(legacy_id)
    if record.capability_id not in allowed:
        raise AdmissionError(
            f"capability {capability!r}: expected record capability mismatch: "
            f"got {record.capability_id!r}, expected one of {sorted(allowed)}"
        )
    if declaration is not None and record.source != declaration.source:
        raise AdmissionError(
            f"capability {capability!r}: expected record source mismatch: "
            f"got {record.source!r}, expected {declaration.source!r}"
        )


def resolve_authority(
    *,
    sources: Mapping[str, Sequence[str]],
    providers: Mapping[str, BatchProviderRegistration],
    revisions: Mapping[str, Any] | None = None,
    expected_records: Mapping[str, Any] | None = None,
    base_dir: Path | None = None,
    cache_dir: Path | None = None,
    provider_settings: Mapping[str, Mapping[str, Any]] | None = None,
    declared: Any | None = None,
    governed_capabilities: Iterable[str] | None = None,
    location_env: str = "JOSEPH_DAL_AUTHORITY",
) -> AuthorityContext | None:
    """Resolve and verify the configured authority receipt before data admission."""
    declared_values = collect_capability_declarations(providers)
    if declared is not None:
        for name, value in collect_capability_declarations(declared).items():
            declared_values.setdefault(name, value)
    registry = default_capability_registry(declared=declared_values)
    for capability in sources:
        registry.validate(capability)
    authority_capability = _authority_capability_id()
    revision_config = revisions or {}
    expected_config = expected_records or {}
    for capability in revision_config:
        registry.validate(capability)
    for capability in expected_config:
        registry.validate(capability)
    cache_root = resolve_cache_root(cache_dir) if cache_dir is not None else resolve_cache_root()
    if authority_capability not in sources:
        governed = (
            set(governed_capabilities)
            if governed_capabilities is not None
            else {
                capability
                for capability in sources
                if registry.for_capability(capability).policy.authority_governed
            }
        )
        for capability in governed & sources.keys():
            for name in sources[capability]:
                registration = providers.get(name)
                if registration is None:
                    continue
                if getattr(registration.provider, "published_only", False) is True:
                    raise AdmissionError(
                        f"configure dal.sources.{authority_capability} for published market data"
                    )
        return None
    authority_providers = sources[authority_capability]
    if isinstance(authority_providers, (str, bytes)) or len(authority_providers) != 1:
        raise AdmissionError(f"{authority_capability} requires one provider")
    provider_id = authority_providers[0]
    registration = providers.get(provider_id)
    if registration is None:
        raise AdmissionError(f"{authority_capability} provider {provider_id!r} is not registered")
    declaration = registration.capabilities.get(authority_capability)
    if declaration is None or registration.transports != ("file",):
        raise AdmissionError("configure one file provider for contract-authority")
    pins: tuple[Path, ...] = ()
    if authority_capability in revision_config:
        pins = _path_sequence(
            revision_config[authority_capability],
            capability=authority_capability,
            label="revision",
            base_dir=base_dir,
        )
        if len(pins) != 1:
            raise AdmissionError(f"{authority_capability} requires one revision directory")
        root = pins[0]
        pinned = True
    else:
        location = os.environ.get(location_env)
        if not location:
            raise AdmissionError(f"set dal.revisions.{authority_capability} or {location_env}")
        root = cache_root / location
        try:
            inside = root.resolve().is_relative_to(cache_root.resolve())
        except OSError:
            inside = False
        if not inside:
            raise AdmissionError(f"{location_env} must be under the DAL cache root")
        pinned = False
    expected: RevisionRecord | None = None
    if authority_capability in expected_config:
        expected = _resolve_expected_record(
            capability=authority_capability,
            path=expected_config[authority_capability],
            revisions=pins,
            provider_ids=(provider_id,),
            providers=providers,
            base_dir=base_dir,
        )
    receipt = str(getattr(registration.provider, "receipt_name", "receipt.json"))
    namespace = cache_root / ("provider-" + sha256(provider_id.encode("ascii")).hexdigest())
    try:
        managed_path = (
            root.resolve() == root and root.parent == namespace and not root.name.startswith(".")
        )
    except OSError:
        managed_path = False
    try:
        before = root.stat(follow_symlinks=False)
    except OSError as exc:
        label = "pinned authority" if pinned else "authority"
        raise AdmissionError(
            f"invalid contract authority: missing or unreadable {label} at {root} ({exc})"
        ) from None
    try:
        revision = admit_receipt_file(root, receipt, expected)
    except RevisionVerificationError as exc:
        if managed_path:
            try:
                same = os.path.samestat(before, root.stat(follow_symlinks=False))
            except OSError:
                same = False
            if same:
                # DAL checks its ownership marker and re-verifies corruption under lock.
                retire_corrupt(
                    root,
                    receipt,
                    declaration.source,
                    declaration.schema_version,
                    authority_capability,
                )
        if (
            not managed_path
            and isinstance(exc.__cause__, OSError)
            and exc.__cause__.errno == errno.ENOENT
        ):
            label = "pinned authority" if pinned else "authority"
            raise AdmissionError(
                f"invalid contract authority: missing or unreadable {label} "
                f"receipt {root / receipt} ({exc})"
            ) from None
        raise
    if (revision.record.source, revision.record.schema_version) != (
        declaration.source,
        declaration.schema_version,
    ):
        raise AdmissionError("authority receipt does not match its provider")
    validate_authority(revision, (), path="lineage.json", expected_record=expected)
    return AuthorityContext(
        revision=revision,
        pinned=pinned,
        expected_record=expected,
        provider_id=provider_id,
        root=root,
        receipt_name=receipt,
    )


class _PairedCatalogProvider:
    """Keep the provider's coverage cell beside each verified catalog row."""

    def __init__(self, provider: Any) -> None:
        self.provider = provider
        self.legacy_capability_id = getattr(provider, "legacy_capability_id", None)

    def iter_events_scoped(
        self, revision: AdmittedRevision, capability: str, *, cells: frozenset[CoverageCell]
    ) -> Iterator[tuple[CoverageCell, datetime, tuple[CoverageCell, Any]]]:
        missing = object()
        scoped = getattr(self.provider, "iter_events_scoped", missing)
        if scoped is missing:
            events = iter(self.provider.iter_events(revision, capability))
        else:
            if not callable(scoped):
                raise TypeError("iter_events_scoped must be callable")
            events = iter(scoped(revision, capability, cells=cells))
        try:
            for cell, timestamp, row in events:
                yield cell, timestamp, (cell, row)
        finally:
            close = getattr(events, "close", None)
            if callable(close):
                close()


def _catalog_binding_pairs(
    capability: str,
    context: AdmissionContext,
    cells: Iterable[CoverageCell],
    normalized_demands: Mapping[str, set[CoverageCell]],
) -> frozenset[tuple[str, date]]:
    cell_list = tuple(cells)
    if capability in _BINDING_BAR_CAPABILITIES:
        pairs = {
            (c.symbol, c.day)
            for c in cell_list
            if c.symbol is not None
            and c.day is not None
            and _is_canonical_product_cell_symbol(c.symbol)
        }
        if pairs:
            return frozenset(pairs)
    products = _binding_products(capability, context, frozenset(cell_list), normalized_demands)
    days = {c.day for c in cell_list if c.day is not None}
    return frozenset((product, day) for day in days for product in products)


def _parsed_manifest_rows(
    manifest: Mapping[str, Any],
) -> list[tuple[dict[str, Any], frozenset[CoverageCell]]] | None:
    if manifest.get("status") != "success":
        return None
    revisions = manifest.get("revisions")
    if not isinstance(revisions, list):
        return None
    parsed: list[tuple[dict[str, Any], frozenset[CoverageCell]]] = []
    for row in revisions:
        if (
            not isinstance(row, dict)
            or set(row) != {"root", "record", "scope"}
            or not isinstance(row.get("root"), str)
            or not row["root"]
            or not isinstance(row.get("record"), dict)
        ):
            return None
        raw_scope = row.get("scope")
        if not isinstance(raw_scope, list) or not raw_scope:
            return None
        scope_cells: set[CoverageCell] = set()
        for raw in raw_scope:
            if (
                not isinstance(raw, dict)
                or set(raw)
                not in (
                    {"capability_id", "day", "symbol"},
                    {"capability_id", "day", "symbol", "interval"},
                )
                or not isinstance(raw.get("capability_id"), str)
                or not isinstance(raw.get("day"), str)
                or (raw.get("symbol") is not None and not isinstance(raw.get("symbol"), str))
                or (raw.get("interval") is not None and type(raw.get("interval")) is not int)
            ):
                return None
            try:
                scope_cells.add(
                    CoverageCell(
                        raw["capability_id"],
                        date.fromisoformat(raw["day"]),
                        raw.get("symbol"),
                        raw.get("interval"),
                    )
                )
            except ValueError:
                return None
        if len(scope_cells) != len(raw_scope) or _cells(scope_cells) != raw_scope:
            return None
        parsed.append((row, frozenset(scope_cells)))
    return parsed


def _manifest_scope_cells(manifest: Mapping[str, Any]) -> set[CoverageCell] | None:
    parsed = _parsed_manifest_rows(manifest)
    if parsed is None:
        return None
    return {cell for _row, scope in parsed for cell in scope}


def _manifest_declared_demand(manifest: Mapping[str, Any]) -> frozenset[CoverageCell] | None:
    raw_demand = manifest.get("demand")
    if not isinstance(raw_demand, list) or not raw_demand:
        return None
    cells: set[CoverageCell] = set()
    for raw in raw_demand:
        if (
            not isinstance(raw, dict)
            or set(raw)
            not in (
                {"capability_id", "day", "symbol"},
                {"capability_id", "day", "symbol", "interval"},
            )
            or not isinstance(raw.get("capability_id"), str)
            or (raw.get("day") is not None and not isinstance(raw.get("day"), str))
            or (raw.get("symbol") is not None and not isinstance(raw.get("symbol"), str))
            or (raw.get("interval") is not None and type(raw.get("interval")) is not int)
        ):
            return None
        try:
            cells.add(
                CoverageCell(
                    raw["capability_id"],
                    date.fromisoformat(raw["day"]) if raw["day"] is not None else None,
                    raw.get("symbol"),
                    raw.get("interval"),
                )
            )
        except ValueError:
            return None
    if len(cells) != len(raw_demand) or _cells(cells) != raw_demand:
        return None
    return frozenset(cells)


def _validate_catalog_binding_manifest(manifest: Mapping[str, Any]) -> None:
    parsed = _parsed_manifest_rows(manifest)
    declared = _manifest_declared_demand(manifest)
    if parsed is None or declared is None:
        raise AdmissionError("invalid replay manifest")
    covered = {cell for _row, scope in parsed for cell in scope}
    if covered != set(declared):
        raise AdmissionError("manifest identity or demand mismatch")
    for row, _scope in parsed:
        try:
            record = RevisionRecord.model_validate(row["record"])
        except ValueError:
            raise AdmissionError("invalid replay manifest") from None
        if record.source != manifest.get("source") or record.capability_id != manifest.get(
            "capability_id"
        ):
            raise AdmissionError("manifest identity or demand mismatch")


def _narrow_catalog_manifest(
    manifest: Mapping[str, Any], wanted: frozenset[CoverageCell]
) -> tuple[Mapping[str, Any], bool]:
    parsed = _parsed_manifest_rows(manifest)
    if parsed is None:
        return manifest, False
    narrowed_rows: list[dict[str, Any]] = []
    for row, scope in parsed:
        kept = frozenset(scope & wanted)
        if not kept:
            continue
        copied = dict(row)
        copied["scope"] = _cells(kept)
        narrowed_rows.append(copied)
    narrowed = dict(manifest)
    narrowed["demand"] = _cells(wanted)
    narrowed["revisions"] = narrowed_rows
    narrowed["gaps"] = []
    changed = narrowed["demand"] != manifest.get("demand") or narrowed["revisions"] != manifest.get(
        "revisions"
    )
    return narrowed, changed


def _catalog_manifest_gap(
    manifest: Mapping[str, Any],
    wanted: frozenset[CoverageCell],
    *,
    target_capability: str,
) -> GapError | None:
    covered = _manifest_scope_cells(manifest)
    if covered is None:
        return None
    missing = frozenset(wanted - covered)
    if not missing:
        return None
    return GapError(
        missing,
        payload={
            "type": "catalog_binding_gap",
            "reason": "catalog replay manifest does not cover binding catalog cells",
            "target_capability_id": target_capability,
            "catalog_capability_id": _BINDING_CATALOG_CAPABILITY,
            "missing_cells": _cells(missing),
            "catalog_cells": _cells(wanted),
        },
    )


def _catalog_rows_from_results(
    results: Iterable[PreflightResult], capability: str
) -> list[tuple[date | None, str | None, Mapping[str, Any]]]:
    rows: list[tuple[date | None, str | None, Mapping[str, Any]]] = []
    for result in results:
        if _is_memory(result):
            events = cast(Any, result).events()
            for _stamp, row in events:
                if not isinstance(row, Mapping):
                    raise AdmissionError(f"invalid catalog row in {capability!r} admission")
                rows.append((None, None, row))
            continue
        for scoped in result.revisions:
            provider = _PairedCatalogProvider(scoped.provider)
            stream: Stream[Any, Any] = open_stream((scoped,), capability, provider)
            with closing(stream):
                while stream.peek() is not None:
                    cell, row = stream.next()
                    if not isinstance(cell, CoverageCell) or not isinstance(row, Mapping):
                        raise AdmissionError(f"invalid catalog row in {capability!r} admission")
                    rows.append((cell.day, cell.symbol, row))
    return rows


def _project_catalog_demands(
    capability: str,
    window: AdmittedWindow,
    descriptor: CapabilityDescriptor,
    context: AdmissionContext,
    registry: CapabilityDescriptorRegistry,
) -> dict[str, frozenset[CoverageCell]]:
    active: list[tuple[str, str, str, str]] = []
    for rule in descriptor.policy.derived_demands:
        if rule.relation == "catalog_to_observation":
            if context.project_catalog_to_observation:
                active.append(
                    (
                        rule.target_capability_id,
                        rule.day_field,
                        rule.symbol_field,
                        rule.product_field,
                    )
                )
        elif rule.relation == "catalog_to_future_bar" and context.project_catalog_to_future_bar:
            active.append(
                (rule.target_capability_id, rule.day_field, rule.symbol_field, rule.product_field)
            )
    if not active:
        return {}
    for rule_target, _day_field, _symbol_field, _product_field in active:
        registry.validate(rule_target)
    rows = _catalog_rows_from_results(
        (candidate.result for candidate in window.candidates), capability
    )
    derived: dict[str, set[CoverageCell]] = {}
    for target, day_field, symbol_field, product_field in active:
        target_cells = derived.setdefault(target, set())
        target_session_days = (
            context.derived_session_days.get(target)
            if context.derived_session_days is not None
            else None
        )
        effective_session_days = (
            target_session_days if target_session_days is not None else context.session_days
        )
        for cell_day, cell_symbol, row in rows:
            symbol = row.get(symbol_field)
            product = row.get(product_field)
            raw_day = row.get(day_field)
            try:
                row_day = date.fromisoformat(raw_day) if isinstance(raw_day, str) else raw_day
            except ValueError:
                row_day = None
            day = cell_day if cell_day is not None else row_day
            if (
                not isinstance(symbol, str)
                or not symbol
                or not isinstance(product, str)
                or not product
                or type(day) is not date
                or (cell_symbol is not None and product != cell_symbol)
                or (cell_day is not None and row_day is not None and row_day != cell_day)
            ):
                raise AdmissionError(f"invalid catalog row in {capability!r} admission")
            if effective_session_days is not None and day not in effective_session_days:
                continue
            try:
                target_cells.add(CoverageCell(target, day, symbol))
            except ValueError:
                raise AdmissionError(
                    f"invalid catalog projection cell for capability {target!r}"
                ) from None
    return {target: frozenset(cells) for target, cells in derived.items()}


def _provenance(
    capability: str,
    provider_id: str,
    result: PreflightResult,
    *,
    source: str,
    expected_record: RevisionRecord | None,
    mode: str,
) -> dict[str, Any]:
    manifest = result.manifest
    resolved_source = str(manifest.get("source") or source)
    if mode == "memory" or _is_memory(result):
        provenance: dict[str, Any] = {
            "capability": capability,
            "provider": provider_id,
            "source": resolved_source,
            "mode": "memory",
            "scope": _cells(_result_scope(result)),
        }
        if "cache" in manifest:
            provenance["cache"] = dict(manifest["cache"])
        if "availability" in manifest:
            provenance["availability"] = manifest["availability"]
        if "rows" in manifest:
            provenance["rows"] = manifest["rows"]
        return provenance
    rows = sorted(
        manifest.get("revisions", ()),
        key=lambda row: (
            str(row.get("record", {}).get("revision_id", "")),
            repr(row.get("scope", ())),
        ),
    )
    revisions: list[dict[str, Any]] = []
    for row in rows:
        if not isinstance(row, Mapping) or not isinstance(row.get("record"), Mapping):
            continue
        record = row["record"]
        entry: dict[str, Any] = {
            "source": record.get("source"),
            "revision_id": record.get("revision_id"),
            "content_digest": record.get("content_digest"),
            "scope": row.get("scope", []),
            "receipt": dict(record),
        }
        revisions.append(entry)
    provenance = {
        "capability": capability,
        "provider": provider_id,
        "source": resolved_source,
        "revisions": revisions,
        "scope": _cells(_result_scope(result)),
    }
    if "cache" in manifest:
        provenance["cache"] = dict(manifest["cache"])
    if expected_record is not None:
        provenance["expected_record"] = revision_identity(expected_record)
    return provenance


def _selector_metadata(context: AdmissionContext | None) -> dict[str, Any]:
    if context is None:
        return {}
    metadata: dict[str, Any] = {}
    if context.selector is not None:
        metadata["selector"] = context.selector
    if context.previous_session is not None:
        metadata["previous_session"] = context.previous_session.isoformat()
    if context.cutoff is not None:
        metadata["cutoff"] = context.cutoff.isoformat()
    if context.scope is not None:
        metadata["scope"] = _cells(context.scope)
    return metadata


def _validate_candidate_result(
    *,
    capability: str,
    descriptor: CapabilityDescriptor,
    registry: CapabilityDescriptorRegistry,
    request: AdmissionRequest,
    revision_paths: Mapping[str, tuple[Path, ...]],
    resolved_expected: RevisionRecord | None,
    authority: AuthorityContext | None,
    candidates: Sequence[AdmittedCandidate],
    lake: LakeChecks,
    requested: frozenset[CoverageCell],
) -> None:
    context = _context_for(request, capability)
    index_ids = descriptor.policy.receipt_ids_for_role("index")
    index_set = set(index_ids)
    governed_sources = any(
        registry.for_capability(other).policy.authority_governed for other in request.sources
    )
    derived_futures_window = authority is not None and governed_sources
    if context.authority_binding == "standalone" and derived_futures_window:
        raise AdmissionError(
            f"capability {capability!r}: admission context authority_binding 'standalone' "
            "conflicts with the derived futures authority window"
        )
    if context.authority_binding is not None:
        futures_window = context.authority_binding == "futures"
    else:
        futures_window = derived_futures_window
    authority_capability = _authority_capability_id()
    is_authority = descriptor.policy.provider_flags.authority_receipt
    lineage_required = False
    for candidate in candidates:
        registration = request.providers.get(candidate.provider_id)
        if registration is None:
            raise AdmissionError(
                f"capability {capability!r}: candidate provider "
                f"{candidate.provider_id!r} is not registered"
            )
        records = _result_records(candidate.result)
        receipts = {record.capability_id for record in records}
        legacy_id = getattr(registration.provider, "legacy_capability_id", None)
        recorded_index = bool(receipts & index_set)
        marker = getattr(registration.provider, "legacy_adapter", None)
        trusted_index = (
            legacy_id in index_set
            and isinstance(marker, dict)
            and isinstance(marker.get("id"), str)
            and bool(marker["id"])
        )
        instrument_kind = context.instrument_kind or (
            "index" if recorded_index or legacy_id in index_set else None
        )
        if legacy_id in descriptor.legacy_capability_ids:
            receipt_identity: str | None = str(legacy_id)
        elif len(receipts) == 1:
            receipt_identity = next(iter(receipts))
        else:
            receipt_identity = None
        binding = context.authority_binding or ("futures" if futures_window else "standalone")
        policy = descriptor.policy.resolve(
            instrument_kind=instrument_kind,
            authority_binding=binding,
            legacy_capability_id=receipt_identity,
        )
        if (recorded_index or legacy_id in index_set) and (
            len(receipts) != 1 or (legacy_id is not None and receipts != {legacy_id})
        ):
            raise AdmissionError(f"capability {capability!r}: index source identity mismatch")
        if capability in lake.pins or request.manifest is not None:
            if capability in lake.pins:
                lake.verify(capability, candidate.result, requested, context.cutoff)
            continue
        published_only = getattr(registration.provider, "published_only", False) is True
        expects_authority = policy.requires_authority_lineage and (
            policy.authority_governed
            or futures_window
            or recorded_index
            or instrument_kind == "index"
        )
        if expects_authority and not is_authority and authority is None:
            if recorded_index or instrument_kind == "index" or legacy_id in index_set:
                raise AdmissionError(f"index source requires {authority_capability}")
            if published_only or futures_window:
                raise AdmissionError(
                    f"capability {capability!r}: configure dal.sources.{authority_capability} "
                    "for published market data"
                )
        if policy.published_only_requires_pin and published_only and not trusted_index:
            pins = revision_paths.get(capability, ())
            expected_configured = capability in request.expected_records
            expected_ids = set(policy.expected_record_capability_ids or index_ids)
            if (
                len(pins) != 1
                or not expected_configured
                or resolved_expected is None
                or resolved_expected.capability_id not in expected_ids
                or len(records) != 1
                or records[0] != resolved_expected
            ):
                raise AdmissionError(
                    f"ambiguous published {capability} source in futures authority window"
                )
        if policy.requires_authority_lineage and not is_authority:
            lineage_required = True
    if authority is not None and lineage_required:
        lineage_sources: list[Any] = []
        for candidate in candidates:
            for item in candidate.result.revisions:
                lineage_sources.append(getattr(item, "revision", item))
        if not lineage_sources:
            raise AdmissionError(
                f"invalid contract authority: no selected source revisions for {capability!r}"
            )
        try:
            validate_authority(
                authority.revision,
                lineage_sources,
                path="lineage.json",
                expected_record=authority.expected_record,
            )
        except RevisionVerificationError as exc:
            raise AdmissionError(f"invalid contract authority: {exc}") from None


def _pinned_partial_preflight(
    *,
    capability: str,
    cells: frozenset[CoverageCell],
    provider_ids: Sequence[str],
    providers: Mapping[str, BatchProviderRegistration],
    work_dir: Path,
    revision_paths: tuple[Path, ...],
    expected_record: RevisionRecord | None,
    provider_settings: Mapping[str, Mapping[str, Any]] | None,
    corporate_actions: bool,
    contract_authority: bool,
    persist_manifest: bool,
    contract_binding: ContractBinding | None = None,
    catalog_binding_provenance: Mapping[str, Any] | None = None,
) -> tuple[str, PreflightResult]:
    if len(provider_ids) != 1:
        raise AdmissionError(f"explicit replay for capability {capability!r} requires one provider")
    provider_id = provider_ids[0]
    registration = providers[provider_id]
    declaration = registration.capabilities.get(capability)
    if declaration is None:
        raise AdmissionError(f"provider {provider_id!r} has no {capability} capability")
    policy = resolve_cache_policy(registration, provider_settings)
    check_uncached_features(
        provider_id,
        policy,
        expected_record=expected_record,
        pinned_revisions=True,
        corporate_actions=corporate_actions,
        contract_authority=contract_authority,
    )
    cache_dir = work_dir / capability
    source = _BatchSource(registration, declaration, "strict_local", work_dir, cache_dir)
    source._check_offline_methods(cached=False)
    spec = SourceSpec(source, revisions=revision_paths)
    result = _preflight(
        cells,
        spec,
        allow_partial=True,
        persist_manifest=persist_manifest,
        expected_record=expected_record,
        cache_provenance=policy.provenance(),
        contract_binding=contract_binding,
        catalog_binding_provenance=catalog_binding_provenance,
    )
    return provider_id, result


def _config_path_count(value: Any, *, capability: str, option: str) -> int:
    if isinstance(value, (str, Path)):
        return 1
    if isinstance(value, Sequence) and not isinstance(value, (str, bytes)):
        return len(value)
    raise AdmissionError(f"capability {capability!r} {option} must be a path or path sequence")


def validate_admission_config(
    *,
    sources: Mapping[str, Sequence[str]] | None = None,
    revisions: Mapping[str, Any] | None = None,
    replay_manifests: Mapping[str, Any] | None = None,
    expected_records: Mapping[str, Any] | None = None,
    cache_dir: Path | None = None,
    corporate_actions: bool = False,
    authority_capability: str = "future-contract-authority",
    declared: Any | None = None,
    manifest: Any = None,
    lake_snapshots: Mapping[str, Any] | None = None,
) -> None:
    """Validate new admission configuration boundaries before data access."""
    registry = default_capability_registry(declared=declared)
    if manifest is not None:
        pins = (revisions, replay_manifests, lake_snapshots, expected_records)
        m.validate_bundle_cache_config(check_manifest_pin(manifest, pins), registry, cache_dir)
    authority_capability = registry.validate(authority_capability)
    source_map: dict[str, Sequence[str]] = {}
    for capability, provider_ids in (sources or {}).items():
        canonical = registry.validate(capability)
        if (
            isinstance(provider_ids, (str, bytes))
            or not isinstance(provider_ids, Sequence)
            or not provider_ids
        ):
            raise AdmissionError(
                f"capability {canonical!r} requires a nonempty provider priority sequence"
            )
        ids = tuple(provider_ids)
        if any(
            not isinstance(provider_id, str) or not provider_id.strip() for provider_id in ids
        ) or len(set(ids)) != len(ids):
            raise AdmissionError(f"capability {canonical!r} has invalid or duplicate provider IDs")
        if registry.for_capability(canonical).policy.exact_archive_replay and len(ids) != 1:
            raise AdmissionError(f"{canonical}: archive replay requires one registered source")
        source_map[canonical] = ids
    revision_map: dict[str, Any] = {}
    for capability, value in (revisions or {}).items():
        canonical = registry.validate(capability)
        count = _config_path_count(value, capability=canonical, option="revision")
        if count < 1:
            raise AdmissionError(f"capability {canonical!r} revision requires at least one path")
        revision_map[canonical] = value
    manifest_map: dict[str, Any] = {}
    for capability, value in (replay_manifests or {}).items():
        canonical = registry.validate(capability)
        if not isinstance(value, (str, Path, Mapping)):
            raise AdmissionError(
                f"replay manifest for capability {canonical!r} must be a path or mapping"
            )
        manifest_map[canonical] = value
    expected_map: dict[str, Any] = {}
    for capability, value in (expected_records or {}).items():
        canonical = registry.validate(capability)
        if not isinstance(value, (str, Path)):
            raise AdmissionError(f"expected record for capability {canonical!r} must be a path")
        expected_map[canonical] = value
    conflicts = revision_map.keys() & manifest_map.keys()
    if conflicts:
        conflict = min(conflicts)
        raise AdmissionError(
            f"capability {conflict!r} appears in both revisions and replay manifests"
        )
    for capability in revision_map.keys() | manifest_map.keys() | expected_map.keys():
        revisions = revision_map.get(capability, ())
        m.validate_expected_pin(
            registry.for_capability(capability),
            _config_path_count(revisions, capability=capability, option="revision"),
            has_manifest=capability in manifest_map,
            has_expected=capability in expected_map,
        )
    market_pins = (revision_map.keys() | manifest_map.keys()) - {authority_capability}
    if authority_capability in manifest_map:
        raise AdmissionError(
            f"use revisions to pin capability {authority_capability!r}; "
            "replay manifests cannot pin authority"
        )
    if authority_capability in revision_map:
        if (
            authority_capability not in source_map
            or len(source_map[authority_capability]) != 1
            or _config_path_count(
                revision_map[authority_capability],
                capability=authority_capability,
                option="revision",
            )
            != 1
        ):
            raise AdmissionError(
                f"capability {authority_capability!r} requires one source and one revision directory"
            )
    elif authority_capability in source_map and len(source_map[authority_capability]) != 1:
        raise AdmissionError(f"{authority_capability} requires one provider")
    if market_pins:
        market_sources = set(source_map) - {authority_capability}
        missing = sorted(market_sources - market_pins)
        if missing:
            raise AdmissionError(
                "explicit replay requires pins for all sources and no cache_dir: "
                f"capability {missing[0]!r} has no pinned revision or replay manifest"
            )
        if cache_dir is not None:
            conflict = min(market_pins)
            raise AdmissionError(
                f"explicit pinned replay for capability {conflict!r} cannot combine with cache_dir"
            )
    for capability in revision_map.keys() | manifest_map.keys():
        if capability not in source_map:
            raise AdmissionError(
                f"pinned revision for capability {capability!r} has no configured source"
            )
        if len(source_map[capability]) != 1:
            raise AdmissionError(
                f"explicit replay for capability {capability!r} requires one provider"
            )
    if corporate_actions:
        flagged = [
            descriptor.capability_id
            for descriptor in registry.descriptors()
            if descriptor.policy.provider_flags.enabled("corporate_action_verification")
        ]
        if not flagged:
            raise AdmissionError(
                "corporate actions require a capability declaring corporate-action verification"
            )
        for capability in flagged:
            if (
                capability not in source_map
                or len(source_map[capability]) != 1
                or capability not in revision_map
                or _config_path_count(
                    revision_map[capability], capability=capability, option="revision"
                )
                != 1
                or capability not in expected_map
            ):
                raise AdmissionError(
                    f"corporate actions require one pinned {capability} revision and expected record"
                )


def admit_capabilities(request: AdmissionRequest) -> AdmissionResult:
    """Admit grouped capability demands through one validation sequence."""
    if not isinstance(request, AdmissionRequest):
        raise TypeError("admission requires an AdmissionRequest")
    fixed = request.manifest if request.read_policy == "strict_local" else None
    with personal_replay(fixed.sha256 if isinstance(fixed, ManifestRef) else None):
        return _admit(request)


def _admit(request: AdmissionRequest) -> AdmissionResult:
    if request.items is not None:
        return b.admit_batch_items(request)
    request = _prepare_research_request(request)
    declared = _declared_ids(request)
    registry = default_capability_registry(declared=declared)
    if not isinstance(request.demands, Mapping) or not request.demands:
        raise AdmissionError("admission requires grouped capability demands")
    if not isinstance(request.sources, Mapping) or not request.sources:
        raise AdmissionError("admission requires configured capability sources")
    if not isinstance(request.work_dir, Path):
        raise AdmissionError("admission work_dir must be a Path")
    if request.base_dir is not None and not isinstance(request.base_dir, Path):
        raise AdmissionError("admission base_dir must be a Path")
    if request.cache_dir is not None and not isinstance(request.cache_dir, Path):
        raise AdmissionError("admission cache_dir must be a Path")

    # 1. Structural configuration and canonical identity validation before data access.
    validated_sources: dict[str, tuple[str, ...]] = {}
    for capability, provider_ids in request.sources.items():
        canonical = registry.validate(capability)
        if (
            isinstance(provider_ids, (str, bytes))
            or not isinstance(provider_ids, Sequence)
            or not provider_ids
        ):
            raise AdmissionError(
                f"capability {canonical!r} requires a nonempty provider priority sequence"
            )
        ids = tuple(provider_ids)
        if any(
            not isinstance(provider_id, str) or not provider_id.strip() for provider_id in ids
        ) or len(set(ids)) != len(ids):
            raise AdmissionError(f"capability {canonical!r} has invalid or duplicate provider IDs")
        if registry.for_capability(canonical).policy.exact_archive_replay and len(ids) != 1:
            raise AdmissionError(f"{canonical}: archive replay requires one registered source")
        for provider_id in ids:
            if provider_id not in request.providers:
                raise AdmissionError(
                    f"capability {canonical!r} references unregistered provider {provider_id!r}"
                )
        validated_sources[canonical] = ids

    validate_member_request(request)
    original_request = request
    bundle = m.load_bundle_plan(request, registry, validated_sources) if request.manifest else None
    member_proofs, member_binding = prepare_member_proofs(request, bundle, validated_sources)
    lake = m.bundle_lake_checks(request, bundle, registry, validated_sources, LakeChecks)
    request = lake.request
    m.require_research_terms_proof(request, bundle, lake)
    revision_raw: dict[str, Any] = {}
    for capability, value in request.revisions.items():
        canonical = registry.validate(capability)
        revision_raw[canonical] = value
    manifest_raw: dict[str, Any] = {}
    for capability, value in request.replay_manifests.items():
        canonical = registry.validate(capability)
        manifest_raw[canonical] = value
    expected_raw: dict[str, Any] = {}
    for capability, value in request.expected_records.items():
        canonical = registry.validate(capability)
        expected_raw[canonical] = value
    for capability in request.capability_contexts:
        registry.validate(capability)
    _validate_context_vocabulary(request.context, registry)
    for capability, context in request.capability_contexts.items():
        _validate_context_vocabulary(context, registry, capability=capability)

    revision_paths: dict[str, tuple[Path, ...]] = {}
    for capability, value in revision_raw.items():
        revision_paths[capability] = _path_sequence(
            value,
            capability=capability,
            label="revision",
            base_dir=request.base_dir,
        )
    for capability in revision_paths:
        if capability not in validated_sources:
            raise AdmissionError(
                f"pinned revision for capability {capability!r} has no configured source"
            )
    for capability in manifest_raw:
        if capability not in validated_sources:
            raise AdmissionError(
                f"replay manifest for capability {capability!r} has no configured source"
            )
    conflicts = revision_paths.keys() & manifest_raw.keys()
    if conflicts:
        conflict = min(conflicts)
        raise AdmissionError(
            f"capability {conflict!r} appears in both revisions and replay manifests"
        )
    for capability in revision_paths.keys() | manifest_raw.keys() | expected_raw.keys():
        m.validate_expected_pin(
            registry.for_capability(capability),
            len(revision_paths.get(capability, ())),
            has_manifest=capability in manifest_raw,
            has_expected=capability in expected_raw,
        )
    authority_capability = _authority_capability_id()
    if authority_capability in manifest_raw:
        raise AdmissionError(
            f"use pinned revisions for capability {authority_capability!r}; "
            "replay manifests cannot pin authority"
        )
    catalog_binding_only_pins = _BINDING_CATALOG_CAPABILITY in (
        revision_paths.keys() | manifest_raw.keys()
    ) and not any(
        isinstance(key, str)
        and (
            key == _BINDING_CATALOG_CAPABILITY
            or retired_replacement(key) == _BINDING_CATALOG_CAPABILITY
        )
        for key in request.demands
    )
    excluded_market_pins = (
        {authority_capability, _BINDING_CATALOG_CAPABILITY}
        if catalog_binding_only_pins
        else {authority_capability}
    )
    market_pins = (revision_paths.keys() | manifest_raw.keys()) - excluded_market_pins
    if market_pins:
        missing = sorted(set(validated_sources) - excluded_market_pins - market_pins)
        if missing:
            raise AdmissionError(
                "explicit replay requires pins for all sources and no cache_dir: "
                f"capability {missing[0]!r} has no pinned revision or replay manifest"
            )
        if request.cache_dir is not None:
            conflict = min(market_pins)
            raise AdmissionError(
                f"explicit pinned replay for capability {conflict!r} cannot combine with cache_dir"
            )
    for capability in revision_paths.keys() | manifest_raw.keys():
        if len(validated_sources[capability]) != 1:
            raise AdmissionError(
                f"explicit replay for capability {capability!r} requires one provider"
            )

    # Normalize demands, keeping a legacy alias exemption only for legacy adapters.
    normalized_demands: dict[str, set[CoverageCell]] = {}
    legacy_requested: dict[str, str] = {}

    def matching_legacy_provider(target: str, legacy_id: str) -> str | None:
        for provider_id in validated_sources.get(target, ()):
            registration = request.providers[provider_id]
            provider = registration.provider
            if getattr(provider, "legacy_capability_id", None) == legacy_id and isinstance(
                getattr(provider, "legacy_adapter", None), dict
            ):
                return provider_id
        return None

    for raw_capability, raw_cells in request.demands.items():
        if not isinstance(raw_capability, str):
            raise AdmissionError(f"invalid capability ID {raw_capability!r}")
        replacement = retired_replacement(raw_capability)
        legacy_alias: str | None = None
        if replacement is not None:
            if matching_legacy_provider(replacement, raw_capability) is None:
                registry.validate(raw_capability)
            capability = replacement
            legacy_alias = raw_capability
        else:
            capability = registry.validate(raw_capability)
        if capability not in validated_sources:
            raise AdmissionError(f"configure a source for capability {capability!r}")
        if isinstance(raw_cells, (str, bytes)) or not isinstance(raw_cells, Iterable):
            raise AdmissionError(f"demand for capability {capability!r} must be coverage cells")
        cells: set[CoverageCell] = set()
        for cell in raw_cells:
            if not isinstance(cell, CoverageCell):
                raise AdmissionError(
                    f"demand for capability {capability!r} contains a non-cell value"
                )
            cell_replacement = retired_replacement(cell.capability_id)
            if cell_replacement is not None:
                if matching_legacy_provider(cell_replacement, cell.capability_id) is None:
                    registry.validate(cell.capability_id)
                cell_capability = cell_replacement
                if legacy_alias is None:
                    legacy_alias = cell.capability_id
            else:
                cell_capability = registry.validate(cell.capability_id)
            if cell_capability != capability:
                raise AdmissionError(
                    f"demand capability mismatch for {capability!r}: got {cell.capability_id!r}"
                )
            descriptor = registry.for_capability(capability)
            if cell_replacement is not None:
                descriptor.validate_interval(cell.capability_id, cell.interval)
                interval = descriptor.declared_interval(cell.capability_id)
                normalized_cell = CoverageCell(
                    capability,
                    cell.day,
                    cell.symbol,
                    cell.interval if interval is None else interval,
                )
            elif not descriptor.declared:
                descriptor.validate_interval(cell.capability_id, cell.interval)
                normalized_cell = cell
            else:
                normalized_cell = cell
            cells.add(normalized_cell)
        if not cells:
            raise AdmissionError(f"demand for capability {capability!r} is empty")
        if capability in normalized_demands:
            raise AdmissionError(f"demand for capability {capability!r} is declared more than once")
        normalized_demands[capability] = cells
        if legacy_alias is not None:
            legacy_requested[capability] = legacy_alias

    queued: set[str] = set(normalized_demands)
    planned_derived_targets: set[str] = set()
    pending_targets = list(queued)
    while pending_targets:
        capability = pending_targets.pop()
        descriptor = registry.for_capability(capability)
        context = _context_for(request, capability)
        for rule in descriptor.policy.derived_demands:
            enabled = (
                rule.relation == "catalog_to_observation" and context.project_catalog_to_observation
            ) or (
                rule.relation == "catalog_to_future_bar" and context.project_catalog_to_future_bar
            )
            if enabled and rule.target_capability_id in validated_sources:
                planned_derived_targets.add(rule.target_capability_id)
                if rule.target_capability_id not in queued:
                    queued.add(rule.target_capability_id)
                    pending_targets.append(rule.target_capability_id)

    required_map: dict[str, frozenset[CoverageCell]] = {}
    for raw_capability, raw_required in (request.required_demands or {}).items():
        canonical = registry.validate(raw_capability)
        if canonical not in normalized_demands and canonical not in queued:
            raise AdmissionError(
                f"required demand for capability {canonical!r} has no matching demand"
            )
        if isinstance(raw_required, (str, bytes)) or not isinstance(raw_required, Iterable):
            raise AdmissionError(
                f"required demand for capability {canonical!r} must be coverage cells"
            )
        required_cells: set[CoverageCell] = set()
        descriptor = registry.for_capability(canonical)
        for cell in raw_required:
            if not isinstance(cell, CoverageCell):
                raise AdmissionError(
                    f"required demand for capability {canonical!r} contains a non-cell value"
                )
            cell_capability = registry.validate(cell.capability_id)
            if cell_capability != canonical:
                raise AdmissionError(
                    f"required demand capability mismatch for {canonical!r}: "
                    f"got {cell.capability_id!r}"
                )
            if not descriptor.declared:
                descriptor.validate_interval(cell_capability, cell.interval)
            required_cells.add(cell)
        if not required_cells:
            raise AdmissionError(f"required demand for capability {canonical!r} is empty")
        if canonical not in planned_derived_targets:
            outside = required_cells - normalized_demands.get(canonical, frozenset())
            if outside:
                raise AdmissionError(
                    f"required demand for capability {canonical!r} is outside its demand: "
                    f"{len(outside)} cells"
                )
        required_map[canonical] = frozenset(required_cells)

    # 2. Resolve replay manifests and configured independent expected records.
    manifest_maps: dict[str, Mapping[str, Any]] = {}
    for capability, value in manifest_raw.items():
        if isinstance(value, Mapping):
            manifest_maps[capability] = value
            continue
        path = _join_path(value, request.base_dir, capability=capability, label="replay manifest")
        try:
            parsed = json.loads(path.read_text(encoding="utf-8"))
            if not isinstance(parsed, dict):
                raise TypeError("expected JSON object")
        except (OSError, TypeError, ValueError, UnicodeError) as exc:
            raise AdmissionError(
                f"invalid replay manifest for capability {capability!r}: {exc}"
            ) from None
        manifest_maps[capability] = parsed

    resolved_expected = bundle.expected_records() if bundle is not None else {}
    for capability, expected_path in expected_raw.items():
        record = _resolve_expected_record(
            capability=capability,
            path=expected_path,
            revisions=revision_paths[capability],
            provider_ids=validated_sources.get(capability, ()),
            providers=request.providers,
            base_dir=request.base_dir,
        )
        _expected_identity_for_provider(
            capability, record, validated_sources.get(capability, ()), request.providers
        )
        resolved_expected[capability] = record

    # 3. Provider policy flags and cache rules apply before any provider activation.
    policies: dict[tuple[str, str], CachePolicy] = {}
    effective_flags: dict[tuple[str, str], ProviderPolicyFlags] = {}
    active_corporate: dict[tuple[str, str], bool] = {}
    modes: dict[str, set[bool]] = {}
    for capability, provider_ids in validated_sources.items():
        descriptor = registry.for_capability(capability)
        context = _context_for(request, capability)
        for provider_id in provider_ids:
            registration = request.providers[provider_id]
            if capability in queued or capability == _BINDING_CATALOG_CAPABILITY:
                try:
                    validate_request(
                        capability,
                        instrument_kind=context.instrument_kind,
                        version=getattr(
                            registration.capabilities.get(capability), "schema_version", None
                        ),
                    )
                except ValueError as exc:
                    raise AdmissionError(str(exc)) from None
            try:
                policy = resolve_cache_policy(registration, request.provider_settings)
            except DalHostError as exc:
                raise AdmissionError(f"capability {capability!r}: {exc}") from None
            flags = _effective_flags(descriptor, registration)
            corporate = _corporate_actions_active(context, flags)
            policies[capability, provider_id] = policy
            effective_flags[capability, provider_id] = flags
            active_corporate[capability, provider_id] = corporate
            try:
                check_uncached_features(
                    provider_id,
                    policy,
                    expected_record=resolved_expected.get(capability),
                    pinned_revisions=bundle is not None
                    or capability in (revision_paths | manifest_maps),
                    corporate_actions=corporate,
                    contract_authority=flags.enabled("authority_receipt"),
                )
            except DalHostError as exc:
                raise AdmissionError(f"capability {capability!r}: {exc}") from None
            if not policy.effective and flags.enabled("requires_published_revision"):
                raise AdmissionError(
                    f"capability {capability!r}: source {provider_id!r} requires a published "
                    f"{capability} revision"
                )
            if policy.effective and registration.memory_batch:
                raise AdmissionError(
                    f"capability {capability!r}: provider {provider_id!r} serves demands "
                    "in memory only; persistent cache refused"
                )
            modes.setdefault(capability, set()).add(policy.effective)
            if (
                corporate
                and flags.enabled("corporate_action_verification")
                and (
                    len(provider_ids) != 1
                    or len(revision_paths.get(capability, ())) != 1
                    or capability not in expected_raw
                )
            ):
                raise AdmissionError(
                    f"capability {capability!r}: corporate actions require one pinned "
                    f"{capability} revision and expected record"
                )
    all_modes = set().union(*modes.values()) if modes else set()
    if all_modes == {True, False}:
        cached = sorted(name for name, values in modes.items() if True in values)
        uncached = sorted(name for name, values in modes.items() if False in values)
        raise AdmissionError(
            "cannot mix cached and uncached sources in one admission: "
            f"cached={cached}, uncached={uncached}"
        )
    if False in all_modes and request.cache_dir is not None:
        uncached = sorted(name for name, values in modes.items() if False in values)
        raise AdmissionError(f"uncached sources cannot use cache_dir: {uncached}")

    # 4. Resolve authority after structural/record validation, before market data admission.
    authority = request.authority
    if authority is None:
        try:
            authority = resolve_authority(
                sources=validated_sources,
                providers=request.providers,
                revisions=revision_raw,
                expected_records=expected_raw,
                base_dir=request.base_dir,
                cache_dir=request.cache_dir,
                provider_settings=request.provider_settings,
                declared=declared,
            )
        except RevisionVerificationError as exc:
            raise AdmissionError(f"invalid contract authority: {exc}") from None
        except DalHostError as exc:
            raise AdmissionError(f"invalid contract authority: {exc}") from None
    else:
        configured_expected = resolved_expected.get(authority_capability)
        effective_expected = authority.expected_record
        if configured_expected is not None:
            if effective_expected is not None and effective_expected != configured_expected:
                raise AdmissionError(
                    "invalid contract authority: supplied expected record differs from "
                    "configured expected record"
                )
            effective_expected = configured_expected
        if effective_expected is not None and authority.revision.record != effective_expected:
            raise AdmissionError("invalid contract authority: authority expected record mismatch")
        try:
            validate_authority(
                authority.revision,
                (),
                path="lineage.json",
                expected_record=effective_expected,
            )
        except (RevisionVerificationError, ValueError, OSError) as exc:
            raise AdmissionError(f"invalid contract authority: {exc}") from None
        authority = replace(authority, expected_record=effective_expected)
        if effective_expected is not None:
            resolved_expected.setdefault(authority_capability, effective_expected)

    # 5. Order capabilities so declared source->derived-target projections run first.
    ordered: list[str] = []
    visiting: set[str] = set()
    visited: set[str] = set()

    def visit(capability: str) -> None:
        if capability in visited:
            return
        if capability in visiting:
            raise AdmissionError(f"derived demand cycle at capability {capability!r}")
        visiting.add(capability)
        for source in sorted(queued):
            if source == capability:
                continue
            source_descriptor = registry.for_capability(source)
            if any(
                rule.target_capability_id == capability
                for rule in source_descriptor.policy.derived_demands
            ):
                visit(source)
        visiting.remove(capability)
        visited.add(capability)
        ordered.append(capability)

    for capability in sorted(queued):
        visit(capability)

    # Validate every auto-binding requirement before any capability preflight can dispatch.
    cat_pins = revision_paths.get(_BINDING_CATALOG_CAPABILITY, ())
    cat_manifest = manifest_maps.get(_BINDING_CATALOG_CAPABILITY)
    cat_provider_ids = validated_sources.get(_BINDING_CATALOG_CAPABILITY, ())
    binding_pairs_by_cap: dict[str, frozenset[tuple[str, date]]] = {}
    for capability in ordered:
        explicit_cells = frozenset(normalized_demands.get(capability, ()))
        if bundle is not None or not explicit_cells:
            continue
        context = _context_for(request, capability)
        fixed_decl = m.declared_fixed(request.providers, validated_sources.get(capability, ()))
        if not needs_daily_catalog(capability, explicit_cells) and not _needs_auto_binding(
            capability,
            context,
            explicit_cells,
            pinned=capability in revision_paths or fixed_decl,
            manifest=None if lake.pins else manifest_maps.get(capability),
        ):
            continue
        pairs = _catalog_binding_pairs(capability, context, explicit_cells, normalized_demands)
        products = {product for product, _day in pairs}
        demand_days = {c.day for c in explicit_cells if c.day is not None}
        wanted_for_gap = frozenset(
            CoverageCell(_BINDING_CATALOG_CAPABILITY, day, product) for product, day in pairs
        )
        _require_fixed_catalog(
            request.read_policy, cat_pins, cat_manifest, lake, wanted_for_gap, capability
        )
        if not context.session_days:
            raise AdmissionError(
                f"capability {capability!r}: product contract binding requires "
                "context.session_days for T-dated catalog cells (or an explicit binding)"
            )
        uncovered_days = sorted(demand_days - context.session_days)
        if uncovered_days:
            raise AdmissionError(
                f"capability {capability!r}: context.session_days does not cover demanded "
                f"binding days: {[day.isoformat() for day in uncovered_days]}"
            )
        if not products:
            raise AdmissionError(
                f"capability {capability!r}: cannot infer product for catalog contract binding; "
                "standalone costs require product cells, catalog cells, physical contracts, "
                "scope or a selector"
            )
        if not cat_provider_ids or _BINDING_CATALOG_CAPABILITY not in validated_sources:
            raise AdmissionError(
                f"capability {capability!r}: configure a {_BINDING_CATALOG_CAPABILITY} source "
                "to resolve contract binding"
            )
        if cat_manifest is not None:
            _validate_catalog_binding_manifest(cat_manifest)
            manifest_gap = _catalog_manifest_gap(
                cat_manifest, wanted_for_gap, target_capability=capability
            )
            if manifest_gap is not None:
                raise manifest_gap
        binding_pairs_by_cap[capability] = pairs

    if bundle is not None:
        ordered.sort(key=lambda c: c != _BINDING_CATALOG_CAPABILITY)
    capabilities: dict[str, CapabilityAdmission] = {}
    windows: dict[str, AdmittedWindow] = {}
    derived_demands: dict[str, frozenset[CoverageCell]] = {}
    pending_derived: dict[str, set[CoverageCell]] = {}
    binding_cache: dict[tuple[Any, ...], tuple[ContractBinding, dict[str, Any]]] = {}

    catalog_results: dict[tuple[Any, ...], list[PreflightResult]] = {}
    for capability in ordered:
        explicit = set(normalized_demands.get(capability, ()))
        cells = explicit | pending_derived.pop(capability, set())
        if not cells:
            continue
        descriptor = registry.for_capability(capability)
        context = _context_for(request, capability)
        provider_ids = list(validated_sources[capability])
        legacy_alias = legacy_requested.get(capability)
        if legacy_alias is not None:
            matching = [
                provider_id
                for provider_id in provider_ids
                if matching_legacy_provider(capability, legacy_alias) == provider_id
            ]
            if not matching:
                raise AdmissionError(f"retired capability {legacy_alias!r}; use {capability!r}")
            provider_ids = matching
        requested = frozenset(cells)
        expected_record = resolved_expected.get(capability)
        if descriptor.policy.exact_archive_replay and capability in lake.pins:
            raise AdmissionError(f"{capability}: archive replay requires a revision receipt")
        pinned = capability in revision_paths
        manifest = (
            bundle.receipt_manifest(capability, requested)
            if bundle
            else manifest_maps.get(capability)
        )
        if expected_record is None and (pinned or manifest is not None) and len(provider_ids) == 1:
            registration = request.providers[provider_ids[0]]
            declaration = registration.capabilities.get(capability)
            if declaration is not None and (
                getattr(registration.provider, "requires_expected_record", False) is True
            ):
                raise AdmissionError(
                    f"capability {capability!r}: missing required expected record "
                    f"for provider {provider_ids[0]!r}"
                )
        capability_work = request.work_dir / capability
        candidates: list[AdmittedCandidate] = []
        primary_provider = provider_ids[0]
        primary_flags = effective_flags[capability, primary_provider]
        corporate = active_corporate[capability, primary_provider]
        fixed_decl = m.declared_fixed(request.providers, provider_ids) or (
            request.research_catalog_cutoff is not None and capability in lake.pins
        )
        direct_replay = manifest is not None and "snapshot" in manifest
        runner = (
            partial(
                m.fixed_preflight,
                bundle_ref=request.manifest if capability in lake.direct_candidates else None,
                snapshot_pin=lake.pins.get(capability),
            )
            if bundle is not None or fixed_decl or pinned or direct_replay
            else select_preflight
        )
        eff_cache = (
            (request.cache_dir or capability_work / "cache")
            if bundle is not None
            else request.cache_dir
        )
        try:
            daily_plan = None
            target_binding = context.contract_binding
            binding_info: dict[str, Any] | None = None
            need_daily = needs_daily_catalog(capability, requested) and bundle is None
            if need_daily or _needs_auto_binding(
                capability,
                context,
                requested,
                pinned=pinned or fixed_decl or bundle is not None,
                manifest=None if lake.pins else manifest,
            ):
                if not context.session_days:
                    raise AdmissionError(
                        f"capability {capability!r}: product contract binding requires "
                        "context.session_days for T-dated catalog cells (or an explicit binding)"
                    )
                demand_days = {c.day for c in requested if c.day is not None}
                uncovered_days = sorted(demand_days - context.session_days)
                if uncovered_days:
                    raise AdmissionError(
                        f"capability {capability!r}: context.session_days does not cover "
                        f"demanded binding days: {[day.isoformat() for day in uncovered_days]}"
                    )
                target_pairs = binding_pairs_by_cap.get(capability)
                if target_pairs is None:
                    target_pairs = _catalog_binding_pairs(
                        capability, context, requested, normalized_demands
                    )
                products = {product for product, _day in target_pairs}
                cat_pins = revision_paths.get(_BINDING_CATALOG_CAPABILITY, ())
                cat_manifest = manifest_maps.get(_BINDING_CATALOG_CAPABILITY)
                cache_key = (target_pairs, cat_pins, cat_manifest is not None)
                if cache_key in binding_cache:
                    target_binding, binding_info = binding_cache[cache_key]
                else:
                    cat_provider_ids = validated_sources.get(_BINDING_CATALOG_CAPABILITY, ())
                    cat_primary = cat_provider_ids[0] if cat_provider_ids else ""
                    target_binding, binding_info = _resolve_catalog_binding(
                        request=request,
                        capability=capability,
                        context=context,
                        products=products,
                        revision_paths=revision_paths,
                        manifest_maps=manifest_maps,
                        resolved_expected=resolved_expected,
                        provider_ids=cat_provider_ids,
                        validated_sources=validated_sources,
                        demand_days=demand_days,
                        catalog_pairs=target_pairs,
                        lake=lake,
                        catalog_results=catalog_results.setdefault(cache_key, []),
                        corporate_actions=active_corporate.get(
                            (_BINDING_CATALOG_CAPABILITY, cat_primary), False
                        ),
                        contract_authority=effective_flags.get(
                            (_BINDING_CATALOG_CAPABILITY, cat_primary), ProviderPolicyFlags()
                        ).enabled("authority_receipt"),
                    )
                    binding_cache[cache_key] = (target_binding, binding_info)
                if capability == "future-bar":
                    if (
                        context.contract_binding is not None
                        and context.contract_binding != target_binding
                    ):
                        raise AdmissionError("explicit binding differs from admitted catalog")
                    daily_plan = DailyPlan(catalog_results[cache_key][0], requested, context.cutoff)
                    daily_plan.verify_replay(manifest, binding_info)
                    requested = daily_plan.physical
            if request.allow_partial:
                if pinned:
                    provider_id, result = _pinned_partial_preflight(
                        capability=capability,
                        cells=requested,
                        provider_ids=provider_ids,
                        providers=request.providers,
                        work_dir=capability_work,
                        revision_paths=revision_paths[capability],
                        expected_record=expected_record,
                        provider_settings=request.provider_settings,
                        corporate_actions=corporate,
                        contract_authority=primary_flags.enabled("authority_receipt"),
                        persist_manifest=request.persist_manifest,
                        contract_binding=target_binding,
                        catalog_binding_provenance=binding_info,
                    )
                    candidates.append(
                        AdmittedCandidate(provider_id, result, frozenset(result.gaps))
                    )
                elif manifest is not None:
                    selected, result = runner(
                        requested,
                        provider_ids,
                        request.providers,
                        work_dir=capability_work,
                        cache_dir=None,
                        revisions=(),
                        manifest=manifest,
                        persist_manifest=request.persist_manifest,
                        expected_record=expected_record,
                        provider_settings=request.provider_settings,
                        read_policy=request.read_policy,
                        corporate_actions=corporate,
                        contract_authority=primary_flags.enabled("authority_receipt"),
                        contract_binding=target_binding,
                        catalog_binding_provenance=binding_info,
                    )
                    primary_provider = selected
                    candidates.append(AdmittedCandidate(selected, result, frozenset(result.gaps)))
                else:
                    empty_fallback: AdmittedCandidate | None = None
                    for provider_id in provider_ids:
                        provider_flags = effective_flags[capability, provider_id]
                        selected, result = runner(
                            requested,
                            [provider_id],
                            request.providers,
                            work_dir=capability_work / provider_id,
                            cache_dir=request.cache_dir,
                            persist_manifest=request.persist_manifest,
                            expected_record=expected_record,
                            provider_settings=request.provider_settings,
                            read_policy=request.read_policy,
                            allow_partial=True,
                            corporate_actions=active_corporate[capability, provider_id],
                            contract_authority=provider_flags.enabled("authority_receipt"),
                            contract_binding=target_binding,
                            catalog_binding_provenance=binding_info,
                        )
                        gaps = frozenset(result.gaps)
                        covered = frozenset(
                            cell for item in result.revisions for cell in getattr(item, "scope", ())
                        )
                        if (
                            selected != provider_id
                            or not gaps <= requested
                            or covered != requested - gaps
                        ):
                            raise AdmissionError(
                                f"capability {capability!r}: invalid partial admission result"
                            )
                        candidate = AdmittedCandidate(selected, result, gaps)
                        if candidate.scope:
                            if not any(
                                candidate.scope <= requested - previous.gaps
                                for previous in candidates
                            ):
                                candidates.append(candidate)
                            empty_fallback = None
                        elif empty_fallback is None:
                            # Keep an empty acquisition only as a fallback after all
                            # providers are tried; it never establishes coverage.
                            empty_fallback = candidate
                        if not gaps:
                            break
                    if not candidates:
                        if empty_fallback is not None:
                            candidates.append(empty_fallback)
                        else:
                            candidates.append(
                                AdmittedCandidate(
                                    provider_ids[0],
                                    PreflightResult((), [], {"revisions": []}),
                                    requested,
                                )
                            )
            else:
                selected, result = runner(
                    requested,
                    provider_ids,
                    request.providers,
                    work_dir=capability_work,
                    cache_dir=None if (pinned or manifest is not None) else eff_cache,
                    revisions=revision_paths.get(capability, ()),
                    manifest=manifest,
                    persist_manifest=request.persist_manifest,
                    expected_record=expected_record,
                    provider_settings=request.provider_settings,
                    read_policy="local_first" if bundle is not None else request.read_policy,
                    corporate_actions=corporate,
                    contract_authority=primary_flags.enabled("authority_receipt"),
                    contract_binding=target_binding,
                    catalog_binding_provenance=binding_info,
                )
                primary_provider = selected
                candidates.append(AdmittedCandidate(selected, result, frozenset(result.gaps)))
        except LegacyIntervalError as exc:
            raise AdmissionError(f"capability {capability!r}: {exc}") from None
        except GapError as exc:
            if daily_plan is not None:
                raise daily_plan.logical_gap(exc) from exc
            raise
        except AdmissionError:
            raise
        except RevisionVerificationError as exc:
            raise AdmissionError(f"capability {capability!r}: {exc}") from None
        except DalHostError as exc:
            message = str(exc)
            if "requires a caller expected record" in message:
                raise AdmissionError(
                    f"capability {capability!r}: missing required expected record"
                ) from None
            raise AdmissionError(f"capability {capability!r}: {message}") from None
        except Exception as exc:
            message = str(exc)
            if "requires a caller expected record" in message:
                raise AdmissionError(
                    f"capability {capability!r}: missing required expected record"
                ) from None
            raise AdmissionError(f"capability {capability!r}: {message}") from exc

        primary_provider = candidates[0].provider_id
        primary_registration = request.providers[primary_provider]
        primary_result = candidates[0].result
        _validate_candidate_result(
            capability=capability,
            descriptor=descriptor,
            registry=registry,
            request=request,
            revision_paths=revision_paths,
            resolved_expected=expected_record,
            authority=authority,
            candidates=candidates,
            lake=lake,
            requested=requested,
        )
        source_name = str(
            primary_result.manifest.get("source")
            or (
                primary_registration.capabilities[capability].source
                if capability in primary_registration.capabilities
                else descriptor.declared_source or ""
            )
        )
        schema_version = str(
            primary_result.manifest.get("schema_version")
            or (
                primary_registration.capabilities[capability].schema_version
                if capability in primary_registration.capabilities
                else descriptor.schema_version
            )
        )
        research_terms = _research_terms(request, bundle, capability, member_proofs, context)
        schema = descriptor.schema
        check_clocks = descriptor.policy.check_observation_clocks
        if (
            not research_terms
            and context.cutoff is not None
            and schema is not None
            and (check_clocks or schema.require_field_clocks or schema.index_field_clocks)
        ):
            try:
                visible = set()
                late = set()
                for candidate in candidates:
                    for cell, stamp, row in _cutoff_events(candidate.result, capability):
                        if cell not in requested:
                            continue
                        if (check_clocks or daily_plan is not None) and _observation_after_cutoff(
                            capability, stamp, context.cutoff
                        ):
                            late.add(cell)
                            continue
                        if not isinstance(row, Mapping):
                            raise TypeError("point-in-time row must be a mapping")
                        _schema_clocked_fields(
                            capability,
                            dict(row),
                            context.cutoff,
                            index_context=context.instrument_kind == "index",
                        )
                        if stamp > context.cutoff:
                            late.add(cell)
                            continue
                        visible.add(cell)
                late_only = late - visible
                if late_only and daily_plan is None:
                    raise ValueError(f"no row available by cutoff for {len(late_only)} cells")
            except (ValueError, TypeError) as exc:
                raise AdmissionError(
                    f"{capability}: point-in-time validation failed: {exc}"
                ) from exc
        if daily_plan is not None:
            candidates = daily_plan.project(request, candidates)
            requested = daily_plan.requested
        mode = "memory" if _is_memory(primary_result) else "revision"
        window = AdmittedWindow(
            capability_id=capability,
            demand=requested,
            candidates=tuple(candidates),
            mode=mode,
            expected_record=expected_record,
            source=source_name,
            schema_version=schema_version,
            context=(
                replace(context, contract_binding=member_binding)
                if member_binding is not None and capability == "execution-terms"
                else m.manifest_terms_context(
                    context,
                    _context_for(original_request, capability),
                    windows.get(_BINDING_CATALOG_CAPABILITY),
                    requested,
                    _BINDING_CATALOG_CAPABILITY,
                )
                if bundle is not None and capability == "execution-terms"
                else context
            ),
            catalog_binding=binding_info,
            lake_snapshot=lake.provenance_for(capability).get("lake_snapshot"),
            isolate_binding=bundle is not None or direct_replay,
        )
        if research_terms:
            from joseph_dal._member_terms import _ResearchTermsWindow

            window = _ResearchTermsWindow(**vars(window), members=request.physical_member_demands)
        verify_member_terms(
            window,
            request.physical_member_demands if capability == "execution-terms" else (),
        )
        if context.scope is not None:
            if any(cell.capability_id != capability for cell in context.scope):
                raise AdmissionError(
                    f"capability {capability!r}: declared selector scope names another capability"
                )
            missing_scope = context.scope - window.scope
            if missing_scope:
                raise AdmissionError(
                    f"capability {capability!r}: declared selector scope is not admitted: "
                    f"{len(missing_scope)} missing cells"
                )
        provenance = window.provenance_for()
        capabilities[capability] = CapabilityAdmission(
            capability,
            window.provider_id,
            window,
            MappingProxyType(provenance),
            context,
        )
        windows[capability] = window

        if descriptor.policy.derived_demands:
            projected = _project_catalog_demands(capability, window, descriptor, context, registry)
            for target, target_cells in projected.items():
                if not target_cells:
                    continue
                derived_demands[target] = frozenset(
                    set(derived_demands.get(target, frozenset())) | set(target_cells)
                )
                if target in queued:
                    pending_derived.setdefault(target, set()).update(target_cells)
                elif target in validated_sources and (
                    context.project_catalog_to_observation or context.project_catalog_to_future_bar
                ):
                    # An opt-in projection with a configured target source admits it separately.
                    ordered.append(target)
                    queued.add(target)
                    pending_derived.setdefault(target, set()).update(target_cells)

    for canonical, requested_required in required_map.items():
        admitted_window = windows.get(canonical)
        if admitted_window is None:
            raise AdmissionError(
                f"insufficient coverage for capability {canonical!r}: "
                f"{len(requested_required)} missing cells"
            ) from GapError(requested_required)
        missing_required = requested_required - admitted_window.scope
        if missing_required:
            raise AdmissionError(
                f"insufficient coverage for capability {canonical!r}: "
                f"{len(missing_required)} missing cells"
            ) from GapError(missing_required)
    validate_paired_archives(windows, registry)
    m.finish_lake_scope(request, bundle, lake, derived_demands, validated_sources)
    return AdmissionResult(
        capabilities=capabilities,
        windows=windows,
        derived_demands=derived_demands,
        authority=authority,
        physical_member_proofs=member_proofs,
    )
