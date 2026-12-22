"""Cutoff-aware index membership over verified DAL revisions."""

from __future__ import annotations

import hashlib
import json
import math
from collections import defaultdict
from collections.abc import Iterable, Mapping
from dataclasses import dataclass, replace
from datetime import UTC, date, datetime
from pathlib import Path
from typing import Any, Literal, Self, cast

from joseph_api import RevisionRecord
from pydantic import AwareDatetime, BaseModel, ConfigDict, Field, ValidationError, model_validator

from joseph_dal.batch import (
    BatchProviderRegistration,
    _BatchSource,
    _check_cache_namespace,
    resolve_cache_root,
)
from joseph_dal.coverage import CoverageCell
from joseph_dal.exceptions import RevisionVerificationError, UnsupportedDemand
from joseph_dal.preflight import PreflightResult, SourceSpec, _cells, _preflight
from joseph_dal.streaming import ScopedRevision, _decode_scoped
from joseph_dal.verify import AdmittedRevision

INDEX_CONSTITUENTS = "index-constituents"


class _FrozenModel(BaseModel):
    model_config = ConfigDict(extra="forbid", frozen=True, strict=True)


class IndexMapping(_FrozenModel):
    index_id: str = Field(min_length=1)
    issuer: str = Field(min_length=1)
    venue: str = Field(min_length=1)
    source: str = Field(min_length=1)
    code: str = Field(min_length=1)
    valid_from: date
    valid_through: date | None = None

    @model_validator(mode="after")
    def _ordered_dates(self) -> Self:
        if self.valid_through is not None and self.valid_through < self.valid_from:
            raise ValueError("invalid index mapping interval")
        return self


class IndexDirectory(_FrozenModel):
    """Versioned code assignments with inclusive validity dates."""

    version: str = Field(min_length=1)
    mappings: tuple[IndexMapping, ...]

    @property
    def identity(self) -> str:
        mappings = sorted({_json(item.model_dump(mode="json")) for item in self.mappings})
        return _digest(_json([self.version, mappings]))

    def resolve(self, index: str, session: date, source: str) -> IndexMapping:
        canonical = {item.index_id for item in self.mappings}
        candidates = {
            item
            for item in self.mappings
            if item.source == source
            and (item.index_id == index or item.code == index)
            and item.valid_from <= session
            and (item.valid_through is None or session <= item.valid_through)
        }
        if not candidates:
            raise IndexLookupError("index_not_mapped" if index in canonical else "unknown_index")
        coordinates = {(item.index_id, item.code, item.issuer, item.venue) for item in candidates}
        if len(coordinates) != 1:
            raise IndexLookupError("ambiguous_index")
        return max(candidates, key=lambda item: (item.valid_from, item.valid_through or date.max))


class IndexLookupError(ValueError):
    """An index could not be resolved in the selected source on the requested date."""


class IndexConstituentCoordinate(_FrozenModel):
    index: str = Field(min_length=1)
    session: date
    cutoff: AwareDatetime


class _MembershipEvidence(_FrozenModel):
    snapshot_date: date
    acquired_at: AwareDatetime
    known_at: AwareDatetime | None
    evidence_ref: str = Field(min_length=1)


class IndexConstituentSnapshot(_MembershipEvidence):
    effective_from: date
    effective_through: date
    members: tuple[str, ...]
    complete: bool

    @model_validator(mode="after")
    def _valid_membership(self) -> Self:
        if self.effective_through < self.effective_from:
            raise ValueError("invalid snapshot effective interval")
        if len(set(self.members)) != len(self.members) or any(not item for item in self.members):
            raise ValueError("invalid snapshot members")
        if self.complete and not self.members:
            raise ValueError("a complete snapshot requires members")
        return self


class IndexConstituentChange(_FrozenModel):
    effective_from: date
    effective_until: date | None = None
    announced_at: AwareDatetime | None = None
    known_at: AwareDatetime | None
    add: tuple[str, ...] = ()
    remove: tuple[str, ...] = ()
    evidence_ref: str = Field(min_length=1)

    @model_validator(mode="after")
    def _valid_change(self) -> Self:
        if self.effective_until is not None and self.effective_until <= self.effective_from:
            raise ValueError("invalid temporary change interval")
        members = self.add + self.remove
        if not members or not all(members) or len(set(members)) != len(members):
            raise ValueError("invalid change members")
        return self


class IndexConstituentChangeSeries(_FrozenModel):
    baseline: IndexConstituentSnapshot
    complete_through: date
    changes: tuple[IndexConstituentChange, ...]
    inventory_known_at: AwareDatetime | None
    inventory_evidence_ref: str = Field(min_length=1)

    @model_validator(mode="after")
    def _valid_inventory(self) -> Self:
        if not self.baseline.complete or self.complete_through < self.baseline.effective_through:
            raise ValueError("a change series requires a complete baseline")
        if any(
            not self.baseline.effective_through < change.effective_from <= self.complete_through
            for change in self.changes
        ):
            raise ValueError("change outside the evidenced inventory")
        return self


class IndexConstituentWeights(_MembershipEvidence):
    session: date
    semantics: str = Field(min_length=1)
    values: tuple[tuple[str, float], ...]

    @model_validator(mode="after")
    def _valid_weights(self) -> Self:
        members = {member for member, _ in self.values}
        if len(members) != len(self.values) or any(
            not member or not math.isfinite(value) or value < 0 for member, value in self.values
        ):
            raise ValueError("invalid index weights")
        return self


class IndexConstituentObservation(_FrozenModel):
    """The value emitted by a provider decoder for an observed raw coordinate."""

    provider_code: str = Field(min_length=1)
    membership: IndexConstituentSnapshot | IndexConstituentChangeSeries
    weights: IndexConstituentWeights | None = None


IndexConstituentsGap = Literal[
    "unknown_index",
    "ambiguous_index",
    "index_not_mapped",
    "unsupported",
    "missing",
    "incomplete_membership",
    "unknown_availability",
    "late_availability",
    "weights_unavailable",
]


@dataclass(frozen=True)
class IndexConstituentsCell:
    request: IndexConstituentCoordinate
    index_id: str | None
    members: tuple[str, ...] = ()
    weights: IndexConstituentWeights | None = None
    observation: IndexConstituentObservation | None = None
    revision: RevisionRecord | None = None
    gap: IndexConstituentsGap | None = None


@dataclass(frozen=True)
class IndexConstituentsPin:
    """Save both fields and supply this pin to a fresh offline read."""

    manifest: str
    digest: str


@dataclass(frozen=True)
class IndexConstituentsResult:
    cells: tuple[IndexConstituentsCell, ...]
    pin: IndexConstituentsPin


class IndexConstituentsGapError(ValueError):
    def __init__(self, gaps: tuple[IndexConstituentsCell, ...]):
        self.gaps = gaps
        super().__init__(f"index constituents have {len(gaps)} required coverage gaps")


def _json(value: Any) -> str:
    return json.dumps(value, sort_keys=True, separators=(",", ":"), allow_nan=False)


def _digest(text: str) -> str:
    return hashlib.sha256(text.encode()).hexdigest()


def _clock_gap(cutoff: datetime, *clocks: datetime | None) -> IndexConstituentsGap | None:
    if any(clock is None for clock in clocks):
        return "unknown_availability"
    if any(clock is not None and clock > cutoff for clock in clocks):
        return "late_availability"
    return None


def _changed(members: set[str], changes: Iterable[IndexConstituentChange], session: date) -> None:
    events: dict[tuple[date, int], list[tuple[tuple[str, ...], tuple[str, ...]]]] = defaultdict(
        list
    )
    for change in changes:
        events[change.effective_from, 1].append((change.add, change.remove))
        until = change.effective_until
        if until is not None and until <= session:
            events[until, 0].append((change.remove, change.add))
    for event in sorted(events):
        affected: set[str] = set()
        for additions, removals in events[event]:
            edits = set(additions + removals)
            if (
                affected & edits
                or not members.issuperset(removals)
                or members.intersection(additions)
            ):
                raise ValueError("conflicting constituent changes")
            affected.update(edits)
            members.difference_update(removals)
            members.update(additions)


def _membership(
    evidence: IndexConstituentSnapshot | IndexConstituentChangeSeries,
    request: IndexConstituentCoordinate,
) -> tuple[tuple[str, ...], IndexConstituentsGap | None]:
    snapshot = evidence.baseline if isinstance(evidence, IndexConstituentChangeSeries) else evidence
    session, cutoff = request.session, request.cutoff
    if snapshot.effective_from <= session <= snapshot.effective_through:
        if not snapshot.complete:
            return (), "incomplete_membership"
        gap = _clock_gap(cutoff, snapshot.known_at)
        return (() if gap else tuple(sorted(snapshot.members))), gap
    if not (
        isinstance(evidence, IndexConstituentChangeSeries)
        and snapshot.effective_through < session <= evidence.complete_through
    ):
        return (), "incomplete_membership"

    effective = [change for change in evidence.changes if change.effective_from <= session]
    gap = _clock_gap(
        cutoff,
        snapshot.known_at,
        evidence.inventory_known_at,
        *(change.known_at for change in effective),
    )
    if gap:
        return (), gap
    members = set(snapshot.members)
    _changed(members, effective, session)
    return (tuple(sorted(members)), None) if members else ((), "incomplete_membership")


def _weights(
    observation: IndexConstituentObservation,
    members: tuple[str, ...],
    request: IndexConstituentCoordinate,
) -> IndexConstituentWeights | None:
    evidence = observation.weights
    if (
        evidence is None
        or evidence.session != request.session
        or _clock_gap(request.cutoff, evidence.known_at)
        or {member for member, _ in evidence.values} != set(members)
    ):
        return None
    return evidence.model_copy(update={"values": tuple(sorted(evidence.values))})


_Observation = tuple[IndexConstituentObservation, RevisionRecord]


def _qualified_cell(
    request: IndexConstituentCoordinate,
    mapping: IndexMapping,
    raw: Iterable[_Observation],
    require_weights: bool,
) -> IndexConstituentsCell:
    candidates: list[IndexConstituentsCell] = []
    gap: IndexConstituentsGap = "missing"
    index_id = mapping.index_id
    for observation, revision in raw:
        if observation.provider_code != mapping.code:
            gap = "index_not_mapped"
            continue
        try:
            members, missing = _membership(observation.membership, request)
        except ValueError as exc:
            raise RevisionVerificationError(f"revision {revision.revision_id!r}: {exc}") from exc
        if missing:
            gap = missing
            continue
        weights = _weights(observation, members, request)
        if candidates and candidates[0].members != members:
            _conflict(candidates[0], revision)
        candidates.append(
            IndexConstituentsCell(request, index_id, members, weights, observation, revision)
        )

    if not candidates:
        return IndexConstituentsCell(request, index_id, gap=gap)

    weighted = [candidate for candidate in candidates if candidate.weights is not None]
    if weighted:
        first = weighted[0]
        assert first.weights is not None
        for candidate in weighted[1:]:
            assert candidate.weights is not None and candidate.revision is not None
            if (first.weights.semantics, first.weights.values) != (
                candidate.weights.semantics,
                candidate.weights.values,
            ):
                _conflict(first, candidate.revision)
        return first
    if require_weights:
        return IndexConstituentsCell(request, index_id, gap="weights_unavailable")
    return candidates[0]


def _conflict(previous: IndexConstituentsCell, current: RevisionRecord) -> None:
    assert previous.revision is not None
    raise RevisionVerificationError(
        f"conflicting constituent revisions: {previous.revision.revision_id!r}, "
        f"{current.revision_id!r}"
    )


def _observations(
    results: Iterable[PreflightResult], provider: _BatchSource
) -> dict[CoverageCell, list[_Observation]]:
    raw: dict[CoverageCell, list[_Observation]] = defaultdict(list)
    for result in results:
        for item in result.revisions:
            scoped = cast(ScopedRevision[AdmittedRevision], item)
            revision = scoped.revision
            decoded = set()
            for cell, _, observation in _decode_scoped(
                provider, revision, INDEX_CONSTITUENTS, scoped.scope
            ):
                if cell not in scoped.scope:
                    continue
                if isinstance(observation, dict):
                    try:
                        observation = IndexConstituentObservation.model_validate(
                            {
                                name: value
                                for name, value in observation.items()
                                if name
                                not in (
                                    "day",
                                    "symbol",
                                    "timestamp",
                                    "known_at",
                                    "missing",
                                    "field_known_at",
                                    "field_evidence",
                                )
                            }
                        )
                    except ValidationError as exc:
                        raise RevisionVerificationError(
                            f"revision {revision.record.revision_id!r}: invalid constituent observation"
                        ) from exc
                if not isinstance(observation, IndexConstituentObservation):
                    raise RevisionVerificationError(
                        f"revision {revision.record.revision_id!r}: invalid constituent observation"
                    )
                raw[cell].append((observation, revision.record))
                decoded.add(cell)
            if decoded != scoped.scope:
                raise RevisionVerificationError(
                    f"revision {revision.record.revision_id!r}: constituent scope lacks observations"
                )
    return raw


def _read_cells(
    mapped: Iterable[tuple[IndexConstituentCoordinate, IndexMapping | IndexConstituentsGap]],
    raw: Mapping[CoverageCell, list[_Observation]],
    require_weights: bool,
) -> tuple[IndexConstituentsCell, ...]:
    return tuple(
        _qualified_cell(
            request,
            mapping,
            raw.get(_raw_cell(request, mapping), ()),
            require_weights,
        )
        if isinstance(mapping, IndexMapping)
        else IndexConstituentsCell(request, None, gap=mapping)
        for request, mapping in mapped
    )


def _raw_cell(request: IndexConstituentCoordinate, mapping: IndexMapping) -> CoverageCell:
    return CoverageCell(INDEX_CONSTITUENTS, request.session, mapping.index_id)


def _mapped_cells(
    coordinates: Iterable[IndexConstituentCoordinate], directory: IndexDirectory, source: str
) -> tuple[tuple[IndexConstituentCoordinate, IndexMapping | IndexConstituentsGap], ...]:
    mapped: list[tuple[IndexConstituentCoordinate, IndexMapping | IndexConstituentsGap]] = []
    for request in coordinates:
        try:
            mapping: IndexMapping | IndexConstituentsGap = directory.resolve(
                request.index, request.session, source
            )
        except IndexLookupError as exc:
            mapping = cast(IndexConstituentsGap, str(exc))
        mapped.append((request, mapping))
    return tuple(mapped)


def _pinned_scope(result: PreflightResult) -> dict[str, Any]:
    """Use the existing replay scope of all observed cells from this admission."""
    rows = result.manifest["revisions"]
    covered = {cell for item in result.revisions for cell in item.scope}
    return {
        **result.manifest,
        "status": "success",
        "demand": _cells(covered),
        "revisions": rows,
        "gaps": [],
    }


def _read_pin(pin: IndexConstituentsPin, identity: dict[str, Any]) -> dict[str, Any]:
    if _digest(pin.manifest) != pin.digest:
        raise RevisionVerificationError("constituent history pin digest mismatch")
    try:
        manifest = json.loads(pin.manifest)
    except ValueError as exc:
        raise RevisionVerificationError("invalid constituent history pin") from exc
    if (
        not isinstance(manifest, dict)
        or set(manifest) != {"identity", "admissions", "qualified_digest", "unsupported"}
        or not isinstance(manifest["admissions"], list)
    ):
        raise RevisionVerificationError("invalid constituent history pin")
    if manifest["identity"] != identity:
        raise RevisionVerificationError("constituent history pin identity mismatch")
    return manifest


def _pinned_cells(serialized: Any) -> frozenset[CoverageCell]:
    try:
        cells = frozenset(
            CoverageCell(cell["capability_id"], date.fromisoformat(cell["day"]), cell["symbol"])
            for cell in serialized
        )
        if _cells(cells) != serialized:
            raise ValueError("noncanonical scoped cells")
    except (KeyError, TypeError, ValueError) as exc:
        raise RevisionVerificationError("invalid constituent history pin scope") from exc
    return cells


def _replay(
    admissions: list[dict[str, Any]],
    provider: _BatchSource,
    expected_record: RevisionRecord | None,
) -> list[PreflightResult]:
    results = []
    for scope in admissions:
        demand = _pinned_cells(scope["demand"])
        try:
            results.append(
                _preflight(
                    demand,
                    SourceSpec(provider, manifest=scope),
                    persist_manifest=False,
                    expected_record=expected_record,
                )
            )
        except RevisionVerificationError as exc:
            revisions = [row["record"]["revision_id"] for row in scope["revisions"]]
            raise RevisionVerificationError(
                f"constituent history replay failed for revisions {revisions!r}: {exc}"
            ) from exc
    return results


def read_index_constituents(
    coordinates: Iterable[IndexConstituentCoordinate],
    directory: IndexDirectory,
    registration: BatchProviderRegistration,
    *,
    work_dir: Path,
    revisions: tuple[Path, ...] = (),
    cache_dir: Path | None = None,
    authorized: Iterable[CoverageCell] = (),
    require_weights: bool = False,
    require_complete: bool = False,
    pin: IndexConstituentsPin | None = None,
    expected_record: RevisionRecord | None = None,
) -> IndexConstituentsResult:
    """Read one selected source, acquiring only explicitly authorized raw gaps."""
    requests = tuple(dict.fromkeys(coordinates))
    if not requests:
        raise ValueError("constituent history requires at least one coordinate")
    allowed = frozenset(authorized)
    if pin is not None and (allowed or revisions or cache_dir is not None):
        raise ValueError("pinned constituent replay requires only its recorded revisions")
    if revisions and cache_dir is not None:
        raise ValueError("choose explicit constituent revisions or a cache directory")
    if allowed and expected_record is not None:
        raise ValueError("an expected constituent record precludes acquisition")

    declaration = registration.capabilities.get(INDEX_CONSTITUENTS)
    identity = {
        "version": 1,
        "directory": directory.identity,
        "provider": registration.provider_id,
        "source": declaration.source if declaration is not None else None,
        "schema_version": declaration.schema_version if declaration is not None else None,
        "coordinates": [
            [request.index, request.session.isoformat(), request.cutoff.astimezone(UTC).isoformat()]
            for request in requests
        ],
        "require_weights": require_weights,
        "expected_record": _digest(expected_record.to_json())
        if expected_record is not None
        else None,
    }
    saved = _read_pin(pin, identity) if pin is not None else None
    unsupported = _pinned_cells(saved["unsupported"]) if saved is not None else frozenset()
    if declaration is None:
        if unsupported:
            raise RevisionVerificationError("constituent history pin scope exceeds the demand")
        cells = tuple(
            IndexConstituentsCell(request, None, gap="unsupported") for request in requests
        )
        return _finish(cells, identity, (), require_complete, pin, saved, unsupported)

    mapped = _mapped_cells(requests, directory, declaration.source)
    index_codes: dict[CoverageCell, str] = {}
    for request, mapping in mapped:
        if isinstance(mapping, IndexMapping):
            raw_cell = _raw_cell(request, mapping)
            if index_codes.setdefault(raw_cell, mapping.code) != mapping.code:
                raise IndexLookupError(
                    f"conflicting provider codes for {mapping.index_id!r} on {request.session}"
                )
    demand = frozenset(index_codes)
    if unsupported - demand:
        raise RevisionVerificationError("constituent history pin scope exceeds the demand")
    cache = None
    if cache_dir is not None:
        namespace = _digest(registration.provider_id)
        cache = resolve_cache_root(cache_dir) / f"provider-{namespace}"
        _check_cache_namespace(cache)
    provider = _BatchSource(
        registration,
        declaration,
        "strict_local" if pin is not None or not (cache or allowed) else "local_first",
        work_dir.absolute(),
        cache or work_dir.absolute(),
        exclusive_scopes=False,
        index_codes=index_codes,
    )
    provider._check_offline_methods(cached=cache is not None)
    if provider.requires_expected_record and expected_record is None:
        raise ValueError("provider requires a caller expected record")

    results: list[PreflightResult] = []
    if saved is not None:
        results = _replay(saved["admissions"], provider, expected_record)
    elif demand:
        result = _preflight(
            demand,
            SourceSpec(provider, revisions=tuple(path.absolute() for path in revisions)),
            cache_dir=cache,
            allow_partial=True,
            retain_cache_overlaps=True,
            persist_manifest=False,
            expected_record=expected_record,
        )
        results.append(result)

    if provider.single_revision and sum(len(result.revisions) for result in results) > 1:
        raise ValueError("single revision policy requires at most one revision")
    raw = _observations(results, provider)
    cells = _read_cells(mapped, raw, require_weights)
    if allowed and not provider.published_only:
        gaps = {
            _raw_cell(request, mapping)
            for (request, mapping), cell in zip(mapped, cells, strict=True)
            if cell.gap is not None and isinstance(mapping, IndexMapping)
        }
        to_acquire = gaps & allowed
        if to_acquire:
            if provider.single_revision and any(result.revisions for result in results):
                raise ValueError("single revision policy requires at most one revision")
            try:
                acquired = _preflight(
                    to_acquire,
                    SourceSpec(provider),
                    allow_partial=True,
                    dispatch_partial=True,
                    persist_manifest=False,
                )
            except UnsupportedDemand:
                unsupported = frozenset(to_acquire)
            else:
                results.append(acquired)
                if (
                    provider.single_revision
                    and sum(len(result.revisions) for result in results) > 1
                ):
                    raise ValueError("single revision policy requires at most one revision")
                for coordinate, observations in _observations((acquired,), provider).items():
                    raw.setdefault(coordinate, []).extend(observations)
                cells = _read_cells(mapped, raw, require_weights)
                if cache is not None:
                    for row in acquired.manifest["revisions"]:
                        provider._register_cache_revision(
                            Path(row["root"]), RevisionRecord.model_validate(row["record"])
                        )

    if unsupported:
        cells = tuple(
            replace(cell, gap="unsupported")
            if cell.gap is not None
            and isinstance(mapping, IndexMapping)
            and _raw_cell(request, mapping) in unsupported
            else cell
            for (request, mapping), cell in zip(mapped, cells, strict=True)
        )
    return _finish(cells, identity, results, require_complete, pin, saved, unsupported)


def _finish(
    cells: tuple[IndexConstituentsCell, ...],
    identity: dict[str, Any],
    results: Iterable[PreflightResult],
    require_complete: bool,
    pin: IndexConstituentsPin | None,
    saved: dict[str, Any] | None,
    unsupported: frozenset[CoverageCell],
) -> IndexConstituentsResult:
    qualified_digest = _digest(
        _json(
            [
                [
                    cell.index_id,
                    cell.gap,
                    cell.members,
                    cell.weights.model_dump(mode="json") if cell.weights is not None else None,
                    cell.observation.model_dump(mode="json")
                    if cell.observation is not None
                    else None,
                    cell.revision.content_digest if cell.revision is not None else None,
                    cell.revision.revision_id if cell.revision is not None else None,
                ]
                for cell in cells
            ]
        )
    )
    if saved is not None and saved["qualified_digest"] != qualified_digest:
        raise RevisionVerificationError("constituent history replay differs from the pinned read")
    if require_complete:
        uncovered = tuple(cell for cell in cells if cell.gap is not None)
        if uncovered:
            raise IndexConstituentsGapError(uncovered)
    if pin is None:
        manifest = _json(
            {
                "identity": identity,
                "admissions": [_pinned_scope(result) for result in results if result.revisions],
                "qualified_digest": qualified_digest,
                "unsupported": _cells(unsupported),
            }
        )
        pin = IndexConstituentsPin(manifest, _digest(manifest))
    return IndexConstituentsResult(cells, pin)
