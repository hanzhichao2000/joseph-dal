from __future__ import annotations

import hashlib
import json
from datetime import UTC, date, datetime
from types import ModuleType

import pytest
from joseph_api import RevisionFile, RevisionRecord

from joseph_dal import (
    CapabilityDeclaration,
    CoverageCell,
    RevisionVerificationError,
    UnsupportedDemand,
    discover_batch_providers,
    publish_revision,
)
from joseph_dal.coverage import Coverage
from joseph_dal.index_constituents import (
    INDEX_CONSTITUENTS,
    IndexConstituentChange,
    IndexConstituentChangeSeries,
    IndexConstituentCoordinate,
    IndexConstituentObservation,
    IndexConstituentsGapError,
    IndexConstituentSnapshot,
    IndexConstituentsPin,
    IndexConstituentWeights,
    IndexDirectory,
    IndexLookupError,
    IndexMapping,
    read_index_constituents,
)

DAY = date(2024, 1, 8)
NEXT_DAY = date(2024, 1, 9)
LATER = date(2024, 1, 10)
EARLY = datetime(2024, 1, 8, 1, tzinfo=UTC)
LATE = datetime(2024, 1, 8, 2, tzinfo=UTC)
ACQUIRED = datetime(2024, 2, 8, 1, tzinfo=UTC)
FIRST = IndexConstituentCoordinate(index="X:50", session=DAY, cutoff=EARLY)
SECOND = IndexConstituentCoordinate(index="X:300", session=DAY, cutoff=EARLY)
SOURCE = "fixture"
SCHEMA = "1"
DIRECTORY = IndexDirectory(
    version="1",
    mappings=tuple(
        IndexMapping(
            index_id=f"X:{code}",
            issuer="X",
            venue="X",
            source=SOURCE,
            code=f"code{code}",
            valid_from=DAY,
        )
        for code in (50, 300)
    ),
)


def _cell(coordinate):
    return CoverageCell(INDEX_CONSTITUENTS, coordinate.session, coordinate.index)


def _snapshot(day=DAY, *, complete=True, known_at=EARLY, members=("SEC-A", "SEC-B")):
    return IndexConstituentSnapshot(
        snapshot_date=day,
        effective_from=day,
        effective_through=day,
        acquired_at=ACQUIRED,
        known_at=known_at,
        members=members,
        complete=complete,
        evidence_ref="snapshot",
    )


def _observation(membership=None, *, provider_code="code50", weights=None):
    return IndexConstituentObservation(
        provider_code=provider_code,
        membership=membership or _snapshot(),
        weights=weights,
    )


def _publish(root, rows, *, source=SOURCE, schema=SCHEMA):
    class Publisher:
        def export(self, capability, window, staging):
            data = json.dumps(
                [
                    [cell.day.isoformat(), cell.symbol, obs.model_dump(mode="json")]
                    for cell, obs in rows
                ],
                sort_keys=True,
            ).encode()
            (staging / "membership.json").write_bytes(data)
            files = (
                RevisionFile(
                    path="membership.json", size=len(data), digest=hashlib.sha256(data).hexdigest()
                ),
            )
            return RevisionRecord(
                capability_id=capability,
                source=source,
                schema_version=schema,
                revision_id=root.name,
                files=files,
                content_digest=RevisionRecord.compute_content_digest(
                    capability, schema, source, files
                ),
            )

    publish_revision(Publisher(), INDEX_CONSTITUENTS, None, root, receipt_name="receipt.json")
    return root


def _discover(calls, available_days=frozenset({DAY}), *, decline=False):
    class Fixture:
        provider_id = SOURCE
        transports = ("live",)
        capabilities = (
            CapabilityDeclaration(
                capability_id=INDEX_CONSTITUENTS,
                source=SOURCE,
                schema_version=SCHEMA,
                history_mode="by_date",
            ),
        )

        def __init__(self):
            calls.append("activated")

        @staticmethod
        def compatible(revision):
            return True

        @staticmethod
        def closed_week_before():
            return date(2024, 2, 1)

        @staticmethod
        def iter_events(revision, capability):
            for raw_day, symbol, data in json.loads(revision.read_bytes("membership.json")):
                day = date.fromisoformat(raw_day)
                yield (
                    CoverageCell(capability, day, symbol),
                    EARLY,
                    IndexConstituentObservation.model_validate_json(json.dumps(data)),
                )

        @classmethod
        def coverage(cls, revision):
            return Coverage(
                SOURCE,
                SCHEMA,
                frozenset(cell for cell, _, _ in cls.iter_events(revision, INDEX_CONSTITUENTS)),
                supported=True,
            )

        def acquire_index_constituents(self, demand, *, target_dir):
            calls.append(dict(demand))
            if decline:
                raise UnsupportedDemand("fixture declines the attempted scope")
            return [
                _publish(
                    target_dir / "acquired",
                    [
                        (cell, _observation(_snapshot(cell.day), provider_code=code))
                        for cell, code in demand.items()
                        if cell.day in available_days
                    ],
                )
            ]

    module = ModuleType("history_fixture")
    module.DAL_PROVIDERS = {SOURCE: Fixture}
    return discover_batch_providers([module])[SOURCE]


def test_multi_index_alias_resolution_and_required_coverage(tmp_path):
    calls = []
    original = _publish(tmp_path / "original", [(_cell(FIRST), _observation())])
    registration = _discover(calls)
    ambiguous = FIRST.model_copy(update={"index": "shared"})
    known_alias = FIRST.model_copy(update={"index": "code50"})
    unknown = FIRST.model_copy(update={"index": "unknown"})
    extra = tuple(
        item.model_copy(update={"code": "shared", "valid_from": NEXT_DAY})
        for item in DIRECTORY.mappings
    )
    directory = IndexDirectory(version="2", mappings=DIRECTORY.mappings + extra)
    conflict = ambiguous.model_copy(update={"session": NEXT_DAY})
    requests = (known_alias, SECOND, unknown, ambiguous, conflict)
    result = read_index_constituents(
        requests, directory, registration, work_dir=tmp_path, revisions=(original,)
    )
    assert [item.gap for item in result.cells] == [
        None,
        "missing",
        "unknown_index",
        "unknown_index",
        "ambiguous_index",
    ]
    assert result.cells[0].index_id == FIRST.index
    assert result.cells[0].members == ("SEC-A", "SEC-B")
    assert result.cells[0].weights is None
    assert result.cells[0].revision.revision_id == "original"
    with pytest.raises(IndexConstituentsGapError) as exc:
        read_index_constituents(
            requests,
            directory,
            registration,
            work_dir=tmp_path,
            pin=result.pin,
            require_complete=True,
        )
    assert exc.value.gaps == result.cells[1:]
    assert calls == []


def test_directory_resolves_canonical_and_alias_within_source_and_date():
    canonical = DIRECTORY.mappings[0]
    alias = DIRECTORY.mappings[1].model_copy(update={"code": canonical.index_id})
    for inactive in (
        canonical.model_copy(update={"source": "other"}),
        canonical.model_copy(update={"valid_from": NEXT_DAY}),
    ):
        directory = IndexDirectory(version="1", mappings=(inactive, alias))
        assert directory.resolve(canonical.index_id, DAY, SOURCE) == alias
    directory = IndexDirectory(version="1", mappings=(canonical, alias))
    with pytest.raises(IndexLookupError, match="ambiguous_index"):
        directory.resolve(canonical.index_id, DAY, SOURCE)
    same = canonical.model_copy(update={"code": canonical.index_id})
    assert (
        IndexDirectory(version="1", mappings=(same,)).resolve(canonical.index_id, DAY, SOURCE)
        == same
    )
    with pytest.raises(IndexLookupError, match="index_not_mapped"):
        directory.resolve(canonical.index_id, DAY, "other")


def test_observation_clock_incomplete_raw_and_sparse_snapshot(tmp_path):
    earlier = FIRST
    later = FIRST.model_copy(update={"cutoff": LATE})
    unknown = FIRST.model_copy(update={"session": NEXT_DAY})
    incomplete = SECOND
    outside = FIRST.model_copy(update={"session": LATER})
    original = _publish(
        tmp_path / "original",
        [
            (_cell(earlier), _observation(_snapshot(known_at=LATE))),
            (_cell(unknown), _observation(_snapshot(NEXT_DAY, known_at=None))),
            (_cell(incomplete), _observation(_snapshot(complete=False), provider_code="code300")),
            (_cell(outside), _observation(_snapshot())),
        ],
    )
    rows = read_index_constituents(
        (earlier, later, unknown, incomplete, outside),
        DIRECTORY,
        _discover([]),
        work_dir=tmp_path,
        revisions=(original,),
    ).cells
    assert [row.gap for row in rows] == [
        "late_availability",
        None,
        "unknown_availability",
        "incomplete_membership",
        "incomplete_membership",
    ]
    assert rows[1].observation.membership.acquired_at == ACQUIRED


def test_adjustment_boundaries_and_independent_weights(tmp_path):
    regular = IndexConstituentChange(
        effective_from=NEXT_DAY,
        announced_at=EARLY,
        known_at=EARLY,
        add=("SEC-C",),
        remove=("SEC-B",),
        evidence_ref="regular change",
    )
    temporary = IndexConstituentChange(
        effective_from=NEXT_DAY,
        effective_until=LATER,
        announced_at=EARLY,
        known_at=EARLY,
        add=("SEC-D",),
        remove=("SEC-A",),
        evidence_ref="temporary change",
    )
    series = IndexConstituentChangeSeries(
        baseline=_snapshot(),
        complete_through=LATER,
        changes=(temporary, regular),
        inventory_known_at=EARLY,
        inventory_evidence_ref="complete changes",
    )
    weights = IndexConstituentWeights(
        session=NEXT_DAY,
        known_at=LATE,
        acquired_at=ACQUIRED,
        snapshot_date=NEXT_DAY,
        evidence_ref="weights",
        semantics="index weight fractions",
        values=(("SEC-D", 0.4), ("SEC-C", 0.6)),
    )
    adjusted = FIRST.model_copy(update={"session": NEXT_DAY})
    adjusted_later = adjusted.model_copy(update={"cutoff": LATE})
    after_temporary = FIRST.model_copy(update={"session": LATER})
    original = _publish(
        tmp_path / "series",
        [
            (_cell(FIRST), _observation(series)),
            (_cell(adjusted), _observation(series, weights=weights)),
            (_cell(after_temporary), _observation(series)),
        ],
    )
    requests = (FIRST, adjusted, adjusted_later, after_temporary)
    registration = _discover([])
    result = read_index_constituents(
        requests, DIRECTORY, registration, work_dir=tmp_path, revisions=(original,)
    )
    assert [row.members for row in result.cells] == [
        ("SEC-A", "SEC-B"),
        ("SEC-C", "SEC-D"),
        ("SEC-C", "SEC-D"),
        ("SEC-A", "SEC-C"),
    ]
    assert [row.weights is not None for row in result.cells] == [False, False, True, False]
    assert result.cells[2].weights.values == (("SEC-C", 0.6), ("SEC-D", 0.4))
    assert result.cells[2].observation.membership.changes[0].announced_at == EARLY
    strict = read_index_constituents(
        requests,
        DIRECTORY,
        registration,
        work_dir=tmp_path,
        revisions=(original,),
        require_weights=True,
    )
    assert [row.gap for row in strict.cells] == [
        "weights_unavailable",
        "weights_unavailable",
        None,
        "weights_unavailable",
    ]


def test_exact_authorized_gap_acquisition_and_pinned_offline_replay(tmp_path):
    source_calls = []
    original = _publish(tmp_path / "original", [(_cell(FIRST), _observation())])
    third = FIRST.model_copy(update={"session": NEXT_DAY})
    second_again = SECOND.model_copy(update={"cutoff": LATE})
    requests = (FIRST, SECOND, second_again, SECOND, third)
    cold = read_index_constituents(
        requests,
        DIRECTORY,
        _discover(source_calls),
        work_dir=tmp_path / "online",
        revisions=(original,),
        authorized=(_cell(FIRST), _cell(SECOND), _cell(SECOND), _cell(third)),
    )
    assert source_calls == [
        "activated",
        {_cell(SECOND): "code300", _cell(third): "code50"},
    ]
    assert [row.gap for row in cold.cells] == [None, None, None, "missing"]
    assert [row.revision.revision_id for row in cold.cells if row.revision] == [
        "original",
        "acquired",
        "acquired",
    ]
    offline_calls = []
    offline_options = {
        "work_dir": tmp_path / "offline",
        "pin": IndexConstituentsPin(cold.pin.manifest, cold.pin.digest),
    }
    registration = _discover(offline_calls)
    replay = read_index_constituents(requests, DIRECTORY, registration, **offline_options)
    assert replay == cold
    assert not offline_options["work_dir"].exists()
    reordered = IndexDirectory(version="1", mappings=DIRECTORY.mappings[::-1])
    assert read_index_constituents(requests, reordered, registration, **offline_options) == cold
    with pytest.raises(RevisionVerificationError, match="pin identity mismatch"):
        read_index_constituents(
            requests, DIRECTORY, registration, require_weights=True, **offline_options
        )
    with pytest.raises(RevisionVerificationError, match="pin identity mismatch"):
        read_index_constituents(
            requests, DIRECTORY.model_copy(update={"version": "2"}), registration, **offline_options
        )
    with pytest.raises(RevisionVerificationError, match="pin identity mismatch"):
        read_index_constituents(requests[:2] + (third,), DIRECTORY, registration, **offline_options)
    (original / "membership.json").write_text("[]")
    with pytest.raises(RevisionVerificationError, match="revisions.*original"):
        read_index_constituents(requests, DIRECTORY, registration, **offline_options)
    assert offline_calls == []


@pytest.mark.parametrize("local_mode", ["explicit", "cache"])
def test_single_revision_policy_spans_local_and_acquired_results(tmp_path, local_mode):
    calls = []
    registration = _discover(calls)
    registration.provider.single_revision = True
    if local_mode == "cache":
        cache = tmp_path / "cache"
        root = cache / f"provider-{hashlib.sha256(SOURCE.encode()).hexdigest()}" / "original"
        root.parent.mkdir(parents=True)
        options = {"cache_dir": cache}
    else:
        root = tmp_path / "original"
        options = {"revisions": (root,)}
    _publish(root, [(_cell(FIRST), _observation())])
    with pytest.raises(ValueError, match="single revision policy"):
        read_index_constituents(
            (FIRST, SECOND),
            DIRECTORY,
            registration,
            work_dir=tmp_path / "work",
            authorized=(_cell(SECOND),),
            **options,
        )
    assert calls == []


def test_single_revision_policy_allows_first_acquisition(tmp_path):
    calls = []
    registration = _discover(calls)
    registration.provider.single_revision = True
    result = read_index_constituents(
        (FIRST,), DIRECTORY, registration, work_dir=tmp_path, authorized=(_cell(FIRST),)
    )
    assert result.cells[0].gap is None
    assert calls == ["activated", {_cell(FIRST): "code50"}]


def test_single_revision_policy_applies_to_pinned_replay(tmp_path):
    root = _publish(tmp_path / "original", [(_cell(FIRST), _observation())])
    registration = _discover([])
    result = read_index_constituents(
        (FIRST, SECOND),
        DIRECTORY,
        registration,
        work_dir=tmp_path / "work",
        revisions=(root,),
        authorized=(_cell(SECOND),),
    )
    registration.provider.single_revision = True
    with pytest.raises(ValueError, match="single revision policy"):
        read_index_constituents(
            (FIRST, SECOND), DIRECTORY, registration, work_dir=tmp_path / "offline", pin=result.pin
        )


def test_conflicting_complete_sets_and_incompatible_sources_fail_closed(tmp_path):
    root = _publish(tmp_path / "first", [(_cell(FIRST), _observation())])
    conflicting = _publish(
        tmp_path / "second",
        [(_cell(FIRST), _observation(_snapshot(members=("SEC-C",))))],
    )
    with pytest.raises(RevisionVerificationError, match="first.*second"):
        read_index_constituents(
            (FIRST,), DIRECTORY, _discover([]), work_dir=tmp_path, revisions=(root, conflicting)
        )

    for source, schema in (("other", SCHEMA), (SOURCE, "other")):
        incompatible = _publish(
            tmp_path / f"{source}-{schema}",
            [(_cell(FIRST), _observation())],
            source=source,
            schema=schema,
        )
        with pytest.raises(ValueError, match="revision identity mismatch"):
            read_index_constituents(
                (FIRST,), DIRECTORY, _discover([]), work_dir=tmp_path, revisions=(incompatible,)
            )


def test_existing_cache_uses_only_authorized_gaps(tmp_path):
    calls = []
    cache = tmp_path / "cache"
    namespace = cache / f"provider-{hashlib.sha256(SOURCE.encode()).hexdigest()}"
    namespace.mkdir(parents=True)
    _publish(namespace / "original", [(_cell(FIRST), _observation())])
    registration = _discover(calls)
    options = {"work_dir": tmp_path / "online", "cache_dir": cache}
    partial = read_index_constituents((FIRST, SECOND), DIRECTORY, registration, **options)
    assert [row.gap for row in partial.cells] == [None, "missing"]
    assert calls == []
    cold = read_index_constituents(
        (FIRST, SECOND), DIRECTORY, registration, authorized=(_cell(SECOND),), **options
    )
    assert calls == ["activated", {_cell(SECOND): "code300"}]
    warm = read_index_constituents((FIRST, SECOND), DIRECTORY, registration, **options)
    assert warm.cells == cold.cells
    assert calls == ["activated", {_cell(SECOND): "code300"}]


def test_regular_change_can_follow_an_active_temporary_change(tmp_path):
    expiration = date(2024, 1, 11)
    temporary = IndexConstituentChange(
        effective_from=NEXT_DAY,
        effective_until=expiration,
        known_at=EARLY,
        add=("SEC-C",),
        remove=("SEC-A",),
        evidence_ref="temporary change",
    )
    regular = IndexConstituentChange(
        effective_from=LATER,
        known_at=EARLY,
        add=("SEC-D",),
        remove=("SEC-C",),
        evidence_ref="regular change",
    )
    series = IndexConstituentChangeSeries(
        baseline=_snapshot(),
        complete_through=expiration,
        changes=(regular, temporary),
        inventory_known_at=EARLY,
        inventory_evidence_ref="complete changes",
    )
    active = FIRST.model_copy(update={"session": LATER})
    expired = FIRST.model_copy(update={"session": expiration})
    root = _publish(
        tmp_path / "series",
        [(_cell(active), _observation(series)), (_cell(expired), _observation(series))],
    )
    options = {"work_dir": tmp_path, "revisions": (root,)}
    registration = _discover([])
    history = read_index_constituents((active,), DIRECTORY, registration, **options)
    assert history.cells[0].members == ("SEC-B", "SEC-D")
    with pytest.raises(RevisionVerificationError, match="series.*conflicting constituent changes"):
        read_index_constituents((expired,), DIRECTORY, registration, **options)


def test_cached_temporal_observations_are_checked_at_cutoff(tmp_path):
    cache = tmp_path / "cache"
    namespace = cache / f"provider-{hashlib.sha256(SOURCE.encode()).hexdigest()}"
    namespace.mkdir(parents=True)
    _publish(namespace / "early", [(_cell(FIRST), _observation())])
    _publish(
        namespace / "late",
        [(_cell(FIRST), _observation(_snapshot(known_at=LATE, members=("SEC-C",))))],
    )
    calls = []
    registration = _discover(calls)
    options = {"work_dir": tmp_path / "work", "cache_dir": cache}
    early = read_index_constituents((FIRST,), DIRECTORY, registration, **options)
    assert early.cells[0].members == ("SEC-A", "SEC-B")
    assert (
        read_index_constituents(
            (FIRST,), DIRECTORY, registration, work_dir=tmp_path / "offline", pin=early.pin
        )
        == early
    )
    later = FIRST.model_copy(update={"cutoff": LATE})
    with pytest.raises(RevisionVerificationError, match="early.*late"):
        read_index_constituents((later,), DIRECTORY, registration, **options)
    assert calls == []


@pytest.mark.parametrize("policy", ["published_only", "requires_expected_record"])
def test_provider_acquisition_policy_is_preserved(tmp_path, policy):
    calls = []
    registration = _discover(calls)
    setattr(registration.provider, policy, True)
    options = {"work_dir": tmp_path, "authorized": (_cell(FIRST),)}
    if policy == "published_only":
        assert (
            read_index_constituents((FIRST,), DIRECTORY, registration, **options).cells[0].gap
            == "missing"
        )
    else:
        with pytest.raises(ValueError, match="provider requires a caller expected record"):
            read_index_constituents((FIRST,), DIRECTORY, registration, **options)
    assert calls == []


def test_acquisition_receives_dated_codes_for_arbitrary_aliases(tmp_path):
    historical = "PREVIOUS-TICKER"
    current = "CURRENT-TICKER"
    directory = IndexDirectory(
        version="changed code",
        mappings=(
            DIRECTORY.mappings[0].model_copy(update={"code": historical, "valid_through": DAY}),
            DIRECTORY.mappings[0].model_copy(update={"code": current, "valid_from": NEXT_DAY}),
        ),
    )
    before = FIRST.model_copy(update={"index": historical})
    next_session = FIRST.model_copy(update={"session": NEXT_DAY})
    after = next_session.model_copy(update={"index": current})
    calls = []
    result = read_index_constituents(
        (before, FIRST, after, next_session),
        directory,
        _discover(calls, {DAY, NEXT_DAY}),
        work_dir=tmp_path,
        authorized=(_cell(FIRST), _cell(next_session)),
        require_complete=True,
    )
    assert calls == ["activated", {_cell(FIRST): historical, _cell(next_session): current}]
    assert [cell.index_id for cell in result.cells] == [FIRST.index] * 4
    assert [cell.observation.provider_code for cell in result.cells] == [
        historical,
        historical,
        current,
        current,
    ]


def test_conflicting_alias_codes_for_one_raw_cell_refuse_dispatch(tmp_path):
    directory = IndexDirectory(
        version="conflicting codes",
        mappings=(
            DIRECTORY.mappings[0],
            DIRECTORY.mappings[0].model_copy(update={"code": "other-code"}),
        ),
    )
    requests = (
        FIRST.model_copy(update={"index": "code50"}),
        FIRST.model_copy(update={"index": "other-code"}),
    )
    calls = []
    with pytest.raises(IndexLookupError, match="conflicting provider codes"):
        read_index_constituents(
            requests, directory, _discover(calls), work_dir=tmp_path, authorized=(_cell(FIRST),)
        )
    assert calls == []


def test_declined_acquisition_preserves_verified_hits_and_pinned_gaps(tmp_path):
    original = _publish(tmp_path / "original", [(_cell(FIRST), _observation())])
    third = FIRST.model_copy(update={"session": NEXT_DAY})
    requests = (FIRST, SECOND, third)
    calls = []
    cold_options = {
        "work_dir": tmp_path / "online",
        "revisions": (original,),
        "authorized": (_cell(SECOND),),
    }
    cold = read_index_constituents(
        requests, DIRECTORY, _discover(calls, decline=True), **cold_options
    )
    assert calls == ["activated", {_cell(SECOND): "code300"}]
    assert [cell.gap for cell in cold.cells] == [None, "unsupported", "missing"]
    assert cold.cells[0].revision.revision_id == "original"
    with pytest.raises(IndexConstituentsGapError) as strict:
        read_index_constituents(
            requests, DIRECTORY, _discover([], decline=True), require_complete=True, **cold_options
        )
    assert strict.value.gaps == cold.cells[1:]

    offline_calls = []
    offline_options = {"work_dir": tmp_path / "offline", "pin": cold.pin}
    offline = _discover(offline_calls)
    assert read_index_constituents(requests, DIRECTORY, offline, **offline_options) == cold
    assert offline_calls == []
    with pytest.raises(IndexConstituentsGapError) as replay_strict:
        read_index_constituents(
            requests, DIRECTORY, offline, require_complete=True, **offline_options
        )
    assert replay_strict.value.gaps == cold.cells[1:]

    manifest = json.loads(cold.pin.manifest)
    manifest["unsupported"][0]["symbol"] = "outside-demand"
    serialized = json.dumps(manifest)
    changed_pin = IndexConstituentsPin(serialized, hashlib.sha256(serialized.encode()).hexdigest())
    with pytest.raises(RevisionVerificationError, match="pin scope exceeds the demand"):
        read_index_constituents(
            requests, DIRECTORY, offline, work_dir=tmp_path / "offline", pin=changed_pin
        )
    assert offline_calls == []


def test_row_store_observations_are_validated_and_scoped(tmp_path):
    from joseph_dal.batch import _BatchSource
    from joseph_dal.row_provider import RowProviderSpec
    from joseph_dal.row_registration import register_row_provider
    from joseph_dal.schemas import default_registry

    observation = _observation().model_dump(mode="python")
    row = {"day": DAY, "symbol": FIRST.index, **observation, "missing": ["weights"]}
    spec = RowProviderSpec(
        provider_id=SOURCE,
        capability_id=INDEX_CONSTITUENTS,
        fields=("provider_code", "membership", "weights"),
        pit_fields=("membership", "weights"),
        cell_key=lambda item: CoverageCell(INDEX_CONSTITUENTS, item["day"], item["symbol"]),
        fetch=lambda cells: [row],
    )
    reg = register_row_provider(spec, registry=default_registry())
    source = _BatchSource(
        reg, reg.capabilities[INDEX_CONSTITUENTS], "local_first", tmp_path, tmp_path
    )
    (root,) = source.acquire(frozenset({_cell(FIRST)}))
    result = read_index_constituents(
        (FIRST, SECOND), DIRECTORY, reg, work_dir=tmp_path, revisions=(root,)
    )
    assert result.cells[0].members == ("SEC-A", "SEC-B")
    assert result.cells[1].gap == "missing"
