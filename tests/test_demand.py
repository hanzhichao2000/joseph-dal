"""Small, fixed calendars for offline daily requirement planning."""

from dataclasses import replace
from datetime import UTC, date, datetime, time, timedelta
from hashlib import sha256

import pytest
from joseph_api import RevisionFile, RevisionRecord

from joseph_dal.demand import DailyInput, DailyWindow, MarketException, plan_daily
from joseph_dal.index_constituents import (
    INDEX_CONSTITUENTS,
    IndexConstituentCoordinate,
    IndexConstituentObservation,
    IndexConstituentsCell,
    IndexConstituentSnapshot,
)

HOLIDAY = date(2025, 1, 1)
DAYS = [
    d
    for n in range(155)
    if (d := date(2024, 9, 1) + timedelta(days=n)).weekday() < 5 and d != HOLIDAY
]
LAST = DAYS[-1]
CUTOFF = datetime.combine(LAST, time(17), UTC)
CLOSE = DailyInput("quotes", "v1", ("close",), ("X.A",))


def test_shared_history_and_optional_consumer():
    returns = DailyWindow(CLOSE, 2)
    needs = {
        "short": [DailyWindow(returns, 20)],
        "long": [DailyWindow(returns, 60)],
    }
    dates = {LAST: CUTOFF}
    needs["risk"] = []  # A consumer with no additional requirements.
    simple = plan_daily(needs, sessions=DAYS, cutoffs=dates)
    assert len(simple.groups[0].keys) == 61
    needs["risk"] = [DailyWindow(returns, 90)]
    plan = plan_daily(needs, sessions=DAYS, cutoffs=dates)
    assert not plan.issues
    (group,) = plan.groups
    assert group.keys == {("X.A", day) for day in DAYS[-91:]}
    assert ("X.A", HOLIDAY) not in group.keys
    for consumer, count in (("short", 21), ("long", 61), ("risk", 91)):
        view = plan.for_consumer(consumer)
        assert view.groups[0].keys == {("X.A", day) for day in DAYS[-count:]}
        (request,) = view.groups[0].requests
        assert request.consumer == consumer
        assert request.evaluation == LAST
        assert request.fields == ("close",)
        assert request.reason
    assert plan.for_consumer("absent").groups == ()


def test_lag_fields_source_version_and_cutoffs():
    specs = {
        "a": [DailyWindow(DailyWindow(CLOSE, 2, lag=1), 2, lag=1)],
        "b": [DailyInput("quotes", "v1", ("volume",), ("X.A",))],
        "c": [DailyInput("other", "v1", ("close",), ("X.A",))],
        "d": [DailyInput("quotes", "v2", ("close",), ("X.A",))],
    }
    cuts = {DAYS[-2]: CUTOFF - timedelta(days=1), LAST: CUTOFF}
    plan = plan_daily(specs, sessions=DAYS, cutoffs=cuts)
    assert len(plan.groups) == 6
    (group,) = [
        g for g in plan.groups if (g.source, g.version, g.cutoff) == ("quotes", "v1", CUTOFF)
    ]
    requests = {r.consumer: r for r in group.requests}
    assert requests["a"].keys == {("X.A", day) for day in DAYS[-5:-2]}
    assert requests["b"].keys == {("X.A", LAST)}
    assert requests["b"].fields == ("volume",)


def member(day, cutoff, *symbols, gap=None):
    request = IndexConstituentCoordinate(index="IDX", session=day, cutoff=cutoff)
    if gap:
        return IndexConstituentsCell(request, "IDX", gap=gap)
    files = (RevisionFile(path="data", size=3, digest=sha256(b"ABC").hexdigest()),)
    revision = RevisionRecord(
        capability_id=INDEX_CONSTITUENTS,
        schema_version="1",
        source="example",
        revision_id="one",
        files=files,
        content_digest=RevisionRecord.compute_content_digest(
            INDEX_CONSTITUENTS, "1", "example", files
        ),
    )
    snapshot = IndexConstituentSnapshot(
        snapshot_date=day,
        acquired_at=cutoff,
        known_at=cutoff,
        evidence_ref="report",
        effective_from=day,
        effective_through=day,
        members=symbols,
        complete=True,
    )
    observation = IndexConstituentObservation(provider_code="IDX", membership=snapshot)
    return IndexConstituentsCell(
        request, "IDX", symbols, observation=observation, revision=revision
    )


def test_gap_free_cells_still_require_evidence_visible_at_the_cutoff():
    data = DailyInput("quotes", "v1", ("close",), universe="IDX")
    cell = member(LAST, CUTOFF, "X.A")

    def check(candidate, reason):
        plan = plan_daily(
            {"read": [data]}, sessions=DAYS, cutoffs={LAST: CUTOFF}, memberships=[candidate]
        )
        assert not plan.groups
        (issue,) = plan.issues
        assert (issue.reason, issue.cutoff, issue.fields) == (reason, CUTOFF, data.fields)

    check(replace(cell, observation=None), "unknown_availability")
    check(replace(cell, revision=None), "incomplete_membership")
    check(replace(cell, members=("X.B",)), "incomplete_membership")
    for known, reason in (
        (None, "unknown_availability"),
        (CUTOFF + timedelta(seconds=1), "late_availability"),
    ):
        snapshot = cell.observation.membership.model_copy(update={"known_at": known})
        observation = cell.observation.model_copy(update={"membership": snapshot})
        check(replace(cell, observation=observation), reason)


def test_membership_changes_need_dated_inputs_before_expanding_member_history():
    data = DailyInput("quotes", "v1", ("close",), universe="IDX")
    previous = DAYS[-2]
    before = CUTOFF - timedelta(days=1)

    def build(*memberships):
        return plan_daily(
            {"dynamic": [DailyWindow(data, 2)]},
            sessions=DAYS,
            cutoffs={previous: before, LAST: CUTOFF},
            memberships=memberships,
        )

    old = member(previous, before, "X.A")
    late = member(LAST, CUTOFF + timedelta(seconds=1), "X.B")
    partial = build(old, late)
    (issue,) = partial.issues
    assert (issue.consumer, issue.evaluation, issue.reason) == (
        "dynamic",
        LAST,
        "missing_membership",
    )
    assert partial.groups[0].keys == {("X.A", d) for d in DAYS[-3:-1]}
    clock_gap = build(old, member(LAST, CUTOFF, gap="unknown_availability"))
    assert clock_gap.issues[0].reason == "unknown_availability"
    full = build(old, member(LAST, CUTOFF, "X.B"))
    assert not full.issues
    assert full.groups[-1].keys == {("X.B", d) for d in DAYS[-2:]}
    with pytest.raises(ValueError, match="duplicate"):
        build(old, old)


def test_only_documented_exceptions_visible_by_cutoff_exclude_keys():
    need = DailyInput("quotes", "v1", ("close",), ("X.A", "X.B", "X.C", "X.D"))
    plan = plan_daily(
        {"read": [need]},
        sessions=DAYS,
        cutoffs={LAST: CUTOFF},
        exceptions=[
            MarketException("quotes", "v1", "X.A", LAST, "suspended", CUTOFF, "notice-9"),
            MarketException("quotes", "v1", "X.B", LAST, "not_applicable", CUTOFF, "notice-4"),
            MarketException(
                "quotes", "v1", "X.C", LAST, "suspended", CUTOFF + timedelta(seconds=1), "late"
            ),
            MarketException("other", "v1", "X.D", LAST, "suspended", CUTOFF, "unrelated"),
        ],
    )
    assert plan.groups[0].keys == {("X.C", LAST), ("X.D", LAST)}
    assert {(i.reason, i.evidence_ref) for i in plan.issues} == {
        ("suspended", "notice-9"),
        ("not_applicable", "notice-4"),
    }


def test_cannot_claim_a_complete_window_from_truncated_history():
    plan = plan_daily(
        {"short": [DailyWindow(CLOSE, 3)]}, sessions=DAYS[-2:], cutoffs={LAST: CUTOFF}
    )
    assert plan.issues[0].reason == "insufficient_history"
    assert not plan.groups


def test_no_implied_dependencies_or_calendar_repairs():
    with pytest.raises(TypeError, match="undeclared"):
        plan_daily({"undeclared": [lambda: None]}, sessions=DAYS, cutoffs={LAST: CUTOFF})
    with pytest.raises(ValueError, match="sessions"):
        plan_daily({"a": [CLOSE]}, sessions=DAYS + [LAST], cutoffs={LAST: CUTOFF})
    with pytest.raises(ValueError, match="cutoff"):
        plan_daily({"a": [CLOSE]}, sessions=DAYS, cutoffs={LAST: CUTOFF.replace(tzinfo=None)})
    with pytest.raises(ValueError, match="session"):
        plan_daily({"a": [CLOSE]}, sessions=DAYS, cutoffs={HOLIDAY: CUTOFF})
    with pytest.raises(ValueError, match="symbols"):
        DailyInput("quotes", "v1", ("close",))
    with pytest.raises(ValueError, match="fields"):
        DailyInput("quotes", "v1", "close", ("X.A",))
    with pytest.raises(ValueError, match="size"):
        DailyWindow(CLOSE, True)
    with pytest.raises(ValueError, match="lag"):
        DailyWindow(CLOSE, 1, lag=-1)
