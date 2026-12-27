"""Coverage assignment within an already admitted window."""

from datetime import date

import pytest

from joseph_dal import SPOT_BAR, AdmissionError, CoverageCell
from joseph_dal.admission import AdmittedCandidate, AdmittedWindow
from joseph_dal.daily_selection import DailyViews
from joseph_dal.preflight import GapError, PreflightResult
from joseph_dal.streaming import ScopedRevision


def _cell(index: int) -> CoverageCell:
    return CoverageCell(SPOT_BAR, date(2025, 1, 2), str(index))


def _result(scope: frozenset[CoverageCell]) -> PreflightResult:
    return PreflightResult((ScopedRevision(None, scope),), [], {})


def test_large_window_builds_each_needed_scope_once(monkeypatch: pytest.MonkeyPatch) -> None:
    cells = frozenset(map(_cell, range(16384)))
    gap = frozenset({_cell(0)})
    result = _result(cells)
    primary = AdmittedCandidate("primary", result, gap)
    fallback = AdmittedCandidate("fallback", result)
    unused = AdmittedCandidate("unused", result)
    window = AdmittedWindow(SPOT_BAR, cells, (primary, fallback, unused), "replay")
    calls = []
    original = AdmittedCandidate.scope

    def tracked(candidate):
        calls.append(candidate.provider_id)
        return original.__get__(candidate)

    monkeypatch.setattr(AdmittedCandidate, "scope", property(tracked))
    selected = window._selections(cells)
    assert calls == ["primary", "fallback"]
    assert selected == [(primary, cells - gap), (fallback, gap)]
    assert all(isinstance(scope, frozenset) for _, scope in selected)
    calls.clear()
    assert window._selections(frozenset({_cell(1)})) == [(primary, frozenset({_cell(1)}))]
    assert calls == ["primary"]
    assert window._selections(frozenset()) == []


def test_view_gaps_fall_through_and_missing_cells_are_exact() -> None:
    first, second, physical, absent = map(_cell, range(4))
    members = frozenset({physical})
    views = DailyViews({first: members, second: members}, {}, {})
    primary = AdmittedCandidate("views", _result(members), frozenset({second}), views)
    fallback = AdmittedCandidate("fallback", _result(frozenset({first, second})))
    demand = frozenset({first, second, physical, absent})
    window = AdmittedWindow(SPOT_BAR, demand, (primary, fallback), "replay")
    assert window._selections(frozenset({first, second})) == [
        (primary, frozenset({first})),
        (fallback, frozenset({second})),
    ]
    with pytest.raises(AdmissionError, match="2 missing cells") as error:
        window.select(demand)
    assert isinstance(error.value.__cause__, GapError)
    assert error.value.__cause__.gaps == frozenset({physical, absent})
