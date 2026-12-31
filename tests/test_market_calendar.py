from copy import deepcopy

import pytest

from joseph_dal.market_calendar import buckets, publication, resolve, sessions

SCOPE = {"market": "CN", "exchange": "SSE", "product": "etf", "timezone": "Asia/Shanghai"}
BASE = dict(
    **SCOPE, source="source", pin="pin", known_at="2024-01-01T00:00:00+00:00", clock="verified"
)


def cal(day, flag, **kw):
    return dict(BASE, day=day, is_trading=flag, **kw)


def test_calendar_states_scope_and_as_of():
    rows = [
        cal("2024-01-01", False),
        cal("2024-01-02", True),
        cal("2024-01-02", False),
        dict(cal("2024-01-03", True), exchange="SZSE"),
    ]
    assert resolve(rows, "2024-01-01", "2024-01-03", **SCOPE) == {
        "2024-01-01": "closed",
        "2024-01-02": "conflict",
        "2024-01-03": "unknown",
    }
    rows[2]["clock"] = "observed"
    assert resolve(
        rows, "2024-01-02", "2024-01-02", **SCOPE, as_of="2024-01-02T00:00:00+00:00"
    ) == {"2024-01-02": "open"}
    assert resolve(
        rows, "2024-01-02", "2024-01-02", **SCOPE, as_of="2023-12-31T00:00:00+00:00"
    ) == {"2024-01-02": "unknown"}
    with pytest.raises(ValueError):
        resolve(rows, "2024-01-01", "2024-01-02", **SCOPE, as_of="2024-01-01T00:00:00")


def span(start, end):
    return {
        "start": start,
        "end": end,
        "start_inclusive": True,
        "end_inclusive": False,
        "label": "end",
    }


def test_sessions_night_break_exceptions_and_buckets():
    record = dict(
        BASE,
        effective_start="2024-01-02",
        effective_end="2024-01-02",
        trading_day="2024-01-02",
        spans=[
            span("2024-01-01T21:00:00+08:00", "2024-01-01T21:10:00+08:00"),
            span("2024-01-02T09:00:00+08:00", "2024-01-02T09:10:00+08:00"),
        ],
    )
    resolved = sessions([record], "2024-01-02", **SCOPE, calendar_state="open")
    result = buckets(resolved, 5, "2024-01-02T09:05:00+08:00")
    assert [x["status"] for x in result["buckets"]] == [
        "available",
        "available",
        "available",
        "pending",
    ]
    exception = dict(record, exception=True, unknown=True)
    assert (
        sessions([record, exception], "2024-01-02", **SCOPE, calendar_state="open")["status"]
        == "unknown"
    )
    other = deepcopy(record)
    other["spans"][0]["end"] = "2024-01-01T21:05:00+08:00"
    assert (
        sessions([record, other], "2024-01-02", **SCOPE, calendar_state="open")["status"]
        == "conflict"
    )
    assert (
        sessions([record], "2024-01-02", **SCOPE, calendar_state="unknown")["status"] == "unknown"
    )


def test_publication_gate():
    assert (
        publication("2024-01-02T15:30:00+08:00", "2024-01-02T15:00:00+08:00", clock="verified")
        == "pending"
    )
    assert (
        publication("2024-01-02T15:30:00+08:00", "2024-01-02T15:30:00+08:00", clock="verified")
        == "available"
    )
    assert (
        publication("2024-01-02T15:30:00+08:00", "2024-01-02T16:00:00+08:00", clock="observed")
        == "unknown"
    )


def test_evidence_retains_all_agreeing_and_conflicting_sources():
    from joseph_dal.market_calendar import resolve_with_evidence

    one = cal("2024-01-02", True)
    two = dict(one, source="second", pin="second-pin")
    other = dict(one, source="third", is_trading=False)
    result = resolve_with_evidence([one, one, two, other], "2024-01-02", "2024-01-02", **SCOPE)
    assert result["2024-01-02"]["status"] == "conflict"
    assert len(result["2024-01-02"]["evidence"]) == 3
