import hashlib
import json
import socket
from datetime import UTC, date, datetime, timedelta
from importlib import metadata

import pytest
from joseph_api import RevisionFile, RevisionRecord
from test_futures_universe_observation_revision import Observations

from joseph_dal._selection import rank_candidates, select
from joseph_dal.coverage import CatalogCompleteness, Coverage, CoverageCell
from joseph_dal.futures_universe import FuturesUniverseFilter
from joseph_dal.preflight import SourceSpec, preflight
from joseph_dal.universe_filter import DataError, NormalNull, Resolved

DAYS = [date(2024, 1, d) for d in (3, 4, 5, 8, 9)]
PREVIOUS = [date(2024, 1, 2), *DAYS[:-1]]
CALENDAR = [date(2024, 1, 1) + timedelta(days=i) for i in range(1, 120)]


def row(symbol, listing, maturity, oi, volume, close=1.0):
    return {
        "symbol": symbol,
        "product": "CFFEX.IF",
        "listing_date": listing,
        "maturity_date": maturity,
        "open_interest": oi,
        "volume": volume,
        "close": close,
    }


class Catalog:
    source = "test"
    schema_version = "2"
    read_policy = "strict_local"

    @staticmethod
    def coverage(revision):
        payload = json.loads(revision.read_bytes("data"))
        cell = CoverageCell(
            "future-contract-catalog", date.fromisoformat(payload["day"]), "CFFEX.IF"
        )
        evidence = CatalogCompleteness(
            cell,
            revision.record.revision_id,
            revision.record.content_digest,
            datetime.fromisoformat(payload["complete_known_at"]),
        )
        return Coverage(
            "test", "2", frozenset({cell}), True, complete=True, catalog_completeness=(evidence,)
        )

    @staticmethod
    def iter_events(revision, capability):
        payload = json.loads(revision.read_bytes("data"))
        cell = CoverageCell(
            "future-contract-catalog", date.fromisoformat(payload["day"]), "CFFEX.IF"
        )
        for item in payload["rows"]:
            for key in ("listing_date", "maturity_date"):
                item[key] = date.fromisoformat(item[key])
            item["known_at"] = datetime.fromisoformat(item["known_at"])
            item["field_known_at"] = {
                k: datetime.fromisoformat(v) for k, v in item["field_known_at"].items()
            }
            yield cell, datetime(2024, 1, 20, tzinfo=UTC), item


def admitted(path, previous, rows):
    rows = [
        dict(
            r,
            multiplier=300.0,
            tick_size=0.2,
            field_known_at={
                f: r["known_at"]
                for f in (
                    "symbol",
                    "product",
                    "listing_date",
                    "maturity_date",
                    "multiplier",
                    "tick_size",
                )
            },
        )
        for r in rows
    ]
    root = path / "complete"
    root.mkdir()
    payload = json.dumps(
        {
            "day": previous.isoformat(),
            "complete_known_at": "2024-01-02T00:00:00+00:00",
            "rows": rows,
        }
    ).encode()
    (root / "data").write_bytes(payload)
    files = (
        RevisionFile(path="data", size=len(payload), digest=hashlib.sha256(payload).hexdigest()),
    )
    record = RevisionRecord(
        capability_id="future-contract-catalog",
        schema_version="2",
        source="test",
        revision_id="catalog",
        content_digest=RevisionRecord.compute_content_digest(
            "future-contract-catalog", "2", "test", files
        ),
        files=files,
    )
    (root / "receipt.json").write_text(record.to_json())
    cell = CoverageCell("future-contract-catalog", previous, "CFFEX.IF")
    return preflight({cell}, SourceSpec(Catalog(), revisions=(root,)))


def observations_for_rows(path, rows):
    root = path / "observation"
    root.mkdir()
    data = [
        {
            "symbol": r["symbol"],
            "trading_date": r["trading_date"].isoformat(),
            **{
                k: {"value": r[k], "known_at": r["known_at"].isoformat()}
                for k in ("open_interest", "volume", "close")
            },
        }
        for r in rows
    ]
    payload = json.dumps(data).encode()
    (root / "data").write_bytes(payload)
    files = (
        RevisionFile(path="data", size=len(payload), digest=hashlib.sha256(payload).hexdigest()),
    )
    record = RevisionRecord(
        capability_id="contract-observation",
        schema_version="1",
        source="test",
        revision_id="observation",
        content_digest=RevisionRecord.compute_content_digest(
            "contract-observation", "1", "test", files
        ),
        files=files,
    )
    (root / "receipt.json").write_text(record.to_json())
    cells = {CoverageCell("contract-observation", r["trading_date"], r["symbol"]) for r in rows}
    return preflight(cells, SourceSpec(Observations(), revisions=(root,)))


def session_inputs(tmp_path, index, rows, *, calendar=None, catalog=True):
    day, previous = DAYS[index], PREVIOUS[index]
    cutoff = datetime(day.year, day.month, day.day, 8, tzinfo=UTC)
    known = datetime(2024, 1, 1, tzinfo=UTC)
    path = tmp_path / f"s{index}"
    path.mkdir()
    cells = [dict(r, trading_date=previous, known_at=known) for r in rows]
    meta = [
        {
            k: v.isoformat() if isinstance(v, (date, datetime)) else v
            for k, v in r.items()
            if k in ("symbol", "product", "listing_date", "maturity_date", "known_at")
        }
        for r in cells
    ]
    from test_futures_universe_admitted_catalog import daily_bars_for

    inputs = {"cutoff": cutoff}
    cat_res = admitted(path, previous, meta)
    inputs["daily_bars"] = daily_bars_for(
        path,
        cat_res,
        cells,
        tag=f"sb{index}",
        cat_cell=CoverageCell("future-contract-catalog", previous, "CFFEX.IF"),
        cutoff=cutoff,
    )
    if catalog:
        inputs["catalog"] = cat_res
    if calendar is not None:
        inputs["calendar"] = calendar
    return day, previous, inputs


def books(index):
    start = date(2020, 1, 1)
    return [
        row("CFFEX.IF2401", start, date(2024, 2, 1), 10 + index, 9),
        row("CFFEX.IF2402", start, date(2024, 3, 1), 30 - 5 * index, 3, 2.0),
        row("CFFEX.IF2403", start, date(2024, 5, 1), 21, 4, 3.0),
        row("CFFEX.IF2404", start, date(2025, 3, 1), 5, 2, 4.0),
    ]


def window(tmp_path, **kwargs):
    return [session_inputs(tmp_path, i, books(i), **kwargs) for i in range(5)]


def resolve_all(sessions, selector, config):
    plugin = FuturesUniverseFilter()
    return [plugin.resolve(d, p, i, selector, "inst", config) for d, p, i in sessions]


def test_ranking_exposes_order_scores_and_exclusions():
    rows = [
        row("CFFEX.IF2401", date(2020, 1, 1), date(2024, 1, 5), 50, 9),
        row("CFFEX.IF2402", date(2020, 1, 1), date(2024, 3, 1), 7, 9),
        row("CFFEX.IF2403", date(2020, 1, 1), date(2024, 4, 1), 9, 1),
        row("CFFEX.IF2404", date(2020, 1, 1), date(2024, 5, 1), 20, 9),
    ]
    config = {"min_volume": 5, "min_days_before_expiry": 3}
    ranking = rank_candidates(rows, date(2024, 1, 3), "%", 1, config)
    assert [r["symbol"] for r in ranking.ordered] == ["CFFEX.IF2404", "CFFEX.IF2402"]
    assert ranking.scores == (20, 7)
    assert [(r["symbol"], why) for r, why in ranking.excluded] == [
        ("CFFEX.IF2401", "min_days_before_expiry"),
        ("CFFEX.IF2403", "min_volume"),
    ]
    assert select(rows, date(2024, 1, 3), "%", 1, config) is ranking.ordered[0]
    low = rank_candidates(rows, date(2024, 1, 3), "%", 1, {"min_open_interest": 10})
    assert [(r["symbol"], why) for r, why in low.excluded] == [
        ("CFFEX.IF2402", "min_open_interest"),
        ("CFFEX.IF2403", "min_open_interest"),
    ]


def test_five_session_window_lists_candidates(tmp_path):
    sessions = window(tmp_path)
    explained = FuturesUniverseFilter().explain_window(sessions, "CFFEX.IF%1", "inst", {})
    rows = explained.as_rows()
    assert [s["day"] for s in rows["sessions"]] == DAYS
    assert [s["previous_day"] for s in rows["sessions"]] == PREVIOUS
    assert [s["selected"] for s in rows["sessions"]] == [
        r.contract for r in resolve_all(sessions, "CFFEX.IF%1", {})
    ]
    for session in rows["sessions"]:
        assert session["outcome"] == "resolved" and session["rule"] == "%1"
        assert session["cutoff"].hour == 8 and session["input_identities"]
        todays = [c for c in rows["candidates"] if c["day"] == session["day"]]
        assert [c["contract"] for c in todays] == [
            "CFFEX.IF2401",
            "CFFEX.IF2402",
            "CFFEX.IF2403",
            "CFFEX.IF2404",
        ]
        assert sum(c["selected"] for c in todays) == 1
        assert [c["contract"] for c in todays if c["selected"]] == [session["selected"]]
        by_order = sorted(todays, key=lambda c: c["order"])
        assert [c["score"] for c in by_order] == sorted((c["score"] for c in todays), reverse=True)
        assert all(c["excluded_reason"] is None and not c["tied"] for c in todays)
    first = [c for c in rows["candidates"] if c["day"] == DAYS[0]]
    assert [(c["contract"], c["open_interest"], c["score"], c["order"]) for c in first] == [
        ("CFFEX.IF2401", 10, 10, 3),
        ("CFFEX.IF2402", 30, 30, 1),
        ("CFFEX.IF2403", 21, 21, 2),
        ("CFFEX.IF2404", 5, 5, 4),
    ]


def test_exclusion_reasons(tmp_path):
    start = date(2020, 1, 1)
    rows = [
        row("CFFEX.IF2401", start, date(2024, 1, 6), 100, 100),
        row("CFFEX.IF2402", start, date(2024, 2, 20), 100, 1),
        row("CFFEX.IF2403", start, date(2024, 3, 1), 1, 100),
        row("CFFEX.IF2404", start, date(2024, 4, 1), 50, 50),
        row("CFFEX.IF2405", date(2024, 1, 3), date(2024, 5, 1), 50, 50),
    ]
    config = {"min_volume": 10, "min_open_interest": 10, "min_sessions_before_expiry": 10}
    sessions = [session_inputs(tmp_path, 0, rows, calendar=CALENDAR)]
    explained = FuturesUniverseFilter().explain_window(sessions, "CFFEX.IF%1", "inst", config)
    assert {c.contract: c.excluded_reason for c in explained.candidates} == {
        "CFFEX.IF2401": "min_sessions_before_expiry",
        "CFFEX.IF2402": "min_volume",
        "CFFEX.IF2403": "min_open_interest",
        "CFFEX.IF2404": None,
        "CFFEX.IF2405": "inactive_previous_session",
    }
    assert explained.sessions[0].selected == "CFFEX.IF2404"
    assert all(not c.selected for c in explained.candidates if c.excluded_reason)
    days = FuturesUniverseFilter().explain_window(
        sessions, "CFFEX.IF%1", "inst", {"min_days_before_expiry": 5}
    )
    assert {c.contract: c.excluded_reason for c in days.candidates}[
        "CFFEX.IF2401"
    ] == "min_days_before_expiry"


def test_far_leg_exclusions_and_distance(tmp_path):
    start = date(2020, 1, 1)
    rows = [
        row("CFFEX.IF2407", start, date(2024, 2, 1), 1, 1),
        row("CFFEX.IF2406", start, date(2024, 2, 20), 1, 1),
        row("CFFEX.IF2408", start, date(2024, 4, 1), 1, 1),
        row("CFFEX.IF2409", start, date(2024, 4, 3), 1, 1),
        row("CFFEX.IF2410", start, date(2026, 1, 1), 1, 1),
    ]
    config = {"target_days": 90, "tolerance_days": 5, "min_gap_days": 60}
    sessions = [session_inputs(tmp_path, 0, rows)]
    explained = FuturesUniverseFilter().explain_window(sessions, "CFFEX.IF@2", "inst", config)
    got = {c.contract: c for c in explained.candidates}
    assert got["CFFEX.IF2407"].excluded_reason == "min_gap_days"
    assert got["CFFEX.IF2406"].excluded_reason == "min_gap_days"
    assert got["CFFEX.IF2410"].excluded_reason == "target_range"
    assert (
        got["CFFEX.IF2408"].selected
        and got["CFFEX.IF2408"].order == 1
        and got["CFFEX.IF2408"].score == 1
    )
    assert (
        got["CFFEX.IF2409"].order == 2
        and got["CFFEX.IF2409"].score == 1
        and got["CFFEX.IF2408"].tied
        and got["CFFEX.IF2409"].tied
    )
    assert explained.sessions[0].selected == "CFFEX.IF2408"


def test_ties_resolve_by_maturity_then_symbol(tmp_path):
    start = date(2020, 1, 1)
    rows = [
        row("CFFEX.IF2402", start, date(2024, 4, 1), 1, 5, 2.0),
        row("CFFEX.IF2401", start, date(2024, 3, 1), 1, 10, 1.0),
        row("CFFEX.IF2403", start, date(2024, 5, 1), 1, 1, 1.0),
    ]
    sessions = [session_inputs(tmp_path, 0, rows)]
    explained = FuturesUniverseFilter().explain_window(sessions, "CFFEX.IF$1", "inst", {})
    got = {c.contract: c for c in explained.candidates}
    assert explained.sessions[0].selected == "CFFEX.IF2401"
    assert (
        got["CFFEX.IF2401"].selected
        and got["CFFEX.IF2401"].tied
        and got["CFFEX.IF2402"].tied
        and not got["CFFEX.IF2403"].tied
    )
    assert [got[k].order for k in ("CFFEX.IF2401", "CFFEX.IF2402", "CFFEX.IF2403")] == [1, 2, 3]
    assert resolve_all(sessions, "CFFEX.IF$1", {})[0].contract == "CFFEX.IF2401"


def test_invalid_session_reports_resolve_cause_and_others_continue(tmp_path):
    sessions = window(tmp_path)
    sessions[2][2].pop("catalog")
    explained = FuturesUniverseFilter().explain_window(sessions, "CFFEX.IF%1", "inst", {})
    expected = resolve_all(sessions, "CFFEX.IF%1", {})
    assert isinstance(expected[2], DataError)
    assert [s.result for s in explained.sessions] == expected
    assert explained.sessions[2].outcome == "data_error"
    assert explained.sessions[2].reason == expected[2].cause
    assert explained.sessions[2].selected is None
    assert {c.day for c in explained.candidates} == set(DAYS) - {DAYS[2]}
    assert [s.outcome for s in explained.sessions].count("resolved") == 4


def test_normal_null_reports_resolve_reason(tmp_path):
    sessions = window(tmp_path)
    explained = FuturesUniverseFilter().explain_window(sessions, "CFFEX.IF%9", "inst", {})
    assert {s.reason for s in explained.sessions} == {"requested rank unavailable"}
    assert all(isinstance(s.result, NormalNull) and s.selected is None for s in explained.sessions)
    assert len(explained.candidates) == 4 * 5


@pytest.mark.parametrize("selector", ["%1", "$1", "*1", "@1", "@2"])
@pytest.mark.parametrize("sessions_limit", [None, 20])
def test_agreement_with_resolve(tmp_path, selector, sessions_limit):
    config: dict = {"target_days": 100, "tolerance_days": 150}
    if sessions_limit is not None:
        config["min_sessions_before_expiry"] = sessions_limit
    sessions = window(tmp_path, calendar=CALENDAR)
    full = f"CFFEX.IF{selector}"
    explained = FuturesUniverseFilter().explain_window(sessions, full, "inst", config)
    expected = resolve_all(sessions, full, config)
    assert [s.result for s in explained.sessions] == expected
    assert [s.selected for s in explained.sessions] == [
        r.contract if isinstance(r, Resolved) else None for r in expected
    ]
    for session in explained.sessions:
        marked = [c.contract for c in explained.candidates if c.day == session.day and c.selected]
        assert marked == ([session.selected] if session.selected else [])
    assert any(isinstance(r, Resolved) for r in expected)


def test_explanation_has_no_side_effects(tmp_path, monkeypatch):
    sessions = window(tmp_path)
    before = sorted(p.relative_to(tmp_path) for p in tmp_path.rglob("*"))

    def refuse(*args, **kwargs):
        raise AssertionError("side effect")

    monkeypatch.setattr(socket.socket, "connect", refuse)
    monkeypatch.setattr(metadata, "entry_points", refuse)
    explained = FuturesUniverseFilter().explain_window(sessions, "CFFEX.IF*1", "inst", {})
    assert len(explained.sessions) == 5
    assert sorted(p.relative_to(tmp_path) for p in tmp_path.rglob("*")) == before
