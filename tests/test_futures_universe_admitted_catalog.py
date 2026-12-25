import hashlib
import json
from datetime import UTC, date, datetime
from importlib.metadata import version

import pytest
from joseph_api import RevisionFile, RevisionRecord

from joseph_dal.coverage import CatalogCompleteness, Coverage, CoverageCell
from joseph_dal.futures_universe import FuturesUniverseFilter
from joseph_dal.preflight import SourceSpec, preflight
from joseph_dal.universe_filter import DataError, NormalNull

DAY = date(2024, 1, 3)
PREV = date(2024, 1, 2)
CUTOFF = datetime(2024, 1, 3, 8, tzinfo=UTC)
CELL = CoverageCell("future-contract-catalog", PREV, "CFFEX.IF")


class Catalog:
    source = "test"
    schema_version = "2"
    read_policy = "strict_local"

    @staticmethod
    def coverage(revision):
        payload = json.loads(revision.read_bytes("data"))
        evidence = CatalogCompleteness(
            CELL,
            revision.record.revision_id,
            revision.record.content_digest,
            datetime.fromisoformat(payload["complete_known_at"]),
        )
        return Coverage(
            "test",
            "2",
            frozenset({CELL}),
            True,
            complete=payload["complete"],
            catalog_completeness=(evidence,),
        )

    @staticmethod
    def iter_events(revision, capability):
        payload = json.loads(revision.read_bytes("data"))
        for item in payload["rows"]:
            for key in ("listing_date", "maturity_date"):
                if key in item:
                    item[key] = date.fromisoformat(item[key])
            if "known_at" in item:
                item["known_at"] = datetime.fromisoformat(item["known_at"])
            if "field_known_at" in item:
                item["field_known_at"] = {
                    k: datetime.fromisoformat(v) for k, v in item["field_known_at"].items()
                }
            yield CELL, CUTOFF, item


def admitted(
    tmp_path, rows, complete, *, add_clocks=True, complete_known_at="2024-01-02T00:00:00+00:00"
):
    norm = []
    for row in rows:
        item = dict(row)
        item.setdefault("multiplier", 300.0)
        item.setdefault("tick_size", 0.2)
        norm.append(item)
    rows = norm
    if add_clocks:
        rows = [
            dict(
                row,
                field_known_at={
                    field: row["field_known_at"][field]
                    if "field_known_at" in row and field in row["field_known_at"]
                    else row["known_at"]
                    for field in (
                        "symbol",
                        "product",
                        "listing_date",
                        "maturity_date",
                        "multiplier",
                        "tick_size",
                    )
                },
            )
            for row in rows
        ]
    root = tmp_path / ("complete" if complete else "sparse")
    root.mkdir()
    payload = json.dumps(
        {"complete": complete, "complete_known_at": complete_known_at, "rows": rows}
    ).encode()
    (root / "data").write_bytes(payload)
    files = (
        RevisionFile(path="data", size=len(payload), digest=hashlib.sha256(payload).hexdigest()),
    )
    record = RevisionRecord(
        capability_id="future-contract-catalog",
        schema_version="2",
        source="test",
        revision_id=root.name,
        content_digest=RevisionRecord.compute_content_digest(
            "future-contract-catalog", "2", "test", files
        ),
        files=files,
    )
    (root / "receipt.json").write_text(record.to_json())
    return preflight({CELL}, SourceSpec(Catalog(), revisions=(root,)))


def test_complete_empty_catalog_is_normal_null(tmp_path):
    result = FuturesUniverseFilter().resolve(
        DAY,
        PREV,
        {"catalog": admitted(tmp_path, [], True), "cutoff": CUTOFF},
        "CFFEX.IF%1",
        "i",
        {},
    )
    assert isinstance(result, NormalNull)


def test_complete_at_cutoff_is_normal_null(tmp_path):
    result = FuturesUniverseFilter().resolve(
        DAY,
        PREV,
        {
            "catalog": admitted(tmp_path, [], True, complete_known_at=CUTOFF.isoformat()),
            "cutoff": CUTOFF,
        },
        "CFFEX.IF%1",
        "i",
        {},
    )
    assert isinstance(result, NormalNull)


def test_late_complete_empty_catalog_is_error(tmp_path):
    result = FuturesUniverseFilter().resolve(
        DAY,
        PREV,
        {
            "catalog": admitted(tmp_path, [], True, complete_known_at="2024-01-03T09:00:00+00:00"),
            "cutoff": CUTOFF,
        },
        "CFFEX.IF%1",
        "i",
        {},
    )
    assert isinstance(result, DataError)


@pytest.mark.parametrize(
    "field,value",
    [
        ("revision_id", "other"),
        ("content_digest", "other"),
        ("cell", CoverageCell("future-contract-catalog", DAY, "CFFEX.IF")),
        ("known_at", None),
        ("known_at", datetime(2024, 1, 2)),
    ],
)
def test_catalog_completeness_must_bind_revision_and_cell(tmp_path, monkeypatch, field, value):
    original = Catalog.coverage

    def wrong(revision):
        from dataclasses import replace

        coverage = original(revision)
        evidence = replace(coverage.catalog_completeness[0], **{field: value})
        return replace(coverage, catalog_completeness=(evidence,))

    result = admitted(tmp_path, [], True)
    monkeypatch.setattr(Catalog, "coverage", staticmethod(wrong))
    outcome = FuturesUniverseFilter().resolve(
        DAY, PREV, {"catalog": result, "cutoff": CUTOFF}, "CFFEX.IF%1", "i", {}
    )
    assert isinstance(outcome, DataError)


def test_sparse_empty_catalog_is_error(tmp_path):
    result = FuturesUniverseFilter().resolve(
        DAY,
        PREV,
        {"catalog": admitted(tmp_path, [], False), "cutoff": CUTOFF},
        "CFFEX.IF%1",
        "i",
        {},
    )
    assert isinstance(result, DataError)


def test_catalog_candidate_without_observation_is_error(tmp_path):
    rows = [
        {
            "symbol": "A",
            "product": "CFFEX.IF",
            "listing_date": "2020-01-01",
            "maturity_date": "2024-02-01",
            "known_at": "2024-01-02T00:00:00+00:00",
        }
    ]
    result = FuturesUniverseFilter().resolve(
        DAY,
        PREV,
        {"catalog": admitted(tmp_path, rows, True), "cutoff": CUTOFF},
        "CFFEX.IF%1",
        "i",
        {},
    )
    assert isinstance(result, DataError)


def test_missing_field_clock_cannot_prove_metadata(tmp_path):
    rows = [
        {
            "symbol": "A",
            "product": "CFFEX.IF",
            "listing_date": "2020-01-01",
            "maturity_date": "2024-02-01",
            "known_at": CUTOFF.isoformat(),
        }
    ]
    result = FuturesUniverseFilter().resolve(
        DAY,
        PREV,
        {"catalog": admitted(tmp_path, rows, True, add_clocks=False), "cutoff": CUTOFF},
        "CFFEX.IF@1",
        "i",
        {},
    )
    assert isinstance(result, DataError)


def test_late_listing_field_clock_is_rejected(tmp_path):
    clocks = {
        field: CUTOFF.isoformat()
        for field in ("symbol", "product", "listing_date", "maturity_date")
    }
    clocks["listing_date"] = "2024-01-03T09:00:00+00:00"
    rows = [
        {
            "symbol": "A",
            "product": "CFFEX.IF",
            "listing_date": "2020-01-01",
            "maturity_date": "2024-02-01",
            "known_at": CUTOFF.isoformat(),
            "field_known_at": clocks,
        }
    ]
    result = FuturesUniverseFilter().resolve(
        DAY,
        PREV,
        {"catalog": admitted(tmp_path, rows, True, add_clocks=False), "cutoff": CUTOFF},
        "CFFEX.IF@1",
        "i",
        {},
    )
    assert isinstance(result, DataError)


def test_overlapping_catalog_revisions_are_rejected(tmp_path):
    from joseph_dal.preflight import PreflightResult

    (tmp_path / "a").mkdir()
    (tmp_path / "b").mkdir()
    first = admitted(tmp_path / "a", [], True)
    rows = [
        {
            "symbol": "A",
            "product": "CFFEX.IF",
            "listing_date": "2020-01-01",
            "maturity_date": "2024-02-01",
            "known_at": CUTOFF.isoformat(),
        }
    ]
    second = admitted(tmp_path / "b", rows, True)
    combined = PreflightResult(first.revisions + second.revisions, [], {})
    result = FuturesUniverseFilter().resolve(
        DAY, PREV, {"catalog": combined, "cutoff": CUTOFF}, "CFFEX.IF@1", "i", {}
    )
    assert isinstance(result, DataError)


def test_receipt_records_selection_context(tmp_path):
    result = FuturesUniverseFilter().resolve(
        DAY,
        PREV,
        {"catalog": admitted(tmp_path, [], True), "cutoff": CUTOFF},
        "CFFEX.IF%1",
        "i",
        {},
    )
    assert isinstance(result, NormalNull)
    assert result.receipt.day == DAY
    assert result.receipt.previous_day == PREV
    assert result.receipt.cutoff == CUTOFF
    assert result.receipt.plugin_version == version("joseph-dal")
    assert result.receipt.selector == "CFFEX.IF%1"
    assert result.receipt.instance == "i"
    assert result.receipt.rule == "%1"
    assert result.receipt.filters == ()


def daily_bars_for(
    tmp_path,
    catalog_result,
    source_rows,
    *,
    field_clock=None,
    omit_clock_fields=(),
    tag="bars",
    cat_cell=CELL,
    cutoff=CUTOFF,
):
    """Build a prepared V2 DailyBars input for selector tests."""
    from joseph_dal.daily_selection import DailyBars
    from joseph_dal.schemas import CONTRACT_DAY_V2
    from joseph_dal.universe_filter import DataDemand

    source = "daily-src-" + tag
    try:
        bars = DailyBars(catalog_result, cat_cell, cutoff, source)
    except (ValueError, TypeError, KeyError):
        return None
    by_sym = {}
    for r in source_rows:
        sym = r["symbol"]
        by_sym[sym] = r
        by_sym[
            sym.replace("IF", "CFFEX.IF") if "." not in sym and not sym.startswith("CFFEX") else sym
        ] = r

    def admit(missing):
        import hashlib

        from joseph_api import RevisionFile, RevisionRecord

        from joseph_dal.streaming import ScopedRevision
        from joseph_dal.verify import admit_revision

        events = []
        for cell in sorted(missing, key=lambda c: c.symbol or ""):
            src = by_sym.get(cell.symbol) or by_sym.get(cell.symbol.split(".")[-1], {})
            stamp = field_clock if field_clock is not None else src.get("known_at", cutoff)
            if isinstance(stamp, str):
                stamp = datetime.fromisoformat(stamp)
            clocks = dict.fromkeys(CONTRACT_DAY_V2.pit_fields, stamp)
            for fname, fval in (src.get("field_known_at") or {}).items():
                clocks[fname] = datetime.fromisoformat(fval) if isinstance(fval, str) else fval
            for omit in omit_clock_fields:
                clocks.pop(omit, None)
            row = {
                "day": cat_cell.day,
                "symbol": cell.symbol,
                "product": "CFFEX.IF",
                "open": 2.0,
                "high": 3.0,
                "low": 1.0,
                "close": src.get("close") if src else 2.0,
                "volume": src.get("volume") if src else 2.0,
                "open_interest": src.get("open_interest") if src else 5.0,
                "settle": src.get("close", 2.0),
                "amount": 20.0,
                "field_known_at": clocks,
            }
            events.append((cell, row))
        root = tmp_path / (tag + "-rev")
        root.mkdir(parents=True, exist_ok=True)
        data = repr(events).encode()
        (root / "data").write_bytes(data)
        files = (
            RevisionFile(path="data", size=len(data), digest=hashlib.sha256(data).hexdigest()),
        )
        record = RevisionRecord(
            capability_id="future-bar",
            schema_version="2",
            source=source,
            revision_id=root.name,
            content_digest=RevisionRecord.compute_content_digest("future-bar", "2", source, files),
            files=files,
        )
        rev = admit_revision(root, record.to_json(), record)
        scope = frozenset(cell for cell, _ in events)

        class Provider:
            def coverage(self, revision):
                return Coverage(source, "2", scope, True, complete=True)

            def iter_events(self, revision, capability):
                for cell, row in events:
                    yield cell, CUTOFF, dict(row)

        return __import__("joseph_dal.preflight", fromlist=["PreflightResult"]).PreflightResult(
            (ScopedRevision(rev, scope, Provider()),), [], {}
        )

    try:
        if bars._roster:
            bars.prepare(DataDemand(bars._roster), admit)
    except (ValueError, TypeError, KeyError):
        return None
    return bars
