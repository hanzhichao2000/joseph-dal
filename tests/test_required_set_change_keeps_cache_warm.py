from dataclasses import replace
from datetime import UTC, date, datetime

from joseph_dal import CoverageCell
from joseph_dal.batch import select_preflight
from joseph_dal.row_provider import RowProviderSpec
from joseph_dal.row_registration import register_row_provider
from joseph_dal.schemas import CONTRACT_DAY, default_registry
from joseph_dal.streaming import open_stream

D1 = date(2024, 1, 2)
D2 = date(2024, 1, 3)
D3 = date(2024, 1, 4)
DAYS = (D1, D2, D3)
CONTRACT = "CFFEX.IF2401"
CELLS = tuple(CoverageCell("future-bar", day, CONTRACT) for day in DAYS)
FIELDS = (
    "product",
    "open",
    "high",
    "low",
    "close",
    "volume",
    "open_interest",
    "settle",
    "amount",
    "amount_basis",
)
STAMP = datetime(2024, 1, 1, 7, 0, tzinfo=UTC)


def _registry_with_optional_settle(optional: bool):
    registry = default_registry()
    optional_fields = set(CONTRACT_DAY.optional_fields)
    if optional:
        optional_fields.add("settle")
    else:
        optional_fields.discard("settle")
    schema = replace(CONTRACT_DAY, optional_fields=tuple(sorted(optional_fields)))
    # Schema version and field set stay identical; only coverage policy changes.
    assert schema.schema_version == CONTRACT_DAY.schema_version == "1"
    assert schema.fields == CONTRACT_DAY.fields
    registry._schemas["future-bar"] = schema
    return registry


def _bar_row(day: date, close: float, settle, missing=()):
    return {
        "day": day.isoformat(),
        "product": "CFFEX.IF",
        "symbol": CONTRACT,
        "timestamp": STAMP,
        "known_at": STAMP,
        "open": close,
        "high": close + 1.0,
        "low": close - 1.0,
        "close": close,
        "volume": 10.0,
        "open_interest": 20.0,
        "settle": settle,
        "amount": 100.0,
        "amount_basis": "vendor_reported",
        "missing": list(missing),
    }


def test_promoting_field_to_required_requeries_only_lacking_rows(tmp_path, monkeypatch):
    import joseph_dal.schemas as schemas_module

    monkeypatch.setattr(
        schemas_module, "default_registry", lambda: _registry_with_optional_settle(True)
    )
    fetch_calls = []
    d2_fetches = 0
    closes = {D1: 11.0, D2: 22.0, D3: 33.0}

    def fetch(cells):
        nonlocal d2_fetches
        fetch_calls.append(frozenset(cells))
        rows = []
        for cell in sorted(cells, key=lambda c: c.day or D1):
            if cell.day == D2:
                d2_fetches += 1
            close = 99.0 if cell.day == D2 and d2_fetches > 1 else closes[cell.day]
            if cell.day == D2 and d2_fetches == 1:
                rows.append(_bar_row(cell.day, close, None, missing=("settle",)))
            else:
                rows.append(_bar_row(cell.day, close, close + 0.5))
        return rows

    spec = RowProviderSpec(
        provider_id="required-policy-bars",
        capability_id="future-bar",
        fields=FIELDS,
        pit_fields=(),
        cell_key=lambda row: CoverageCell(
            "future-bar", date.fromisoformat(row["day"]), row["symbol"]
        ),
        fetch=fetch,
    )
    reg = register_row_provider(spec, registry=_registry_with_optional_settle(True))
    cache_dir = tmp_path / "cache"

    first = select_preflight(
        CELLS,
        [reg.provider_id],
        {reg.provider_id: reg},
        work_dir=tmp_path / "work1",
        cache_dir=cache_dir,
    )[1]
    assert first.manifest["status"] == "success"
    assert first.manifest["field_gaps"] == []
    assert len(fetch_calls) == 1 and fetch_calls[0] == set(CELLS)
    assert first.manifest["pass_counts"]["total"] == 1
    source_identity = first.manifest["source"]
    first_revision_id = first.manifest["revisions"][0]["record"]["revision_id"]

    # Promote settle to required without touching schema_version, fields or source.
    monkeypatch.setattr(
        schemas_module, "default_registry", lambda: _registry_with_optional_settle(False)
    )
    fetch_calls.clear()
    second = select_preflight(
        CELLS,
        [reg.provider_id],
        {reg.provider_id: reg},
        work_dir=tmp_path / "work2",
        cache_dir=cache_dir,
    )[1]
    assert second.manifest["status"] == "success"
    assert second.manifest["source"] == source_identity
    assert fetch_calls == [frozenset({CELLS[1]})]  # only day D2 re-queried
    assert second.manifest["pass_counts"]["field_gap_requery"] == 1
    assert first_revision_id in second.manifest["superseded_revisions"]

    stream = open_stream(second.revisions, "future-bar", reg.provider)
    rows = []
    try:
        while stream.peek() is not None:
            rows.append(stream.next())
    finally:
        stream.close()
    by_day = {}
    for row in rows:
        key = row["day"] if isinstance(row["day"], date) else date.fromisoformat(str(row["day"]))
        by_day.setdefault(key, []).append((row["close"], row["settle"]))
    assert {day: len(items) for day, items in by_day.items()} == {D1: 1, D2: 1, D3: 1}
    assert by_day[D1] == [(11.0, 11.5)]
    assert by_day[D3] == [(33.0, 33.5)]
    assert by_day[D2] == [(99.0, 99.5)]

    # Subsequent process/warm read with required classification fetches nothing.
    fetch_calls.clear()
    third = select_preflight(
        CELLS,
        [reg.provider_id],
        {reg.provider_id: reg},
        work_dir=tmp_path / "work3",
        cache_dir=cache_dir,
    )[1]
    assert third.manifest["status"] == "success"
    assert third.manifest["field_gaps"] == []
    assert fetch_calls == []
