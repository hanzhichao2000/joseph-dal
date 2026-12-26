import json
from datetime import UTC, date, datetime

import pytest
from conftest import v1_test_registry

from joseph_dal.batch import select_preflight
from joseph_dal.coverage import CoverageCell
from joseph_dal.preflight import GapError, SourceSpec, preflight
from joseph_dal.row_provider import RowProviderSpec
from joseph_dal.row_registration import register_row_provider
from joseph_dal.schemas import CONTRACT_DAY
from joseph_dal.streaming import open_stream

DAY1 = date(2024, 1, 2)
DAY2 = date(2024, 1, 3)
STAMP = datetime(2024, 1, 2, 7, 0, tzinfo=UTC)


def _bar_row(day, symbol, *, close=10.0, missing=None, product=None):
    base = close if close is not None else 10.0
    row = {
        "day": day.isoformat(),
        "symbol": symbol,
        "timestamp": STAMP,
        "known_at": STAMP,
        "open": base,
        "high": base,
        "low": base,
        "close": close,
        "volume": 5.0,
    }
    if product is not None:
        row["product"] = product
    if missing:
        row["missing"] = list(missing)
    return row


def _spec(fetch, *, capability="spot-bar", fields=None, product=None):
    fields = fields or ("open", "high", "low", "close", "volume")
    return RowProviderSpec(
        provider_id="gap-fixture",
        capability_id=capability,
        fields=fields,
        pit_fields=(),
        cell_key=lambda row: CoverageCell(
            capability, date.fromisoformat(row["day"]), product or row["symbol"]
        ),
        fetch=fetch,
    )


def test_null_required_field_takes_one_requery_then_fails_closed(tmp_path):
    calls = []

    def fetch(cells):
        calls.append(cells)
        return [
            _bar_row(
                cell.day,
                cell.symbol,
                close=None if cell.day == DAY1 else 11.0,
                missing=["close"] if cell.day == DAY1 else None,
            )
            for cell in sorted(cells, key=lambda c: c.symbol or "")
        ]

    spec = _spec(fetch)
    registration = register_row_provider(spec, registry=v1_test_registry())
    c1 = CoverageCell("spot-bar", DAY1, "AAA")
    c2 = CoverageCell("spot-bar", DAY2, "AAA")
    work = tmp_path / "work"

    with pytest.raises(GapError) as caught:
        select_preflight(
            [c1, c2],
            ["gap-fixture"],
            {spec.provider_id: registration},
            work_dir=work,
            cache_dir=tmp_path / "cache",
        )
    exc = caught.value
    assert len(calls) == 2
    assert calls[0] == {c1, c2}
    assert calls[1] == {c1}
    assert exc.gaps == {c1}
    payload = json.loads(json.dumps(exc.payload))
    assert payload["missing_cells"]
    assert any(
        entry["symbol"] == "AAA" and "close" in entry["missing_fields"]
        for entry in payload["field_gaps"]
    )
    assert payload["pass_counts"]["field_gap_requery"] == 1
    assert payload["pass_counts"]["total"] == 2
    assert payload["passes"] == 2
    assert payload["source"] == spec.source
    assert payload["source_counters"]["dispatches"] == 2

    on_disk = json.loads((work / "manifest.json").read_text())
    assert on_disk["status"] != "success"
    assert on_disk["field_gaps"]
    with pytest.raises(ValueError, match="invalid replay manifest"):
        preflight(
            {c1, c2},
            SourceSpec(registration.provider, manifest=on_disk),
            persist_manifest=False,
        )


def test_optional_absence_does_not_requery_or_fail(tmp_path):
    calls = []

    def fetch(cells):
        calls.append(cells)
        rows = []
        for cell in cells:
            row = {
                "day": cell.day.isoformat(),
                "symbol": cell.symbol,
                "product": "IF",
                "timestamp": STAMP,
                "known_at": STAMP,
                "open": 1.0,
                "high": 2.0,
                "low": 0.5,
                "close": 1.5,
                "volume": 10.0,
                "open_interest": 5.0,
                "settle": 1.4,
                "amount": 15.0,
                "amount_basis": "vendor_reported",
                "amount_derived_from": None,
                "amount_estimator": None,
                "amount_estimator_version": None,
                "amount_exact": None,
                "listing_date": None,
                "maturity_date": None,
                "multiplier": None,
                "margin_rate": None,
                "missing": ["listing_date", "maturity_date", "multiplier", "margin_rate"],
            }
            rows.append(row)
        return rows

    fields = tuple(n for n in CONTRACT_DAY.fields if not n.endswith(("_long", "_short")))
    spec = RowProviderSpec(
        provider_id="future-optional",
        capability_id="future-bar",
        fields=fields,
        pit_fields=(),
        cell_key=lambda row: CoverageCell("future-bar", date.fromisoformat(row["day"]), "IF"),
        fetch=fetch,
    )
    registration = register_row_provider(spec, registry=v1_test_registry())
    cell = CoverageCell("future-bar", DAY1, "IF")
    result = select_preflight(
        [cell],
        ["future-optional"],
        {spec.provider_id: registration},
        work_dir=tmp_path / "work",
        cache_dir=tmp_path / "cache",
    )[1]
    assert result.manifest["status"] == "success"
    assert len(calls) == 1
    assert result.manifest["field_gaps"] == []


def test_product_cell_missing_required_field_matches_consumer_shape(tmp_path):
    calls = []

    def fetch(cells):
        calls.append(cells)
        rows = []
        for cell in cells:
            for contract in ("CFFEX.IF2502", "CFFEX.IF2503"):
                rows.append(
                    {
                        "day": cell.day.isoformat(),
                        "product": cell.symbol,
                        "symbol": contract,
                        "timestamp": STAMP,
                        "known_at": STAMP,
                        "open": 3000.0,
                        "high": 3000.0,
                        "low": 3000.0,
                        "close": None,
                        "volume": 100.0,
                        "missing": ["close"],
                    }
                )
        return rows

    spec = RowProviderSpec(
        provider_id="product-bars",
        capability_id="spot-bar",
        fields=("open", "high", "low", "close", "volume"),
        pit_fields=(),
        cell_key=lambda row: CoverageCell(
            "spot-bar", date.fromisoformat(row["day"]), row["product"]
        ),
        fetch=fetch,
    )
    registration = register_row_provider(spec, registry=v1_test_registry())
    product_cell = CoverageCell("spot-bar", DAY1, "CFFEX.IF")
    with pytest.raises(GapError) as caught:
        select_preflight(
            [product_cell],
            ["product-bars"],
            {spec.provider_id: registration},
            work_dir=tmp_path / "work",
            cache_dir=tmp_path / "cache",
        )
    assert len(calls) == 2
    assert caught.value.gaps == {product_cell}
    assert any("close" in entry["missing_fields"] for entry in caught.value.payload["field_gaps"])


def test_explicit_pin_reads_weak_rows_without_requery(tmp_path):
    def fetch(cells):
        return [_bar_row(DAY1, "AAA", close=None, missing=["close"]) for _ in cells]

    spec = _spec(fetch)
    registration = register_row_provider(spec, registry=v1_test_registry())
    cell = CoverageCell("spot-bar", DAY1, "AAA")
    provider = registration.provider()
    (tmp_path / "pub").mkdir()
    roots = list(provider.acquire(frozenset({cell}), target_dir=tmp_path / "pub"))
    result = preflight(
        {cell},
        SourceSpec(provider, revisions=tuple(roots)),
        persist_manifest=False,
    )
    stream = open_stream(result.revisions, "spot-bar", provider)
    rows = []
    try:
        while True:
            try:
                rows.append(stream.next())
            except StopIteration:
                break
    finally:
        stream.close()
    assert len(rows) == 1
    assert rows[0]["close"] is None


def test_v1_preflight_field_gap_ignores_plugin_reported_schema_override(tmp_path):
    cap = "future-bar"
    row = {
        "day": DAY1.isoformat(),
        "symbol": "IF2401",
        "product": "CFFEX.IF",
        "timestamp": STAMP,
        "known_at": STAMP,
        "open": None,
        "high": 10.5,
        "low": 9.5,
        "close": 10.0,
        "volume": 5.0,
        "open_interest": 3.0,
        "settle": 10.0,
        "amount": 50.0,
        "amount_basis": "vendor_reported",
        "amount_derived_from": None,
        "amount_estimator": None,
        "amount_estimator_version": None,
        "amount_exact": None,
        "missing": ["open"],
    }
    fields = tuple(
        n
        for n in CONTRACT_DAY.fields
        if n
        not in (
            "listing_date",
            "maturity_date",
            "multiplier",
            "margin_rate",
            "margin_rate_long",
            "margin_rate_short",
            "hedge_margin_rate_long",
            "hedge_margin_rate_short",
        )
    )
    spec = RowProviderSpec(
        provider_id="lying-field-schema",
        capability_id=cap,
        fields=fields,
        pit_fields=(),
        cell_key=lambda r: CoverageCell(cap, date.fromisoformat(r["day"]), r["product"]),
        fetch=lambda cells: [row],
    )
    registration = register_row_provider(spec, registry=v1_test_registry())
    provider_cls = registration.provider
    provider_cls.row_schema_fields = ("close",)
    provider_cls.row_optional_fields = ("open",)
    provider_cls.row_conditional_fields = ()
    provider_cls.row_schema_version = "99"

    cell = CoverageCell(cap, DAY1, "CFFEX.IF")
    with pytest.raises(GapError) as caught:
        select_preflight(
            [cell],
            [spec.provider_id],
            {spec.provider_id: registration},
            work_dir=tmp_path / "work",
            cache_dir=tmp_path / "cache",
        )
    entries = caught.value.payload.get("field_gaps", [])
    assert any("open" in entry.get("missing_fields", ()) for entry in entries)
