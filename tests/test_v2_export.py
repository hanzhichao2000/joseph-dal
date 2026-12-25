from contextlib import closing

import pytest
from test_export import calendar_provider, providers_map
from test_futures_schema import DAY, STAMP, catalog_row, provider, terms_row

from joseph_dal.contract_binding import ContractBinding, current_contract_binding
from joseph_dal.coverage import CoverageCell
from joseph_dal.export import export_window
from joseph_dal.file_reader import load_local_readers, open_export, open_revision
from joseph_dal.lake_snapshot import Cutover, LakeExport, publish_snapshot, read_snapshot
from joseph_dal.schemas import default_registry


def bar_row():
    return {
        "day": DAY.isoformat(),
        "symbol": "CFFEX.IF2401",
        "timestamp": STAMP,
        "known_at": STAMP,
        "product": "CFFEX.IF",
        "open": 10.0,
        "close": 11.0,
        "high": 12.0,
        "low": 9.0,
        "volume": 10.0,
        "open_interest": 80.0,
        "settle": 10.5,
        "amount": 33000.0,
        "amount_basis": "vendor_reported",
        "amount_estimator": None,
        "amount_estimator_version": None,
        "amount_derived_from": None,
        "amount_exact": None,
    }


def snapshot(root, cap):
    row = {
        "future-bar": bar_row(),
        "future-contract-catalog": catalog_row() | {"subject": "CFFEX.IF"},
        "execution-terms": terms_row(),
    }[cap]
    symbol = None if cap == "execution-terms" else row.get("subject", row["symbol"])
    cell = CoverageCell(cap, DAY, symbol)
    schema = default_registry(futures_v2=True).for_capability(cap)
    binding = (
        ContractBinding(by_product_day={("CFFEX.IF", DAY): ("CFFEX.IF2401",)})
        if cap == "execution-terms"
        else None
    )

    def fetch(cells):
        if binding:
            assert current_contract_binding().for_cell(cell) == (row["symbol"],)
        return [row]

    reg = provider(schema, cell, fetch)
    doc = export_window(
        reg.provider_id,
        cap,
        start=DAY,
        end=DAY,
        providers=providers_map(calendar_provider()) | {reg.provider_id: reg},
        symbols=[symbol] if symbol else None,
        sources={"trading-calendar": ["fixture-cal"]},
        lake_dir=root / "batch",
        contract_binding=binding,
        futures_v2=True,
    )
    revision = doc["chunks"][0]["revisions"][0]
    with pytest.raises(ValueError):
        open_export(doc)
    with closing(open_export(doc, futures_v2=True)) as stream:
        assert stream.next()["symbol"] == row["symbol"]
        assert stream.peek() is None
    with closing(open_revision(revision["root"], provider_id="offline", futures_v2=True)) as stream:
        assert stream.next()["symbol"] == row["symbol"]
    readers = load_local_readers({"offline": doc}, futures_v2=True)
    assert readers["offline"].capabilities[cap].schema_version == schema.schema_version
    batch = LakeExport(
        doc, {revision["record"]["revision_id"]: STAMP}, "UTC", "fraction", "v1", "identity"
    )
    pin = publish_snapshot(
        root,
        [batch],
        [cell],
        cutover=Cutover("test", cap, None, DAY, reg.provider_id, "later"),
        parent=None,
    )
    return pin, cell


@pytest.mark.parametrize(
    ("cap", "field", "value"),
    [
        ("future-bar", "volume", 10.0),
        ("future-contract-catalog", "tick_size", 0.2),
        ("execution-terms", "margin_rate_long", 0.12),
    ],
)
def test_v2_round_trip(tmp_path, cap, field, value):
    pin, cell = snapshot(tmp_path, cap)
    rows = read_snapshot(tmp_path, pin, [cell])
    assert len(rows) == 1
    assert rows[0][field] == value


def test_export_requires_matching_registry(tmp_path):
    cap = "future-contract-catalog"
    cell = CoverageCell(cap, DAY, "CFFEX.IF")
    for opt_in in (True, False):
        schema = default_registry(futures_v2=opt_in).for_capability(cap)
        reg = provider(
            schema, cell, lambda cells: pytest.fail("unexpected fetch"), futures_v2=opt_in
        )
        with pytest.raises(ValueError, match="requires"):
            export_window(
                reg.provider_id,
                cap,
                start=DAY,
                end=DAY,
                providers=providers_map(calendar_provider()) | {reg.provider_id: reg},
                symbols=[cell.symbol],
                sources={"trading-calendar": ["fixture-cal"]},
                lake_dir=tmp_path / "batch",
                futures_v2=not opt_in,
            )
    assert not (tmp_path / "batch").exists()
