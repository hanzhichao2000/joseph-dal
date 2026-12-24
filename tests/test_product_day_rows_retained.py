from datetime import UTC, date, datetime

from joseph_dal.batch import select_preflight
from joseph_dal.coverage import CoverageCell
from joseph_dal.row_provider import RowProviderSpec
from joseph_dal.row_registration import register_row_provider
from joseph_dal.schemas import default_registry
from joseph_dal.streaming import open_stream

DAY = date(2024, 1, 2)
STAMP = datetime(2024, 1, 2, 7, 0, tzinfo=UTC)
CELL = CoverageCell("spot-bar", DAY, "IF")


def _row(contract, close=20.0, missing=False):
    row = {
        "day": DAY.isoformat(),
        "product": "IF",
        "symbol": contract,
        "timestamp": STAMP,
        "known_at": STAMP,
        "open": close or 20.0,
        "high": close or 20.0,
        "low": close or 20.0,
        "close": close,
        "volume": 10.0,
    }
    if missing:
        row["missing"] = ["close"]
    return row


def test_product_day_keeps_every_contract_once_after_supersession(tmp_path):
    def fetch(cells):
        calls.append(1)
        if len(calls) == 1:
            return [_row("IF2401"), _row("IF2402", close=None, missing=True)]
        return [_row("IF2401", close=21.0), _row("IF2402", close=22.0)]

    calls = []
    spec = RowProviderSpec(
        provider_id="product-retain",
        capability_id="spot-bar",
        fields=("open", "high", "low", "close", "volume"),
        pit_fields=(),
        cell_key=lambda row: CoverageCell(
            "spot-bar", date.fromisoformat(row["day"]), row["product"]
        ),
        fetch=fetch,
    )
    registration = register_row_provider(spec, registry=default_registry())
    result = select_preflight(
        [CELL],
        ["product-retain"],
        {"product-retain": registration},
        work_dir=tmp_path / "work",
        cache_dir=tmp_path / "cache",
    )[1]
    assert len(calls) == 2
    stream = open_stream(result.revisions, "spot-bar", registration.provider)
    rows = []
    try:
        while True:
            try:
                rows.append(stream.next())
            except StopIteration:
                break
    finally:
        stream.close()
    assert sorted((row["symbol"], row["close"]) for row in rows) == [
        ("IF2401", 21.0),
        ("IF2402", 22.0),
    ]
