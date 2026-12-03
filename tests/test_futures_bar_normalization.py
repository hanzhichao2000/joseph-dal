import math
from datetime import UTC, datetime

from joseph_dal_cnequity.futures import futures_bar


def test_open_interest_and_exchange_settlement_are_not_synthesized():
    row = {
        "symbol": "IC2311.CFE",
        "exchange": "CFE",
        "exchange_code": "IC2311",
        "open": 1,
        "high": 3,
        "low": 1,
        "close": 2,
        "volume": 0,
        "open_interest": 0,
        "settle": 0,
        "pre_settle": float("nan"),
    }
    time = datetime(2023, 11, 1, tzinfo=UTC)
    bar = futures_bar(row, start=time, end=time)
    assert bar.symbol == "CFFEX.IC2311"
    assert bar.close == 2 and bar.open_interest == 0
    assert bar.extra == {"settle": 0.0}
    row.pop("open_interest")
    row.pop("settle")
    no_data = futures_bar(row, start=time, end=time)
    assert math.isnan(no_data.open_interest)
    assert no_data.extra == {}
