from datetime import UTC, date, datetime
from typing import Any

from joseph_dal import (
    AdmissionContext,
    AdmissionRequest,
    CoverageCell,
    admit_capabilities,
    current_contract_binding,
)
from joseph_dal.row_provider import RowFetchResult, RowProviderSpec
from joseph_dal.row_registration import register_row_provider
from joseph_dal.schemas import CONTRACT_BARS_5M, CONTRACT_CATALOG_V2, default_registry

D1 = date(2024, 1, 2)
D2 = date(2024, 1, 3)
D3 = date(2024, 1, 4)
DAYS = (D1, D2, D3)
PRODUCT = "CFFEX.IF"
CONTRACTS = ("CFFEX.IF2401", "CFFEX.IF2402")
SEMANTIC_SOURCE_V1 = "semantic-future-bar-minute-v1"


class WindowFixture:
    def __init__(self, source_identity: str, close_marker: float) -> None:
        self.source_identity = source_identity
        self.close_marker = close_marker
        self.catalog_calls: list[frozenset[CoverageCell]] = []
        self.bar_calls: list[frozenset[CoverageCell]] = []
        self.providers: dict[str, Any] = {}
        self._build()

    def _build(self) -> None:
        catalog_calls = self.catalog_calls

        def catalog_fetch(cells):
            catalog_calls.append(frozenset(cells))
            return RowFetchResult(
                rows=[
                    {
                        "day": cell.day,
                        "product": cell.symbol,
                        "symbol": contract,
                        "listing_date": date(2023, 12, 1),
                        "maturity_date": date(2024, 6, 21),
                        "multiplier": 300.0,
                        "tick_size": 0.2,
                        "timestamp": datetime(2024, 1, 1, 7, 0, tzinfo=UTC),
                        "known_at": datetime(2024, 1, 1, 7, 0, tzinfo=UTC),
                    }
                    for cell in cells
                    for contract in CONTRACTS
                ],
                completeness={c: datetime(2024, 1, 1, 7, 0, tzinfo=UTC) for c in cells},
            )

        cat_spec = RowProviderSpec(
            provider_id="window-cat",
            capability_id="future-contract-catalog",
            fields=CONTRACT_CATALOG_V2.fields,
            pit_fields=(),
            cell_key=lambda row: CoverageCell(
                "future-contract-catalog", row["day"], row["product"]
            ),
            fetch=catalog_fetch,
        )
        self.providers[cat_spec.provider_id] = register_row_provider(
            cat_spec, registry=default_registry()
        )

        bar_calls = self.bar_calls
        marker = self.close_marker

        def bar_fetch(cells):
            bar_calls.append(frozenset(cells))
            binding = current_contract_binding()
            assert binding is not None
            rows = []
            for cell in sorted(cells, key=lambda c: c.day or D1):
                contracts = binding.for_cell(cell)
                assert contracts == CONTRACTS
                for contract in contracts:
                    rows.append(
                        {
                            "day": cell.day.isoformat(),
                            "product": cell.symbol,
                            "symbol": contract,
                            "instrument": contract,
                            "bar_timestamp": datetime(2024, 1, 1, 7, 0, tzinfo=UTC),
                            "timestamp": datetime(2024, 1, 1, 7, 0, tzinfo=UTC),
                            "known_at": datetime(2024, 1, 1, 7, 0, tzinfo=UTC),
                            "open": marker,
                            "high": marker + 1.0,
                            "low": marker - 1.0,
                            "close": marker,
                            "volume": 12.0,
                        }
                    )
            return rows

        bar_spec = RowProviderSpec(
            provider_id="window-bars",
            capability_id="future-bar-minute",
            fields=CONTRACT_BARS_5M.fields,
            pit_fields=(),
            source_identity=self.source_identity,
            supported_intervals=(5,),
            cell_key=lambda row: CoverageCell(
                "future-bar-minute", date.fromisoformat(row["day"]), row["product"], 5
            ),
            fetch=bar_fetch,
        )
        self.providers[bar_spec.provider_id] = register_row_provider(
            bar_spec, registry=default_registry()
        )


def _run_admission(fixture: WindowFixture, days, cache_dir, work_dir):
    cells = {CoverageCell("future-bar-minute", day, PRODUCT, 5) for day in days}
    return admit_capabilities(
        AdmissionRequest(
            demands={"future-bar-minute": cells},
            sources={
                "future-bar-minute": ["window-bars"],
                "future-contract-catalog": ["window-cat"],
            },
            providers=fixture.providers,
            work_dir=work_dir,
            cache_dir=cache_dir,
            context=AdmissionContext(session_days=frozenset(days)),
        )
    )


def test_one_day_window_extension_reuses_overlapping_days_and_binding(tmp_path):
    cache_dir = tmp_path / "cache"
    first = WindowFixture(SEMANTIC_SOURCE_V1, close_marker=10.0)
    r1 = _run_admission(first, (D1, D2), cache_dir, tmp_path / "w1")
    assert r1.capability("future-bar-minute").result.manifest["status"] == "success"
    assert first.bar_calls == [
        frozenset(
            {
                CoverageCell("future-bar-minute", D1, PRODUCT, 5),
                CoverageCell("future-bar-minute", D2, PRODUCT, 5),
            }
        )
    ]
    assert first.catalog_calls

    second = WindowFixture(SEMANTIC_SOURCE_V1, close_marker=99.0)
    r2 = _run_admission(second, (D1, D2, D3), cache_dir, tmp_path / "w2")
    assert r2.capability("future-bar-minute").result.manifest["status"] == "success"
    c3 = CoverageCell("future-bar-minute", D3, PRODUCT, 5)
    assert second.bar_calls == [frozenset({c3})]

    window = r2.capability("future-bar-minute").window
    assert (
        window.source
        == SEMANTIC_SOURCE_V1
        == r1.capability("future-bar-minute").result.manifest["source"]
    )
    assert current_contract_binding() is None
    by_day = {}
    for row in window.events():
        by_day.setdefault(str(row["day"])[:10], set()).add(row["close"])
    assert by_day == {D1.isoformat(): {10.0}, D2.isoformat(): {10.0}, D3.isoformat(): {99.0}}
    assert second.providers["window-bars"] is not None

    third = WindowFixture(SEMANTIC_SOURCE_V1, close_marker=123.0)
    r3 = _run_admission(third, (D1, D2, D3), cache_dir, tmp_path / "w3")
    assert r3.capability("future-bar-minute").result.manifest["status"] == "success"
    assert third.bar_calls == [] and third.catalog_calls == []

    changed = WindowFixture("semantic-future-bar-minute-v2", close_marker=50.0)
    r4 = _run_admission(changed, (D1, D2, D3), cache_dir, tmp_path / "w4")
    assert r4.capability("future-bar-minute").result.manifest["status"] == "success"
    assert len(changed.bar_calls) == 1
    assert changed.bar_calls[0] == {
        CoverageCell("future-bar-minute", day, PRODUCT, 5) for day in DAYS
    }
