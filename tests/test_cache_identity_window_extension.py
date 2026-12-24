from datetime import UTC, date, datetime
from typing import Any

from joseph_dal import (
    AdmissionContext,
    AdmissionRequest,
    CoverageCell,
    admit_capabilities,
    current_contract_binding,
)
from joseph_dal.row_provider import RowProviderSpec
from joseph_dal.row_registration import register_row_provider
from joseph_dal.schemas import CONTRACT_CATALOG, default_registry

D1 = date(2024, 1, 2)
D2 = date(2024, 1, 3)
D3 = date(2024, 1, 4)
DAYS = (D1, D2, D3)
PRODUCT = "CFFEX.IF"
CONTRACTS = ("CFFEX.IF2401", "CFFEX.IF2402")
SEMANTIC_SOURCE_V1 = "semantic-future-bar-v1"

BAR_FIELDS = (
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
            return [
                {
                    "day": cell.day.isoformat(),
                    "product": cell.symbol,
                    "symbol": contract,
                    "listing_date": "2023-12-01",
                    "maturity_date": "2024-06-21",
                    "timestamp": datetime(2024, 1, 1, 7, 0, tzinfo=UTC),
                    "known_at": datetime(2024, 1, 1, 7, 0, tzinfo=UTC),
                }
                for cell in cells
                for contract in CONTRACTS
            ]

        cat_spec = RowProviderSpec(
            provider_id="window-cat",
            capability_id="future-contract-catalog",
            fields=CONTRACT_CATALOG.fields,
            pit_fields=(),
            cell_key=lambda row: CoverageCell(
                "future-contract-catalog",
                date.fromisoformat(row["day"]),
                row["product"],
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
                            "timestamp": datetime(2024, 1, 1, 7, 0, tzinfo=UTC),
                            "known_at": datetime(2024, 1, 1, 7, 0, tzinfo=UTC),
                            "open": marker,
                            "high": marker + 1.0,
                            "low": marker - 1.0,
                            "close": marker,
                            "volume": 12.0,
                            "open_interest": 50.0,
                            "settle": marker,
                            "amount": 1000.0,
                            "amount_basis": "vendor_reported",
                        }
                    )
            return rows

        bar_spec = RowProviderSpec(
            provider_id="window-bars",
            capability_id="future-bar",
            fields=BAR_FIELDS,
            pit_fields=(),
            source_identity=self.source_identity,
            cell_key=lambda row: CoverageCell(
                "future-bar", date.fromisoformat(row["day"]), row["product"]
            ),
            fetch=bar_fetch,
        )
        self.providers[bar_spec.provider_id] = register_row_provider(
            bar_spec, registry=default_registry()
        )


def _run_admission(fixture: WindowFixture, days, cache_dir, work_dir):
    cells = {CoverageCell("future-bar", day, PRODUCT) for day in days}
    return admit_capabilities(
        AdmissionRequest(
            demands={"future-bar": cells},
            sources={
                "future-bar": ["window-bars"],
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
    assert r1.capability("future-bar").result.manifest["status"] == "success"
    assert first.bar_calls == [
        frozenset(
            {CoverageCell("future-bar", D1, PRODUCT), CoverageCell("future-bar", D2, PRODUCT)}
        )
    ]
    assert first.catalog_calls  # catalog resolved separately for binding

    # Second process-like fixture: identical semantic source/schema identity, window +1 day.
    second = WindowFixture(SEMANTIC_SOURCE_V1, close_marker=99.0)
    r2 = _run_admission(second, (D1, D2, D3), cache_dir, tmp_path / "w2")
    assert r2.capability("future-bar").result.manifest["status"] == "success"
    c3 = CoverageCell("future-bar", D3, PRODUCT)
    assert second.bar_calls == [frozenset({c3})]

    window = r2.capability("future-bar").window
    assert (
        window.source == SEMANTIC_SOURCE_V1 == r1.capability("future-bar").result.manifest["source"]
    )
    assert current_contract_binding() is None
    by_day = {}
    for row in window.events():
        by_day.setdefault(str(row["day"])[:10], set()).add(row["close"])
    # Overlapping days kept run-1 rows from cache; only day 3 was fetched in run 2.
    assert by_day == {
        D1.isoformat(): {10.0},
        D2.isoformat(): {10.0},
        D3.isoformat(): {99.0},
    }
    assert second.providers["window-bars"] is not None

    # Warm rerun of the extended window performs zero fetches.
    third = WindowFixture(SEMANTIC_SOURCE_V1, close_marker=123.0)
    r3 = _run_admission(third, (D1, D2, D3), cache_dir, tmp_path / "w3")
    assert r3.capability("future-bar").result.manifest["status"] == "success"
    assert third.bar_calls == [] and third.catalog_calls == []

    # Semantic identity version change still misses under warm identity rules.
    changed = WindowFixture("semantic-future-bar-v2", close_marker=50.0)
    r4 = _run_admission(changed, (D1, D2, D3), cache_dir, tmp_path / "w4")
    assert r4.capability("future-bar").result.manifest["status"] == "success"
    assert len(changed.bar_calls) == 1
    assert changed.bar_calls[0] == {CoverageCell("future-bar", day, PRODUCT) for day in DAYS}
