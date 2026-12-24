from datetime import UTC, date, datetime

import pytest

from joseph_dal.batch import select_preflight
from joseph_dal.coverage import CoverageCell
from joseph_dal.preflight import GapError
from joseph_dal.row_provider import RowProviderSpec
from joseph_dal.row_registration import register_row_provider
from joseph_dal.schemas import default_registry

DAY1 = date(2024, 1, 2)
DAY2 = date(2024, 1, 3)
STAMP = datetime(2024, 1, 2, 7, 0, tzinfo=UTC)
C1 = CoverageCell("spot-bar", DAY1, "AAA")
C2 = CoverageCell("spot-bar", DAY2, "AAA")


def _row(day, *, weak=False):
    row = {
        "day": day.isoformat(),
        "symbol": "AAA",
        "timestamp": STAMP,
        "known_at": STAMP,
        "open": 10.0,
        "high": 10.0,
        "low": 10.0,
        "close": None if weak else 10.0,
        "volume": 5.0,
    }
    if weak:
        row["missing"] = ["close"]
    return row


def test_strong_demand_over_weak_cache_requeries_only_weak_cell_and_warms(tmp_path):
    mode = {"always_weak": True}
    calls = []

    def fetch(cells):
        calls.append(frozenset(cells))
        return [_row(cell.day, weak=(mode["always_weak"] and cell.day == DAY1)) for cell in cells]

    spec = RowProviderSpec(
        provider_id="preseeded-weak",
        capability_id="spot-bar",
        fields=("open", "high", "low", "close", "volume"),
        pit_fields=(),
        cell_key=lambda row: CoverageCell(
            "spot-bar", date.fromisoformat(row["day"]), row["symbol"]
        ),
        fetch=fetch,
    )
    registration = register_row_provider(spec, registry=default_registry())
    providers = {spec.provider_id: registration}
    cache = tmp_path / "cache"

    # Cold attempts fail while rows stay weak, leaving weak revision bytes in the cache namespace.
    with pytest.raises(GapError):
        select_preflight(
            [C1, C2],
            [spec.provider_id],
            providers,
            work_dir=tmp_path / "seed",
            cache_dir=cache,
        )
    weak_calls = len(calls)
    assert weak_calls >= 1

    mode["always_weak"] = False
    calls.clear()
    result = select_preflight(
        [C1, C2],
        [spec.provider_id],
        providers,
        work_dir=tmp_path / "strong",
        cache_dir=cache,
        persist_manifest=False,
    )[1]
    assert result.manifest["status"] == "success"
    assert calls == [frozenset({C1})]
    scopes = {row["record"]["revision_id"]: row["scope"] for row in result.manifest["revisions"]}
    covered = sum(len(v) for v in scopes.values())
    assert covered == 2 and len(scopes) == 2

    calls.clear()

    def forbidden(cells):
        raise AssertionError("warm read must not refetch")

    spec2 = RowProviderSpec(
        provider_id=spec.provider_id,
        capability_id="spot-bar",
        fields=spec.fields,
        pit_fields=(),
        cell_key=spec.cell_key,
        fetch=forbidden,
    )
    registration2 = register_row_provider(spec2, registry=default_registry())
    warm = select_preflight(
        [C1, C2],
        [spec2.provider_id],
        {spec2.provider_id: registration2},
        work_dir=tmp_path / "warm",
        cache_dir=cache,
        persist_manifest=False,
    )[1]
    assert warm.manifest["status"] == "success"
    assert warm.manifest["source_counters"]["attempts"] == 0
    assert len(warm.revisions) == 2
    assert sum(len(item.scope) for item in warm.revisions) == 2


def test_weak_cache_under_reject_policy_fetches_nothing_and_reports_field_gaps(tmp_path):
    seed_calls = []

    def fetch(cells):
        seed_calls.append(cells)
        return [_row(cell.day, weak=True) for cell in cells]

    spec = RowProviderSpec(
        provider_id="reject-weak",
        capability_id="spot-bar",
        fields=("open", "high", "low", "close", "volume"),
        pit_fields=(),
        cell_key=lambda row: CoverageCell(
            "spot-bar", date.fromisoformat(row["day"]), row["symbol"]
        ),
        fetch=fetch,
    )
    registration = register_row_provider(spec, registry=default_registry())
    providers = {spec.provider_id: registration}
    cache = tmp_path / "cache-reject"
    with pytest.raises(GapError):
        select_preflight(
            [C1], [spec.provider_id], providers, work_dir=tmp_path / "seed", cache_dir=cache
        )

    seed_calls.clear()
    from joseph_dal.batch import _BatchSource
    from joseph_dal.preflight import SourceSpec, _preflight

    source = _BatchSource(
        registration,
        registration.capabilities["spot-bar"],
        "local_first",
        tmp_path / "reject-work",
        tmp_path / "reject-target",
        on_gap="reject",
    )
    ns = next(cache.glob("provider-*"))
    with pytest.raises(GapError) as caught:
        _preflight({C1}, SourceSpec(source), cache_dir=ns, persist_manifest=False)
    assert seed_calls == []
    assert caught.value.gaps == {C1}
    assert caught.value.payload["field_gaps"]
    assert caught.value.payload["source_counters"]["attempts"] == 0
