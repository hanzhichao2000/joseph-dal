from __future__ import annotations

from datetime import date
from hashlib import sha256
from pathlib import Path

import pytest

from joseph_dal.batch import _BatchSource
from joseph_dal.coverage import CoverageCell
from joseph_dal.preflight import GapError, SourceSpec, _preflight, preflight
from joseph_dal.row_provider import RowProviderSpec
from joseph_dal.row_registration import register_row_provider
from joseph_dal.schemas import capability_descriptor, default_registry

DAY = date(2024, 1, 2)
FUTURE = "future-bar-minute"
SPOT = "spot-bar-minute"


def _registration(cap: str, calls: list[int]):
    def fetch(cells):
        interval = next(iter(cells)).interval
        calls.append(interval)
        return [
            {
                "day": DAY.isoformat(),
                "symbol": "X",
                "interval": interval,
                "close": 5.0,
                "known_at": "2024-01-02T07:00:00+00:00",
            }
        ]

    spec = RowProviderSpec(
        provider_id="fixture",
        capability_id=cap,
        fields=("close",),
        pit_fields=("close",),
        cell_key=lambda row: CoverageCell(
            cap, date.fromisoformat(row["day"]), row["symbol"], row["interval"]
        ),
        fetch=fetch,
        supported_intervals=(1, 3, 5),
    )
    return register_row_provider(spec, registry=default_registry())


def _cell(cap: str, interval: int) -> CoverageCell:
    return CoverageCell(cap, DAY, "X", interval)


def test_registry_declares_one_minute_next_to_framework_interval() -> None:
    rule = capability_descriptor(FUTURE).interval_rule
    assert rule.minute_interval == 5
    assert rule.additional_intervals == (1,)
    assert rule.legacy_implied_intervals == {"contract-bars-5m": 5}
    assert capability_descriptor(FUTURE).validate_interval(FUTURE, 1) == 1
    assert capability_descriptor(FUTURE).validate_interval(FUTURE, 5) == 5
    with pytest.raises(ValueError, match="unsupported minute interval.*3"):
        capability_descriptor(FUTURE).interval_rule.reject_undeclared(FUTURE, (3,))


def test_one_minute_admitted_on_pinned_cached_and_manifest_paths(tmp_path: Path) -> None:
    calls: list[int] = []
    registration = _registration(FUTURE, calls)
    cache = tmp_path / ("provider-" + sha256(b"fixture").hexdigest())
    cache.mkdir()
    source = _BatchSource(
        registration, registration.capabilities[FUTURE], "local_first", tmp_path, cache
    )
    one = _cell(FUTURE, 1)
    cached = _preflight({one}, source, cache_dir=cache, persist_manifest=False)
    assert not cached.gaps and calls == [1]
    replay = preflight({one}, SourceSpec(source, manifest=cached.manifest), persist_manifest=False)
    assert not replay.gaps and replay.manifest["demand"][0]["interval"] == 1

    data = tmp_path / "data"
    data.mkdir()
    provider = registration.provider
    provider.on_gap = "reject"
    (root,) = provider().acquire(frozenset({one}), target_dir=data)
    pinned = preflight({one}, SourceSpec(provider, revisions=(root,)), persist_manifest=False)
    assert not pinned.gaps
    assert pinned.manifest["revisions"][0]["record"]["capability_id"] == FUTURE


def test_undeclared_interval_rejected_before_fetch(tmp_path: Path) -> None:
    calls: list[int] = []
    registration = _registration(FUTURE, calls)
    with pytest.raises(ValueError, match="unsupported minute interval.*3"):
        preflight({_cell(FUTURE, 3)}, SourceSpec(registration.provider), persist_manifest=False)
    assert calls == []


def test_interval_differs_from_revision_names_conflict(tmp_path: Path) -> None:
    registration = _registration(FUTURE, [])
    provider = registration.provider
    provider.on_gap = "reject"
    (tmp_path / "data").mkdir()
    (root,) = provider().acquire(frozenset({_cell(FUTURE, 5)}), target_dir=tmp_path / "data")
    with pytest.raises(GapError) as conflict:
        preflight(
            {_cell(FUTURE, 1)}, SourceSpec(provider, revisions=(root,)), persist_manifest=False
        )
    assert FUTURE in str(conflict.value) and "interval=1" in str(conflict.value)


def test_five_minute_and_index_minute_unchanged(tmp_path: Path) -> None:
    future_calls: list[int] = []
    future = _registration(FUTURE, future_calls)
    (tmp_path / "f").mkdir()
    (root,) = future.provider().acquire(frozenset({_cell(FUTURE, 5)}), target_dir=tmp_path / "f")
    result = preflight(
        {_cell(FUTURE, 5)}, SourceSpec(future.provider, revisions=(root,)), persist_manifest=False
    )
    assert not result.gaps and future_calls == [5]

    spot_rule = capability_descriptor(SPOT).interval_rule
    assert spot_rule.additional_intervals == ()
    assert capability_descriptor(SPOT).minute_interval == 5
    assert capability_descriptor(SPOT).legacy_minute_intervals == {"index-bars-5m": 5}
    spot = _registration(SPOT, [])
    spot_rule.reject_undeclared(SPOT, (5,))
    assert spot.provider.row_spec.supported_intervals == (1, 3, 5)
