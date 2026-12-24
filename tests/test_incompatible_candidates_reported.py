import json
from datetime import UTC, date, datetime
from pathlib import Path

import pytest

from joseph_dal.batch import _BatchSource, select_preflight
from joseph_dal.coverage import CoverageCell
from joseph_dal.preflight import GapError, SourceSpec, _preflight
from joseph_dal.row_provider import RowProviderSpec
from joseph_dal.row_registration import register_row_provider
from joseph_dal.schemas import default_registry

DAY = date(2024, 1, 2)
STAMP = datetime(2024, 1, 2, 7, 0, tzinfo=UTC)
CELL = CoverageCell("spot-bar", DAY, "AAA")


def _row(close=1.0):
    return {
        "day": DAY.isoformat(),
        "symbol": "AAA",
        "timestamp": STAMP,
        "known_at": STAMP,
        "open": close,
        "high": close,
        "low": close,
        "close": close,
        "volume": 5.0,
    }


def _registration(source_identity: str, fetch):
    spec = RowProviderSpec(
        provider_id="identity-prov",
        capability_id="spot-bar",
        fields=("open", "high", "low", "close", "volume"),
        pit_fields=(),
        cell_key=lambda row: CoverageCell(
            "spot-bar", date.fromisoformat(row["day"]), row["symbol"]
        ),
        fetch=fetch,
        source_identity=source_identity,
    )
    return register_row_provider(spec, registry=default_registry())


def _snapshot(root: Path):
    receipt = json.loads((root / "receipt.json").read_text())
    names = ["receipt.json", *(item["path"] for item in receipt["files"])]
    return {name: (root / name).read_bytes() for name in names}


def _seed_legacy_cache(tmp_path):
    legacy_calls = []
    legacy_reg = _registration(
        "legacy-source-digest", lambda cells: legacy_calls.append(cells) or [_row()]
    )
    cache = tmp_path / "cache"
    select_preflight(
        [CELL],
        ["identity-prov"],
        {"identity-prov": legacy_reg},
        work_dir=tmp_path / "legacy-work",
        cache_dir=cache,
    )
    assert len(legacy_calls) == 1
    ns = next(cache.glob("provider-*"))
    legacy_roots = [p for p in ns.iterdir() if p.is_dir() and not p.name.startswith(".")]
    assert len(legacy_roots) == 1
    return cache, ns, legacy_roots[0]


def test_cold_upgrade_dispatches_only_under_current_identity_and_reports_legacy(tmp_path):
    cache, _ns, legacy_root = _seed_legacy_cache(tmp_path)
    before = _snapshot(legacy_root)

    current_calls = []

    def current_fetch(cells):
        current_calls.append(cells)
        return [_row(close=2.0) for _ in cells]

    current_reg = _registration("current-source-digest", current_fetch)
    current_source = current_reg.capabilities["spot-bar"].source
    work = tmp_path / "upgrade-work"

    result = select_preflight(
        [CELL],
        ["identity-prov"],
        {"identity-prov": current_reg},
        work_dir=work,
        cache_dir=cache,
    )[1]
    assert result.manifest["status"] == "success"
    assert current_calls == [frozenset({CELL})]
    entries = result.manifest["incompatible_candidates"]
    assert any(
        entry["source"] == "legacy-source-digest" and entry["expected_source"] == current_source
        for entry in entries
    )
    for row in result.manifest["revisions"]:
        assert row["record"]["source"] == current_source

    persisted = json.loads((work / "manifest.json").read_text())
    assert persisted["incompatible_candidates"]

    # Legacy files were neither merged, retired nor rewritten.
    assert _snapshot(legacy_root) == before

    # Next run is warm on the canonical identity and performs zero fetches.
    current_calls.clear()
    warm = select_preflight(
        [CELL],
        ["identity-prov"],
        {"identity-prov": current_reg},
        work_dir=tmp_path / "warm-work",
        cache_dir=cache,
        persist_manifest=False,
    )[1]
    assert warm.manifest["status"] == "success"
    assert current_calls == []
    assert warm.manifest["source_counters"]["attempts"] == 0


def test_reject_and_strict_local_policies_report_without_fetching_or_modifying(tmp_path):
    _cache, ns, legacy_root = _seed_legacy_cache(tmp_path)
    before = _snapshot(legacy_root)
    calls = []

    def current_fetch(cells):
        calls.append(cells)
        return [_row(close=2.0) for _ in cells]

    current_reg = _registration("current-source-digest", current_fetch)
    current_source = current_reg.capabilities["spot-bar"].source

    source = _BatchSource(
        current_reg,
        current_reg.capabilities["spot-bar"],
        "local_first",
        tmp_path / "reject-work",
        tmp_path / "reject-target",
        on_gap="reject",
    )
    with pytest.raises(GapError) as caught:
        _preflight(
            {CELL},
            SourceSpec(source),
            cache_dir=ns,
            persist_manifest=False,
        )
    exc = caught.value
    assert calls == []
    assert exc.payload["incompatible_candidates"]
    assert any(
        entry["source"] == "legacy-source-digest" and entry["expected_source"] == current_source
        for entry in exc.payload["incompatible_candidates"]
    )
    assert exc.manifest["incompatible_candidates"]
    assert exc.payload["source_counters"]["attempts"] == 0

    with pytest.raises(ValueError) as strict_caught:
        select_preflight(
            [CELL],
            ["identity-prov"],
            {"identity-prov": current_reg},
            work_dir=tmp_path / "strict-pin-work",
            revisions=(legacy_root,),
            read_policy="strict_local",
        )
    assert calls == []
    assert _snapshot(legacy_root) == before
    assert strict_caught.value.manifest["incompatible_candidates"]
