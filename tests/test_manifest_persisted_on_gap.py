import json
from datetime import UTC, date, datetime

import pytest

from joseph_dal.batch import _BatchSource, select_preflight
from joseph_dal.coverage import CoverageCell
from joseph_dal.preflight import GapError, SourceSpec, _preflight, preflight
from joseph_dal.row_provider import RowProviderSpec
from joseph_dal.row_registration import register_row_provider
from joseph_dal.schemas import default_registry

DAY1 = date(2024, 1, 2)
DAY2 = date(2024, 1, 3)
STAMP = datetime(2024, 1, 2, 7, 0, tzinfo=UTC)
C1 = CoverageCell("spot-bar", DAY1, "AAA")
C2 = CoverageCell("spot-bar", DAY2, "AAA")


def _row(day):
    return {
        "day": day.isoformat(),
        "symbol": "AAA",
        "timestamp": STAMP,
        "known_at": STAMP,
        "open": 1.0,
        "high": 1.0,
        "low": 1.0,
        "close": 1.0,
        "volume": 5.0,
    }


def _registration(fetch, name="manifest-fixture"):
    spec = RowProviderSpec(
        provider_id=name,
        capability_id="spot-bar",
        fields=("open", "high", "low", "close", "volume"),
        pit_fields=(),
        cell_key=lambda row: CoverageCell(
            "spot-bar", date.fromisoformat(row["day"]), row["symbol"]
        ),
        fetch=fetch,
    )
    return register_row_provider(spec, registry=default_registry())


def test_cell_gap_persists_durable_manifest_and_replay_refuses_it(tmp_path):
    registration = _registration(lambda cells: [_row(DAY1)])
    providers = {registration.provider_id: registration}
    work = tmp_path / "durable-work"
    with pytest.raises(GapError) as caught:
        select_preflight(
            [C1, C2],
            [registration.provider_id],
            providers,
            work_dir=work,
            cache_dir=tmp_path / "cache",
            persist_manifest=True,
        )
    path = work / "manifest.json"
    assert path.is_file()
    manifest = json.loads(path.read_text())
    assert manifest["status"] != "success"
    assert manifest["demand"]
    assert manifest["gaps"]
    assert "source_counters" in manifest and "host_counters" in manifest
    assert caught.value.manifest["status"] == "failure"
    assert json.loads(json.dumps(caught.value.payload))

    provider = registration.provider()
    with pytest.raises(ValueError, match="invalid replay manifest"):
        preflight({C1, C2}, SourceSpec(provider, manifest=manifest), persist_manifest=False)


def test_allow_partial_still_writes_non_complete_durable_manifest(tmp_path):
    registration = _registration(lambda cells: [_row(DAY1)], name="partial-fixture")
    work = tmp_path / "partial-work"
    from hashlib import sha256

    cache = tmp_path / "partial-cache" / f"provider-{sha256(b'partial-fixture').hexdigest()}"
    source = _BatchSource(
        registration,
        registration.capabilities["spot-bar"],
        "local_first",
        work,
        cache,
        on_gap="dispatch",
    )
    result = _preflight(
        {C1, C2},
        SourceSpec(source),
        cache_dir=cache,
        allow_partial=True,
        dispatch_partial=True,
        persist_manifest=True,
    )
    assert result.gaps == {C2}
    assert result.manifest["status"] != "success"
    on_disk = json.loads((work / "manifest.json").read_text())
    assert on_disk["status"] != "success"
    assert on_disk["gaps"]


def test_ephemeral_mode_writes_no_manifest_and_keeps_structured_payload(tmp_path):
    registration = _registration(lambda cells: [_row(DAY1)], name="ephemeral-fixture")
    work = tmp_path / "ephemeral-work"
    with pytest.raises(GapError) as caught:
        select_preflight(
            [C1, C2],
            [registration.provider_id],
            {registration.provider_id: registration},
            work_dir=work,
            cache_dir=tmp_path / "cache",
            persist_manifest=False,
        )
    assert not (work / "manifest.json").exists()
    if work.exists():
        assert not list(work.glob(".preflight-*"))
    assert caught.value.payload["missing_cells"]


def test_ephemeral_mode_on_field_gap_writes_no_manifest(tmp_path):
    def fetch(cells):
        rows = []
        for cell in cells:
            row = _row(cell.day)
            row["close"] = None
            row["missing"] = ["close"]
            rows.append(row)
        return rows

    registration = _registration(fetch, name="ephemeral-field")
    work = tmp_path / "ephemeral-field-work"
    with pytest.raises(GapError) as caught:
        select_preflight(
            [C1],
            [registration.provider_id],
            {registration.provider_id: registration},
            work_dir=work,
            cache_dir=tmp_path / "cache",
            persist_manifest=False,
        )
    assert not (work / "manifest.json").exists()
    assert caught.value.payload["field_gaps"]
