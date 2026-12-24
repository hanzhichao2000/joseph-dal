import json
from datetime import UTC, date, datetime
from pathlib import Path

import pytest

from joseph_dal.batch import select_preflight
from joseph_dal.coverage import CoverageCell
from joseph_dal.row_provider import RowProviderSpec
from joseph_dal.row_registration import register_row_provider
from joseph_dal.schemas import default_registry

DAY = date(2024, 1, 2)
STAMP = datetime(2024, 1, 2, 7, 0, tzinfo=UTC)
CELL = CoverageCell("spot-bar", DAY, "AAA")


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


def _row():
    return {
        "day": DAY.isoformat(),
        "symbol": "AAA",
        "timestamp": STAMP,
        "known_at": STAMP,
        "open": 1.0,
        "high": 1.0,
        "low": 1.0,
        "close": 1.0,
        "volume": 5.0,
    }


def _tree_snapshot(root: Path):
    receipt = json.loads((root / "receipt.json").read_text())
    names = ["receipt.json", *(item["path"] for item in receipt["files"])]
    return {name: (root / name).read_bytes() for name in names}


def test_explicit_legacy_pin_reports_actual_and_expected_identity_and_touches_nothing(tmp_path):
    legacy_reg = _registration("legacy-source-digest", lambda cells: [_row()])
    cache = tmp_path / "cache"
    seeded = select_preflight(
        [CELL],
        ["identity-prov"],
        {"identity-prov": legacy_reg},
        work_dir=tmp_path / "seed-work",
        cache_dir=cache,
    )[1]
    legacy_root = Path(seeded.manifest["revisions"][0]["root"])
    before = _tree_snapshot(legacy_root)

    def forbidden_fetch(cells):
        raise AssertionError("legacy pin must not trigger live acquisition")

    current_reg = _registration("current-source-digest", forbidden_fetch)
    work = tmp_path / "pin-work"

    with pytest.raises(ValueError) as caught:
        select_preflight(
            [CELL],
            ["identity-prov"],
            {"identity-prov": current_reg},
            work_dir=work,
            revisions=(legacy_root,),
        )
    exc = caught.value
    assert "revision identity mismatch" in str(exc)
    diagnostics = exc.manifest["incompatible_candidates"]
    assert diagnostics
    entry = diagnostics[0]
    assert entry["source"] == "legacy-source-digest"
    assert entry["expected_source"] == current_reg.capabilities["spot-bar"].source
    assert entry["expected_capability_id"] == "spot-bar"
    assert entry["expected_schema_version"] == "1"
    json.dumps(entry)
    json.dumps(exc.manifest)

    on_disk = json.loads((work / "manifest.json").read_text())
    assert on_disk["status"] == "failure"
    assert on_disk["incompatible_candidates"]
    assert on_disk["source_counters"]["attempts"] == 0
    assert on_disk["host_counters"]["dispatch_attempts"] == 0
    assert _tree_snapshot(legacy_root) == before


def test_legacy_schema_version_pin_keeps_schema_error_and_adds_diagnostic(tmp_path):
    from joseph_dal.row_provider import (
        CapabilitySchema,
        SchemaBump,
        SchemaRegistry,
        SchemaVersionRefused,
    )

    def local_reg(schema):
        registry = SchemaRegistry()
        registry.register(schema)
        spec = RowProviderSpec(
            provider_id="schema-pin-prov",
            capability_id="spot-bar",
            fields=("close", "volume"),
            pit_fields=(),
            cell_key=lambda row: CoverageCell(
                "spot-bar", date.fromisoformat(row["day"]), row["symbol"]
            ),
            fetch=lambda cells: [
                {"day": DAY.isoformat(), "symbol": "AAA", "close": 1.0, "volume": 2.0}
            ],
        )
        return register_row_provider(spec, registry=registry)

    old_schema = CapabilitySchema("spot-bar", "1", ("close", "volume"))
    old_reg = local_reg(old_schema)
    pub = tmp_path / "pub"
    pub.mkdir()
    roots = list(old_reg.provider().acquire(frozenset({CELL}), target_dir=pub))
    root = roots[0]

    new_schema = CapabilitySchema(
        "spot-bar", "3", ("close", "volume"), bump=SchemaBump("2", ("close",))
    )
    new_reg = local_reg(new_schema)

    with pytest.raises(SchemaVersionRefused) as caught:
        select_preflight(
            [CELL],
            ["schema-pin-prov"],
            {"schema-pin-prov": new_reg},
            work_dir=tmp_path / "schema-pin-work",
            revisions=(root,),
            persist_manifest=True,
        )
    exc = caught.value
    diagnostic = exc.__dict__["diagnostic"]
    assert diagnostic["schema_version"] == "1"
    assert diagnostic["expected_schema_version"] == "3"
    assert diagnostic["source"] == new_reg.capabilities["spot-bar"].source
    assert exc.manifest["incompatible_candidates"]
    assert (tmp_path / "schema-pin-work" / "manifest.json").is_file()
    json.dumps(exc.manifest)
