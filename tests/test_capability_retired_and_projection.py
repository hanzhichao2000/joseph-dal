"""Retired capability vocabulary and per-target derived session day projection tests."""

from __future__ import annotations

import json
from datetime import UTC, date, datetime
from hashlib import sha256
from pathlib import Path
from types import ModuleType
from typing import Any

import pytest
from joseph_api import RevisionFile, RevisionRecord

from joseph_dal import (
    RETIRED_CAPABILITY_IDS,
    AdmissionContext,
    AdmissionError,
    AdmissionRequest,
    CoverageCell,
    admit_capabilities,
    capability_descriptor,
    capability_descriptor_for_receipt,
    default_capability_registry,
    resolve_capability_id,
    validate_admission_config,
    validate_capability_id,
    validate_capability_keys,
)
from joseph_dal.batch import discover_batch_providers
from joseph_dal.capability_ids import RETIRED_CAPABILITY_IDS as IDS
from joseph_dal.coverage import Coverage
from joseph_dal.protocols import CapabilityDeclaration

DAY = date(2024, 1, 2)
NEXT = date(2024, 1, 3)


def _revision(root: Path, events: list[tuple[CoverageCell, datetime, dict[str, Any]]]) -> Path:
    root.mkdir(parents=True)
    capability = events[0][0].capability_id
    payload = json.dumps(
        [
            {
                "cell": {
                    "capability_id": cell.capability_id,
                    "day": cell.day.isoformat() if cell.day else None,
                    "symbol": cell.symbol,
                },
                "timestamp": stamp.isoformat(),
                "row": row,
            }
            for cell, stamp, row in events
        ]
    ).encode()
    (root / "data").write_bytes(payload)
    files = (RevisionFile(path="data", size=len(payload), digest=sha256(payload).hexdigest()),)
    record = RevisionRecord(
        capability_id=capability,
        schema_version="1",
        source="fixture",
        revision_id="r1",
        content_digest=RevisionRecord.compute_content_digest(capability, "1", "fixture", files),
        files=files,
    )
    (root / "receipt.json").write_text(record.to_json())
    return root


def _provider(capability: str, events: list[tuple[CoverageCell, datetime, dict[str, Any]]]) -> Any:
    cells = frozenset(cell for cell, _, _ in events)
    declaration = CapabilityDeclaration(
        capability_id=capability,
        schema_version="1",
        source="fixture",
        history_mode="by_date",
    )

    class Provider:
        provider_id = "catalog"
        source = "fixture"
        transports = ("file",)
        receipt_name = "receipt.json"
        capabilities = (declaration,)
        supported_intervals = (1, 5)

        @staticmethod
        def compatible(revision: Any) -> bool:
            return (revision.record.source, revision.record.capability_id) == (
                "fixture",
                capability,
            )

        @staticmethod
        def coverage(revision: Any) -> Coverage:
            return Coverage("fixture", revision.record.schema_version, cells, True)

        @staticmethod
        def closed_week_before() -> date:
            return date(2100, 1, 1)

        @staticmethod
        def closed_week_before_for_revision(revision: Any) -> date:
            return date(2100, 1, 1)

        @staticmethod
        def iter_events(revision: Any, requested: str) -> Any:
            for entry in json.loads(revision.read_bytes("data")):
                raw = entry["cell"]
                yield (
                    CoverageCell(
                        raw["capability_id"],
                        date.fromisoformat(raw["day"]) if raw.get("day") else None,
                        raw.get("symbol"),
                    ),
                    datetime.fromisoformat(entry["timestamp"]),
                    entry["row"],
                )

        @staticmethod
        def admit_schema_version(version: str) -> None:
            if version != "1":
                raise ValueError("unsupported schema version")

        def acquire(self, demand: frozenset[CoverageCell], *, target_dir: Path) -> Any:
            raise ValueError("fixture cannot acquire")

    module = ModuleType("capability_projection_fixture")
    vars(module)["DAL_PROVIDERS"] = {"catalog": Provider}
    return discover_batch_providers([module])["catalog"]


def test_retired_capability_vocabulary_is_exported_and_rejected() -> None:
    assert RETIRED_CAPABILITY_IDS == frozenset(
        {"futures_bars", "research-decision-clock", "research-futures-day"}
    )
    assert IDS is RETIRED_CAPABILITY_IDS
    for value in sorted(RETIRED_CAPABILITY_IDS):
        message = f"retired capability {value!r} is unsupported"
        calls = (
            lambda value=value: validate_capability_id(value),
            lambda value=value: resolve_capability_id(value),
            lambda value=value: capability_descriptor(value),
            lambda value=value: capability_descriptor_for_receipt(value),
            lambda value=value: validate_capability_keys({value: "config"}),
            lambda value=value: validate_admission_config(sources={value: ["provider"]}),
            lambda value=value: default_capability_registry(declared={value: None}),
        )
        for call in calls:
            with pytest.raises(ValueError) as exc:
                call()
            assert message in str(exc.value)
            assert "; use" not in str(exc.value)
    for call in (
        lambda: validate_capability_id("never-declared-capability"),
        lambda: capability_descriptor("never-declared-capability"),
        lambda: validate_capability_keys({"never-declared-capability": None}),
        lambda: validate_admission_config(revisions={"never-declared-capability": "revision"}),
    ):
        with pytest.raises(ValueError) as exc:
            call()
        assert str(exc.value) == "unknown capability 'never-declared-capability'"
        assert "use" not in str(exc.value)


def test_derived_session_days_restricts_only_named_projection_target(
    tmp_path: Path,
) -> None:
    catalog = "future-contract-catalog"
    observation = "contract-observation"
    future = "future-bar"
    events = []
    for day in (DAY, NEXT):
        events.append(
            (
                CoverageCell(catalog, day, "CFFEX.IF"),
                datetime.combine(day, datetime.min.time(), UTC),
                {
                    "day": day.isoformat(),
                    "symbol": "CFFEX.IF2502",
                    "product": "CFFEX.IF",
                    "listing_date": "2024-01-01",
                    "maturity_date": "2025-02-21",
                },
            )
        )
    provider = _provider(catalog, events)
    root = _revision(tmp_path / "catalog", events)
    demand = {cell for cell, _, _ in events}

    def admit(context: AdmissionContext, name: str) -> Any:
        return admit_capabilities(
            AdmissionRequest(
                demands={catalog: demand},
                sources={catalog: ["catalog"]},
                providers={"catalog": provider},
                work_dir=tmp_path / name,
                base_dir=tmp_path,
                revisions={catalog: [root]},
                context=context,
            )
        )

    observation_cells = {CoverageCell(observation, day, "CFFEX.IF2502") for day in (DAY, NEXT)}
    mixed = admit(
        AdmissionContext(
            project_catalog_to_observation=True,
            project_catalog_to_future_bar=True,
            session_days=frozenset({DAY, NEXT}),
            derived_session_days={future: frozenset({DAY})},
        ),
        "mixed",
    )
    assert mixed.derived_demands == {
        observation: frozenset(observation_cells),
        future: frozenset({CoverageCell(future, DAY, "CFFEX.IF2502")}),
    }
    default = admit(
        AdmissionContext(
            project_catalog_to_observation=True,
            project_catalog_to_future_bar=True,
            session_days=frozenset({DAY}),
        ),
        "default",
    )
    assert default.derived_demands == {
        observation: frozenset({CoverageCell(observation, DAY, "CFFEX.IF2502")}),
        future: frozenset({CoverageCell(future, DAY, "CFFEX.IF2502")}),
    }
    empty_mapping = admit(
        AdmissionContext(
            project_catalog_to_observation=True,
            project_catalog_to_future_bar=True,
            session_days=frozenset({NEXT}),
            derived_session_days={},
        ),
        "empty-mapping",
    )
    assert empty_mapping.derived_demands == {
        observation: frozenset({CoverageCell(observation, NEXT, "CFFEX.IF2502")}),
        future: frozenset({CoverageCell(future, NEXT, "CFFEX.IF2502")}),
    }
    observation_only = admit(
        AdmissionContext(
            project_catalog_to_observation=True,
            project_catalog_to_future_bar=True,
            derived_session_days={observation: frozenset({DAY})},
        ),
        "observation-only",
    )
    assert observation_only.derived_demands == {
        observation: frozenset({CoverageCell(observation, DAY, "CFFEX.IF2502")}),
        future: frozenset({CoverageCell(future, day, "CFFEX.IF2502") for day in (DAY, NEXT)}),
    }


def test_derived_session_days_validates_targets_and_dates() -> None:
    with pytest.raises(
        AdmissionError,
        match="derived_session_days target 'spot-bar' is not a declared derived target",
    ):
        AdmissionContext(derived_session_days={"spot-bar": frozenset({DAY})})
    with pytest.raises(AdmissionError, match="derived_session_days must contain dates"):
        AdmissionContext(derived_session_days={"contract-observation": {"2024-01-02"}})
    with pytest.raises(AdmissionError, match="derived_session_days must be a mapping"):
        AdmissionContext(derived_session_days=[("contract-observation", frozenset({DAY}))])
    with pytest.raises(AdmissionError, match="retired capability 'futures_bars' is unsupported"):
        AdmissionContext(derived_session_days={"futures_bars": frozenset({DAY})})
