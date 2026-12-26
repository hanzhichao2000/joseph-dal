import hashlib
import json
from datetime import UTC, date, datetime
from importlib import import_module
from importlib.metadata import EntryPoint
from types import ModuleType, SimpleNamespace

import pytest
from joseph_api import RevisionFile, RevisionRecord

from joseph_dal import CapabilityDeclaration, CoverageCell, discover_batch_providers
from joseph_dal.coverage import CatalogCompleteness, Coverage
from joseph_dal.preflight import GapError
from joseph_dal.universe_filter import DataDemand, preflight_demands

PREV = date(2024, 1, 2)
CUTOFF = datetime(2024, 1, 3, 8, tzinfo=UTC)


class LocalProvider:
    provider_id = "fixture"
    transports = ("file",)
    capabilities = tuple(
        CapabilityDeclaration(
            capability_id=cap, source="fixture", schema_version="1", history_mode="by_date"
        )
        for cap in ("future-contract-catalog", "contract-observation")
    )

    @staticmethod
    def compatible(revision):
        return True

    @staticmethod
    def coverage(revision):
        data = json.loads(revision.read_bytes("data"))
        cells = frozenset(
            CoverageCell(revision.record.capability_id, PREV, symbol) for symbol in data["cells"]
        )
        evidence = (
            tuple(
                CatalogCompleteness(
                    cell,
                    revision.record.revision_id,
                    revision.record.content_digest,
                    datetime.fromisoformat(data["complete_known_at"]),
                )
                for cell in cells
            )
            if data.get("complete", False)
            else ()
        )
        return Coverage(
            "fixture",
            "1",
            cells,
            True,
            complete=data.get("complete", False),
            catalog_completeness=evidence,
        )

    @staticmethod
    def iter_events(revision, capability):
        data = json.loads(revision.read_bytes("data"))
        for row in data["rows"]:
            yield CoverageCell(capability, PREV, row["symbol"]), CUTOFF, row


def publish(root, capability, payload):
    root.mkdir()
    data = json.dumps(payload).encode()
    (root / "data").write_bytes(data)
    files = (RevisionFile(path="data", size=len(data), digest=hashlib.sha256(data).hexdigest()),)
    record = RevisionRecord(
        capability_id=capability,
        schema_version="1",
        source="fixture",
        revision_id=root.name,
        content_digest=RevisionRecord.compute_content_digest(capability, "1", "fixture", files),
        files=files,
    )
    (root / "receipt.json").write_text(record.to_json())
    return root


def test_only_activated_entry_points_are_loaded(monkeypatch):
    seam = import_module("joseph_dal.universe_filter")
    entries = [
        EntryPoint(name="future", value="not_installed:plugin", group=seam.ENTRY_POINT_GROUP)
    ]
    monkeypatch.setattr(seam, "entry_points", lambda **kwargs: entries)
    assert seam.activate_filters([]) == {}
    with pytest.raises(ValueError, match="activat"):
        seam.require_filter({}, "%1")


def test_full_selector_routes_to_activated_plugin():
    seam = import_module("joseph_dal.universe_filter")

    class Plugin:
        selectors = ("%1",)

    plugin = Plugin()
    assert seam.require_filter({"futures": plugin}, "CFFEX.IF%1") is plugin


def test_ambiguous_pattern_and_literal_selector_are_rejected():
    seam = import_module("joseph_dal.universe_filter")

    class Literal:
        selectors = ("%2",)

    class Ranked:
        @staticmethod
        def matches_selector(value):
            return value.endswith(("%1", "%2"))

    with pytest.raises(ValueError, match="activated Universe plugin"):
        seam.require_filter({"literal": Literal(), "ranked": Ranked()}, "Demo%2")


def test_duplicate_selector_ownership_is_rejected(monkeypatch):
    seam = import_module("joseph_dal.universe_filter")

    class Plugin:
        selectors = ("%1",)

    class Entry:
        def __init__(self, name):
            self.name = name

        def load(self):
            return Plugin

    monkeypatch.setattr(seam, "entry_points", lambda **kwargs: [Entry("a"), Entry("b")])
    with pytest.raises(ValueError, match="%1"):
        seam.activate_filters(["a", "b"])


def test_demand_union_preserves_fixed_and_carried_contracts():
    seam = import_module("joseph_dal.universe_filter")
    from datetime import date

    from joseph_dal.coverage import CoverageCell

    day = date(2024, 1, 2)
    cells = {
        CoverageCell("catalog", day, "IF"),
        CoverageCell("bars", day, "IF2401"),
        CoverageCell("bars", day, "IF2312"),
        CoverageCell("settlement", day, "IF2312"),
    }
    demands = [seam.DataDemand(frozenset({cell})) for cell in cells]
    assert seam.union_demands(*demands).items == frozenset(cells)
    with pytest.raises(TypeError):
        seam.DataDemand(frozenset({("catalog", "IF")}))


@pytest.mark.parametrize("second_succeeds", [True, False])
@pytest.mark.parametrize("separate_calls", [True, False])
def test_preflight_preserves_evidence_for_each_capability(
    tmp_path, second_succeeds, separate_calls
):
    day = date(2024, 1, 2)
    catalog_cell = CoverageCell("future-contract-catalog", day, "IF")
    observation_cell = CoverageCell("contract-observation", day, "A")
    catalog = publish(
        tmp_path / "catalog", "future-contract-catalog", {"cells": ["IF"], "rows": []}
    )
    observation = publish(
        tmp_path / "observation",
        "contract-observation",
        {"cells": ["A" if second_succeeds else "B"], "rows": []},
    )
    module = ModuleType("fixture")
    module.DAL_PROVIDERS = {"fixture": LocalProvider}
    providers = discover_batch_providers(
        [module], trusted_local_providers={"fixture": LocalProvider}
    )
    selections = {
        "future-contract-catalog": (["fixture"], {"revisions": (catalog,)}),
        "contract-observation": (["fixture"], {"revisions": (observation,)}),
    }
    work = tmp_path / "work"
    if separate_calls:
        preflight_demands(
            DataDemand(frozenset({catalog_cell})), selections, providers, work_dir=work
        )
    demand = DataDemand(
        frozenset({observation_cell} if separate_calls else {catalog_cell, observation_cell})
    )
    if second_succeeds:
        preflight_demands(demand, selections, providers, work_dir=work)
    else:
        with pytest.raises(GapError):
            preflight_demands(demand, selections, providers, work_dir=work)
    manifests = [json.loads(path.read_text()) for path in work.rglob("manifest.json")]
    expected = {"contract-observation": "success" if second_succeeds else "failure"}
    if separate_calls or second_succeeds:
        expected["future-contract-catalog"] = "success"
    assert {manifest["capability_id"]: manifest["status"] for manifest in manifests} == expected


def test_builtin_futures_activation_rejects_entry_point_collisions(monkeypatch):
    seam = import_module("joseph_dal.universe_filter")

    retired = SimpleNamespace(metadata={"Name": "joseph-dal-universe-futures"})
    other = SimpleNamespace(metadata={"Name": "other-distribution"})

    legacy = EntryPoint(
        name="futures",
        value="joseph_dal_universe_futures:FuturesUniverseFilter",
        group=seam.ENTRY_POINT_GROUP,
    )._for(retired)
    monkeypatch.setattr(seam, "entry_points", lambda **kwargs: [legacy])
    with pytest.raises(ValueError, match="duplicated"):
        seam.activate_filters(["futures"])
    collisions = [
        EntryPoint(name="futures", value="other:plugin", group=seam.ENTRY_POINT_GROUP),
        EntryPoint(
            name="futures",
            value="joseph_dal_universe_futures:FuturesUniverseFilter",
            group=seam.ENTRY_POINT_GROUP,
        )._for(other),
    ]
    for collision in collisions:
        monkeypatch.setattr(
            seam, "entry_points", lambda collision=collision, **kwargs: [legacy, collision]
        )
        with pytest.raises(ValueError, match="duplicated"):
            seam.activate_filters(["futures"])
