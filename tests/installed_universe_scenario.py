"""Run with the installed wheels from outside the source tree."""

import hashlib
import json
from datetime import UTC, date, datetime
from importlib.metadata import version
from pathlib import Path
from types import ModuleType

from joseph_api import RevisionFile, RevisionRecord

from joseph_dal import CapabilityDeclaration, CoverageCell, discover_batch_providers
from joseph_dal.coverage import CatalogCompleteness, Coverage
from joseph_dal.universe_filter import Resolved, activate_filters, preflight_demands

DAY = date(2024, 1, 3)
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
            if capability == "future-contract-catalog":
                for field in ("listing_date", "maturity_date"):
                    row[field] = date.fromisoformat(row[field])
                row["known_at"] = datetime.fromisoformat(row["known_at"])
                row["field_known_at"] = {
                    k: datetime.fromisoformat(v) for k, v in row["field_known_at"].items()
                }
                cell = CoverageCell(capability, PREV, row["product"])
            else:
                for field in ("open_interest", "volume", "close"):
                    row[field]["known_at"] = datetime.fromisoformat(row[field]["known_at"])
                cell = CoverageCell(capability, PREV, row["symbol"])
            yield cell, CUTOFF, row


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


def main():
    plugin = activate_filters(["futures"])["futures"]
    module = ModuleType("fixture")
    module.DAL_PROVIDERS = {"fixture": LocalProvider}
    providers = discover_batch_providers(
        [module], trusted_local_providers={"fixture": LocalProvider}
    )
    clock = "2024-01-02T00:00:00+00:00"
    row = {
        "symbol": "A",
        "product": "CFFEX.IF",
        "listing_date": "2020-01-01",
        "maturity_date": "2024-02-01",
        "known_at": clock,
        "field_known_at": {
            field: clock for field in ("symbol", "product", "listing_date", "maturity_date")
        },
    }
    catalog_root = publish(
        Path("catalog"),
        "future-contract-catalog",
        {"complete": True, "complete_known_at": clock, "cells": ["CFFEX.IF"], "rows": [row]},
    )
    obs = {
        "symbol": "A",
        "trading_date": PREV.isoformat(),
        **{
            field: {"value": value, "known_at": clock}
            for field, value in (("open_interest", 10), ("volume", 4), ("close", 3))
        },
    }
    obs_root = publish(Path("observation"), "contract-observation", {"cells": ["A"], "rows": [obs]})
    catalog_demand = plugin.expand(["CFFEX.IF%1"], [PREV], {})
    catalog = preflight_demands(
        catalog_demand,
        {"future-contract-catalog": (["fixture"], {"revisions": (catalog_root,)})},
        providers,
        work_dir=Path("work"),
    )["future-contract-catalog"][1]
    observation_demand = plugin.observation_demand(DAY, PREV, catalog, CUTOFF, "CFFEX.IF%1")
    assert observation_demand.items == frozenset({CoverageCell("contract-observation", PREV, "A")})
    observations = preflight_demands(
        observation_demand,
        {"contract-observation": (["fixture"], {"revisions": (obs_root,)})},
        providers,
        work_dir=Path("work"),
    )["contract-observation"][1]
    result = plugin.resolve(
        DAY,
        PREV,
        {"catalog": catalog, "observations": observations, "cutoff": CUTOFF},
        "CFFEX.IF%1",
        "instance",
        {"min_volume": 4},
    )
    assert isinstance(result, Resolved) and result.contract == "A"
    assert (
        result.receipt.plugin_version == version("joseph-dal")
        and len(result.receipt.input_identities) == 2
    )
    assert result.receipt.filters == (("min_volume", "4"),)
    print("installed two-stage universe scenario passed")


if __name__ == "__main__":
    main()
