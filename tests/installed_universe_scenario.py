"""Run with the installed wheels from outside the source tree."""

import hashlib
import json
from dataclasses import replace
from datetime import UTC, date, datetime
from pathlib import Path

from joseph_api import RevisionFile, RevisionRecord

from joseph_dal import CoverageCell
from joseph_dal.row_provider import RowProviderSpec
from joseph_dal.row_registration import register_row_provider
from joseph_dal.schemas import default_registry
from joseph_dal.universe_filter import activate_filters, preflight_demands

DAY = date(2024, 1, 3)
PREV = date(2024, 1, 2)
CUTOFF = datetime(2024, 1, 3, 8, tzinfo=UTC)
CLOCK = "2024-01-02T00:00:00+00:00"
CELL = CoverageCell("future-contract-catalog", PREV, "CFFEX.IF")
PART_PATH = "partitions/2024-01.parquet"


def publish(root, schema, row):
    root.mkdir(parents=True)
    part_bytes = json.dumps([row]).encode()
    fields_bytes = json.dumps(list(schema.fields)).encode()
    complete_bytes = json.dumps([[PREV.isoformat(), "CFFEX.IF", CLOCK]]).encode()
    manifest = {
        "format_version": 2,
        "partitions": [
            {
                "start": PREV.isoformat(),
                "end": PREV.isoformat(),
                "path": PART_PATH,
                "digest": hashlib.sha256(part_bytes).hexdigest(),
                "cells": [[PREV.isoformat(), "CFFEX.IF"]],
            }
        ],
        "auxiliary_files": ["row-fields.json", "catalog-completeness.json"],
    }
    manifest_bytes = json.dumps(manifest, sort_keys=True).encode()
    payloads = {
        "partitions.json": manifest_bytes,
        PART_PATH: part_bytes,
        "row-fields.json": fields_bytes,
        "catalog-completeness.json": complete_bytes,
    }
    files = []
    for rel, payload in payloads.items():
        target = root / rel
        target.parent.mkdir(parents=True, exist_ok=True)
        target.write_bytes(payload)
        files.append(
            RevisionFile(path=rel, size=len(payload), digest=hashlib.sha256(payload).hexdigest())
        )
    record = RevisionRecord(
        capability_id=schema.capability_id,
        schema_version=schema.schema_version,
        source="fixture",
        revision_id=root.name,
        content_digest=RevisionRecord.compute_content_digest(
            schema.capability_id, schema.schema_version, "fixture", tuple(files)
        ),
        files=tuple(files),
    )
    (root / "receipt.json").write_text(record.to_json())
    return root


def main():
    registry = default_registry()
    schema = registry.for_capability("future-contract-catalog")
    row = {
        "symbol": "CFFEX.IF2401",
        "product": "CFFEX.IF",
        "day": PREV.isoformat(),
        "listing_date": "2023-11-01",
        "maturity_date": "2024-02-01",
        "multiplier": 300.0,
        "tick_size": 0.2,
        "timestamp": CLOCK,
        "known_at": CLOCK,
        "field_known_at": dict.fromkeys(("symbol", *schema.fields), CLOCK),
    }
    spec = RowProviderSpec(
        provider_id="fixture",
        capability_id="future-contract-catalog",
        fields=schema.fields,
        pit_fields=schema.pit_fields,
        cell_key=lambda item: CELL,
        fetch=lambda cells: [row],
        transports=("file",),
    )
    base = register_row_provider(spec, registry=registry)

    class FixtureProvider(base.provider):
        """Decode JSON fixture partition bytes so clean installs need no pyarrow."""

        @staticmethod
        def iter_events(revision, capability):
            for stored in json.loads(revision.read_bytes(PART_PATH)):
                yield (
                    CoverageCell(capability, date.fromisoformat(stored["day"]), stored["product"]),
                    datetime.fromisoformat(stored["timestamp"]),
                    {
                        **stored,
                        "day": date.fromisoformat(stored["day"]),
                        "listing_date": date.fromisoformat(stored["listing_date"]),
                        "maturity_date": date.fromisoformat(stored["maturity_date"]),
                        "timestamp": datetime.fromisoformat(stored["timestamp"]),
                        "known_at": datetime.fromisoformat(stored["known_at"]),
                        "field_known_at": {
                            key: datetime.fromisoformat(value)
                            for key, value in stored["field_known_at"].items()
                        },
                    },
                )

        @staticmethod
        def iter_events_scoped(revision, capability, *, cells):
            for cell, stamp, item in FixtureProvider.iter_events(revision, capability):
                if cell in cells:
                    yield cell, stamp, item

    registration = replace(base, provider=FixtureProvider)
    catalog_root = publish(Path("catalog"), schema, row)
    plugin = activate_filters(["futures"])["futures"]
    catalog_demand = plugin.expand(["CFFEX.IF%1"], [PREV], {})
    catalog = preflight_demands(
        catalog_demand,
        {"future-contract-catalog": (["fixture"], {"revisions": (catalog_root,)})},
        {registration.provider_id: registration},
        work_dir=Path("work"),
    )["future-contract-catalog"][1]
    observation_demand = plugin.observation_demand(DAY, PREV, catalog, CUTOFF, "CFFEX.IF%1")
    assert observation_demand.items == frozenset({CoverageCell("future-bar", PREV, "CFFEX.IF2401")})
    print("installed v2 catalog universe scenario passed")


if __name__ == "__main__":
    main()
