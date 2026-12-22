from datetime import UTC, date, datetime
from pathlib import Path

import joseph_dal_cnequity as cne
import pyarrow as pa
import pyarrow.parquet as pq
import pytest
from joseph_api import RevisionFile, RevisionRecord
from joseph_dal_cnequity.index_constituents import read_published_index_constituents

from joseph_dal import discover_batch_providers
from joseph_dal.exceptions import ProviderDiscoveryError
from joseph_dal.index_constituents import (
    IndexConstituentCoordinate,
    IndexDirectory,
    IndexMapping,
    read_index_constituents,
)
from joseph_dal.verify import RevisionVerificationError

DAY = date(2023, 12, 29)
SOURCE = "cnequity@0.25.0"
SCHEMA = "cne-contract-0.25.0"


def _revision(root: Path, rows: list[dict]) -> RevisionRecord:
    import hashlib

    root.mkdir()
    data = root / "data.parquet"
    pq.write_table(pa.Table.from_pylist(rows), data)
    payload = data.read_bytes()
    files = (
        RevisionFile(path=data.name, digest=hashlib.sha256(payload).hexdigest(), size=len(payload)),
    )
    digest = RevisionRecord.compute_content_digest("index_constituents", SCHEMA, SOURCE, files)
    record = RevisionRecord(
        capability_id="index_constituents",
        source=SOURCE,
        schema_version=SCHEMA,
        revision_id="fixture",
        files=files,
        content_digest=digest,
    )
    (root / "index_constituents.revision.json").write_text(record.model_dump_json())
    return record


def _row(symbol, index="399006.SZ"):
    return {
        "index_symbol": index,
        "symbol": symbol,
        "as_of_date": DAY,
        "fetched_at": datetime(2026, 11, 26, tzinfo=UTC),
    }


def test_installed_discovery_retrospective_read_and_pit_gap(tmp_path):
    root = tmp_path / "original"
    record = _revision(
        root, [_row("000001.SZ"), _row("000002.SZ"), _row("600000.SH", index="000300.SH")]
    )
    observation = read_published_index_constituents(
        root, index="399006.SZ", day=DAY, expected_record=record
    )
    assert observation is not None
    assert observation.membership.members == ("000001.SZ", "000002.SZ")
    assert observation.membership.complete is False
    assert observation.membership.known_at is None
    assert (
        read_published_index_constituents(
            root, index="399006.SZ", day=date(2023, 12, 28), expected_record=record
        )
        is None
    )
    cls = cne.DAL_PROVIDERS["cnequity_index_constituents"]
    reg = discover_batch_providers([cne], trusted_local_providers={cls.provider_id: cls})[
        cls.provider_id
    ]
    directory = IndexDirectory(
        version="1",
        mappings=(
            IndexMapping(
                index_id="399006.SZ",
                issuer="CNI",
                venue="SZ",
                source=SOURCE,
                code="399006.SZ",
                valid_from=DAY,
            ),
        ),
    )
    coord = IndexConstituentCoordinate(
        index="399006.SZ", session=DAY, cutoff=datetime(2023, 12, 29, 7, tzinfo=UTC)
    )
    result = read_index_constituents(
        (coord,),
        directory,
        reg,
        work_dir=tmp_path / "work",
        revisions=(root,),
        expected_record=record,
    )
    assert result.cells[0].gap == "incomplete_membership"
    assert result.cells[0].members == ()
    with pytest.raises(ProviderDiscoveryError, match="closed_week_before_for_revision"):
        read_index_constituents(
            (coord,), directory, reg, work_dir=tmp_path / "cachework", cache_dir=tmp_path / "cache"
        )


def test_retrospective_rejects_tampering_and_duplicate_members(tmp_path):
    root = tmp_path / "original"
    record = _revision(root, [_row("000001.SZ")])
    (root / "data.parquet").write_bytes(b"tampered")
    with pytest.raises(RevisionVerificationError):
        read_published_index_constituents(root, index="399006.SZ", day=DAY, expected_record=record)
    dupe_root = tmp_path / "dupe"
    dupe_record = _revision(dupe_root, [_row("000001.SZ"), _row("000001.SZ")])
    with pytest.raises(ValueError, match="duplicate constituent"):
        read_published_index_constituents(
            dupe_root, index="399006.SZ", day=DAY, expected_record=dupe_record
        )
