from __future__ import annotations

import hashlib
from pathlib import Path

import pytest
from joseph_api import RevisionFile, RevisionRecord

from joseph_dal.exceptions import RevisionVerificationError
from joseph_dal.republication import authority_lineage, publish_files, validate_authority
from joseph_dal.verify import admit_receipt_file


def _revision(root: Path, capability: str, content: bytes, revision: str = "r1"):
    root.mkdir()
    (root / "data").write_bytes(content)
    files = (
        RevisionFile(path="data", size=len(content), digest=hashlib.sha256(content).hexdigest()),
    )
    record = RevisionRecord(
        capability_id=capability,
        schema_version="1",
        source="fixture",
        revision_id=revision,
        files=files,
        content_digest=RevisionRecord.compute_content_digest(capability, "1", "fixture", files),
    )
    (root / "receipt").write_text(record.to_json())
    return admit_receipt_file(root, "receipt")


def test_republish_verified_files_and_reject_changes(tmp_path: Path) -> None:
    from datetime import date

    from joseph_dal.protocols import Window

    source = _revision(tmp_path / "source", "bars", b"payload")
    window = Window(start=date(2024, 1, 1), end=date(2024, 1, 2))
    options = {
        "payload": {"data": "data"},
        "metadata": {},
        "source_name": "fixture",
        "schema_version": "1",
        "receipt_name": "receipt",
    }
    result = publish_files(source, "bars", window, tmp_path / "published", **options)
    published = admit_receipt_file(tmp_path / "published", "receipt", result)
    assert published.read_bytes("data") == b"payload"
    assert result.files == source.record.files
    (tmp_path / "source" / "data").write_bytes(b"changed")
    with pytest.raises(RevisionVerificationError):
        publish_files(source, "bars", window, tmp_path / "other", **options)
    assert not (tmp_path / "other").exists()


def test_authority_requires_exact_admitted_source_identity(tmp_path: Path) -> None:
    first = _revision(tmp_path / "first", "bars", b"one")
    second = _revision(tmp_path / "second", "bars", b"two", "r2")
    authority = _revision(
        tmp_path / "authority", "future-contract-authority", authority_lineage([first.record])
    )
    validate_authority(authority, [first], path="data")
    with pytest.raises(RevisionVerificationError, match="not listed"):
        validate_authority(authority, [first, second], path="data")
    (tmp_path / "authority" / "data").write_bytes(authority_lineage([first.record, second.record]))
    with pytest.raises(RevisionVerificationError):
        validate_authority(authority, [first], path="data")


def test_window_publications_registration_and_retry(tmp_path: Path) -> None:
    from datetime import date

    from joseph_dal.protocols import Window

    source = _revision(tmp_path / "source", "acquired", b"original bytes")
    window = Window(start=date(2024, 1, 1), end=date(2024, 1, 31))
    calls = []

    def broken(path, record):
        calls.append((path, record))
        raise RuntimeError("index unavailable")

    kwargs = {
        "payload": {"data": "payload/data"},
        "metadata": {"projection.json": b"{}"},
        "source_name": "fixture",
        "schema_version": "1",
        "receipt_name": "receipt",
    }
    with pytest.raises(RuntimeError, match="index unavailable"):
        publish_files(source, "bars", window, tmp_path / "bars", on_published=broken, **kwargs)
    record = publish_files(
        source,
        "bars",
        window,
        tmp_path / "bars",
        on_published=lambda path, item: calls.append((path, item)),
        **kwargs,
    )
    assert calls == [(tmp_path / "bars", record)] * 2
    other = publish_files(source, "catalog", window, tmp_path / "catalog", **kwargs)
    for root, item in [(tmp_path / "bars", record), (tmp_path / "catalog", other)]:
        admitted = admit_receipt_file(root, "receipt", item)
        assert admitted.read_bytes("payload/data") == b"original bytes"
        assert (
            next(f.digest for f in item.files if f.path == "payload/data")
            == source.record.files[0].digest
        )
        assert admitted.read_bytes("projection.json") == b"{}"
    later = Window(start=date(2024, 2, 1), end=date(2024, 2, 29))
    fragment = publish_files(source, "bars", later, tmp_path / "fragment", **kwargs)
    assert fragment.revision_id != record.revision_id
    assert fragment.window.start > record.window.end


def test_loaded_authority_receipt_and_unlisted_diagnostic(tmp_path: Path) -> None:
    from joseph_dal.republication import load_authority

    source = _revision(tmp_path / "source", "bars", b"one")
    other = _revision(tmp_path / "other", "bars", b"two", "r2")
    authority = _revision(
        tmp_path / "authority", "future-contract-authority", authority_lineage([source.record])
    )
    loaded = load_authority(tmp_path / "authority", "receipt", [source], lineage_path="data")
    assert loaded.provenance() == {
        "receipt": authority.record.model_dump(mode="json"),
        "pinned": False,
    }
    with pytest.raises(RevisionVerificationError) as exc:
        load_authority(tmp_path / "authority", "receipt", [source, other], lineage_path="data")
    assert other.record.content_digest in str(exc.value)
    assert authority.record.content_digest in str(exc.value)


def test_lineage_identity_covers_scope_and_normalizes_receipt_serialization(tmp_path: Path) -> None:
    import json
    from datetime import date

    from joseph_api import RevisionWindow

    from joseph_dal.republication import revision_identity

    source = _revision(tmp_path / "source", "bars", b"one")
    record = source.record
    alternate = RevisionRecord.model_validate_json(
        json.dumps(json.loads(record.to_json()), indent=2), strict=True
    )
    assert revision_identity(record) == revision_identity(alternate)
    changed = record.model_copy(
        update={"window": RevisionWindow(start=date(2024, 1, 1), end=date(2024, 1, 2))}
    )
    assert (
        revision_identity(record)["content_digest"] == revision_identity(changed)["content_digest"]
    )
    assert revision_identity(record)["record_digest"] != revision_identity(changed)["record_digest"]


@pytest.mark.parametrize("windowed", [False, True])
def test_file_provider_example_constructs_through_host(
    fake_entry_points, tmp_path: Path, windowed: bool
) -> None:
    from datetime import date
    from runpy import run_path

    from joseph_dal import host
    from joseph_dal.exceptions import ProviderDiscoveryError
    from joseph_dal.protocols import Window
    from joseph_dal.publish import publish_revision

    readme = (Path(__file__).parents[1] / "README.md").read_text(encoding="utf-8")
    snippet = readme.split("<!-- file-provider-start -->\n```python\n", 1)[1].split(
        "\n```\n<!-- file-provider-end -->", 1
    )[0]
    script = tmp_path / "example_provider.py"
    script.write_text(snippet, encoding="utf-8")
    example = run_path(str(script))["FileProvider"]
    fake_entry_points({"example": example})
    provider = host.discover_providers()["example"]
    host.admit(provider, "strict_local")
    assert provider.capabilities[0].capability_id == "bars"
    window = Window(start=date(2024, 1, 1), end=date(2024, 1, 2)) if windowed else None
    published = publish_revision(
        provider, "bars", window, tmp_path / "example", receipt_name="receipt"
    )
    assert (
        admit_receipt_file(tmp_path / "example", "receipt", published).read_bytes("data")
        == b"example"
    )

    example.storage_location_required = True
    with pytest.raises(ProviderDiscoveryError, match="provider 'example'.*storage"):
        host.discover_providers()


def test_partitioned_window_publication_preserves_files_and_evidence(tmp_path: Path) -> None:
    from datetime import UTC, date, datetime

    import pyarrow as pa

    from joseph_dal.partitioned import PartitionedExport, read_partition_manifest
    from joseph_dal.protocols import Window
    from joseph_dal.publish import publish_revision

    day = date(2024, 1, 2)
    window = Window(start=date(2024, 1, 1), end=day)
    schema = pa.schema(
        [("day", pa.date32()), ("symbol", pa.string()), ("timestamp", pa.timestamp("us", tz="UTC"))]
    )
    batch = pa.RecordBatch.from_pylist(
        [{"day": day, "symbol": "A", "timestamp": datetime(2024, 1, 2, tzinfo=UTC)}], schema=schema
    )
    for capability in ("bars", "observations"):
        acquired_root = tmp_path / f"acquired-{capability}"
        record = publish_revision(
            PartitionedExport(
                "fixture",
                "1",
                schema,
                [batch],
                covered_empty=[(window.start, "A")],
                first_observed={"A": (day, "historical", None)},
            ),
            capability,
            window,
            acquired_root,
            receipt_name="receipt",
        )
        acquired = admit_receipt_file(acquired_root, "receipt", record)
        manifest = acquired.read_bytes("partitions.json")
        parts = {
            entry.path: entry.path for entry in record.files if entry.path != "partitions.json"
        }
        destination = tmp_path / f"published-{capability}"
        published = publish_files(
            acquired,
            capability,
            window,
            destination,
            payload=parts,
            metadata={"partitions.json": manifest},
            source_name="fixture",
            schema_version="1",
            receipt_name="receipt",
        )
        result = admit_receipt_file(destination, "receipt", published)
        assert published.files == record.files
        assert read_partition_manifest(result).first_observed == (("A", day, "historical", None),)
        assert all(result.read_bytes(path) == acquired.read_bytes(path) for path in parts)


def test_publication_preserves_auxiliary_and_scoped_partition_proofs(tmp_path):
    import json
    from datetime import UTC, date, datetime

    import pyarrow as pa
    import pyarrow.parquet as pq

    from joseph_dal.coverage import CoverageCell
    from joseph_dal.partitioned import (
        PartitionedExport,
        iter_partitioned_rows,
        read_partition_manifest,
    )
    from joseph_dal.protocols import Window
    from joseph_dal.publish import publish_revision

    start, day = date(2024, 1, 1), date(2024, 1, 2)
    window = Window(start=start, end=day)
    source_dir = tmp_path / "raw-source"
    source_dir.mkdir()
    pq.write_table(pa.table({"original": [1, 2, 3]}), source_dir / "raw.parquet")
    original = (source_dir / "raw.parquet").read_bytes()
    evidence = b'{"first_day":"2024-01-02","cutoff":"2024-01-02"}'
    (source_dir / "availability.json").write_bytes(evidence)
    files = tuple(
        RevisionFile(path=name, size=len(data), digest=hashlib.sha256(data).hexdigest())
        for name, data in [("raw.parquet", original), ("availability.json", evidence)]
    )
    digest = RevisionRecord.compute_content_digest("acquired", "1", "fixture", files)
    source_record = RevisionRecord(
        capability_id="acquired",
        schema_version="1",
        source="fixture",
        revision_id=digest,
        files=files,
        content_digest=digest,
    )
    (source_dir / "receipt").write_text(source_record.to_json())
    source = admit_receipt_file(source_dir, "receipt", source_record)
    schema = pa.schema(
        [("day", pa.date32()), ("symbol", pa.string()), ("timestamp", pa.timestamp("us", tz="UTC"))]
    )
    batch = pa.RecordBatch.from_pylist(
        [{"day": day, "symbol": "A", "timestamp": datetime(2024, 1, 2, tzinfo=UTC)}], schema=schema
    )
    projection_dir = tmp_path / "projection"
    projected = publish_revision(
        PartitionedExport(
            "fixture",
            "1",
            schema,
            [batch],
            covered_empty=[(start, "A")],
            first_observed={"A": (day, "historical", None)},
        ),
        "bars",
        window,
        projection_dir,
        receipt_name="receipt",
    )
    manifest = json.loads((projection_dir / "partitions.json").read_bytes())
    manifest["auxiliary_files"] = ["raw.parquet", "availability.json"]
    metadata = {"partitions.json": json.dumps(manifest).encode()}
    metadata.update(
        {
            entry.path: (projection_dir / entry.path).read_bytes()
            for entry in projected.files
            if entry.path != "partitions.json"
        }
    )
    destination = tmp_path / "published"
    options = {
        "payload": {"raw.parquet": "raw.parquet", "availability.json": "availability.json"},
        "metadata": metadata,
        "source_name": "fixture",
        "schema_version": "1",
        "receipt_name": "receipt",
    }
    published = publish_files(source, "bars", window, destination, **options)
    admitted = admit_receipt_file(destination, "receipt", published)
    entries = {entry.path: entry for entry in published.files}
    assert entries["raw.parquet"].digest == files[0].digest
    assert admitted.read_bytes("raw.parquet") == original
    assert entries["partitions/2024-01.parquet"].digest != entries["raw.parquet"].digest
    assert admitted.read_bytes("availability.json") == evidence
    parsed = read_partition_manifest(admitted)
    empty, populated = CoverageCell("bars", start, "A"), CoverageCell("bars", day, "A")
    assert parsed.empty_cells == frozenset({empty})
    assert {empty, populated} <= parsed.coverage.cells
    assert CoverageCell("bars", day, "B") not in parsed.coverage.cells
    (destination / "raw.parquet").write_bytes(b"changed")
    assert list(iter_partitioned_rows(admitted, cells=frozenset({empty}), columns=())) == []
    assert len(list(iter_partitioned_rows(admitted, cells=frozenset({populated}), columns=()))) == 1
    with pytest.raises(RevisionVerificationError):
        admitted.read_bytes("raw.parquet")
    with pytest.raises(RevisionVerificationError):
        admit_receipt_file(destination, "receipt", published)
    (source_dir / "availability.json").unlink()
    with pytest.raises(RevisionVerificationError):
        publish_files(source, "bars", window, tmp_path / "missing", **options)
    (source_dir / "availability.json").write_bytes(b"invalid")
    with pytest.raises(RevisionVerificationError):
        publish_files(source, "bars", window, tmp_path / "bad", **options)
    (source_dir / "availability.json").write_bytes(evidence)
    (source_dir / "raw.parquet").write_bytes(b"changed")
    with pytest.raises(RevisionVerificationError):
        publish_files(source, "bars", window, tmp_path / "bad-raw", **options)


def test_historical_authority_requires_exact_explicit_pin_and_preserves_lineage(tmp_path):
    source = _revision(tmp_path / "source", "bars", b"one")
    other = _revision(tmp_path / "other", "bars", b"two", "r2")
    historical = _revision(
        tmp_path / "old", "contract-authority", authority_lineage([source.record])
    )
    original = historical.record
    with pytest.raises(RevisionVerificationError, match="exact expected record"):
        validate_authority(historical, [source], path="data")
    with pytest.raises(RevisionVerificationError, match="exact expected record"):
        validate_authority(
            historical,
            [source],
            path="data",
            expected_record=original.model_copy(update={"revision_id": "other"}),
        )
    validate_authority(historical, [source], path="data", expected_record=original)
    assert historical.record == original
    with pytest.raises(RevisionVerificationError, match="not listed"):
        validate_authority(historical, [other], path="data", expected_record=original)
    (tmp_path / "old" / "data").write_bytes(b"tampered")
    with pytest.raises(RevisionVerificationError):
        validate_authority(historical, [source], path="data", expected_record=original)
