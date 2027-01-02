import json
import os
from contextlib import contextmanager
from datetime import UTC, date, datetime, timedelta
from hashlib import sha256
from types import ModuleType

import pyarrow as pa
import pyarrow.parquet as pq
import pytest
from joseph_api import RevisionFile, RevisionRecord, RevisionWindow

from joseph_dal import (
    CapabilityDeclaration,
    discover_batch_providers,
    partitioned,
    select_preflight,
)
from joseph_dal.coverage import Coverage, CoverageCell
from joseph_dal.exceptions import RevisionVerificationError
from joseph_dal.protocols import Window
from joseph_dal.publish import publish_revision
from joseph_dal.streaming import open_stream
from joseph_dal.verify import admit_receipt_file

JAN_31 = date(2025, 1, 31)
FEB_1 = date(2025, 2, 1)
STAMP = datetime(2025, 1, 31, 23, 30, tzinfo=UTC)
SCHEMA = pa.schema(
    [
        ("day", pa.date32()),
        ("symbol", pa.string()),
        ("timestamp", pa.timestamp("us", tz="UTC")),
        ("quantity", pa.int64()),
        ("annotation", pa.string()),
    ]
)


def _batch(*values):
    return pa.RecordBatch.from_pylist(
        [dict(zip(SCHEMA.names, (*row, "unused"), strict=True)) for row in values], schema=SCHEMA
    )


def _publish(tmp_path, *batches, name="revision"):
    destination = tmp_path / name
    record = publish_revision(
        partitioned.PartitionedExport("fixture", "1", SCHEMA, iter(batches)),
        "bars",
        Window(start=JAN_31, end=FEB_1),
        destination,
        receipt_name="receipt.json",
    )
    return destination, record


def test_explicit_empty_coverage_round_trip_and_overlap(tmp_path):
    empty = {(JAN_31, "A"), (FEB_1, "B")}

    def publish(name):
        root = tmp_path / name
        record = publish_revision(
            partitioned.PartitionedExport(
                "fixture", "1", SCHEMA, [_batch((FEB_1, "A", STAMP, 2))], covered_empty=empty
            ),
            "bars",
            Window(start=JAN_31, end=FEB_1),
            root,
            receipt_name="receipt.json",
        )
        return admit_receipt_file(root, "receipt.json", record)

    first, second = publish("first"), publish("second")
    manifest = partitioned.read_partition_manifest(first)
    expected = frozenset(CoverageCell("bars", day, symbol) for day, symbol in empty)
    assert manifest.empty_cells == expected
    assert expected <= manifest.coverage.cells
    assert (
        list(partitioned.iter_partitioned_rows(first, cells=expected, columns=("quantity",))) == []
    )
    assert (
        partitioned._proved_overlap_cells(first, second, manifest.coverage.cells)
        == manifest.coverage.cells
    )


@pytest.mark.parametrize(
    "empty",
    [
        [(JAN_31, "A"), (JAN_31, "A")],
        [(JAN_31 - timedelta(days=1), "A")],
        [(JAN_31, 1)],
    ],
)
def test_explicit_empty_rejects_invalid_cells(tmp_path, empty):
    with pytest.raises(ValueError):
        publish_revision(
            partitioned.PartitionedExport("fixture", "1", SCHEMA, [], covered_empty=empty),
            "bars",
            Window(start=JAN_31, end=FEB_1),
            tmp_path / "revision",
            receipt_name="receipt.json",
        )


def test_explicit_empty_rejects_populated_cell(tmp_path):
    with pytest.raises(ValueError, match="has rows"):
        publish_revision(
            partitioned.PartitionedExport(
                "fixture",
                "1",
                SCHEMA,
                [_batch((JAN_31, "A", STAMP, 2))],
                covered_empty=[(JAN_31, "A")],
            ),
            "bars",
            Window(start=JAN_31, end=FEB_1),
            tmp_path / "revision",
            receipt_name="receipt.json",
        )


def test_batch_source_verifies_empty_proof_against_admitted_manifest(tmp_path):
    from joseph_dal.batch import _BatchSource
    from joseph_dal.exceptions import DalHostError

    cell = CoverageCell("bars", JAN_31, "A")
    root = tmp_path / "revision"
    record = publish_revision(
        partitioned.PartitionedExport("fixture", "1", SCHEMA, [], covered_empty=[(JAN_31, "A")]),
        "bars",
        Window(start=JAN_31, end=FEB_1),
        root,
        receipt_name="receipt.json",
    )
    revision = admit_receipt_file(root, "receipt.json", record)

    class Provider:
        provider_id = "fixture"
        transports = ("file",)
        capabilities = (
            CapabilityDeclaration(
                capability_id="bars", source="fixture", schema_version="1", history_mode="by_date"
            ),
        )
        proof = frozenset({cell})

        @staticmethod
        def covered_empty(revision):
            return Provider.proof

        @staticmethod
        def coverage(revision):
            return partitioned.read_partition_manifest(revision).coverage

    module = ModuleType("plugin")
    module.DAL_PROVIDERS = {"fixture": Provider}
    registration = discover_batch_providers([module])["fixture"]
    source = _BatchSource(
        registration, Provider.capabilities[0], "strict_local", tmp_path, tmp_path
    )
    assert source.covered_empty(revision) == frozenset({cell})
    Provider.proof = frozenset({CoverageCell("bars", FEB_1, "A")})
    with pytest.raises(DalHostError, match="empty coverage proof"):
        source.covered_empty(revision)
    Provider.proof = frozenset({cell})
    (root / "partitions.json").write_text("{}")
    with pytest.raises(DalHostError, match="empty coverage proof"):
        source.covered_empty(revision)


def test_receipt_bound_empty_claim_with_rows_is_rejected(tmp_path):
    root, record = _publish(tmp_path, _batch((JAN_31, "A", STAMP, 1)))
    manifest = json.loads((root / "partitions.json").read_text())
    manifest["empty_cells"] = [[JAN_31.isoformat(), "A"]]
    pin = _rewrite_pinned_manifest(root, record, json.dumps(manifest).encode())
    for _ in range(2):
        with pytest.raises(RevisionVerificationError, match="empty coverage cell has rows"):
            admit_receipt_file(root, "receipt.json", pin)

    # Whole-revision admission cannot bypass a false claim in another partition.
    second_root, second_record = _publish(
        tmp_path, _batch((JAN_31, "A", STAMP, 1), (FEB_1, "B", STAMP, 2)), name="second"
    )
    other_manifest = json.loads((second_root / "partitions.json").read_text())
    other_manifest["empty_cells"] = [[FEB_1.isoformat(), "B"]]
    second_pin = _rewrite_pinned_manifest(
        second_root, second_record, json.dumps(other_manifest).encode()
    )
    with pytest.raises(RevisionVerificationError, match="empty coverage cell has rows"):
        admit_receipt_file(second_root, "receipt.json", second_pin)


def test_scoped_reads_verify_selected_empty_partition_and_global_proof_rechecks_all(
    tmp_path, monkeypatch
):
    root = tmp_path / "revision"
    record = publish_revision(
        partitioned.PartitionedExport(
            "fixture",
            "1",
            SCHEMA,
            [_batch((FEB_1, "A", STAMP, 2))],
            covered_empty=[(JAN_31, "A"), (FEB_1, "B")],
        ),
        "bars",
        Window(start=JAN_31, end=FEB_1),
        root,
        receipt_name="receipt.json",
    )
    revision = admit_receipt_file(root, "receipt.json", record)
    partitioned.read_partition_manifest(revision)  # First admission checks all empty proofs.
    opened = []
    original_verify = revision.verify_file
    original_open = revision.open_verified

    def track_verify(path):
        opened.append(path)
        return original_verify(path)

    def track_open(path):
        opened.append(path)
        return original_open(path)

    monkeypatch.setattr(revision, "verify_file", track_verify)
    monkeypatch.setattr(revision, "open_verified", track_open)
    selected = frozenset({CoverageCell("bars", JAN_31, "A")})
    assert list(partitioned.iter_partitioned_rows(revision, cells=selected, columns=())) == []
    assert "partitions/2025-01.parquet" in opened
    assert "partitions/2025-02.parquet" not in opened

    # Public manifest proof verifies all empty partitions, including unselected ones.
    part = root / "partitions/2025-02.parquet"
    with part.open("r+b") as stream:
        stream.write(b"BROK")
    with pytest.raises(RevisionVerificationError):
        partitioned.read_partition_manifest(revision)

    # A selected partition must likewise remain receipt-verified on every scoped read.
    part = root / "partitions/2025-01.parquet"
    with part.open("r+b") as stream:
        stream.write(b"BROK")
    with pytest.raises(RevisionVerificationError):
        list(partitioned.iter_partitioned_rows(revision, cells=selected, columns=()))


def test_partitioned_manifest_reports_exact_coverage_without_opening_data(tmp_path, monkeypatch):
    root, record = _publish(
        tmp_path,
        _batch((JAN_31, "A", STAMP, 2), (FEB_1, None, STAMP, 3)),
        _batch((FEB_1, "B", STAMP, 4)),
    )

    revision = admit_receipt_file(root, "receipt.json", record)
    read_bytes = revision.read_bytes

    def read_manifest_only(path):
        assert path == "partitions.json"
        return read_bytes(path)

    def unexpected_open(path):
        pytest.fail(f"coverage must not open a decoder stream: {path}")

    monkeypatch.setattr(revision, "read_bytes", read_manifest_only)
    monkeypatch.setattr(revision, "open_verified", unexpected_open)
    manifest = partitioned.read_partition_manifest(revision)
    assert record.schema_version == "1"
    assert manifest.coverage == Coverage(
        "fixture",
        "1",
        frozenset(
            {
                CoverageCell("bars", JAN_31, "A"),
                CoverageCell("bars", FEB_1, None),
                CoverageCell("bars", FEB_1, "B"),
            }
        ),
        True,
    )
    assert [(p.start, p.end) for p in manifest.partitions] == [(JAN_31, JAN_31), (FEB_1, FEB_1)]
    assert {p.path: p.digest for p in manifest.partitions} == {
        f.path: f.digest for f in record.files if f.path.endswith(".parquet")
    }


def _track_manifest_parses(monkeypatch):
    loads = json.loads
    parsed = []

    def track_loads(data, *args, **kwargs):
        if kwargs.get("object_pairs_hook") is partitioned._unique_object:
            parsed.append(data)
        return loads(data, *args, **kwargs)

    monkeypatch.setattr(json, "loads", track_loads)
    return parsed


@pytest.mark.parametrize("change", ["bytes", "inode"])
def test_partition_manifest_cache_is_bound_to_verified_reader(tmp_path, monkeypatch, change):
    root, record = _publish(tmp_path, _batch((JAN_31, "A", STAMP, 1)))
    first = admit_receipt_file(root, "receipt.json", record)
    second = admit_receipt_file(root, "receipt.json", record)
    parsed = _track_manifest_parses(monkeypatch)
    manifest = partitioned.read_partition_manifest(first)
    assert partitioned.read_partition_manifest(first) is manifest
    assert partitioned.read_partition_manifest(second) == manifest
    assert len(parsed) == 2

    target = root / "partitions.json"
    if change == "inode":
        replacement = target.with_suffix(".tmp")
        replacement.write_bytes(target.read_bytes())
        replacement.replace(target)
    else:
        before = target.stat()
        with target.open("r+b") as stream:
            stream.write(b"!")
        os.utime(target, ns=(before.st_atime_ns, before.st_mtime_ns))
        after = target.stat()
        assert (after.st_ino, after.st_size, after.st_mtime_ns) == (
            before.st_ino,
            before.st_size,
            before.st_mtime_ns,
        )
    with pytest.raises(RevisionVerificationError, match="replaced|size or digest mismatch"):
        partitioned.read_partition_manifest(first)
    assert len(parsed) == 2


def test_partitioned_export_rejects_interleaved_months_without_publishing(tmp_path):
    with pytest.raises(ValueError, match="month order"):
        _publish(
            tmp_path,
            _batch((JAN_31, "A", STAMP, 2), (FEB_1, "A", STAMP, 3), (JAN_31, "A", STAMP, 4)),
        )
    assert not (tmp_path / "revision").exists()


def _rewrite_pinned_manifest(root, record, data):
    (root / "partitions.json").write_bytes(data)
    files = tuple(
        entry.model_copy(update={"size": len(data), "digest": sha256(data).hexdigest()})
        if entry.path == "partitions.json"
        else entry
        for entry in record.files
    )
    digest = RevisionRecord.compute_content_digest(
        record.capability_id, record.schema_version, record.source, files
    )
    pin = record.model_copy(
        update={"revision_id": digest, "content_digest": digest, "files": files}
    )
    (root / "receipt.json").write_text(pin.to_json())
    return pin


def test_manifest_rejects_partition_digest_that_differs_from_pinned_file(tmp_path, monkeypatch):
    root, record = _publish(tmp_path, _batch((JAN_31, "A", STAMP, 2)))

    path = root / "partitions.json"
    manifest = json.loads(path.read_bytes())
    manifest["partitions"][0]["digest"] = "0" * 64
    data = json.dumps(manifest).encode()
    pin = _rewrite_pinned_manifest(root, record, data)
    reader = admit_receipt_file(root, "receipt.json", pin)
    parsed = _track_manifest_parses(monkeypatch)
    for _ in range(2):
        with pytest.raises(RevisionVerificationError, match="partition manifest"):
            partitioned.read_partition_manifest(reader)
    assert len(parsed) == 2


def test_partitioned_reader_skips_disjoint_months_and_row_groups_and_projects(
    tmp_path, monkeypatch
):
    root, record = _publish(
        tmp_path,
        _batch((JAN_31, "A", STAMP, 1)),
        _batch((FEB_1, "A", STAMP, 2)),
        _batch((FEB_1, None, STAMP, 3), (FEB_1, "B", STAMP, 4), (FEB_1, None, STAMP, 5)),
        _batch((FEB_1, None, STAMP + timedelta(minutes=5), 6)),
    )
    revision = admit_receipt_file(root, "receipt.json", record)
    opened, decoded = [], []
    parquet_file = pq.ParquetFile
    open_verified = revision.open_verified

    def track_open(path):
        opened.append(path)
        return open_verified(path)

    class TracedFile(parquet_file):
        def iter_batches(self, *args, **kwargs):
            decoded.append((kwargs["row_groups"], tuple(kwargs["columns"]), kwargs["batch_size"]))
            return super().iter_batches(*args, **kwargs)

    monkeypatch.setattr(revision, "open_verified", track_open)
    monkeypatch.setattr(pq, "ParquetFile", TracedFile)
    wanted = CoverageCell("bars", FEB_1, None)
    unavailable = CoverageCell("bars", JAN_31, "B")
    rows = list(
        partitioned.iter_partitioned_rows(
            revision, cells=frozenset({wanted, unavailable}), columns=("quantity",), batch_size=1
        )
    )
    assert rows == [
        (wanted, STAMP, {"quantity": 3}),
        (wanted, STAMP, {"quantity": 5}),
        (wanted, STAMP + timedelta(minutes=5), {"quantity": 6}),
    ]
    assert opened == ["partitions/2025-02.parquet"]
    assert decoded == [([1, 2], ("day", "symbol", "timestamp", "quantity"), 1)]


@pytest.mark.parametrize(("statistics", "groups"), [(True, [1]), (False, [0, 1])])
def test_partitioned_reader_filters_days(tmp_path, monkeypatch, statistics, groups):
    feb_2 = date(2025, 2, 2)
    destination = tmp_path / "revision"
    writer = pq.ParquetWriter
    parquet_file = pq.ParquetFile
    decoded = []

    def set_statistics(*args, **kwargs):
        return writer(*args, **kwargs, write_statistics=statistics)

    class TracedFile(parquet_file):
        def iter_batches(self, *args, **kwargs):
            decoded.extend(kwargs["row_groups"])
            return super().iter_batches(*args, **kwargs)

    monkeypatch.setattr(pq, "ParquetWriter", set_statistics)
    monkeypatch.setattr(pq, "ParquetFile", TracedFile)
    record = publish_revision(
        partitioned.PartitionedExport(
            "fixture",
            "1",
            SCHEMA,
            [_batch((FEB_1, "A", STAMP, 1)), _batch((feb_2, "A", STAMP, 2))],
        ),
        "bars",
        Window(start=FEB_1, end=feb_2),
        destination,
        receipt_name="receipt.json",
    )
    revision = admit_receipt_file(destination, "receipt.json", record)
    wanted = CoverageCell("bars", feb_2, "A")
    assert list(
        partitioned.iter_partitioned_rows(revision, cells=frozenset({wanted}), columns=())
    ) == [(wanted, STAMP, {})]
    assert decoded == groups


def test_partitioned_reader_empty_scope_opens_nothing_and_early_close_releases_file(
    tmp_path, monkeypatch
):
    root, record = _publish(
        tmp_path,
        _batch((JAN_31, "A", STAMP, 1), (JAN_31, "A", STAMP, 2)),
        _batch((FEB_1, "B", STAMP, 3)),
    )
    revision = admit_receipt_file(root, "receipt.json", record)
    open_verified = revision.open_verified
    open_handles = {}
    manifest_reads = []
    read_bytes = revision.read_bytes

    @contextmanager
    def track_open(path):
        with open_verified(path) as handle:
            open_handles[path] = handle
            yield handle

    def track_read(path):
        manifest_reads.append(path)
        return read_bytes(path)

    monkeypatch.setattr(revision, "open_verified", track_open)
    monkeypatch.setattr(revision, "read_bytes", track_read)
    assert list(partitioned.iter_partitioned_rows(revision, cells=frozenset(), columns=())) == []
    assert open_handles == {}
    assert manifest_reads == []
    wanted = CoverageCell("bars", JAN_31, "A")
    iterator = partitioned.iter_partitioned_rows(
        revision, cells=frozenset({wanted, CoverageCell("bars", FEB_1, "B")}), columns=("quantity",)
    )
    assert next(iterator) == (wanted, STAMP, {"quantity": 1})
    assert manifest_reads == ["partitions.json"]
    assert not open_handles["partitions/2025-01.parquet"].closed
    iterator.close()
    assert all(handle.closed for handle in open_handles.values())
    assert "partitions/2025-02.parquet" not in open_handles


def test_partitioned_reader_refuses_changed_partition_before_decoding(tmp_path):
    root, record = _publish(tmp_path, _batch((JAN_31, "A", STAMP, 1)))
    revision = admit_receipt_file(root, "receipt.json", record)
    part = root / "partitions/2025-01.parquet"
    with part.open("r+b") as stream:
        stream.write(b"BROK")
    with pytest.raises(RevisionVerificationError, match="digest"):
        list(
            partitioned.iter_partitioned_rows(
                revision, cells=frozenset({CoverageCell("bars", JAN_31, "A")}), columns=()
            )
        )


def test_strict_local_replay_matches_legacy_json_and_partitioned_parquet(tmp_path):
    later = STAMP + timedelta(minutes=5)
    rows = (
        (JAN_31, "A", STAMP, 1),
        (JAN_31, "B", STAMP, 99),
        (FEB_1, None, STAMP, 2),
        (FEB_1, "A", STAMP, 98),
        (FEB_1, None, STAMP, 3),
        (FEB_1, None, later, 4),
    )
    scope = frozenset({CoverageCell("bars", JAN_31, "A"), CoverageCell("bars", FEB_1, None)})
    decoded = []

    class JsonExport:
        def export(self, capability, window, out_dir):
            data = json.dumps(rows, default=lambda value: value.isoformat()).encode()
            (out_dir / "events.json").write_bytes(data)
            files = (
                RevisionFile(path="events.json", size=len(data), digest=sha256(data).hexdigest()),
            )
            digest = RevisionRecord.compute_content_digest(capability, "1", "fixture", files)
            return RevisionRecord(
                capability_id=capability,
                schema_version="1",
                source="fixture",
                revision_id=digest,
                content_digest=digest,
                files=files,
                window=RevisionWindow(start=window.start, end=window.end),
            )

    class Legacy:
        provider_id = "fixture"
        transports = ("file",)
        capabilities = (
            CapabilityDeclaration(
                capability_id="bars", source="fixture", schema_version="1", history_mode="by_date"
            ),
        )

        def __init__(self):
            pytest.fail("explicit replay must not activate a provider")

        @staticmethod
        def compatible(revision):
            return revision.record.schema_version == "1"

        @staticmethod
        def coverage(revision):
            with revision.open_verified("events.json") as data:
                cells = frozenset(
                    CoverageCell("bars", date.fromisoformat(day), symbol)
                    for day, symbol, _, _ in json.load(data)
                )
            return Coverage("fixture", "1", cells, True)

        @staticmethod
        def iter_events(revision, capability):
            with revision.open_verified("events.json") as data:
                for day, symbol, timestamp, quantity in json.load(data):
                    yield (
                        CoverageCell(capability, date.fromisoformat(day), symbol),
                        datetime.fromisoformat(timestamp),
                        quantity,
                    )

    class Partitioned(Legacy):
        @staticmethod
        def coverage(revision):
            return partitioned.read_partition_manifest(revision).coverage

        @staticmethod
        def iter_events(revision, capability):
            pytest.fail("partitioned replay must use the scoped decoder")

        @classmethod
        def iter_events_scoped(cls, revision, capability, *, cells):
            decoded.append(cells)
            for cell, timestamp, row in partitioned.iter_partitioned_rows(
                revision, cells=cells, columns=("quantity",)
            ):
                yield cell, timestamp, row["quantity"]

    legacy_root = tmp_path / "legacy"
    publish_revision(
        JsonExport(),
        "bars",
        Window(start=JAN_31, end=FEB_1),
        legacy_root,
        receipt_name="receipt.json",
    )
    v2_root, _ = _publish(tmp_path, _batch(*rows))
    sequences = []
    for provider, root in ((Legacy, legacy_root), (Partitioned, v2_root)):
        module = ModuleType("fixture_plugin")
        module.DAL_PROVIDERS = {"fixture": provider}
        providers = discover_batch_providers((module,))
        _, result = select_preflight(
            scope,
            ("fixture",),
            providers,
            work_dir=tmp_path / "run",
            revisions=(root,),
            read_policy="strict_local",
        )
        assert len(result.revisions) == 1
        (scoped,) = result.revisions
        assert scoped.scope == scope
        cursor = open_stream((scoped,), "bars")
        events = []
        try:
            while (timestamp := cursor.peek()) is not None:
                events.append((timestamp, cursor.next()))
            with pytest.raises(StopIteration):
                cursor.next()
        finally:
            cursor.close()
        sequences.append(events)

    assert sequences[0] == sequences[1] == [(STAMP, 1), (STAMP, 2), (STAMP, 3), (later, 4)]
    assert decoded == [scope]


@pytest.fixture
def overlap_cache(tmp_path, monkeypatch):
    cache = tmp_path / "cache"
    namespace = cache / f"provider-{sha256(b'fixture').hexdigest()}"
    namespace.mkdir(parents=True)
    calls = []
    opened = []
    parquet_file = pq.ParquetFile

    def track_parquet(*args, **kwargs):
        opened.append(True)
        return parquet_file(*args, **kwargs)

    monkeypatch.setattr(pq, "ParquetFile", track_parquet)

    class Provider:
        provider_id = "fixture"
        transports = ("file",)
        capabilities = (
            CapabilityDeclaration(
                capability_id="bars", source="fixture", schema_version="1", history_mode="by_date"
            ),
        )

        def __init__(self):
            pytest.fail("covered cache demand must not activate a provider")

        @staticmethod
        def closed_week_before():
            return date(2025, 2, 10)

        @staticmethod
        def compatible(revision):
            return True

        @staticmethod
        def coverage(revision):
            if any(file.path == "partitions.json" for file in revision.record.files):
                return partitioned.read_partition_manifest(revision).coverage
            with revision.open_verified("events.json") as data:
                cells = frozenset(
                    CoverageCell("bars", date.fromisoformat(day), symbol)
                    for day, symbol, _, _ in json.load(data)
                )
            return Coverage("fixture", "1", cells, True)

        @staticmethod
        def iter_events(revision, capability):
            pytest.fail("scoped fixture must not use the legacy entry point")

        @staticmethod
        def iter_events_scoped(revision, capability, *, cells):
            calls.append((revision.record.revision_id, cells))
            if any(file.path == "partitions.json" for file in revision.record.files):
                for cell, timestamp, row in partitioned.iter_partitioned_rows(
                    revision, cells=cells, columns=("quantity",)
                ):
                    yield cell, timestamp, row["quantity"]
            else:
                with revision.open_verified("events.json") as data:
                    for day, symbol, stamp, quantity in json.load(data):
                        cell = CoverageCell(capability, date.fromisoformat(day), symbol)
                        if cell in cells:
                            yield cell, datetime.fromisoformat(stamp), quantity

    def preflight(provider, scope, *, trusted=None, manifest=None):
        module = ModuleType("fixture_plugin")
        module.DAL_PROVIDERS = {"fixture": provider}
        providers = discover_batch_providers((module,), trusted_local_providers=trusted)
        return select_preflight(
            scope,
            ("fixture",),
            providers,
            work_dir=tmp_path / "run",
            cache_dir=cache if manifest is None else None,
            manifest=manifest,
        )[1]

    return namespace, Provider, preflight, calls, opened


def _publish_legacy_overlap(destination, *rows):
    class Export:
        def export(self, capability, window, out_dir):
            data = json.dumps(rows, default=lambda value: value.isoformat()).encode()
            (out_dir / "events.json").write_bytes(data)
            files = (
                RevisionFile(path="events.json", size=len(data), digest=sha256(data).hexdigest()),
            )
            digest = RevisionRecord.compute_content_digest(capability, "1", "fixture", files)
            return RevisionRecord(
                capability_id=capability,
                schema_version="1",
                source="fixture",
                revision_id=digest,
                content_digest=digest,
                files=files,
                window=RevisionWindow(start=window.start, end=window.end),
            )

    return publish_revision(
        Export(), "bars", Window(start=JAN_31, end=FEB_1), destination, receipt_name="receipt.json"
    )


@pytest.mark.parametrize(
    ("case", "decoded", "parquet_opens"),
    [
        ("whole", (), 0),
        ("untrusted", (JAN_31,), 2),
        ("inherited", (JAN_31,), 2),
        ("truthy", (JAN_31,), 2),
        ("no-opt-in", (JAN_31,), 2),
        ("partial", (JAN_31,), 2),
        ("different-bytes", (JAN_31,), 2),
        ("one-month-match", (FEB_1,), 2),
        ("mixed", (JAN_31,), 1),
        ("conflict", (FEB_1,), 2),
    ],
)
def test_cache_overlap_only_skips_proved_full_partitions(
    overlap_cache, case, decoded, parquet_opens
):
    namespace, provider, preflight, calls, opened = overlap_cache
    if case != "no-opt-in":
        provider.partition_digest_equivalence = 1 if case == "truthy" else True
    if case == "inherited":
        provider = type("DerivedProvider", (provider,), {})
    trusted = {"fixture": provider} if case != "untrusted" else {"fixture": object}
    jan = ((JAN_31, "A", STAMP, 1), (JAN_31, "A", STAMP, 2))
    if case == "partial":
        jan += ((JAN_31, "B", STAMP, 3),)
    feb = ((FEB_1, None, STAMP, 4), (FEB_1, None, STAMP, 5))
    left_feb = (_batch(*feb),) if case in {"one-month-match", "conflict"} else ()
    _, left = _publish(namespace, _batch(*jan), *left_feb, name="a")
    if case == "mixed":
        right = _publish_legacy_overlap(namespace / "b", *jan, *feb)
    else:
        right_jan = (
            tuple(_batch(row) for row in jan) if case == "different-bytes" else (_batch(*jan),)
        )
        right_feb = (
            (_batch(*feb),) if case != "one-month-match" else tuple(_batch(row) for row in feb)
        )
        if case == "conflict":
            right_feb = (_batch(feb[0], (FEB_1, None, STAMP, 6)),)
        _, right = _publish(namespace, *right_jan, *right_feb, name="b")
    assert left.revision_id != right.revision_id
    scope = frozenset({CoverageCell("bars", JAN_31, "A"), CoverageCell("bars", FEB_1, None)})
    if case == "conflict":
        with pytest.raises(
            ValueError, match=f"cache overlap conflict.*{left.revision_id}.*{right.revision_id}"
        ):
            preflight(provider, scope, trusted=trusted)
    else:
        result = preflight(provider, scope, trusted=trusted)
        assert result.manifest["host_counters"]["dispatch_attempts"] == 0
        assert result.revisions[0].revision.record == left
        assert frozenset().union(*(r.scope for r in result.revisions)) == scope
    assert calls == [
        (record.revision_id, frozenset({cell}))
        for day in decoded
        for cell in scope
        if cell.day == day
        for record in (left, right)
    ]
    assert len(opened) == parquet_opens


@pytest.mark.parametrize("mode", ["strict-local", "whole", "partial"])
def test_partition_manifest_parsed_once_across_preflight_and_stream(
    overlap_cache, monkeypatch, mode
):
    namespace, provider, preflight, calls, opened = overlap_cache
    provider.partition_digest_equivalence = True
    jan = ((JAN_31, "A", STAMP, 1),)
    extra = ((JAN_31, "B", STAMP, 2),) if mode == "partial" else ()
    root, left = _publish(namespace, _batch(*jan, *extra), name="a")
    if mode != "strict-local":
        _publish(namespace, _batch(*jan), _batch((FEB_1, None, STAMP, 4)), name="b")
    scope = frozenset({CoverageCell("bars", JAN_31, "A")})
    if mode == "strict-local":
        module = ModuleType("fixture_plugin")
        module.DAL_PROVIDERS = {"fixture": provider}
        registrations = discover_batch_providers((module,))

    parsed = _track_manifest_parses(monkeypatch)
    if mode == "strict-local":
        _, result = select_preflight(
            scope,
            ("fixture",),
            registrations,
            work_dir=None,
            revisions=(root,),
            read_policy="strict_local",
        )
    else:
        result = preflight(provider, scope, trusted={"fixture": provider})
    assert result.revisions[0].revision.record == left
    assert len(parsed) == (1 if mode == "strict-local" else 2)
    before = len(parsed)
    expected_opens = 2 if mode == "partial" else 0
    assert len(calls) == len(opened) == expected_opens
    cursor = open_stream(result.revisions, "bars")
    try:
        assert cursor.next() == 1
        assert cursor.peek() is None
    finally:
        cursor.close()
    assert len(parsed) == before
    assert len(calls) == expected_opens + 1
    assert len(opened) == (expected_opens if mode == "partial" else 1)


def test_cache_overlap_opt_in_without_scoped_decoder_uses_legacy(overlap_cache, monkeypatch):
    namespace, provider, preflight, calls, opened = overlap_cache
    provider.partition_digest_equivalence = True
    jan = _batch((JAN_31, "A", STAMP, 1))
    _, left = _publish(namespace, jan, name="a")
    _, right = _publish(namespace, jan, _batch((FEB_1, None, STAMP, 4)), name="b")
    scoped = provider.iter_events_scoped
    legacy = []

    def iter_events(reader, capability):
        legacy.append(reader.record.revision_id)
        yield from scoped(reader, capability, cells=provider.coverage(reader).cells)

    monkeypatch.delattr(provider, "iter_events_scoped")
    monkeypatch.setattr(provider, "iter_events", staticmethod(iter_events))
    scope = frozenset({CoverageCell("bars", JAN_31, "A")})
    result = preflight(provider, scope, trusted={"fixture": provider})
    assert result.revisions[0].revision.record == left
    assert legacy == [left.revision_id, right.revision_id]
    assert len(calls) == 2
    assert len(opened) == 3


def test_cache_overlap_rejects_pinned_manifest_inconsistent_with_receipt(
    overlap_cache, monkeypatch
):
    namespace, provider, preflight, calls, opened = overlap_cache
    provider.partition_digest_equivalence = True
    jan = _batch((JAN_31, "A", STAMP, 1))
    _, left = _publish(namespace, jan, name="a")
    right_root, right = _publish(namespace, jan, _batch((FEB_1, None, STAMP, 4)), name="b")
    manifest = json.loads((right_root / "partitions.json").read_bytes())
    manifest["partitions"][0]["digest"] = "0" * 64
    right = _rewrite_pinned_manifest(right_root, right, json.dumps(manifest).encode())
    admit_receipt_file(right_root, "receipt.json", right)
    original = provider.coverage
    scope = frozenset({CoverageCell("bars", JAN_31, "A")})

    def coverage(reader):
        if reader.record == right:
            return Coverage("fixture", "1", scope, True)
        return original(reader)

    monkeypatch.setattr(provider, "coverage", staticmethod(coverage))
    with pytest.raises(
        ValueError, match=f"cache overlap conflict.*{left.revision_id}.*{right.revision_id}"
    ):
        preflight(provider, scope, trusted={"fixture": provider})
    assert calls == opened == []


@pytest.mark.parametrize(
    ("stage", "change"),
    [
        ("preflight-finish", "bytes"),
        ("preflight-finish", "inode"),
        ("stream-start", "bytes"),
        ("stream-start", "inode"),
        ("fresh-replay", "bytes"),
    ],
)
def test_unscoped_partition_is_verified_at_each_boundary(overlap_cache, monkeypatch, stage, change):
    namespace, provider, preflight, calls, opened = overlap_cache
    root, _ = _publish(
        namespace,
        _batch((JAN_31, "A", STAMP, 1)),
        _batch((FEB_1, None, STAMP, 4)),
        name="a",
    )
    target = root / "partitions/2025-02.parquet"
    scope = frozenset({CoverageCell("bars", JAN_31, "A")})

    def change_partition():
        if change == "inode":
            replacement = target.with_suffix(".tmp")
            replacement.write_bytes(target.read_bytes())
            replacement.replace(target)
        else:
            before = target.stat()
            with target.open("r+b") as file:
                assert file.read(1) != b"!"
                file.seek(0)
                file.write(b"!")
            os.utime(target, ns=(before.st_atime_ns, before.st_mtime_ns))
            after = target.stat()
            assert (after.st_ino, after.st_size, after.st_mtime_ns) == (
                before.st_ino,
                before.st_size,
                before.st_mtime_ns,
            )

    error = "size or digest mismatch" if change == "bytes" else "replaced"
    if stage == "preflight-finish":
        original = provider.coverage

        def coverage(reader):
            result = original(reader)
            change_partition()
            return result

        monkeypatch.setattr(provider, "coverage", staticmethod(coverage))
        with pytest.raises(RevisionVerificationError, match=error) as failure:
            preflight(provider, scope)
        assert failure.value.manifest["revisions"] == []
    else:
        result = preflight(provider, scope)
        change_partition()
        if stage == "fresh-replay":
            with pytest.raises(RevisionVerificationError, match=error):
                preflight(provider, scope, manifest=result.manifest)
        else:
            cursor = open_stream(result.revisions, "bars")
            try:
                with pytest.raises(RevisionVerificationError, match=error):
                    cursor.peek()
            finally:
                cursor.close()
    assert calls == opened == []


@pytest.mark.parametrize("change", ["partition-bytes", "partition-inode", "manifest-bytes"])
def test_cache_overlap_rechecks_proof_files_after_admission(overlap_cache, monkeypatch, change):
    namespace, provider, preflight, calls, opened = overlap_cache
    provider.partition_digest_equivalence = True
    jan = _batch((JAN_31, "A", STAMP, 1))
    _, left = _publish(namespace, jan, name="a")
    right_root, right = _publish(namespace, jan, _batch((FEB_1, None, STAMP, 4)), name="b")
    original = provider.coverage

    def coverage(reader):
        result = original(reader)
        if reader.record == right:
            # The right candidate adds no requested cells and is not selected for final verification.
            target = right_root / (
                "partitions.json" if change == "manifest-bytes" else "partitions/2025-01.parquet"
            )
            if change == "partition-inode":
                replacement = target.with_suffix(".tmp")
                replacement.write_bytes(target.read_bytes())
                replacement.replace(target)
            else:
                stat = target.stat()
                with target.open("r+b") as file:
                    file.write(b"!")
                os.utime(target, ns=(stat.st_atime_ns, stat.st_mtime_ns))
        return result

    monkeypatch.setattr(provider, "coverage", staticmethod(coverage))
    scope = frozenset({CoverageCell("bars", JAN_31, "A")})
    with pytest.raises(
        ValueError, match=f"cache overlap conflict.*{left.revision_id}.*{right.revision_id}"
    ):
        preflight(provider, scope, trusted={"fixture": provider})
    assert calls == opened == []


def test_partition_rows_are_served_from_reuse(tmp_path, monkeypatch):
    root, record = _publish(tmp_path, _batch((JAN_31, "A", STAMP, 1)))
    revision = admit_receipt_file(root, "receipt.json", record)
    parquet_file = pq.ParquetFile
    opened = []

    def track(*args, **kwargs):
        opened.append(True)
        return parquet_file(*args, **kwargs)

    monkeypatch.setattr(pq, "ParquetFile", track)
    scope = frozenset({CoverageCell("bars", JAN_31, "A")})

    def read():
        return list(partitioned.iter_partitioned_rows(revision, cells=scope, columns=("quantity",)))

    assert read() == [(next(iter(scope)), STAMP, {"quantity": 1})]
    assert read() == [(next(iter(scope)), STAMP, {"quantity": 1})]
    assert len(opened) == 1


def test_scalar_rows_do_not_use_deepcopy(tmp_path, monkeypatch):
    import copy

    root, record = _publish(tmp_path, _batch((JAN_31, "A", STAMP, 1)))
    revision = admit_receipt_file(root, "receipt.json", record)
    cell = CoverageCell("bars", JAN_31, "A")
    calls = []
    original = copy.deepcopy

    def track(value, *args, **kwargs):
        calls.append(value)
        return original(value, *args, **kwargs)

    monkeypatch.setattr(copy, "deepcopy", track)
    if hasattr(partitioned, "deepcopy"):
        monkeypatch.setattr(partitioned, "deepcopy", track)
    for _ in range(2):
        assert list(
            partitioned.iter_partitioned_rows(
                revision, cells=frozenset({cell}), columns=("quantity", "annotation")
            )
        ) == [(cell, STAMP, {"quantity": 1, "annotation": "unused"})]
    assert calls == []


def test_reuse_isolates_nested_mutable_payloads(tmp_path):
    schema = SCHEMA.append(pa.field("nested", pa.list_(pa.int64())))
    batch = pa.RecordBatch.from_pylist(
        [
            {
                "day": JAN_31,
                "symbol": "A",
                "timestamp": STAMP,
                "quantity": 1,
                "annotation": "unused",
                "nested": [1, 2],
            }
        ],
        schema=schema,
    )
    root = tmp_path / "revision"
    record = publish_revision(
        partitioned.PartitionedExport("fixture", "1", schema, [batch]),
        "bars",
        Window(start=JAN_31, end=FEB_1),
        root,
        receipt_name="receipt.json",
    )
    revision = admit_receipt_file(root, "receipt.json", record)
    cell = CoverageCell("bars", JAN_31, "A")

    def read():
        return list(
            partitioned.iter_partitioned_rows(
                revision, cells=frozenset({cell}), columns=("nested",)
            )
        )

    rows = read()
    rows[0][2]["nested"].append(3)
    assert read() == [(cell, STAMP, {"nested": [1, 2]})]


def test_reuse_is_keyed_by_revision_digest_and_columns(tmp_path, monkeypatch):
    root, record = _publish(tmp_path, _batch((JAN_31, "A", STAMP, 1)))
    first = admit_receipt_file(root, "receipt.json", record)
    second = admit_receipt_file(root, "receipt.json", record)
    original = pq.ParquetFile
    opens = []

    def track(*args, **kwargs):
        opens.append(1)
        return original(*args, **kwargs)

    monkeypatch.setattr(pq, "ParquetFile", track)
    scope = frozenset({CoverageCell("bars", JAN_31, "A")})

    def read(revision, columns):
        return list(partitioned.iter_partitioned_rows(revision, cells=scope, columns=columns))

    expected = [(next(iter(scope)), STAMP, {"quantity": 1})]
    rows = read(first, ("quantity",))
    rows[0][2]["quantity"] = 999
    assert read(first, ("quantity",)) == expected
    assert read(first, ("annotation",)) == [(next(iter(scope)), STAMP, {"annotation": "unused"})]
    assert read(second, ("quantity",)) == expected
    assert len(opens) == 3
    first.record = first.record.model_copy(update={"revision_id": "different"})
    assert read(first, ("quantity",)) == expected
    first.record = first.record.model_copy(update={"content_digest": "different"})
    assert read(first, ("quantity",)) == expected
    assert len(opens) == 5


@pytest.mark.parametrize("prior", [False, True])
def test_row_outside_manifest_coverage_fails_as_before(tmp_path, prior):
    root, record = _publish(
        tmp_path,
        _batch((JAN_31, "A", STAMP, 1)),
        _batch((JAN_31, "B", STAMP, 2), (JAN_31, "C", STAMP, 3)),
    )
    manifest = json.loads((root / "partitions.json").read_bytes())
    manifest["partitions"][0]["cells"].remove([JAN_31.isoformat(), "C"])
    pin = _rewrite_pinned_manifest(root, record, json.dumps(manifest).encode())
    revision = admit_receipt_file(root, "receipt.json", pin)
    if prior:
        first = CoverageCell("bars", JAN_31, "A")
        assert list(
            partitioned.iter_partitioned_rows(revision, cells=frozenset({first}), columns=())
        ) == [(first, STAMP, {})]
    scope = frozenset({CoverageCell("bars", JAN_31, "B")})
    with pytest.raises(RevisionVerificationError, match="outside manifest coverage"):
        list(partitioned.iter_partitioned_rows(revision, cells=scope, columns=()))


def test_evicted_partition_is_converted_again(tmp_path, monkeypatch):
    days = [date(2025, month, 1) for month in range(1, 6)]
    root = tmp_path / "revision"
    record = publish_revision(
        partitioned.PartitionedExport(
            "fixture", "1", SCHEMA, [_batch((day, "A", STAMP, i)) for i, day in enumerate(days)]
        ),
        "bars",
        Window(start=days[0], end=days[-1]),
        root,
        receipt_name="receipt.json",
    )
    revision = admit_receipt_file(root, "receipt.json", record)
    original = pq.ParquetFile
    opens = []

    def track(*args, **kwargs):
        opens.append(1)
        return original(*args, **kwargs)

    monkeypatch.setattr(pq, "ParquetFile", track)

    def read(day):
        cell = CoverageCell("bars", day, "A")
        return list(
            partitioned.iter_partitioned_rows(
                revision, cells=frozenset({cell}), columns=("quantity",)
            )
        )

    for day in days:
        assert len(read(day)) == 1
    assert len(opens) == 5
    assert read(days[0]) == [(CoverageCell("bars", days[0], "A"), STAMP, {"quantity": 0})]
    assert len(opens) == 6


def test_replaced_file_fails_verification_with_reuse(tmp_path):
    root, record = _publish(tmp_path, _batch((JAN_31, "A", STAMP, 1)))
    revision = admit_receipt_file(root, "receipt.json", record)
    cell = CoverageCell("bars", JAN_31, "A")
    scope = frozenset({cell})

    class Provider:
        @staticmethod
        def iter_events_scoped(revision, capability, *, cells):
            return partitioned.iter_partitioned_rows(revision, cells=cells, columns=("quantity",))

    from joseph_dal.streaming import ScopedRevision

    def stream():
        return open_stream((ScopedRevision(revision, scope),), "bars", Provider())

    cursor = stream()
    assert cursor.next() == {"quantity": 1}
    assert cursor.peek() is None
    cursor.close()
    target = root / "partitions/2025-01.parquet"
    replacement = target.with_suffix(".tmp")
    replacement.write_bytes(target.read_bytes())
    replacement.replace(target)
    cursor = stream()
    with pytest.raises(RevisionVerificationError, match="replaced"):
        cursor.peek()
    cursor.close()


def test_first_observed_records_are_receipt_bound_and_independent_of_partitions(tmp_path):
    def publish(name, day, clock):
        root = tmp_path / name
        record = publish_revision(
            partitioned.PartitionedExport(
                "fixture",
                "1",
                SCHEMA,
                [_batch((FEB_1, "A", STAMP, 2))],
                first_observed={"A": (day, clock, None)},
            ),
            "bars",
            Window(start=JAN_31, end=FEB_1),
            root,
            receipt_name="receipt.json",
        )
        manifest = partitioned.read_partition_manifest(
            admit_receipt_file(root, "receipt.json", record)
        )
        return root, record, manifest

    first, first_record, first_manifest = publish("first", JAN_31, "historical")
    second, second_record, second_manifest = publish("second", FEB_1, "historical")
    third, third_record, _ = publish("third", JAN_31, "snapshot")
    assert first_manifest.first_observed == (("A", JAN_31, "historical", None),)
    assert second_manifest.first_observed == (("A", FEB_1, "historical", None),)
    assert (
        len(
            {first_record.content_digest, second_record.content_digest, third_record.content_digest}
        )
        == 3
    )
    assert (
        (first / "partitions/2025-02.parquet").read_bytes()
        == (second / "partitions/2025-02.parquet").read_bytes()
        == (third / "partitions/2025-02.parquet").read_bytes()
    )


def test_legacy_manifest_has_no_first_observed_record(tmp_path):
    root, record = _publish(tmp_path, _batch((JAN_31, "A", STAMP, 1)))
    manifest = partitioned.read_partition_manifest(admit_receipt_file(root, "receipt.json", record))
    assert manifest.first_observed is None


@pytest.mark.parametrize(
    ("record", "event_day", "expected"),
    [
        ((FEB_1, "clock", None), FEB_1, True),
        ((JAN_31 - timedelta(days=1), "clock", FEB_1), FEB_1, True),
        ((JAN_31 - timedelta(days=1), "clock", JAN_31), FEB_1, False),
        ((JAN_31 - timedelta(days=1), "clock", None), FEB_1, False),
        ((JAN_31, "clock", None), FEB_1, False),
        (None, FEB_1, False),
    ],
)
def test_first_observation_filters_coverage_on_admission(tmp_path, record, event_day, expected):
    evidence = {"A": record} if record else {}
    root = tmp_path / "revision"
    pin = publish_revision(
        partitioned.PartitionedExport(
            "fixture",
            "1",
            SCHEMA,
            [_batch((event_day, "A", STAMP, 2))],
            covered_empty=[(JAN_31, "A")],
            first_observed=evidence,
        ),
        "bars",
        Window(start=JAN_31, end=FEB_1),
        root,
        receipt_name="receipt.json",
    )
    revision = admit_receipt_file(root, "receipt.json", pin)
    manifest = partitioned.read_partition_manifest(revision)
    cell = CoverageCell("bars", JAN_31, "A")
    empty_expected = expected and record is not None and record[0] > JAN_31
    assert (cell in manifest.coverage.cells) is empty_expected
    assert (cell in manifest.empty_cells) is empty_expected
    assert (CoverageCell("bars", FEB_1, "A") in manifest.coverage.cells) is expected


def test_first_observation_window_bound_to_receipt(tmp_path):
    root = tmp_path / "revision"
    record = publish_revision(
        partitioned.PartitionedExport(
            "fixture",
            "1",
            SCHEMA,
            [_batch((FEB_1, "A", STAMP, 2))],
            first_observed={"A": (FEB_1, "clock", None)},
        ),
        "bars",
        Window(start=JAN_31, end=FEB_1),
        root,
        receipt_name="receipt.json",
    )
    changed = record.model_copy(update={"window": RevisionWindow(start=FEB_1, end=FEB_1)})
    (root / "receipt.json").write_text(changed.to_json())
    with pytest.raises(RevisionVerificationError, match="first observed window"):
        admit_receipt_file(root, "receipt.json", changed)


def test_first_observation_restricts_each_subject_independently(tmp_path):
    root = tmp_path / "revision"
    record = publish_revision(
        partitioned.PartitionedExport(
            "fixture",
            "1",
            SCHEMA,
            [_batch((FEB_1, "A", STAMP, 1), (FEB_1, "B", STAMP, 2))],
            covered_empty=[(JAN_31, "A"), (JAN_31, "B")],
            first_observed={"A": (FEB_1, "clock", None)},
        ),
        "bars",
        Window(start=JAN_31, end=FEB_1),
        root,
        receipt_name="receipt.json",
    )
    manifest = partitioned.read_partition_manifest(admit_receipt_file(root, "receipt.json", record))
    assert manifest.coverage.cells == frozenset(
        {CoverageCell("bars", JAN_31, "A"), CoverageCell("bars", FEB_1, "A")}
    )
    assert manifest.empty_cells == frozenset({CoverageCell("bars", JAN_31, "A")})


def test_first_observation_rejects_partition_truncated_after_publication(tmp_path):
    root = tmp_path / "revision"
    record = publish_revision(
        partitioned.PartitionedExport(
            "fixture",
            "1",
            SCHEMA,
            [_batch((FEB_1, "A", STAMP, 1))],
            first_observed={"A": (FEB_1, "clock", None)},
        ),
        "bars",
        Window(start=JAN_31, end=FEB_1),
        root,
        receipt_name="receipt.json",
    )
    path = root / "partitions/2025-02.parquet"
    path.write_bytes(path.read_bytes()[:-10])
    with pytest.raises(RevisionVerificationError, match="size or digest mismatch"):
        admit_receipt_file(root, "receipt.json", record)


def test_first_observation_cached_read_rechecks_its_witness(tmp_path):
    root = tmp_path / "revision"
    record = publish_revision(
        partitioned.PartitionedExport(
            "fixture",
            "1",
            SCHEMA,
            [_batch((FEB_1, "A", STAMP, 1))],
            covered_empty=[(JAN_31, "A")],
            first_observed={"A": (FEB_1, "clock", None)},
        ),
        "bars",
        Window(start=JAN_31, end=FEB_1),
        root,
        receipt_name="receipt.json",
    )
    revision = admit_receipt_file(root, "receipt.json", record)
    path = root / "partitions/2025-02.parquet"
    replacement = tmp_path / "witness-replacement"
    replacement.write_bytes(path.read_bytes())
    os.replace(replacement, path)
    with pytest.raises(RevisionVerificationError):
        list(
            partitioned.iter_partitioned_rows(
                revision, cells=frozenset({CoverageCell("bars", JAN_31, "A")}), columns=()
            )
        )


def test_first_observation_scoped_read_skips_unrelated_month(tmp_path, monkeypatch):
    root = tmp_path / "revision"
    record = publish_revision(
        partitioned.PartitionedExport(
            "fixture",
            "1",
            SCHEMA,
            [_batch((JAN_31, "A", STAMP, 1), (FEB_1, "A", STAMP, 2))],
            first_observed={"A": (JAN_31, "clock", None)},
        ),
        "bars",
        Window(start=JAN_31, end=FEB_1),
        root,
        receipt_name="receipt.json",
    )
    revision = admit_receipt_file(root, "receipt.json", record)
    seen = []
    verify, open_verified = revision.verify_file, revision.open_verified

    def track_verify(path):
        seen.append(path)
        return verify(path)

    def track_open(path):
        seen.append(path)
        return open_verified(path)

    monkeypatch.setattr(revision, "verify_file", track_verify)
    monkeypatch.setattr(revision, "open_verified", track_open)
    cells = frozenset({CoverageCell("bars", JAN_31, "A")})
    for _ in range(2):
        assert len(list(partitioned.iter_partitioned_rows(revision, cells=cells, columns=()))) == 1
    assert "partitions/2025-01.parquet" in seen
    assert "partitions/2025-02.parquet" not in seen
    assert seen.count("partitions.json") == 2
    path = root / "partitions/2025-01.parquet"
    replacement = tmp_path / "selected-replacement"
    replacement.write_bytes(path.read_bytes())
    os.replace(replacement, path)
    with pytest.raises(RevisionVerificationError):
        list(partitioned.iter_partitioned_rows(revision, cells=cells, columns=()))


def test_first_observation_full_read_still_checks_unrelated_month(tmp_path):
    root = tmp_path / "revision"
    record = publish_revision(
        partitioned.PartitionedExport(
            "fixture",
            "1",
            SCHEMA,
            [_batch((JAN_31, "A", STAMP, 1), (FEB_1, "A", STAMP, 2))],
            first_observed={"A": (JAN_31, "clock", None)},
        ),
        "bars",
        Window(start=JAN_31, end=FEB_1),
        root,
        receipt_name="receipt.json",
    )
    revision = admit_receipt_file(root, "receipt.json", record)
    path = root / "partitions/2025-02.parquet"
    path.write_bytes(path.read_bytes()[:-10])
    with pytest.raises(RevisionVerificationError, match="size or digest mismatch"):
        partitioned.read_partition_manifest(revision)


@pytest.mark.parametrize(
    "auxiliary",
    [
        None,
        "raw",
        ["missing"],
        ["raw", "raw"],
        ["../raw"],
        ["partitions.json"],
        ["partitions/2025-01.parquet"],
        ["partitions/other"],
        [],
    ],
)
def test_auxiliary_classification_is_checked_at_admission(tmp_path, auxiliary):
    root, record = _publish(tmp_path, _batch((JAN_31, "A", STAMP, 2)))
    raw = b"original"
    (root / "raw").write_bytes(raw)
    files = (*record.files, RevisionFile(path="raw", size=len(raw), digest=sha256(raw).hexdigest()))
    digest = RevisionRecord.compute_content_digest(
        record.capability_id, record.schema_version, record.source, files
    )
    record = record.model_copy(
        update={"files": files, "content_digest": digest, "revision_id": digest}
    )
    manifest = json.loads((root / "partitions.json").read_bytes())
    manifest["auxiliary_files"] = auxiliary
    record = _rewrite_pinned_manifest(root, record, json.dumps(manifest).encode())
    with pytest.raises(RevisionVerificationError, match="partition manifest"):
        admit_receipt_file(root, "receipt.json", record)


def test_auxiliary_classification_accepts_receipt_file_without_first_observed(tmp_path):
    root, record = _publish(tmp_path, _batch((JAN_31, "A", STAMP, 2)))
    raw = b"original"
    (root / "raw").write_bytes(raw)
    files = (*record.files, RevisionFile(path="raw", size=len(raw), digest=sha256(raw).hexdigest()))
    digest = RevisionRecord.compute_content_digest(
        record.capability_id, record.schema_version, record.source, files
    )
    record = record.model_copy(
        update={"files": files, "content_digest": digest, "revision_id": digest}
    )
    manifest = json.loads((root / "partitions.json").read_bytes())
    manifest["auxiliary_files"] = ["raw"]
    record = _rewrite_pinned_manifest(root, record, json.dumps(manifest).encode())
    admitted = admit_receipt_file(root, "receipt.json", record)
    assert admitted.read_bytes("raw") == raw
    assert partitioned.read_partition_manifest(admitted).first_observed is None


def test_ambiguous_interval_in_decoded_row_is_rejected(tmp_path):
    from dataclasses import replace

    root, record = _publish(tmp_path, _batch((JAN_31, "A", STAMP, 1)))
    revision = admit_receipt_file(root, "receipt.json", record)
    part = partitioned.read_partition_manifest(revision).partitions[0]
    one = CoverageCell("future-bar-minute", JAN_31, "A", 1)
    part = replace(part, cells=frozenset({one, replace(one, interval=5)}))
    with pytest.raises(RevisionVerificationError, match="ambiguous interval"):
        list(partitioned._iter_partition_rows(revision, part, frozenset({one}), (), 1))


def test_projection_coverage_checks_only_requested_cells(tmp_path, monkeypatch):
    import pyarrow.compute as pc

    root, record = _publish(
        tmp_path,
        _batch((FEB_1, "A", STAMP, 1)),
        _batch((FEB_1, "B", STAMP, 2)),
    )
    revision = admit_receipt_file(root, "receipt.json", record)
    a, b = CoverageCell("bars", FEB_1, "A"), CoverageCell("bars", FEB_1, "B")
    original = partitioned._row_groups
    checked = []

    def track(file, cells):
        checked.append(cells)
        return original(file, cells)

    monkeypatch.setattr(partitioned, "_row_groups", track)
    with partitioned.partition_predicate_scope(
        partitioned.PartitionPushdown(pc.field("symbol") == "A", frozenset({a}))
    ):
        first = list(
            partitioned.iter_partitioned_rows(
                revision, cells=frozenset({a, b}), columns=("quantity",)
            )
        )
        assert first == [(a, STAMP, {"quantity": 1})]
        assert checked == [frozenset({a, b})]
        checked.clear()
        assert (
            list(
                partitioned.iter_partitioned_rows(
                    revision, cells=frozenset({a}), columns=("quantity",)
                )
            )
            == first
        )
        assert checked == []
    # A different projection is decoded, never served from the A-only cache.
    with partitioned.partition_predicate_scope(
        partitioned.PartitionPushdown(pc.field("symbol") == "B", frozenset({b}))
    ):
        assert list(
            partitioned.iter_partitioned_rows(
                revision, cells=frozenset({a, b}), columns=("quantity",)
            )
        ) == [(b, STAMP, {"quantity": 2})]


def test_all_row_groups_selected_only_checks_metadata_once(tmp_path, monkeypatch):
    values = [(JAN_31, f"P{i:03d}", STAMP, i) for i in range(128)]
    root, record = _publish(tmp_path, _batch(*values))
    revision = admit_receipt_file(root, "receipt.json", record)
    cells = partitioned.read_partition_manifest(revision).coverage.cells
    original = partitioned._row_groups
    calls = []

    def track(file, requested):
        calls.append(requested)
        return original(file, requested)

    monkeypatch.setattr(partitioned, "_row_groups", track)
    expected = [
        (CoverageCell("bars", day, symbol), stamp, {"quantity": value})
        for day, symbol, stamp, value in values
    ]
    for _ in range(2):
        assert (
            list(partitioned.iter_partitioned_rows(revision, cells=cells, columns=("quantity",)))
            == expected
        )
    assert len(calls) == 1


def test_partial_group_cache_does_not_hide_rows_from_later_wider_scope(tmp_path, monkeypatch):
    root, record = _publish(
        tmp_path,
        _batch((JAN_31, "A", STAMP, 1), (JAN_31, "Z", STAMP, 2)),
        _batch(
            (JAN_31, "A", STAMP + timedelta(minutes=1), 3),
            (JAN_31, "C", STAMP + timedelta(minutes=1), 4),
        ),
    )
    revision = admit_receipt_file(root, "receipt.json", record)
    a, b, c = (CoverageCell("bars", JAN_31, symbol) for symbol in "AZC")
    original = partitioned._row_groups
    calls = []

    def track(file, requested):
        groups = original(file, requested)
        calls.append((requested, groups))
        return groups

    monkeypatch.setattr(partitioned, "_row_groups", track)

    def read(scope, columns=("quantity",)):
        return list(
            partitioned.iter_partitioned_rows(revision, cells=frozenset(scope), columns=columns)
        )

    assert read([b]) == [(b, STAMP, {"quantity": 2})]
    assert calls[0] == (frozenset({b}), [0])
    before = len(calls)
    assert read([a, b, c]) == [
        (a, STAMP, {"quantity": 1}),
        (b, STAMP, {"quantity": 2}),
        (a, STAMP + timedelta(minutes=1), {"quantity": 3}),
        (c, STAMP + timedelta(minutes=1), {"quantity": 4}),
    ]
    assert len(calls) > before
    assert calls[before][1] == [0, 1]
    before = len(calls)
    assert read([a]) == [
        (a, STAMP, {"quantity": 1}),
        (a, STAMP + timedelta(minutes=1), {"quantity": 3}),
    ]
    assert len(calls) == before
    assert read([a], ("annotation",)) == [
        (a, STAMP, {"annotation": "unused"}),
        (a, STAMP + timedelta(minutes=1), {"annotation": "unused"}),
    ]
    assert len(calls) > before


def test_full_group_reuse_preserves_declared_empty_cell(tmp_path, monkeypatch):
    root = tmp_path / "revision"
    record = publish_revision(
        partitioned.PartitionedExport(
            "fixture",
            "1",
            SCHEMA,
            [_batch((JAN_31, "A", STAMP, 1))],
            covered_empty=[(JAN_31, "B")],
        ),
        "bars",
        Window(start=JAN_31, end=FEB_1),
        root,
        receipt_name="receipt.json",
    )
    revision = admit_receipt_file(root, "receipt.json", record)
    a, b = (CoverageCell("bars", JAN_31, symbol) for symbol in ("A", "B"))
    calls = []
    original = partitioned._row_groups

    def track(file, cells):
        calls.append(cells)
        return original(file, cells)

    monkeypatch.setattr(partitioned, "_row_groups", track)
    assert list(
        partitioned.iter_partitioned_rows(revision, cells=frozenset({a}), columns=("quantity",))
    ) == [(a, STAMP, {"quantity": 1})]
    assert (
        list(
            partitioned.iter_partitioned_rows(revision, cells=frozenset({b}), columns=("quantity",))
        )
        == []
    )
    assert len(calls) == 1
