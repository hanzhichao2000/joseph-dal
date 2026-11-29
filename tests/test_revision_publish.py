from __future__ import annotations

import hashlib
import shutil
from concurrent.futures import ThreadPoolExecutor
from datetime import date
from pathlib import Path
from threading import Barrier

import pytest
from joseph_api import RevisionFile, RevisionRecord, RevisionWindow
from pydantic import ValidationError

from joseph_dal import RevisionVerificationError, Window, publish_revision
from joseph_dal.verify import admit_receipt_file


class StagedProvider:
    def __init__(self, *, source: str = "fixture", barrier: Barrier | None = None) -> None:
        self.source = source
        self.barrier = barrier

    def export(self, capability: str, window: Window | None, out_dir: Path) -> RevisionRecord:
        (out_dir / "data").write_bytes(b"hello")
        files = (RevisionFile(path="data", size=5, digest=hashlib.sha256(b"hello").hexdigest()),)
        if self.barrier:
            self.barrier.wait(timeout=10)
        return RevisionRecord(
            capability_id=capability,
            schema_version="1",
            source=self.source,
            revision_id="r1",
            window=RevisionWindow(start=window.start, end=window.end) if window else None,
            content_digest=RevisionRecord.compute_content_digest(
                capability, "1", self.source, files
            ),
            files=files,
        )


def test_publishes_receipt_and_pinned_data(tmp_path: Path) -> None:
    destination = tmp_path / "revision"
    record = publish_revision(
        StagedProvider(), "daily", None, destination, receipt_name="meta/receipt.json"
    )
    assert (destination / "meta/receipt.json").read_text(encoding="utf-8") == record.to_json()
    moved = tmp_path / "moved"
    shutil.move(destination, moved)
    assert admit_receipt_file(moved, "meta/receipt.json", record).read_bytes("data") == b"hello"


class RecordProvider(StagedProvider):
    """Returns a caller-supplied file list so the entry's record validation can be exercised."""

    def __init__(self, files: tuple[RevisionFile, ...]) -> None:
        super().__init__()
        self.files = files

    def export(self, capability: str, window: Window | None, out_dir: Path) -> RevisionRecord:
        return RevisionRecord(
            capability_id=capability,
            schema_version="1",
            source=self.source,
            revision_id="r1",
            window=None,
            content_digest=RevisionRecord.compute_content_digest(
                capability, "1", self.source, self.files
            ),
            files=self.files,
        )


def _unvalidated_file(path: str) -> RevisionFile:
    # Bypass the DTO's own path validation to prove the publish entry's defence in depth.
    return RevisionFile.model_construct(path=path, size=5, digest="0" * 64)


@pytest.mark.parametrize("path", ["../x", "/abs", "a/../b", "~/x"])
def test_revision_file_dto_rejects_unsafe_paths_at_construction(path: str) -> None:
    with pytest.raises(ValidationError):
        RevisionFile(path=path, size=5, digest="0" * 64)


@pytest.mark.parametrize(
    "files",
    [
        (),
        (RevisionFile(path="data", size=5, digest="0" * 64),) * 2,
        (_unvalidated_file("../x"),),
        (_unvalidated_file("/abs"),),
    ],
    ids=["empty", "duplicate", "escape-unvalidated", "absolute-unvalidated"],
)
def test_provider_record_with_unsafe_files_fails_without_destination(
    tmp_path: Path, files: tuple[RevisionFile, ...]
) -> None:
    destination = tmp_path / "revision"
    with pytest.raises(RevisionVerificationError):
        publish_revision(
            RecordProvider(files), "daily", None, destination, receipt_name="receipt.json"
        )
    assert not destination.exists()
    assert list(tmp_path.iterdir()) == []


@pytest.mark.parametrize(
    "name", ["", "/abs", "../x", "x//y", "./x", "~x", "x\\y", "x/", "data", "data/x"]
)
def test_unsafe_or_colliding_receipt_fails_without_destination(tmp_path: Path, name: str) -> None:
    destination = tmp_path / "revision"
    with pytest.raises((OSError, RevisionVerificationError)):
        publish_revision(StagedProvider(), "daily", None, destination, receipt_name=name)
    assert not destination.exists()
    assert list(tmp_path.iterdir()) == []


def test_existing_provider_directory_conflicts_with_receipt_ancestor(tmp_path: Path) -> None:
    class Provider(StagedProvider):
        def export(self, capability: str, window: Window | None, out_dir: Path) -> RevisionRecord:
            (out_dir / "meta").mkdir()
            return super().export(capability, window, out_dir)

    with pytest.raises((OSError, RevisionVerificationError)):
        publish_revision(Provider(), "daily", None, tmp_path / "revision", receipt_name="meta/r")
    assert list(tmp_path.iterdir()) == []


def test_existing_winner_is_validated_and_not_overwritten(tmp_path: Path) -> None:
    dest = tmp_path / "revision"
    first = publish_revision(StagedProvider(), "daily", None, dest, receipt_name="receipt")
    assert publish_revision(StagedProvider(), "daily", None, dest, receipt_name="receipt") == first
    with pytest.raises(RevisionVerificationError):
        publish_revision(
            StagedProvider(source="other"), "daily", None, dest, receipt_name="receipt"
        )
    (dest / "data").write_bytes(b"broken")
    with pytest.raises(RevisionVerificationError):
        publish_revision(StagedProvider(), "daily", None, dest, receipt_name="receipt")
    assert (dest / "data").read_bytes() == b"broken"


def test_concurrent_identical_publishers_reuse_winner(tmp_path: Path) -> None:
    barrier = Barrier(2)

    def run() -> RevisionRecord:
        return publish_revision(
            StagedProvider(barrier=barrier),
            "daily",
            None,
            tmp_path / "revision",
            receipt_name="receipt",
        )

    with ThreadPoolExecutor(max_workers=2) as pool:
        results = list(pool.map(lambda _: run(), range(2)))
    assert results[0] == results[1]
    assert (
        admit_receipt_file(tmp_path / "revision", "receipt", results[0]).read_bytes("data")
        == b"hello"
    )


def test_mismatched_window_rejected(tmp_path: Path) -> None:
    class Provider(StagedProvider):
        def export(self, capability: str, window: Window | None, out_dir: Path) -> RevisionRecord:
            return super().export(capability, None, out_dir)

    with pytest.raises(RevisionVerificationError):
        publish_revision(
            Provider(),
            "daily",
            Window(start=date(2024, 1, 1), end=date(2024, 1, 2)),
            tmp_path / "revision",
            receipt_name="receipt",
        )
    assert list(tmp_path.iterdir()) == []


def test_interruption_cleans_staging(tmp_path: Path) -> None:
    class Provider(StagedProvider):
        def export(self, capability: str, window: Window | None, out_dir: Path) -> RevisionRecord:
            super().export(capability, window, out_dir)
            raise KeyboardInterrupt

    with pytest.raises(KeyboardInterrupt):
        publish_revision(Provider(), "daily", None, tmp_path / "revision", receipt_name="receipt")
    assert list(tmp_path.iterdir()) == []


def test_unlisted_symlink_in_staging_is_rejected(tmp_path: Path) -> None:
    class Provider(StagedProvider):
        def export(self, capability: str, window: Window | None, out_dir: Path) -> RevisionRecord:
            record = super().export(capability, window, out_dir)
            (out_dir / "link").symlink_to("data")
            return record

    with pytest.raises(RevisionVerificationError):
        publish_revision(Provider(), "daily", None, tmp_path / "revision", receipt_name="receipt")
    assert list(tmp_path.iterdir()) == []


class VariantProvider:
    def __init__(
        self,
        *,
        capability: str = "daily",
        schema: str = "1",
        source: str = "fixture",
        revision: str = "r1",
        contents: tuple[bytes, bytes] = (b"one", b"two"),
        reverse: bool = False,
        barrier: Barrier | None = None,
    ) -> None:
        self.capability = capability
        self.schema = schema
        self.source = source
        self.revision = revision
        self.contents = contents
        self.reverse = reverse
        self.barrier = barrier

    def export(self, capability: str, window: Window | None, out_dir: Path) -> RevisionRecord:
        files = []
        for name, content in zip(("a", "b"), self.contents, strict=True):
            (out_dir / name).write_bytes(content)
            files.append(
                RevisionFile(
                    path=name, size=len(content), digest=hashlib.sha256(content).hexdigest()
                )
            )
        if self.reverse:
            files.reverse()
        if self.barrier:
            self.barrier.wait(timeout=10)
        return RevisionRecord(
            capability_id=self.capability,
            schema_version=self.schema,
            source=self.source,
            revision_id=self.revision,
            window=RevisionWindow(start=window.start, end=window.end) if window else None,
            content_digest=RevisionRecord.compute_content_digest(
                self.capability, self.schema, self.source, files
            ),
            files=tuple(files),
        )


def test_concurrent_distinct_publishers_preserve_complete_winner(tmp_path: Path) -> None:
    barrier = Barrier(2)
    windows = [
        Window(start=date(2024, 1, 1), end=date(2024, 1, 2)),
        Window(start=date(2024, 2, 1), end=date(2024, 2, 2)),
    ]
    providers = [
        VariantProvider(source="first", revision="one", contents=(b"first", b"1"), barrier=barrier),
        VariantProvider(
            source="second", revision="two", contents=(b"second", b"2"), barrier=barrier
        ),
    ]
    dest = tmp_path / "revision"
    with ThreadPoolExecutor(max_workers=2) as pool:
        futures = [
            pool.submit(publish_revision, provider, "daily", window, dest, receipt_name="receipt")
            for provider, window in zip(providers, windows, strict=True)
        ]
    successes = [(i, f.result()) for i, f in enumerate(futures) if f.exception() is None]
    errors = [f.exception() for f in futures if f.exception() is not None]
    assert len(successes) == len(errors) == 1
    assert isinstance(errors[0], RevisionVerificationError)
    i, record = successes[0]
    assert record.source == providers[i].source and record.revision_id == providers[i].revision
    assert record.window == RevisionWindow(start=windows[i].start, end=windows[i].end)
    assert (dest / "receipt").read_text() == record.to_json()
    pinned = admit_receipt_file(dest, "receipt", record)
    assert (pinned.read_bytes("a"), pinned.read_bytes("b")) == providers[i].contents
    assert list(tmp_path.iterdir()) == [dest]


def test_no_replace_unsupported_fails_closed(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    import errno

    from joseph_dal import publish

    def unavailable(staging: Path, destination: Path) -> None:
        raise OSError(errno.ENOSYS, "unsupported")

    monkeypatch.setattr(publish, "_publish_no_replace", unavailable)
    with pytest.raises(OSError) as error:
        publish_revision(
            StagedProvider(), "daily", None, tmp_path / "revision", receipt_name="receipt"
        )
    assert error.value.errno == errno.ENOSYS
    assert list(tmp_path.iterdir()) == []


@pytest.mark.parametrize(
    "field", ["capability", "schema", "source", "revision", "window", "content", "files"]
)
def test_existing_winner_rejects_each_record_difference(tmp_path: Path, field: str) -> None:
    dest = tmp_path / "revision"
    winner = publish_revision(VariantProvider(), "daily", None, dest, receipt_name="receipt")
    before = {p.name: p.read_bytes() for p in dest.iterdir()}
    kwargs = {
        "capability": {"capability": "other"},
        "schema": {"schema": "2"},
        "source": {"source": "other"},
        "revision": {"revision": "r2"},
        "content": {"contents": (b"changed", b"two")},
        "files": {"reverse": True},
    }.get(field, {})
    capability = "other" if field == "capability" else "daily"
    window = Window(start=date(2024, 1, 1), end=date(2024, 1, 2)) if field == "window" else None
    with pytest.raises(RevisionVerificationError):
        publish_revision(
            VariantProvider(**kwargs), capability, window, dest, receipt_name="receipt"
        )
    assert {p.name: p.read_bytes() for p in dest.iterdir()} == before
    admit_receipt_file(dest, "receipt", winner)
    assert list(tmp_path.iterdir()) == [dest]


@pytest.mark.parametrize(
    "damage",
    [
        "missing",
        "wrong_name",
        "corrupt",
        "receipt_symlink",
        "destination_symlink",
    ],
)
def test_invalid_existing_winner_is_rejected(tmp_path: Path, damage: str) -> None:
    dest = tmp_path / "revision"
    publish_revision(StagedProvider(), "daily", None, dest, receipt_name="receipt")
    receipt = dest / "receipt"
    if damage == "missing":
        receipt.unlink()
    elif damage == "wrong_name":
        receipt.rename(dest / "other")
    elif damage == "corrupt":
        receipt.write_text("bad")
    elif damage == "receipt_symlink":
        receipt.rename(dest / "other")
        receipt.symlink_to("other")
    else:
        dest.rename(tmp_path / "real")
        dest.symlink_to("real", target_is_directory=True)
    real = dest.resolve()
    before = {p.name: (p.is_symlink(), p.read_bytes()) for p in real.iterdir()}
    with pytest.raises((OSError, RevisionVerificationError)):
        publish_revision(StagedProvider(), "daily", None, dest, receipt_name="receipt")
    assert {p.name: (p.is_symlink(), p.read_bytes()) for p in real.iterdir()} == before


def test_provider_capability_mismatch_fails(tmp_path: Path) -> None:
    with pytest.raises(RevisionVerificationError):
        publish_revision(
            VariantProvider(capability="other"),
            "daily",
            None,
            tmp_path / "revision",
            receipt_name="receipt",
        )
    assert list(tmp_path.iterdir()) == []


def test_provider_receipt_collision_fails(tmp_path: Path) -> None:
    class Provider(StagedProvider):
        def export(self, capability: str, window: Window | None, out_dir: Path) -> RevisionRecord:
            record = super().export(capability, window, out_dir)
            (out_dir / "receipt").write_text("provider")
            return record

    with pytest.raises((OSError, RevisionVerificationError)):
        publish_revision(Provider(), "daily", None, tmp_path / "revision", receipt_name="receipt")
    assert list(tmp_path.iterdir()) == []


def test_existing_data_ancestor_symlink_is_rejected(tmp_path: Path) -> None:
    class NestedProvider:
        def export(self, capability: str, window: Window | None, out_dir: Path) -> RevisionRecord:
            (out_dir / "nested").mkdir()
            (out_dir / "nested" / "data").write_bytes(b"hello")
            files = (
                RevisionFile(
                    path="nested/data", size=5, digest=hashlib.sha256(b"hello").hexdigest()
                ),
            )
            return RevisionRecord(
                capability_id=capability,
                schema_version="1",
                source="fixture",
                revision_id="r1",
                files=files,
                content_digest=RevisionRecord.compute_content_digest(
                    capability, "1", "fixture", files
                ),
            )

    dest = tmp_path / "revision"
    publish_revision(NestedProvider(), "daily", None, dest, receipt_name="receipt")
    (dest / "nested").rename(dest / "real")
    (dest / "nested").symlink_to("real", target_is_directory=True)
    receipt = (dest / "receipt").read_bytes()
    with pytest.raises((OSError, RevisionVerificationError)):
        publish_revision(NestedProvider(), "daily", None, dest, receipt_name="receipt")
    assert (dest / "receipt").read_bytes() == receipt
    assert (dest / "nested").is_symlink()
    assert (dest / "real" / "data").read_bytes() == b"hello"
    assert list(tmp_path.iterdir()) == [dest]
