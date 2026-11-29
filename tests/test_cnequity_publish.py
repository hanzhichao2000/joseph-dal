from __future__ import annotations

import ctypes
import errno
import threading
from concurrent.futures import ThreadPoolExecutor
from datetime import date
from pathlib import Path

import joseph_dal_cnequity as provider_module
import pytest
from fake_cne import LakeConfigurer, default_lake
from joseph_dal_cnequity import CnequityProvider

from joseph_dal import RevisionVerificationError, verify_revision
from joseph_dal.protocols import Window


def test_interrupted_export_does_not_publish(
    cne: LakeConfigurer, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    provider = CnequityProvider(cne_bin=cne(default_lake()))
    out = tmp_path / "revision"

    def interrupted(root: Path, window: object, datasets: object) -> dict[str, object]:
        (root / "partial").write_bytes(b"partial")
        raise KeyboardInterrupt

    monkeypatch.setattr(provider, "_export_raw", interrupted)
    with pytest.raises(KeyboardInterrupt):
        provider.export("option_contracts", None, out)
    assert not out.exists()


def test_existing_conflicting_revision_is_not_overwritten(
    cne: LakeConfigurer, tmp_path: Path
) -> None:
    provider = CnequityProvider(cne_bin=cne(default_lake()), source_version="first")
    out = tmp_path / "revision"
    first = provider.export("option_contracts", None, out)
    before = (out / "option_contracts.revision.json").read_bytes()
    other = CnequityProvider(cne_bin=provider._cne_bin, source_version="second")
    with pytest.raises((FileExistsError, ValueError, RevisionVerificationError)):
        other.export("option_contracts", None, out)
    assert (out / "option_contracts.revision.json").read_bytes() == before
    verify_revision(out, first)


def test_existing_corrupt_revision_is_not_reused(cne: LakeConfigurer, tmp_path: Path) -> None:
    provider = CnequityProvider(cne_bin=cne(default_lake()))
    out = tmp_path / "revision"
    record = provider.export("option_contracts", None, out)
    data = out / record.files[0].path
    data.write_bytes(b"corrupt")
    with pytest.raises(RevisionVerificationError):
        provider.export("option_contracts", None, out)
    assert data.read_bytes() == b"corrupt"


def test_concurrent_identical_publishers_reuse_complete_revision(
    cne: LakeConfigurer, tmp_path: Path
) -> None:
    provider = CnequityProvider(cne_bin=cne(default_lake()), source_version="0.25.0")
    out = tmp_path / "revision"
    with ThreadPoolExecutor(max_workers=2) as pool:
        futures = [pool.submit(provider.export, "option_contracts", None, out) for _ in range(2)]
        records = [f.result() for f in futures]
    assert records[0] == records[1]
    verify_revision(out, records[0])


def test_existing_unrelated_files_are_not_collected(cne: LakeConfigurer, tmp_path: Path) -> None:
    provider = CnequityProvider(cne_bin=cne(default_lake()))
    out = tmp_path / "revision"
    (out / "option_contracts").mkdir(parents=True)
    stale = out / "option_contracts" / "stale"
    stale.write_bytes(b"old")
    with pytest.raises((FileExistsError, ValueError, RevisionVerificationError)):
        provider.export("option_contracts", None, out)
    assert stale.read_bytes() == b"old"
    assert list((out / "option_contracts").iterdir()) == [stale]


def test_concurrent_distinct_publishers_preserve_one_complete_winner(
    cne: LakeConfigurer, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    binary = cne(default_lake())
    providers = [CnequityProvider(cne_bin=binary, source_version=v) for v in ("first", "second")]
    out = tmp_path / "revision"
    barrier = threading.Barrier(2)
    publish = provider_module._publish_no_replace

    def synchronized_publish(staging: Path, destination: Path) -> None:
        barrier.wait(timeout=30)
        publish(staging, destination)

    monkeypatch.setattr(provider_module, "_publish_no_replace", synchronized_publish)
    with ThreadPoolExecutor(max_workers=2) as pool:
        futures = [pool.submit(p.export, "option_contracts", None, out) for p in providers]
        successes, failures = [], []
        for future in futures:
            try:
                successes.append(future.result())
            except (FileExistsError, RevisionVerificationError) as exc:
                failures.append(exc)
    assert len(successes) == len(failures) == 1
    winner = successes[0]
    assert provider_module.load_receipt(out / "option_contracts.revision.json") == winner
    verify_revision(out, winner)
    assert not list(tmp_path.glob(".revision.staging-*"))


@pytest.mark.parametrize("failure", ["export", "coverage", "verify"])
def test_failures_leave_no_published_revision(
    cne: LakeConfigurer, tmp_path: Path, monkeypatch: pytest.MonkeyPatch, failure: str
) -> None:
    provider = CnequityProvider(cne_bin=cne(default_lake()))
    out = tmp_path / "revision"

    def fail(*args: object, **kwargs: object) -> None:
        raise RuntimeError(failure)

    if failure == "export":
        monkeypatch.setattr(provider, "_export_raw", fail)
    elif failure == "coverage":
        monkeypatch.setattr(provider, "_check_coverage", fail)
    else:
        monkeypatch.setattr(provider_module, "verify_revision", fail)
    with pytest.raises(RuntimeError, match=failure):
        provider.export("option_bars", Window(start=date(2024, 2, 1), end=date(2024, 2, 5)), out)
    assert not out.exists()
    assert not list(tmp_path.glob(".revision.staging-*"))


def test_unsupported_atomic_rename_fails_without_publishing(
    cne: LakeConfigurer, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    provider = CnequityProvider(cne_bin=cne(default_lake()))
    out = tmp_path / "revision"

    class Rename:
        def __call__(self, *args: object) -> int:
            ctypes.set_errno(errno.ENOSYS)
            return -1

    class Libc:
        renameat2 = Rename()

    monkeypatch.setattr(provider_module.ctypes, "CDLL", lambda *args, **kwargs: Libc())
    with pytest.raises(OSError) as exc:
        provider.export("option_contracts", None, out)
    assert exc.value.errno == errno.ENOSYS
    assert not out.exists()
    assert not list(tmp_path.glob(".revision.staging-*"))


def test_missing_atomic_rename_symbol_fails_explicitly(
    cne: LakeConfigurer, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    provider = CnequityProvider(cne_bin=cne(default_lake()))
    out = tmp_path / "revision"
    monkeypatch.setattr(provider_module.ctypes, "CDLL", lambda *args, **kwargs: object())
    with pytest.raises(OSError) as exc:
        provider.export("option_contracts", None, out)
    assert exc.value.errno == errno.ENOSYS
    assert not out.exists()
    assert not list(tmp_path.glob(".revision.staging-*"))


@pytest.mark.parametrize("replacement", ["symlink", "duplicate"])
def test_existing_receipt_must_be_secure_and_strict(
    cne: LakeConfigurer, tmp_path: Path, replacement: str
) -> None:
    provider = CnequityProvider(cne_bin=cne(default_lake()))
    out = tmp_path / "revision"
    provider.export("option_contracts", None, out)
    receipt = out / "option_contracts.revision.json"
    raw = receipt.read_text()
    if replacement == "symlink":
        other = tmp_path / "receipt.json"
        other.write_text(raw)
        receipt.unlink()
        receipt.symlink_to(other)
    else:
        receipt.write_text(raw.replace("{", '{"revision_id":"forged",', 1))
    with pytest.raises((FileExistsError, RevisionVerificationError)):
        provider.export("option_contracts", None, out)


def test_publication_does_not_use_whole_file_path_reads(
    cne: LakeConfigurer, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    provider = CnequityProvider(cne_bin=cne(default_lake()))

    def forbidden(self: Path) -> bytes:
        raise AssertionError("whole-file path read")

    monkeypatch.setattr(Path, "read_bytes", forbidden)
    out = tmp_path / "revision"
    provider.export("option_contracts", None, out)
    provider.export("option_contracts", None, out)


def test_new_publish_does_not_change_admitted_reader(cne: LakeConfigurer, tmp_path: Path) -> None:
    from joseph_dal import admit_revision

    provider = CnequityProvider(cne_bin=cne(default_lake()), source_version="0.25.0")
    old = tmp_path / "old"
    rec = provider.export("option_contracts", None, old)
    reader = admit_revision(old, (old / "option_contracts.revision.json").read_text(), rec)
    expected = reader.read_bytes(rec.files[0].path)
    with ThreadPoolExecutor(max_workers=2) as pool:
        publish = pool.submit(provider.export, "option_contracts", None, tmp_path / "new")
        read = pool.submit(reader.read_bytes, rec.files[0].path)
        assert read.result() == expected
        verify_revision(tmp_path / "new", publish.result())
