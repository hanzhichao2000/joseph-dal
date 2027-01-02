"""Cross-process pinned-snapshot verification cache."""

import json
import os

import pytest
from test_lake_snapshot import DEMAND, D, E, batch, publish
from test_manifest_replay import _minute_bundle

from joseph_dal import lake_snapshot, verify, verify_cache
from joseph_dal.lake_snapshot import read_snapshot


@pytest.fixture(autouse=True)
def isolated_process_state():
    lake_snapshot._clear_snapshot_pure_cache()
    lake_snapshot._clear_identity_cache()
    verify._clear_trusted_files()
    yield
    lake_snapshot._clear_snapshot_pure_cache()
    lake_snapshot._clear_identity_cache()
    verify._clear_trusted_files()


@pytest.fixture
def spot_inputs(tmp_path):
    return [batch(tmp_path / "a", "early", D, D), batch(tmp_path / "b", "late", D, E)]


def reset_process_state():
    lake_snapshot._clear_snapshot_pure_cache()
    lake_snapshot._clear_identity_cache()
    verify._clear_trusted_files()


def track_verified_files(monkeypatch):
    original = verify._verified_file
    calls = []

    def counted(*args, **kwargs):
        calls.append(args)
        return original(*args, **kwargs)

    monkeypatch.setattr(verify, "_verified_file", counted)
    return calls


def cache_file(pin):
    return verify_cache.cache_dir() / f"{pin}.json"


def receipt_relative(path):
    for parent in path.parents:
        if (parent / "receipt.json").exists():
            return path.relative_to(parent).as_posix()
    raise AssertionError(f"no receipt above {path}")


def minute_bundle(tmp_path, monkeypatch):
    monkeypatch.setattr(lake_snapshot, "_PURE_CACHE_MAX_ROWS", 8)
    root, pin, scope, _ = _minute_bundle(tmp_path, monkeypatch)
    return root, pin, scope


def test_hit_skips_hash(tmp_path, monkeypatch):
    root, pin, scope = minute_bundle(tmp_path, monkeypatch)
    first = read_snapshot(root, pin, scope)
    assert cache_file(pin).exists()
    reset_process_state()
    calls = track_verified_files(monkeypatch)
    assert read_snapshot(root, pin, scope) == first
    assert calls == []
    (entry,) = lake_snapshot._PURE_CACHE.values()
    assert entry.minute_index is not None
    memo = lake_snapshot._IDENTITY_MEMO[(root.resolve(), pin)]
    assert lake_snapshot._changed_identity(memo) is None


def test_modified_byte_rejected(tmp_path, monkeypatch, spot_inputs):
    pin = publish(tmp_path, spot_inputs)
    read_snapshot(tmp_path, pin, DEMAND)
    reset_process_state()
    parquet = next((tmp_path / "objects").rglob("*.parquet"))
    raw = parquet.read_bytes()
    parquet.write_bytes(raw[:-1] + bytes([raw[-1] ^ 0xFF]))
    calls = track_verified_files(monkeypatch)
    with pytest.raises(ValueError, match="digest mismatch"):
        read_snapshot(tmp_path, pin, DEMAND)
    assert len(calls) == 1
    assert calls[0][1].path == receipt_relative(parquet)


def test_touch_r_preserved_mtime_rejected_by_ctime(tmp_path, monkeypatch, spot_inputs):
    pin = publish(tmp_path, spot_inputs)
    read_snapshot(tmp_path, pin, DEMAND)
    reset_process_state()
    parquet = next((tmp_path / "objects").rglob("*.parquet"))
    raw = parquet.read_bytes()
    mtime = parquet.stat().st_mtime_ns
    parquet.write_bytes(raw[:-1] + bytes([raw[-1] ^ 0xFF]))
    os.utime(parquet, ns=(mtime, mtime))
    calls = track_verified_files(monkeypatch)
    with pytest.raises(ValueError, match="digest mismatch"):
        read_snapshot(tmp_path, pin, DEMAND)
    assert len(calls) == 1
    assert calls[0][1].path == receipt_relative(parquet)


def test_corrupt_cache_recomputes(tmp_path, monkeypatch, spot_inputs):
    pin = publish(tmp_path, spot_inputs)
    first = read_snapshot(tmp_path, pin, DEMAND)
    cache_file(pin).write_bytes(b"{corrupted")
    reset_process_state()
    calls = track_verified_files(monkeypatch)
    assert read_snapshot(tmp_path, pin, DEMAND) == first
    assert len(calls) > 0
    value = json.loads(cache_file(pin).read_bytes())
    assert value["pin"] == pin
    assert value["files"]


def test_full_verification_bypasses(tmp_path, monkeypatch, spot_inputs):
    pin = publish(tmp_path, spot_inputs)
    first = read_snapshot(tmp_path, pin, DEMAND)
    assert verify_cache.load(pin, tmp_path) is not None
    recorded = cache_file(pin).read_bytes()
    reset_process_state()
    monkeypatch.setenv("JOSEPH_DAL_FULL_VERIFICATION", "1")
    assert verify_cache.load(pin, tmp_path) is None
    calls = track_verified_files(monkeypatch)
    assert read_snapshot(tmp_path, pin, DEMAND) == first
    assert len(calls) > 0
    assert cache_file(pin).read_bytes() == recorded


def test_fork_child_keeps_cache(tmp_path, monkeypatch):
    root, pin, scope = minute_bundle(tmp_path, monkeypatch)
    first = read_snapshot(root, pin, scope)
    reset_process_state()
    calls = track_verified_files(monkeypatch)
    read_fd, write_fd = os.pipe()
    pid = os.fork()
    if pid == 0:
        status = 1
        try:
            rows = read_snapshot(root, pin, scope)
            os.write(write_fd, json.dumps([len(calls), rows == first]).encode())
            status = 0
        except (ValueError, OSError):
            os.write(write_fd, b"error")
        finally:
            os.close(write_fd)
        os._exit(status)
    os.close(write_fd)
    with os.fdopen(read_fd, "rb") as fh:
        reported = json.loads(fh.read())
    os.waitpid(pid, 0)
    assert reported == [0, True]


@pytest.mark.parametrize("restore", [False, True])
@pytest.mark.parametrize("full", [False, True])
def test_warm_reads_detect_drift_after_multiple_hits(
    tmp_path, monkeypatch, spot_inputs, restore, full
):
    pin = publish(tmp_path, spot_inputs)
    expected = read_snapshot(tmp_path, pin, DEMAND)
    if restore:
        reset_process_state()
    assert read_snapshot(tmp_path, pin, DEMAND) == expected
    if full:
        monkeypatch.setenv("JOSEPH_DAL_FULL_VERIFICATION", "1")
    calls = track_verified_files(monkeypatch)
    for _ in range(2):
        calls.clear()
        assert read_snapshot(tmp_path, pin, DEMAND) == expected
        if full:
            assert calls
    next((tmp_path / "objects").rglob("*.parquet")).write_bytes(b"changed")
    with pytest.raises(ValueError, match="changed|digest|mismatch"):
        read_snapshot(tmp_path, pin, DEMAND)


def _verification_file(tmp_path, monkeypatch, text):
    monkeypatch.setenv("XDG_CONFIG_HOME", str(tmp_path))
    for declaration in verify.VERIFICATION_DECLARATIONS:
        monkeypatch.delenv(declaration.name, raising=False)
    directory = tmp_path / "joseph"
    directory.mkdir()
    path = directory / ".env"
    path.write_text(text)
    path.chmod(0o600)
    return path


def test_standalone_verification_settings(tmp_path, monkeypatch, caplog):
    from joseph_api.env import Declaration, Registry

    from joseph_dal.exceptions import DalHostError

    registry = Registry()
    for item in verify.VERIFICATION_DECLARATIONS:
        assert item.owner == "dal"
        registry.register(item)
        registry.register(item)
    assert len(registry.finalize()) == 3
    registry.register(Declaration("mini", "JOSEPH_DAL_VERIFY_CACHE"))
    with pytest.raises(ValueError):
        registry.finalize()
    path = _verification_file(
        tmp_path,
        monkeypatch,
        "JOSEPH_DAL_PERSONAL_RESEARCH=1\nJOSEPH_DAL_FULL_VERIFICATION=0\n"
        f"JOSEPH_DAL_VERIFY_CACHE={tmp_path / 'from-file'}\n",
    )
    with verify.verification_scope(controlled=True):
        assert not verify._full_verification()
        assert verify_cache.cache_dir() == tmp_path / "from-file"
        with verify_cache.personal_replay("a" * 64):
            assert verify_cache.personal_key() == "a" * 64
        monkeypatch.setenv("JOSEPH_DAL_FULL_VERIFICATION", "1")
        monkeypatch.setenv("JOSEPH_DAL_VERIFY_CACHE", str(tmp_path / "from-environment"))
        assert not verify._full_verification()
        assert verify_cache.cache_dir() == tmp_path / "from-file"
    with (
        pytest.raises(DalHostError, match="Disallowed environment"),
        verify.verification_scope(controlled=True),
    ):
        pytest.fail("must fail during configuration")
    with verify_cache.personal_replay("a" * 64):
        assert verify._full_verification()
        assert verify_cache.personal_key() is None
        assert verify_cache.cache_dir() == tmp_path / "from-environment"
    assert "JOSEPH_DAL_VERIFY_CACHE file environment" in caplog.text
    assert "from-environment" not in caplog.text
    path.chmod(0o644)
    with pytest.raises(DalHostError, match="Unsafe shared file"):
        verify.verification_settings()


@pytest.mark.parametrize(
    "name,value",
    [
        ("JOSEPH_DAL_PERSONAL_RESEARCH", "maybe"),
        ("JOSEPH_DAL_FULL_VERIFICATION", "yes"),
        ("JOSEPH_DAL_VERIFY_CACHE", "  "),
    ],
)
def test_invalid_verification_settings_fail_before_read(tmp_path, monkeypatch, name, value):
    from joseph_dal.exceptions import DalHostError

    _verification_file(tmp_path, monkeypatch, "")
    monkeypatch.setenv(name, value)
    with pytest.raises(DalHostError, match=name) as exc:
        verify.verification_settings()
    assert value not in str(exc.value)


def test_cache_root_scopes_in_memory_trust(tmp_path, monkeypatch):
    from test_manifest_replay import D1

    from joseph_dal import admit_capabilities

    _verification_file(tmp_path, monkeypatch, "JOSEPH_DAL_PERSONAL_RESEARCH=1\n")
    a, b = tmp_path / "one", tmp_path / "two"
    monkeypatch.setenv("JOSEPH_DAL_VERIFY_CACHE", str(a))
    root, pin, cells, request = _minute_bundle(tmp_path, monkeypatch)
    cap = cells[0].capability_id
    key = lake_snapshot._capability_key(root, pin, cap)
    reset_process_state()
    first = request("first", D1)
    original = list(admit_capabilities(first).events(cap))
    assert len(list((a / "personal-v1").glob("*.json"))) == 1
    monkeypatch.setenv("JOSEPH_DAL_VERIFY_CACHE", str(b))
    with verify_cache.personal_replay(first.manifest.sha256):
        assert lake_snapshot._cached_snapshot(key) is None
    assert list(admit_capabilities(request("second", D1)).events(cap)) == original
    assert len(list((b / "personal-v1").glob("*.json"))) == 1
    monkeypatch.delenv("JOSEPH_DAL_VERIFY_CACHE")
    monkeypatch.setenv("JOSEPH_DAL_PERSONAL_RESEARCH", "0")
    with verify_cache.personal_replay(first.manifest.sha256):
        assert verify_cache.personal_key() is None
        assert lake_snapshot._cached_snapshot(key) is None
