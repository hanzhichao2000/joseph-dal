import json
import sys
from concurrent.futures import ThreadPoolExecutor

import pytest
from joseph_dal_lake.library import LakeLibrary, _read_verified_manifest
from joseph_dal_lake.observations import append, read


def row(symbol="510050.SH", day="2025-01-02", amount=None):
    return {
        "symbol": symbol,
        "day": day,
        "open": 10,
        "high": 12,
        "low": 9,
        "close": 11,
        "volume": 100,
        "amount": amount,
        "received_at": "2025-01-02T16:00:00+08:00",
        "revision": "source-revision-1",
    }


def test_snapshot_and_pin_replay(tmp_path):
    assert read(tmp_path, "cne", "SSE") == (None, [])
    first = row()
    pin1 = append(tmp_path, "cne", "SSE", [first], None)
    assert read(tmp_path, "cne", "SSE", pin1) == (pin1, [first])
    assert append(tmp_path, "cne", "SSE", [first], pin1) == pin1
    second = row(day="2025-01-03", amount=1100)
    pin2 = append(tmp_path, "cne", "SSE", [second], pin1)
    assert pin2 != pin1
    leaf = tmp_path / "daily-observations-cne/CN/SSE/customized-data"
    lib = LakeLibrary(tmp_path, create=False)
    rel = leaf.relative_to(tmp_path).as_posix()
    assert lib._record_path(rel, pin1).is_file()
    assert lib._record_path(rel, pin2).is_file()
    assert _read_verified_manifest(leaf, pin2)["parent"] == pin1
    assert read(tmp_path, "cne", "SSE", pin2) == (pin2, [first, second])
    assert read(tmp_path, "cne", "SSE", pin1) == (pin1, [first])
    with pytest.raises(ValueError, match="stale parent"):
        append(tmp_path, "cne", "SSE", [second], pin1)
    with pytest.raises(ValueError, match="conflicting"):
        append(tmp_path, "cne", "SSE", [dict(first, close=10)], pin2)
    assert read(tmp_path, "cne", "SSE") == (pin2, [first, second])


def test_separate_source_exchange_and_no_spot_bar(tmp_path):
    a, b = row(), row(symbol="159001.SZ")
    pin_a = append(tmp_path, "cne", "SSE", [a], None)
    pin_b = append(tmp_path, "akshare", "SZSE", [b], None)
    assert read(tmp_path, "cne", "SSE") == (pin_a, [a])
    assert read(tmp_path, "akshare", "SZSE") == (pin_b, [b])
    assert not list(tmp_path.glob("**/spot-bar/CURRENT"))


@pytest.mark.parametrize(
    "key,value",
    [
        ("amount", -1),
        ("volume", True),
        ("high", 8),
        ("received_at", "2025-01-02T16:00:00"),
        ("revision", ""),
        ("symbol", "159001.SZ"),
    ],
)
def test_invalid_input_before_any_write(tmp_path, key, value):
    value_row = dict(row(), **{key: value})
    with pytest.raises((ValueError, TypeError)):
        append(tmp_path, "cne", "SSE", [value_row], None)
    assert not list(tmp_path.iterdir())


def test_duplicate_input_rejected(tmp_path):
    with pytest.raises(ValueError, match="duplicate"):
        append(tmp_path, "cne", "SSE", [row(), row()], None)


def test_competing_parent(tmp_path):
    pin = append(tmp_path, "cne", "SSE", [row()], None)

    def publish(day):
        try:
            return append(tmp_path, "cne", "SSE", [row(day=day)], pin)
        except (ValueError, RuntimeError, OSError):
            return None

    with ThreadPoolExecutor(max_workers=2) as executor:
        outcomes = list(executor.map(publish, ["2025-01-03", "2025-01-06"]))
    assert sum(result is not None for result in outcomes) == 1
    current, data = read(tmp_path, "cne", "SSE")
    assert current in outcomes and len(data) == 2


@pytest.mark.parametrize("stage", ["registration", "index"])
def test_recover_interrupted_registration(tmp_path, monkeypatch, stage):
    from joseph_dal_lake import library
    from joseph_dal_lake.observations import _indexed

    def fail(*args, **kwargs):
        raise RuntimeError("power loss")

    with monkeypatch.context() as m:
        if stage == "registration":
            m.setattr(library, "_verify_registration", fail)
        else:
            m.setattr(library.LakeLibrary, "_record_index_unlocked", fail)
        with pytest.raises(RuntimeError, match="power loss"):
            append(tmp_path, "cne", "SSE", [row()], None)
    pin, rows = read(tmp_path, "cne", "SSE")
    assert pin and rows == [row()]
    lib = library.LakeLibrary(tmp_path)
    assert append(tmp_path, "cne", "SSE", [], pin) == pin
    records = list(lib.registrations_dir.rglob("*.json"))
    assert len(records) == 1
    reg = library._verify_registration_file(tmp_path, records[0])
    assert reg.pin == pin and _indexed(lib, reg)
    assert read(tmp_path, "cne", "SSE") == (pin, rows)


@pytest.mark.parametrize("exchange,symbol", [("SSE", "510050.SH"), ("SZSE", "159001.SZ")])
def test_legacy_market_pin_update_and_append(tmp_path, monkeypatch, exchange, symbol):
    from dataclasses import replace

    from joseph_dal_lake import library

    publish = library.publish_snapshot

    def legacy_publish(*args, **kwargs):
        kwargs["cutover"] = replace(kwargs["cutover"], market=exchange)
        return publish(*args, **kwargs)

    first = row(symbol=symbol)
    with monkeypatch.context() as m:
        m.setattr(library, "publish_snapshot", legacy_publish)
        old_pin = append(tmp_path, "cne", exchange, [first], None)
    leaf = tmp_path / "daily-observations-cne" / "CN" / exchange / "customized-data"
    assert _read_verified_manifest(leaf, old_pin)["cutover"]["market"] == exchange
    assert read(tmp_path, "cne", exchange, old_pin) == (old_pin, [first])
    assert append(tmp_path, "cne", exchange, [first], old_pin) == old_pin
    second = row(symbol=symbol, day="2025-01-03")
    new_pin = append(tmp_path, "cne", exchange, [second], old_pin)
    assert _read_verified_manifest(leaf, new_pin)["cutover"]["market"] == "CN"
    assert read(tmp_path, "cne", exchange, new_pin) == (new_pin, [first, second])
    assert read(tmp_path, "cne", exchange, old_pin) == (old_pin, [first])


def test_read_rejects_wrong_market(tmp_path, monkeypatch):
    from dataclasses import replace

    from joseph_dal_lake import library

    publish = library.publish_snapshot

    def wrong_market_publish(*args, **kwargs):
        kwargs["cutover"] = replace(kwargs["cutover"], market="SZSE")
        return publish(*args, **kwargs)

    with monkeypatch.context() as m:
        m.setattr(library, "publish_snapshot", wrong_market_publish)
        with pytest.raises(ValueError, match="snapshot exchange mismatch"):
            append(tmp_path, "cne", "SSE", [row()], None)
    with pytest.raises(ValueError, match="snapshot exchange mismatch"):
        read(tmp_path, "cne", "SSE")


@pytest.fixture
def personal_profile(tmp_path, monkeypatch):
    monkeypatch.setenv("HOME", str(tmp_path))
    monkeypatch.setattr(sys, "prefix", str(tmp_path / "install"))
    policy = tmp_path / "install/etc/joseph-dal"
    policy.mkdir(parents=True)
    root = tmp_path / "data/private/ashareapi-etf/lake"
    (policy / "sync-defaults.json").write_text(
        json.dumps({"dataset": "personal-etf", "root": str(root)})
    )
    return root


def test_private_source_identity_and_permissions(tmp_path, personal_profile):
    from joseph_dal_lake.observations import _identity

    root = personal_profile
    assert _identity(root, "ashareapi-qfq", "SSE")[1] == "daily-observations-ashareapi-qfq"
    with pytest.raises(ValueError, match="private lake root"):
        read(tmp_path, "ashareapi-qfq", "SSE")
    root.mkdir(parents=True, mode=0o700)
    for directory in (root.parent, root.parent.parent):
        directory.chmod(0o700)
    assert read(root, "ashareapi-qfq", "SSE") == (None, [])
    root.chmod(0o755)
    with pytest.raises(ValueError, match="unsafe private"):
        read(root, "ashareapi-qfq", "SSE")


def test_private_source_rejects_symlink(tmp_path, personal_profile):
    base = tmp_path / "data"
    base.mkdir(parents=True)
    target = tmp_path / "target"
    target.mkdir()
    (base / "private").symlink_to(target, target_is_directory=True)
    root = base / "private/ashareapi-etf/lake"
    with pytest.raises(ValueError, match="symlink"):
        read(root, "ashareapi-qfq", "SSE")


def test_personal_session_order_independent_of_receipt_order(personal_profile):
    root = personal_profile
    rows = [
        dict(row(s, day, 1000), received_at=f"2026-01-08T1{i}:00:00+08:00")
        for i, s in enumerate(("510050.SH", "510300.SH"))
        for day in ("2025-01-02", "2025-01-03")
    ]
    pin = append(root, "ashareapi-qfq", "SSE", rows, None)
    assert read(root, "ashareapi-qfq", "SSE", pin) == (pin, rows)


def test_native_month_partition_names():
    from joseph_dal_lake.observations import _native_base

    assert _native_base("acme-native-202612") == "acme-native"
    assert _native_base("ifind-native-202612") == "ifind-native"
    for unchanged in ["acme-native", "acme-native-202613", "acme-native-202600", "cne"]:
        assert _native_base(unchanged) == unchanged


@pytest.fixture
def native_profile(tmp_path, monkeypatch):
    monkeypatch.setenv("HOME", str(tmp_path))
    monkeypatch.setattr(sys, "prefix", str(tmp_path / "install"))
    root = tmp_path / "data/private/acme-etf/lake"
    policy = tmp_path / "install/etc/joseph-dal"
    policy.mkdir(parents=True)
    binding = {"source": "acme", "leaf_source": "acme-native", "target": str(root)}

    def register(local_imports):
        (policy / "discovery.json").write_text(json.dumps({"local_imports": local_imports}))

    register({"acme-daily": binding})
    return root, binding, register


def test_registered_native_source_identity(native_profile):
    from joseph_dal_lake.observations import _identity

    root, _, _ = native_profile
    path, family, _ = _identity(root, "acme-native-202612", "SSE")
    assert path == root
    assert family == "daily-observations-acme-native-202612"
    assert _identity(root, "acme-native", "SSE")[1] == "daily-observations-acme-native"


def test_native_source_rejects_unexpected_root(native_profile):
    from joseph_dal_lake.observations import _identity

    root, binding, register = native_profile
    for field, value in (
        ("source", "other"),
        ("leaf_source", "other-native"),
        ("target", str(root.parent)),
    ):
        register({"acme-daily": dict(binding, **{field: value})})
        with pytest.raises(ValueError, match="unexpected private native observation root"):
            _identity(root, "acme-native-202612", "SSE")
    register({"acme-daily": binding})
    with pytest.raises(ValueError, match="unexpected private native observation root"):
        _identity(root / "elsewhere", "acme-native-202612", "SSE")


def test_unregistered_or_degenerate_native_source_is_rejected(tmp_path, monkeypatch):
    from joseph_dal_lake.observations import _identity

    monkeypatch.setenv("HOME", str(tmp_path))
    monkeypatch.setattr(sys, "prefix", str(tmp_path / "install"))
    policy = tmp_path / "install/etc/joseph-dal"
    policy.mkdir(parents=True)
    for degenerate in ("-native", "-native-202612", "Acme-native-202612", "acme_native-202612"):
        with pytest.raises(ValueError, match="unsupported source or exchange"):
            _identity(tmp_path / "lake", degenerate, "SSE")
    (policy / "discovery.json").write_text(json.dumps({"local_imports": {}}))
    with pytest.raises(ValueError, match="unregistered private native observation source"):
        _identity(tmp_path / "data/private/acme-etf/lake", "acme-native-202612", "SSE")
    (policy / "discovery.json").write_text(json.dumps([]))
    with pytest.raises(ValueError, match="unregistered private native observation source"):
        _identity(tmp_path / "data/private/acme-etf/lake", "acme-native-202612", "SSE")
    for malformed in ({"acme-daily": "oops"}, {"acme-daily": {"source": "acme"}}):
        (policy / "discovery.json").write_text(json.dumps({"local_imports": malformed}))
        with pytest.raises(ValueError, match="unregistered private native observation source"):
            _identity(tmp_path / "data/private/acme-etf/lake", "acme-native-202612", "SSE")
