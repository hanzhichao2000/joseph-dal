from pathlib import Path

import pytest

from joseph_dal.pull_profiles import resolve


def fixture(root: Path) -> dict:
    (root / "datasets.d").mkdir()
    (root / "sources.d").mkdir()
    (root / "config.toml").write_text(
        'version = 2\n[pull]\ndatasets = ["etf", "index-futures"]\nend = "latest"\nprogress = true\n'
    )
    (root / "datasets.d/etf.toml").write_text("""version = 2
id = "etf"
asset = "etf"
market = "CN"
timezone = "Asia/Shanghai"
frequency = ["1d"]
exchanges = ["SSE", "SZSE"]
universe = "all"
start = "2023-11-26"
purpose = "research"
[sources]
calendar = "cne"
catalog = "cne"
daily = "acme"
""")
    (root / "datasets.d/index-futures.toml").write_text("""version = 2
id = "index-futures"
asset = "futures"
market = "CN"
timezone = "Asia/Shanghai"
frequency = ["1d", "1m", "5m"]
exchanges = ["CFFEX"]
products = ["IF", "IH", "IC", "IM"]
universe = "verified-index-roster"
start = "2016-01-04"
purpose = "research"
[sources]
calendar = "acme"
membership = "acme"
catalog = "ifind"
daily = "ifind"
minute = "acme"
terms = "acme"
""")
    for provider in ("acme", "cne", "ifind"):
        (root / f"sources.d/{provider}.toml").write_text(
            f'version = 2\nid = "{provider}"\nprovider = "{provider}"\n'
        )
    policy: dict = {"bindings": {}, "allowed_targets": ["public"]}
    for provider, asset, roles in (
        ("cne", "etf", {"calendar": [], "catalog": []}),
        ("acme", "etf", {"daily": ["calendar", "catalog"]}),
        (
            "acme",
            "futures",
            {
                "calendar": [],
                "membership": [],
                "minute": ["calendar", "membership"],
                "terms": [],
            },
        ),
        (
            "ifind",
            "futures",
            {"catalog": [], "daily": ["calendar", "membership", "catalog"]},
        ),
    ):
        for role, depends in roles.items():
            policy["bindings"].setdefault(provider, {}).setdefault(asset, {})[role] = {
                "plugin": "synthetic",
                "version": "1",
                "account": "private-account",
                "target": "public",
                "fields": ["value"],
                "depends": depends,
            }
    return policy


def test_resolve_and_source_closure(tmp_path: Path) -> None:
    policy = fixture(tmp_path)
    result = resolve(tmp_path / "config.toml", policy)
    assert [item["id"] for item in result["datasets"]] == ["etf", "index-futures"]
    assert result["end"] == "latest" and result["progress"] is True
    assert len(result["digest"]) == 64
    assert "private-account" not in str(result)
    sub = resolve(tmp_path / "config.toml", policy, "index-futures", "ifind")
    assert sub["datasets"][0]["sources"] == {
        "calendar": "acme",
        "membership": "acme",
        "catalog": "ifind",
        "daily": "ifind",
    }
    with pytest.raises(ValueError, match="no matching output"):
        resolve(tmp_path / "config.toml", policy, "all", "ifind")


def test_invalid_and_unreferenced(tmp_path: Path) -> None:
    policy = fixture(tmp_path)
    (tmp_path / "datasets.d/unused.toml").write_text("invalid toml = [")
    assert len(resolve(tmp_path / "config.toml", policy)["datasets"]) == 2
    path = tmp_path / "sources.d/cne.toml"
    path.write_text(path.read_text() + 'secret = "do not show"\n')
    with pytest.raises(ValueError, match="unknown fields"):
        resolve(tmp_path / "config.toml", policy)


def test_cycle_and_missing_binding(tmp_path: Path) -> None:
    policy = fixture(tmp_path)
    policy["bindings"]["cne"]["etf"]["calendar"]["depends"] = ["daily"]
    with pytest.raises(ValueError, match="cycle"):
        resolve(tmp_path / "config.toml", policy)
    policy = fixture_policy_reset(policy)
    del policy["bindings"]["ifind"]["futures"]["daily"]
    with pytest.raises(ValueError, match="binding"):
        resolve(tmp_path / "config.toml", policy, "etf")


def fixture_policy_reset(policy: dict) -> dict:
    policy["bindings"]["cne"]["etf"]["calendar"]["depends"] = []
    return policy


def test_references_and_target_rejected(tmp_path: Path) -> None:
    policy = fixture(tmp_path)
    path = tmp_path / "config.toml"
    original = path.read_text()
    path.write_text(original.replace('["etf", "index-futures"]', '["etf", "etf"]'))
    with pytest.raises(ValueError):
        resolve(path, policy)
    path.write_text(original + '\n[lake]\nroot = "other"\n')
    with pytest.raises(ValueError, match="unauthorized"):
        resolve(path, policy)
    path.write_text(original)
    source = tmp_path / "sources.d/cne.toml"
    source.unlink()
    external = tmp_path.parent / "outside-profile.toml"
    external.write_text('version = 2\nid = "cne"\nprovider = "cne"\n')
    source.symlink_to(external)
    with pytest.raises(ValueError, match="reference"):
        resolve(path, policy)


def test_optional_start_providers_and_required_dependencies(tmp_path: Path) -> None:
    policy = fixture(tmp_path)
    path = tmp_path / "datasets.d/etf.toml"
    path.write_text(path.read_text().replace('start = "2023-11-26"\n', ""))
    item = resolve(tmp_path / "config.toml", policy, "etf")["datasets"][0]
    assert item["start"] is None
    assert item["providers"] == {"calendar": "cne", "catalog": "cne", "daily": "acme"}
    policy["bindings"]["acme"]["futures"]["minute"]["depends"] = []
    with pytest.raises(ValueError, match="required dependencies"):
        resolve(tmp_path / "config.toml", policy)
