import json
from datetime import date, datetime, time

import pytest
from joseph_dal_lake.market_plan import Driver

from joseph_dal import cli, market_cli
from joseph_dal.sync import window

DAY = "2024-02-29"
SCOPE = ["--start", DAY, "--end", DAY, "--json"]


@pytest.fixture
def env(tmp_path, monkeypatch):
    path = tmp_path / "intent.toml"
    path.write_text("""version = 1
[[demand]]
id = "cn-etf"
enabled = true
asset = "etf"
market = "CN"
exchanges = ["SSE", "SZSE"]
timezone = "Asia/Shanghai"
frequency = "1d"
fields = ["open","high","low","close","volume","amount"]
adjustment = "raw"
universe = "all"
sources = ["demo"]
purpose = "research"
""")
    policy = {
        "version": 1,
        "config": str(path),
        "max_days": 36525,
        "markets": {"CN": {"exchanges": ["SSE", "SZSE"], "timezone": "Asia/Shanghai"}},
        "purposes": ["research"],
        "planner": "plan",
        "plugins": {"plan": {}, "directory": {}},
        "sources": {"demo": {"enabled": True}},
        "bindings": [
            {
                "plugin": "directory",
                "root": str(tmp_path),
                "market": "CN",
                "exchanges": ["SSE", "SZSE"],
                "asset": "etf",
                "timezone": "Asia/Shanghai",
                "purposes": ["research"],
                "allow_dependency_store": True,
            }
        ],
        "dependency_root": str(tmp_path / "lake"),
    }
    data = {
        "revision": "v1",
        "calendar": [
            {"day": DAY, "is_trading": True, "source": "test", "known_at": DAY + "T12:00:00+08:00"}
        ],
        "candidates": [],
    }
    monkeypatch.setattr(market_cli, "load_policy", lambda: policy)
    monkeypatch.setattr(market_cli, "entry", lambda name, expected: name)
    monkeypatch.setattr(
        market_cli, "_load_entry_point", lambda key: Driver if key == "plan" else lambda root: data
    )
    return policy, data


def test_stage_reuse_and_reject_stale(tmp_path, env, capsys):
    cmd = ["calendar", "update", *SCOPE]

    def call(*extra):
        assert cli.main([*cmd, *extra]) == 0
        return json.loads(capsys.readouterr().out)

    preview = call()
    live = ["--live", "--plan-digest", preview["plan_digest"]]
    assert preview["ready"] and not (tmp_path / "lake").exists()
    env[1]["revision"] = "changed"
    assert cli.main(cmd + live) == 1
    assert not (tmp_path / "lake").exists()
    env[1]["revision"] = "v1"
    done = call(*live)
    assert len(done["pins"]) == 2 and not done["market_complete"]
    assert cli.main(cmd + live) == 1
    assert call("--live", "--plan-digest", call()["plan_digest"])["delivery"] == done["delivery"]


def test_queries(env, capsys, tmp_path):
    for cmd in (
        "config validate",
        "plugin list",
        "lake gaps",
        "universe show",
        "pull etf",
        "pull update --discover",
    ):
        assert cli.main([*cmd.split(), *SCOPE]) == 0
        output = capsys.readouterr()
        if cmd.startswith("pull "):
            assert output.err.startswith(f"Config | {tmp_path / 'intent.toml'}\n")
        record = json.loads(output.out)
        assert not record.get("complete") and not record.get("requests")
    assert cli.main(["pull", "all", "--discover", "--live", "--plan-digest", "abc"]) == 1
    assert not (tmp_path / "lake").exists()


def test_limits(env, monkeypatch, tmp_path):
    assert window(datetime(2024, 2, 29), time.min, None, date(2024, 2, 28)) == (
        date(2023, 2, 28),
        date(2024, 2, 28),
    )
    monkeypatch.setattr(market_cli, "entry", lambda *args: None)
    monkeypatch.setattr(market_cli, "_load_entry_point", lambda ep: pytest.fail())
    assert cli.main(["pull", "etf", *SCOPE]) == 1
    assert cli.main(["calendar", "status", "--start", "1900-01-01"]) == 1
    with (tmp_path / "intent.toml").open("a") as f:
        f.write('\nextra="forbidden"')
    assert cli.main(["config", "validate"]) == 1


def test_calendar_reversal(env, capsys):
    cmd = ["calendar", "update", *SCOPE]
    assert cli.main(cmd) == 0
    digest = json.loads(capsys.readouterr().out)["plan_digest"]
    assert cli.main([*cmd, "--live", "--plan-digest", digest]) == 0
    capsys.readouterr()
    env[1]["calendar"][0]["is_trading"] = False
    assert cli.main(cmd) == 0
    report = json.loads(capsys.readouterr().out)
    assert not report["ready"] and report["scopes"][0]["calendar"] == {"conflict": 1}


@pytest.mark.parametrize("existing", [False, True])
def test_revoke_at_commit(env, capsys, monkeypatch, tmp_path, existing):
    from joseph_dal_lake import market_delivery

    cmd = ["calendar", "update", *SCOPE]

    def approve():
        assert cli.main(cmd) == 0
        return [*cmd, "--live", "--plan-digest", json.loads(capsys.readouterr().out)["plan_digest"]]

    if existing:
        assert cli.main(approve()) == 0
        capsys.readouterr()
    approved = approve()
    original = market_delivery._check_pins

    def revoke(*args):
        original(*args)
        env[0]["bindings"][0]["allow_dependency_store"] = False

    monkeypatch.setattr(market_delivery, "_check_pins", revoke)
    assert cli.main(approved) == 1
    assert bool(market_delivery.read(tmp_path / "lake")) == existing


@pytest.fixture
def local_profile(tmp_path, env, monkeypatch):
    p, data = env
    with (tmp_path / "intent.toml").open("a") as f:
        f.write('\nlocal_imports=["archive"]\n')
    p.update(auto_local=True, discover_default=True)
    p["plugins"]["reader"] = {}
    p["sources"]["demo"].update(
        transport="file", persist_local=True, purpose="research", semantics="observed"
    )
    p["local_imports"] = {
        "archive": {
            "enabled": True,
            "input": str(tmp_path),
            "target": str(tmp_path / "target"),
            "leaf_source": "cne",
            "source": "demo",
            "demand": "cn-etf",
            "asset": "etf",
            "market": "CN",
            "exchanges": ["SSE", "SZSE"],
            "frequency": "1d",
            "purpose": "research",
            "semantics": "observed",
            "plugin": "reader",
            "max_rows": 20,
        }
    }
    monkeypatch.setattr(market_cli, "default_profile", lambda args: True)

    def load(root, start, end, exchange):
        return [
            {
                "symbol": "510050.SH" if exchange == "SSE" else "159001.SZ",
                "day": DAY,
                "open": 10,
                "high": 12,
                "low": 9,
                "close": 11,
                "volume": 100,
                "amount": None,
                "received_at": DAY + "T16:00:00+08:00",
                "revision": "fixture",
            }
        ]

    monkeypatch.setattr(
        market_cli,
        "_load_entry_point",
        lambda key: {"reader": load, "plan": Driver, "directory": lambda root: data}[key],
    )
    return p


def test_local_import_cli(local_profile, tmp_path, capsys):
    cmd = ["pull", "all", *SCOPE]
    for switch in ("--discover", "--preview"):
        assert cli.main([*cmd, switch]) == 0
        assert not (tmp_path / "target").exists()
        assert "local_added" not in json.loads(capsys.readouterr().out)
    assert cli.main(cmd) == 2
    result = json.loads(capsys.readouterr().out)
    assert result["local_added"] == result["local_verified"] == 2
    assert not result["complete"] and result["requests"] == 0
    assert all(r["without_amount"] == 1 for r in result["observations"])
    assert cli.main(["pull", "update", *SCOPE]) == 2
    again = json.loads(capsys.readouterr().out)
    assert again["local_added"] == 0 and again["local_verified"] == 2
    assert [r["pin"] for r in result["observations"]] == [r["pin"] for r in again["observations"]]


@pytest.mark.parametrize(
    "key,value",
    [("enabled", False), ("persist_local", None), ("transport", "network"), ("purpose", "other")],
)
def test_local_rights(local_profile, tmp_path, key, value):
    local_profile["sources"]["demo"][key] = value
    assert cli.main(["pull", "all", *SCOPE]) == 1
    assert not (tmp_path / "target").exists()


def test_local_partial_retry(local_profile, tmp_path, capsys, monkeypatch):
    from joseph_dal_lake import market_import

    original = market_import.apply_rows

    def stop(root, source, exchange, *args):
        if exchange == "SZSE":
            raise ValueError("interrupted")
        return original(root, source, exchange, *args)

    monkeypatch.setattr(market_import, "apply_rows", stop)
    assert cli.main(["pull", "all", *SCOPE]) == 1
    capsys.readouterr()
    monkeypatch.setattr(market_import, "apply_rows", original)
    assert cli.main(["pull", "update", *SCOPE]) == 2
    result = json.loads(capsys.readouterr().out)
    assert result["local_added"] == 1 and result["local_verified"] == 2
    assert result["observations"][0]["added"] == 0


@pytest.mark.parametrize("mode", ["all", "update"])
def test_config_override(local_profile, tmp_path, capsys, monkeypatch, mode):
    import shlex

    profile = tmp_path / "other profile.toml"
    default = tmp_path / "intent.toml"
    profile.write_bytes(default.read_bytes())
    default.write_text("invalid")
    monkeypatch.chdir(tmp_path)
    cmd = ["pull", mode, "--config", profile.name, *SCOPE]
    assert cli.main([*cmd, "--preview"]) == 0
    result = json.loads(capsys.readouterr().out)
    assert result["config"] == str(profile)
    resume = shlex.split(result["resume"])
    assert resume[resume.index("--config") + 1] == str(profile)
    assert cli.main(cmd) == 2
    assert json.loads(capsys.readouterr().out)["local_verified"] == 2
    assert cli.main(["config", "show", "--config", profile.name, "--json"]) == 0
    assert json.loads(capsys.readouterr().out)["config"] == str(profile)
    profile.write_text(profile.read_text().replace('local_imports=["archive"]', ""))
    assert cli.main(cmd) == 1
    assert cli.main(["pull", mode, "--config", "missing.toml"]) == 1


@pytest.mark.parametrize("mode", ["all", "update"])
def test_bound_pull_driver(env, monkeypatch, mode):
    policy, _ = env
    demand = market_cli.config(policy)[0]
    route = {
        "plugin": "directory",
        "demand_digest": market_cli._digest(demand),
        "allow_apply": True,
        "start": DAY,
    }
    policy["pull_drivers"] = {demand["id"]: route}
    calls = []
    monkeypatch.setattr(
        market_cli, "_load_entry_point", lambda ep: lambda **kw: calls.append(kw) or 0
    )
    cmd = ["pull", mode, "--config", policy["config"], *SCOPE]
    for flag in ("--preview", "--offline", "--discover"):
        assert cli.main([*cmd, flag]) == 0
        assert calls[-1]["apply"] is False
    assert cli.main(cmd) == 0
    assert calls[-1]["apply"] and calls[-1]["mode"] == mode
    for flag in (
        ["--source", "other"],
        ["--max-requests", "1"],
        ["--as-of", DAY + "T12:00:00+08:00"],
    ):
        assert cli.main([*cmd, *flag]) == 1
    route["allow_apply"] = False
    assert cli.main(cmd) == 1
    route["demand_digest"] = "bad"
    assert cli.main([*cmd, "--preview"]) == 1
    assert len(calls) == 4


def test_profile_window_default_and_bounds(local_profile, capsys):
    local_profile["profile_windows"] = {"archive": [DAY, DAY]}
    local_profile["calendar_window"] = True
    cmd = ["pull", "all", "--preview", "--json"]
    assert cli.main(cmd) == 0
    report = json.loads(capsys.readouterr().out)
    assert DAY in report["resume"]
    assert cli.main(["pull", "all", "--offline", "--json"]) == 0
    assert "local_added" not in json.loads(capsys.readouterr().out)
    assert cli.main([*cmd, "--start", "2024-02-28"]) == 1
    assert cli.main([*cmd, "--end", "2024-03-01"]) == 1
