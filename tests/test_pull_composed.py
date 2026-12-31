"""Synthetic plugin and temporary Lake. Also run against the installed console script."""

import json
import os
import subprocess
from pathlib import Path

import pytest
from joseph_dal_lake import observations
from test_market_delivery import row
from test_pull_evidence import fixture as evidence
from test_pull_profiles import fixture

from joseph_dal import cli, pull_cli, pull_runtime
from joseph_dal.sync import _digest

FIRST, LAST = "2024-02-28", "2024-02-29"


class Adapter:
    def __init__(self, binding, target):
        self.b = binding
        self.root = Path(target)

    def path(self, scope):
        return self.root / (scope["dataset"]["asset"] + "-" + scope["role"])

    def snapshot(self, scope):
        leaf = self.path(scope)
        if leaf.name == "etf-daily":
            pin, rows = observations.read(leaf, "cne", "SSE")
            if pin:
                assert observations.read(leaf, "cne", "SSE", pin) == (pin, rows)
            return pin, {r["day"]: r["revision"] for r in rows}
        data = json.loads(leaf.read_bytes()) if leaf.exists() else {}
        return (_digest(data) if data else None), data

    def inspect(self, scope):
        pin, data = self.snapshot(scope)
        expected = {d: "r1" for d in [FIRST, LAST] if scope["start"] <= d <= scope["end"]}
        groups = scope["dataset"]["products"] or scope["dataset"]["exchanges"]
        coordinates = {d: [d + "/" + g for g in groups] for d in expected}
        schedule = {
            key: {
                "calendar": "open",
                "clock": "verified",
                "published": d + "T15:00:00+08:00",
                "session": {
                    "status": "open",
                    "evidence": ["fixed"],
                    "spans": [
                        {
                            "start": d + "T14:55:00+08:00",
                            "end": d + "T15:00:00+08:00",
                            "label": "end",
                        }
                    ],
                },
            }
            for d, keys in coordinates.items()
            for key in keys
        }
        return {
            "schedule": schedule,
            "ready": True,
            "historical_complete": self.b.get("history", True),
            "revision": "fixed",
            "evidence": evidence(scope["start"], scope["end"]),
            "partitions": [
                {
                    "partition": "sample",
                    "coordinates": coordinates,
                    "verified": data,
                    "expected": expected,
                    "parent": pin,
                    "sealed_missing": [],
                    "revision": "fixed",
                }
            ],
        }

    def guard(self, scope, part):
        if self.snapshot(scope)[0] != part["parent"]:
            raise ValueError("stale")

    def fetch(self, scope, part, request, guard):
        guard()
        return request["keys"]

    def publish(self, scope, part, request, result, guard):
        guard()
        if self.b.get("fault"):
            raise RuntimeError("crash")
        self.root.mkdir(exist_ok=True)
        leaf = self.path(scope)
        if leaf.name == "etf-daily":
            part["parent"] = observations.append(
                leaf, "cne", "SSE", [row(day=d) for d in result], part["parent"], recheck=guard
            )
        else:
            data = {**self.snapshot(scope)[1], **result}
            leaf.write_text(json.dumps(data))
            part["parent"] = _digest(data)

    def reconcile(self, scope, part, request, response):
        pin, observed = self.snapshot(scope)
        return (
            request["parent"] is None
            and pin == part["parent"]
            and bool(observed)
            and observed.items() <= response.items()
        )

    def verify(self, scope, part, request, result):
        assert self.snapshot(scope)[1].items() >= result.items()

    def readback(self, scope, part):
        self.guard(scope, part)
        pin, verified = self.snapshot(scope)
        return {"parent": pin, "verified": verified, "sealed_missing": []}


def setup(root, policy_dir):
    p = fixture(root)
    for ds in (root / "datasets.d").glob("*.toml"):
        ds.write_text(ds.read_text().replace("2016-01-04", FIRST).replace("2023-11-26", FIRST))
    path = root / "config.toml"
    path.write_text(path.read_text().replace("latest", LAST))
    p.update(
        version=2,
        state=str(root / "state"),
        directories=[str(root)],
        limits={"private-account": 100},
        targets={"public": str(root / "lake")},
        entry_isolation="exclusive-v2",
        legacy_isolated=True,
        parents=[],
        pending_markers=[],
        plugins={
            "synthetic": {
                "distribution": "sample-plugin",
                "version": "1",
                "entry": "test_pull_composed:Adapter",
            }
        },
    )
    for by_asset in p["bindings"].values():
        for by_role in by_asset.values():
            for b in by_role.values():
                b.update(
                    read=True,
                    write=True,
                    online=True,
                    grant="automatic",
                    expires="2099-01-01T00:00:00Z",
                    purposes=["research"],
                    market="CN",
                    timezone="Asia/Shanghai",
                    universes=["all", "verified-index-roster"],
                    products=["IF", "IH", "IC", "IM"],
                    frequency=["1d", "1m", "5m"],
                    exchanges=["SSE", "SZSE", "CFFEX"],
                    start=FIRST,
                    end=LAST,
                    manifest_pin=evidence(FIRST, LAST)["manifest"]["pin"],
                )
    audit = {
        "protocol": "exclusive-v2",
        "external_entries": "isolated",
        "state": p["state"],
        "targets": p["targets"],
        "principals": sorted(p["limits"]),
        "plugins": p["plugins"],
    }
    (policy_dir / "entry-isolation.json").write_text(json.dumps(audit))
    p["isolation_digest"] = _digest(audit)
    return p


@pytest.fixture
def env(tmp_path, monkeypatch, capsys):
    p = setup(tmp_path, tmp_path)
    path = tmp_path / "policy.json"
    monkeypatch.setattr(pull_cli, "policy_file", lambda: path)
    monkeypatch.setattr(pull_runtime.market_cli, "entry", lambda *a: Adapter)
    monkeypatch.setattr(pull_runtime, "_load_entry_point", lambda ep: ep)

    def invoke(*args, explicit=True):
        path.write_text(json.dumps(p))
        argv = [*args, "--json"]
        if explicit:
            argv += ["--config", str(tmp_path / "config.toml")]
        code = cli.main(argv)
        out = capsys.readouterr().out
        assert str(tmp_path) not in out and "private-account" not in out
        data = json.loads(out)
        assert data["exit"] == code
        return data

    return p, invoke


def test_full(env, tmp_path):
    _p, call = env
    for cmd in (
        ["config", "show"],
        ["config", "validate"],
        ["config", "diff"],
        ["pull", "all", "--offline"],
        ["pull", "update", "--preview"],
        ["lake", "status"],
        ["lake", "gaps"],
    ):
        assert call(*cmd)["exit"] == 0
    assert not (tmp_path / "state").exists()
    partial = call("pull", "all", "--max-requests", "1")
    assert partial["exit"] == 2 and partial["requests"] == 1
    final = call("pull", "update")
    assert final["exit"] == 0 and final["requests"] == 8, final
    assert call("pull", "all")["requests"] == 0
    assert call("config", "activate")["exit"] == 0
    assert call("pull", "all", explicit=False)["requests"] == 0
    assert call("config", "rollback", explicit=False)["exit"] == 0
    assert pull_cli.route(["pull", "all"]) is None


def test_filtered(env):
    p, call = env
    p["bindings"]["acme"]["futures"]["membership"]["online"] = False
    args = ["pull", "index-futures", "--source", "ifind"]
    a = call(*args)
    assert a["exit"] == 2 and set(a["datasets"][0]["roles"]) == {
        "calendar",
        "membership",
        "catalog",
        "daily",
    }
    assert a["requests"] == 2
    p["bindings"]["acme"]["futures"]["membership"]["online"] = True
    daily = p["bindings"]["ifind"]["futures"]["daily"]
    daily.update(grant="digest", digests=[])
    b = call(*args)
    assert b["exit"] == 2 and b["requests"] == 1
    daily["digests"] = [b["datasets"][0]["roles"]["daily"]["plans"][0]["digest"]]
    assert call(*args)["requests"] == 1


def test_filtered_dispatches_required_dependencies_only(env, monkeypatch):
    _policy, call = env
    dispatched = []
    original = Adapter.fetch

    def record(self, scope, part, request, guard):
        dispatched.append((scope["dataset"]["sources"][scope["role"]], scope["role"]))
        return original(self, scope, part, request, guard)

    monkeypatch.setattr(Adapter, "fetch", record)
    result = call("pull", "index-futures", "--source", "ifind")
    assert result["exit"] == 0
    assert set(dispatched) == {
        ("acme", "calendar"),
        ("acme", "membership"),
        ("ifind", "catalog"),
        ("ifind", "daily"),
    }
    assert len(dispatched) == 4
    assert result["requests"] == 4
    dispatched.clear()
    repeat = call("pull", "index-futures", "--source", "ifind")
    assert repeat["exit"] == 0
    assert repeat["requests"] == 0
    assert dispatched == []


def test_sealed_recovery(env):
    p, call = env
    b = p["bindings"]["acme"]["etf"]["daily"]
    b["fault"] = True
    first = call("pull", "etf")
    assert first["requests"] == 3 and first["exit"] == 1
    b["fault"] = False
    again = call("pull", "etf")
    assert again["requests"] == 0 and again["exit"] == 0
    b["history"] = False
    last = call("pull", "etf")
    assert last["exit"] == 2 and last["datasets"][0]["roles"]["daily"]["expected"] is None


def test_blocked_legacy(env, tmp_path):
    p, call = env
    p["legacy_isolated"] = False
    assert call("pull", "all")["exit"] == call("config", "activate")["exit"] == 1
    assert not (tmp_path / "state").exists()


def installed(prefix, root):
    """Only called by the isolated wheel harness with a fresh disposable prefix."""
    path = prefix / "etc/joseph-dal"
    path.mkdir(parents=True)
    (path / "composition.json").write_text(json.dumps(setup(root, path)))
    dist = root / "sample_plugin-1.dist-info"
    dist.mkdir()
    (dist / "METADATA").write_text("Metadata-Version: 2.1\nName: sample-plugin\nVersion: 1\n")
    (dist / "entry_points.txt").write_text(
        "[joseph_dal.discovery]\nsynthetic=test_pull_composed:Adapter\n"
    )
    for mode, count, extra in [
        ("all", 0, ["--preview"]),
        ("all", 1, ["--max-requests", "1"]),
        ("update", 8, []),
        ("all", 0, []),
    ]:
        proc = subprocess.run(
            [
                str(prefix / "bin/joseph-dal"),
                "pull",
                mode,
                "--config",
                str(root / "config.toml"),
                "--json",
                *extra,
            ],
            env=dict(
                os.environ,
                HOME=str(root),
                PYTHONPATH=os.pathsep.join([str(root), str(Path(__file__).parent)]),
            ),
            capture_output=True,
            text=True,
            check=False,
        )
        data = json.loads(proc.stdout)
        assert proc.returncode == (2 if count == 1 else 0) and data["requests"] == count, (
            data,
            proc.stderr,
        )
        print(mode, proc.returncode, count)


def test_partial_publication_no_second_fetch(env, monkeypatch):
    _, call = env
    original = Adapter.publish

    def partial(self, scope, part, request, result, guard):
        original(self, scope, part, request, {FIRST: "r1"}, guard)
        raise RuntimeError("partial")

    monkeypatch.setattr(Adapter, "publish", partial)
    assert call("pull", "etf")["exit"] == 1
    monkeypatch.setattr(Adapter, "publish", original)
    restored = call("pull", "etf")
    assert restored["exit"] == 0 and restored["requests"] == 2


def test_final_parent(env, monkeypatch):
    _, call = env
    original = Adapter.readback

    def replace(self, scope, part):
        result = original(self, scope, part)
        if scope["role"] == "catalog":
            self.path(scope).write_text("{}")
        return result

    monkeypatch.setattr(Adapter, "readback", replace)
    assert call("pull", "etf")["exit"] == 1


def test_legacy_drift(env, tmp_path):
    _, call = env
    assert call("config", "activate")["exit"] == 0
    (tmp_path / "sync-defaults.json").write_text("{}")
    assert call("config", "rollback", explicit=False)["exit"] == 1


def test_incompatible_output(env):
    p, call = env
    p["bindings"]["ifind"]["futures"]["daily"]["depends"].append("minute")
    assert call("pull", "index-futures", "--source", "ifind")["exit"] == 1


def test_gate_legacy(env, tmp_path):
    p, call = env
    call("config", "validate")
    with pull_runtime.exclusive(p, lambda: None):
        assert pull_cli.legacy_route(["pull", "all"], lambda _: pytest.fail("dispatched")) == 1
    assert pull_cli.legacy_route(["pull", "all"], lambda _: 0) == 0
    (tmp_path / "entry-isolation.json").unlink()
    assert call("pull", "all")["exit"] == 1


def test_pending_and_denominator(env, monkeypatch):
    _, call = env
    prior = Adapter.inspect

    def pending(self, scope):
        result = prior(self, scope)
        result["schedule"][FIRST + "/SSE"]["published"] = "2099-01-01T00:00:00Z"
        return result

    monkeypatch.setattr(Adapter, "inspect", pending)
    report = call("pull", "etf")
    assert report["exit"] == 2 and report["requests"] == 2
    assert report["datasets"][0]["roles"]["daily"]["unavailable"] == {FIRST + "/SSE": "pending"}


def test_invalid_activation(env):
    p, call = env
    del p["targets"]["public"]
    assert call("config", "activate")["exit"] == 1


def test_source_cannot_be_wildcard(env, tmp_path):
    _, call = env
    source = tmp_path / "sources.d/all.toml"
    source.write_text('version = 2\nid = "all"\nprovider = "acme"\n')
    path = tmp_path / "datasets.d/etf.toml"
    path.write_text(path.read_text().replace('daily = "acme"', 'daily = "all"'))
    assert call("pull", "all")["exit"] == 1


def test_error_beats_incomplete(env):
    p, call = env
    p["bindings"]["acme"]["etf"]["daily"]["history"] = False
    p["bindings"]["ifind"]["futures"]["daily"]["fault"] = True
    report = call("pull", "all")
    assert report["exit"] == 1 and not report["complete"]


def test_partial_resume_guard(env, tmp_path):
    _, call = env
    assert call("pull", "etf", "--max-requests", "1")["exit"] == 2
    state = tmp_path / "state"
    assert json.loads(next(state.glob("target-*.json")).read_bytes())["pending"]
    (state / "STOP").touch()
    assert call("pull", "update")["exit"] == 1


def test_changed_sealed_partition(env, monkeypatch):
    p, call = env
    b = p["bindings"]["cne"]["etf"]["calendar"]
    b["fault"] = True
    assert call("pull", "etf")["exit"] == 1
    b["fault"] = False
    old = Adapter.inspect

    def inspect(self, scope):
        report = old(self, scope)
        if scope["role"] == "calendar":
            report["partitions"][0]["revision"] = "new"
        return report

    monkeypatch.setattr(Adapter, "inspect", inspect)
    result = call("pull", "etf")
    assert result["exit"] == 2 and result["datasets"][0]["roles"]["calendar"]["requests"] == 0


def test_stale_dependency_before_send(env, tmp_path, monkeypatch):
    _, call = env
    inspect = Adapter.inspect

    def stale(self, scope):
        report = inspect(self, scope)
        if scope["role"] == "daily":
            (tmp_path / "lake/etf-catalog").write_text("{}")
        return report

    monkeypatch.setattr(Adapter, "inspect", stale)
    sends = []
    old = Adapter.fetch

    def fetch(self, scope, *args):
        sends.append(scope["role"])
        return old(self, scope, *args)

    monkeypatch.setattr(Adapter, "fetch", fetch)
    assert call("pull", "etf")["exit"] == 1
    assert sends == ["calendar", "catalog"]


def test_preserve_previous_pin_on_resume(env, tmp_path):
    _, call = env
    assert call("pull", "etf", "--max-requests", "1")["exit"] == 2
    (tmp_path / "lake/etf-calendar").write_text("{}")
    for _ in range(2):
        report = call("pull", "etf")
        assert report["datasets"][0]["roles"]["calendar"]["blocked"] == "resume parent changed"


def test_legacy_before_isolation(env, tmp_path):
    _, call = env
    call("config", "validate")
    (tmp_path / "entry-isolation.json").unlink()
    assert pull_cli.legacy_route(["pull", "all"], lambda _: 0) == 0
    assert call("config", "activate")["exit"] == 1


def test_output_selection_multiple_ids(env, tmp_path):
    _, call = env
    source = tmp_path / "datasets.d/etf.toml"
    source.with_name("additional.toml").write_text(
        source.read_text().replace('id = "etf"', 'id = "additional"')
    )
    path = tmp_path / "config.toml"
    path.write_text(path.read_text().replace('["etf",', '["etf","additional",'))
    report = call("pull", "etf")
    assert [item["id"] for item in report["datasets"]] == ["etf", "additional"]
    assert report["requests"] == 3
    assert call("pull", "additional")["requests"] == 0
    assert call("pull", "index")["exit"] == 1


@pytest.mark.skipif(os.name != "posix", reason="requires fork")
def test_stale_credentials_in_child(env, tmp_path, monkeypatch):
    import multiprocessing

    _, call = env
    context = multiprocessing.get_context("fork")

    def child_send(self, scope, part, request, guard):
        def attempt():
            (tmp_path / "state/STOP").touch()
            try:
                guard()
            except RuntimeError:
                return
            (tmp_path / "sent").touch()

        child = context.Process(target=attempt)
        child.start()
        child.join(5)
        assert child.exitcode == 0
        raise RuntimeError("child stopped")

    monkeypatch.setattr(Adapter, "fetch", child_send)
    assert call("pull", "etf")["exit"] == 1
    assert not (tmp_path / "sent").exists()
    (tmp_path / "state/STOP").unlink()
    assert call("pull", "etf")["requests"] == 0


def test_many_receipts_no_collection(env, monkeypatch):
    _, call = env

    def inventory(self, scope):
        return {
            "ready": True,
            "revision": "fixed",
            "historical_complete": True,
            "partitions": [
                {
                    "partition": str(i),
                    "expected": {str(i): "r1"},
                    "verified": {str(i): "r1"},
                    "sealed_missing": [],
                    "revision": "r1",
                    "parent": "a" * 64,
                }
                for i in range(900)
            ],
        }

    monkeypatch.setattr(Adapter, "inspect", inventory)
    report = call("pull", "etf", "--preview")
    assert report["requests"] == 0 and report["datasets"][0]["roles"]["calendar"]["verified"] == 900


def test_field_gap_kept_unknown(env, monkeypatch):
    _, call = env
    old = Adapter.inspect

    def inspect(self, scope):
        report = old(self, scope)
        report["partitions"][0]["sealed_missing"] = [FIRST, LAST]
        return report

    monkeypatch.setattr(Adapter, "inspect", inspect)
    preview = call("lake", "gaps")
    assert preview["datasets"][0]["roles"]["calendar"]["receipt_gaps"] == 2
    assert preview["requests"] == 0


def test_pause_partial_replay(env, monkeypatch):
    _, call = env
    assert call("pull", "etf", "--max-requests", "1")["exit"] == 2
    old = Adapter.publish

    def fail(self, scope, part, request, response, guard):
        old(self, scope, part, request, {FIRST: "r1"}, guard)
        raise RuntimeError("partial child")

    monkeypatch.setattr(Adapter, "publish", fail)
    assert call("pull", "etf")["exit"] == 1
    monkeypatch.setattr(Adapter, "publish", old)
    resumed = call("pull", "etf")
    assert resumed["exit"] == 0 and resumed["requests"] == 1
    assert resumed["datasets"][0]["roles"]["catalog"]["requests"] == 0


def test_tilde_legacy_diff(env, tmp_path, monkeypatch):
    _, call = env
    monkeypatch.setenv("HOME", str(tmp_path))
    (tmp_path / "sync-defaults.json").write_text(
        json.dumps({"dataset": "old", "config": "~/prior.json", "root": "~/old"})
    )
    (tmp_path / "prior.json").write_text(json.dumps({"start": FIRST, "end": LAST}))
    old = call("config", "diff")["current"]["datasets"][0]
    assert old["id"] == "old" and old["start"] == FIRST and old["target_digest"]


def bounded(monkeypatch, stagnant=False):
    inspect = Adapter.inspect
    readback = Adapter.readback

    def add_next(part):
        keys = sorted(set(part["expected"]) - set(part["verified"]) - set(part["sealed_missing"]))
        part["next_keys"] = keys[:1]

    def inventory(self, scope):
        report = inspect(self, scope)
        for part in report["partitions"]:
            add_next(part)
        return report

    def current(self, scope, part):
        result = readback(self, scope, part)
        keys = sorted(
            set(part["expected"]) - set(result["verified"]) - set(result["sealed_missing"])
        )
        result["next_keys"] = keys[:1]
        return result

    monkeypatch.setattr(Adapter, "inspect", inventory)
    monkeypatch.setattr(Adapter, "readback", current)
    if stagnant:
        monkeypatch.setattr(
            Adapter, "publish", lambda self, scope, part, request, result, guard: None
        )
        monkeypatch.setattr(Adapter, "verify", lambda *args: None)


def test_bounded_batches(env, monkeypatch):
    bounded(monkeypatch)
    _, call = env
    out = call("pull", "etf")
    assert out["exit"] == 0 and out["requests"] == 6
    assert all(len(role["plans"]) == 2 for role in out["datasets"][0]["roles"].values())


def test_quota_and_resume(env, monkeypatch):
    bounded(monkeypatch)
    _, call = env
    first = call("pull", "etf", "--max-requests", "1")
    assert first["exit"] == 2 and first["requests"] == 1
    second = call("pull", "etf")
    assert second["exit"] == 0 and second["requests"] == 5


def test_no_progress_stops(env, monkeypatch):
    bounded(monkeypatch, stagnant=True)
    _, call = env
    out = call("pull", "etf")
    assert out["exit"] == 2 and out["requests"] == 2


def test_invalid_next_keys(env, monkeypatch):
    original = Adapter.inspect

    def bad(self, scope):
        result = original(self, scope)
        result["partitions"][0]["next_keys"] = ["not-demanded"]
        return result

    monkeypatch.setattr(Adapter, "inspect", bad)
    _, call = env
    out = call("pull", "etf")
    assert out["exit"] == 1 and out["requests"] == 0


def test_observed_unknown_clears_pending(env, tmp_path, monkeypatch):

    original_inspect, original_read = Adapter.inspect, Adapter.readback

    def inventory(self, scope):
        report = original_inspect(self, scope)
        if scope["role"] in ("calendar", "catalog"):
            report["historical_complete"] = False
            report["observed_material_satisfied"] = True
            report["partitions"][0]["verified"] = {FIRST: "r1", LAST: "r1"}
            report["partitions"][0]["parent"] = "r"
        return report

    def readback(self, scope, part):
        result = original_read(self, scope, part)
        if scope["role"] in ("calendar", "catalog"):
            result["verified"] = {FIRST: "r1", LAST: "r1"}
            result["parent"] = "r"
        return result

    guard = Adapter.guard
    monkeypatch.setattr(
        Adapter,
        "guard",
        lambda self, scope, part: guard(self, scope, part) if scope["role"] == "daily" else None,
    )
    monkeypatch.setattr(Adapter, "inspect", inventory)
    monkeypatch.setattr(Adapter, "readback", readback)
    p, call = env
    p["bindings"]["acme"]["etf"]["daily"]["allow_observed_inputs"] = True
    out = call("pull", "etf")
    assert out["exit"] == 2 and not out["complete"] and out["requests"] == 1
    state = json.loads(next((tmp_path / "state").glob("target-*.json")).read_text())
    assert state["pending"] is False
