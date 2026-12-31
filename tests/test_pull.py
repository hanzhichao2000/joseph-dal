import json
import shlex

import pytest

from joseph_dal import cli, sync


@pytest.mark.parametrize(("pull_mode", "sync_mode"), [("all", "full"), ("update", "update")])
def test_pull_equivalence(tmp_path, monkeypatch, capsys, pull_mode, sync_mode):
    config = tmp_path / "config file.json"
    config.write_text("{}")
    root = tmp_path / "lake root"
    requests = []
    executed = []

    class Driver:
        def preview(self, request):
            requests.append(request.copy())
            return {"ready": True, "summary": "offline"}

        def execute(self, request, plan, digest):
            executed.append(request.copy())
            return {"complete": True}

    monkeypatch.setattr(sync, "_driver", lambda dataset: Driver)
    options = [
        "--dataset",
        "alpha",
        "--config",
        str(config),
        "--root",
        str(root),
        "--source",
        "example",
        "--cohort",
        "pilot",
        "--start",
        "2024-01-02",
        "--end",
        "2024-01-03",
    ]
    assert cli.main(["pull", pull_mode, *options]) == 0
    command = shlex.split(capsys.readouterr().out.splitlines()[-1])
    assert command[1:3] == ["pull", pull_mode]
    assert not root.exists() and not executed
    assert cli.main(["sync", sync_mode, *options, "--json"]) == 0
    digest = json.loads(capsys.readouterr().out)["plan_digest"]
    assert requests[0] == requests[1]
    assert command[-1] == digest
    assert cli.main([*command[1:], "--cohort", "different"]) == 1
    assert not executed
    assert cli.main(command[1:]) == 0
    assert executed == [requests[0]]


def test_pull_defaults_and_policy(tmp_path, monkeypatch, capsys):
    policy = tmp_path / "etc" / "joseph-dal"
    policy.mkdir(parents=True)
    config = tmp_path / "config.json"
    config.write_text("{}")
    monkeypatch.setattr(sync.sys, "prefix", str(tmp_path))
    assert cli.main(["pull", "all"]) == 1
    (policy / "sync-defaults.json").write_text(
        json.dumps({"dataset": "sample", "config": str(config), "root": str(tmp_path / "lake")})
    )
    assert cli.main(["pull", "all"]) == 1  # no installed dataset policy
    seen = []

    class Driver:
        def preview(self, request):
            seen.append(request)
            return {"ready": True}

    monkeypatch.setattr(sync, "_driver", lambda name: Driver)
    assert cli.main(["pull", "all", "--json"]) == 0
    assert json.loads(capsys.readouterr().out)["stage"] == "preview"
    assert seen[0]["mode"] == "full" and seen[0]["dataset"] == "sample"
    assert cli.main(["pull", "all", "--dataset", "other"]) == 1
    assert cli.main(["pull", "all", "--live"]) == 1
