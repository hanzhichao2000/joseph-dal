import json
import shlex
from datetime import date, datetime, time

import pytest
from joseph_dal_lake import backfill
from joseph_dal_lake import sync as driver
from test_export import calendar_provider, make_row_provider, providers_map

from joseph_dal import cli, sync


def test_default_window():
    assert sync.window(datetime(2024, 2, 29, 14), time(15), None, None) == (
        date(2023, 2, 28),
        date(2024, 2, 28),
    )
    assert sync.window(datetime(2025, 12, 30, 15), time(15), None, None) == (
        date(2024, 12, 30),
        date(2025, 12, 30),
    )
    with pytest.raises(ValueError):
        sync.window(datetime(2024, 1, 1), time(15), None, date(2024, 1, 1))


def test_sync_modes(tmp_path, monkeypatch, capsys):
    cal = calendar_provider()
    bars = make_row_provider("alpha-v1", "spot-bar")
    providers = providers_map(cal, bars)

    def discover(*a, **kw):
        return providers

    monkeypatch.setattr(backfill, "discover_export_providers", discover)
    monkeypatch.setattr(driver, "discover_export_providers", discover)
    root = tmp_path / "lake"
    settings = {
        "source_family": "alpha",
        "market": "CN",
        "exchange": "SSE",
        "calendar": "fixture-cal",
        "provider": "alpha-v1",
        "capability": "spot-bar",
        "symbols": ["AAA"],
        "timezone": "UTC",
        "units": "fraction",
        "transform": "v1",
        "symbol_mapping": "identity",
    }

    def run(mode, end, *args):
        return driver.run(
            mode=mode,
            start=date(2024, 1, 30),
            end=date.fromisoformat(end),
            live=bool(args),
            root=root,
            settings=settings,
        )

    assert run("full", "2024-02-01") == 0
    assert not root.exists() and not cal.calls and not bars.calls
    assert run("full", "2024-02-01", "--live") == 0
    assert {c.day for a in bars.calls for c in a} == {
        date(2024, 1, 30),
        date(2024, 1, 31),
        date(2024, 2, 1),
    }
    assert sum(len(a) for a in cal.calls) == 3
    n = len(bars.calls), len(cal.calls)
    assert run("update", "2024-02-01", "--live") == 0
    assert n == (len(bars.calls), len(cal.calls))
    assert run("update", "2024-02-04", "--live") == 0
    assert {c.day for a in bars.calls[n[0] :] for c in a} == {date(2024, 2, 2)}
    assert run("full", "2024-02-04") == 0
    assert "verified rows=4" in capsys.readouterr().out


def test_policy_and_digest(tmp_path, monkeypatch, capsys):
    config = tmp_path / "request.json"
    config.write_text("{}")
    root = tmp_path / "absent"
    argv = ["sync", "full", "--dataset", "alpha", "--root", str(root), "--config", str(config)]

    def forbidden(*a, **kw):
        raise AssertionError("untrusted discovery")

    monkeypatch.setattr(sync.sys, "prefix", str(tmp_path))
    monkeypatch.setattr(sync, "_entry_points", forbidden)
    assert cli.main(argv) == 1
    calls = []

    class Fixture:
        def preview(self, request):
            return {"ready": True}

        def execute(self, request, plan, digest):
            calls.append(digest)
            return {"complete": False}

    monkeypatch.setattr(sync, "_driver", lambda name: Fixture)
    assert cli.main(argv) == 0
    digest = json.loads(capsys.readouterr().out)["plan_digest"]
    assert not root.exists() and not calls
    assert cli.main([*argv, "--live"]) == 1
    live = [*argv, "--live", "--plan-digest", digest]
    assert cli.main([*live, "--cohort", "full"]) == 1 and not calls
    assert cli.main(live) == 2 and calls == [digest]
    config.write_text('{"a":1,"a":2}')
    assert cli.main(argv) == 1


def test_sync_profile(tmp_path, monkeypatch, capsys):
    policy = tmp_path / "etc" / "joseph-dal"
    policy.mkdir(parents=True)
    config = tmp_path / "config.json"
    config.write_text("{}")
    monkeypatch.setattr(sync.sys, "prefix", str(tmp_path))
    args = ["sync", "update", "--source", "example"]
    assert cli.main(args) == 1
    settings = {"dataset": "sample", "config": str(config), "root": str(tmp_path / "lake")}
    (policy / "sync-defaults.json").write_text(json.dumps(settings))

    class Profile:
        def preview(self, request):
            assert request["mode"] == "update" and request["source"] == "example"
            assert request["dataset"] == "sample"
            assert request["root"] == settings["root"]
            return {"ready": True}

    monkeypatch.setattr(sync, "_driver", lambda name: Profile)
    assert cli.main(args) == 0
    assert json.loads(capsys.readouterr().out)["stage"] == "preview"
    assert cli.main([*args, "--dataset", "other"]) == 1


def test_copyable_preview_command(tmp_path, monkeypatch, capsys):
    config = tmp_path / "a b.json"
    config.write_text("{}")
    root = tmp_path / "my lake"
    calls = []

    class Fixture:
        def preview(self, request):
            return {"ready": True, "summary": "offline"}

        def execute(self, request, plan, digest):
            calls.append(request)
            return {"complete": True}

    monkeypatch.setattr(sync, "_driver", lambda name: Fixture)
    args = [
        "sync",
        "full",
        "--dataset",
        "alpha",
        "--config",
        str(config),
        "--root",
        str(root),
        "--start",
        "2024-01-02",
        "--end",
        "2024-02-02",
        "--source",
        "example",
    ]
    assert cli.main(args) == 0
    command = shlex.split(capsys.readouterr().out.splitlines()[-1])
    assert not calls and command[0].endswith("/bin/joseph-dal")
    assert cli.main(command[1:]) == 0
    assert len(calls) == 1 and calls[0]["root"] == str(root)
