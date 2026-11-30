from __future__ import annotations

import json
import subprocess
import sys
from pathlib import Path
from typing import Any

import pytest
from joseph_api import AuthDeclaration


class Declaring:
    auth = AuthDeclaration("example", ("username", "password"))
    transports = ("file",)


def test_subprocess_instance_auth_property_reports_verbatim_error(tmp_path: Path) -> None:
    script = tmp_path / "runner.py"
    script.write_text(
        "from joseph_dal import host\n"
        "from joseph_dal.cli import main\n"
        "class Provider:\n"
        "    @property\n"
        "    def auth(self): return None\n"
        "class Entry:\n"
        "    name = 'broken'\n"
        "    def load(self): return Provider\n"
        "host.entry_points = lambda group: [Entry()]\n"
        "raise SystemExit(main(['auth', 'status']))\n"
    )
    result = subprocess.run(
        [sys.executable, str(script)], capture_output=True, text=True, check=False
    )
    assert result.returncode == 1
    assert result.stdout == ""
    assert result.stderr == "'property' object has no attribute 'provider'\n"


def test_subprocess_argparse_usage_and_help() -> None:
    command = [sys.executable, "-c", "from joseph_dal.cli import main; raise SystemExit(main())"]
    invalid = subprocess.run(
        [*command, "auth", "bogus"], capture_output=True, text=True, check=False
    )
    assert invalid.returncode == 2
    assert invalid.stdout == ""
    assert "usage:" in invalid.stderr
    help_result = subprocess.run([*command, "--help"], capture_output=True, text=True, check=False)
    assert help_result.returncode == 0
    assert "usage:" in help_result.stdout
    assert help_result.stderr == ""


def test_non_declaring(fake_entry_points: Any, capsys: pytest.CaptureFixture[str]) -> None:
    from joseph_dal.cli import main

    fake_entry_points({"fake": object()})
    assert main(["auth", "status", "--json"]) == 0
    captured = capsys.readouterr()
    assert json.loads(captured.out) == {"providers": [{"entry_point": "fake", "auth": None}]}
    assert captured.err == ""
    assert main(["auth", "status"]) == 0
    captured = capsys.readouterr()
    assert len(captured.out.splitlines()) == 1
    assert "fake" in captured.out and "{" not in captured.out
    assert captured.err == ""


def test_declaring_file(
    fake_entry_points: Any,
    capsys: pytest.CaptureFixture[str],
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
) -> None:
    from joseph_dal.cli import main

    monkeypatch.setenv("HOME", str(tmp_path))
    monkeypatch.delenv("XDG_CONFIG_HOME", raising=False)
    monkeypatch.delenv("JOSEPH_EXAMPLE_USERNAME", raising=False)
    monkeypatch.delenv("JOSEPH_EXAMPLE_PASSWORD", raising=False)
    path = tmp_path / ".config/joseph/.env"
    path.parent.mkdir(parents=True)
    path.write_text("JOSEPH_EXAMPLE_USERNAME=canaryuser\nJOSEPH_EXAMPLE_PASSWORD=canarypass\n")
    path.chmod(0o600)
    fake_entry_points({"fake": Declaring})
    assert main(["auth", "status", "--json"]) == 0
    captured = capsys.readouterr()
    assert json.loads(captured.out) == {
        "providers": [
            {
                "entry_point": "fake",
                "provider": "example",
                "file_permissions": "ok",
                "auth_source": {
                    "kind": "file",
                    "path": str(path),
                    "keys_present": ["username", "password"],
                },
                "fields": [
                    {"name": "username", "source": "file", "present": True},
                    {"name": "password", "source": "file", "present": True},
                ],
            }
        ]
    }
    assert "canaryuser" not in captured.out + captured.err
    assert "canarypass" not in captured.out + captured.err
    assert captured.err == ""
    assert main(["auth", "status"]) == 0
    captured = capsys.readouterr()
    assert len(captured.out.splitlines()) == 4
    assert "  file permissions: ok\n" in captured.out
    assert "username" in captured.out and "password" in captured.out and "file" in captured.out
    assert "canaryuser" not in captured.out + captured.err
    assert "canarypass" not in captured.out + captured.err
    assert captured.err == ""


def test_declaring_without_file(
    fake_entry_points: Any,
    capsys: pytest.CaptureFixture[str],
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
) -> None:
    from joseph_dal.cli import main

    class EnvironmentDeclaring:
        auth = AuthDeclaration("example", ("username", "password"), allow_environment=True)

    monkeypatch.setenv("HOME", str(tmp_path))
    monkeypatch.delenv("XDG_CONFIG_HOME", raising=False)
    monkeypatch.setenv("JOSEPH_EXAMPLE_USERNAME", "canaryuser")
    monkeypatch.setenv("JOSEPH_EXAMPLE_PASSWORD", "canarypass")
    fake_entry_points({"fake": EnvironmentDeclaring})
    for args in (["auth", "status", "--json"], ["auth", "status"]):
        assert main(args) == 0
        captured = capsys.readouterr()
        if "--json" in args:
            assert json.loads(captured.out)["providers"][0]["file_permissions"] == "absent"
        else:
            assert "  file permissions: absent\n" in captured.out
        assert "canaryuser" not in captured.out + captured.err
        assert "canarypass" not in captured.out + captured.err
        assert captured.err == ""


def test_discovery_failure_no_partial_output(
    capsys: pytest.CaptureFixture[str], monkeypatch: pytest.MonkeyPatch
) -> None:
    from joseph_dal import host
    from joseph_dal.cli import main

    class Entry:
        def __init__(self, name: str) -> None:
            self.name = name

        def load(self) -> object:
            if self.name == "second":
                raise RuntimeError("load failed")
            return object()

    monkeypatch.setattr(host, "entry_points", lambda **kwargs: [Entry("first"), Entry("second")])
    assert main(["auth", "status", "--json"]) == 1
    captured = capsys.readouterr()
    assert captured.out == ""
    assert captured.err == "entry point 'second' failed to load: load failed\n"


def test_missing_field_no_partial_output(
    fake_entry_points: Any,
    capsys: pytest.CaptureFixture[str],
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
) -> None:
    from joseph_dal.cli import main

    monkeypatch.setenv("HOME", str(tmp_path))
    monkeypatch.delenv("XDG_CONFIG_HOME", raising=False)
    monkeypatch.delenv("JOSEPH_EXAMPLE_USERNAME", raising=False)
    monkeypatch.delenv("JOSEPH_EXAMPLE_PASSWORD", raising=False)
    fake_entry_points({"first": object(), "second": Declaring})
    assert main(["auth", "status", "--json"]) == 1
    captured = capsys.readouterr()
    assert captured.out == ""
    assert "username" in captured.err
    assert len(captured.err.splitlines()) == 1


def test_conflicting_declarations_fail_without_partial_output(
    fake_entry_points: Any,
    capsys: pytest.CaptureFixture[str],
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
) -> None:
    from joseph_dal.cli import main

    class Other:
        auth = AuthDeclaration("example", ("username",))

    monkeypatch.setenv("HOME", str(tmp_path))
    monkeypatch.delenv("XDG_CONFIG_HOME", raising=False)
    monkeypatch.setenv("JOSEPH_EXAMPLE_USERNAME", "ignored")

    # This first declaration resolves from the environment.
    class First:
        auth = AuthDeclaration("example", ("username",), allow_environment=True)

    fake_entry_points({"first": First, "second": Other})
    assert main(["auth", "status", "--json"]) == 1
    captured = capsys.readouterr()
    assert captured.out == ""
    assert "conflicting" in captured.err
    assert "ignored" not in captured.err


@pytest.mark.parametrize("legacy", [False, True], ids=["xdg", "legacy"])
def test_unsafe_file_reports_actual_path_without_values(
    fake_entry_points: Any,
    capsys: pytest.CaptureFixture[str],
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
    legacy: bool,
) -> None:
    from joseph_dal.cli import main

    home = tmp_path / "home"
    xdg = tmp_path / "xdg"
    home.mkdir()
    monkeypatch.setenv("HOME", str(home))
    monkeypatch.setenv("XDG_CONFIG_HOME", str(xdg))
    monkeypatch.delenv("JOSEPH_EXAMPLE_USERNAME", raising=False)
    monkeypatch.delenv("JOSEPH_EXAMPLE_PASSWORD", raising=False)
    path = home / ".joseph_core/.env" if legacy else xdg / "joseph/.env"
    path.parent.mkdir(parents=True)
    path.write_text("JOSEPH_EXAMPLE_USERNAME=canaryuser\nJOSEPH_EXAMPLE_PASSWORD=canarypass\n")
    path.chmod(0o644)
    fake_entry_points({"first": object(), "second": Declaring})
    assert main(["auth", "status", "--json"]) == 1
    captured = capsys.readouterr()
    assert captured.out == ""
    assert captured.err == f"credential file {path}: Unsafe shared file\n"
    assert "canaryuser" not in captured.err
    assert "canarypass" not in captured.err
