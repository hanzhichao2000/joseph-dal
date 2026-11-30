from __future__ import annotations

import json
from pathlib import Path
from typing import Any

import pytest
from joseph_api import AuthDeclaration


class Declaring:
    auth = AuthDeclaration("example", ("username", "password"))
    transports = ("file",)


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
    assert len(captured.out.splitlines()) == 3
    assert "username" in captured.out and "password" in captured.out and "file" in captured.out
    assert "canaryuser" not in captured.out + captured.err
    assert "canarypass" not in captured.out + captured.err
    assert captured.err == ""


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
    assert str(path) in captured.err
    assert "Unsafe shared file" in captured.err
    assert len(captured.err.splitlines()) == 1
    assert "canaryuser" not in captured.err
    assert "canarypass" not in captured.err
