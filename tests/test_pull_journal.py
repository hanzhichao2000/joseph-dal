from pathlib import Path
from typing import Any

import pytest

from joseph_dal.pull_journal import execute, inspect, pending


def test_recovery_and_reuse(tmp_path: Path) -> None:
    events: list[str] = []
    result: dict[str, Any] = {"rows": [], "gaps": ["missing"]}

    def fetch() -> dict[str, Any]:
        events.append("fetch")
        return result

    def publish(value: dict[str, Any]) -> None:
        assert value == result
        events.append("publish")

    def fail_verify(value: dict[str, Any]) -> None:
        assert value == result
        raise RuntimeError("readback")

    def verify(value: dict[str, Any]) -> None:
        assert value == result
        events.append("verify")

    with pytest.raises(RuntimeError, match="readback"):
        execute(tmp_path, "principal", {"scope": 1}, 1, lambda: None, fetch, publish, fail_verify)
    recovered = execute(
        tmp_path, "principal", {"scope": 1}, 1, lambda: None, fetch, publish, verify
    )
    reused = execute(tmp_path, "principal", {"scope": 1}, 0, lambda: None, fetch, publish, verify)
    assert recovered["requests"] == reused["requests"] == 0
    assert recovered["digest"] == reused["digest"]
    assert events == ["fetch", "publish", "publish", "verify", "verify"]
    assert inspect(tmp_path, "principal")["spent"] == 1


def test_sent_freezes_principal_and_spends_budget(tmp_path: Path) -> None:
    def fail() -> dict[str, Any]:
        raise RuntimeError("uncertain")

    def unused(value: dict[str, Any]) -> None:
        raise AssertionError("unexpected write")

    with pytest.raises(RuntimeError, match="uncertain"):
        execute(tmp_path, "p", {"scope": 1}, 2, lambda: None, fail, unused, unused)
    assert pending(tmp_path, "p")
    with pytest.raises(RuntimeError, match="unresolved"):
        execute(tmp_path, "p", {"scope": 2}, 2, lambda: None, fail, unused, unused)
    assert inspect(tmp_path, "p")["spent"] == 1
    assert not pending(tmp_path, "other")


def test_budget_guard_and_corruption_fail_closed(tmp_path: Path) -> None:
    calls: list[str] = []

    def guard() -> None:
        calls.append("guard")

    def fetch() -> dict[str, Any]:
        calls.append("fetch")
        return {"rows": [1]}

    def write(value: dict[str, Any]) -> None:
        calls.append("write")

    with pytest.raises(RuntimeError, match="budget"):
        execute(tmp_path, "p", {}, 0, guard, fetch, write, write)
    assert calls == []
    answer = execute(tmp_path, "p", {}, 1, guard, fetch, write, write)
    assert answer["requests"] == 1
    with pytest.raises(RuntimeError, match="budget"):
        execute(tmp_path, "p", {"next": 1}, 1, guard, fetch, write, write)
    next(tmp_path.glob("*.json")).write_text("{broken")
    with pytest.raises(ValueError, match="invalid pull journal"):
        pending(tmp_path, "p")


def test_reserve_authentication_and_data_together(tmp_path: Path) -> None:
    request = {"budget_units": 2}

    def run(limit: int) -> dict[str, Any]:
        return execute(
            tmp_path, "p", request, limit, lambda: None, dict, lambda _: None, lambda _: None
        )

    with pytest.raises(RuntimeError, match="budget"):
        run(1)
    assert inspect(tmp_path, "p")["spent"] == 0
    assert run(2)["requests"] == 1
    assert run(0)["requests"] == 0
    assert inspect(tmp_path, "p")["spent"] == 2
