from __future__ import annotations

import multiprocessing
from pathlib import Path
from typing import Any

import pytest

from joseph_dal.pull_leases import LeaseError, active, lease, switch


def _hold(root: str, ready: Any, release: Any, result: Any, kind: str) -> None:
    def recheck() -> None:
        result.put("rechecked")

    try:
        with lease(Path(root), ["principal"], ["leaf"], True, recheck):
            result.put(kind)
            ready.set()
            if not release.wait(10):
                raise RuntimeError("timed out")
    except (LeaseError, RuntimeError) as exc:
        result.put(type(exc).__name__)
        ready.set()


@pytest.mark.parametrize("first,second", [("old", "new"), ("new", "old")])
def test_bidirectional_process_contention(tmp_path: Path, first: str, second: str) -> None:
    ctx = multiprocessing.get_context("spawn")
    ready, release, results = ctx.Event(), ctx.Event(), ctx.Queue()
    holder = ctx.Process(target=_hold, args=(str(tmp_path), ready, release, results, first))
    holder.start()
    try:
        assert ready.wait(10)
        assert results.get(timeout=10) == "rechecked"
        assert results.get(timeout=10) == first
        contender_ready = ctx.Event()
        contender = ctx.Process(
            target=_hold, args=(str(tmp_path), contender_ready, release, results, second)
        )
        contender.start()
        assert contender_ready.wait(10)
        assert results.get(timeout=10) == "LeaseError"
        contender.join(10)
        assert contender.exitcode == 0
    finally:
        release.set()
        holder.join(10)
        if holder.is_alive():
            holder.terminate()
            holder.join()
    assert holder.exitcode == 0
    with lease(tmp_path, ["principal"], ["leaf"], True, lambda: None):
        pass


def test_incompatible_and_failed_recheck_do_no_work(tmp_path: Path) -> None:
    actions: list[str] = []
    with pytest.raises(LeaseError), lease(tmp_path, [], [], False, lambda: actions.append("check")):
        actions.append("login")
    assert not list(tmp_path.iterdir())

    def fail() -> None:
        raise ValueError("pending request")

    with pytest.raises(ValueError), lease(tmp_path, ["a"], ["t"], True, fail):
        actions.append("login")
    assert actions == []
    with lease(tmp_path, ["a"], ["t"], True, lambda: None):
        pass


def test_switch_rollback_and_compare(tmp_path: Path) -> None:
    with pytest.raises(LeaseError):
        switch(tmp_path, {"path": "a"}, None)
    with lease(tmp_path, ["a"], ["t"], True, lambda: None):
        switch(tmp_path, {"path": "a"}, None)
        first = active(tmp_path)
        assert first == {"generation": 1, "current": {"path": "a"}, "previous": None}
        switch(tmp_path, {"path": "b"}, first)
        second = active(tmp_path)
        assert second == {"generation": 2, "current": {"path": "b"}, "previous": {"path": "a"}}
        with pytest.raises(LeaseError):
            switch(tmp_path, {"path": "c"}, first)
        assert active(tmp_path) == second
        switch(tmp_path, None, second)
        assert active(tmp_path) == {
            "generation": 3,
            "current": {"path": "a"},
            "previous": {"path": "b"},
        }


def test_bad_candidate_and_corrupt_record_fail_closed(tmp_path: Path) -> None:
    with lease(tmp_path, [], [], True, lambda: None):
        with pytest.raises(LeaseError):
            switch(tmp_path, None, None)
        with pytest.raises(TypeError):
            switch(tmp_path, {"bad": object()}, None)
        assert active(tmp_path) is None
        (tmp_path / "active.json").write_text("{}", encoding="utf-8")
        with pytest.raises(LeaseError):
            active(tmp_path)


def test_switch_cannot_race_an_active_process(tmp_path: Path) -> None:
    ctx = multiprocessing.get_context("spawn")
    ready, release, results = ctx.Event(), ctx.Event(), ctx.Queue()
    holder = ctx.Process(target=_hold, args=(str(tmp_path), ready, release, results, "pull"))
    holder.start()
    try:
        assert ready.wait(10)
        assert results.get(timeout=10) == "rechecked"
        assert results.get(timeout=10) == "pull"
        with pytest.raises(LeaseError), lease(tmp_path, [], [], True, lambda: None):
            switch(tmp_path, {"path": "new"}, None)
        assert active(tmp_path) is None
    finally:
        release.set()
        holder.join(10)
        if holder.is_alive():
            holder.terminate()
            holder.join()
    assert holder.exitcode == 0
    with lease(tmp_path, [], [], True, lambda: None):
        switch(tmp_path, {"path": "new"}, None)
    assert active(tmp_path)["generation"] == 1


def test_invalid_utf8_is_rejected(tmp_path: Path) -> None:
    (tmp_path / "active.json").write_bytes(b"\xff")
    with pytest.raises(LeaseError):
        active(tmp_path)
