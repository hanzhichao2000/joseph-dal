from argparse import Namespace

import pytest

from joseph_dal import pull_runtime as rt


def setup(tmp_path, monkeypatch):
    ds = {"id": "prices", "timezone": "UTC", "providers": {"daily": "acme"}}
    stage = {
        "plugin": "refresh",
        "provider": "acme",
        "binding": {},
        "target": "lake",
        "dataset": "prices",
        "start": "2024-01-01",
        "end": "2024-12-31",
        "lookback_days": 3,
    }
    policy = {
        "refresh": stage,
        "plugins": {"refresh": {}},
        "targets": {"lake": str(tmp_path)},
        "state": str(tmp_path),
        "pending_markers": [],
        "parents": [],
    }
    args = Namespace(effective_path=tmp_path / "profile.toml", max_requests=2)
    planned = [(ds, None, None, None, {"start": "2024-01-01", "end": "2024-02-29"})]
    monkeypatch.setattr(rt, "isolation", lambda p: True)
    return args, policy, planned


def test_single_provider_stage_stops_and_passes_quota(tmp_path, monkeypatch):
    args, policy, planned = setup(tmp_path, monkeypatch)
    seen = []
    monkeypatch.setattr(rt.market_cli, "entry", lambda name, pin: seen.append(name) or object())

    class Driver:
        def run(self, **kw):
            seen.append(kw)
            kw["check"]()
            return {"requests": 2, "state": "unapproved followup"}

    monkeypatch.setattr(rt, "_load_entry_point", lambda ep: lambda binding, target: Driver())
    result = rt._refresh_stage(args, policy, {}, planned, lambda: None)
    assert seen[0] == "refresh" and len(seen) == 2
    assert seen[1]["start"] == "2024-02-27" and seen[1]["end"] == "2024-02-29"
    assert seen[1]["dataset"] == "prices" and seen[1]["max_requests"] == 2
    assert result["exit"] == 2 and result["requests"] == 2


def test_bad_stage_never_tries_another_provider(tmp_path, monkeypatch):
    args, policy, planned = setup(tmp_path, monkeypatch)
    calls = []
    monkeypatch.setattr(rt.market_cli, "entry", lambda name, pin: calls.append(name))
    with pytest.raises(ValueError):
        rt._refresh_stage(args, policy, {}, planned, lambda: None)
    assert calls == ["refresh"]
    policy["refresh"]["provider"] = "other"
    with pytest.raises(ValueError):
        rt._refresh_stage(args, policy, {}, planned, lambda: None)
    assert calls == ["refresh"]


def test_quota_excess_fails_closed(tmp_path, monkeypatch):
    args, policy, planned = setup(tmp_path, monkeypatch)
    monkeypatch.setattr(rt.market_cli, "entry", lambda *a: object())

    class Driver:
        def run(self, **kw):
            return {"requests": 3}

    monkeypatch.setattr(rt, "_load_entry_point", lambda ep: lambda *a: Driver())
    with pytest.raises(ValueError, match="limit"):
        rt._refresh_stage(args, policy, {}, planned, lambda: None)


@pytest.mark.parametrize("mode,source", [("all", "ifind"), ("prices", "all")])
def test_selector_cannot_bypass_stage(tmp_path, monkeypatch, mode, source):
    args, policy, _ = setup(tmp_path, monkeypatch)
    args.command, args.preview, args.offline, args.discover = "pull", False, False, False
    args.mode, args.source, args.json = mode, source, True
    with pytest.raises(ValueError, match="requires all sources"):
        rt.run(args, policy, {}, {"progress": False}, lambda: None)


def test_callback_revalidates(tmp_path, monkeypatch):
    args, policy, planned = setup(tmp_path, monkeypatch)
    monkeypatch.setattr(rt.market_cli, "entry", lambda *a: object())
    count = []

    def check():
        count.append(1)
        if len(count) == 3:
            raise ValueError("generation changed")

    class Driver:
        def run(self, **kw):
            kw["check"]()
            pytest.fail("stale callback was accepted")

    monkeypatch.setattr(rt, "_load_entry_point", lambda ep: lambda *a: Driver())
    with pytest.raises(ValueError, match="generation"):
        rt._refresh_stage(args, policy, {}, planned, check)


@pytest.mark.parametrize("flag", ["preview", "offline", "discover"])
def test_read_modes_never_run_refresh_or_write(tmp_path, monkeypatch, flag):
    args, policy, _ = setup(tmp_path, monkeypatch)
    args.command, args.mode, args.source, args.json = "pull", "all", "all", True
    args.preview = args.offline = args.discover = False
    setattr(args, flag, True)
    args.start = args.end = None
    ds = {
        "id": "prices",
        "asset": "etf",
        "purpose": "research",
        "timezone": "UTC",
        "start": "2024-01-01",
        "providers": {"daily": "acme"},
        "sources": {"daily": "source"},
    }
    binding = {"target": "lake", "fields": [], "depends": []}
    policy["bindings"] = {"acme": {"etf": {"daily": binding}}}

    def forbidden(*args, **kwargs):
        pytest.fail("read mode attempted a refresh or write")

    monkeypatch.setattr(rt, "_refresh_stage", forbidden)
    monkeypatch.setattr(rt, "_save", forbidden)
    monkeypatch.setattr(rt, "exclusive", forbidden)

    def role(p, ds, win, role, b, deps, read, check, res, *rest):
        assert read
        res.update(satisfied=False, revision="local")

    monkeypatch.setattr(rt, "_role", role)
    result = rt.run(
        args,
        policy,
        {"origin": "explicit", "location": "x", "generation": 0},
        {"progress": False, "datasets": [ds], "end": "2024-02-29"},
        lambda: None,
    )
    assert result["read_only"] and result["requests"] == 0
    assert list(tmp_path.iterdir()) == []
