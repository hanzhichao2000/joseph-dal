from datetime import date

import pytest
from joseph_dal_lake import LakeLibrary, backfill
from test_export import calendar_provider, make_row_provider, providers_map
from test_lake_local import D1, demand_for, make_batch, policy

from joseph_dal.lake_snapshot import read_snapshot


def test_target_authorization_resume_and_old_pin(tmp_path, monkeypatch):
    lib = LakeLibrary(tmp_path)
    leaf = tmp_path / "alpha/CN/SSE/spot-bar"
    prior = make_batch(leaf, "prior", [D1])
    old = lib.publish(
        "alpha", "CN", "SSE", [prior], demand_for("spot-bar", [D1]), cutover=policy([D1])
    )
    days = [date(2024, 1, 30), date(2024, 2, 1)]
    request = {
        "source_family": "alpha",
        "market": "CN",
        "exchange": "SSE",
        "source": "alpha-v1",
        "provider": "alpha-v1",
        "capability": "spot-bar",
        "cells": [
            {"capability_id": "spot-bar", "day": d.isoformat(), "symbol": "AAA", "interval": None}
            for d in days
        ],
        "timezone": "UTC",
        "units": "fraction",
        "transform": "v1",
        "symbol_mapping": "identity",
        "dal": {"sources": {"trading-calendar": ["fixture-cal"]}},
    }
    planned = backfill.plan(lib, request)
    calls = []
    monkeypatch.setattr(
        backfill,
        "discover_export_providers",
        lambda *a, **kw: providers_map(
            calendar_provider(), make_row_provider("alpha-v1", "spot-bar")
        ),
    )
    original = backfill.export_window

    def interrupted(*args, **kwargs):
        calls.append(kwargs["start"])
        if len(calls) == 2:
            raise RuntimeError("interrupt")
        return original(*args, **kwargs)

    monkeypatch.setattr(backfill, "export_window", interrupted)
    assert backfill.execute(lib, planned, strict_local=True)["missing"] == planned["batches"]
    for target in (None, tmp_path / "wrong"):
        with pytest.raises(PermissionError, match="exact target"):
            backfill.execute(lib, planned, authorize=True, authorized_target=target)
    assert calls == []
    with pytest.raises(RuntimeError, match="interrupt"):
        backfill.execute(lib, planned, authorize=True, authorized_target=leaf)
    result = backfill.execute(lib, planned, authorize=True, authorized_target=leaf)
    assert calls == [days[0], days[1], days[1]]
    assert {row["day"] for row in read_snapshot(leaf, old.pin, demand_for("spot-bar", [D1]))} == {
        D1
    }
    assert {
        row["day"]
        for row in read_snapshot(leaf, result["pin"], demand_for("spot-bar", [D1, *days]))
    } == {D1, *days}
    complete = backfill.plan(lib, request)
    assert backfill.execute(lib, complete)["pin"] == result["pin"]
    assert len(calls) == 3
