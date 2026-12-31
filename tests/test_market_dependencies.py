import pytest
from joseph_dal_lake import market_dependencies as market


def row(day="2025-01-02", source="fixture-cal"):
    return {
        "day": day,
        "is_trading": True,
        "source": source,
        "known_at": "2025-01-03T12:00:00+08:00",
    }


def test_calendar_roundtrip(tmp_path):
    pins = market.stage(tmp_path, "SSE", "v1", [row()], [])
    assert len(pins) == 1
    assert market.read(tmp_path, pins) == pins
    assert market.stage(tmp_path, "SSE", "v1", [row()], []) == pins
    newer = market.stage(tmp_path, "SSE", "v2", [row()], [])
    assert newer != pins
    assert market.read(tmp_path, pins) == pins


def test_invalid_calendar_no_writes(tmp_path):
    with pytest.raises(ValueError):
        market.stage(tmp_path, "SSE", "v1", [dict(row(), known_at="2025-01-02T12:00:00")], [])
    assert not list(tmp_path.iterdir())


def test_candidates_roundtrip(tmp_path):
    candidate = {
        "symbol": "510050.SH",
        "exchange": "SSE",
        "asset": "ETF",
        "start": "2004-12-30",
        "end": None,
        "source": "fixture",
        "known_at": "2025-01-03T12:00:00+08:00",
    }
    pins = market.stage(tmp_path, "SSE", "v1", [row()], [candidate])
    assert len(pins) == 2
    assert market.read(tmp_path, pins) == pins
    assert market.stage(tmp_path, "SSE", "v1", [row()], [candidate]) == pins


@pytest.mark.parametrize("fault", ["registration", "index"])
def test_interrupted_publication_retry(tmp_path, monkeypatch, fault):
    from joseph_dal_lake import library

    def fail(*args, **kwargs):
        raise RuntimeError("simulated interruption")

    with monkeypatch.context() as patch:
        if fault == "registration":
            patch.setattr(library, "_verify_registration", fail)
        else:
            patch.setattr(library.LakeLibrary, "_record_index_unlocked", fail)
        with pytest.raises(RuntimeError, match="simulated interruption"):
            market.stage(tmp_path, "SSE", "v1", [row()], [])
    pins = market.stage(tmp_path, "SSE", "v1", [row()], [])
    assert market.read(tmp_path, pins) == pins


def test_read_under_lock_and_corruption(tmp_path):
    from joseph_dal_lake.library import LakeLibrary

    pins = market.stage(tmp_path, "SSE", "v1", [row()], [])
    with LakeLibrary(tmp_path, create=False).writer_lock():
        assert market.read(tmp_path, pins) == pins
    rel, pin = next(iter(pins.items()))
    record = LakeLibrary(tmp_path, create=False)._record_path(rel, pin)
    record.unlink()
    with pytest.raises((ValueError, OSError)):
        market.read(tmp_path, pins)


def test_multiple_sources_and_observation_clocks(tmp_path):
    pins = market.stage(tmp_path, "SSE", "v1", [row(), row("2025-01-03", "other")], [])
    assert len(pins) == 2
    assert market.read(tmp_path, pins) == pins
    changed = market.stage(
        tmp_path, "SSE", "v1", [dict(row(), known_at="2025-01-04T12:00:00+08:00")], []
    )
    assert not set(pins) & set(changed)


def test_candidate_validation_before_write(tmp_path):
    candidate = {
        "symbol": "510050.SH",
        "exchange": "SZSE",
        "asset": "ETF",
        "start": None,
        "end": None,
        "source": "fixture",
        "known_at": "2025-01-03T12:00:00+08:00",
    }
    with pytest.raises(ValueError):
        market.stage(tmp_path, "SSE", "v1", [row()], [candidate])
    assert not list(tmp_path.iterdir())


def test_tampered_manifest_rejected(tmp_path):
    pins = market.stage(tmp_path, "SSE", "v1", [row()], [])
    leaf, pin = next(iter(pins.items()))
    (tmp_path / leaf / f"{pin}.json").write_text("{}")
    with pytest.raises(ValueError):
        market.read(tmp_path, pins)
