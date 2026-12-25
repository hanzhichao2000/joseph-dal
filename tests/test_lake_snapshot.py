import shutil
from concurrent.futures import ThreadPoolExecutor
from dataclasses import replace
from datetime import UTC, date, datetime

import pytest
from test_export import calendar_provider, make_row_provider, providers_map

from joseph_dal.coverage import CoverageCell
from joseph_dal.export import export_window
from joseph_dal.lake_snapshot import (
    Cutover,
    LakeExport,
    current_snapshot,
    publish_snapshot,
    read_snapshot,
)

D = date(2024, 1, 31)
E = date(2024, 2, 1)
POLICY = Cutover("test", "spot-bar", None, D, "early", "late")
DEMAND = [CoverageCell("spot-bar", day, "AAA") for day in (D, E)]
FETCH = datetime(2025, 1, 1, tzinfo=UTC)


def batch(root, source, start, end, price=10):
    bars = make_row_provider(source, "spot-bar")
    bars.prices["value"] = price
    doc = export_window(
        source,
        "spot-bar",
        start=start,
        end=end,
        symbols=["AAA"],
        providers=providers_map(calendar_provider(), bars),
        sources={"trading-calendar": ["fixture-cal"]},
        lake_dir=root,
    )
    return LakeExport(
        doc,
        {
            rev["record"]["revision_id"]: FETCH
            for chunk in doc["chunks"]
            for rev in chunk["revisions"]
        },
        "UTC",
        "fraction",
        "v1",
        "identity",
    )


@pytest.fixture
def inputs(tmp_path):
    return [batch(tmp_path / "a", "early", D, D), batch(tmp_path / "b", "late", D, E)]


def publish(root, inputs, parent=None):
    return publish_snapshot(root, inputs, DEMAND, cutover=POLICY, parent=parent)


def test_cutover_correction_and_read_only_rollback(tmp_path, inputs):
    pin = publish(tmp_path, inputs)
    assert current_snapshot(tmp_path) == pin
    newer = publish(tmp_path, [inputs[0], batch(tmp_path / "c", "late", E, E, 20)], pin)
    assert read_snapshot(tmp_path, newer, [DEMAND[1]])[0]["close"] == 21
    for name in "abc":
        shutil.rmtree(tmp_path / name)

    def state():
        return {p: p.stat().st_mtime_ns for p in tmp_path.rglob("*")}

    before = state()
    rows = read_snapshot(tmp_path, pin, DEMAND)
    assert state() == before
    assert [r["data_provider"] for r in rows] == ["early", "late"]
    assert [r["close"] for r in rows] == [41, 11]
    assert rows[0]["availability"]["close"] == rows[0]["known_at"] == "2024-01-31T00:00:00+00:00"
    assert all(r["fetched_at"] == FETCH and r["source_revision"] for r in rows)
    assert current_snapshot(tmp_path) == newer
    with pytest.raises(ValueError, match="scope"):
        read_snapshot(tmp_path, pin, [CoverageCell("spot-bar", D, "BBB")])


def test_concurrent_and_interrupted(tmp_path, inputs, monkeypatch):
    def attempt(_):
        try:
            return publish(tmp_path, inputs)
        except ValueError as exc:
            assert "parent" in str(exc)
            return None

    with ThreadPoolExecutor(2) as pool:
        assert list(pool.map(attempt, range(2))).count(None) == 1
    pin = current_snapshot(tmp_path)

    def fail(*args):
        raise OSError("interrupt")

    monkeypatch.setattr("joseph_dal.lake_snapshot.os.replace", fail)
    with pytest.raises(OSError):
        publish(tmp_path, inputs, pin)
    assert current_snapshot(tmp_path) == pin
    assert len(read_snapshot(tmp_path, pin, DEMAND)) == 2


def test_rejections(tmp_path, inputs):
    with pytest.raises(ValueError, match="gap"):
        publish(tmp_path, inputs[:1])
    with pytest.raises(ValueError, match="conflict"):
        publish(tmp_path, [inputs[0], batch(tmp_path / "c", "late", D, E, 33)])
    with pytest.raises(ValueError, match="duplicate"):
        publish(tmp_path, inputs + inputs[:1])
    with pytest.raises(ValueError, match="fetched_at"):
        publish(tmp_path, [replace(inputs[0], fetched_at={}), inputs[1]])
    inputs[0].manifest["chunks"][0]["revisions"][0]["root"] = str(tmp_path / "..")
    with pytest.raises(ValueError, match="path"):
        publish(tmp_path, inputs)
    assert current_snapshot(tmp_path) is None


def test_tampering(tmp_path, inputs):
    pin = publish(tmp_path, inputs)
    with pytest.raises(ValueError):
        read_snapshot(tmp_path, "../outside", DEMAND)
    next((tmp_path / "objects").rglob("*.parquet")).write_bytes(b"broken")
    with pytest.raises(ValueError, match="spot-bar"):
        read_snapshot(tmp_path, pin, DEMAND)
    (tmp_path / f"{pin}.json").write_bytes(b"{}")
    with pytest.raises(ValueError, match="digest"):
        read_snapshot(tmp_path, pin, DEMAND)


@pytest.mark.parametrize("minute", [30, 35])
def test_minute_label_is_not_availability(tmp_path, minute):
    def fetch(cells):
        return [
            {
                "day": D.isoformat(),
                "symbol": "AAA",
                "interval": 5,
                "close": 10.0,
                "known_at": "2024-01-31T09:36:00Z",
                "timestamp": "2024-01-31T09:36:00Z",
                "bar_timestamp": f"2024-01-31T09:{minute}:00Z",
            }
            for _ in cells
        ]

    cap = "spot-bar-minute"
    bars = make_row_provider("early", cap, fetch=fetch)
    doc = export_window(
        "early",
        cap,
        start=D,
        end=D,
        symbols=["AAA"],
        interval=5,
        providers=providers_map(calendar_provider(), bars),
        sources={"trading-calendar": ["fixture-cal"]},
        lake_dir=tmp_path / "a",
    )
    rid = doc["chunks"][0]["revisions"][0]["record"]["revision_id"]
    batch_input = LakeExport(doc, {rid: FETCH}, "UTC", "fraction", "v1", "identity", "09:30")
    demand = [CoverageCell(cap, D, "AAA", 5)]

    def run():
        return publish_snapshot(
            tmp_path,
            [batch_input],
            demand,
            cutover=Cutover("test", cap, 5, D, "early", "late"),
            parent=None,
        )

    if minute == 30:
        with pytest.raises(ValueError, match="opening"):
            run()
    else:
        assert read_snapshot(tmp_path, run(), demand)[0]["bar_timestamp"].endswith("09:35:00Z")


def test_repack_and_symlink_refused(tmp_path, inputs):
    pin = publish(tmp_path, inputs)
    changed = replace(
        inputs[0], fetched_at={rid: FETCH.replace(year=2026) for rid in inputs[0].fetched_at}
    )
    with pytest.raises(ValueError, match="fetched_at"):
        publish(tmp_path, [changed, inputs[1]], pin)
    assert current_snapshot(tmp_path) == pin
    objects = tmp_path / "objects"
    objects.rename(tmp_path / "moved")
    objects.symlink_to(tmp_path / "moved", target_is_directory=True)
    with pytest.raises(ValueError, match="path"):
        read_snapshot(tmp_path, pin, DEMAND)


@pytest.mark.parametrize(
    "field,value",
    [("units", "thousands"), ("symbol_mapping", "different"), ("schema_version", "2")],
)
def test_incompatible_disjoint_batches_leave_current_unchanged(tmp_path, inputs, field, value):
    pin = publish(tmp_path, inputs)
    other = batch(tmp_path / "c", "late", E, E)
    if field == "schema_version":
        other.manifest["chunks"][0]["schema_version"] = value
    else:
        other = replace(other, **{field: value})
    with pytest.raises(ValueError, match="incompatible snapshot"):
        publish(tmp_path, [inputs[0], other], pin)
    assert current_snapshot(tmp_path) == pin
    assert len(read_snapshot(tmp_path, pin, DEMAND)) == 2
