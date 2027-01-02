import copy
import multiprocessing
import shutil
from concurrent.futures import ThreadPoolExecutor
from dataclasses import replace
from datetime import UTC, date, datetime, timedelta

import pytest
from test_export import calendar_provider, make_row_provider, providers_map

from joseph_dal import lake_snapshot
from joseph_dal.coverage import CoverageCell
from joseph_dal.export import export_window
from joseph_dal.lake_admission import LakeRows
from joseph_dal.lake_snapshot import (
    Cutover,
    LakeExport,
    _clear_identity_cache,
    _clear_snapshot_pure_cache,
    _snapshot_inputs,
    current_snapshot,
    publish_snapshot,
    read_snapshot,
    snapshot_inputs,
)
from joseph_dal.partitioned import decoded_rows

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


@pytest.fixture(autouse=True)
def isolated_process_cache():
    _clear_snapshot_pure_cache()
    _clear_identity_cache()
    yield
    _clear_snapshot_pure_cache()
    _clear_identity_cache()


def track_select(monkeypatch):
    original = lake_snapshot._select
    calls = []

    def counted(*args, **kwargs):
        calls.append(args)
        return original(*args, **kwargs)

    monkeypatch.setattr(lake_snapshot, "_select", counted)
    return calls


def track_load(monkeypatch):
    original = lake_snapshot._load
    calls = []

    def counted(*args, **kwargs):
        calls.append(args)
        return original(*args, **kwargs)

    monkeypatch.setattr(lake_snapshot, "_load", counted)
    return calls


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


CAT_D1, CAT_D2 = date(2024, 1, 30), date(2024, 1, 31)
CAT_C1 = CoverageCell("future-contract-catalog", CAT_D1, "CFFEX.ZZ")
CAT_C2 = CoverageCell("future-contract-catalog", CAT_D2, "CFFEX.ZZ")
CAT_CLOCK1 = datetime(2024, 1, 30, 9, 0, tzinfo=UTC)
CAT_CLOCK2 = datetime(2024, 1, 31, 9, 0, tzinfo=UTC)
CAT_FETCH_AT = datetime(2024, 1, 31, 12, 0, tzinfo=UTC)


def make_catalog_lake_export(
    lake_root,
    source,
    start_day,
    end_day,
    row_days,
    empty_days,
    *,
    completeness_mode="all",
    stage_name=None,
):
    from joseph_dal.row_provider import RowFetchResult, RowProviderSpec
    from joseph_dal.row_registration import register_row_provider
    from joseph_dal.schemas import default_registry

    registry = default_registry()
    schema = registry.for_capability("future-contract-catalog")
    clocks = {CAT_D1: CAT_CLOCK1, CAT_D2: CAT_CLOCK2}

    def fetch(cells):
        rows = []
        for cell in sorted(cells, key=lambda c: (c.day, c.symbol or "")):
            if cell.day not in row_days:
                continue
            base_row = {
                "symbol": f"CFFEX.ZZ{cell.day.strftime('%y%m')}",
                "product": cell.symbol,
                "listing_date": cell.day,
                "maturity_date": date(2024, 6, 21),
                "multiplier": 300.0,
                "tick_size": 0.2,
            }
            at = clocks[cell.day]
            rows.append(
                base_row
                | {
                    "day": cell.day.isoformat(),
                    "timestamp": at,
                    "known_at": at,
                    "field_known_at": dict.fromkeys(base_row, at),
                }
            )
        covered = frozenset(c for c in cells if c.day in empty_days and c.day not in row_days)
        if completeness_mode == "none":
            completeness = {}
        elif completeness_mode == "non_empty":
            completeness = {c: clocks[c.day] for c in cells if c not in covered}
        else:
            completeness = {c: clocks[c.day] for c in cells}
        return RowFetchResult(rows=rows, covered_empty=covered, completeness=completeness)

    spec = RowProviderSpec(
        provider_id=source,
        capability_id="future-contract-catalog",
        fields=schema.fields,
        pit_fields=schema.pit_fields,
        cell_key=lambda row: CoverageCell(
            "future-contract-catalog", date.fromisoformat(row["day"]), row["product"]
        ),
        fetch=fetch,
        source_identity=source,
        transports=("file",),
    )
    reg = register_row_provider(spec, registry=registry, transports=("file",))
    doc = export_window(
        source,
        "future-contract-catalog",
        start=start_day,
        end=end_day,
        symbols=["CFFEX.ZZ"],
        providers=providers_map(calendar_provider()) | {source: reg},
        sources={"trading-calendar": ["fixture-cal"]},
        lake_dir=lake_root / "_staging" / (stage_name or source),
    )
    rids = {rev["record"]["revision_id"] for ch in doc["chunks"] for rev in ch["revisions"]}
    return LakeExport(doc, {r: CAT_FETCH_AT for r in rids}, "UTC", "fraction", "v1", "identity")


def test_catalog_covered_empty_roundtrip(tmp_path):
    from joseph_dal.lake_snapshot import snapshot_inputs

    root = tmp_path / "lake"
    root.mkdir()
    item = make_catalog_lake_export(root, "src-a", CAT_D1, CAT_D2, {CAT_D2}, {CAT_D1})
    cut = Cutover("CN", "future-contract-catalog", None, CAT_D2, "src-a", "src-a")
    pin = publish_snapshot(root, [item], [CAT_C1, CAT_C2], cutover=cut, parent=None)
    assert read_snapshot(root, pin, [CAT_C1]) == []
    rows, clocks = snapshot_inputs(root, pin, [CAT_C1, CAT_C2])
    assert [(r["day"], r["symbol"]) for r in rows] == [
        (CAT_D2, f"CFFEX.ZZ{CAT_D2.strftime('%y%m')}")
    ]
    assert clocks == {CAT_C1: CAT_CLOCK1, CAT_C2: CAT_CLOCK2}
    assert all(r["fetched_at"] == CAT_FETCH_AT and r["data_provider"] == "src-a" for r in rows)
    assert read_snapshot(root, pin, [CAT_C2]) == rows


def test_catalog_covered_empty_requires_completeness(tmp_path):
    from joseph_dal.exceptions import DalHostError

    for mode in ("none", "non_empty"):
        root = tmp_path / mode
        root.mkdir()
        with pytest.raises((ValueError, DalHostError)) as info:
            item = make_catalog_lake_export(
                root,
                "src-a",
                CAT_D1,
                CAT_D2,
                {CAT_D2},
                {CAT_D1},
                completeness_mode=mode,
            )
            publish_snapshot(
                root,
                [item],
                [CAT_C1, CAT_C2],
                cutover=Cutover("CN", "future-contract-catalog", None, CAT_D2, "src-a", "src-a"),
                parent=None,
            )
        chain = []
        seen = set()
        cur: BaseException | None = info.value
        while cur is not None and id(cur) not in seen:
            seen.add(id(cur))
            chain.append(str(cur))
            cur = cur.__cause__ if cur.__cause__ is not None else cur.__context__
        assert "completeness" in "\n".join(chain)
        assert not list(root.glob("*.json"))


def test_non_catalog_covered_empty_still_refused(tmp_path):
    from joseph_dal.row_provider import RowFetchResult, RowProviderSpec
    from joseph_dal.row_registration import register_row_provider
    from joseph_dal.schemas import default_registry

    root = tmp_path / "lake"
    root.mkdir()
    cell = CoverageCell("spot-bar", D, "AAA")
    schema = default_registry().for_capability("spot-bar")
    spec = RowProviderSpec(
        provider_id="spot-src",
        capability_id="spot-bar",
        fields=schema.fields,
        pit_fields=schema.pit_fields,
        cell_key=lambda row: CoverageCell(
            "spot-bar", date.fromisoformat(row["day"]), row["symbol"]
        ),
        fetch=lambda cells: RowFetchResult(rows=[], covered_empty=frozenset(cells)),
        source_identity="spot-src",
        transports=("file",),
    )
    reg = register_row_provider(spec, registry=default_registry(), transports=("file",))
    doc = export_window(
        "spot-src",
        "spot-bar",
        start=D,
        end=D,
        symbols=["AAA"],
        providers=providers_map(calendar_provider()) | {"spot-src": reg},
        sources={"trading-calendar": ["fixture-cal"]},
        lake_dir=root / "_staging" / "spot",
    )
    rid = doc["chunks"][0]["revisions"][0]["record"]["revision_id"]
    item = LakeExport(doc, {rid: FETCH}, "UTC", "fraction", "v1", "identity")
    with pytest.raises(ValueError, match="export gap"):
        publish_snapshot(
            root,
            [item],
            [cell],
            cutover=Cutover("test", "spot-bar", None, D, "spot-src", "spot-src"),
            parent=None,
        )


@pytest.mark.parametrize("empty_first", [True, False])
def test_catalog_covered_empty_overlap_conflict(tmp_path, empty_first):
    root = tmp_path / ("h-empty" if empty_first else "i-empty")
    root.mkdir()
    history = make_catalog_lake_export(
        root,
        "hist",
        CAT_D1,
        CAT_D1,
        set() if empty_first else {CAT_D1},
        {CAT_D1} if empty_first else set(),
        stage_name="hist-stage",
    )
    increment = make_catalog_lake_export(
        root,
        "incr",
        CAT_D1,
        CAT_D1,
        {CAT_D1} if empty_first else set(),
        set() if empty_first else {CAT_D1},
        stage_name="incr-stage",
    )
    with pytest.raises(ValueError, match="conflict"):
        publish_snapshot(
            root,
            [history, increment],
            [CAT_C1],
            cutover=Cutover("CN", "future-contract-catalog", None, CAT_D2, "hist", "incr"),
            parent=None,
        )


def test_catalog_covered_empty_tamper_refused(tmp_path):
    root = tmp_path / "lake"
    root.mkdir()
    item = make_catalog_lake_export(root, "src-a", CAT_D1, CAT_D2, {CAT_D2}, {CAT_D1})
    pin = publish_snapshot(
        root,
        [item],
        [CAT_C1, CAT_C2],
        cutover=Cutover("CN", "future-contract-catalog", None, CAT_D2, "src-a", "src-a"),
        parent=None,
    )
    next((root / "objects").rglob("*.parquet")).write_bytes(b"tampered")
    with pytest.raises(ValueError):
        read_snapshot(root, pin, [CAT_C1, CAT_C2])


def test_leaf_unknown_source_and_conflicting_source_rejected(tmp_path):
    root = tmp_path / "lake"
    root.mkdir()
    early = batch(root / "s1", "early", D, D)
    rogue = batch(root / "s2", "rogue", E, E)
    with pytest.raises(ValueError, match="unknown source"):
        publish_snapshot(
            root,
            [early, rogue],
            DEMAND,
            cutover=POLICY,
            parent=None,
        )
    assert current_snapshot(root) is None


def test_compare_deliveries_separates_raw_digest_and_business_rows(tmp_path):
    from joseph_dal.lake_snapshot import compare_deliveries

    root_a = tmp_path / "a-root"
    root_b = tmp_path / "b-root"
    root_a.mkdir()
    root_b.mkdir()
    items_a = [batch(root_a / "x", "early", D, D), batch(root_a / "y", "late", D, E)]
    items_b = [
        replace(item, timezone="Asia/Shanghai")
        for item in (batch(root_b / "x", "early", D, D), batch(root_b / "y", "late", D, E))
    ]
    pin_a = publish(root_a, items_a)
    pin_b = publish(root_b, items_b)
    assert pin_a != pin_b

    cmp = compare_deliveries(root_a, pin_a, pin_b, DEMAND, other_root=root_b)
    assert cmp.raw_digest_equal is False
    assert cmp.unit_semantics_equal is True
    assert cmp.business_equal is True

    same = compare_deliveries(root_a, pin_a, pin_a, DEMAND)
    assert same.raw_digest_equal is True and same.business_equal is True

    root_c = tmp_path / "c-root"
    root_c.mkdir()
    items_c = [
        replace(item, units="basis_point", source_units="basis_point")
        for item in (batch(root_c / "x", "early", D, D), batch(root_c / "y", "late", D, E))
    ]
    pin_c = publish(root_c, items_c)
    units_cmp = compare_deliveries(root_a, pin_a, pin_c, DEMAND, other_root=root_c)
    assert units_cmp.raw_digest_equal is False
    assert units_cmp.unit_semantics_equal is False
    assert units_cmp.business_equal is False

    manifest_b = root_b / f"{pin_b}.json"
    manifest_b.write_bytes(manifest_b.read_bytes() + b" ")
    with pytest.raises(ValueError, match="digest"):
        compare_deliveries(root_a, pin_a, pin_b, DEMAND, other_root=root_b)


def test_pure_cache_full_scope_reads_select_once(tmp_path, inputs, monkeypatch):
    pin = publish(tmp_path, inputs)
    calls = track_select(monkeypatch)
    first = read_snapshot(tmp_path, pin, DEMAND)
    second = read_snapshot(tmp_path, pin, DEMAND)
    assert second == first
    assert [r["close"] for r in second] == [41, 11]
    assert snapshot_inputs(tmp_path, pin, DEMAND) == (second, {})
    assert len(calls) == 1


@pytest.mark.parametrize("scope_only", [True, False])
def test_no_cache_population_for_subset(tmp_path, inputs, monkeypatch, scope_only):
    pin = publish(tmp_path, inputs)
    calls = track_select(monkeypatch)
    subset = frozenset({next(iter(DEMAND))})
    _snapshot_inputs(tmp_path, pin, subset, scope_only=scope_only, populate_cache=False)
    read_snapshot(tmp_path, pin, DEMAND)
    read_snapshot(tmp_path, pin, DEMAND)
    assert len(calls) == 2


def test_pure_cache_hit_skips_manifest_load(tmp_path, inputs, monkeypatch):
    pin = publish(tmp_path, inputs)
    loads = track_load(monkeypatch)
    first = read_snapshot(tmp_path, pin, DEMAND)
    assert read_snapshot(tmp_path, pin, DEMAND) == first
    assert len(loads) == 1
    manifest = tmp_path / f"{pin}.json"
    manifest.write_bytes(manifest.read_bytes() + b" ")
    with pytest.raises(ValueError, match="changed"):
        read_snapshot(tmp_path, pin, DEMAND)
    assert len(loads) == 1
    with pytest.raises(ValueError, match="digest"):
        lake_snapshot.recheck_identity(tmp_path, pin)


def test_pure_cache_change_during_first_load_is_not_cached(tmp_path, inputs, monkeypatch):
    pin = publish(tmp_path, inputs)
    original = lake_snapshot._select
    parquet = next((tmp_path / "objects").rglob("*.parquet"))

    def changing(*args, **kwargs):
        rows = original(*args, **kwargs)
        parquet.write_bytes(b"changed during load")
        return rows

    monkeypatch.setattr(lake_snapshot, "_select", changing)
    with pytest.raises(ValueError, match="changed"):
        read_snapshot(tmp_path, pin, DEMAND)
    monkeypatch.setattr(lake_snapshot, "_select", original)
    with pytest.raises(ValueError, match="invalid snapshot"):
        read_snapshot(tmp_path, pin, DEMAND)


def test_pure_cache_manifest_change_during_load_is_not_cached(tmp_path, inputs, monkeypatch):
    pin = publish(tmp_path, inputs)
    original = lake_snapshot._load
    manifest = tmp_path / f"{pin}.json"

    def changing(*args, **kwargs):
        doc = original(*args, **kwargs)
        manifest.write_bytes(manifest.read_bytes() + b" ")
        return doc

    monkeypatch.setattr(lake_snapshot, "_load", changing)
    with pytest.raises(ValueError, match="changed"):
        read_snapshot(tmp_path, pin, DEMAND)
    monkeypatch.setattr(lake_snapshot, "_load", original)
    with pytest.raises(ValueError, match="digest"):
        read_snapshot(tmp_path, pin, DEMAND)


def test_pure_cache_subset_reads_reuse_full_validation(tmp_path, inputs, monkeypatch):
    pin = publish(tmp_path, inputs)
    calls = track_select(monkeypatch)
    first = read_snapshot(tmp_path, pin, [DEMAND[1]])
    assert len(first) == 1
    first[0]["availability"]["close"] = "forged"
    assert read_snapshot(tmp_path, pin, [DEMAND[1]])[0]["availability"]["close"] != "forged"
    assert len(read_snapshot(tmp_path, pin, DEMAND)) == 2
    assert len(calls) == 1


def test_subset_empty_and_out_of_scope(tmp_path, inputs):
    pin = publish(tmp_path, inputs)
    with pytest.raises(ValueError, match="scope"):
        read_snapshot(tmp_path, pin, [])
    with pytest.raises(ValueError, match="scope"):
        read_snapshot(tmp_path, pin, [CoverageCell("spot-bar", D, "BBB")])


def test_subset_rejects_tampered_unselected_object(tmp_path, inputs):
    pin = publish(tmp_path, inputs)
    selected_revision = read_snapshot(tmp_path, pin, [DEMAND[0]])[0]["source_revision"]
    # The second source supplies the later, unrequested cell.
    doc = lake_snapshot._load(tmp_path, pin)
    revisions = [
        rev
        for batch in doc["batches"]
        for chunk in batch["manifest"]["chunks"]
        for rev in chunk["revisions"]
    ]
    other_rev = next(rev for rev in revisions if rev["record"]["revision_id"] != selected_revision)
    other = next((tmp_path / other_rev["root"]).rglob("*.parquet"))
    other.write_bytes(b"tampered")
    with pytest.raises(ValueError):
        read_snapshot(tmp_path, pin, [DEMAND[0]])


def _fork_snapshot_read(root, pin, queue):
    try:
        read_snapshot(root, pin, DEMAND)
        queue.put("ok")
    except RuntimeError as exc:
        queue.put(type(exc).__name__)


def test_fork_does_not_inherit_verified_cache(tmp_path, inputs, monkeypatch):
    if "fork" not in multiprocessing.get_all_start_methods():
        pytest.skip("fork unavailable")
    pin = publish(tmp_path, inputs)
    read_snapshot(tmp_path, pin, DEMAND)

    # A child must load and validate independently even if the parent is warm.
    def fail_load(*args, **kwargs):
        raise RuntimeError("child performed fresh validation")

    monkeypatch.setattr(lake_snapshot, "_load", fail_load)
    ctx = multiprocessing.get_context("fork")
    queue = ctx.Queue()
    child = ctx.Process(target=_fork_snapshot_read, args=(tmp_path, pin, queue))
    child.start()
    child.join(10)
    assert child.exitcode == 0
    assert queue.get(timeout=2) == "RuntimeError"


@pytest.mark.parametrize("limit", ["_PURE_CACHE_MAX_ROWS", "_PURE_CACHE_MAX_INPUT_BYTES"])
def test_oversized_pin_never_retains_all_rows(tmp_path, inputs, monkeypatch, limit):
    pin = publish(tmp_path, inputs)
    monkeypatch.setattr(lake_snapshot, limit, 1)
    calls = track_select(monkeypatch)
    first = read_snapshot(tmp_path, pin, DEMAND[:1])
    first[0]["availability"]["close"] = "changed"
    assert read_snapshot(tmp_path, pin, DEMAND[:1])[0]["availability"]["close"] != "changed"
    if limit == "_PURE_CACHE_MAX_INPUT_BYTES":
        assert not lake_snapshot._PURE_CACHE
        assert len(calls) == 2
        return
    assert len(calls) == 1
    assert read_snapshot(tmp_path, pin, DEMAND[1:])[0]["data_provider"] == "late"
    assert read_snapshot(tmp_path, pin, DEMAND[:1])[0]["data_provider"] == "early"
    assert len(calls) == 3
    assert len(read_snapshot(tmp_path, pin, DEMAND)) == 2
    (entry,) = lake_snapshot._PURE_CACHE.values()
    assert entry.row_scope == frozenset(DEMAND[:1])
    assert entry.rows is not None and len(entry.rows) == 1


def test_verified_layout_rechecks_file_identity(tmp_path, inputs, monkeypatch):
    pin = publish(tmp_path, inputs)
    read_snapshot(tmp_path, pin, DEMAND)
    loads = track_load(monkeypatch)
    layout = lake_snapshot.snapshot_layout(tmp_path, pin, "spot-bar")
    assert lake_snapshot.snapshot_layout(tmp_path, pin, "spot-bar") == layout
    assert not loads
    next((tmp_path / "objects").rglob("row-fields.json")).write_bytes(b"[]")
    with pytest.raises(ValueError, match="changed"):
        lake_snapshot.snapshot_layout(tmp_path, pin, "spot-bar")
    assert not loads
    with pytest.raises(ValueError, match="changed"):
        lake_snapshot.recheck_identity(tmp_path, pin)


def test_projection_detects_change_while_decoding(tmp_path, inputs, monkeypatch):
    pin = publish(tmp_path, inputs)
    monkeypatch.setattr(lake_snapshot, "_PURE_CACHE_MAX_ROWS", 1)
    read_snapshot(tmp_path, pin, DEMAND[:1])
    original = lake_snapshot._rows

    def change_after_read(*args, **kwargs):
        yield from original(*args, **kwargs)
        (tmp_path / f"{pin}.json").write_bytes(b"changed")

    monkeypatch.setattr(lake_snapshot, "_rows", change_after_read)
    with pytest.raises(ValueError, match="changed during projection"):
        read_snapshot(tmp_path, pin, DEMAND[1:])
    with pytest.raises(ValueError, match="digest"):
        lake_snapshot.recheck_identity(tmp_path, pin)


def test_minute_subset_preserves_interleaved_symbols(tmp_path):
    cap = "spot-bar-minute"
    symbols = ["AAA", "BBB", "CCC"]

    def fetch(cells):
        rows = []
        for minute in (35, 40):
            stamp = f"2024-01-31T09:{minute}:00Z"
            for cell in cells:
                rows.append(
                    {
                        "day": D.isoformat(),
                        "symbol": cell.symbol,
                        "interval": 5,
                        "close": 10.0,
                        "known_at": stamp,
                        "timestamp": stamp,
                        "bar_timestamp": stamp,
                    }
                )
        return rows

    bars = make_row_provider("early", cap, fetch=fetch)
    doc = export_window(
        "early",
        cap,
        start=D,
        end=D,
        symbols=symbols,
        interval=5,
        providers=providers_map(calendar_provider(), bars),
        sources={"trading-calendar": ["fixture-cal"]},
        lake_dir=tmp_path / "a",
    )
    stamps = {
        rev["record"]["revision_id"]: FETCH for chunk in doc["chunks"] for rev in chunk["revisions"]
    }
    batch_input = LakeExport(doc, stamps, "UTC", "fraction", "v1", "identity", "09:30")
    cells = [CoverageCell(cap, D, symbol, 5) for symbol in symbols]
    pin = publish_snapshot(
        tmp_path,
        [batch_input],
        cells,
        cutover=Cutover("test", cap, 5, D, "early", "late"),
        parent=None,
    )
    full = read_snapshot(tmp_path, pin, cells)
    subset = read_snapshot(tmp_path, pin, [cells[2], cells[0]])
    assert subset == [row for row in full if row["symbol"] != "BBB"]
    assert [r["symbol"] for r in subset] == ["AAA", "CCC"] * 2


def test_pure_cache_rows_are_caller_safe(tmp_path, inputs):
    pin = publish(tmp_path, inputs)
    first = read_snapshot(tmp_path, pin, DEMAND)
    pristine = copy.deepcopy(first)
    first[0]["close"] = -1.0
    first[0]["availability"]["close"] = "forged"
    first[0]["known_at"] = "forged"
    first.pop()
    assert read_snapshot(tmp_path, pin, DEMAND) == pristine


def test_pure_cache_keeps_catalog_clocks_and_covered_empty(tmp_path):
    root = tmp_path / "lake"
    root.mkdir()
    item = make_catalog_lake_export(root, "src-a", CAT_D1, CAT_D2, {CAT_D2}, {CAT_D1})
    pin = publish_snapshot(
        root,
        [item],
        [CAT_C1, CAT_C2],
        cutover=Cutover("CN", "future-contract-catalog", None, CAT_D2, "src-a", "src-a"),
        parent=None,
    )
    demand = [CAT_C1, CAT_C2]
    rows, clocks, empty = _snapshot_inputs(root, pin, demand)
    expected_clocks = {CAT_C1: CAT_CLOCK1, CAT_C2: CAT_CLOCK2}
    assert clocks == expected_clocks
    assert empty == frozenset({CAT_C1})
    clocks.clear()
    assert _snapshot_inputs(root, pin, demand) == (rows, expected_clocks, empty)


@pytest.mark.parametrize(
    ("damage", "match"), [("parquet", "changed"), ("manifest", "changed"), ("deleted", "changed")]
)
def test_cache_identity_tamper_fails_closed(tmp_path, inputs, monkeypatch, damage, match):
    pin = publish(tmp_path, inputs)
    assert len(read_snapshot(tmp_path, pin, DEMAND)) == 2
    calls = track_select(monkeypatch)
    if damage == "manifest":
        manifest = tmp_path / f"{pin}.json"
        manifest.write_bytes(manifest.read_bytes() + b" ")
    else:
        parquet = next((tmp_path / "objects").rglob("*.parquet"))
        if damage == "deleted":
            parquet.unlink()
        else:
            parquet.write_bytes(b"tampered")
    with pytest.raises(ValueError, match=match):
        read_snapshot(tmp_path, pin, DEMAND)
    assert calls == []


def test_cache_identity_replaced_root_fails_closed(tmp_path, monkeypatch):
    root = tmp_path / "lake"
    root.mkdir()
    pin = publish(root, [batch(root / "a", "early", D, D), batch(root / "b", "late", D, E)])
    first = read_snapshot(root, pin, DEMAND)
    calls = track_select(monkeypatch)
    moved = tmp_path / "moved"
    root.rename(moved)
    shutil.copytree(moved, root)
    with pytest.raises(ValueError, match="changed"):
        read_snapshot(root, pin, DEMAND)
    assert calls == []
    assert read_snapshot(root, pin, DEMAND) == first
    assert len(calls) == 1


def test_cache_eviction_forces_fresh_verified_load(tmp_path, inputs, monkeypatch):
    assert lake_snapshot._PURE_CACHE_CAPACITY == 32
    monkeypatch.setattr(lake_snapshot, "_PURE_CACHE_CAPACITY", 1)
    pin = publish(tmp_path, inputs)
    newer = publish(tmp_path, [inputs[0], batch(tmp_path / "c", "late", E, E, 20)], pin)
    rows = read_snapshot(tmp_path, pin, DEMAND)
    calls = track_select(monkeypatch)
    newer_rows = read_snapshot(tmp_path, newer, DEMAND)
    assert read_snapshot(tmp_path, newer, DEMAND) == newer_rows
    assert len(calls) == 1
    assert read_snapshot(tmp_path, pin, DEMAND) == rows
    assert len(calls) == 2
    assert read_snapshot(tmp_path, newer, DEMAND) == newer_rows
    assert len(calls) == 3


def test_scope_only_entry_checks_pin_scope_and_cache_limits(tmp_path, inputs, monkeypatch):
    pin = publish(tmp_path, inputs)
    newer = publish(tmp_path, [inputs[0], batch(tmp_path / "c", "late", E, E, 20)], pin)
    monkeypatch.setattr(lake_snapshot, "_PURE_CACHE_MAX_ROWS", 1)
    monkeypatch.setattr(lake_snapshot, "_PURE_CACHE_CAPACITY", 1)
    # Records from the cold verifies would otherwise answer every evicted
    # re-verification; this test exercises the pure-cache lifecycle alone.
    monkeypatch.setattr(lake_snapshot.verify_cache, "load", lambda pin, root: None)
    calls = track_select(monkeypatch)

    def verify(digest, demand=DEMAND):
        return _snapshot_inputs(tmp_path, digest, demand, scope_only=True)

    assert verify(pin) == verify(pin, DEMAND[:1]) == ([], {}, frozenset())
    (entry,) = lake_snapshot._PURE_CACHE.values()
    assert entry.rows is None and not entry.positions
    with pytest.raises(ValueError, match="outside scope"):
        verify(pin, [CoverageCell("spot-bar", E, "BBB")])
    with pytest.raises(ValueError):
        verify("0" * 64)
    assert len(calls) == 1
    verify(newer)
    verify(pin)
    assert len(calls) == 3
    lake_snapshot._reset_after_fork()
    monkeypatch.setattr(lake_snapshot, "_PURE_CACHE_MAX_INPUT_BYTES", entry.input_bytes - 1)
    verify(pin)
    verify(pin)
    assert not lake_snapshot._PURE_CACHE
    assert len(calls) == 5


def test_cross_day_revision_cache_keeps_window_and_cutoff_separate(tmp_path, monkeypatch):
    from test_manifest_replay import D1, D2, D3, _minute_bundle

    from joseph_dal import AdmissionError, admit_capabilities

    root, pin, scope, make = _minute_bundle(tmp_path, monkeypatch, groups=((D1, D2), (D3,)))
    monkeypatch.setattr(lake_snapshot, "_PURE_CACHE_MAX_ROWS", 8)
    calls = track_select(monkeypatch)
    cap = scope[0].capability_id

    def read(tag, day, cutoff):
        req = make(tag, day, datetime.combine(cutoff, datetime.max.time(), UTC))
        return list(admit_capabilities(req).events(cap))

    first = read("first", D1, D1)
    assert [row["day"] for row in first] == [D1] * 4
    assert [row["symbol"] for row in first] == ["AAA", "BBB"] * 2
    with pytest.raises(AdmissionError, match="cutoff"):
        read("early", D2, D1)
    second = read("second", D2, D2)
    assert [row["day"] for row in second] == [D2] * 4
    assert len(calls) == 1
    loads = track_load(monkeypatch)
    assert len(read("switch", D3, D3)) == 4
    assert read("return", D1, D1) == first
    assert len(calls) == 3 and not loads
    assert read("reuse", D2, D2) == second
    assert len(calls) == 3
    (entry,) = lake_snapshot._PURE_CACHE.values()
    assert entry.row_scope == frozenset(scope[:4])
    assert len(entry.rows) == 8
    assert entry.minute_index is not None
    (root / f"{pin}.json").write_bytes(b"changed")
    with pytest.raises(ValueError, match="changed"):
        read("tamper", D2, D2)
    with pytest.raises(ValueError, match="digest"):
        lake_snapshot.recheck_identity(root, pin)


@pytest.mark.parametrize("budget", ["_MAX_INDEX_BYTES", "_MAX_PROJECTION_ROWS"])
def test_revision_window_falls_back_to_requested_cells(tmp_path, monkeypatch, budget):
    from test_manifest_replay import D1, D2, D3, _minute_bundle

    root, pin, scope, _ = _minute_bundle(tmp_path, monkeypatch, groups=((D1, D2), (D3,)))
    monkeypatch.setattr(lake_snapshot, "_PURE_CACHE_MAX_ROWS", 8)
    monkeypatch.setattr(lake_snapshot, budget, 4)
    calls = track_select(monkeypatch)
    for day, cells in [(D1, scope[:2]), (D2, scope[2:4])]:
        rows = read_snapshot(root, pin, cells)
        assert [row["day"] for row in rows] == [day] * 4
        assert read_snapshot(root, pin, cells) == rows
        (entry,) = lake_snapshot._PURE_CACHE.values()
        assert entry.row_scope == frozenset(cells)
        assert len(entry.rows) == 4
    assert len(calls) == 2


@pytest.mark.parametrize("interval", [1, 5])
@pytest.mark.parametrize("cap", ["spot-bar-minute", "future-bar-minute"])
def test_large_minute_scope_streams_all_batches_before_projection(
    tmp_path, monkeypatch, interval, cap
):
    from test_manifest_replay import _minute_bundle

    root, pin, scope, _ = _minute_bundle(tmp_path, monkeypatch, interval=interval, cap=cap)
    _clear_snapshot_pure_cache()
    monkeypatch.setattr(lake_snapshot, "_PURE_CACHE_MAX_ROWS", 4)
    from joseph_dal import row_store

    original = row_store._decode_rows
    index = lake_snapshot._index_snapshot
    retained = []

    def indexed(capability, rows, *args, **kwargs):
        retained.append(rows is not None)
        return index(capability, rows, *args, **kwargs)

    monkeypatch.setattr(lake_snapshot, "_index_snapshot", indexed)
    decoded = []

    def counted(*args, **kwargs):
        for item in original(*args, **kwargs):
            decoded.append(item[0])
            yield item

    monkeypatch.setattr(row_store, "_decode_rows", counted)
    assert _snapshot_inputs(root, pin, scope, scope_only=True) == ([], {}, frozenset())
    assert retained == [False]
    assert len(decoded) == 12 and set(decoded) == set(scope)
    (entry,) = lake_snapshot._PURE_CACHE.values()
    assert entry.rows is None
    first = read_snapshot(root, pin, scope[:2])
    assert [row["symbol"] for row in first] == ["AAA", "BBB"] * 2
    assert read_snapshot(root, pin, scope[:2]) == first
    assert len(decoded) == 20


@pytest.mark.parametrize("fault", ["duplicate", "mutation", "late_bar", "reverse"])
def test_large_minute_scope_rejects_invalid_last_batch(tmp_path, monkeypatch, fault):
    from test_manifest_replay import _minute_bundle

    root, pin, scope, _ = _minute_bundle(tmp_path, monkeypatch)
    _clear_snapshot_pure_cache()
    monkeypatch.setattr(lake_snapshot, "_PURE_CACHE_MAX_ROWS", 4)
    from joseph_dal import row_store

    original = row_store._decode_rows

    def corrupt(*args, **kwargs):
        for item in original(*args, **kwargs):
            yield item
            if item[0] == scope[-1]:
                if fault == "duplicate":
                    yield item
                elif fault == "late_bar":
                    yield item[0], item[1], dict(item[2], bar_timestamp="2099-01-01T09:35:00+00:00")
                elif fault == "reverse":
                    yield item[0], item[1].replace(year=2000), item[2]
                else:
                    path = root / f"{pin}.json"
                    path.write_bytes(path.read_bytes() + b" ")

    monkeypatch.setattr(row_store, "_decode_rows", corrupt)
    error = {
        "duplicate": "duplicate coordinate",
        "mutation": "files changed while loading",
        "late_bar": "invalid bar_timestamp",
        "reverse": "event time decreased",
    }[fault]
    with pytest.raises(ValueError, match=error):
        _snapshot_inputs(root, pin, scope[:1], scope_only=True)
    assert not lake_snapshot._PURE_CACHE


def test_minute_scope_falls_back_for_overlapping_batches(tmp_path, monkeypatch):
    from test_manifest_replay import _minute_bundle

    root, pin, scope, _ = _minute_bundle(tmp_path, monkeypatch)
    doc = lake_snapshot._load(root, pin)
    doc["batches"].append(doc["batches"][0])
    monkeypatch.setattr(lake_snapshot, "_PURE_CACHE_MAX_ROWS", 4)
    with pytest.raises(ValueError, match="duplicate coordinate"):
        lake_snapshot._select(root, doc, frozenset(scope), _scope_only=True)


@pytest.mark.parametrize("fallback", [False, True])
def test_minute_scope_fused_and_fallback_match_ordered_stream(tmp_path, monkeypatch, fallback):
    from test_manifest_replay import _minute_bundle

    from joseph_dal import file_reader, row_store

    root, pin, scope, _ = _minute_bundle(tmp_path, monkeypatch, combine=True)
    expected = read_snapshot(root, pin, scope)
    _clear_snapshot_pure_cache()
    # The disk record from the first read would answer the scope-only pass
    # without the fused scan this test exercises.
    monkeypatch.setenv("JOSEPH_DAL_VERIFY_CACHE", str(tmp_path / "no-verify-cache"))
    original = file_reader._prepare_export
    decode = row_store._decode_rows
    calls = []
    rows = []

    def prepare(*args, **kwargs):
        items = original(*args, **kwargs)
        calls.append(len(items))
        if fallback and len(calls) == 1:
            # A different final selection cannot reuse tentative observations.
            return items[::-1]
        return items

    def counted(*args, **kwargs):
        for item in decode(*args, **kwargs):
            rows.append(item[0])
            yield item

    monkeypatch.setattr(file_reader, "_prepare_export", prepare)
    monkeypatch.setattr(row_store, "_decode_rows", counted)
    assert _snapshot_inputs(root, pin, scope, scope_only=True) == ([], {}, frozenset())
    assert read_snapshot(root, pin, scope) == expected
    assert calls == ([3, 3] if fallback else [3])
    assert len(rows) == (36 if fallback else 12)


@pytest.mark.parametrize("sequential", [True, False])
def test_minute_scope_checks_order_across_revisions(tmp_path, monkeypatch, sequential):
    from test_manifest_replay import D1, _minute_bundle

    from joseph_dal import row_store, streaming

    root, pin, scope, _ = _minute_bundle(tmp_path, monkeypatch, combine=True)
    _clear_snapshot_pure_cache()
    decode = row_store._decode_rows

    def reordered(*args, **kwargs):
        for cell, stamp, row in decode(*args, **kwargs):
            # Each individual revision is monotone, but the second starts
            # before the first ends.
            yield cell, stamp.replace(year=2099) if cell.day == D1 else stamp, row

    monkeypatch.setattr(row_store, "_decode_rows", reordered)
    monkeypatch.setattr(streaming, "_windows_disjoint_in_order", lambda items: sequential)
    if sequential:
        with pytest.raises(ValueError, match="event time decreased"):
            _snapshot_inputs(root, pin, scope, scope_only=True)
        assert not lake_snapshot._PURE_CACHE
    else:
        expected = read_snapshot(root, pin, scope)
        _clear_snapshot_pure_cache()
        _snapshot_inputs(root, pin, scope, scope_only=True)
        assert read_snapshot(root, pin, scope) == expected


REPLAY_CAPS = (
    ("spot-bar", None),
    ("execution-costs", None),
    ("trading-calendar", None),
    ("spot-bar-minute", 5),
    ("future-bar-minute", 5),
    ("future-contract-catalog", None),
)
REPLAY_FETCH = datetime(2024, 2, 12, tzinfo=UTC)
UNSCOPED = ("trading-calendar", "execution-costs")


def replay_days(count=20):
    days = []
    day = date(2024, 1, 15)
    while len(days) < count:
        if day.weekday() < 5:
            days.append(day)
        day += timedelta(days=1)
    return days


def replay_clock(day):
    return datetime.combine(day, datetime.min.time(), UTC) + timedelta(hours=9)


def replay_cells(cap, interval, days):
    if cap == "future-contract-catalog":
        symbol = "CFFEX.ZZ"
    elif cap in UNSCOPED:
        symbol = None
    else:
        symbol = "AAA"
    return [CoverageCell(cap, day, symbol, interval) for day in days]


def replay_symbols(cap):
    if cap in UNSCOPED:
        return None
    return ["CFFEX.ZZ" if cap == "future-contract-catalog" else "AAA"]


def replay_minute_rows(capability):
    def fetch(cells):
        rows = []
        for cell in sorted(cells, key=lambda c: (c.day, c.symbol or "")):
            stamp = replay_clock(cell.day) + timedelta(minutes=35)
            row = {
                "day": cell.day.isoformat(),
                "symbol": cell.symbol,
                "interval": 5,
                "close": 10.0,
                "known_at": stamp.isoformat(),
                "timestamp": stamp.isoformat(),
                "bar_timestamp": stamp.isoformat(),
            }
            if capability == "future-bar-minute":
                row.update(
                    instrument=cell.symbol,
                    open=10.0,
                    high=11.0,
                    low=9.0,
                    volume=100.0,
                    field_known_at=dict.fromkeys(
                        ("open", "high", "low", "close", "volume"), stamp.isoformat()
                    ),
                )
            rows.append(row)
        return rows

    return fetch


def replay_roles(tmp_path, days):
    from joseph_dal.export import export_window
    from joseph_dal.row_provider import RowFetchResult, RowProviderSpec
    from joseph_dal.row_registration import register_row_provider
    from joseph_dal.schemas import default_registry

    calendar = calendar_provider()
    roles = []
    for cap, interval in REPLAY_CAPS:
        root = tmp_path / f"lake-{cap}"
        cells = replay_cells(cap, interval, days)
        if cap == "trading-calendar":
            span = days[-1] - days[0]
            cells = [
                CoverageCell(cap, days[0] + timedelta(days=offset), None, interval)
                for offset in range(span.days + 1)
            ]
        if cap == "trading-calendar":
            source = calendar.provider_id
            providers = providers_map(calendar)
        elif cap == "future-contract-catalog":
            source = "role-catalog"
            schema = default_registry().for_capability(cap)

            def catalog_fetch(targets):
                rows = []
                for cell in sorted(targets, key=lambda c: (c.day, c.symbol or "")):
                    at = replay_clock(cell.day)
                    base = {
                        "symbol": f"CFFEX.ZZ{cell.day.strftime('%y%m')}",
                        "product": cell.symbol,
                        "listing_date": cell.day,
                        "maturity_date": date(2024, 6, 21),
                        "multiplier": 300.0,
                        "tick_size": 0.2,
                    }
                    rows.append(
                        base
                        | {
                            "day": cell.day.isoformat(),
                            "timestamp": at,
                            "known_at": at,
                            "field_known_at": dict.fromkeys(base, at),
                        }
                    )
                return RowFetchResult(
                    rows=rows,
                    covered_empty=frozenset(),
                    completeness={cell: replay_clock(cell.day) for cell in targets},
                )

            spec = RowProviderSpec(
                provider_id=source,
                capability_id=cap,
                fields=schema.fields,
                pit_fields=schema.pit_fields,
                cell_key=lambda row, capability=cap: CoverageCell(
                    capability, date.fromisoformat(str(row["day"])), row["product"]
                ),
                fetch=catalog_fetch,
                source_identity=source,
                transports=("file",),
            )
            registration = register_row_provider(
                spec, registry=default_registry(), transports=("file",)
            )
            providers = providers_map(calendar) | {source: registration}
        else:
            source = f"role-{cap}"
            fetch = replay_minute_rows(cap) if interval else None
            bars = make_row_provider(source, cap, fetch=fetch)
            providers = providers_map(calendar, bars)
        doc = export_window(
            source,
            cap,
            start=days[0],
            end=days[-1],
            symbols=replay_symbols(cap),
            interval=interval,
            providers=providers,
            sources={"trading-calendar": ["fixture-cal"]},
            lake_dir=root / "batch",
            instrument_kind="etf" if cap == "execution-costs" else None,
        )
        stamps = {
            rev["record"]["revision_id"]: REPLAY_FETCH
            for chunk in doc["chunks"]
            for rev in chunk["revisions"]
        }
        item = LakeExport(
            doc, stamps, "UTC", "fraction", "v1", "identity", "09:30" if interval else None
        )
        pin = publish_snapshot(
            root,
            [item],
            cells,
            cutover=Cutover("test", cap, interval, days[-1], source, source),
            parent=None,
        )
        roles.append((root, pin, cells))
    return roles


def track_changed_identity(monkeypatch):
    original = lake_snapshot._changed_identity
    calls = []

    def counted(identities):
        calls.append(identities)
        return original(identities)

    monkeypatch.setattr(lake_snapshot, "_changed_identity", counted)
    return calls


def test_identity_check_on_every_warm_read(tmp_path, monkeypatch):
    days = replay_days()
    roles = replay_roles(tmp_path, days)
    sweeps = track_changed_identity(monkeypatch)
    for day in days:
        for root, pin, cells in roles:
            sweeps.clear()
            read_snapshot(root, pin, [cell for cell in cells if cell.day == day])
            if day != days[0]:
                assert any(check[0][0] == root.resolve() for check in sweeps)


def _pushdown_lake(tmp_path):
    days = replay_days(48)
    symbols = [f"A{i:02d}" for i in range(10)]
    bars = make_row_provider("perf-src", "spot-bar")
    cells = [CoverageCell("spot-bar", day, symbol) for day in days for symbol in symbols]
    root = tmp_path / "lake"
    root.mkdir()
    doc = export_window(
        "perf-src",
        "spot-bar",
        start=days[0],
        end=days[-1],
        symbols=symbols,
        providers=providers_map(calendar_provider(), bars),
        sources={"trading-calendar": ["fixture-cal"]},
        lake_dir=root / "_staging" / "perf-src",
    )
    stamps = {
        rev["record"]["revision_id"]: FETCH for chunk in doc["chunks"] for rev in chunk["revisions"]
    }
    item = LakeExport(doc, stamps, "UTC", "fraction", "v1", "identity")
    pin = publish_snapshot(
        root,
        [item],
        cells,
        cutover=Cutover("test", "spot-bar", None, days[-1], "perf-src", "perf-src"),
        parent=None,
    )
    return root, pin, cells, days


def test_identity_rechecked_after_replay_end(tmp_path, inputs):
    pin = publish(tmp_path, inputs)
    read_snapshot(tmp_path, pin, DEMAND)
    assert lake_snapshot.recheck_identity(tmp_path, pin) is None
    next((tmp_path / "objects").rglob("*.parquet")).write_bytes(b"tampered after replay")
    with pytest.raises(ValueError, match="changed"):
        lake_snapshot.recheck_identity(tmp_path, pin)
    manifest = tmp_path / f"{pin}.json"
    manifest.write_bytes(manifest.read_bytes() + b" ")
    with pytest.raises(ValueError, match="digest"):
        lake_snapshot.recheck_identity(tmp_path, pin)
    manifest.unlink()
    with pytest.raises(ValueError, match="changed"):
        lake_snapshot.recheck_identity(tmp_path, pin)


def _pushdown_cells(cells, symbols):
    return frozenset(cell for cell in cells if cell.symbol in symbols)


def test_select_decodes_only_requested_contracts(tmp_path, monkeypatch):
    import pyarrow.compute as pc

    root, pin, cells, days = _pushdown_lake(tmp_path)
    requested = _pushdown_cells(cells, ("A00", "A01"))
    predicate = pc.field("day").isin(days) & pc.field("symbol").isin(["A00", "A01"])
    monkeypatch.setattr(lake_snapshot, "_PURE_CACHE_MAX_ROWS", 1)
    assert len(read_snapshot(root, pin, cells)) == 480
    before = decoded_rows()
    assert len(read_snapshot(root, pin, requested)) == 96
    assert decoded_rows() - before == 480
    before = decoded_rows()
    rows, _clocks, _empty = _snapshot_inputs(root, pin, requested, predicate=predicate)
    assert decoded_rows() - before == 96
    assert len(rows) == 96


def test_select_predicate_none_unchanged(tmp_path, inputs, monkeypatch):
    pin = publish(tmp_path, inputs)
    expected = read_snapshot(tmp_path, pin, DEMAND)
    assert [r["close"] for r in expected] == [41, 11]
    assert _snapshot_inputs(tmp_path, pin, DEMAND, predicate=None)[0] == expected
    monkeypatch.setattr(lake_snapshot, "_PURE_CACHE_MAX_ROWS", 1)
    _clear_snapshot_pure_cache()
    assert len(read_snapshot(tmp_path, pin, DEMAND)) == 2
    replay = _snapshot_inputs(tmp_path, pin, DEMAND, predicate=None)
    assert replay[0] == expected
    assert _snapshot_inputs(tmp_path, pin, DEMAND) == replay


def test_select_predicate_result_equals_post_filter(tmp_path, monkeypatch):
    import pyarrow.compute as pc

    root, pin, cells, days = _pushdown_lake(tmp_path)
    requested = _pushdown_cells(cells, ("A00", "A01"))
    keys = {(cell.day, cell.symbol) for cell in requested}
    full = read_snapshot(root, pin, cells)
    expected = [row for row in full if (row["day"], row["symbol"]) in keys]
    assert len(expected) == 96
    monkeypatch.setattr(lake_snapshot, "_PURE_CACHE_MAX_ROWS", 1)
    _clear_snapshot_pure_cache()
    plain = _snapshot_inputs(root, pin, requested)
    assert plain[0] == expected
    predicate = pc.field("day").isin(days) & pc.field("symbol").isin(["A00", "A01"])
    predicated = _snapshot_inputs(root, pin, requested, predicate=predicate)
    assert predicated == plain
    assert LakeRows(root=root, pin=pin)(requested).rows == expected


def test_select_predicate_bad_falls_back(tmp_path, monkeypatch):
    import pyarrow.compute as pc

    root, pin, cells, _ = _pushdown_lake(tmp_path)
    requested = _pushdown_cells(cells, ("A00", "A01"))
    monkeypatch.setattr(lake_snapshot, "_PURE_CACHE_MAX_ROWS", 1)
    assert len(read_snapshot(root, pin, cells)) == 480
    _clear_snapshot_pure_cache()
    before = decoded_rows()
    plain = _snapshot_inputs(root, pin, requested)
    assert decoded_rows() - before == 480
    bad = [
        pc.field("missing_column") == "A00",
        pc.field("close") == "not-a-number",
        42,
    ]
    for predicate in bad:
        before = decoded_rows()
        fell_back, clocks, empty = _snapshot_inputs(root, pin, requested, predicate=predicate)
        assert (fell_back, clocks, empty) == plain
        assert decoded_rows() - before == 480


def test_personal_fixed_bundle_reuse_is_isolated(tmp_path, monkeypatch):
    import json

    from test_manifest_replay import D1, D2, STAMP, _minute_bundle

    from joseph_dal import AdmissionError, admit_capabilities, verify, verify_cache

    monkeypatch.setenv("JOSEPH_DAL_VERIFY_CACHE", str(tmp_path / "cache"))
    monkeypatch.setenv("JOSEPH_DAL_PERSONAL_RESEARCH", "1")
    root, pin, scope, request = _minute_bundle(tmp_path, monkeypatch)
    cap = scope[0].capability_id
    _clear_snapshot_pure_cache()

    def events(tag, day):
        return list(admit_capabilities(request(tag, day)).events(cap))

    cold = events("first", D1)
    (path,) = (tmp_path / "cache/personal-v1").glob("*.json")
    walks = track_changed_identity(monkeypatch)
    assert events("warm", D1) == cold
    _clear_snapshot_pure_cache()
    later = verify._local_date() + timedelta(days=100)
    monkeypatch.setattr(verify, "_local_date", lambda: later)
    assert all(row["day"] == D2 for row in events("later", D2))
    assert not walks
    with pytest.raises(AdmissionError, match="cutoff"):
        admit_capabilities(request("early", D1, STAMP))
    assert verify_cache.personal_key() is None
    key = lake_snapshot._capability_key(root, pin, cap)
    assert lake_snapshot._cached_snapshot(key) is None
    with verify_cache.personal_replay("b" * 64):
        assert lake_snapshot._cached_snapshot(key) is None
    _clear_snapshot_pure_cache()
    path.write_text("{")
    assert events("recover", D1) == cold
    assert path.read_bytes() != b"{"

    doc = json.loads((root / f"{pin}.json").read_bytes())
    other = doc["batches"][-1]["manifest"]["chunks"][0]["revisions"][-1]
    next((root / other["root"]).rglob("*.parquet")).write_bytes(b"corrupt")
    assert events("trusted", D1) == cold
    with pytest.raises((AdmissionError, ValueError), match="digest|verification|changed|invalid"):
        admit_capabilities(replace(request("ordinary", D1), read_policy="local_first"))
    monkeypatch.setenv("JOSEPH_DAL_FULL_VERIFICATION", "1")
    with pytest.raises((AdmissionError, ValueError), match="digest|verification|changed|invalid"):
        events("force", D1)
