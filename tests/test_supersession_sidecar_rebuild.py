from datetime import UTC, date, datetime

from joseph_dal.batch import select_preflight
from joseph_dal.coverage import CoverageCell
from joseph_dal.preflight import SourceSpec, preflight
from joseph_dal.row_provider import RowProviderSpec
from joseph_dal.row_registration import register_row_provider
from joseph_dal.schemas import default_registry
from joseph_dal.verify import admit_receipt_file

DAY = date(2024, 1, 2)
STAMP = datetime(2024, 1, 2, 7, 0, tzinfo=UTC)
CELL = CoverageCell("spot-bar", DAY, "AAA")


def _row(close, *, missing=False):
    row = {
        "day": DAY.isoformat(),
        "symbol": "AAA",
        "timestamp": STAMP,
        "known_at": STAMP,
        "open": close or 1.0,
        "high": close or 1.0,
        "low": close or 1.0,
        "close": close,
        "volume": 5.0,
    }
    if missing:
        row["missing"] = ["close"]
    return row


def test_supersession_record_survives_index_rebuild_and_bypassed_by_pin(tmp_path):
    calls = []

    def fetch(cells):
        calls.append(cells)
        if len(calls) == 1:
            return [_row(None, missing=True)]
        return [_row(42.0)]

    spec = RowProviderSpec(
        provider_id="sidecar-fixture",
        capability_id="spot-bar",
        fields=("open", "high", "low", "close", "volume"),
        pit_fields=(),
        cell_key=lambda row: CoverageCell(
            "spot-bar", date.fromisoformat(row["day"]), row["symbol"]
        ),
        fetch=fetch,
    )
    registration = register_row_provider(spec, registry=default_registry())
    providers = {"sidecar-fixture": registration}
    cache = tmp_path / "cache"

    first = select_preflight(
        [CELL], ["sidecar-fixture"], providers, work_dir=tmp_path / "w1", cache_dir=cache
    )[1]
    assert len(calls) == 2
    weak_id = first.manifest["superseded_revisions"][0]
    strong_id = first.manifest["revisions"][0]["record"]["revision_id"]
    assert weak_id != strong_id

    sidecars = list(cache.glob("provider-*/.dal-supersessions.json"))
    assert len(sidecars) == 1
    assert strong_id in sidecars[0].read_text()

    # Drop every in-process cache index so the next run rebuilds purely from receipts on disk.
    registration._cache_indexes.clear()

    warm = select_preflight(
        [CELL],
        ["sidecar-fixture"],
        providers,
        work_dir=tmp_path / "w2",
        cache_dir=cache,
        persist_manifest=False,
    )[1]
    assert len(calls) == 2
    assert warm.manifest["status"] == "success"
    assert warm.manifest["source_counters"]["attempts"] == 0
    assert len(warm.revisions) == 1
    assert warm.revisions[0].revision.record.revision_id == strong_id

    # Explicit pins bypass the sidecar and read the weak revision's original rows.
    weak_roots = [
        p
        for p in cache.glob("provider-*/*")
        if p.is_dir()
        and (p / "receipt.json").is_file()
        and admit_receipt_file(p, "receipt.json").record.revision_id == weak_id
    ]
    assert len(weak_roots) == 1
    pinned = preflight(
        {CELL},
        SourceSpec(registration.provider, revisions=tuple(weak_roots)),
        persist_manifest=False,
    )
    assert pinned.revisions[0].revision.record.revision_id == weak_id
