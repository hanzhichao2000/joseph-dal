from __future__ import annotations

import hashlib
import importlib.util
import shutil
from datetime import UTC, date, datetime, timedelta
from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq
import pytest
from joseph_api import RevisionFile, RevisionRecord, RevisionWindow
from joseph_dal_cnequity.rows import historical_visible, spot_bar_source

from joseph_dal.coverage import CoverageCell
from joseph_dal.exceptions import RevisionVerificationError
from joseph_dal.row_registration import register_row_provider
from joseph_dal.row_store import iter_rows, write_rows
from joseph_dal.schemas import default_registry
from joseph_dal.streaming import ScopedRevision, open_stream
from joseph_dal.vector_validate import make_scope
from joseph_dal.verify import admit_receipt_file

DAY = date(2030, 1, 7)
CELL = CoverageCell("spot-bar", DAY, "SSE.000001")
BAR = datetime(2030, 1, 7, 7, tzinfo=UTC)
AT_18 = datetime(2030, 1, 7, 10, tzinfo=UTC)
AT_19 = datetime(2030, 1, 7, 11, tzinfo=UTC)
OBSERVED = datetime(2030, 2, 1, 1, tzinfo=UTC)


def source(tmp_path, clock_fields=None):
    # Exercise the real parquet source, its pinned receipt and row normalization.
    path = Path(__file__).resolve().parents[3] / "tests/test_cnequity_daily_batch.py"
    spec = importlib.util.spec_from_file_location("daily_source_fixture", path)
    assert spec and spec.loader
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    lake, notices, metadata, inventory = module.evidence.__wrapped__(tmp_path)
    file = lake / "daily_bars" / "part.parquet"
    bars = pq.read_table(file).to_pylist()
    for bar in bars:
        bar.update(historical_publication_status="unknown", historical_observation_status="unknown")
    bars[0].update(clock_fields or {})
    pq.write_table(pa.Table.from_pylist(bars), file)
    root = tmp_path / "source"
    root.mkdir()
    shutil.copytree(lake, root / "lake")
    shutil.copytree(notices, root / "notices")
    shutil.copyfile(metadata, root / "daily-metadata.json")
    shutil.copyfile(inventory, root / "action-inventory.json")
    (root / "publication-proof.txt").write_text("synthetic publication evidence")
    files = tuple(
        RevisionFile(
            path=p.relative_to(root).as_posix(),
            digest=hashlib.sha256(p.read_bytes()).hexdigest(),
            size=p.stat().st_size,
        )
        for p in sorted(root.rglob("*"))
        if p.is_file()
    )
    digest = RevisionRecord.compute_content_digest("source-test", "1", "fixture", files)
    record = RevisionRecord(
        capability_id="source-test",
        schema_version="1",
        source="fixture",
        revision_id=digest,
        content_digest=digest,
        files=files,
        window=RevisionWindow(start=DAY, end=date(2030, 1, 9)),
    )
    (root / "source.json").write_text(record.to_json())
    expected = tmp_path / "expected.json"
    expected.write_text(record.to_json())
    return {"root": str(root), "receipt": "source.json", "expected_record": str(expected)}


def fetch(settings, **options):
    provider = spot_bar_source(**settings, **options)
    (row,) = provider.fetch(frozenset({CELL}))
    return provider, row


def test_opt_in_preserves_15_close_and_separates_identity_and_cutoffs(tmp_path):
    settings = source(tmp_path)
    old, original = fetch(settings)
    historical, row = fetch(settings, historical_research=True)
    assert old.source.startswith("cnequity-daily-historical-18-v2-default:")
    assert historical.source.startswith("cnequity-daily-historical-18-v2-explicit:")
    assert historical.source != old.source
    trusted, _ = fetch(settings, historical_research=True, trust_source_publication=True)
    assert trusted.source != historical.source
    scope = make_scope(
        "spot-bar", {CELL: ("r", AT_19)}, "source", "Asia/Shanghai", None, None, False
    )
    assert scope.check(row["timestamp"], row)[0] == CELL
    forged = {**row, "research_available_at": BAR.isoformat()}
    with pytest.raises(ValueError, match="inconsistent research availability"):
        historical_visible(forged, BAR)
    with pytest.raises(ValueError, match="observation evidence"):
        historical_visible({**row, "source_observation_status": "lost"}, AT_19)
    assert original["bar_timestamp"] == row["bar_timestamp"] == BAR
    assert row["availability_basis"] == "assumed" and row["known_at"] == AT_18
    assert row["source_publication_status"] == row["source_observation_status"] == "unknown"
    assert row["research_available_basis"] == "assumed-shanghai-18"
    assert not historical_visible(row, BAR)
    assert not historical_visible(row, AT_18 - timedelta(minutes=1))
    assert historical_visible(row, AT_18)
    assert historical_visible(row, AT_19)
    assert historical_visible(original, AT_19)
    with pytest.raises(ValueError, match="timezone-aware"):
        historical_visible(row, datetime(2030, 1, 7, 18))


def test_source_late_publication_and_observation_are_distinct(tmp_path):
    settings = source(
        tmp_path,
        {
            "historical_publication_status": "verified",
            "historical_publication_at": AT_19.isoformat(),
            "historical_publication_evidence": "publication-proof.txt",
            "historical_observation_status": "recorded",
            "historical_observed_at": OBSERVED.isoformat(),
        },
    )
    with pytest.raises(ValueError, match="explicit source trust"):
        fetch(settings, historical_research=True)
    provider, row = fetch(settings, historical_research=True, trust_source_publication=True)
    assert row["source_publication_at"] == AT_19.isoformat()
    assert row["source_observed_at"] == OBSERVED.isoformat()
    assert row["source_publication_status"] == "verified"
    assert row["source_observation_status"] == "recorded"
    assert row["research_available_at"] == AT_19.isoformat()
    assert row["research_available_basis"] == "source-publication-later"
    assert not historical_visible(row, AT_18)
    assert not historical_visible(row, AT_19 - timedelta(minutes=1))
    assert historical_visible(row, AT_19)  # historical availability is not acquisition time
    destination = tmp_path / "persisted"
    record = write_rows([(CELL, row)], spec=provider, schema_version="1", out_dir=destination)
    (destination / "record.json").write_text(record.to_json())
    revision = admit_receipt_file(destination, "record.json", record)
    ((cell, timestamp, restored),) = iter_rows(revision, spec=provider, cells=frozenset({CELL}))
    assert cell == CELL and timestamp == AT_19
    assert restored["source_publication_at"] == AT_19.isoformat()
    assert restored["source_observed_at"] == OBSERVED.isoformat()
    assert not historical_visible(restored, AT_18) and historical_visible(restored, AT_19)
    registration = register_row_provider(provider, registry=default_registry())
    scoped = [ScopedRevision(revision, frozenset({CELL}))]
    for cutoff in (BAR, AT_18 - timedelta(minutes=1), AT_18, AT_19):
        stream = open_stream(scoped, "spot-bar", registration.provider, cutoff=cutoff)
        assert stream.peek() == (AT_19 if cutoff >= AT_19 else None)


def test_observation_alone_is_not_a_publication_time(tmp_path):
    settings = source(
        tmp_path,
        {
            "historical_observation_status": "recorded",
            "historical_observed_at": OBSERVED.isoformat(),
        },
    )
    _, row = fetch(settings, historical_research=True)
    assert row["source_publication_status"] == "unknown"
    assert row["source_observed_at"] == OBSERVED.isoformat()
    assert row["research_available_at"] == AT_18.isoformat()


@pytest.mark.parametrize(
    "fields, error",
    [
        ({"historical_publication_status": None}, "explicit historical clock statuses"),
        ({"historical_observation_status": None}, "explicit historical clock statuses"),
        ({"known_at": "invalid"}, "timezone-aware"),
        ({"publication_timestamp": "invalid"}, "timezone-aware"),
        ({"observed_at": "invalid"}, "timezone-aware"),
        ({"fetched_at": "invalid"}, "timezone-aware"),
        ({"historical_publication_status": "lost"}, "was lost"),
        ({"historical_observation_status": "lost"}, "was lost"),
        (
            {
                "historical_publication_status": "verified",
                "historical_publication_at": "2030-01-07T19:00:00",
                "historical_publication_evidence": "publication-proof.txt",
            },
            "timezone-aware",
        ),
        ({"historical_publication_at": AT_19.isoformat()}, "unknown publication"),
        ({"historical_observed_at": OBSERVED.isoformat()}, "unknown observation"),
        (
            {
                "historical_publication_status": "verified",
                "historical_publication_at": AT_19.isoformat(),
            },
            "evidence path",
        ),
        (
            {
                "historical_publication_status": "verified",
                "historical_publication_at": AT_19.isoformat(),
                "historical_publication_evidence": "not-in-receipt.txt",
            },
            "not in admitted revision",
        ),
        (
            {"historical_observation_status": "recorded", "historical_observed_at": "bad"},
            "timezone-aware",
        ),
    ],
)
def test_invalid_or_lost_evidence_is_refused(tmp_path, fields, error):
    settings = source(tmp_path, fields)
    with pytest.raises((ValueError, RevisionVerificationError), match=error):
        fetch(settings, historical_research=True, trust_source_publication=True)


def test_verified_publication_supersedes_fallback(tmp_path):
    settings = source(
        tmp_path,
        {
            "historical_publication_status": "verified",
            "historical_publication_at": (BAR + timedelta(hours=1)).isoformat(),
            "historical_publication_evidence": "publication-proof.txt",
        },
    )
    _, row = fetch(settings, historical_research=True, trust_source_publication=True)
    assert row["source_publication_at"] == (BAR + timedelta(hours=1)).isoformat()
    assert row["known_at"] == BAR + timedelta(hours=1)
    assert row["research_available_basis"] == "source-publication"


def test_original_offset_strings_are_preserved(tmp_path):
    published = "2030-01-07T19:00:00+08:00"
    observed = "2030-02-01T09:00:00+08:00"
    settings = source(
        tmp_path,
        {
            "historical_publication_status": "verified",
            "historical_publication_at": published,
            "historical_publication_evidence": "publication-proof.txt",
            "historical_observation_status": "recorded",
            "historical_observed_at": observed,
        },
    )
    _, row = fetch(settings, historical_research=True, trust_source_publication=True)
    assert row["source_publication_at"] == published
    assert row["source_observed_at"] == observed
    assert not historical_visible(row, AT_18)
    assert historical_visible(row, AT_19)


def test_shared_evidence_file_is_opened_once_per_fetch(monkeypatch):
    from contextlib import contextmanager
    from types import SimpleNamespace

    import joseph_dal_cnequity.rows as module

    calls = []

    @contextmanager
    def open_verified(path):
        from io import BytesIO

        calls.append(path)
        yield BytesIO(b"synthetic")

    revision = SimpleNamespace(
        record=SimpleNamespace(content_digest="fixture"), open_verified=open_verified
    )
    other = date(2030, 1, 8)
    clocks = {
        "historical_publication_status": "verified",
        "historical_publication_at": "2030-01-08T19:00:00+08:00",
        "historical_publication_evidence": "proof",
        "historical_observation_status": "unknown",
    }
    first = {**clocks, "historical_publication_at": "2030-01-07T19:00:00+08:00"}
    bars = {
        ("SSE.000001", DAY): {"close": 1, "volume": 1, "_historical_clocks": first},
        ("SSE.000001", other): {"close": 1, "volume": 1, "_historical_clocks": clocks},
    }
    monkeypatch.setattr(module, "_normalize_source", lambda *args, **kwargs: (bars, {}, {}))
    provider = module.spot_bar(revision, historical_research=True, trust_source_publication=True)
    provider.fetch(frozenset({CELL, CoverageCell("spot-bar", other, "SSE.000001")}))
    assert calls == ["proof"]
