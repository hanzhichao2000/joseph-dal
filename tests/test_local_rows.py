"""The function-backed daily source rides on DAL's row-provider registration."""

from datetime import UTC, date, datetime, timedelta
from importlib import import_module

import pytest

from joseph_dal import local, replay_local
from joseph_dal.coverage import CoverageCell
from joseph_dal.function_source import _registration, _row_spec
from joseph_dal.partitioned import read_partition_manifest
from joseph_dal.publish import publish_revision
from joseph_dal.row_provider import RowProviderError
from joseph_dal.row_store import write_rows
from joseph_dal.schemas import default_registry
from joseph_dal.verify import admit_receipt_file

D1 = date(2024, 2, 5)
D2 = date(2024, 2, 6)


def scores(symbols, days):
    return [{"symbol": s, "day": d, "score": 1.5} for s in symbols for d in days]


def test_progress_is_reported_for_dispatch_reuse_and_preview(tmp_path, capsys):
    feed = local(scores)
    feed.prepare([("A", D1)], cache_dir=tmp_path, allow_acquire=True)
    first = capsys.readouterr().err
    assert "preflight reused=0 remaining=1" in first
    assert "preflight verified=1 remaining=0" in first
    feed.prepare([("A", D1)], cache_dir=tmp_path, allow_acquire=True)
    assert "preflight reused=1 remaining=0" in capsys.readouterr().err
    feed.preflight([("B", D1)], cache_dir=tmp_path)
    assert "preflight verified=0 remaining=1" in capsys.readouterr().err


def test_local_daily_schema_is_a_dal_registry_entry():
    schema = default_registry().for_capability("customized-data")
    assert schema.capability_id == "customized-data"
    with pytest.raises(RowProviderError, match="already has a DAL schema"):
        default_registry().register(schema)


def test_published_revision_uses_the_dal_row_layout(tmp_path):
    feed = local(scores)
    result = feed.prepare([("A", D1), ("A", D2)], cache_dir=tmp_path, allow_acquire=True)
    (entry,) = result.manifest["revisions"]
    revision = admit_receipt_file(entry["root"], "receipt.json")
    manifest = read_partition_manifest(revision)
    assert manifest.coverage.cells == {
        CoverageCell("customized-data", D1, "A"),
        CoverageCell("customized-data", D2, "A"),
    }
    assert [row["score"] for row in result.rows] == [1.5, 1.5]
    assert [row["day"] for row in result.rows] == [D1.isoformat(), D2.isoformat()]


def test_columns_are_open_and_varying_across_rows(tmp_path):
    def uneven(symbols, days):
        return [
            {"symbol": "A", "day": D1, "score": 1, "tags": ["x", {"y": None}]},
            {"symbol": "B", "day": D1, "other": "text"},
        ]

    feed = local(uneven)
    result = feed.prepare([("A", D1), ("B", D1)], cache_dir=tmp_path, allow_acquire=True)
    assert result.rows[0] == {
        "symbol": "A",
        "day": D1.isoformat(),
        "score": 1,
        "tags": ["x", {"y": None}],
    }
    assert result.rows[1] == {"symbol": "B", "day": D1.isoformat(), "other": "text"}
    assert replay_local(result.manifest).rows == result.rows


def test_availability_evidence_does_not_reorder_the_daily_stream(tmp_path):
    late = datetime(2024, 3, 1, tzinfo=UTC)

    def rows(symbols, days):
        return [
            {"symbol": "A", "day": D2, "score": 2, "known_at": datetime(2024, 2, 7, tzinfo=UTC)},
            {"symbol": "A", "day": D1, "score": 1, "known_at": late},
        ]

    result = local(rows).prepare([("A", D1), ("A", D2)], cache_dir=tmp_path, allow_acquire=True)
    assert [row["day"] for row in result.rows] == [D1.isoformat(), D2.isoformat()]
    assert result.rows[0]["known_at"] == late.isoformat()
    assert not result.unverified


def test_unstamped_revision_is_replayable_but_never_an_automatic_hit(tmp_path):
    registration = _registration("local-" + "0" * 64)
    cell = CoverageCell("customized-data", D1, "A")
    row = {"day": D1.isoformat(), "symbol": "A", "payload": '{"score":1}'}
    schema = default_registry().for_capability("customized-data")

    class Unstamped:
        def export(self, capability, window, out_dir):
            return write_rows(
                [(cell, row)],
                spec=_row_spec(registration.provider_id, lambda cells: []),
                schema_version=schema.schema_version,
                out_dir=out_dir,
                boundary=None,
            )

    root = tmp_path / "unstamped"
    record = publish_revision(
        Unstamped(), "customized-data", None, root, receipt_name="receipt.json"
    )
    revision = admit_receipt_file(root, "receipt.json", record)
    provider = registration.provider
    assert provider.compatible(revision)
    assert provider.closed_week_before_for_revision(revision) == date.min


def test_tail_week_boundary_comes_from_the_stamp_not_the_clock(tmp_path, monkeypatch):
    module = import_module("joseph_dal.function_source")
    monkeypatch.setattr(module, "_week", lambda: D1)
    feed = local(scores)
    result = feed.prepare([("A", D1)], cache_dir=tmp_path, allow_acquire=True)
    (entry,) = result.manifest["revisions"]
    revision = admit_receipt_file(entry["root"], "receipt.json")
    provider = feed.registration.provider
    assert provider.closed_week_before_for_revision(revision) == D1
    monkeypatch.setattr(module, "_week", lambda: D1 - timedelta(days=7))
    assert provider.closed_week_before_for_revision(revision) == D1 - timedelta(days=7)
    assert provider.closed_week_before() == D1 - timedelta(days=7)


def test_replay_registration_is_file_only_and_cannot_acquire(tmp_path):
    registration = _registration("local-" + "1" * 64)
    assert registration.transports == ("file",)
    assert getattr(registration.provider, "published_only", False) is True
    cell = CoverageCell("customized-data", D1, "A")
    with pytest.raises(PermissionError, match="local replay cannot acquire"):
        list(registration.provider().acquire(frozenset({cell}), target_dir=tmp_path))


def test_live_registration_is_live_only_and_publishes_through_dal(tmp_path, monkeypatch):
    import sys

    from joseph_dal import publish, row_registration

    callers = []
    real = publish.publish_revision

    def spy(*args, **kwargs):
        callers.append(sys._getframe(1).f_globals["__name__"])
        return real(*args, **kwargs)

    monkeypatch.setattr(publish, "publish_revision", spy)
    monkeypatch.setattr(row_registration, "publish_revision", spy)
    calls = []

    def fetch(cells):
        calls.append(cells)
        return [{"symbol": "A", "day": D1.isoformat(), "score": 1}]

    registration = _registration("local-" + "2" * 64, fetch)
    assert registration.transports == ("live",)
    cell = CoverageCell("customized-data", D1, "A")
    (root,) = registration.provider().acquire(frozenset({cell}), target_dir=tmp_path)
    assert calls == [frozenset({cell})]
    assert callers == ["joseph_dal.row_registration"]
    assert (root / "receipt.json").is_file()


def _publish_v1(root, identity, rows, boundary):
    import json
    from hashlib import sha256

    from joseph_api import RevisionFile, RevisionRecord

    data = json.dumps(rows, sort_keys=True, separators=(",", ":")).encode()
    stamp = boundary.isoformat().encode()

    class V1:
        def export(self, capability, window, out_dir):
            (out_dir / "rows.json").write_bytes(data)
            (out_dir / "closed-week-before.txt").write_bytes(stamp)
            files = (
                RevisionFile(
                    path="closed-week-before.txt", size=len(stamp), digest=sha256(stamp).hexdigest()
                ),
                RevisionFile(path="rows.json", size=len(data), digest=sha256(data).hexdigest()),
            )
            digest = RevisionRecord.compute_content_digest(
                capability, "local-daily-v1", identity, files
            )
            return RevisionRecord(
                capability_id=capability,
                schema_version="local-daily-v1",
                source=identity,
                revision_id=digest,
                content_digest=digest,
                files=files,
            )

    root.mkdir()
    record = V1().export("local-daily", None, root)
    (root / "receipt.json").write_text(record.to_json())
    return record


def test_pinned_v1_revisions_stay_readable_without_rerunning_the_function(tmp_path):
    from hashlib import sha256

    calls = []

    def fn(symbols, days):
        calls.append(symbols)
        return []

    feed = local(fn, source="demo", version="1")
    identity = feed.registration.provider_id
    known = datetime(2024, 2, 6, tzinfo=UTC).isoformat()
    rows = [{"symbol": "A", "day": D1.isoformat(), "score": 2, "known_at": known}]
    cache = tmp_path / ("provider-" + sha256(identity.encode()).hexdigest())
    cache.mkdir()
    record = _publish_v1(cache / "v1", identity, rows, date(2024, 2, 12))
    import json

    cell = {"capability_id": "local-daily", "day": D1.isoformat(), "symbol": "A"}
    manifest = {
        "status": "success",
        "source": identity,
        "capability_id": "local-daily",
        "schema_version": "local-daily-v1",
        "demand": [cell],
        "revisions": [
            {"root": str(cache / "v1"), "record": json.loads(record.to_json()), "scope": [cell]}
        ],
    }
    result = replay_local(manifest)
    assert result.rows == ({"symbol": "A", "day": D1.isoformat(), "score": 2, "known_at": known},)
    assert not result.gaps
    assert calls == []


def test_legacy_probe_ignores_staging_and_links(tmp_path):
    from joseph_dal.function_source import _V1_SCHEMA, _has_v1

    staging = tmp_path / ".staging"
    staging.mkdir()
    receipt = staging / "receipt.json"
    receipt.write_text(_V1_SCHEMA)
    (tmp_path / "linked").symlink_to(staging, target_is_directory=True)
    root = tmp_path / "regular"
    root.mkdir()
    (root / "receipt.json").symlink_to(receipt)
    assert not _has_v1(tmp_path)
    staging.rename(tmp_path / "published")
    assert _has_v1(tmp_path)
