import hashlib
import json
from datetime import UTC, date, datetime

import pytest
from joseph_api import RevisionFile, RevisionRecord

from joseph_dal import publish_revision
from joseph_dal.coverage import Coverage, CoverageCell
from joseph_dal.preflight import SourceSpec, preflight
from joseph_dal.preflight_cache import cached_preflight


def cell(day):
    return CoverageCell("daily", date.fromisoformat(day), "A")


class FixtureProvider:
    transports = ("file",)
    source = "fixture"
    schema_version = "1"
    read_policy = "local_first"

    def __init__(self, retained):
        self.retained = retained
        self.work_dir = retained.parent / "run"
        self.boundary = date(2024, 1, 8)
        self.calls = []
        self.rows = {"2024-01-02": 10, "2024-01-03": 11, "2024-01-09": 12}

    def publish(self, name, rows, calendar="X"):
        provider = self

        class Exporter:
            def export(self, capability, window, out_dir):
                payload = json.dumps({"calendar": calendar, "rows": rows}, sort_keys=True).encode()
                (out_dir / "data.json").write_bytes(payload)
                files = (
                    RevisionFile(
                        path="data.json",
                        size=len(payload),
                        digest=hashlib.sha256(payload).hexdigest(),
                    ),
                )
                return RevisionRecord(
                    capability_id=capability,
                    schema_version="1",
                    source="fixture",
                    revision_id=name,
                    content_digest=RevisionRecord.compute_content_digest(
                        capability, "1", "fixture", files
                    ),
                    files=files,
                )

        root = provider.retained / name
        publish_revision(Exporter(), "daily", None, root, receipt_name="receipt.json")
        return root

    def closed_week_before(self):
        return self.boundary

    def compatible(self, reader):
        return document(reader)["calendar"] == "X"

    def coverage(self, reader):
        rows = document(reader)["rows"]
        return Coverage("fixture", "1", frozenset(cell(row["day"]) for row in rows), True)

    def iter_events(self, reader, capability):
        for row in document(reader)["rows"]:
            yield cell(row["day"]), datetime.fromisoformat(row["day"]).replace(tzinfo=UTC), row

    def acquire(self, gaps):
        self.calls.append(gaps)
        rows = [
            {"day": c.day.isoformat(), "symbol": c.symbol, "close": self.rows[c.day.isoformat()]}
            for c in sorted(gaps, key=lambda c: c.day)
        ]
        return [self.publish(f"revision-{len(self.calls)}", rows)]


def document(reader):
    with reader.open_verified("data.json") as stream:
        return json.load(stream)


def test_published_cache_cold_extend_rollover_overlap_and_replay(tmp_path):
    retained = tmp_path / "retained"
    retained.mkdir()
    provider = FixtureProvider(retained)

    def run(days):
        return cached_preflight(
            [cell(day) for day in days],
            SourceSpec(provider),
            retained,
        )

    first = run(["2024-01-02"])
    repeat = run(["2024-01-02", "2024-01-02"])
    assert len(provider.calls) == 1
    assert repeat.revisions[0].scope == frozenset({cell("2024-01-02")})
    extended = run(["2024-01-02", "2024-01-03"])
    assert provider.calls[-1] == frozenset({cell("2024-01-03")})
    assert len(extended.revisions) == 2
    narrowed = run(["2024-01-03"])
    assert document(narrowed.revisions[0].revision)["rows"][0]["close"] == 11
    run(["2024-01-09"])
    run(["2024-01-09"])
    assert len(provider.calls) == 4
    provider.boundary = date(2024, 1, 15)
    rollover = run(["2024-01-09"])
    assert len(provider.calls) == 4
    assert len(rollover.revisions) == 1
    provider.read_policy = "strict_local"
    replay = preflight([cell("2024-01-02")], SourceSpec(provider, manifest=first.manifest))
    assert (
        replay.manifest["host_counters"].items()
        >= {
            "constructor_attempts": 0,
            "constructor_successes": 0,
            "dispatch_attempts": 0,
            "dispatch_successes": 0,
        }.items()
    )
    assert replay.manifest["strict_local_zero_host_live"] is True
    assert replay.manifest["strict_local_zero_live"] is None
    provider.read_policy = "local_first"
    assert document(replay.revisions[0].revision)["rows"][0]["close"] == 10

    provider.publish("conflict", [{"day": "2024-01-02", "symbol": "A", "close": 99}])
    with pytest.raises(ValueError, match="cache overlap conflict.*conflict.*revision-1"):
        run(["2024-01-02"])
    assert len(provider.calls) == 4
    provider.publish("incompatible", [{"day": "2024-01-03", "symbol": "A", "close": 999}], "other")
    compatible = run(["2024-01-03"])
    assert len(compatible.revisions) == 1
    assert document(compatible.revisions[0].revision)["rows"][0]["close"] == 11

    class FailedProvider(FixtureProvider):
        def acquire(self, gaps):
            raise RuntimeError("fixture failure")

    failed = FailedProvider(retained)
    failed.boundary = provider.boundary
    failed.work_dir = tmp_path / "failure"
    with pytest.raises(RuntimeError, match="fixture failure"):
        cached_preflight(
            [cell("2024-01-04")],
            SourceSpec(failed),
            retained,
        )
    assert json.loads((tmp_path / "failure" / "manifest.json").read_text())["status"] == "failure"
    assert document(replay.revisions[0].revision)["rows"][0]["close"] == 10
