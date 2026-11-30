import hashlib
import json
from datetime import date

import pytest
from joseph_api import RevisionFile, RevisionRecord

from joseph_dal import publish_revision
from joseph_dal.coverage import Coverage, CoverageCell
from joseph_dal.journal import RequestJournal
from joseph_dal.preflight import PinInput, TrustedExtractors, preflight
from joseph_dal.preflight_cache import CoverageCache, cached_preflight, trusted_manifest_pins


class FixtureProvider:
    def __init__(self, revision_id, rows, calendar="X"):
        self.revision_id = revision_id
        self.rows = rows
        self.calendar = calendar

    def export(self, capability, window, out_dir):
        payload = json.dumps(
            {
                "semantics": {
                    "fields": ["close"],
                    "adjustment": "none",
                    "asof": "close",
                    "calendar": self.calendar,
                },
                "rows": self.rows,
            },
            sort_keys=True,
        ).encode()
        (out_dir / "data.json").write_bytes(payload)
        files = (
            RevisionFile(
                path="data.json", size=len(payload), digest=hashlib.sha256(payload).hexdigest()
            ),
        )
        digest = RevisionRecord.compute_content_digest(capability, "1", "fixture", files)
        identity = {"capability_id": capability, "schema_version": "1", "source": "fixture"}
        return RevisionRecord(
            **identity, revision_id=self.revision_id, content_digest=digest, files=files
        )


def document(reader):
    return json.loads(reader.read_bytes("data.json"))


def extract(reader):
    rows = document(reader)["rows"]
    cells = frozenset(
        CoverageCell("daily", date.fromisoformat(row["day"]), row["symbol"]) for row in rows
    )
    return Coverage("fixture", "1", cells, True)


def compare(left, right, cells):
    def selected(reader):
        return [
            row
            for row in document(reader)["rows"]
            if CoverageCell("daily", date.fromisoformat(row["day"]), row["symbol"]) in cells
        ]

    return selected(left) == selected(right)


def test_trusted_manifests_bind_explicit_roots_and_reject_failure(tmp_path):
    root = tmp_path / "arbitrary-name"
    provider = FixtureProvider(
        "not-the-directory", [{"day": "2024-01-02", "symbol": "A", "close": 1}]
    )
    record = publish_revision(provider, "daily", None, root, receipt_name="receipt.json")
    manifest = tmp_path / "trusted-manifest"
    data = {"status": "success", "new_pins": [json.loads(record.to_json())], "reused_pins": []}
    manifest.write_text(json.dumps(data))
    pins = trusted_manifest_pins([(manifest, {record.revision_id: root})])
    assert pins(root) == record
    assert pins(tmp_path / record.revision_id) is None
    data["status"] = "failure"
    manifest.write_text(json.dumps(data))
    with pytest.raises(ValueError, match="success"):
        trusted_manifest_pins([(manifest, {record.revision_id: root})])


def test_published_manifest_provenance_cold_extend_rollover_and_replay(tmp_path, capsys):
    retained = tmp_path / "retained"
    retained.mkdir()
    manifest = tmp_path / "manifest.json"
    index = tmp_path / "index.json"
    journal = RequestJournal(tmp_path / "journal")
    extractors = TrustedExtractors({("fixture", "1", "daily"): extract})
    semantics = {"fields": ["close"], "adjustment": "none", "asof": "close", "calendar": "X"}
    bindings = []
    calls = []
    rows = {"2024-01-02": 10, "2024-01-03": 11, "2024-01-04": 13, "2024-01-09": 12}
    common = {"source": "fixture", "schema_version": "1", "extractors": extractors}
    common.update(journal=journal, run_id="run")

    def dispatch(gaps):
        calls.append(gaps)
        name = f"revision-{len(calls)}"
        values = [
            {"day": c.day.isoformat(), "symbol": c.symbol, "close": rows[c.day.isoformat()]}
            for c in sorted(gaps, key=lambda c: c.day)
        ]
        root = retained / name
        record = publish_revision(
            FixtureProvider(name, values), "daily", None, root, receipt_name="receipt.json"
        )
        return [PinInput(root, record.to_json(), record)]

    def run(days, today, request, *, compare_values=True, adapter=dispatch):
        cells = [CoverageCell("daily", date.fromisoformat(day), "A") for day in days]
        cache = CoverageCache(
            index,
            retained,
            receipt_name="receipt.json",
            trusted_pin=trusted_manifest_pins(bindings),
        )
        args = {"cache": cache, "today": today, "demand": cells, "capability_id": "daily"}
        args.update(week_start=lambda day: date.fromordinal(day.toordinal() - day.weekday()))
        args.update(compatible=lambda reader: document(reader)["semantics"] == semantics)
        args.update(compare=compare if compare_values else None, manifest_path=manifest)
        args.update(request_id=request, adapter_factory=lambda: adapter)
        result = cached_preflight(**common, **args)
        saved = json.loads(manifest.read_text())
        trusted_manifest = tmp_path / f"trusted-{request}.json"
        trusted_manifest.write_text(manifest.read_text())
        roots = {pin["revision_id"]: retained / pin["revision_id"] for pin in saved["new_pins"]}
        bindings.append((trusted_manifest, roots))
        return result, saved

    first, m1 = run(["2024-01-02"], date(2024, 1, 10), "cold")
    assert m1["new_pins"][0]["revision_id"] == "revision-1"
    _, repeated = run(["2024-01-02", "2024-01-02"], date(2024, 1, 10), "repeat")
    assert repeated["new_pins"] == []
    assert len(calls) == 1
    _, m2 = run(["2024-01-02", "2024-01-03", "2024-01-03"], date(2024, 1, 10), "extend")
    assert [p["revision_id"] for p in m2["reused_pins"]] == ["revision-1"]
    assert calls[1] == frozenset({CoverageCell("daily", date(2024, 1, 3), "A")})
    narrowed, narrow_manifest = run(["2024-01-03"], date(2024, 1, 10), "narrow")
    assert [pin["revision_id"] for pin in narrow_manifest["reused_pins"]] == ["revision-2"]
    assert narrow_manifest["new_pins"] == []
    assert document(narrowed[0])["rows"] == [{"day": "2024-01-03", "symbol": "A", "close": 11}]
    assert len(calls) == 2
    _, m3 = run(["2024-01-09"], date(2024, 1, 10), "tail")
    tail_record = RevisionRecord.model_validate(m3["new_pins"][0])
    _, tail_again = run(["2024-01-09"], date(2024, 1, 10), "tail-again")
    assert tail_again["reused_pins"] == []
    assert len(calls) == 4
    (index / "preflight-coverage-index.json").unlink()
    _, m4 = run(["2024-01-09"], date(2024, 1, 15), "rollover")
    assert {p["revision_id"] for p in m4["reused_pins"]} == {tail_record.revision_id, "revision-4"}
    assert len(calls) == 4

    def explicit(request, days, **kwargs):
        demand = [CoverageCell("daily", date(2024, 1, day), "A") for day in days]
        pins = [PinInput(retained / tail_record.revision_id, tail_record.to_json(), tail_record)]
        return preflight(
            **common,
            demand=demand,
            pins=pins,
            manifest_path=tmp_path / f"{request}.json",
            request_id=request,
            **kwargs,
        )

    replay = explicit("replay", [9], read_policy="strict_local")
    assert document(replay[0])["rows"][0]["close"] == 12
    assert document(first[0])["rows"][0]["close"] == 10

    def fail_dispatch(gaps):
        raise RuntimeError("fixture failure")

    with pytest.raises(RuntimeError, match="fixture failure"):
        run(["2024-01-04"], date(2024, 1, 15), "failure", adapter=fail_dispatch)
    replay_after_failure = explicit("replay-after-failure", [9], read_policy="strict_local")
    assert document(replay_after_failure[0])["rows"][0]["close"] == 12
    extended = explicit("explicit-extend", [9, 4], adapter_factory=lambda: dispatch)
    assert calls[-1] == frozenset({CoverageCell("daily", date(2024, 1, 4), "A")})
    assert {reader.record.revision_id for reader in extended} == {
        tail_record.revision_id,
        "revision-5",
    }
    assert document(extended[0])["rows"][0]["close"] == 12

    def bind(name, day, value, calendar="X"):
        root = retained / name
        provider = FixtureProvider(name, [{"day": day, "symbol": "A", "close": value}], calendar)
        record = publish_revision(provider, "daily", None, root, receipt_name="receipt.json")
        trusted = tmp_path / f"trusted-{name}.json"
        trusted.write_text(
            json.dumps(
                {"status": "success", "new_pins": [json.loads(record.to_json())], "reused_pins": []}
            )
        )
        bindings.append((trusted, {name: root}))

    bind("conflict", "2024-01-02", 99)
    with pytest.raises(ValueError, match="revision-1.*conflict"):
        run(["2024-01-02"], date(2024, 1, 15), "conflict")
    assert "reused=1 remaining=0 verified=1" in capsys.readouterr().err.splitlines()[-1]
    with pytest.raises(ValueError, match="revision-1.*conflict"):
        run(["2024-01-02"], date(2024, 1, 15), "unprovable", compare_values=False)
    assert "reused=1 remaining=0 verified=1" in capsys.readouterr().err.splitlines()[-1]
    bindings.pop()
    bind("incompatible", "2024-01-03", 999, "other")
    result, saved = run(["2024-01-03"], date(2024, 1, 15), "compatible-choice")
    assert [p["revision_id"] for p in saved["reused_pins"]] == ["revision-2"]
    assert document(result[0])["rows"][0]["close"] == 11
    assert "reused=1 remaining=0 verified=1" in capsys.readouterr().err.splitlines()[-1]
    bind("incompatible-gap", "2024-01-04", 999, "other")
    _, gap_manifest = run(["2024-01-04"], date(2024, 1, 15), "gap")
    assert gap_manifest["new_pins"][0]["revision_id"] == "revision-6"
    assert gap_manifest["reused_pins"] == []
    assert calls[-1] == frozenset({CoverageCell("daily", date(2024, 1, 4), "A")})
