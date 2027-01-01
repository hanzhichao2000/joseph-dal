import hashlib
import json
from dataclasses import replace
from datetime import UTC, date, datetime
from types import ModuleType

import pytest
from joseph_api import RevisionFile, RevisionRecord

from joseph_dal import CapabilityDeclaration, discover_batch_providers, select_preflight
from joseph_dal.coverage import CatalogCompleteness, Coverage, CoverageCell
from joseph_dal.execution_costs import ExecutionCostInputs
from joseph_dal.futures_universe import FuturesUniverseFilter
from joseph_dal.publish import publish_revision
from joseph_dal.universe_filter import NormalNull, Resolved, admitted_catalog, admitted_observations
from joseph_dal.verify import admit_receipt_file

DAY = date(2025, 1, 3)
PREV = date(2025, 1, 2)
CUTOFF = datetime.fromisoformat("2025-01-03T09:35:00+08:00")
CAT = CoverageCell("future-contract-catalog", PREV, "CFFEX.IF")
EMPTY = CoverageCell("future-contract-catalog", PREV, "CFFEX.IM")
OBS = CoverageCell("contract-observation", PREV, "CFFEX.IF2502")
COST = CoverageCell("execution-costs", DAY, None)


CLOCK = datetime.fromisoformat("2025-01-02T18:00:00+08:00")
SOURCE = "synthetic-contract"
SCHEMAS = {
    "execution-costs": "1",
    "future-contract-catalog": "synthetic-catalog-1",
    "contract-observation": "synthetic-observation-1",
}


class _SyntheticProvider:
    provider_id = "synthetic_contract"
    transports = ("file",)
    replay_policy = "never_replay_dispatched"
    capabilities = tuple(
        CapabilityDeclaration(
            capability_id=cap, source=SOURCE, schema_version=schema, history_mode="by_date"
        )
        for cap, schema in SCHEMAS.items()
    )

    @staticmethod
    def compatible(revision):
        return True

    @staticmethod
    def closed_week_before():
        return date(2026, 1, 1)

    @staticmethod
    def coverage(revision):
        cap = revision.record.capability_id
        payload = json.loads(revision.read_bytes(cap + ".json"))
        if cap == "execution-costs":
            cells = frozenset(
                CoverageCell(cap, date.fromisoformat(row["trading_date"]), None) for row in payload
            )
        else:
            cells = frozenset(CoverageCell(cap, PREV, symbol) for symbol in payload["cells"])
        evidence = (
            tuple(
                CatalogCompleteness(
                    cell, revision.record.revision_id, revision.record.content_digest, CLOCK
                )
                for cell in cells
            )
            if cap == "future-contract-catalog"
            else ()
        )
        return Coverage(
            SOURCE,
            revision.record.schema_version,
            cells,
            True,
            complete=cap == "future-contract-catalog",
            catalog_completeness=evidence,
        )

    @staticmethod
    def iter_events(revision, capability):
        payload = json.loads(revision.read_bytes(capability + ".json"))
        rows = payload if capability == "execution-costs" else payload["rows"]
        for row in rows:
            if capability == "execution-costs":
                cell = COST
                clock = datetime.fromisoformat(row["known_at"])
            elif capability == "future-contract-catalog":
                cell = CoverageCell(capability, PREV, row["product"])
                row["listing_date"] = date.fromisoformat(row["listing_date"])
                row["maturity_date"] = date.fromisoformat(row["maturity_date"])
                row["known_at"] = datetime.fromisoformat(row["known_at"])
                row["field_known_at"] = {
                    k: datetime.fromisoformat(v) for k, v in row["field_known_at"].items()
                }
                clock = row["known_at"]
            else:
                cell = OBS
                for field in ("open_interest", "volume", "close"):
                    row[field]["known_at"] = datetime.fromisoformat(row[field]["known_at"])
                clock = row["close"]["known_at"]
            yield cell, clock.astimezone(UTC), row

    def export(self, capability, window, out_dir):
        cost = {
            "symbol": "CFFEX.IF2502",
            "trading_date": DAY.isoformat(),
            "known_at": CUTOFF.isoformat(),
            "rate": 2.3e-05,
            "fixed_per_lot": 0.0,
            "multiplier": 300.0,
            "close_rate": 2.3e-05,
        }
        clock = CLOCK.isoformat()
        catalog = {
            "symbol": "CFFEX.IF2502",
            "product": "CFFEX.IF",
            "listing_date": "2024-04-22",
            "maturity_date": "2025-02-21",
            "known_at": clock,
            "field_known_at": {
                field: clock for field in ("symbol", "product", "listing_date", "maturity_date")
            },
        }
        obs = {
            "symbol": "CFFEX.IF2502",
            "trading_date": PREV.isoformat(),
            **{
                field: {"known_at": clock, "value": value}
                for field, value in (("open_interest", 20), ("volume", 100.0), ("close", 4100.0))
            },
        }
        payload = {
            "execution-costs": [cost],
            "future-contract-catalog": {"cells": ["CFFEX.IF", "CFFEX.IM"], "rows": [catalog]},
            "contract-observation": {"cells": ["CFFEX.IF2502"], "rows": [obs]},
        }[capability]
        if getattr(self, "invalid_cost", False):
            payload[0]["venue"] = "unexpected"
        data = json.dumps(payload).encode()
        name = capability + ".json"
        (out_dir / name).write_bytes(data)
        files = (RevisionFile(path=name, size=len(data), digest=hashlib.sha256(data).hexdigest()),)
        schema = SCHEMAS[capability]
        return RevisionRecord(
            capability_id=capability,
            schema_version=schema,
            source=SOURCE,
            revision_id=capability,
            content_digest=RevisionRecord.compute_content_digest(capability, schema, SOURCE, files),
            files=files,
        )

    def acquire(self, demand, *, target_dir):
        cap = next(iter(demand)).capability_id
        root = target_dir / cap
        publish_revision(self, cap, None, root, receipt_name="receipt.json")
        return (root,)

    def results(self, tmp_path):
        module = ModuleType("synthetic_contract")
        module.DAL_PROVIDERS = {self.provider_id: type(self)}
        providers = discover_batch_providers(
            [module], trusted_local_providers={self.provider_id: type(self)}
        )
        results = {}
        for cell in (COST, CAT, EMPTY, OBS):
            _, results[cell] = select_preflight(
                {cell},
                [self.provider_id],
                providers,
                work_dir=tmp_path / "work",
                cache_dir=tmp_path / "cache",
            )
        return results

    def bad_cost(self, tmp_path):
        self.invalid_cost = True
        root = tmp_path / "bad"
        record = publish_revision(self, "execution-costs", None, root, receipt_name="receipt.json")
        return admit_receipt_file(root, "receipt.json", record)

    @staticmethod
    def alter_coverage(monkeypatch, **changes):
        original = _SyntheticProvider.coverage
        monkeypatch.setattr(
            _SyntheticProvider,
            "coverage",
            staticmethod(lambda revision: replace(original(revision), **changes)),
        )

    @staticmethod
    def alter_observation(monkeypatch):
        original = _SyntheticProvider.iter_events

        def wrong(revision, capability):
            for cell, clock, event in original(revision, capability):
                if capability == "contract-observation":
                    event["trading_date"] = DAY.isoformat()
                yield cell, clock, event

        monkeypatch.setattr(_SyntheticProvider, "iter_events", staticmethod(wrong))


@pytest.fixture
def results(tmp_path):
    return _SyntheticProvider().results(tmp_path)


def test_execution_costs_round_trip(results):
    costs = ExecutionCostInputs(results[COST].revisions[0].revision)
    fee = costs.fee("CFFEX.IF2502", DAY, CUTOFF)
    assert (fee.rate, fee.fixed_per_lot, fee.multiplier, fee.close_rate) == (
        2.3e-05,
        0.0,
        300.0,
        2.3e-05,
    )
    with pytest.raises(ValueError, match="missing or unavailable execution costs"):
        costs.fee("CFFEX.IF2502", DAY, datetime.fromisoformat("2025-01-03T09:34:59.999999+08:00"))


def test_catalog_round_trip_and_empty_product(results):
    rows, identities = admitted_catalog(results[CAT], CAT, CUTOFF)
    assert len(rows) == len(identities) == 1
    assert rows[0]["listing_date"] == date(2024, 4, 22)
    assert rows[0]["maturity_date"] == date(2025, 2, 21)
    assert all(clock <= CUTOFF for clock in rows[0]["field_known_at"].values())
    rows, identities = admitted_catalog(results[EMPTY], EMPTY, CUTOFF)
    assert rows == [] and len(identities) == 1


def test_observation_round_trip(results):
    rows, identities = admitted_observations(results[OBS], frozenset({OBS}))
    assert len(rows) == len(identities) == 1
    for field, value in (("open_interest", 20), ("volume", 100.0), ("close", 4100.0)):
        assert rows[0][field]["value"] == value
        assert rows[0][field]["known_at"] <= CUTOFF


@pytest.mark.parametrize("capability", ["catalog", "observation", "empty-observation"])
def test_universe_reads_verify_each_revision_once(results, monkeypatch, capability):
    key = CAT if capability == "catalog" else OBS
    revision = results[key].revisions[0].revision
    check = revision._verify_files
    checks = []

    def verify():
        checks.append(revision)
        check()

    monkeypatch.setattr(revision, "_verify_files", verify)
    if capability == "catalog":
        admitted_catalog(results[key], key, CUTOFF)
    else:
        cells = frozenset({key}) if capability == "observation" else frozenset()
        admitted_observations(results[key], cells)
    assert checks == [revision]


def test_filter_resolves_if_and_nulls_im(tmp_path):
    import hashlib

    from joseph_api import RevisionFile, RevisionRecord
    from test_futures_universe_admitted_catalog import daily_bars_for

    from joseph_dal.coverage import CatalogCompleteness, Coverage
    from joseph_dal.preflight import PreflightResult, _cells
    from joseph_dal.streaming import ScopedRevision
    from joseph_dal.verify import admit_revision

    def v2cat(name, cell, rows):
        root = tmp_path / name
        root.mkdir()
        data = repr(rows).encode()
        (root / "data").write_bytes(data)
        files = (
            RevisionFile(path="data", size=len(data), digest=hashlib.sha256(data).hexdigest()),
        )
        rec = RevisionRecord(
            capability_id="future-contract-catalog",
            schema_version="2",
            source="t-" + name,
            revision_id=name,
            content_digest=RevisionRecord.compute_content_digest(
                "future-contract-catalog", "2", "t-" + name, files
            ),
            files=files,
        )
        rev = admit_revision(root, rec.to_json(), rec)
        scope = frozenset({cell})

        class P:
            def coverage(self, r):
                return Coverage(
                    "t-" + name,
                    "2",
                    scope,
                    True,
                    complete=True,
                    catalog_completeness=(
                        CatalogCompleteness(cell, name, rec.content_digest, CLOCK),
                    ),
                )

            def iter_events(self, r, cap):
                for row in rows:
                    yield cell, CLOCK.astimezone(__import__("datetime").timezone.utc), dict(row)

        manifest = {
            "status": "success",
            "capability_id": "future-contract-catalog",
            "source": rec.source,
            "schema_version": rec.schema_version,
            "demand": _cells(scope),
            "gaps": [],
            "revisions": [{"record": json.loads(rec.to_json()), "scope": _cells(scope)}],
        }
        return PreflightResult((ScopedRevision(rev, scope, P()),), [], manifest)

    if_rows = [
        {
            "day": PREV,
            "symbol": s,
            "product": "CFFEX.IF",
            "known_at": CLOCK,
            "listing_date": date(2024, 1, 1),
            "maturity_date": date(2025, 6, 20),
            "multiplier": 300.0,
            "tick_size": 0.2,
            "field_known_at": {
                "symbol": CLOCK,
                "product": CLOCK,
                "listing_date": CLOCK,
                "maturity_date": CLOCK,
            },
        }
        for s in ("CFFEX.IF2501", "CFFEX.IF2502")
    ]
    im_cell = CoverageCell("future-contract-catalog", PREV, "CFFEX.IM")
    if_cat = v2cat("ifcat", CAT, if_rows)
    im_cat = v2cat("imcat", im_cell, [])
    bars = daily_bars_for(
        tmp_path,
        if_cat,
        [
            {
                "symbol": "CFFEX.IF2501",
                "close": 10.0,
                "volume": 10.0,
                "open_interest": 10.0,
                "known_at": CLOCK,
            },
            {
                "symbol": "CFFEX.IF2502",
                "close": 10.0,
                "volume": 20.0,
                "open_interest": 20.0,
                "known_at": CLOCK,
            },
        ],
        cat_cell=CAT,
        cutoff=CUTOFF,
        tag="uc",
    )
    plugin = FuturesUniverseFilter()
    config = {"min_open_interest": 0, "min_volume": 0, "min_days_before_expiry": 0}
    outcome = plugin.resolve(
        DAY,
        PREV,
        {"catalog": if_cat, "daily_bars": bars, "cutoff": CUTOFF},
        "CFFEX.IF*1",
        "s",
        config,
    )
    assert isinstance(outcome, Resolved) and outcome.contract == "CFFEX.IF2502"
    outcome = plugin.resolve(
        DAY, PREV, {"catalog": im_cat, "cutoff": CUTOFF}, "CFFEX.IM*1", "s", config
    )
    assert isinstance(outcome, NormalNull)


def _forget_coverage(results):
    # Coverage is computed once per admitted revision; these tests alter the provider
    # after preflight, so the revision must consult it again.
    for scoped in results[CAT].revisions:
        scoped.revision._coverage_memo.clear()


def test_incomplete_catalog_rejected(results, monkeypatch):
    _SyntheticProvider.alter_coverage(monkeypatch, complete=False)
    _forget_coverage(results)
    with pytest.raises(ValueError, match="incomplete admitted catalog"):
        admitted_catalog(results[CAT], CAT, CUTOFF)


def test_missing_completeness_evidence_rejected(results, monkeypatch):
    _SyntheticProvider.alter_coverage(monkeypatch, catalog_completeness=())
    _forget_coverage(results)
    with pytest.raises(ValueError, match="invalid catalog completeness evidence"):
        admitted_catalog(results[CAT], CAT, CUTOFF)


def test_late_completeness_rejected(results):
    with pytest.raises(ValueError, match="invalid catalog completeness evidence"):
        admitted_catalog(results[CAT], CAT, datetime.fromisoformat("2025-01-02T17:59:59+08:00"))


def test_observation_identity_mismatch_rejected(results, monkeypatch):
    _SyntheticProvider.alter_observation(monkeypatch)
    with pytest.raises(ValueError, match="observation identity mismatch"):
        admitted_observations(results[OBS], frozenset({OBS}))


def test_unknown_cost_field_rejected(tmp_path):
    revision = _SyntheticProvider().bad_cost(tmp_path)
    with pytest.raises(ValueError, match="invalid cost fields"):
        ExecutionCostInputs(revision)
