import json
from datetime import UTC, date, datetime

import pytest
from test_capability_admission import _event_revision
from test_preflight import revision
from test_preflight_api import OfflineProvider
from test_security_status_fixed_scan import CAP, STAMP, A, B, _provider, _row

from joseph_dal.batch import BatchProviderRegistration
from joseph_dal.coverage import CoverageCell
from joseph_dal.preflight import SourceSpec, plan_preflight, preflight

CELL = CoverageCell("daily", date(2024, 1, 2), "A")
OTHER = CoverageCell("daily", date(2024, 1, 3), "A")


def test_plan_reports_exact_local_coverage_and_unknown_cost_without_dispatch(tmp_path):
    item = revision(tmp_path / "revision", ["2024-01-02"])
    (item.root / "receipt.json").write_text(item.receipt)

    class Provider(OfflineProvider):
        work_dir = tmp_path / "work"

        def acquire(self, gaps):
            raise AssertionError("planning must not acquire")

    result = plan_preflight({CELL, OTHER}, SourceSpec(Provider(), revisions=(item.root,)))
    assert result.gaps == frozenset({OTHER})
    assert result.revisions[0].revision.record == item.pin
    assert result.manifest["gaps"] == [
        {"capability_id": "daily", "day": "2024-01-03", "symbol": "A"}
    ]
    plan = result.manifest["offline_plan"]
    assert plan["batches"] is None
    assert plan["request_cost"] is None
    assert plan["quota"] is None
    assert plan["unknown_reason"]
    assert not Provider.work_dir.exists()


def test_complete_plan_has_zero_work_and_keeps_original_pin(tmp_path):
    item = revision(tmp_path / "revision", ["2024-01-02"])
    (item.root / "receipt.json").write_text(item.receipt)
    result = plan_preflight({CELL}, SourceSpec(OfflineProvider(), revisions=(item.root,)))
    assert result.gaps == frozenset()
    assert result.manifest["offline_plan"]["batches"] == 0
    assert result.manifest["offline_plan"]["request_cost"] == 0
    assert result.manifest["revisions"][0]["record"]["content_digest"] == item.pin.content_digest


def test_plan_rejects_live_transport_before_provider_callbacks():
    class Provider(OfflineProvider):
        transports = ("live",)

        def coverage(self, reader):
            raise AssertionError("live provider must not be inspected")

    with pytest.raises(ValueError, match="file transport"):
        plan_preflight({CELL}, Provider())


def test_plan_requires_real_trusted_registration_and_never_acquires(tmp_path):
    item = revision(tmp_path / "revision", ["2024-01-02"])
    (item.root / "receipt.json").write_text(item.receipt)

    class Provider(OfflineProvider):
        def acquire(self, gaps):
            raise AssertionError("planning must not acquire or construct a live client")

    def registration(trusted):
        return BatchProviderRegistration(
            provider_id="offline",
            provider=Provider,
            transports=("file",),
            capabilities={},
            registry=None,
            explicit=None,
            controlled=False,
            trusted_local=trusted,
        )

    provider = Provider()
    provider.registration = registration(False)
    with pytest.raises(ValueError, match="file transport"):
        plan_preflight({CELL}, SourceSpec(provider, revisions=(item.root,)))
    provider.registration = registration(True)
    result = plan_preflight({CELL, OTHER}, SourceSpec(provider, revisions=(item.root,)))
    assert result.gaps == frozenset({OTHER})
    assert result.manifest["host_counters"]["constructor_attempts"] == 0
    assert result.manifest["host_counters"]["dispatch_attempts"] == 0
    assert result.manifest["source_counters"]["live_client_constructions"] == 0


def test_plan_rejects_impostor_registration():
    class Impostor:
        transports = ("file",)
        trusted_local = True

    provider = OfflineProvider()
    provider.registration = Impostor()
    with pytest.raises(ValueError, match="file transport"):
        plan_preflight({CELL}, provider)


@pytest.mark.parametrize("mode", ["equal", "conflict", "incomparable", "empty"])
@pytest.mark.parametrize("exclusive", [True, False])
def test_plan_compares_explicit_overlaps_before_exclusive_selection(tmp_path, mode, exclusive):
    left = revision(tmp_path / "left", ["2024-01-02"])
    right = revision(tmp_path / "right", ["2024-01-02", "2024-01-03"])
    for item in (left, right):
        (item.root / "receipt.json").write_text(item.receipt)

    class Provider(OfflineProvider):
        exclusive_scopes = exclusive

        def iter_events(self, reader, capability):
            if mode == "empty":
                return
            if mode == "incomparable" and reader.record.revision_id == "right":
                raise ValueError("cannot decode")
            for cell in self.coverage(reader).cells:
                value = 2 if mode == "conflict" and reader.record.revision_id == "right" else 1
                yield cell, datetime(2024, 1, 2, tzinfo=UTC), value

    source = SourceSpec(Provider(), revisions=(left.root, right.root))
    if mode == "equal":
        result = plan_preflight({CELL, OTHER}, source)
        assert not result.gaps
        assert [item.scope for item in result.revisions] == [frozenset({CELL}), frozenset({OTHER})]
    else:
        with pytest.raises(ValueError) as failure:
            plan_preflight({CELL, OTHER}, source)
        message = str(failure.value)
        assert "left" in message and "right" in message
        assert "2024-01-02" in message and "A" in message and "daily" in message


@pytest.mark.parametrize("mode", ["conflict", "empty", "equal"])
def test_plan_rejects_duplicate_manifest_scope_even_for_nonexclusive_provider(tmp_path, mode):
    left = revision(tmp_path / "left", ["2024-01-02"])
    right = revision(tmp_path / "right", ["2024-01-02"])
    for item in (left, right):
        (item.root / "receipt.json").write_text(item.receipt)

    class Provider(OfflineProvider):
        exclusive_scopes = False

        def iter_events(self, reader, capability):
            if mode == "empty":
                return
            value = 2 if mode == "conflict" and reader.record.revision_id == "right" else 1
            yield CELL, datetime(2024, 1, 2, tzinfo=UTC), value

    provider = Provider()
    original = preflight({CELL}, SourceSpec(provider, revisions=(left.root, right.root)))
    with pytest.raises(ValueError) as failure:
        plan_preflight({CELL}, SourceSpec(provider, manifest=original.manifest))
    message = str(failure.value)
    assert "left" in message and "right" in message
    assert "2024-01-02" in message and "A" in message and "daily" in message


def test_plan_allows_disjoint_manifest_scopes_despite_overlapping_coverage(tmp_path):
    left = revision(tmp_path / "left", ["2024-01-02"])
    right = revision(tmp_path / "right", ["2024-01-02", "2024-01-03"])
    for item in (left, right):
        (item.root / "receipt.json").write_text(item.receipt)

    class Provider(OfflineProvider):
        exclusive_scopes = False

        def iter_events(self, reader, capability):
            pytest.fail("disjoint manifest scopes do not require comparing unbound coverage")

    provider = Provider()
    original = preflight({CELL, OTHER}, SourceSpec(provider, revisions=(left.root, right.root)))
    original.manifest["revisions"][1]["scope"] = [
        {"capability_id": "daily", "day": "2024-01-03", "symbol": "A"}
    ]
    result = plan_preflight({CELL, OTHER}, SourceSpec(provider, manifest=original.manifest))
    assert [item.scope for item in result.revisions] == [frozenset({CELL}), frozenset({OTHER})]


@pytest.mark.parametrize("case", ["valid", "bad_unbound", "duplicate_unbound"])
def test_plan_scans_disjoint_status_scopes_but_validates_full_revisions(tmp_path, case):
    good_events = [(A, STAMP, _row("A")), (B, STAMP, _row("B"))]
    bad_events = [(A, STAMP, _row("A")), (B, STAMP, _row("B", listed="yes"))]
    left, right = tmp_path / "left-status", tmp_path / "right-status"
    left_events = (
        bad_events
        if case == "bad_unbound"
        else good_events + [good_events[1]]
        if case == "duplicate_unbound"
        else good_events
    )
    records = [
        _event_revision(left, CAP, left_events, revision_id="left"),
        _event_revision(right, CAP, good_events, revision_id="right"),
    ]
    provider_type = _provider(good_events).provider

    class Provider(provider_type):
        schema_version = "1"
        exclusive_scopes = False

    def cell_json(cell):
        return {
            "capability_id": cell.capability_id,
            "day": cell.day.isoformat(),
            "symbol": cell.symbol,
        }

    manifest = {
        "status": "success",
        "source": "fixture",
        "schema_version": "1",
        "capability_id": CAP,
        "demand": [cell_json(A), cell_json(B)],
        "revisions": [
            {"root": str(root), "record": json.loads(record.to_json()), "scope": [cell_json(cell)]}
            for root, record, cell in zip((left, right), records, (A, B), strict=True)
        ],
    }
    spec = SourceSpec(Provider(), manifest=manifest)
    if case != "valid":
        reason = "listed and tradable as bool" if case == "bad_unbound" else "duplicate row"
        with pytest.raises(ValueError, match=reason):
            plan_preflight({A, B}, spec)
    else:
        result = plan_preflight({A, B}, spec)
        assert not result.gaps
        assert [item.scope for item in result.revisions] == [frozenset({A}), frozenset({B})]
