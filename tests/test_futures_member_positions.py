import json
from datetime import UTC, date, datetime, timedelta
from hashlib import sha256
from types import ModuleType

import pytest
from joseph_api import RevisionFile, RevisionRecord
from pydantic import ValidationError

from joseph_dal import CapabilityDeclaration, discover_batch_providers, publish_revision
from joseph_dal.exceptions import DalHostError, LiveTransportRefused, RevisionVerificationError
from joseph_dal.futures_member_positions import (
    CAPABILITY,
    PAYLOAD,
    SCHEMA_VERSION,
    MemberPositionReport,
    iter_member_position_events,
    member_position_cell,
    member_positions_coverage,
    read_member_positions,
)
from joseph_dal.preflight import GapError

SYMBOL = "CFFEX.IF2506"
DAY = date(2025, 5, 20)
OTHER = "SHFE.ag2506"
OBSERVED = datetime(2025, 7, 1, tzinfo=UTC)
AVAILABLE = datetime(2025, 5, 20, 11, tzinfo=UTC)
DIGEST = "a" * 64


class FixtureProvider:
    provider_id = "fixture"
    transports = ("file",)
    capabilities = (
        CapabilityDeclaration(
            capability_id=CAPABILITY,
            schema_version=SCHEMA_VERSION,
            source="fixture",
            history_mode="by_date",
        ),
    )
    coverage = staticmethod(member_positions_coverage)
    iter_events = staticmethod(iter_member_position_events)

    def __init__(self):
        pytest.fail("a pinned replay must never construct the acquisition provider")

    @staticmethod
    def compatible(revision):
        return revision.record.capability_id == CAPABILITY


def provider_registry(*, trusted=True, provider=FixtureProvider):
    module = ModuleType("fixture")
    module.DAL_PROVIDERS = {"fixture": provider}
    trusted_local = {"fixture": provider} if trusted else {}
    return discover_batch_providers([module], trusted_local_providers=trusted_local)


def report(*, symbol=SYMBOL, day=DAY, available=AVAILABLE):
    return {
        "symbol": symbol,
        "trading_date": day.isoformat(),
        "observed_at": OBSERVED.isoformat(),
        "available_at": available.isoformat() if available else None,
        "availability_evidence_sha256": DIGEST if available else None,
        "evidence_sha256": [DIGEST],
        "long": {
            "outcome": "top20",
            "unit": "contracts",
            "ranking": "source",
            "rows": [
                {"member": f"L{rank:02}", "quantity": 20 - rank, "source_rank": rank}
                for rank in reversed(range(1, 21))
            ],
        },
        "short": {
            "outcome": "top20",
            "unit": "contracts",
            "ranking": "derived",
            "completeness_evidence_sha256": DIGEST,
            "rows": [
                {"member": f"S{number:02}", "quantity": 1} for number in reversed(range(1, 22))
            ],
        },
    }


def publish(destination, payload, *, source="fixture", schema=SCHEMA_VERSION):
    data = payload if isinstance(payload, bytes) else json.dumps(payload).encode()

    class Staging:
        @staticmethod
        def export(capability, window, out_dir):
            (out_dir / PAYLOAD).write_bytes(data)
            files = (RevisionFile(path=PAYLOAD, digest=sha256(data).hexdigest(), size=len(data)),)
            return RevisionRecord(
                capability_id=capability,
                schema_version=schema,
                source=source,
                revision_id=destination.name,
                content_digest=RevisionRecord.compute_content_digest(
                    capability, schema, source, files
                ),
                files=files,
            )

    return publish_revision(Staging(), CAPABILITY, None, destination, receipt_name="receipt.json")


def read(root, pin, coordinates=((SYMBOL, DAY),), *, cutoff=None, providers=None):
    return read_member_positions(
        coordinates,
        provider_id="fixture",
        providers=provider_registry() if providers is None else providers,
        revision=root,
        pin=pin,
        cutoff=cutoff,
        work_dir=root.parent / "read",
    )


def test_pinned_reads_are_exact_and_keep_side_clock_order_and_provenance(tmp_path):
    root = tmp_path / "positions"
    pin = publish(root, [report(), report(symbol=OTHER)])
    result = read(root, pin, [(OTHER, DAY), (SYMBOL, DAY)], cutoff=AVAILABLE)
    assert result.revision == pin
    assert [row.symbol for row in result.reports] == [OTHER, SYMBOL]
    first = result.reports[0]
    assert first.observed_at == OBSERVED
    assert first.available_at == AVAILABLE
    assert first.evidence_sha256 == (DIGEST,)
    assert [row.source_rank for row in first.long.top20()] == list(range(1, 21))
    assert first.long.top20()[-1].quantity == 0
    assert [row.member for row in first.short.top20()] == [
        f"S{number:02}" for number in range(1, 21)
    ]
    assert not (tmp_path / "read").exists()

    with pytest.raises(GapError) as late:
        read(root, pin, cutoff=AVAILABLE - timedelta(seconds=1))
    assert late.value.gaps == {member_position_cell(SYMBOL, DAY)}
    other_day = DAY + timedelta(days=1)
    with pytest.raises(GapError) as uncovered:
        read(root, pin, [(OTHER, other_day)])
    assert uncovered.value.gaps == {member_position_cell(OTHER, other_day)}


def test_short_and_unproven_reports_preserve_known_zero_and_missing(tmp_path):
    raw = report(available=None)
    raw["long"].update(outcome="short", rows=[], completeness_evidence_sha256=DIGEST)
    raw["short"].update(
        outcome="unproven",
        ranking=None,
        rows=[{"member": "known", "quantity": 0}, {"member": "unknown", "quantity": None}],
    )
    root = tmp_path / "positions"
    pin = publish(root, [raw])
    (item,) = read(root, pin).reports
    assert item.available_at is None
    assert item.long.outcome == "short" and item.long.rows == item.long.top20() == ()
    assert item.short.outcome == "unproven" and item.short.top20() == ()
    assert [row.quantity for row in item.short.rows] == [0, None]
    with pytest.raises(GapError):
        read(root, pin, cutoff=OBSERVED)
    with pytest.raises(ValueError, match="timezone-aware"):
        read(root, pin, cutoff=datetime(2025, 5, 20))


@pytest.mark.parametrize("symbol", ["CFFEX.IF", "CFFEX.IF8888", "CFFEX.IF0000", "UNKNOWN.IF2506"])
def test_product_and_continuous_aliases_are_rejected(symbol):
    with pytest.raises(ValueError):
        member_position_cell(symbol, DAY)


@pytest.mark.parametrize(
    "change",
    [
        {"member": "L19"},
        {"source_rank": 19},
        {"quantity": None},
        {"quantity": -1},
        {"quantity": True},
        {"quantity": float("inf")},
    ],
)
def test_invalid_source_ranks_member_and_quantity_fail_admission(tmp_path, change):
    raw = report()
    raw["long"]["rows"][0].update(change)
    root = tmp_path / "invalid"
    pin = publish(root, [raw])
    with pytest.raises(DalHostError, match="coverage check"):
        read(root, pin)


def test_confirmed_short_preserves_unknown_quantity_on_pinned_replay(tmp_path):
    raw = report()
    raw["long"].update(
        outcome="short",
        completeness_evidence_sha256=DIGEST,
        rows=[{"member": "L01", "quantity": None, "source_rank": 1}],
    )
    root = tmp_path / "short"
    pin = publish(root, [raw])
    (item,) = read(root, pin).reports
    assert item.long.outcome == "short"
    assert item.long.rows[0].quantity is None
    assert item.long.rows[0].source_rank == 1
    assert item.long.top20() == ()


@pytest.mark.parametrize("quantity", [None, 0, 1])
@pytest.mark.parametrize("source_rank", [None, 21])
def test_source_rank_order_checks_known_quantities_beyond_top_20(tmp_path, quantity, source_rank):
    raw = report()
    raw["long"]["rows"].append({"member": "L21", "quantity": quantity, "source_rank": source_rank})
    root = tmp_path / "extra"
    pin = publish(root, [raw])
    if quantity == 1:
        message = (
            "unranked quantity exceeds the source rank-20 quantity"
            if source_rank is None
            else "source rank order contradicts known quantities"
        )
        with pytest.raises(ValidationError, match=message):
            MemberPositionReport.model_validate_json(json.dumps(raw))
        with pytest.raises(DalHostError, match="coverage check"):
            read(root, pin)
    else:
        (item,) = read(root, pin).reports
        assert item.long.rows[-1].quantity == quantity
        assert len(item.long.top20()) == 20
        assert item.long.top20()[-1].source_rank == 20


def test_derived_and_short_outcomes_require_evidence():
    raw = report()
    del raw["short"]["completeness_evidence_sha256"]
    with pytest.raises(ValidationError, match="complete side requires evidence"):
        MemberPositionReport.model_validate_json(json.dumps(raw))
    raw["short"]["completeness_evidence_sha256"] = DIGEST
    raw["short"]["rows"][0]["quantity"] = None
    with pytest.raises(ValidationError, match="derived Top-20 requires at least 20"):
        MemberPositionReport.model_validate_json(json.dumps(raw))
    del raw["short"]["completeness_evidence_sha256"]
    raw["short"].update(outcome="short", rows=[])
    with pytest.raises(ValidationError, match="complete side requires evidence"):
        MemberPositionReport.model_validate_json(json.dumps(raw))


def test_reject_ambiguous_payload_and_invalid_clock_or_unit(tmp_path):
    raw = report()
    root = tmp_path / "repeated-coordinate"
    pin = publish(root, [raw, raw])
    with pytest.raises(DalHostError, match="coverage check"):
        read(root, pin)
    bad_json = json.dumps([raw]).replace('"long":', '"long": null, "long":')
    root = tmp_path / "repeated-field"
    pin = publish(root, bad_json.encode())
    with pytest.raises(DalHostError, match="coverage check"):
        read(root, pin)
    raw["short"]["unit"] = None
    with pytest.raises(ValidationError, match="known quantities require a side unit"):
        MemberPositionReport.model_validate_json(json.dumps(raw))
    raw["short"]["unit"] = "contracts"
    raw["availability_evidence_sha256"] = None
    with pytest.raises(ValidationError, match="availability requires a time and evidence"):
        MemberPositionReport.model_validate_json(json.dumps(raw))


def test_foreign_schema_pin_and_tampering_fail_closed(tmp_path):
    foreign = tmp_path / "foreign"
    foreign_pin = publish(foreign, [report()], source="different")
    with pytest.raises(ValueError, match="revision identity mismatch") as mismatch:
        read(foreign, foreign_pin)
    assert "revision 'foreign'" in mismatch.value.__notes__[0]

    other_schema = tmp_path / "schema"
    other_pin = publish(other_schema, [report()], schema="2")
    with pytest.raises(ValueError, match="wrong member-position capability or schema"):
        read(other_schema, other_pin)

    root = tmp_path / "tampered"
    pin = publish(root, [report()])
    with pytest.raises(RevisionVerificationError):
        read(root, foreign_pin)
    (root / PAYLOAD).write_text("[]")
    with pytest.raises(RevisionVerificationError) as corrupt:
        read(root, pin)
    assert "revision 'tampered'" in corrupt.value.__notes__[0]


def test_file_reader_requires_explicit_trust_and_rejects_live(tmp_path):
    root = tmp_path / "positions"
    pin = publish(root, [report()])
    with pytest.raises(LiveTransportRefused):
        read(root, pin, providers=provider_registry(trusted=False))

    class LiveProvider(FixtureProvider):
        transports = ("file", "live")

    with pytest.raises(LiveTransportRefused):
        read(root, pin, providers=provider_registry(provider=LiveProvider))
