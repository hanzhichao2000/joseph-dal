import hashlib
import json
from datetime import date

import pytest
from joseph_api import RevisionFile, RevisionRecord

from joseph_dal import discover_batch_providers, select_preflight
from joseph_dal.coverage import CoverageCell
from joseph_dal.exceptions import RevisionVerificationError


@pytest.mark.parametrize(
    "provider_id,capability,source,payload,symbol",
    [
        (
            "derived_daily_bars",
            "daily_bars",
            "derived-file",
            [
                {
                    "day": "2026-03-06",
                    "subject": "SSE.510050",
                    "symbol": "SSE.510050",
                    "asset_type": "ETF",
                    "timestamp": "2026-03-06T15:00:00+08:00",
                    "known_at": "2026-03-06T15:00:00+08:00",
                    "close": 3.068,
                    "volume": 601413989,
                    "tradable": True,
                    "split": 1,
                    "dividend": 0,
                }
            ],
            "SSE.510050",
        ),
        (
            "experimental_execution_costs",
            "execution-costs",
            "experimental-fixed-cost",
            [
                {
                    "symbol": "SSE.510050",
                    "trading_date": "2026-03-06",
                    "known_at": "2026-03-06T00:00:00+08:00",
                    "rate": 0.0005,
                    "fixed_per_lot": 0,
                    "multiplier": 1,
                }
            ],
            None,
        ),
    ],
)
def test_pinned_scoped_file_provider(tmp_path, provider_id, capability, source, payload, symbol):
    import joseph_dal_cnequity

    data = json.dumps(payload).encode()
    name = capability + ".json"
    (tmp_path / name).write_bytes(data)
    files = (RevisionFile(path=name, size=len(data), digest=hashlib.sha256(data).hexdigest()),)
    record = RevisionRecord(
        capability_id=capability,
        schema_version="1",
        source=source,
        revision_id="test",
        files=files,
        content_digest=RevisionRecord.compute_content_digest(capability, "1", source, files),
    )
    (tmp_path / (capability + ".revision.json")).write_text(record.to_json())
    provider = joseph_dal_cnequity.DAL_PROVIDERS[provider_id]
    registrations = discover_batch_providers(
        [joseph_dal_cnequity], trusted_local_providers={provider_id: provider}
    )
    demand = {CoverageCell(capability, date(2026, 3, 6), symbol)}
    with pytest.raises(ValueError, match="expected record"):
        select_preflight(
            demand, [provider_id], registrations, work_dir=tmp_path, revisions=(tmp_path,)
        )
    _, result = select_preflight(
        demand,
        [provider_id],
        registrations,
        work_dir=tmp_path,
        revisions=(tmp_path,),
        expected_record=record,
    )
    assert result.manifest["status"] == "success"
    from joseph_dal.verify import admit_receipt_file

    admitted = admit_receipt_file(tmp_path, capability + ".revision.json", record)
    events = list(provider.iter_events_scoped(admitted, capability, cells=frozenset(demand)))
    assert len(events) == 1
    assert events[0][1].utcoffset().total_seconds() == 0
    assert list(provider.iter_events_scoped(admitted, capability, cells=frozenset())) == []
    with pytest.raises(RevisionVerificationError):
        select_preflight(
            demand,
            [provider_id],
            registrations,
            work_dir=tmp_path,
            revisions=(tmp_path,),
            expected_record=record.model_copy(update={"source": "wrong"}),
        )


@pytest.mark.parametrize(
    "universe,expected",
    [
        ([{"symbol": "SSE.510050", "name": "510050.SH"}], True),
        ([{"symbol": "SSE.510300"}], False),
        ([{"symbol": "SSE.510050"}, {"symbol": "SSE.510050"}], False),
        ([], False),
    ],
)
def test_cash_universe(universe, expected):
    from joseph_dal_cnequity.derived_file import DerivedDailyBarsProvider

    assert DerivedDailyBarsProvider.validate_cash_universe({"universe": universe}) is expected
