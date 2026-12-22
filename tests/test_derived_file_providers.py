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
                    "day": "2001-01-02",
                    "subject": "SYNTHETIC.A",
                    "symbol": "SYNTHETIC.A",
                    "asset_type": "ETF",
                    "timestamp": "2001-01-02T15:00:00+08:00",
                    "known_at": "2001-01-02T15:00:00+08:00",
                    "close": 12.5,
                    "volume": 1000,
                    "tradable": True,
                    "split": 1,
                    "dividend": 0,
                }
            ],
            "SYNTHETIC.A",
        ),
        (
            "experimental_execution_costs",
            "execution-costs",
            "experimental-fixed-cost",
            [
                {
                    "symbol": "SYNTHETIC.A",
                    "trading_date": "2001-01-02",
                    "known_at": "2001-01-02T00:00:00+08:00",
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
    requested_capability = "spot-bar" if capability == "daily_bars" else capability
    demand = {CoverageCell(requested_capability, date(2001, 1, 2), symbol)}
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
    events = list(
        provider.iter_events_scoped(admitted, requested_capability, cells=frozenset(demand))
    )
    assert len(events) == 1
    assert events[0][1].utcoffset().total_seconds() == 0
    assert (
        list(provider.iter_events_scoped(admitted, requested_capability, cells=frozenset())) == []
    )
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
    "field,value,valid",
    [
        ("split", True, False),
        ("dividend", False, False),
        ("split", 1, True),
        ("split", 1.0, True),
        ("dividend", 0, True),
        ("dividend", 0.0, True),
    ],
)
def test_daily_adjustment_types(field, value, valid):
    from types import SimpleNamespace

    from joseph_dal_cnequity.derived_file import DerivedDailyBarsProvider

    row = {
        "day": "2001-01-02",
        "subject": "SYNTHETIC.A",
        "symbol": "SYNTHETIC.A",
        "asset_type": "ETF",
        "timestamp": "2001-01-02T15:00:00+08:00",
        "known_at": "2001-01-02T15:00:00+08:00",
        "close": 12.5,
        "volume": 1000,
        "tradable": True,
        "split": 1,
        "dividend": 0,
    }
    row[field] = value
    revision = SimpleNamespace(
        record=SimpleNamespace(
            capability_id="daily_bars", schema_version="1", source="derived-file"
        ),
        read_bytes=lambda _: json.dumps([row]).encode(),
    )
    if valid:
        assert DerivedDailyBarsProvider.coverage(revision).cells
    else:
        with pytest.raises(ValueError, match="invalid daily row"):
            DerivedDailyBarsProvider.coverage(revision)


@pytest.mark.parametrize(
    "capability,provider_id,source",
    [
        ("daily_bars", "derived_daily_bars", "derived-file"),
        ("execution-costs", "experimental_execution_costs", "experimental-fixed-cost"),
    ],
)
def test_stream_orders_out_of_order_rows_stably(tmp_path, capability, provider_id, source):
    import joseph_dal_cnequity

    from joseph_dal.streaming import open_stream

    symbols = ["SSE.510300", "SSE.510050", "SSE.510500"]
    times = ["2026-03-06T15:00:00+08:00", "2026-03-06T06:00:00+00:00", "2026-03-06T14:00:00+08:00"]
    if capability == "daily_bars":
        payload = [
            {
                "day": "2026-03-06",
                "subject": symbol,
                "symbol": symbol,
                "asset_type": "ETF",
                "timestamp": stamp,
                "known_at": stamp,
                "close": 3,
                "volume": 1,
                "tradable": True,
                "split": 1,
                "dividend": 0,
            }
            for symbol, stamp in zip(symbols, times, strict=True)
        ]
    else:
        payload = [
            {
                "symbol": symbol,
                "trading_date": "2026-03-06",
                "known_at": stamp,
                "rate": 0.0005,
                "fixed_per_lot": 0,
                "multiplier": 1,
            }
            for symbol, stamp in zip(symbols, times, strict=True)
        ]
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
    requested_capability = "spot-bar" if capability == "daily_bars" else capability
    demand = {
        CoverageCell(
            requested_capability, date(2026, 3, 6), symbol if capability == "daily_bars" else None
        )
        for symbol in symbols
    }
    _, result = select_preflight(
        demand,
        [provider_id],
        registrations,
        work_dir=tmp_path,
        revisions=(tmp_path,),
        expected_record=record,
    )
    stream = open_stream(result.revisions, requested_capability)
    actual = []
    while (stamp := stream.peek()) is not None:
        actual.append((stamp.isoformat(), stream.next()["symbol"]))
    stream.close()
    assert actual == [
        ("2026-03-06T06:00:00+00:00", "SSE.510050"),
        ("2026-03-06T06:00:00+00:00", "SSE.510500"),
        ("2026-03-06T07:00:00+00:00", "SSE.510300"),
    ]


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
