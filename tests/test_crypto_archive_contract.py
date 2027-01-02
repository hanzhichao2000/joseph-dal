"""Coverage and provenance checks at the crypto archive registration boundary."""

import json
from contextlib import closing
from dataclasses import replace
from datetime import date, timedelta
from hashlib import sha256
from itertools import chain

import pytest
import test_crypto_history
from test_crypto_history import (
    DAY,
    _cell,
    _pair,
    _registered,
    _rows,
)

from joseph_dal import AdmissionRequest, admit_capabilities
from joseph_dal.batch import select_preflight
from joseph_dal.capability_ids import (
    CRYPTO_PERPETUAL_FUNDING as FUNDING,
)
from joseph_dal.capability_ids import (
    CRYPTO_SPOT_MINUTE as MINUTE,
)
from joseph_dal.capability_ids import (
    CRYPTO_SPOT_TRADE as TRADE,
)
from joseph_dal.coverage import CoverageCell
from joseph_dal.crypto_history import (
    FundingZeroEventDay,
    _encode_funding_zero_days,
    acquire_crypto_spot_pair,
    decode_crypto_row,
    encode_crypto_row,
)
from joseph_dal.exceptions import DalHostError
from joseph_dal.preflight import SourceSpec, preflight
from joseph_dal.publish import publish_revision
from joseph_dal.row_provider import RowFetchResult
from joseph_dal.row_registration import _Export, register_row_provider
from joseph_dal.schemas import default_registry
from joseph_dal.verify import admit_receipt_file

api = test_crypto_history.api
NEXT_DAY = DAY + timedelta(days=1)


def _next_day(capability, row):
    record = decode_crypto_row(capability, row)
    payload = record.model_dump(mode="json")
    clocks = (
        tuple(payload["window"][key] for key in ("start", "end"))
        if capability == MINUTE
        else (payload["trade"]["trade_time"],)
    )
    for clock in clocks:
        clock["value"] += 86_400_000 * (1000 if clock["unit"] == "us" else 1)
    return encode_crypto_row(
        capability, type(record).model_validate(payload), evidence=row.get("evidence")
    )


def _forged_root(registration, pairs, tmp_path):
    spec = registration.provider.row_spec
    capability = spec.capability_id
    target = tmp_path / "forged"
    publish_revision(
        _Export(spec, "1", pairs, date.max, (), frozenset()),
        capability,
        None,
        target,
        receipt_name="receipt.json",
    )
    return target, admit_receipt_file(target, "receipt.json").record


def test_duplicate_trade_id_across_utc_days_fails_before_paired_publication(api, tmp_path):
    first_minute = _rows(api, MINUTE)
    first_trade = _rows(api, TRADE)
    registrations = _pair(
        api,
        [],
        minute_rows=first_minute + [_next_day(MINUTE, row) for row in first_minute],
        trade_rows=first_trade + [_next_day(TRADE, row) for row in first_trade],
    )
    with pytest.raises(ValueError, match="duplicate raw trade ID"):
        acquire_crypto_spot_pair(
            *registrations,
            minute_demand={_cell(MINUTE, day=day) for day in (DAY, NEXT_DAY)},
            trade_demand={_cell(TRADE, day=day) for day in (DAY, NEXT_DAY)},
            target_dir=tmp_path,
        )
    assert not list(tmp_path.iterdir())


def test_duplicate_trade_id_on_unrequested_utc_day_refuses_offline_revision(api, tmp_path):
    _, registration = _pair(api, [])
    first = _rows(api, TRADE)
    pairs = list(
        chain(
            ((_cell(TRADE), row) for row in first),
            ((_cell(TRADE, day=NEXT_DAY), _next_day(TRADE, row)) for row in first),
        )
    )
    root, expected = _forged_root(registration, pairs, tmp_path)
    with pytest.raises(ValueError, match="duplicate raw trade ID"):
        preflight(
            {_cell(TRADE)},
            SourceSpec(registration.provider, revisions=(root,)),
            expected_record=expected,
        )


@pytest.mark.parametrize("part", ["source", "dataset", "partition"])
@pytest.mark.parametrize("replay", [False, True])
def test_funding_binds_role_correct_rows_to_declared_archive(api, tmp_path, part, replay):
    registration = _registered(FUNDING, (), [])
    row = _rows(api, FUNDING)[0]
    record = decode_crypto_row(FUNDING, row)
    payload = record.model_dump(mode="json")
    target = payload["source"]["locator"] if part == "partition" else payload["source"]
    target[part] = "wrong-value"
    wrong = encode_crypto_row(
        FUNDING, type(record).model_validate(payload), evidence=row["evidence"]
    )
    cell = _cell(FUNDING)
    if replay:
        root, expected = _forged_root(registration, [(cell, wrong)], tmp_path)
        with pytest.raises(ValueError, match="registered archive"):
            preflight(
                {cell},
                SourceSpec(registration.provider, revisions=(root,)),
                expected_record=expected,
            )
    else:
        registration = _registered(FUNDING, [wrong], [])
        with pytest.raises(ValueError, match="registered archive"):
            list(registration.provider().acquire(frozenset({cell}), target_dir=tmp_path))
        assert not list(tmp_path.iterdir())


def _funding_row(api, spec, cell, digest, revision):
    row = _rows(api, FUNDING)[0]
    record = decode_crypto_row(FUNDING, row)
    payload = record.model_dump(mode="json")
    offset = (cell.day - DAY).days * 86_400_000_000
    payload["event_time"]["value"] += offset
    if cell.symbol != _cell(FUNDING).symbol:
        payload["instrument"].update(
            symbol=cell.symbol, exchange_symbol="ETHUSDT", base_asset="ETH"
        )
    binding = spec.archive_binding
    payload["source"].update(
        source=binding.source, dataset=binding.dataset, source_revision=revision
    )
    payload["source"]["locator"].update(partition=binding.partition(cell), file_sha256=digest)
    return encode_crypto_row(
        FUNDING,
        type(record).model_validate(payload),
        evidence=dict(row["evidence"], event_times_us=[payload["event_time"]["value"]]),
    )


@pytest.mark.parametrize("changed", ["revision", "digest", "both"])
def test_funding_rejects_mixed_versions_of_one_month_in_publication_and_replay(
    api, tmp_path, changed
):
    from dataclasses import replace

    from joseph_dal_binance_vision.perpetual import perpetual_funding

    spec = perpetual_funding()
    first, second = _cell(FUNDING), _cell(FUNDING, day=NEXT_DAY)
    assert spec.archive_binding.partition(first) == spec.archive_binding.partition(second)
    pairs = [
        (first, _funding_row(api, spec, first, "a" * 64, "a" * 64)),
        (
            second,
            _funding_row(
                api,
                spec,
                second,
                ("b" if changed in {"digest", "both"} else "a") * 64,
                ("b" if changed in {"revision", "both"} else "a") * 64,
            ),
        ),
    ]
    registration = register_row_provider(
        replace(spec, fetch=lambda _: [row for _, row in pairs]), registry=default_registry()
    )
    target = tmp_path / "publish"
    target.mkdir()
    with pytest.raises(ValueError, match="multiple versions of one archive partition"):
        list(registration.provider().acquire(frozenset({first, second}), target_dir=target))
    assert not list(target.iterdir())

    root, expected = _forged_root(registration, pairs, tmp_path)
    with pytest.raises(ValueError, match="multiple versions of one archive partition"):
        preflight(
            {first}, SourceSpec(registration.provider, revisions=(root,)), expected_record=expected
        )


def test_funding_accepts_other_partitions_and_independent_corrections(api, tmp_path):
    from dataclasses import replace

    from joseph_dal_binance_vision.perpetual import perpetual_funding

    spec = perpetual_funding()
    first, second = _cell(FUNDING), _cell(FUNDING, day=NEXT_DAY)
    feb = _cell(FUNDING, day=date(2025, 2, 1))
    eth = _cell(FUNDING, symbol="BINANCE.LINEAR_PERP:ETHUSDT:USDT")
    demand = frozenset({first, second, feb, eth})

    def publish(january_version):
        rows = [
            _funding_row(api, spec, cell, version * 64, version * 64)
            for cell, version in (
                (first, january_version),
                (second, january_version),
                (feb, "b"),
                (eth, "c"),
            )
        ]
        registration = register_row_provider(
            replace(spec, fetch=lambda _: rows), registry=default_registry()
        )
        (root,) = registration.provider().acquire(demand, target_dir=tmp_path)
        return registration.provider, root, admit_receipt_file(root, "receipt.json").record

    original, corrected = publish("a"), publish("d")
    assert original[2].revision_id != corrected[2].revision_id
    for provider, root, expected in (original, corrected):
        result = preflight(
            demand, SourceSpec(provider, revisions=(root,)), expected_record=expected
        )
        assert result.revisions[0].scope == demand
        assert result.revisions[0].revision.record == expected


@pytest.mark.parametrize("with_proof", [False, True])
def test_host_rejects_unbacked_empty_or_conflicting_month_revision(api, tmp_path, with_proof):
    from joseph_dal_binance_vision.perpetual import perpetual_funding

    spec = perpetual_funding()
    first, empty = _cell(FUNDING), _cell(FUNDING, day=NEXT_DAY)
    rows = [_funding_row(api, spec, first, "a" * 64, "a" * 64)]
    binding = spec.archive_binding
    receipt = json.dumps(
        {
            "source": binding.funding_inventory_sources[0],
            "product": empty.symbol,
            "start_us": 1735776000000000,
            "end_us": 1735862400000000,
            "event_times_us": [],
            "coverage_sha256": "c" * 64,
        }
    )
    proof = FundingZeroEventDay(
        binding.source,
        binding.dataset,
        binding.partition(empty),
        "b" * 64,
        receipt,
        sha256(receipt.encode()).hexdigest(),
    )
    demand = frozenset({first, empty})
    proofs = {empty: proof} if with_proof else {}
    result = RowFetchResult(rows, covered_empty=frozenset({empty}), funding_zero_days=proofs)
    registration = register_row_provider(
        replace(spec, fetch=lambda _: result), registry=default_registry()
    )
    acquire_reason = "multiple versions" if with_proof else "explicit archive records"
    with pytest.raises(ValueError, match=acquire_reason):
        list(registration.provider().acquire(demand, target_dir=tmp_path))
    assert not list(tmp_path.iterdir())

    root = tmp_path / "forged"
    publish_revision(
        _Export(
            spec,
            "1",
            [(first, rows[0])],
            date.max,
            (),
            frozenset({empty}),
            funding_zero_days=_encode_funding_zero_days(proofs) if with_proof else None,
        ),
        FUNDING,
        None,
        root,
        receipt_name="receipt.json",
    )
    pin = admit_receipt_file(root, "receipt.json").record
    replay_reason = "multiple versions" if with_proof else "matching funding zero-day evidence"
    with pytest.raises(ValueError, match=replay_reason):
        preflight(
            {first}, SourceSpec(registration.provider, revisions=(root,)), expected_record=pin
        )


def test_missing_funding_inventory_has_safe_scoped_manifest_reason(api, tmp_path):
    from joseph_dal_binance_vision.perpetual import perpetual_funding

    def denied(_):
        pytest.fail("funding without an inventory must fail before transport")

    registration = register_row_provider(
        perpetual_funding(fetch=denied), registry=default_registry()
    )
    name = registration.provider_id
    symbol = "BINANCE.LINEAR_PERP:BTCUSDT:USDT"
    cell = CoverageCell(FUNDING, DAY, symbol)
    work = tmp_path / "work"
    with pytest.raises(DalHostError, match="funding inventory missing"):
        select_preflight(
            {cell},
            [name],
            {name: registration},
            work_dir=work,
            cache_dir=tmp_path / "cache",
        )
    manifest = json.loads((work / "manifest.json").read_text())
    reason = manifest["error_reason"]
    assert "funding inventory missing" in reason
    assert symbol in reason and str(DAY) in reason and "BTCUSDT-fundingRate-2025-01.zip" in reason
    assert manifest["status"] == "failure"
    assert manifest["revisions"] == []


def _eth_spot_row(capability, row):
    original = decode_crypto_row(capability, row)
    record = original.model_dump(mode="json")
    target = record["trade"] if capability == TRADE else record
    target["instrument"].update(
        symbol="BINANCE.SPOT:ETHUSDT", exchange_symbol="ETHUSDT", base_asset="ETH"
    )
    return encode_crypto_row(
        capability, type(original).model_validate(record), evidence=row["evidence"]
    )


@pytest.mark.parametrize("other", ["day", "symbol"])
def test_joint_replay_ignores_nonoverlapping_spot_cells(api, tmp_path, other):
    move = _next_day if other == "day" else _eth_spot_row
    minutes = _rows(api, MINUTE)
    trades = _rows(api, TRADE)
    revised = [move(TRADE, row) for row in _rows(api, TRADE, digest="c" * 64)]
    first = _cell(MINUTE)
    second = _cell(TRADE, symbol=revised[0]["symbol"], day=revised[0]["day"])
    original_pair = _pair(api, [], minute_rows=minutes, trade_rows=trades)
    original, _ = test_crypto_history._acquire_pair(original_pair, tmp_path / "data")
    revised_minutes = [move(MINUTE, row) for row in minutes]
    for row in revised_minutes:
        row["evidence"]["companion_source_revision"] = "c" * 64
    revised_pair = _pair(api, [], minute_rows=revised_minutes, trade_rows=revised)
    _, corrected = test_crypto_history._acquire_pair(
        revised_pair,
        tmp_path / "data",
        minute_demand={_cell(MINUTE, day=second.day, symbol=second.symbol)},
        trade_demand={second},
    )
    pins = {}
    for cap, root in ((MINUTE, original), (TRADE, corrected)):
        pins[cap] = tmp_path / f"{cap}.json"
        pins[cap].write_text(admit_receipt_file(root, "receipt.json").record.to_json())
    minute, trade = original_pair[0], revised_pair[1]
    result = admit_capabilities(
        AdmissionRequest(
            demands={MINUTE: {first}, TRADE: {second}},
            sources={MINUTE: [minute.provider_id], TRADE: [trade.provider_id]},
            providers={reg.provider_id: reg for reg in (minute, trade)},
            revisions={MINUTE: [original], TRADE: [corrected]},
            expected_records=pins,
            read_policy="strict_local",
            work_dir=tmp_path / "work",
        )
    )
    assert result.capability(MINUTE).scope == {first}
    assert result.capability(TRADE).scope == {second}


def test_same_trade_id_across_products_and_same_time_different_ids_survive(api, tmp_path):
    minutes = _rows(api, MINUTE)
    trades = _rows(api, TRADE)
    minute_provider, trade_provider = _pair(
        api,
        [],
        minute_rows=minutes + [_eth_spot_row(MINUTE, row) for row in minutes],
        trade_rows=trades + [_eth_spot_row(TRADE, row) for row in trades],
    )
    symbols = {"BINANCE.SPOT:BTCUSDT", "BINANCE.SPOT:ETHUSDT"}
    trade_cells = {_cell(TRADE, symbol=symbol) for symbol in symbols}
    _, root = acquire_crypto_spot_pair(
        minute_provider,
        trade_provider,
        minute_demand={_cell(MINUTE, symbol=symbol) for symbol in symbols},
        trade_demand=trade_cells,
        target_dir=tmp_path,
    )
    expected = admit_receipt_file(root, "receipt.json").record
    result = preflight(
        trade_cells,
        SourceSpec(trade_provider.provider, revisions=(root,)),
        expected_record=expected,
    )
    from joseph_dal.streaming import open_stream

    with closing(open_stream(result.revisions, TRADE)) as stream:
        rows = []
        while stream.peek() is not None:
            rows.append(decode_crypto_row(TRADE, stream.next()).trade)
    assert len({row.trade_time.microseconds for row in rows}) == 1440
    assert [(row.instrument.symbol, row.trade_id) for row in rows[:4]] == [
        *[("BINANCE.SPOT:BTCUSDT", tid) for tid in ("2", "1")],
        *[("BINANCE.SPOT:ETHUSDT", tid) for tid in ("2", "1")],
    ]


def test_batch_exact_archive_cache_needs_coverage_but_skips_week_check(api, tmp_path, monkeypatch):
    from hashlib import sha256

    from joseph_dal.exceptions import ProviderDiscoveryError

    registration = _registered(FUNDING, _rows(api, FUNDING), [])
    name = registration.provider_id
    cache = tmp_path / "cache"
    target = cache / ("provider-" + sha256(name.encode()).hexdigest())
    target.mkdir(parents=True)
    demand = frozenset({_cell(FUNDING)})
    (root,) = registration.provider().acquire(demand, target_dir=target)
    expected = admit_receipt_file(root, "receipt.json").record
    monkeypatch.setattr(registration.provider, "closed_week_before", None)
    args = (demand, [name], {name: registration})
    kwargs = {"cache_dir": cache, "work_dir": tmp_path / "work"}
    _, outcome = select_preflight(*args, **kwargs, expected_record=expected)
    assert outcome.revisions[0].revision.record == expected
    with pytest.raises(ProviderDiscoveryError, match="offline closed_week_before"):
        select_preflight(*args, **kwargs)
    monkeypatch.setattr(registration.provider, "coverage", None)
    with pytest.raises(ProviderDiscoveryError, match="offline coverage"):
        select_preflight(*args, **kwargs, expected_record=expected)


def test_scoped_funding_failure_omits_untrusted_provider_error_text(api, tmp_path):
    from dataclasses import replace

    from joseph_dal_binance_vision.perpetual import perpetual_funding

    from joseph_dal.exceptions import ArchiveAcquisitionError

    spec = perpetual_funding()
    name = spec.provider_id
    cell = CoverageCell(FUNDING, DAY, "BINANCE.LINEAR_PERP:BTCUSDT:USDT")

    def fail(_):
        try:
            raise OSError("RAW_PROVIDER_DIAGNOSTIC")
        except OSError as exc:
            raise ArchiveAcquisitionError(
                "invalid_funding_inventory", cell, "UNTRUSTED_PARTITION"
            ) from exc

    registration = register_row_provider(replace(spec, fetch=fail), registry=default_registry())
    work = tmp_path / "work"
    with pytest.raises(DalHostError, match="invalid funding inventory") as caught:
        select_preflight(
            {cell}, [name], {name: registration}, work_dir=work, cache_dir=tmp_path / "cache"
        )
    assert caught.value.__context__ is None
    assert caught.value.__cause__ is not None
    assert caught.value.__cause__.__cause__ is None
    payload = (work / "manifest.json").read_text()
    assert "RAW_PROVIDER_DIAGNOSTIC" not in payload
    assert "UNTRUSTED_PARTITION" not in payload
    assert "BTCUSDT-fundingRate-2025-01.zip" in payload


@pytest.mark.parametrize("direct", [False, True])
@pytest.mark.parametrize("wrapped", [False, True])
def test_coverage_cannot_report_an_unverified_archive_acquisition_failure(
    api, tmp_path, monkeypatch, direct, wrapped
):
    from joseph_dal.exceptions import ArchiveAcquisitionError

    registration = _registered(FUNDING, _rows(api, FUNDING), [])
    name = registration.provider_id
    cell = _cell(FUNDING)
    (root,) = registration.provider().acquire(frozenset({cell}), target_dir=tmp_path)
    expected = admit_receipt_file(root, "receipt.json").record

    def coverage(_):
        foreign = _cell(FUNDING, day=NEXT_DAY, symbol="BINANCE.LINEAR_PERP:ETHUSDT:USDT")
        failure = ArchiveAcquisitionError("checksum_mismatch", foreign, "UNTRUSTED_PARTITION")
        if wrapped:
            raise DalHostError(str(failure)) from failure
        raise failure

    monkeypatch.setattr(registration.provider, "coverage", staticmethod(coverage))
    work = tmp_path / "work"
    if direct:
        monkeypatch.setattr(registration.provider, "work_dir", work, raising=False)
        with pytest.raises(ValueError, match="failed coverage check") as failure:
            preflight(
                {cell},
                SourceSpec(registration.provider, revisions=(root,)),
                expected_record=expected,
            )
        assert failure.value.__context__ is None
    else:
        with pytest.raises(DalHostError, match="failed coverage check") as failure:
            select_preflight(
                {cell},
                [name],
                {name: registration},
                work_dir=work,
                revisions=(root,),
                expected_record=expected,
            )
    assert failure.value.__cause__ is None
    manifest = json.loads((work / "manifest.json").read_text())
    assert manifest["status"] == "failure" and manifest["revisions"] == []
    assert "archive_failure" not in manifest and "error_reason" not in manifest
    assert "UNTRUSTED_PARTITION" not in str(failure.value) and "ETHUSDT" not in str(failure.value)


@pytest.mark.parametrize("hours", [None, True, 8.0, "8", 240])
def test_funding_rechecks_interval_evidence_on_pinned_replay(api, tmp_path, hours):
    cell = _cell(FUNDING)
    registration = _registered(FUNDING, (), [])
    row = _rows(api, FUNDING)[0]
    row["evidence"]["expected_interval_hours"] = hours
    root, expected = _forged_root(registration, [(cell, row)], tmp_path)
    with pytest.raises(ValueError, match="funding interval"):
        preflight(
            {cell}, SourceSpec(registration.provider, revisions=(root,)), expected_record=expected
        )


def test_old_funding_pin_without_interval_evidence_is_read_only(api, tmp_path):
    cell = _cell(FUNDING)
    row = _rows(api, FUNDING)[0]
    del row["evidence"]["expected_interval_hours"]
    registration = _registered(FUNDING, [row], [])
    with pytest.raises(ValueError, match="funding interval"):
        list(registration.provider().acquire(frozenset({cell}), target_dir=tmp_path))
    assert not list(tmp_path.iterdir())
    root, expected = _forged_root(registration, [(cell, row)], tmp_path)
    result = preflight(
        {cell}, SourceSpec(registration.provider, revisions=(root,)), expected_record=expected
    )
    assert result.revisions[0].revision.record == expected


@pytest.mark.parametrize("missing", [0, 1])
def test_funding_replay_rejects_partial_interval_evidence(api, tmp_path, missing):
    registration = _registered(FUNDING, (), [])
    spec = registration.provider.row_spec
    pairs = [
        (cell, _funding_row(api, spec, cell, "a" * 64, "a" * 64))
        for cell in (_cell(FUNDING), _cell(FUNDING, day=NEXT_DAY))
    ]
    del pairs[missing][1]["evidence"]["expected_interval_hours"]
    root, expected = _forged_root(registration, pairs, tmp_path)
    with pytest.raises(ValueError, match="funding interval"):
        preflight(
            {_cell(FUNDING)},
            SourceSpec(registration.provider, revisions=(root,)),
            expected_record=expected,
        )
