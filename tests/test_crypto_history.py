import os
from dataclasses import replace
from datetime import UTC, date, datetime, timedelta
from functools import partial
from importlib.util import find_spec

import pytest

import joseph_dal
from joseph_dal import (
    AdmissionContext,
    AdmissionRequest,
    admit_capabilities,
    role_from_preflight_manifest,
    write_bundle_manifest,
)
from joseph_dal.batch import _BatchSource
from joseph_dal.capability_ids import (
    CRYPTO_HISTORY_IDS,
    CRYPTO_MINUTE_IDS,
    CRYPTO_PERPETUAL_FUNDING,
    CRYPTO_PERPETUAL_INDEX_MINUTE,
    CRYPTO_PERPETUAL_MARK_MINUTE,
    CRYPTO_PERPETUAL_TRADE_MINUTE,
    CRYPTO_SPOT_MINUTE,
    CRYPTO_SPOT_TRADE,
)
from joseph_dal.coverage import CoverageCell
from joseph_dal.crypto_history import (
    acquire_crypto_spot_pair,
    crypto_row_cell_key,
    decode_crypto_row,
    encode_crypto_row,
)
from joseph_dal.exceptions import RevisionVerificationError
from joseph_dal.preflight import GapError, SourceSpec, _preflight, preflight
from joseph_dal.row_provider import CryptoArchiveBinding, RowProviderError, RowProviderSpec
from joseph_dal.row_registration import register_row_provider
from joseph_dal.schemas import capability_descriptor, default_registry
from joseph_dal.verify import admit_receipt_file

DAY = date(2025, 1, 1)
START = 1735689600000000
SPOT = "BINANCE.SPOT:BTCUSDT"
PERP = "BINANCE.LINEAR_PERP:BTCUSDT:USDT"
SPOT_CAPS = (CRYPTO_SPOT_MINUTE, CRYPTO_SPOT_TRADE)
ROLES = {
    CRYPTO_PERPETUAL_TRADE_MINUTE: "trade",
    CRYPTO_PERPETUAL_MARK_MINUTE: "mark",
    CRYPTO_PERPETUAL_INDEX_MINUTE: "index",
}


@pytest.fixture
def api():
    import joseph_api

    if find_spec("joseph_api.crypto_market") is None:
        if os.environ.get("JOSEPH_TEST_LEGACY_API") == "1":
            pytest.skip("legacy Joseph API lacks the crypto record models")
        pytest.fail("crypto tests require a Joseph API build with crypto record models")

    return joseph_api


def _cell(cap, *, symbol=None, day=DAY):
    return CoverageCell(
        cap,
        day,
        symbol or (SPOT if cap in SPOT_CAPS else PERP),
        1 if cap in CRYPTO_MINUTE_IDS else None,
    )


def _clock(value):
    return {"value": value, "unit": "us"}


def _record(api, cap, n, *, digest="a" * 64, rate="0.00000098"):
    instrument = {
        "symbol": _cell(cap).symbol,
        "exchange_symbol": "BTCUSDT",
        "product": "SPOT" if cap in SPOT_CAPS else "LINEAR_PERP",
        "base_asset": "BTC",
        "quote_asset": "USDT",
        "settlement_asset": None if cap in SPOT_CAPS else "USDT",
    }
    source = {
        "source": "fixture",
        "dataset": cap,
        "source_revision": digest,
        "locator": {"kind": "archive", "partition": "fixture.zip", "file_sha256": digest, "row": n},
    }
    common = {"instrument": instrument, "source": source, "clocks": {}}
    if cap == CRYPTO_SPOT_TRADE:
        return api.TradeDelivery.model_validate(
            {
                "trade": {
                    "instrument": instrument,
                    "trade_id": str(2 - n if n < 2 else n + 1),
                    "trade_time": _clock(START + max(0, n - 1) * 60_000_000 + 2),
                    "price": "93599.900",
                    "base_quantity": "0.00001500" if n < 2 else "0.00003000",
                    "quote_quantity": "1.40399850" if n < 2 else "2.80799700",
                    "aggressor": "SELL",
                },
                "source": source,
                "clocks": {},
            }
        )
    if cap == CRYPTO_PERPETUAL_FUNDING:
        return api.PublishedFundingRate.model_validate(
            {
                **common,
                "rate": rate,
                "interval": {"value": 8, "unit": "h"},
                "event_time": _clock(START + 15000),
            }
        )
    start = START + n * 60_000_000
    unit = "us" if cap == CRYPTO_SPOT_MINUTE else "ms"
    scale = 1 if unit == "us" else 1000
    candle = {
        **common,
        "interval": {"value": 1, "unit": "m"},
        "window": {
            "start": {"value": start // scale, "unit": unit},
            "end": {"value": (start + 60_000_000) // scale - 1, "unit": unit},
            "end_inclusive": True,
        },
        "open": "93599.900",
        "high": "93600.00",
        "low": "93590.00",
        "close": "93599.900",
    }
    if cap == CRYPTO_SPOT_MINUTE:
        return api.SpotClosedMinute.model_validate(
            {
                **candle,
                "closed": True,
                "high": candle["open"],
                "low": candle["open"],
                "base_volume": "0.00003000",
                "quote_volume": "2.80799700",
                "trade_count": 2 if n == 0 else 1,
                "taker_buy_base_volume": "0",
                "taker_buy_quote_volume": "0",
            }
        )
    role = ROLES[cap]
    return api.PerpetualPriceCandle.model_validate(
        {
            **candle,
            "role": role,
            "base_volume": "0.00003000" if role == "trade" else None,
            "index_reference": "index-source" if role == "index" else None,
        }
    )


def _rows(api, cap, *, digest=None):
    digest = digest or ("b" if cap == CRYPTO_SPOT_TRADE else "a") * 64
    size = 1440 if cap in CRYPTO_MINUTE_IDS else 1441 if cap == CRYPTO_SPOT_TRADE else 1
    evidence = None
    if cap in SPOT_CAPS:
        evidence = {"companion_source_revision": ("a" if cap == CRYPTO_SPOT_TRADE else "b") * 64}
    elif cap == CRYPTO_PERPETUAL_FUNDING:
        evidence = {
            "event_times_us": [START + 15000],
            "expected_interval_hours": 8,
            "source_rate_text": "9.8E-7",
        }
    return [
        encode_crypto_row(cap, _record(api, cap, n, digest=digest), evidence=evidence)
        for n in range(size)
    ]


def _registered(cap, rows, calls, **binding):
    def fetch(cells):
        calls.append(cells)
        return rows

    spec = RowProviderSpec(
        {CRYPTO_SPOT_MINUTE: "fixture-minute", CRYPTO_SPOT_TRADE: "fixture-trade"}.get(
            cap, "fixture"
        ),
        cap,
        ("record",),
        (),
        partial(crypto_row_cell_key, cap),
        fetch,
        supported_intervals=(1,) if cap in CRYPTO_MINUTE_IDS else (),
        archive_binding=CryptoArchiveBinding("fixture", cap, lambda cell: "fixture.zip"),
        **binding,
    )
    return register_row_provider(spec, registry=default_registry())


def _pair(api, calls, *, minute_rows=None, trade_rows=None, fetch_error=None):
    if minute_rows is None:
        minute_rows = _rows(api, CRYPTO_SPOT_MINUTE)
        if trade_rows:
            digest = decode_crypto_row(CRYPTO_SPOT_TRADE, trade_rows[0]).source.locator.file_sha256
            for row in minute_rows:
                row["evidence"]["companion_source_revision"] = digest
    if trade_rows is None:
        trade_rows = _rows(api, CRYPTO_SPOT_TRADE)
        if minute_rows:
            digest = decode_crypto_row(
                CRYPTO_SPOT_MINUTE, minute_rows[0]
            ).source.locator.file_sha256
            for row in trade_rows:
                row["evidence"]["companion_source_revision"] = digest

    def fetch_pair(minutes, trades):
        calls.append((minutes, trades))
        if fetch_error is not None:
            raise fetch_error
        return minute_rows, trade_rows

    return tuple(
        _registered(cap, (), calls, pair_source_identity="fixture-pair@1", fetch_pair=fetch_pair)
        for cap in SPOT_CAPS
    )


def _acquire_pair(registrations, target, **scope):
    return acquire_crypto_spot_pair(
        *registrations,
        target_dir=target,
        **(
            {
                "minute_demand": {_cell(CRYPTO_SPOT_MINUTE)},
                "trade_demand": {_cell(CRYPTO_SPOT_TRADE)},
            }
            | scope
        ),
    )


def _publish(api, cap, rows, calls, target):
    if cap in SPOT_CAPS:
        # Use the reciprocal archive claims established by an explicit two-sided request.
        registrations = _pair(
            api,
            calls,
            minute_rows=rows if cap == CRYPTO_SPOT_MINUTE else None,
            trade_rows=rows if cap == CRYPTO_SPOT_TRADE else None,
        )
        position = SPOT_CAPS.index(cap)
        registration = registrations[position]
        root = _acquire_pair(registrations, target)[position]
    else:
        registration = _registered(cap, rows, calls)
        target.mkdir(exist_ok=True)
        (root,) = registration.provider().acquire(frozenset({_cell(cap)}), target_dir=target)
    return registration, root, admit_receipt_file(root, "receipt.json").record


def test_descriptors_isolate_roles_and_intervals():
    assert {
        getattr(joseph_dal, name)
        for name in (
            "CRYPTO_PERPETUAL_FUNDING",
            "CRYPTO_PERPETUAL_INDEX_MINUTE",
            "CRYPTO_PERPETUAL_MARK_MINUTE",
            "CRYPTO_PERPETUAL_TRADE_MINUTE",
            "CRYPTO_SPOT_MINUTE",
            "CRYPTO_SPOT_TRADE",
        )
    } == CRYPTO_HISTORY_IDS
    assert len({_cell(cap) for cap in CRYPTO_HISTORY_IDS}) == 6
    for cap in CRYPTO_HISTORY_IDS:
        desc = capability_descriptor(cap)
        assert desc.schema_version == "1"
        assert desc.demand_shape.event_scoped is (cap not in CRYPTO_MINUTE_IDS)
        if cap in CRYPTO_MINUTE_IDS:
            assert desc.validate_interval(cap, 1) == 1
            for bad in (None, 5):
                with pytest.raises(ValueError, match="interval"):
                    desc.validate_interval(cap, bad)


@pytest.mark.parametrize("cap", sorted(CRYPTO_HISTORY_IDS))
def test_each_capability_replays_twice_via_independent_expected_record(
    api, cap, tmp_path, monkeypatch
):
    rows = _rows(api, cap)
    calls = []
    acquisition, root, pin = _publish(api, cap, rows, calls, tmp_path / "data")
    assert len(calls) == 1
    expected = tmp_path / "expected.json"
    expected.write_text(pin.to_json())
    offline = _registered(cap, (), calls)

    def no_live_transport(*args, **kwargs):
        pytest.fail("replay attempted live construction or network")

    monkeypatch.setattr(offline.provider, "__init__", no_live_transport)
    monkeypatch.setattr("socket.create_connection", no_live_transport)
    request = AdmissionRequest(
        demands={cap: {_cell(cap)}},
        sources={cap: [offline.provider_id]},
        providers={offline.provider_id: offline},
        revisions={cap: [root]},
        expected_records={cap: expected},
        read_policy="strict_local",
        work_dir=tmp_path / "work",
    )
    for _ in range(2):
        admitted = admit_capabilities(request)
        result = admitted.capability(cap)
        events = list(result.iter_events())
        assert len(events) == len(rows)
        assert decode_crypto_row(cap, events[0][1]) == decode_crypto_row(cap, rows[0])
        assert result.result.revisions[0].revision.record == pin
        if cap == CRYPTO_SPOT_TRADE:
            assert [(t, decode_crypto_row(cap, row).trade.trade_id) for t, row in events[:2]] == [
                (events[0][0], "2"),
                (events[0][0], "1"),
            ]
        if cap == CRYPTO_PERPETUAL_FUNDING:
            assert events[0][1]["evidence"]["source_rate_text"] == "9.8E-7"
            assert events[0][1]["evidence"]["expected_interval_hours"] == 8
    assert len(calls) == 1
    with pytest.raises(ValueError, match="independent expected record"):
        admit_capabilities(replace(request, expected_records={}))
    with pytest.raises(ValueError, match="unavailable by cutoff"):
        admit_capabilities(
            replace(request, context=AdmissionContext(cutoff=datetime(2025, 1, 2, tzinfo=UTC)))
        )
    assert acquisition.provider.source == pin.source


def test_cached_manifest_and_correction_do_not_substitute_pins(api, tmp_path):
    cap = CRYPTO_PERPETUAL_FUNDING
    calls = []
    cache = tmp_path / "data"
    registration, root, pin = _publish(api, cap, _rows(api, cap), calls, cache)
    _, again, again_pin = _publish(api, cap, _rows(api, cap), calls, cache)
    assert (root, pin) == (again, again_pin)
    _, corrected_root, corrected_pin = _publish(
        api, cap, _rows(api, cap, digest="c" * 64), calls, cache
    )
    assert corrected_root != root and corrected_pin != pin
    source = _BatchSource(
        registration, registration.capabilities[cap], "local_first", tmp_path / "work", cache
    )
    cached = _preflight({_cell(cap)}, source, cache_dir=cache, expected_record=pin)
    assert cached.revisions[0].revision.record == pin
    assert len(calls) == 3
    expected = tmp_path / "expected.json"
    expected.write_text(pin.to_json())
    request = AdmissionRequest(
        demands={cap: {_cell(cap)}},
        sources={cap: [registration.provider_id]},
        providers={registration.provider_id: registration},
        revisions={cap: [root]},
        expected_records={cap: expected},
        read_policy="strict_local",
        work_dir=tmp_path / "manifest-work",
    )
    assert admit_capabilities(request).capability(cap).result.revisions[0].revision.record == pin
    bundle = write_bundle_manifest(
        tmp_path / "bundle.json", {cap: role_from_preflight_manifest(cached.manifest)}
    )
    with_bundle = replace(request, revisions={}, expected_records={}, manifest=bundle)
    assert (
        admit_capabilities(with_bundle).capability(cap).result.revisions[0].revision.record == pin
    )
    with pytest.raises(ValueError, match="expected record"):
        preflight(
            {_cell(cap)},
            SourceSpec(source, manifest=cached.manifest),
            expected_record=corrected_pin,
        )
    with pytest.raises(GapError):
        preflight(
            {_cell(cap, day=date(2025, 1, 2))},
            SourceSpec(source, revisions=(root,)),
            expected_record=pin,
        )
    assert len(calls) == 3


def test_wrong_interval_route_and_role_fail_without_publication(api, tmp_path):
    cap = CRYPTO_PERPETUAL_MARK_MINUTE
    calls = []
    registration = _registered(cap, _rows(api, cap)[:-1], calls)
    for cell, error in (
        (CoverageCell(cap, DAY, PERP, 5), "interval"),
        (_cell(cap, symbol="BTCUSDT"), "qualified"),
        (_cell(cap, symbol=SPOT), "qualified"),
    ):
        with pytest.raises(ValueError, match=error):
            preflight({cell}, SourceSpec(registration.provider))
    assert not calls
    with pytest.raises(RowProviderError, match="incomplete"):
        list(registration.provider().acquire(frozenset({_cell(cap)}), target_dir=tmp_path))
    assert not list(tmp_path.iterdir())
    with pytest.raises(RowProviderError, match="different product or price role"):
        encode_crypto_row(cap, _record(api, CRYPTO_PERPETUAL_INDEX_MINUTE, 0))


@pytest.mark.parametrize(
    ("raw", "rate", "valid"),
    [
        ("9.8E-7", "0.00000098", True),
        ("-9.8E-7", "-0.00000098", True),
        ("+0.0000", "+0.0000", True),
        ("-0.005000", "-0.005000", True),
        ("9.8E-7", "0.00000099", False),
        ("NaN", "0", False),
        ("1E100000", "1", False),
        ("0." + "0" * 120 + "1E-128", "0", False),
        (None, "0", False),
    ],
)
def test_funding_source_rate_text_requires_exact_bounded_evidence(api, tmp_path, raw, rate, valid):
    cap = CRYPTO_PERPETUAL_FUNDING
    row = encode_crypto_row(
        cap,
        _record(api, cap, 0, rate=rate),
        evidence={
            "event_times_us": [START + 15000],
            "expected_interval_hours": 8,
            "source_rate_text": raw,
        },
    )
    if valid:
        _, root, _ = _publish(api, cap, [row], [], tmp_path)
        assert root.is_dir()
    else:
        with pytest.raises(RowProviderError, match="funding rate text"):
            _publish(api, cap, [row], [], tmp_path)
        assert not list(tmp_path.iterdir())


@pytest.mark.parametrize(
    "damage,reason",
    [
        ("truncated", "minute 1: no trades"),
        ("price", "open mismatch"),
        ("base_quantity", "base_volume mismatch"),
        ("quote_quantity", "quote_volume mismatch"),
        ("aggressor", "taker_buy_base_volume mismatch"),
    ],
)
def test_spot_pair_reconciles_the_returned_trade_rows(api, tmp_path, damage, reason):
    rows = _rows(api, CRYPTO_SPOT_TRADE)
    if damage == "truncated":
        rows = rows[:2]
    else:
        original = decode_crypto_row(CRYPTO_SPOT_TRADE, rows[0])
        payload = original.model_dump(mode="json")
        payload["trade"][damage] = "BUY" if damage == "aggressor" else "3"
        rows[0] = encode_crypto_row(
            CRYPTO_SPOT_TRADE,
            api.TradeDelivery.model_validate(payload),
            evidence=rows[0]["evidence"],
        )
    pair = _pair(api, [], trade_rows=rows)
    with pytest.raises(RowProviderError, match=reason):
        _acquire_pair(pair, tmp_path)
    assert not list(tmp_path.iterdir())


@pytest.mark.parametrize("changed", SPOT_CAPS)
def test_joint_spot_replay_checks_both_companion_digests(api, tmp_path, changed):
    def publish(corrected):
        cap = changed
        rows = _rows(api, cap, digest="c" * 64) if corrected else None
        pair = _pair(
            api,
            [],
            minute_rows=rows if cap == CRYPTO_SPOT_MINUTE else None,
            trade_rows=rows if cap == CRYPTO_SPOT_TRADE else None,
        )
        result = {}
        roots = _acquire_pair(pair, tmp_path / "revisions")
        for cap, root, reg in zip(SPOT_CAPS, roots, pair, strict=True):
            expected = tmp_path / f"{cap}-{corrected}.json"
            expected.write_text(admit_receipt_file(root, "receipt.json").record.to_json())
            result[cap] = (reg, root, expected)
        return result

    def replay(pins):
        return admit_capabilities(
            AdmissionRequest(
                demands={cap: {_cell(cap)} for cap in pins},
                sources={cap: [reg.provider_id] for cap, (reg, _, _) in pins.items()},
                providers={reg.provider_id: reg for reg, _, _ in pins.values()},
                revisions={cap: [root] for cap, (_, root, _) in pins.items()},
                expected_records={cap: pin for cap, (_, _, pin) in pins.items()},
                read_policy="strict_local",
                work_dir=tmp_path / "work",
            )
        )

    original, corrected = publish(False), publish(True)
    for pins in (original, corrected):
        both = replay(pins)
        for cap in SPOT_CAPS:
            single = replay({cap: pins[cap]})
            assert next(single.iter_events(cap)) == next(both.iter_events(cap))
    for cap in SPOT_CAPS:
        with pytest.raises(ValueError, match="reciprocal spot archive digests"):
            replay({**original, cap: corrected[cap]})


@pytest.mark.parametrize("damage", ["minute", "trade", "digest", "scope", "callback"])
def test_bad_spot_pair_leaves_no_revision(api, tmp_path, damage):
    calls = []
    minute_rows = _rows(api, CRYPTO_SPOT_MINUTE)
    trade_rows = _rows(api, CRYPTO_SPOT_TRADE)
    fetch_error = None
    if damage == "minute":
        minute_rows.pop()
    elif damage == "trade":
        trade_rows.clear()
    elif damage == "digest":
        for row in trade_rows:
            row["evidence"]["companion_source_revision"] = "c" * 64
    elif damage == "scope":
        extra = dict(trade_rows[-1], symbol="BINANCE.SPOT:ETHUSDT")
        trade_rows.append(extra)
    else:
        fetch_error = ValueError("archive checksum does not match")
    pair = _pair(
        api, calls, minute_rows=minute_rows, trade_rows=trade_rows, fetch_error=fetch_error
    )
    with pytest.raises(ValueError, match="incomplete|reciprocal|outside|checksum"):
        _acquire_pair(pair, tmp_path)
    assert calls == [
        (frozenset({_cell(CRYPTO_SPOT_MINUTE)}), frozenset({_cell(CRYPTO_SPOT_TRADE)}))
    ]
    assert not list(tmp_path.iterdir())


def test_spot_pair_guards_version_and_scope_before_transport(api, tmp_path):
    calls = []
    first, second = _pair(api, calls)
    for invalid in (
        {},
        {_cell(CRYPTO_SPOT_TRADE, symbol="BINANCE.SPOT:ETHUSDT")},
    ):
        with pytest.raises(ValueError, match="both explicit demands"):
            _acquire_pair((first, second), tmp_path, trade_demand=invalid)
    different = register_row_provider(
        replace(second.provider.row_spec, pair_source_identity="fixture-pair@2"),
        registry=default_registry(),
    )
    with pytest.raises(ValueError, match="versioned source and callback"):
        _acquire_pair((first, different), tmp_path)
    with pytest.raises(ValueError, match="requires explicit paired dispatch"):
        list(first.provider().acquire(frozenset({_cell(CRYPTO_SPOT_MINUTE)}), target_dir=tmp_path))
    assert not calls
    assert not list(tmp_path.iterdir())


def test_spot_pair_second_publish_failure_is_atomic(api, tmp_path, monkeypatch):
    from joseph_dal import publish

    pair = _pair(api, [])
    original = publish.publish_revision

    def fail_second(provider, capability, *args, **kwargs):
        if capability == CRYPTO_SPOT_TRADE:
            raise OSError("simulated second revision failure")
        return original(provider, capability, *args, **kwargs)

    monkeypatch.setattr(publish, "publish_revision", fail_second)
    with pytest.raises(OSError, match="second revision failure"):
        _acquire_pair(pair, tmp_path)
    assert not list(tmp_path.iterdir())


def test_pair_source_is_receipt_bound_and_repeat_is_idempotent(api, tmp_path):
    calls = []
    pair = _pair(api, calls)
    roots = _acquire_pair(pair, tmp_path)
    assert _acquire_pair(pair, tmp_path) == roots
    assert len(calls) == 2
    minute, _ = roots
    record = admit_receipt_file(minute, "receipt.json").record
    (minute / "pair-source.json").write_text('{"source_identity":"other"}')
    with pytest.raises(RevisionVerificationError):
        preflight(
            {_cell(CRYPTO_SPOT_MINUTE)},
            SourceSpec(pair[0].provider, revisions=(minute,)),
            expected_record=record,
        )


def test_pinned_minute_refuses_another_price_role(api, tmp_path):
    mark = CRYPTO_PERPETUAL_MARK_MINUTE
    index = CRYPTO_PERPETUAL_INDEX_MINUTE
    calls = []
    _, root, pin = _publish(api, index, _rows(api, index), calls, tmp_path)
    mark_provider = _registered(mark, (), calls).provider
    with pytest.raises(ValueError, match="expected record identity mismatch"):
        preflight({_cell(mark)}, SourceSpec(mark_provider, revisions=(root,)), expected_record=pin)
    assert calls == [frozenset({_cell(index)})]


def test_funding_cutoff_requires_both_observation_and_revision_clock(api, tmp_path):
    cap = CRYPTO_PERPETUAL_FUNDING
    payload = _record(api, cap, 0).model_dump(mode="json")
    payload["clocks"]["first_known"] = _clock(START + 40_000)
    payload["source"]["revision_first_known"] = _clock(START + 50_000)
    row = encode_crypto_row(
        cap,
        api.PublishedFundingRate.model_validate(payload),
        evidence={
            "event_times_us": [START + 15000],
            "expected_interval_hours": 8,
            "source_rate_text": "9.8E-7",
        },
    )
    registration, root, pin = _publish(api, cap, [row], [], tmp_path / "data")
    expected = tmp_path / "expected.json"
    expected.write_text(pin.to_json())
    request = AdmissionRequest(
        demands={cap: {_cell(cap)}},
        sources={cap: [registration.provider_id]},
        providers={registration.provider_id: registration},
        revisions={cap: [root]},
        expected_records={cap: expected},
        read_policy="strict_local",
        work_dir=tmp_path / "work",
    )
    denied = AdmissionContext(cutoff=datetime(2025, 1, 1, microsecond=49_999, tzinfo=UTC))
    with pytest.raises(ValueError, match="unavailable by cutoff"):
        admit_capabilities(replace(request, context=denied))
    allowed = AdmissionContext(cutoff=datetime(2025, 1, 1, microsecond=50_000, tzinfo=UTC))
    admitted = admit_capabilities(replace(request, context=allowed))
    (item,) = admitted.capability(cap).events()
    assert decode_crypto_row(cap, item).rate == "0.00000098"


@pytest.mark.parametrize("cap", sorted(CRYPTO_HISTORY_IDS))
def test_cutoff_admits_only_the_chronological_prefix(api, cap, tmp_path):
    rows = _rows(api, cap)
    first = decode_crypto_row(cap, rows[0]).model_dump(mode="json")
    nxt = decode_crypto_row(cap, rows[1] if len(rows) > 1 else rows[0]).model_dump(mode="json")
    nxt["source"]["locator"]["row"] = 1
    first["source"]["revision_first_known"] = _clock(START)
    if cap in CRYPTO_MINUTE_IDS:
        boundary = START + 60_000_000
        later_boundary = boundary + 60_000_000
        fields = ["open", "high", "low", "close"]
        if cap == CRYPTO_SPOT_MINUTE:
            fields += [
                "base_volume",
                "quote_volume",
                "trade_count",
                "taker_buy_base_volume",
                "taker_buy_quote_volume",
                "finality",
            ]
        if cap == CRYPTO_PERPETUAL_TRADE_MINUTE:
            fields.append("base_volume")
        if cap == CRYPTO_PERPETUAL_INDEX_MINUTE:
            fields.append("index_reference")
        first["field_clocks"] = [
            {"field": field, "first_known": _clock(boundary)} for field in fields
        ]
    else:
        boundary = START + 15_000
        later_boundary = START + 28_800_000_000
        if cap == CRYPTO_SPOT_TRADE:
            later_boundary = START + 30_000
            first["trade"]["trade_time"] = _clock(boundary)
            nxt["trade"]["trade_time"] = _clock(later_boundary)
            for field in ("trade_time", "price", "base_quantity", "quote_quantity", "aggressor"):
                first[f"{field}_first_known"] = _clock(boundary)
        else:
            first["event_time"] = _clock(boundary)
            nxt["event_time"] = _clock(later_boundary)
            for row in rows:
                row["evidence"]["event_times_us"] = [boundary, later_boundary]
    first["clocks"]["first_known"] = _clock(boundary)
    model = type(decode_crypto_row(cap, rows[0]))
    evidence = rows[0].get("evidence")
    rows[:2] = [
        encode_crypto_row(cap, model.model_validate(payload), evidence=evidence)
        for payload in (first, nxt)
    ]
    registration, root, pin = _publish(api, cap, rows, [], tmp_path / "data")
    expected = tmp_path / "expected.json"
    expected.write_text(pin.to_json())
    request = AdmissionRequest(
        demands={cap: {_cell(cap)}},
        sources={cap: [registration.provider_id]},
        providers={registration.provider_id: registration},
        revisions={cap: [root]},
        expected_records={cap: expected},
        read_policy="strict_local",
        work_dir=tmp_path / "work",
    )
    early = datetime(2025, 1, 1, tzinfo=UTC) + timedelta(microseconds=boundary - START - 1)
    cutoff = early + timedelta(microseconds=1)
    later = datetime(2025, 1, 1, tzinfo=UTC) + timedelta(microseconds=later_boundary - START)
    without_cutoff = admit_capabilities(request).capability(cap)
    assert len(list(without_cutoff.iter_events())) == len(rows)
    for events in (
        without_cutoff.iter_events(cutoff=cutoff),
        admit_capabilities(replace(request, context=AdmissionContext(cutoff=cutoff)))
        .capability(cap)
        .iter_events(),
    ):
        ((_, row),) = events
        assert decode_crypto_row(cap, row) == model.model_validate(first)
    stream = without_cutoff.stream(cutoff=cutoff)
    try:
        assert decode_crypto_row(cap, stream.next()) == model.model_validate(first)
        assert stream.peek() is None
    finally:
        stream.close()
    for at, reason in ((early, "no row available by cutoff"), (later, "unavailable by cutoff")):
        with pytest.raises(ValueError, match=reason):
            list(without_cutoff.iter_events(cutoff=at))
        with pytest.raises(ValueError, match=reason):
            admit_capabilities(replace(request, context=AdmissionContext(cutoff=at)))
