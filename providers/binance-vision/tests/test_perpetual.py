from __future__ import annotations

import hashlib
import importlib.util
import io
import json
import os
import socket
import zipfile
from dataclasses import replace
from datetime import date
from pathlib import Path

import pytest
from joseph_dal_binance_vision.archive import VerifiedArchive
from joseph_dal_binance_vision.perpetual import (
    _day_ms,
    _partition,
    _rate,
    parse_funding,
    parse_prices,
    perpetual_funding,
    perpetual_index,
    perpetual_mark,
    perpetual_trade,
)

from joseph_dal import AdmissionError, AdmissionRequest, admit_capabilities
from joseph_dal.coverage import CoverageCell
from joseph_dal.crypto_history import (
    FUNDING_ZERO_DAYS_PATH,
    FundingZeroEventDay,
    decode_crypto_row,
    validate_crypto_history,
)
from joseph_dal.row_registration import register_row_provider
from joseph_dal.schemas import default_registry

DAY = date(2025, 1, 1)
SYMBOL = "BINANCE.LINEAR_PERP:BTCUSDT:USDT"
JAN1_MS = 1735689600000
JAN2_MS = 1735776000000
FEB1_MS = 1738368000000
JAN1_EVENTS_US = (1735689600015000, 1735718400000000)
JAN1_SCHEDULE = {1735689600015000: 8, 1735718400000000: 4}
PRICE_HEADER = (
    "open_time,open,high,low,close,volume,close_time,quote_volume,count,"
    "taker_buy_volume,taker_buy_quote_volume,ignore"
)


_CRYPTO_AVAILABLE = importlib.util.find_spec("joseph_api.crypto_market") is not None


@pytest.fixture
def crypto_models():
    if not _CRYPTO_AVAILABLE:
        if os.environ.get("JOSEPH_TEST_LEGACY_API") == "1":
            pytest.skip("legacy API explicitly selected; crypto models are absent")
        pytest.fail("integration tests require joseph_api.crypto_market; install a compatible API")


def price_archive(role: str = "trade") -> VerifiedArchive:
    p = _partition("BTCUSDT", DAY, role)
    start = _day_ms(DAY)
    rows = [
        f"{t},10.00,12.00,9.00,11.00,3.000,{t + 59999},30,1,1,10,0"
        for t in range(start, start + 86400000, 60000)
    ]
    return VerifiedArchive(("\n".join(rows) + "\n").encode(), "a" * 64, p)


def funding_archive(day: date = DAY) -> VerifiedArchive:
    p = _partition("BTCUSDT", day, "funding")
    start = {DAY: JAN1_MS, date(2025, 2, 1): FEB1_MS}[day]
    text = f"calc_time,funding_interval_hours,last_funding_rate\n{start + 15},8,9.8E-7\n{start + 28800000},4,-0.0000\n"
    return VerifiedArchive(text.encode(), "b" * 64, p)


def archive_fetch(archives: list[VerifiedArchive]):
    urls = {}
    for a in archives:
        buf = io.BytesIO()
        with zipfile.ZipFile(buf, "w") as z:
            z.writestr(a.partition.member, a.payload)
        blob = buf.getvalue()
        url = "https://data.binance.vision/data/" + a.partition.relative_path
        urls[url] = blob
        urls[url + ".CHECKSUM"] = (
            f"{hashlib.sha256(blob).hexdigest()}  {a.partition.relative_path.rsplit('/', 1)[1]}".encode()
        )
    calls = []

    def fetch(url):
        calls.append(url)
        return urls[url]

    return fetch, calls


def zero_day_proof(archive, fetch, symbol, day, **changes):
    start_us = _day_ms(day) * 1000
    receipt = json.dumps(
        {
            "source": "https://fapi.binance.com/fapi/v1/fundingRate",
            "product": symbol,
            "start_us": start_us,
            "end_us": start_us + 86_400_000_000,
            "event_times_us": [],
            "coverage_sha256": hashlib.sha256(b"synthetic independent raw pages").hexdigest(),
            **changes,
        }
    )
    partition = archive.partition.relative_path
    return FundingZeroEventDay(
        "binance-vision",
        "fundingRate",
        partition,
        hashlib.sha256(fetch("https://data.binance.vision/data/" + partition)).hexdigest(),
        receipt,
        hashlib.sha256(receipt.encode()).hexdigest(),
    )


@pytest.mark.usefixtures("crypto_models")
@pytest.mark.parametrize("mixed", [False, True])
def test_funding_zero_day_admission_and_disconnected_replay(mixed, tmp_path, monkeypatch):
    next_day = date(2025, 1, 2)
    eth = "BINANCE.LINEAR_PERP:ETHUSDT:USDT"
    btc_archive = funding_archive()
    eth_archive = replace(btc_archive, partition=_partition("ETHUSDT", DAY, "funding"))
    fetch, calls = archive_fetch([btc_archive, eth_archive])
    inventory = {(SYMBOL, next_day): zero_day_proof(btc_archive, fetch, SYMBOL, next_day)}
    if mixed:
        inventory[eth, next_day] = zero_day_proof(eth_archive, fetch, eth, next_day)
        inventory[SYMBOL, DAY] = JAN1_SCHEDULE
        inventory[eth, DAY] = JAN1_SCHEDULE
    calls.clear()
    spec = perpetual_funding(fetch=fetch, event_inventory=inventory)
    cap = spec.capability_id
    demand = frozenset(CoverageCell(cap, day, symbol) for symbol, day in inventory)
    registration = register_row_provider(spec, registry=default_registry())
    request = AdmissionRequest(
        demands={cap: demand},
        sources={cap: [spec.provider_id]},
        providers={spec.provider_id: registration},
        work_dir=tmp_path / "live-work",
        cache_dir=tmp_path / "live-cache",
    )
    first = admit_capabilities(request).capability(cap)
    assert len(calls) == (4 if mixed else 2)
    assert first.scope == demand
    rows = list(first.iter_events())
    assert len(rows) == (4 if mixed else 0)
    if mixed:
        assert [row["evidence"]["expected_interval_hours"] for _, row in rows] == [8, 8, 4, 4]
        assert [row["evidence"]["source_rate_text"] for _, row in rows] == [
            "9.8E-7",
            "9.8E-7",
            "-0.0000",
            "-0.0000",
        ]
    (scoped,) = first.result.revisions
    pin = scoped.revision.record
    root = Path(first.result.manifest["revisions"][0]["root"])
    expected = tmp_path / "expected.json"
    expected.write_text(pin.to_json())
    assert (root / FUNDING_ZERO_DAYS_PATH).is_file()

    revision_options = {"revisions": {cap: [root]}, "expected_records": {cap: expected}}
    if not mixed:
        # Change the source archive outside the zero day and separately confirm that day.
        corrected_archive = replace(
            btc_archive, payload=btc_archive.payload.replace(b"9.8E-7", b"9.9E-7")
        )
        fetch, _ = archive_fetch([corrected_archive])
        revised_spec = perpetual_funding(
            fetch=fetch,
            event_inventory={
                (SYMBOL, next_day): zero_day_proof(corrected_archive, fetch, SYMBOL, next_day)
            },
        )
        revised = admit_capabilities(
            replace(
                request,
                providers={
                    spec.provider_id: register_row_provider(
                        revised_spec, registry=default_registry()
                    )
                },
                work_dir=tmp_path / "revised",
            )
        ).capability(cap)
        (revised_scope,) = revised.result.revisions
        assert revised_scope.revision.record.revision_id != pin.revision_id
        revised_root = Path(revised.result.manifest["revisions"][0]["root"])
        assert list(revised.iter_events()) == []

    def forbidden(*_args, **_kwargs):
        pytest.fail("strict local funding replay attempted acquisition")

    monkeypatch.setattr(socket, "create_connection", forbidden)
    offline = register_row_provider(perpetual_funding(fetch=forbidden), registry=default_registry())
    for name in ("first", "second"):
        pinned = replace(
            request,
            providers={spec.provider_id: offline},
            work_dir=tmp_path / name,
            cache_dir=None,
            read_policy="strict_local",
            **revision_options,
        )
        replay = admit_capabilities(pinned).capability(cap)
        assert replay.scope == demand
        assert list(replay.iter_events()) == rows

    if not mixed:
        with pytest.raises(AdmissionError, match="revision pin mismatch"):
            admit_capabilities(replace(pinned, revisions={cap: [revised_root]}))
        sidecar = root / FUNDING_ZERO_DAYS_PATH
        sidecar.write_bytes(sidecar.read_bytes().replace(b"2025-01-02", b"2025-01-03"))
        with pytest.raises(AdmissionError, match="digest|checksum"):
            admit_capabilities(pinned)


@pytest.mark.usefixtures("crypto_models")
@pytest.mark.parametrize(
    "failure",
    [
        "missing",
        "empty",
        "timestamp",
        "asset",
        "archive-origin",
        "archive-digest",
        "receipt-digest",
        "coverage-digest",
        "nonempty-inventory",
        "actual-event",
    ],
)
def test_rejects_unproven_or_contradicted_zero_day(failure, tmp_path):
    day = DAY if failure == "actual-event" else date(2025, 1, 2)
    archive = funding_archive()
    fetch, calls = archive_fetch([archive])
    changes = {
        "timestamp": {"end_us": JAN2_MS * 1000 + 10},
        "asset": {"product": "BINANCE.LINEAR_PERP:ETHUSDT:USDT"},
        "archive-origin": {"source": "https://data.binance.vision/data/"},
        "nonempty-inventory": {"event_times_us": [JAN1_EVENTS_US[0]]},
    }.get(failure, {})
    proof = zero_day_proof(archive, fetch, SYMBOL, day, **changes)
    if failure == "archive-digest":
        proof = replace(proof, archive_sha256="a" * 64)
    if failure == "receipt-digest":
        proof = replace(proof, inventory_sha256="b" * 64)
    if failure == "coverage-digest":
        proof = zero_day_proof(archive, fetch, SYMBOL, day, coverage_sha256=proof.archive_sha256)
    inventory = {(SYMBOL, day): {} if failure == "empty" else proof}
    calls.clear()
    spec = perpetual_funding(fetch=fetch, event_inventory={} if failure == "missing" else inventory)
    demand = frozenset({CoverageCell(spec.capability_id, day, SYMBOL)})
    provider = register_row_provider(spec, registry=default_registry()).provider()
    reason = (
        "inventory mismatch"
        if failure in {"archive-digest", "actual-event"}
        else "inventory missing"
        if failure == "missing"
        else "invalid funding inventory"
    )
    with pytest.raises(ValueError, match=reason):
        list(provider.acquire(demand, target_dir=tmp_path))
    assert len(calls) == (2 if failure in {"archive-digest", "actual-event"} else 0)
    assert not list(tmp_path.iterdir())


@pytest.mark.parametrize("role", ["trade", "mark", "index"])
@pytest.mark.usefixtures("crypto_models")
def test_prices_role_and_complete_day(role):
    records = parse_prices(price_archive(role), SYMBOL, DAY, role)
    assert len(records) == 1440
    first = records[0]
    assert first.close == "11.00"
    assert first.window.end_microseconds == first.window.start.microseconds + 60_000_000
    assert first.base_volume == ("3.000" if role == "trade" else None)
    assert first.index_reference == ("BTCUSDT" if role == "index" else None)
    assert not first.is_visible_at(first.window.end)


@pytest.mark.usefixtures("crypto_models")
def test_price_damage_and_partition_identity():
    archive = price_archive()
    lines = archive.payload.splitlines()
    lines[1] = lines[0]
    with pytest.raises(ValueError, match="duplicate"):
        parse_prices(replace(archive, payload=b"\n".join(lines)), SYMBOL, DAY, "trade")
    with pytest.raises(ValueError, match="1440"):
        parse_prices(replace(archive, payload=b"\n".join(lines[:-1])), SYMBOL, DAY, "trade")
    with pytest.raises(ValueError, match="match requested"):
        parse_prices(archive, SYMBOL, DAY, "mark")
    with pytest.raises(ValueError, match="match requested|millisecond"):
        parse_prices(
            replace(archive, partition=replace(archive.partition, unit="us")), SYMBOL, DAY, "trade"
        )


@pytest.mark.parametrize(
    ("raw", "expected"),
    [("9.8E-7", "0.00000098"), ("-1.20e-2", "-0.0120"), ("+0.000", "+0.000"), ("0", "0")],
)
def test_rate_exact(raw, expected):
    assert _rate(raw) == expected


@pytest.mark.parametrize("raw", ["NaN", "1e999999", "1e201", "1.2.3", " 1", "1_0", "9" * 129])
def test_rate_invalid(raw):
    with pytest.raises(ValueError):
        _rate(raw)


@pytest.mark.usefixtures("crypto_models")
def test_funding_month_mapping_and_original_text():
    archive = funding_archive()
    records = parse_funding(archive, SYMBOL, DAY)
    assert [(r.event_time.value, r.interval.value, r.rate) for r in records] == [
        (1735689600015, 8, "0.00000098"),
        (1735718400000, 4, "-0.0000"),
    ]
    fetch, calls = archive_fetch([archive])
    expected = JAN1_EVENTS_US
    spec = perpetual_funding(fetch=fetch, event_inventory={(SYMBOL, DAY): JAN1_SCHEDULE})
    cell = CoverageCell(spec.capability_id, DAY, SYMBOL)
    rows = spec.fetch(frozenset({cell}))
    assert len(calls) == 2
    assert rows[0]["evidence"] == {
        "event_times_us": list(expected),
        "expected_interval_hours": 8,
        "source_rate_text": "9.8E-7",
    }
    assert rows[1]["evidence"]["expected_interval_hours"] == 4
    assert decode_crypto_row(spec.capability_id, rows[0]).rate == "0.00000098"
    validate_crypto_history(frozenset({cell}), [(cell, row) for row in rows])
    rows[0]["evidence"]["source_rate_text"] = "9.9E-7"
    with pytest.raises(ValueError):
        validate_crypto_history(frozenset({cell}), [(cell, row) for row in rows])


@pytest.mark.usefixtures("crypto_models")
def test_funding_unproven_and_wrong_inventory_fail():
    fetch, calls = archive_fetch([funding_archive()])
    cell = CoverageCell("crypto-perpetual-funding-rate", DAY, SYMBOL)
    with pytest.raises(ValueError, match="inventory missing"):
        perpetual_funding(fetch=fetch).fetch(frozenset({cell}))
    assert calls == []
    with pytest.raises(ValueError, match="inventory mismatch"):
        perpetual_funding(fetch=fetch, event_inventory={(SYMBOL, DAY): {JAN1_MS * 1000: 8}}).fetch(
            frozenset({cell})
        )


@pytest.mark.usefixtures("crypto_models")
def test_role_factories_preflight_and_real_shared_transport():
    for role, factory in [
        ("trade", perpetual_trade),
        ("mark", perpetual_mark),
        ("index", perpetual_index),
    ]:
        fetch, calls = archive_fetch([price_archive(role)])
        spec = factory(fetch=fetch)
        cell = CoverageCell(spec.capability_id, DAY, SYMBOL, 1)
        rows = spec.fetch(frozenset({cell}))
        assert len(rows) == 1440 and len(calls) == 2
        assert decode_crypto_row(spec.capability_id, rows[0]).role == role
        with pytest.raises(ValueError, match="unsupported perpetual route"):
            spec.fetch(frozenset({CoverageCell(spec.capability_id, DAY, "BTCUSDT", 1)}))
        assert len(calls) == 2


@pytest.mark.usefixtures("crypto_models")
def test_month_planning_fetch_once_per_partition_and_filter_days():
    jan2 = date(2025, 1, 2)
    feb1 = date(2025, 2, 1)
    jan = funding_archive()
    jan = replace(jan, payload=jan.payload + f"{JAN2_MS + 1},8,0.0001\n".encode())
    feb = funding_archive(feb1)
    fetch, calls = archive_fetch([jan, feb])
    inventory = {
        (SYMBOL, DAY): JAN1_SCHEDULE,
        (SYMBOL, jan2): {1735776000001000: 8},
        (SYMBOL, feb1): {1738368000015000: 8, 1738396800000000: 4},
    }
    spec = perpetual_funding(fetch=fetch, event_inventory=inventory)
    cells = frozenset(CoverageCell(spec.capability_id, d, SYMBOL) for d in (DAY, jan2, feb1))
    rows = spec.fetch(cells)
    assert len(rows) == 5 and len(calls) == 4
    assert sorted(row["day"] for row in rows) == [DAY, DAY, jan2, feb1, feb1]


@pytest.mark.usefixtures("crypto_models")
def test_funding_rejects_damage_outside_requested_day_and_digest_failure():
    archive = funding_archive()
    damaged = replace(archive, payload=archive.payload + f"{JAN2_MS},0,0\n".encode())
    with pytest.raises(ValueError, match="row 4"):
        parse_funding(damaged, SYMBOL, DAY)
    fetch, _ = archive_fetch([archive])

    def bad_fetch(url):
        return (
            b"0" * 64 + b"  " + archive.partition.relative_path.rsplit("/", 1)[1].encode()
            if url.endswith(".CHECKSUM")
            else fetch(url)
        )

    inventory = {(SYMBOL, DAY): JAN1_SCHEDULE}
    spec = perpetual_funding(fetch=bad_fetch, event_inventory=inventory)
    with pytest.raises(ValueError, match="checksum mismatch"):
        spec.fetch(frozenset({CoverageCell(spec.capability_id, DAY, SYMBOL)}))


@pytest.mark.usefixtures("crypto_models")
def test_funding_missing_archive_and_negative_rate_are_not_filled():
    archive = funding_archive()
    damaged = replace(archive, payload=archive.payload.replace(b"-0.0000", b"-0.00120"))
    rows = parse_funding(damaged, SYMBOL, DAY)
    assert rows[1].rate == "-0.00120"
    calls = []

    def missing(url):
        calls.append(url)
        raise FileNotFoundError("missing archive")

    spec = perpetual_funding(fetch=missing, event_inventory={(SYMBOL, DAY): JAN1_SCHEDULE})
    with pytest.raises(ValueError, match="missing archive"):
        spec.fetch(frozenset({CoverageCell(spec.capability_id, DAY, SYMBOL)}))
    assert len(calls) == 1 and calls[0].endswith(".CHECKSUM")


@pytest.mark.usefixtures("crypto_models")
def test_price_digest_mismatch_fails_before_any_row():
    archive = price_archive()
    fetch, _ = archive_fetch([archive])

    def bad_fetch(url):
        if url.endswith(".CHECKSUM"):
            return b"0" * 64 + b"  " + archive.partition.relative_path.rsplit("/", 1)[1].encode()
        return fetch(url)

    spec = perpetual_trade(fetch=bad_fetch)
    with pytest.raises(ValueError, match="checksum mismatch"):
        spec.fetch(frozenset({CoverageCell(spec.capability_id, DAY, SYMBOL, 1)}))


@pytest.mark.usefixtures("crypto_models")
def test_funding_exact_midnight_belongs_only_to_next_day():
    archive = funding_archive()
    archive = replace(archive, payload=archive.payload + f"{JAN2_MS},8,0\n".encode())
    fetch, _ = archive_fetch([archive])
    expected = JAN1_EVENTS_US
    spec = perpetual_funding(fetch=fetch, event_inventory={(SYMBOL, DAY): JAN1_SCHEDULE})
    rows = spec.fetch(frozenset({CoverageCell(spec.capability_id, DAY, SYMBOL)}))
    assert len(rows) == 2
    assert all(
        decode_crypto_row(spec.capability_id, row).event_time.microseconds in expected
        for row in rows
    )
    next_day = date(2025, 1, 2)
    next_spec = perpetual_funding(
        fetch=fetch, event_inventory={(SYMBOL, next_day): {1735776000000000: 8}}
    )
    next_rows = next_spec.fetch(
        frozenset({CoverageCell(next_spec.capability_id, next_day, SYMBOL)})
    )
    assert len(next_rows) == 1
    assert (
        decode_crypto_row(next_spec.capability_id, next_rows[0]).event_time.value == 1735776000000
    )
    assert decode_crypto_row(next_spec.capability_id, next_rows[0]).rate == "0"


@pytest.mark.skipif(_CRYPTO_AVAILABLE, reason="legacy API without crypto models required")
def test_legacy_valid_demand_fails_before_transport():
    calls = []

    def fetch(url):
        calls.append(url)
        raise AssertionError("transport must not be called")

    spec = perpetual_trade(fetch=fetch)
    demand = frozenset({CoverageCell(spec.capability_id, DAY, SYMBOL, 1)})
    with pytest.raises(RuntimeError, match="requires Joseph API crypto market records"):
        spec.fetch(demand)
    assert calls == []


@pytest.mark.usefixtures("crypto_models")
@pytest.mark.parametrize(
    ("damage", "code", "reason"),
    [
        ("checksum", "checksum_mismatch", "checksum mismatch"),
        ("sidecar", "invalid_checksum_sidecar", "invalid checksum sidecar"),
        ("zip", "invalid_archive_zip", "File is not a zip file"),
        ("csv", "missing_minute", "expected 1440"),
        ("duplicate", "duplicate_minute", "duplicate"),
        ("duplicate-after-gap", "duplicate_minute", "duplicate"),
        ("unit", "invalid_archive_unit", "millisecond"),
        ("missing", "missing_archive", "missing archive"),
        ("fetch", "archive_fetch_failed", "archive fetch failed"),
    ],
)
def test_multicell_archive_failure_has_scope_and_never_publishes(damage, code, reason, tmp_path):
    btc = price_archive("mark")
    eth_symbol = "BINANCE.LINEAR_PERP:ETHUSDT:USDT"
    eth = replace(btc, partition=_partition("ETHUSDT", DAY, "mark"))
    if damage == "csv":
        eth = replace(eth, payload=b"1735689600000,bad\n")
    elif damage in ("duplicate", "duplicate-after-gap"):
        lines = eth.payload.splitlines()
        if damage == "duplicate":
            lines[1] = lines[0]
        else:
            lines[0] = lines[1]
        eth = replace(eth, payload=b"\n".join(lines))
    elif damage == "unit":
        lines = eth.payload.splitlines()
        first = lines[0].split(b",")
        first[0] = str(int(first[0]) * 1000).encode()
        lines[0] = b",".join(first)
        eth = replace(eth, payload=b"\n".join(lines))
    fetch, calls = archive_fetch([btc, eth])
    failing_url = "https://data.binance.vision/data/" + eth.partition.relative_path

    def damaged_fetch(url):
        if url == failing_url + ".CHECKSUM" and damage == "checksum":
            return b"0" * 64 + b"  " + eth.partition.relative_path.rsplit("/", 1)[1].encode()
        if url == failing_url + ".CHECKSUM" and damage == "sidecar":
            return b"UNTRUSTED_ARCHIVE_MESSAGE"
        if url == failing_url and damage == "missing":
            raise FileNotFoundError("missing archive: UNTRUSTED_ARCHIVE_MESSAGE")
        if url == failing_url and damage == "fetch":
            raise RuntimeError("UNTRUSTED_ARCHIVE_MESSAGE")
        if url == failing_url and damage == "zip":
            return b"not a zip"
        if url == failing_url + ".CHECKSUM" and damage == "zip":
            return (
                hashlib.sha256(b"not a zip").hexdigest().encode()
                + b"  "
                + eth.partition.relative_path.rsplit("/", 1)[1].encode()
            )
        return fetch(url)

    spec = perpetual_mark(fetch=damaged_fetch)
    cells = frozenset(
        {CoverageCell(spec.capability_id, DAY, symbol, 1) for symbol in (SYMBOL, eth_symbol)}
    )
    registration = register_row_provider(spec, registry=default_registry())
    provider = registration.provider()
    target = tmp_path / "published"
    target.mkdir()
    with pytest.raises(ValueError) as caught:
        list(provider.acquire(cells, target_dir=target))
    message = str(caught.value)
    for text in (spec.provider_id, "role=mark", eth_symbol, str(DAY), eth.partition.relative_path):
        assert text in message
    assert reason in message
    assert caught.value.__cause__ is not None
    assert not list(target.iterdir())
    assert any("BTCUSDT" in url for url in calls)

    capability = spec.capability_id
    request = AdmissionRequest(
        demands={capability: cells},
        sources={capability: [spec.provider_id]},
        providers={spec.provider_id: registration},
        work_dir=tmp_path / "work",
        cache_dir=tmp_path / "cache",
        persist_manifest=True,
    )
    with pytest.raises(AdmissionError) as admitted:
        admit_capabilities(request)
    manifest_text = (request.work_dir / capability / "manifest.json").read_text()
    manifest = json.loads(manifest_text)
    scope = {
        "capability_id": capability,
        "day": DAY.isoformat(),
        "symbol": eth_symbol,
        "interval": 1,
    }
    assert manifest["archive_failure"] == {
        "code": code,
        "cell": scope,
        "partition": eth.partition.relative_path,
    }
    assert eth_symbol in str(admitted.value) and eth_symbol in manifest["error_reason"]
    assert "UNTRUSTED_ARCHIVE_MESSAGE" not in manifest_text + str(admitted.value)
    assert manifest["status"] == "failure" and manifest["revisions"] == []
    assert len(manifest["gaps"]) == 2 and scope in manifest["gaps"]
    assert not list(request.cache_dir.rglob("receipt.json"))


@pytest.mark.usefixtures("crypto_models")
@pytest.mark.parametrize(
    "role,factory",
    [("trade", perpetual_trade), ("mark", perpetual_mark), ("index", perpetual_index)],
)
@pytest.mark.parametrize("has_header", [True, False])
def test_price_exact_header_and_headerless_preserve_source_row(role, factory, has_header):
    archive = price_archive(role)
    if has_header:
        archive = replace(archive, payload=(PRICE_HEADER + "\n").encode() + archive.payload)
    fetch, _ = archive_fetch([archive])
    spec = factory(fetch=fetch)
    cell = CoverageCell(spec.capability_id, DAY, SYMBOL, 1)
    rows = spec.fetch(frozenset({cell}))
    first = decode_crypto_row(spec.capability_id, rows[0])
    assert len(rows) == 1440 and first.open == "10.00" and first.close == "11.00"
    assert first.source.locator.row == (2 if has_header else 1)


@pytest.mark.usefixtures("crypto_models")
@pytest.mark.parametrize(
    "role,factory",
    [("trade", perpetual_trade), ("mark", perpetual_mark), ("index", perpetual_index)],
)
@pytest.mark.parametrize("damage", ["swapped", "missing", "duplicate"])
def test_price_rejects_bad_checksummed_header_with_scope(role, factory, damage, tmp_path):
    archive = price_archive(role)
    header = PRICE_HEADER.split(",")
    if damage == "swapped":
        header[1], header[4] = header[4], header[1]
    elif damage == "missing":
        header.pop(1)
    else:
        header[1] = header[4]
    archive = replace(archive, payload=(",".join(header) + "\n").encode() + archive.payload)
    fetch, calls = archive_fetch([archive])
    spec = factory(fetch=fetch)
    cell = CoverageCell(spec.capability_id, DAY, SYMBOL, 1)
    provider = register_row_provider(spec, registry=default_registry()).provider()
    target = tmp_path / "revisions"
    target.mkdir()
    with pytest.raises(ValueError) as caught:
        list(provider.acquire(frozenset({cell}), target_dir=target))
    message = str(caught.value)
    for text in (
        spec.provider_id,
        f"role={role}",
        SYMBOL,
        str(DAY),
        archive.partition.relative_path,
        "row 1",
        "unsupported price header",
    ):
        assert text in message
    assert caught.value.__cause__ is not None
    assert len(calls) == 2 and not list(target.iterdir())


@pytest.mark.usefixtures("crypto_models")
@pytest.mark.parametrize("has_header,source_row", [(True, 2), (False, 1)])
def test_price_bad_data_reports_original_line(has_header, source_row):
    archive = price_archive()
    rows = archive.payload.splitlines()
    rows[0] = b"invalid,data"
    payload = b"\n".join(rows) + b"\n"
    if has_header:
        payload = (PRICE_HEADER + "\n").encode() + payload
    with pytest.raises(ValueError, match=rf"row {source_row}:"):
        parse_prices(replace(archive, payload=payload), SYMBOL, DAY, "trade")


@pytest.mark.usefixtures("crypto_models")
@pytest.mark.parametrize("damage", ["missing", "wrong_time"])
def test_funding_frozen_inventory_rejects_changed_archive(damage):
    archive = funding_archive()
    lines = archive.payload.splitlines()
    if damage == "missing":
        lines.pop()
    else:
        lines[-1] = lines[-1].replace(b"1735718400000", b"1735718400001")
    archive = replace(archive, payload=b"\n".join(lines) + b"\n")
    fetch, calls = archive_fetch([archive])
    spec = perpetual_funding(fetch=fetch, event_inventory={(SYMBOL, DAY): JAN1_SCHEDULE})
    cell = CoverageCell(spec.capability_id, DAY, SYMBOL)
    with pytest.raises(ValueError, match="funding inventory mismatch"):
        spec.fetch(frozenset({cell}))
    assert len(calls) == 2


@pytest.mark.usefixtures("crypto_models")
@pytest.mark.parametrize("role", ["trade", "funding"])
def test_falsey_injected_fetch_is_used_without_default_transport(role, monkeypatch):
    from importlib import import_module

    module = import_module("joseph_dal_binance_vision.perpetual")
    archive = price_archive() if role == "trade" else funding_archive()
    fetch, calls = archive_fetch([archive])

    class FalseyFetch:
        def __bool__(self):
            return False

        def __call__(self, url):
            return fetch(url)

    def denied(url):
        raise AssertionError(f"default downloader must not be called: {url}")

    monkeypatch.setattr(module, "_download", denied)
    injected = FalseyFetch()
    assert not injected
    if role == "trade":
        spec = perpetual_trade(fetch=injected)
        cell = CoverageCell(spec.capability_id, DAY, SYMBOL, 1)
        expected_count = 1440
    else:
        spec = perpetual_funding(fetch=injected, event_inventory={(SYMBOL, DAY): JAN1_SCHEDULE})
        cell = CoverageCell(spec.capability_id, DAY, SYMBOL)
        expected_count = 2
    rows = spec.fetch(frozenset({cell}))
    assert len(rows) == expected_count
    assert len(calls) == 2 and calls[0].endswith(".CHECKSUM")


@pytest.mark.usefixtures("crypto_models")
@pytest.mark.parametrize("hours", [(240, 240), (8, 8), (4, 8), (7777, 4)])
def test_funding_requires_matching_interval_for_every_event(hours):
    archive = funding_archive()
    payload = archive.payload.replace(b",8,", f",{hours[0]},".encode()).replace(
        b",4,-", f",{hours[1]},-".encode()
    )
    fetch, calls = archive_fetch([replace(archive, payload=payload)])
    spec = perpetual_funding(fetch=fetch, event_inventory={(SYMBOL, DAY): JAN1_SCHEDULE})
    cell = CoverageCell(spec.capability_id, DAY, SYMBOL)
    with pytest.raises(ValueError, match="funding inventory mismatch"):
        spec.fetch(frozenset({cell}))
    assert len(calls) == 2


@pytest.mark.usefixtures("crypto_models")
@pytest.mark.parametrize(
    "inventory",
    [
        JAN1_EVENTS_US,
        {},
        {JAN1_EVENTS_US[0]: None},
        {JAN1_EVENTS_US[0]: 0},
        {JAN1_EVENTS_US[0]: True},
        {JAN1_EVENTS_US[0]: "8"},
        {JAN1_EVENTS_US[1]: 4, JAN1_EVENTS_US[0]: 8},
        {JAN2_MS * 1000: 8},
    ],
)
def test_funding_insufficient_interval_evidence_fails_before_transport(inventory):
    fetch, calls = archive_fetch([funding_archive()])
    spec = perpetual_funding(fetch=fetch, event_inventory={(SYMBOL, DAY): inventory})
    cell = CoverageCell(spec.capability_id, DAY, SYMBOL)
    with pytest.raises(ValueError, match="invalid funding inventory"):
        spec.fetch(frozenset({cell}))
    assert calls == []


@pytest.mark.usefixtures("crypto_models")
@pytest.mark.parametrize("damage", ["value", "unit", "remove"])
def test_funding_rejects_interval_mutation_after_fetch(tmp_path, damage):
    fetch, _ = archive_fetch([funding_archive()])
    spec = perpetual_funding(fetch=fetch, event_inventory={(SYMBOL, DAY): JAN1_SCHEDULE})
    cell = CoverageCell(spec.capability_id, DAY, SYMBOL)

    def mutate(cells):
        rows = spec.fetch(cells)
        row = rows[1]
        if damage == "remove":
            row["evidence"].pop("expected_interval_hours", None)
        else:
            record = json.loads(row["record"])
            record["interval"][damage] = 240 if damage == "value" else "m"
            row["record"] = json.dumps(record)
        return rows

    registration = register_row_provider(replace(spec, fetch=mutate), registry=default_registry())
    with pytest.raises(ValueError, match="funding interval"):
        list(registration.provider().acquire(frozenset({cell}), target_dir=tmp_path))
    assert not list(tmp_path.iterdir())
