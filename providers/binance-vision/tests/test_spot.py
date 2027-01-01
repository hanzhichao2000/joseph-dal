"""Synthetic spot reconciliation and archive failure cases."""

import hashlib
import importlib
import io
import os
import zipfile
from datetime import UTC, date, datetime
from types import SimpleNamespace

import pytest
from joseph_dal_binance_vision.archive import Partition, load_archive
from joseph_dal_binance_vision.compare import compare_ccxt
from joseph_dal_binance_vision.spot import _partition, spot_minute, spot_trades, verify_day


def require_crypto():
    if os.environ.get("JOSEPH_TEST_LEGACY_API") == "1":
        pytest.importorskip("joseph_api.crypto_market")
    else:
        importlib.import_module("joseph_api.crypto_market")


def packed(name, payload, extra=None):
    output = io.BytesIO()
    with zipfile.ZipFile(output, "w") as archive:
        archive.writestr(name, payload)
        if extra is not None:
            archive.writestr(extra, b"extra")
    return output.getvalue()


def fixture(day):
    raw = "BTCUSDT"
    unit = "us" if day.year >= 2025 else "ms"
    scale = 1_000_000 if unit == "us" else 1000
    start = int(datetime(day.year, day.month, day.day, tzinfo=UTC).timestamp()) * scale
    minute = 60 * scale
    bars, trades = [], []
    for i in range(1440):
        t = start + i * minute
        bars.append(f"{t},2,2,2,2,1,{t + minute - 1},2,1,1,2,0\n")
        trades.append(f"{i + 1},2,1,2,{t},False,True\n")
    files = {}
    for dataset, rows in (("klines", bars), ("trades", trades)):
        part = _partition(raw, day, dataset)
        data = packed(part.member, "".join(rows))
        files[part.relative_path] = data
        files[part.relative_path + ".CHECKSUM"] = (
            hashlib.sha256(data).hexdigest() + "  " + part.relative_path.rsplit("/", 1)[-1]
        ).encode()

    def fetch(url):
        return files[url.split("/data/", 1)[1]]

    return files, fetch


def replace_archive(files, part, content):
    data = packed(part.member, content)
    files[part.relative_path] = data
    files[part.relative_path + ".CHECKSUM"] = (
        hashlib.sha256(data).hexdigest() + "  " + part.relative_path.rsplit("/", 1)[-1]
    ).encode()


@pytest.mark.parametrize("day", [date(2024, 12, 31), date(2025, 1, 1)])
def test_paired_full_day_and_clocks(day):
    require_crypto()
    _, fetch = fixture(day)
    bars, trades, digest, count = verify_day("BINANCE.SPOT:BTCUSDT", day, fetch)
    assert len(bars) == len(trades) == count == 1440
    assert trades[0].trade.trade_id == "1"
    assert trades[0].clocks.first_known is None
    assert bars[0].window.end_microseconds == bars[1].window.start.microseconds
    assert len(digest) == 64


def test_bad_route_rejected_before_fetch():
    def forbidden(_):
        raise AssertionError("network called")

    with pytest.raises(ValueError, match="unsupported spot"):
        verify_day("BTCUSDT", date(2025, 1, 1), forbidden)
    assert callable(spot_minute().fetch)


def test_missing_id_and_damaged_minute_fail():
    require_crypto()
    day = date(2025, 1, 1)
    files, fetch = fixture(day)
    part = _partition("BTCUSDT", day, "trades")
    with zipfile.ZipFile(io.BytesIO(files[part.relative_path])) as archive:
        content = archive.read(part.member).decode()
    replace_archive(files, part, content.replace("2,2,1,2,", "3,2,1,2,", 1))
    with pytest.raises(ValueError, match="duplicate or invalid trade ID"):
        verify_day("BINANCE.SPOT:BTCUSDT", day, fetch)
    files, fetch = fixture(day)
    part = _partition("BTCUSDT", day, "klines")
    with zipfile.ZipFile(io.BytesIO(files[part.relative_path])) as archive:
        content = archive.read(part.member).decode()
    replace_archive(files, part, content.replace(",2,2,2,2,1,", ",2,2,2,2,2,", 1))
    with pytest.raises(ValueError, match="base_volume mismatch"):
        verify_day("BINANCE.SPOT:BTCUSDT", day, fetch)


def test_archive_rejects_digest_members_and_unit():
    part = Partition("spot/daily/trades/BTCUSDT/a.zip", "a.csv", "us")
    data = packed("a.csv", "ok", extra="b.csv")

    def fetch(url):
        return (
            (hashlib.sha256(data).hexdigest() + "  a.zip").encode()
            if url.endswith("CHECKSUM")
            else data
        )

    with pytest.raises(ValueError, match="exactly"):
        load_archive(part, fetch)
    with pytest.raises(ValueError, match="timestamp unit"):
        load_archive(Partition(part.relative_path, part.member, "ns"), fetch)
    with pytest.raises(ValueError, match="checksum mismatch"):
        load_archive(part, lambda url: b"0" * 64 + b"  a.zip" if url.endswith("CHECKSUM") else data)


def comparison_bars(symbol="BTCUSDT"):
    start = int(datetime(2025, 1, 1, tzinfo=UTC).timestamp() * 1_000_000)
    return [
        SimpleNamespace(
            instrument=SimpleNamespace(symbol="BINANCE.SPOT:" + symbol),
            window=SimpleNamespace(
                start=SimpleNamespace(microseconds=start + i * 60_000_000),
                end_microseconds=start + (i + 1) * 60_000_000,
            ),
            interval=SimpleNamespace(microseconds=60_000_000),
            closed=True,
            open="2",
            high="2",
            low="2",
            close="2",
            base_volume="1",
        )
        for i in range(1440)
    ]


def test_rest_pagination_and_duplicate_boundary():
    day = date(2025, 1, 1)
    start = int(datetime(2025, 1, 1, tzinfo=UTC).timestamp() * 1000)
    bars = comparison_bars()

    class Exchange:
        def __init__(self):
            self.calls = []

        def fetch_ohlcv(self, symbol, timeframe, since, limit):
            self.calls.append((since, limit))
            return [[since + i * 60000, 2.0, 2.0, 2.0, 2.0, 1.0] for i in range(limit)]

    exchange = Exchange()
    result = compare_ccxt(exchange, "BTC/USDT", day, bars)
    assert result["rows"] == 1440
    assert result["page_sizes"] == [1000, 440]
    assert exchange.calls == [(start, 1000), (start + 1000 * 60000, 440)]

    class Duplicate(Exchange):
        def fetch_ohlcv(self, symbol, timeframe, since, limit):
            rows = super().fetch_ohlcv(symbol, timeframe, since, limit)
            if since != start:
                rows[0][0] -= 60000
            return rows

    with pytest.raises(ValueError, match="duplicate, gap"):
        compare_ccxt(Duplicate(), "BTC/USDT", day, bars)


@pytest.mark.parametrize(
    ("factory", "capability", "interval"),
    [(spot_minute, "crypto-spot-bar-minute", 1), (spot_trades, "crypto-spot-raw-trade", None)],
)
def test_single_sided_acquisition_rejected_without_any_transport(
    factory, capability, interval, monkeypatch
):
    require_crypto()
    from joseph_dal.coverage import CoverageCell

    def forbidden(url):
        raise AssertionError("single-sided acquisition attempted transport")

    monkeypatch.setattr("joseph_dal_binance_vision.spot._download", forbidden)
    monkeypatch.setattr("socket.create_connection", forbidden)
    spec = factory()
    cell = CoverageCell(capability, date(2025, 1, 1), "BINANCE.SPOT:BTCUSDT", interval)
    with pytest.raises(ValueError, match="host-dispatched paired evidence"):
        spec.fetch(frozenset({cell}))


def test_rest_transport_and_mismatch():
    bars = comparison_bars()

    class Failed:
        def fetch_ohlcv(self, *args, **kwargs):
            raise OSError("public REST unavailable")

    with pytest.raises(OSError, match="unavailable"):
        compare_ccxt(Failed(), "BTC/USDT", date(2025, 1, 1), bars)

    class Mismatch:
        def fetch_ohlcv(self, symbol, timeframe, since, limit):
            return [[since + i * 60000, 2, 2, 2, 2, 9] for i in range(limit)]

    with pytest.raises(ValueError, match="OHLCV mismatch"):
        compare_ccxt(Mismatch(), "BTC/USDT", date(2025, 1, 1), bars)


@pytest.mark.parametrize("damage", ["symbol", "time", "end", "closed"])
def test_rest_rejects_misidentified_or_misaligned_bars_before_transport(damage):
    bars = comparison_bars()
    if damage == "symbol":
        bars[0].instrument.symbol = "BINANCE.SPOT:ETHUSDT"
    elif damage == "time":
        bars[0].window.start.microseconds += 1
    elif damage == "end":
        bars[0].window.end_microseconds += 1
    else:
        bars[0].closed = False

    class NoNetwork:
        def fetch_ohlcv(self, *args, **kwargs):
            raise AssertionError("network called")

    with pytest.raises(ValueError, match="instrument or minute window mismatch"):
        compare_ccxt(NoNetwork(), "BTC/USDT", date(2025, 1, 1), bars)


def test_explicit_pair_fetch_returns_both_roles_with_matching_digests():
    require_crypto()
    from joseph_dal_binance_vision.spot import fetch_paired_spot

    from joseph_dal.coverage import CoverageCell
    from joseph_dal.crypto_history import decode_crypto_row

    day = date(2025, 1, 1)
    files, fetch = fixture(day)
    calls = []

    def tracked(url):
        calls.append(url)
        return fetch(url)

    minute = CoverageCell("crypto-spot-bar-minute", day, "BINANCE.SPOT:BTCUSDT", 1)
    trade = CoverageCell("crypto-spot-raw-trade", day, "BINANCE.SPOT:BTCUSDT")
    bars, executions = fetch_paired_spot(frozenset({minute}), frozenset({trade}), fetch=tracked)
    assert len(bars) == len(executions) == 1440
    bar = decode_crypto_row(minute.capability_id, bars[0])
    execution = decode_crypto_row(trade.capability_id, executions[0])
    assert bars[0]["evidence"]["companion_source_revision"] == execution.source.source_revision
    assert executions[0]["evidence"]["companion_source_revision"] == bar.source.source_revision
    assert len(calls) == 4 and all("BTCUSDT" in url and "2025-01-01" in url for url in calls)
    part = _partition("BTCUSDT", day, "trades")
    files[part.relative_path + ".CHECKSUM"] = b"invalid"
    with pytest.raises(ValueError, match="sidecar"):
        fetch_paired_spot(frozenset({minute}), frozenset({trade}), fetch=tracked)


def test_explicit_pair_rejects_mismatched_scopes_before_transport():
    from joseph_dal_binance_vision.spot import fetch_paired_spot

    from joseph_dal.coverage import CoverageCell

    def forbidden(url):
        raise AssertionError("invalid pair attempted transport")

    day = date(2025, 1, 1)
    minute = CoverageCell("crypto-spot-bar-minute", day, "BINANCE.SPOT:BTCUSDT", 1)
    trade = CoverageCell("crypto-spot-raw-trade", day, "BINANCE.SPOT:ETHUSDT")
    with pytest.raises(ValueError, match="same symbols"):
        fetch_paired_spot(frozenset({minute}), frozenset({trade}), fetch=forbidden)
    with pytest.raises(ValueError, match="both nonempty"):
        fetch_paired_spot(frozenset({minute}), frozenset(), fetch=forbidden)


def test_both_specs_share_default_or_explicit_pair_callback():
    from functools import partial

    from joseph_dal_binance_vision.spot import fetch_paired_spot

    assert spot_minute().fetch_pair is spot_trades().fetch_pair is fetch_paired_spot
    paired = partial(fetch_paired_spot, fetch=lambda url: b"")
    minute, trade = spot_minute(fetch_pair=paired), spot_trades(fetch_pair=paired)
    assert minute.fetch_pair is trade.fetch_pair is paired
    assert minute.source.endswith(":mapping-v2:spot-utc-v1")
    assert trade.source.endswith(":mapping-v2:spot-utc-v1")
    assert (
        minute.pair_source_identity
        == trade.pair_source_identity
        == "binance-vision:spot-pair-v2:spot-utc-v1"
    )


def test_host_acquires_explicit_pair_through_shared_callback(tmp_path):
    require_crypto()
    from functools import partial

    from joseph_dal_binance_vision.spot import fetch_paired_spot

    from joseph_dal.coverage import CoverageCell
    from joseph_dal.crypto_history import acquire_crypto_spot_pair
    from joseph_dal.row_registration import register_row_provider
    from joseph_dal.schemas import default_registry

    day = date(2025, 1, 1)
    _, fetch = fixture(day)
    callback = partial(fetch_paired_spot, fetch=fetch)
    schema = default_registry()
    minute_reg = register_row_provider(spot_minute(fetch_pair=callback), registry=schema)
    trade_reg = register_row_provider(spot_trades(fetch_pair=callback), registry=schema)
    minute = CoverageCell("crypto-spot-bar-minute", day, "BINANCE.SPOT:BTCUSDT", 1)
    trade = CoverageCell("crypto-spot-raw-trade", day, "BINANCE.SPOT:BTCUSDT")
    minute_path, trade_path = acquire_crypto_spot_pair(
        minute_reg, trade_reg, minute_demand={minute}, trade_demand={trade}, target_dir=tmp_path
    )
    assert (minute_path / "receipt.json").is_file()
    assert (trade_path / "receipt.json").is_file()


def test_equal_time_executions_keep_source_order_with_descending_ids():
    require_crypto()
    day = date(2025, 1, 1)
    files, fetch = fixture(day)
    trade_part = _partition("BTCUSDT", day, "trades")
    with zipfile.ZipFile(io.BytesIO(files[trade_part.relative_path])) as archive:
        lines = archive.read(trade_part.member).decode().splitlines()
    first = lines[0].split(",")
    first[0] = "2"
    second = first.copy()
    second[0] = "1"
    second[5] = "True"
    shifted = []
    for line in lines[1:]:
        fields = line.split(",")
        fields[0] = str(int(fields[0]) + 1)
        shifted.append(",".join(fields))
    replace_archive(
        files, trade_part, "\n".join([",".join(first), ",".join(second), *shifted]) + "\n"
    )
    bar_part = _partition("BTCUSDT", day, "klines")
    with zipfile.ZipFile(io.BytesIO(files[bar_part.relative_path])) as archive:
        bars = archive.read(bar_part.member).decode().splitlines()
    fields = bars[0].split(",")
    fields[5], fields[7], fields[8] = "2", "4", "2"
    bars[0] = ",".join(fields)
    replace_archive(files, bar_part, "\n".join(bars) + "\n")
    _, trades, _, _ = verify_day("BINANCE.SPOT:BTCUSDT", day, fetch)
    assert [t.trade.trade_id for t in trades[:2]] == ["2", "1"]
    assert [t.trade.aggressor.value for t in trades[:2]] == ["BUY", "SELL"]
    assert trades[0].trade.trade_time == trades[1].trade.trade_time


def test_missing_trade_id_is_diagnosed():
    require_crypto()
    day = date(2025, 1, 1)
    files, fetch = fixture(day)
    part = _partition("BTCUSDT", day, "trades")
    with zipfile.ZipFile(io.BytesIO(files[part.relative_path])) as archive:
        lines = archive.read(part.member).decode().splitlines()
    replace_archive(files, part, "\n".join([lines[0], *lines[2:]]) + "\n")
    with pytest.raises(ValueError, match="missing trade ID 2"):
        verify_day("BINANCE.SPOT:BTCUSDT", day, fetch)


def test_trade_defects_count_first_locations_and_never_deliver():
    require_crypto()
    day = date(2025, 1, 1)
    files, fetch = fixture(day)
    part = _partition("BTCUSDT", day, "trades")
    with zipfile.ZipFile(io.BytesIO(files[part.relative_path])) as archive:
        lines = archive.read(part.member).decode().splitlines()
    for index in (2, 4):
        fields = lines[index].split(",")
        fields[1] = "oops"
        lines[index] = ",".join(fields)
    fields = lines[3].split(",")
    fields[0] = "2"
    lines[3] = ",".join(fields)
    fields = lines[5].split(",")
    fields[0] = "oops"
    lines[5] = ",".join(fields)
    replace_archive(files, part, "\n".join(lines) + "\n")
    delivered = []
    with pytest.raises(ValueError) as failure:
        verify_day(
            "BINANCE.SPOT:BTCUSDT", day, fetch, trade_sink=lambda *row: delivered.append(row)
        )
    message = str(failure.value)
    assert "BINANCE.SPOT:BTCUSDT 2025-01-01" in message
    assert f"{part.relative_path}:row 3" in message
    assert "invalid price: count=2" in message
    assert f"duplicate or invalid trade ID: count=1, first={part.relative_path}:row 4" in message
    assert f"invalid trade ID: count=1, first={part.relative_path}:row 6" in message
    assert "missing trade ID count unknown" in message
    assert "scan complete, complete rows=1440" in message
    assert not delivered


def test_unparseable_csv_reports_partial_scan_and_no_delivery():
    require_crypto()
    day = date(2025, 1, 1)
    files, fetch = fixture(day)
    part = _partition("BTCUSDT", day, "trades")
    content = b'1,2,1,2,1735689600000000,False,True\n2,"broken\n'
    replace_archive(files, part, content)
    delivered = []
    with pytest.raises(ValueError) as failure:
        verify_day(
            "BINANCE.SPOT:BTCUSDT", day, fetch, trade_sink=lambda *row: delivered.append(row)
        )
    message = str(failure.value)
    assert part.relative_path in message
    assert "scan incomplete; counts are lower bounds" in message
    assert "scan stopped after 1 complete rows" in message
    assert not delivered


@pytest.mark.parametrize("dataset", ["klines", "trades"])
@pytest.mark.parametrize("damage", ["sidecar", "checksum", "zip"])
def test_archive_failures_name_scope_and_unscanned_partition(dataset, damage):
    require_crypto()
    day = date(2025, 1, 1)
    files, fetch = fixture(day)
    part = _partition("BTCUSDT", day, dataset)
    if damage == "sidecar":
        files[part.relative_path + ".CHECKSUM"] = b"invalid"
    elif damage == "checksum":
        files[part.relative_path + ".CHECKSUM"] = (
            "0" * 64 + "  " + part.relative_path.rsplit("/", 1)[-1]
        ).encode()
    else:
        files[part.relative_path] = b"not a zip"
        files[part.relative_path + ".CHECKSUM"] = (
            hashlib.sha256(b"not a zip").hexdigest() + "  " + part.relative_path.rsplit("/", 1)[-1]
        ).encode()
    with pytest.raises(ValueError) as failure:
        verify_day("BINANCE.SPOT:BTCUSDT", day, fetch)
    message = str(failure.value)
    assert "BINANCE.SPOT:BTCUSDT 2025-01-01" in message
    assert part.relative_path in message
    assert "archive scan not started; counts unavailable" in message


def test_plugin_pair_repeat_correction_and_independent_offline_pins(tmp_path, monkeypatch):
    require_crypto()
    from functools import partial

    from joseph_dal_binance_vision.spot import fetch_paired_spot

    from joseph_dal import AdmissionRequest, admit_capabilities
    from joseph_dal.coverage import CoverageCell
    from joseph_dal.crypto_history import acquire_crypto_spot_pair, decode_crypto_row
    from joseph_dal.row_registration import register_row_provider
    from joseph_dal.schemas import default_registry
    from joseph_dal.verify import admit_receipt_file

    day = date(2025, 1, 1)
    files, fetch = fixture(day)
    calls = []

    def tracked(url):
        calls.append(url)
        return fetch(url)

    callback = partial(fetch_paired_spot, fetch=tracked)
    registry = default_registry()
    minute_reg = register_row_provider(spot_minute(fetch_pair=callback), registry=registry)
    trade_reg = register_row_provider(spot_trades(fetch_pair=callback), registry=registry)
    minute = CoverageCell("crypto-spot-bar-minute", day, "BINANCE.SPOT:BTCUSDT", 1)
    trade = CoverageCell("crypto-spot-raw-trade", day, "BINANCE.SPOT:BTCUSDT")
    target = tmp_path / "revisions"

    def acquire():
        return acquire_crypto_spot_pair(
            minute_reg, trade_reg, minute_demand={minute}, trade_demand={trade}, target_dir=target
        )

    roots = acquire()
    old_records = [admit_receipt_file(root, "receipt.json").record for root in roots]
    expected = []
    for index, record in enumerate(old_records):
        pin = tmp_path / f"expected-{index}.json"
        pin.write_text(record.to_json())
        expected.append(pin)
    assert acquire() == roots
    assert [admit_receipt_file(root, "receipt.json").record for root in roots] == old_records
    assert len(calls) == 8

    for dataset in ("trades", "klines"):
        part = _partition("BTCUSDT", day, dataset)
        with zipfile.ZipFile(io.BytesIO(files[part.relative_path])) as archive:
            lines = archive.read(part.member).decode().splitlines()
        first = lines[0].split(",")
        if dataset == "trades":
            first[1], first[3] = "3", "3"
        else:
            first[1:5] = ["3"] * 4
            first[7], first[10] = "3", "3"
        lines[0] = ",".join(first)
        replace_archive(files, part, "\n".join(lines) + "\n")
    revised = acquire()
    assert revised != roots
    assert all(
        admit_receipt_file(root, "receipt.json").record != old
        for root, old in zip(revised, old_records, strict=True)
    )
    before = sorted(target.iterdir())
    part = _partition("BTCUSDT", day, "trades")
    files[part.relative_path + ".CHECKSUM"] = b"bad"
    with pytest.raises(ValueError, match="checksum"):
        acquire()
    assert sorted(target.iterdir()) == before

    def forbidden(*args, **kwargs):
        raise AssertionError("offline replay attempted live transport")

    monkeypatch.setattr("socket.create_connection", forbidden)
    monkeypatch.setattr("joseph_dal_binance_vision.spot._download", forbidden)
    for cell, reg, root, pin, old in zip(
        (minute, trade), (minute_reg, trade_reg), roots, expected, old_records, strict=True
    ):
        request = AdmissionRequest(
            demands={cell.capability_id: {cell}},
            sources={cell.capability_id: [reg.provider_id]},
            providers={reg.provider_id: reg},
            revisions={cell.capability_id: [root]},
            expected_records={cell.capability_id: pin},
            read_policy="strict_local",
            work_dir=tmp_path / "offline-work",
        )
        result = admit_capabilities(request).capability(cell.capability_id)
        events = list(result.iter_events())
        assert len(events) == 1440
        assert result.result.revisions[0].revision.record == old
        record = decode_crypto_row(cell.capability_id, events[0][1])
        assert (record.open if cell == minute else record.trade.price) == "2"


def test_partial_scan_keeps_prior_counts_as_lower_bounds():
    require_crypto()
    day = date(2025, 1, 1)
    files, fetch = fixture(day)
    part = _partition("BTCUSDT", day, "trades")
    replace_archive(files, part, b'1,oops,1,2,1735689600000000,False,True\n2,"broken\n')
    with pytest.raises(ValueError) as failure:
        verify_day("BINANCE.SPOT:BTCUSDT", day, fetch)
    message = str(failure.value)
    assert f"invalid price: count=1, first={part.relative_path}:row 1" in message
    assert "scan incomplete; counts are lower bounds" in message
    assert "scan stopped after 1 complete rows" in message


def test_invalid_timestamps_and_flags_are_counted_by_category():
    require_crypto()
    day = date(2025, 1, 1)
    files, fetch = fixture(day)
    part = _partition("BTCUSDT", day, "trades")
    with zipfile.ZipFile(io.BytesIO(files[part.relative_path])) as archive:
        lines = archive.read(part.member).decode().splitlines()
    for index in (2, 4):
        fields = lines[index].split(",")
        fields[4] = "not-a-time"
        lines[index] = ",".join(fields)
    fields = lines[5].split(",")
    fields[5] = "unknown"
    lines[5] = ",".join(fields)
    fields = lines[6].split(",")
    fields[4] = "1735776000000000"
    lines[6] = ",".join(fields)
    replace_archive(files, part, "\n".join(lines) + "\n")
    with pytest.raises(ValueError) as failure:
        verify_day("BINANCE.SPOT:BTCUSDT", day, fetch)
    message = str(failure.value)
    assert f"invalid timestamp: count=2, first={part.relative_path}:row 3" in message
    assert f"invalid trade flags: count=1, first={part.relative_path}:row 6" in message
    assert f"timestamp outside day: count=1, first={part.relative_path}:row 7" in message
    assert "event time inversion: count=" in message


def test_reconciliation_mismatch_does_not_emit_trade_sink():
    require_crypto()
    day = date(2025, 1, 1)
    files, fetch = fixture(day)
    part = _partition("BTCUSDT", day, "klines")
    with zipfile.ZipFile(io.BytesIO(files[part.relative_path])) as archive:
        content = archive.read(part.member).decode()
    replace_archive(files, part, content.replace(",2,2,2,2,1,", ",2,2,2,2,2,", 1))
    delivered = []
    with pytest.raises(ValueError, match="base_volume mismatch"):
        verify_day(
            "BINANCE.SPOT:BTCUSDT", day, fetch, trade_sink=lambda *row: delivered.append(row)
        )
    assert not delivered


def high_precision_fixture():
    day = date(2025, 1, 1)
    files, fetch = fixture(day)
    part = _partition("BTCUSDT", day, "trades")
    with zipfile.ZipFile(io.BytesIO(files[part.relative_path])) as archive:
        lines = archive.read(part.member).decode().splitlines()
    fields = lines[0].split(",")
    huge = "1" + "0" * 59
    tiny = "0." + "0" * 59 + "1"
    exact = huge + "." + "0" * 59 + "1"
    first = ["2", "1", huge, huge, fields[4], "False", "True"]
    second = ["1", "1", tiny, tiny, fields[4], "False", "True"]
    shifted = []
    for line in lines[1:]:
        values = line.split(",")
        values[0] = str(int(values[0]) + 1)
        shifted.append(",".join(values))
    replace_archive(files, part, "\n".join([",".join(first), ",".join(second), *shifted]) + "\n")
    part = _partition("BTCUSDT", day, "klines")
    with zipfile.ZipFile(io.BytesIO(files[part.relative_path])) as archive:
        bars = archive.read(part.member).decode().splitlines()
    first_bar = bars[0].split(",")
    first_bar[1:5] = ["1"] * 4
    for index in (5, 7, 9, 10):
        first_bar[index] = exact
    first_bar[8] = "2"
    bars[0] = ",".join(first_bar)
    replace_archive(files, part, "\n".join(bars) + "\n")
    return files, fetch, huge, exact


@pytest.mark.parametrize(
    "column,field",
    [
        (5, "base_volume"),
        (7, "quote_volume"),
        (9, "taker_buy_base_volume"),
        (10, "taker_buy_quote_volume"),
    ],
)
def test_exact_accumulation_rejects_loss_of_tiny_amount(column, field):
    require_crypto()
    day = date(2025, 1, 1)
    files, fetch, huge, exact = high_precision_fixture()
    bars, records, _, count = verify_day("BINANCE.SPOT:BTCUSDT", day, fetch)
    assert count == 1441 and getattr(bars[0], field) == exact
    assert [record.trade.trade_id for record in records[:2]] == ["2", "1"]
    part = _partition("BTCUSDT", day, "klines")
    with zipfile.ZipFile(io.BytesIO(files[part.relative_path])) as archive:
        lines = archive.read(part.member).decode().splitlines()
    fields = lines[0].split(",")
    fields[column] = huge
    if column == 5:
        fields[9] = huge
    elif column == 7:
        fields[10] = huge
    lines[0] = ",".join(fields)
    replace_archive(files, part, "\n".join(lines) + "\n")
    with pytest.raises(ValueError, match=field):
        verify_day("BINANCE.SPOT:BTCUSDT", day, fetch, collect_trades=False)


@pytest.mark.parametrize("collect", [False, True])
def test_source_decimal_grammar_is_identical_on_both_paths(collect):
    require_crypto()
    day = date(2025, 1, 1)
    files, fetch = fixture(day)
    part = _partition("BTCUSDT", day, "trades")
    with zipfile.ZipFile(io.BytesIO(files[part.relative_path])) as archive:
        content = archive.read(part.member).decode()
    replace_archive(files, part, content.replace("1,2,1,2,", "1,2e0,1,2,", 1))
    with pytest.raises(ValueError, match="invalid price"):
        verify_day("BINANCE.SPOT:BTCUSDT", day, fetch, collect_trades=collect)


def test_false_valued_injected_fetch_is_never_replaced(monkeypatch):
    require_crypto()
    from joseph_dal_binance_vision.spot import fetch_paired_spot

    from joseph_dal.coverage import CoverageCell

    day = date(2025, 1, 1)
    _, fetch = fixture(day)

    class FalseFetch:
        def __bool__(self):
            return False

        def __call__(self, url):
            return fetch(url)

    def forbidden(*args, **kwargs):
        raise AssertionError("default downloader called")

    monkeypatch.setattr("joseph_dal_binance_vision.spot._download", forbidden)
    minute = CoverageCell("crypto-spot-bar-minute", day, "BINANCE.SPOT:BTCUSDT", 1)
    trade = CoverageCell("crypto-spot-raw-trade", day, "BINANCE.SPOT:BTCUSDT")
    bars, trades = fetch_paired_spot(frozenset({minute}), frozenset({trade}), fetch=FalseFetch())
    assert len(bars) == len(trades) == 1440


def test_rest_rejects_page_larger_than_requested():
    class Overfull:
        def fetch_ohlcv(self, symbol, timeframe, since, limit):
            return [[since + i * 60000, 2, 2, 2, 2, 1] for i in range(limit + 1)]

    with pytest.raises(ValueError, match="above requested limit"):
        compare_ccxt(Overfull(), "BTC/USDT", date(2025, 1, 1), comparison_bars())


def test_ccxt_check_reports_both_archive_digests(monkeypatch, capsys):
    import json
    import sys
    from types import ModuleType

    from joseph_dal_binance_vision import ccxt_check

    class Exchange:
        def __init__(self, options):
            self.urls = {"api": {"public": ""}}
            self.session = SimpleNamespace(trust_env=True)

        def fetch_ohlcv(self, *args, **kwargs):
            return []

    fake = ModuleType("ccxt")
    fake.__version__ = "test"
    fake.binance = Exchange
    monkeypatch.setitem(sys.modules, "ccxt", fake)
    monkeypatch.setattr(sys, "argv", ["ccxt_check", "BTCUSDT", "2025-01-01"])
    bars = [SimpleNamespace(source=SimpleNamespace(source_revision="a" * 64))]
    monkeypatch.setattr(ccxt_check, "verify_day", lambda *a, **kw: (bars, [], "b" * 64, 1))
    monkeypatch.setattr(ccxt_check, "compare_ccxt", lambda *a: {"page_sizes": [1000, 440]})
    ccxt_check.main()
    output = [json.loads(line) for line in capsys.readouterr().out.splitlines()]
    assert output[1]["kline_zip_sha256"] == "a" * 64
    assert output[1]["trade_zip_sha256"] == "b" * 64
    assert output[2]["page_sizes"] == [1000, 440]


def test_multiple_missing_ids_have_count_and_nearby_source_row():
    require_crypto()
    day = date(2025, 1, 1)
    files, fetch = fixture(day)
    part = _partition("BTCUSDT", day, "trades")
    with zipfile.ZipFile(io.BytesIO(files[part.relative_path])) as archive:
        lines = archive.read(part.member).decode().splitlines()
    replace_archive(files, part, "\n".join([lines[0], *lines[3:]]) + "\n")
    with pytest.raises(ValueError) as failure:
        verify_day("BINANCE.SPOT:BTCUSDT", day, fetch)
    message = str(failure.value)
    assert (
        f"missing trade ID 2: count=2, first={part.relative_path}:row 2 (next present ID 4)"
        in message
    )


def test_paired_callback_reconciles_exact_high_precision_values():
    require_crypto()
    from joseph_dal_binance_vision.spot import fetch_paired_spot

    from joseph_dal.coverage import CoverageCell
    from joseph_dal.crypto_history import decode_crypto_row

    day = date(2025, 1, 1)
    _, fetch, _, exact = high_precision_fixture()
    minute = CoverageCell("crypto-spot-bar-minute", day, "BINANCE.SPOT:BTCUSDT", 1)
    trade = CoverageCell("crypto-spot-raw-trade", day, "BINANCE.SPOT:BTCUSDT")
    bars, trades = fetch_paired_spot(frozenset({minute}), frozenset({trade}), fetch=fetch)
    assert len(trades) == 1441
    assert decode_crypto_row(minute.capability_id, bars[0]).base_volume == exact


def test_corrupt_compressed_member_reports_unscanned_scope():
    require_crypto()
    import struct

    day = date(2025, 1, 1)
    files, fetch = fixture(day)
    part = _partition("BTCUSDT", day, "trades")
    output = io.BytesIO()
    with zipfile.ZipFile(output, "w", compression=zipfile.ZIP_DEFLATED) as archive:
        archive.writestr(part.member, b"hello" * 100)
    damaged = bytearray(output.getvalue())
    name_length, extra_length = struct.unpack_from("<HH", damaged, 26)
    compressed_offset = 30 + name_length + extra_length
    damaged[compressed_offset] ^= 0xFF
    files[part.relative_path] = bytes(damaged)
    files[part.relative_path + ".CHECKSUM"] = (
        hashlib.sha256(damaged).hexdigest() + "  " + part.relative_path.rsplit("/", 1)[-1]
    ).encode()
    with pytest.raises(ValueError) as failure:
        verify_day("BINANCE.SPOT:BTCUSDT", day, fetch)
    message = str(failure.value)
    assert part.relative_path in message
    assert "archive scan not started; counts unavailable" in message


@pytest.mark.parametrize(
    ("dataset", "column", "value", "diagnostic"),
    [
        ("klines", 0, "1_735689600000000", "invalid integer"),
        ("klines", 6, " 1735689659999999", "invalid integer"),
        ("klines", 8, "0_1", "invalid integer"),
        ("klines", 8, "１", "invalid integer"),
        ("klines", 11, "garbage", "invalid decimal"),
        ("trades", 0, "+1", "invalid trade ID"),
        ("trades", 0, "１", "invalid trade ID"),
        ("trades", 4, "1_735689600000000", "invalid timestamp"),
    ],
)
def test_spot_rejects_malformed_number_text(dataset, column, value, diagnostic):
    require_crypto()
    day = date(2025, 1, 1)
    files, fetch = fixture(day)
    part = _partition("BTCUSDT", day, dataset)
    with zipfile.ZipFile(io.BytesIO(files[part.relative_path])) as archive:
        lines = archive.read(part.member).decode().splitlines()
    first = lines[0].split(",")
    first[column] = value
    lines[0] = ",".join(first)
    replace_archive(files, part, "\n".join(lines) + "\n")
    with pytest.raises(ValueError, match=diagnostic):
        verify_day("BINANCE.SPOT:BTCUSDT", day, fetch)


@pytest.mark.parametrize("fail_at", [None, 1, 2])
def test_archive_reports_each_transport_attempt(fail_at):
    from joseph_dal.counters import source_counter_scope

    day = date(2025, 1, 1)
    _, fetch = fixture(day)
    part = _partition("BTCUSDT", day, "klines")
    calls = []

    def tracked(url):
        calls.append(url)
        if len(calls) == fail_at:
            raise TimeoutError
        return fetch(url)

    with source_counter_scope() as sink:
        sink.begin_dispatch()
        if fail_at is None:
            load_archive(part, tracked)
        else:
            with pytest.raises(ValueError, match="archive fetch failed"):
                load_archive(part, tracked)
        sink.end_dispatch()
    summary = sink.summary()
    attempts = fail_at or 2
    assert summary["measured"]
    assert summary["initial"] == summary["attempts"] == len(calls) == attempts
    assert summary["by_outcome"] == {
        "ok": attempts - int(bool(fail_at)),
        "failed": int(bool(fail_at)),
    }
    assert summary["by_endpoint"] == (
        {"archive-checksum": 1} if fail_at == 1 else {"archive-checksum": 1, "archive-zip": 1}
    )
    assert summary["batch_sizes"] == {"min": 1, "max": 1, "sum": attempts}


@pytest.mark.parametrize("role,timeout", [("spot", 60), ("perpetual", 30)])
def test_default_archive_transport_sends_once_and_rejects_redirects(role, timeout, monkeypatch):
    from email.message import Message
    from urllib.request import HTTPSHandler
    from urllib.response import addinfourl

    from joseph_dal.counters import source_counter_scope

    module = importlib.import_module(f"joseph_dal_binance_vision.{role}")
    day = date(2025, 1, 1)
    part = _partition("BTCUSDT", day, "klines")
    calls = []

    def send(self, request):
        calls.append((request.full_url, request.timeout))
        headers = Message()
        headers["Location"] = "https://example.invalid/redirect"
        result = addinfourl(io.BytesIO(), headers, request.full_url, 302)
        result.msg = "Found"
        return result

    monkeypatch.setattr(HTTPSHandler, "https_open", send)
    with source_counter_scope() as sink, pytest.raises(ValueError, match="archive fetch failed"):
        load_archive(part, module._download)
    assert calls == [
        ("https://data.binance.vision/data/" + part.relative_path + ".CHECKSUM", timeout)
    ]
    assert sink.attempts == sink.failed == 1


def test_rest_reports_each_page_including_failure():
    from joseph_dal.counters import source_counter_scope

    class Exchange:
        def fetch_ohlcv(self, symbol, timeframe, since, limit):
            if limit != 1000:
                raise TimeoutError
            return [[since + i * 60000, 2, 2, 2, 2, 1] for i in range(limit)]

    with source_counter_scope() as sink, pytest.raises(TimeoutError):
        compare_ccxt(Exchange(), "BTC/USDT", date(2025, 1, 1), comparison_bars())
    assert sink.initial == sink.pages == sink.failed == sink.ok == 1
    assert sink.by_endpoint == {"spot-ohlcv": 2}
    assert sink.batch_sum == 1440
