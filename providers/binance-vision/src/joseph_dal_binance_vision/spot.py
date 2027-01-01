"""Verified, paired daily spot klines and individual trades."""

from __future__ import annotations

import csv
import io
import re
import zlib
from collections.abc import Callable
from dataclasses import dataclass, field
from datetime import UTC, date, datetime
from decimal import Decimal, Inexact, InvalidOperation, localcontext
from functools import partial
from typing import TYPE_CHECKING, Any
from urllib.request import urlopen

from joseph_dal.coverage import CoverageCell
from joseph_dal.crypto_history import crypto_row_cell_key
from joseph_dal.row_provider import CryptoArchiveBinding, RowProviderSpec

from .archive import Partition, VerifiedArchive, load_archive

if TYPE_CHECKING:
    from joseph_api import CryptoInstrument
    from joseph_api.crypto_evidence import EpochTimestamp, SourceEvidence
    from joseph_api.crypto_market import SpotClosedMinute, TradeDelivery

SPOT_MINUTE = "crypto-spot-bar-minute"
SPOT_TRADES = "crypto-spot-raw-trade"


def _download(url: str) -> bytes:
    with urlopen(url, timeout=60) as response:
        return response.read()


def _instrument(symbol: str) -> CryptoInstrument:
    if symbol not in {"BINANCE.SPOT:BTCUSDT", "BINANCE.SPOT:ETHUSDT"}:
        raise ValueError(f"unsupported spot route: {symbol!r}")
    try:
        from joseph_api import CryptoBaseAsset, CryptoInstrument, CryptoProduct, Currency
    except ImportError as exc:
        raise RuntimeError("spot history requires the Joseph API crypto market records") from exc
    base = symbol.split(":")[1][:-4]
    return CryptoInstrument.create(
        product=CryptoProduct.SPOT,
        exchange_symbol=base + "USDT",
        base_asset=CryptoBaseAsset(base),
        quote_asset=Currency.USDT,
    )


def _partition(raw: str, day: date, dataset: str) -> Partition:
    unit = "us" if day >= date(2025, 1, 1) else "ms"
    prefix = f"spot/daily/{dataset}/{raw}/"
    name = f"{raw}-{dataset}-{day.isoformat()}"
    if dataset == "klines":
        prefix += "1m/"
        name = f"{raw}-1m-{day.isoformat()}"
    return Partition(prefix + name + ".zip", name + ".csv", unit)


class ArchiveScanError(ValueError):
    """CSV decoding stopped after the reported number of complete records."""

    def __init__(self, path: str, scanned: int, reason: Exception) -> None:
        self.scanned = scanned
        super().__init__(f"{path}: CSV scan stopped after {scanned} complete rows: {reason}")


def _rows(archive: VerifiedArchive):
    scanned = 0
    try:
        reader = csv.reader(
            io.TextIOWrapper(io.BytesIO(archive.payload), encoding="utf-8", newline=""),
            strict=True,
        )
        for scanned, row in enumerate(reader, 1):
            yield scanned, row
    except (UnicodeError, csv.Error) as exc:
        raise ArchiveScanError(archive.partition.relative_path, scanned, exc) from exc


@dataclass
class _TradeDiagnostics:
    path: str
    counts: dict[str, int] = field(default_factory=dict)
    first: dict[str, str] = field(default_factory=dict)
    scanned: int = 0
    invalid_ids: int = 0

    def add(self, kind: str, location: str, count: int = 1) -> None:
        self.counts[kind] = self.counts.get(kind, 0) + count
        self.first.setdefault(kind, location)

    def describe(self, *, complete: bool) -> str:
        state = "complete" if complete else "incomplete; counts are lower bounds"
        parts = [
            f"{kind}: count={count}, first={self.first[kind]}"
            for kind, count in self.counts.items()
        ]
        if self.invalid_ids:
            parts.append("missing trade ID count unknown because some IDs could not be parsed")
        details = "; ".join(parts) if parts else "no row defects observed"
        return f"{self.path}: scan {state}, complete rows={self.scanned}; {details}"


def _source(archive: VerifiedArchive, row: int, dataset: str) -> SourceEvidence:
    from joseph_api.crypto_evidence import ArchiveLocator, SourceEvidence

    return SourceEvidence(
        source="binance-vision",
        dataset=dataset,
        source_revision=archive.sha256,
        locator=ArchiveLocator(
            partition=archive.partition.relative_path, file_sha256=archive.sha256, row=row
        ),
    )


def _stamp(value: str, unit: str) -> EpochTimestamp:
    from joseph_api.crypto_evidence import EpochTimestamp

    return EpochTimestamp(value=int(value), unit=unit)


def _decimal(text: str) -> Decimal:
    if len(text) > 64:
        raise ValueError("decimal text exceeds supported precision")
    if re.fullmatch(r"[+-]?[0-9]+(?:\.[0-9]+)?", text) is None:
        raise ValueError("invalid decimal text")
    value = Decimal(text)
    if not value.is_finite() or value < 0:
        raise ValueError("invalid decimal")
    return value


def verify_day(
    symbol: str,
    day: date,
    fetch: Callable[[str], bytes],
    *,
    collect_trades: bool = True,
    trade_sink: Callable[[TradeDelivery, str], None] | None = None,
) -> tuple[list[SpotClosedMinute], list[TradeDelivery], str, int]:
    """Validate the complete pair before returning either series."""
    instrument = _instrument(symbol)
    from joseph_api.crypto_evidence import ObservationClocks, SourceInterval, UtcWindow
    from joseph_api.crypto_market import (
        RawCryptoTrade,
        SpotClosedMinute,
        TradeAggressor,
        TradeDelivery,
    )

    raw = instrument.exchange_symbol

    def load(dataset: str) -> VerifiedArchive:
        part = _partition(raw, day, dataset)
        try:
            return load_archive(part, fetch)
        except (
            ValueError,
            OSError,
            EOFError,
            RuntimeError,
            NotImplementedError,
            zlib.error,
        ) as exc:
            raise ValueError(
                f"{symbol} {day.isoformat()}: {part.relative_path}: "
                f"archive scan not started; counts unavailable: {exc}"
            ) from exc

    klines = load("klines")
    trades = load("trades")
    unit = klines.partition.unit
    start_us = int(datetime(day.year, day.month, day.day, tzinfo=UTC).timestamp()) * 1_000_000
    bars: list[SpotClosedMinute] = []
    deliveries: list[TradeDelivery] = []
    sums: list[list[Any] | None] = [None] * 1440
    trade_count = 0
    seen_ids: set[int] = set()
    minimum_id: int | None = None
    maximum_id: int | None = None
    previous_time = None
    try:
        for line, row in _rows(klines):
            try:
                if len(row) != 12:
                    raise ValueError(f"klines row {line}: expected 12 fields")
                opened, closed = _stamp(row[0], unit), _stamp(row[6], unit)
                if (
                    opened.microseconds != start_us + len(bars) * 60_000_000
                    or closed.exclusive_end_microseconds() != opened.microseconds + 60_000_000
                ):
                    raise ValueError(f"klines row {line}: missing, duplicate or invalid minute")
                bars.append(
                    SpotClosedMinute(
                        instrument=instrument,
                        source=_source(klines, line, "spot/klines/1m"),
                        clocks=ObservationClocks(),
                        interval=SourceInterval(value=1, unit="m"),
                        window=UtcWindow(start=opened, end=closed, end_inclusive=True),
                        open=row[1],
                        high=row[2],
                        low=row[3],
                        close=row[4],
                        base_volume=row[5],
                        quote_volume=row[7],
                        trade_count=int(row[8]),
                        taker_buy_base_volume=row[9],
                        taker_buy_quote_volume=row[10],
                        closed=True,
                    )
                )
            except (ValueError, InvalidOperation, OverflowError) as exc:
                raise ValueError(
                    f"{klines.partition.relative_path}:row {line}: "
                    f"kline scan stopped at this row; counts unavailable: {exc}"
                ) from exc
        if len(bars) != 1440:
            raise ValueError(f"klines: expected 1440 minutes, got {len(bars)}")
        diagnostics = _TradeDiagnostics(trades.partition.relative_path)
        with localcontext() as ctx:
            # A value has at most 64 characters, hence at most 64 integer and 62
            # fractional digits. A bounded member has at most 10**9 records, so
            # summing needs at most 64 + 62 + 10 significant digits.
            ctx.prec = 160
            ctx.traps[Inexact] = True
            try:
                for line, row in _rows(trades):
                    diagnostics.scanned = line
                    location = f"{trades.partition.relative_path}:row {line}"
                    valid = True
                    if len(row) != 7:
                        diagnostics.add("malformed fields", location)
                        valid = False
                    try:
                        trade_id = int(row[0])
                        if trade_id < 0:
                            raise ValueError("negative trade ID")
                    except (ValueError, IndexError):
                        diagnostics.invalid_ids += 1
                        diagnostics.add("invalid trade ID", location)
                        trade_id = None
                        valid = False
                    if trade_id is not None:
                        if trade_id in seen_ids:
                            diagnostics.add("duplicate or invalid trade ID", location)
                            valid = False
                        else:
                            seen_ids.add(trade_id)
                            minimum_id = (
                                trade_id if minimum_id is None else min(minimum_id, trade_id)
                            )
                            maximum_id = (
                                trade_id if maximum_id is None else max(maximum_id, trade_id)
                            )
                    try:
                        stamp = _stamp(row[4], unit)
                    except (ValueError, IndexError, OverflowError):
                        diagnostics.add("invalid timestamp", location)
                        stamp = None
                        valid = False
                    if stamp is not None:
                        if previous_time is not None and stamp.microseconds < previous_time:
                            diagnostics.add("event time inversion", location)
                            valid = False
                        previous_time = max(previous_time or stamp.microseconds, stamp.microseconds)
                        index = (stamp.microseconds - start_us) // 60_000_000
                        if not 0 <= index < 1440:
                            diagnostics.add("timestamp outside day", location)
                            valid = False
                    decimals: list[Decimal] = []
                    for column, kind in ((1, "price"), (2, "base quantity"), (3, "quote quantity")):
                        try:
                            number = _decimal(row[column])
                            if number <= 0:
                                raise ValueError("nonpositive value")
                            decimals.append(number)
                        except (ValueError, InvalidOperation, IndexError):
                            diagnostics.add(f"invalid {kind}", location)
                            valid = False
                    if len(row) == 7 and (
                        row[5] not in ("true", "false", "True", "False")
                        or row[6] not in ("true", "false", "True", "False")
                    ):
                        diagnostics.add("invalid trade flags", location)
                        valid = False
                    if not valid:
                        continue
                    price, base, quote = decimals
                    buy = row[5].lower() == "false"
                    summary = sums[index]
                    if summary is None:
                        summary = [
                            price,
                            price,
                            price,
                            price,
                            Decimal(0),
                            Decimal(0),
                            0,
                            Decimal(0),
                            Decimal(0),
                        ]
                        sums[index] = summary
                    summary[1], summary[2], summary[3] = (
                        max(summary[1], price),
                        min(summary[2], price),
                        price,
                    )
                    summary[4] += base
                    summary[5] += quote
                    summary[6] += 1
                    if buy:
                        summary[7] += base
                        summary[8] += quote
                    trade_count += 1
            except ArchiveScanError as exc:
                raise ValueError(f"{diagnostics.describe(complete=False)}; {exc}") from exc
        if minimum_id is None or maximum_id is None:
            diagnostics.add("empty or invalid trade IDs", f"{trades.partition.relative_path}:EOF")
        elif not diagnostics.invalid_ids and maximum_id - minimum_id + 1 != len(seen_ids):
            missing_count = maximum_id - minimum_id + 1 - len(seen_ids)
            expected = minimum_id
            next_id = maximum_id
            for actual_id in sorted(seen_ids):
                if actual_id != expected:
                    next_id = actual_id
                    break
                expected += 1
            # Locate the first present ID after the first gap in the original order.
            for nearby_line, nearby_row in _rows(trades):
                if int(nearby_row[0]) == next_id:
                    break
            diagnostics.add(
                f"missing trade ID {expected}",
                f"{trades.partition.relative_path}:row {nearby_line} (next present ID {next_id})",
                missing_count,
            )
        if diagnostics.counts:
            raise ValueError(diagnostics.describe(complete=True))
        fields = (
            "open",
            "high",
            "low",
            "close",
            "base_volume",
            "quote_volume",
            "trade_count",
            "taker_buy_base_volume",
            "taker_buy_quote_volume",
        )
        for minute, (bar, actual) in enumerate(zip(bars, sums, strict=True)):
            if actual is None:
                raise ValueError(f"minute {minute}: no trades")
            for field, value in zip(fields, actual, strict=True):
                expected = getattr(bar, field)
                if (expected if field == "trade_count" else Decimal(expected)) != value:
                    raise ValueError(
                        f"minute {minute}: {field} mismatch: bar={expected}, trades={value}"
                    )
        if collect_trades or trade_sink is not None:
            for line, row in _rows(trades):
                delivery = TradeDelivery(
                    trade=RawCryptoTrade(
                        instrument=instrument,
                        trade_id=row[0],
                        trade_time=_stamp(row[4], unit),
                        price=row[1],
                        base_quantity=row[2],
                        quote_quantity=row[3],
                        aggressor=TradeAggressor.from_buyer_maker(row[5].lower() == "true"),
                    ),
                    source=_source(trades, line, "spot/trades"),
                    clocks=ObservationClocks(),
                )
                if collect_trades:
                    deliveries.append(delivery)
                if trade_sink is not None:
                    trade_sink(delivery, klines.sha256)
    except (ValueError, InvalidOperation, OverflowError) as exc:
        raise ValueError(f"{symbol} {day.isoformat()}: {exc}") from exc
    return bars, deliveries, trades.sha256, trade_count


def _spec(
    capability: str, provider_id: str, fetch_pair: Callable[..., Any] | None
) -> RowProviderSpec:
    def get(cells: frozenset[Any]) -> list[dict[str, Any]]:
        for cell in cells:
            if (
                cell.capability_id != capability
                or cell.day is None
                or (cell.interval != 1 if capability == SPOT_MINUTE else cell.interval is not None)
            ):
                raise ValueError(f"invalid spot demand: {cell!r}")
            _instrument(cell.symbol)
        raise ValueError(
            "spot acquisition requires host-dispatched paired evidence or an independently pinned "
            "matching sibling; this DAL interface does not yet supply it"
        )

    dataset = "klines" if capability == SPOT_MINUTE else "trades"

    def archive_partition(cell: CoverageCell) -> str:
        assert cell.symbol is not None and cell.day is not None
        return _partition(_instrument(cell.symbol).exchange_symbol, cell.day, dataset).relative_path

    return RowProviderSpec(
        provider_id=provider_id,
        capability_id=capability,
        fields=("record",),
        pit_fields=(),
        cell_key=partial(crypto_row_cell_key, capability),
        fetch=get,
        source_identity=f"{provider_id}:mapping-v2:spot-utc-v1",
        transports=("live", "file"),
        supported_intervals=(1,) if capability == SPOT_MINUTE else (),
        archive_binding=CryptoArchiveBinding(
            "binance-vision",
            "spot/klines/1m" if capability == SPOT_MINUTE else "spot/trades",
            archive_partition,
        ),
        pair_source_identity="binance-vision:spot-pair-v2:spot-utc-v1",
        fetch_pair=fetch_pair if fetch_pair is not None else fetch_paired_spot,
    )


def spot_minute(*, fetch_pair: Callable[..., Any] | None = None) -> RowProviderSpec:
    return _spec(SPOT_MINUTE, "binance-vision-spot-minute", fetch_pair)


def spot_trades(*, fetch_pair: Callable[..., Any] | None = None) -> RowProviderSpec:
    return _spec(SPOT_TRADES, "binance-vision-spot-trades", fetch_pair)


def fetch_paired_spot(
    minute_cells: frozenset[Any],
    trade_cells: frozenset[Any],
    *,
    fetch: Callable[[str], bytes] | None = None,
) -> tuple[list[dict[str, Any]], list[dict[str, Any]]]:
    """Reconcile explicitly paired cells before returning either capability's rows."""
    from joseph_dal.crypto_history import encode_crypto_row

    if not minute_cells or not trade_cells:
        raise ValueError("paired spot demand requires both nonempty capability scopes")
    minute_scope: set[tuple[date, str]] = set()
    trade_scope: set[tuple[date, str]] = set()
    for cells, capability, interval, scope in (
        (minute_cells, SPOT_MINUTE, 1, minute_scope),
        (trade_cells, SPOT_TRADES, None, trade_scope),
    ):
        for cell in cells:
            if (
                cell.capability_id != capability
                or type(cell.day) is not date
                or cell.interval != interval
                or not isinstance(cell.symbol, str)
                or cell.symbol not in {"BINANCE.SPOT:BTCUSDT", "BINANCE.SPOT:ETHUSDT"}
            ):
                raise ValueError(f"invalid paired spot cell: {cell!r}")
            scope.add((cell.day, cell.symbol))
    if minute_scope != trade_scope:
        raise ValueError("paired spot demands must cover the same symbols and UTC days")
    minute_rows: list[dict[str, Any]] = []
    trade_rows: list[dict[str, Any]] = []
    for day, symbol in sorted(minute_scope):

        def accept_trade(record: TradeDelivery, companion: str) -> None:
            trade_rows.append(
                encode_crypto_row(
                    SPOT_TRADES, record, evidence={"companion_source_revision": companion}
                )
            )

        bars, _, trade_digest, _ = verify_day(
            symbol,
            day,
            _download if fetch is None else fetch,
            collect_trades=False,
            trade_sink=accept_trade,
        )
        minute_rows.extend(
            encode_crypto_row(
                SPOT_MINUTE, bar, evidence={"companion_source_revision": trade_digest}
            )
            for bar in bars
        )
    return minute_rows, trade_rows
