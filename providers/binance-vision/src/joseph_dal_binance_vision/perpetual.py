"""Verified USD-M perpetual archive mapping; no transport is built during discovery."""

from __future__ import annotations

import csv
import io
import re
from collections.abc import Callable, Mapping
from datetime import UTC, date, datetime, timedelta
from decimal import Decimal, InvalidOperation
from functools import partial
from importlib import import_module
from itertools import pairwise
from typing import TYPE_CHECKING, Any

if TYPE_CHECKING:
    from joseph_api import (
        CryptoInstrument,
        EpochTimestamp,
        PerpetualPriceCandle,
        PublishedFundingRate,
        SourceEvidence,
    )

from joseph_dal.coverage import CoverageCell
from joseph_dal.crypto_history import FundingZeroEventDay, crypto_row_cell_key, encode_crypto_row
from joseph_dal.exceptions import ArchiveAcquisitionError, ArchiveFailureCode
from joseph_dal.row_provider import CryptoArchiveBinding, RowFetchResult, RowProviderSpec

from .archive import ArchiveReadError, Partition, VerifiedArchive, download, load_archive

Fetch = Callable[[str], bytes]
Inventory = Mapping[tuple[str, date], Mapping[int, int] | FundingZeroEventDay]
_FUNDING_HISTORY_SOURCE = "https://fapi.binance.com/fapi/v1/fundingRate"
_ROLES = {
    "trade": (
        "binance-vision-perpetual-trade-minute",
        "crypto-perpetual-trade-bar-minute",
        "klines",
    ),
    "mark": (
        "binance-vision-perpetual-mark-minute",
        "crypto-perpetual-mark-bar-minute",
        "markPriceKlines",
    ),
    "index": (
        "binance-vision-perpetual-index-minute",
        "crypto-perpetual-index-bar-minute",
        "indexPriceKlines",
    ),
    "funding": ("binance-vision-perpetual-funding", "crypto-perpetual-funding-rate", "fundingRate"),
}
_EPOCH = datetime(1970, 1, 1, tzinfo=UTC)
_PRICE_HEADER = (
    "open_time",
    "open",
    "high",
    "low",
    "close",
    "volume",
    "close_time",
    "quote_volume",
    "count",
    "taker_buy_volume",
    "taker_buy_quote_volume",
    "ignore",
)


class _PerpetualArchiveError(ArchiveAcquisitionError):
    """Keep the direct plugin diagnostic while DAL reconstructs the public reason."""

    def __init__(self, code: ArchiveFailureCode, cell: CoverageCell, partition: str, detail: str):
        super().__init__(code, cell, partition)
        self.detail = detail

    def __str__(self) -> str:
        return self.detail


def _api(name: str) -> Any:
    try:
        return getattr(import_module("joseph_api"), name)
    except AttributeError as exc:
        raise RuntimeError("perpetual history requires Joseph API crypto market records") from exc


def _instrument(symbol: str) -> CryptoInstrument:
    if symbol not in {"BINANCE.LINEAR_PERP:BTCUSDT:USDT", "BINANCE.LINEAR_PERP:ETHUSDT:USDT"}:
        raise ValueError(f"unsupported perpetual route: {symbol!r}")
    base = symbol.split(":")[1][:-4]
    return _api("CryptoInstrument").create(
        product="LINEAR_PERP",
        exchange_symbol=base + "USDT",
        base_asset=base,
        quote_asset="USDT",
        settlement_asset="USDT",
    )


def _day_ms(day: date) -> int:
    delta = datetime.combine(day, datetime.min.time(), UTC) - _EPOCH
    return delta.days * 86_400_000


def _partition(raw: str, day: date, role: str) -> Partition:
    dataset = _ROLES[role][2]
    if role == "funding":
        stem = f"{raw}-fundingRate-{day:%Y-%m}"
        path = f"futures/um/monthly/{dataset}/{raw}/{stem}.zip"
    else:
        stem = f"{raw}-1m-{day:%Y-%m-%d}"
        path = f"futures/um/daily/{dataset}/{raw}/1m/{stem}.zip"
    return Partition(path, stem + ".csv", "ms")


def _rows(archive: VerifiedArchive) -> list[list[str]]:
    try:
        return list(
            csv.reader(io.StringIO(archive.payload.decode("utf-8-sig"), newline=""), strict=True)
        )
    except (UnicodeError, csv.Error):
        raise ArchiveReadError("invalid_archive_rows", "invalid archive CSV") from None


def _check_millisecond_unit(partition: Partition) -> None:
    if partition.unit != "ms":
        raise ArchiveReadError("invalid_archive_unit", "expected millisecond unit")


def _other_unit(timestamp: int, start: int, end: int) -> bool:
    return (
        start <= timestamp * 1000 < end
        or start <= timestamp // 1000 < end
        or start <= timestamp // 1_000_000 < end
    )


def _source(archive: VerifiedArchive, row: int, dataset: str) -> SourceEvidence:
    return _api("SourceEvidence").model_validate(
        {
            "source": "binance-vision",
            "dataset": dataset,
            "source_revision": archive.sha256,
            "locator": {
                "kind": "archive",
                "partition": archive.partition.relative_path,
                "file_sha256": archive.sha256,
                "row": row,
            },
        }
    )


def _timestamp(value: int) -> EpochTimestamp:
    return _api("EpochTimestamp")(value=value, unit="ms")


def parse_prices(
    archive: VerifiedArchive, symbol: str, day: date, role: str
) -> list[PerpetualPriceCandle]:
    """Validate every source minute before returning a complete UTC day."""
    if role not in ("trade", "mark", "index"):
        raise ValueError("invalid price role")
    instrument = _instrument(symbol)
    _check_millisecond_unit(archive.partition)
    if archive.partition != _partition(instrument.exchange_symbol, day, role):
        raise ValueError("price archive does not match requested product, day and role")
    rows = _rows(archive)
    if rows and tuple(rows[0]) == _PRICE_HEADER:
        rows = rows[1:]
        offset = 2
    elif not rows or (rows[0] and re.fullmatch(r"[0-9]+", rows[0][0], re.ASCII)):
        offset = 1
    else:
        raise ArchiveReadError(
            "invalid_archive_rows",
            f"{archive.partition.relative_path} row 1: unsupported price header",
        )
    if len(rows) < 1440:
        raise ArchiveReadError(
            "missing_minute", f"{symbol} {day} {role}: expected 1440 minutes, got {len(rows)}"
        )
    day_start = _day_ms(day)
    day_end = day_start + 86_400_000
    opened: set[int] = set()
    first_unordered: str | None = None
    result = []
    for index, row in enumerate(rows):
        location = f"{archive.partition.relative_path} row {index + offset}"
        try:
            if len(row) != 12:
                raise ValueError("expected 12 fields")
            if not all(re.fullmatch(r"[0-9]+", row[i], re.ASCII) for i in (0, 6, 8)):
                raise ValueError("invalid integer field")
            for field in (5, 7, 9, 10, 11):
                if (
                    len(row[field]) > 128
                    or re.fullmatch(r"[0-9]+(?:\.[0-9]+)?", row[field], re.ASCII) is None
                ):
                    raise ValueError(f"invalid decimal field {field + 1}")
            start, close = int(row[0]), int(row[6])
            if (not day_start <= start < day_end and _other_unit(start, day_start, day_end)) or (
                not day_start <= close < day_end and _other_unit(close, day_start, day_end)
            ):
                raise ArchiveReadError(
                    "invalid_archive_unit", f"{location}: expected millisecond unit"
                )
            if start in opened:
                raise ArchiveReadError("duplicate_minute", f"{location}: duplicate UTC minute")
            if (
                not day_start <= start < day_end
                or (start - day_start) % 60_000
                or close != start + 59_999
            ):
                raise ArchiveReadError(
                    "invalid_minute_bounds", f"{location}: invalid minute bounds"
                )
            if first_unordered is None and start != day_start + index * 60_000:
                first_unordered = location
            opened.add(start)
            record = _api("PerpetualPriceCandle")(
                instrument=instrument,
                source=_source(archive, index + offset, _ROLES[role][2]),
                clocks=_api("ObservationClocks")(),
                role=role,
                interval=_api("SourceInterval")(value=1, unit="m"),
                window=_api("UtcWindow")(
                    start=_timestamp(start), end=_timestamp(close), end_inclusive=True
                ),
                open=row[1],
                high=row[2],
                low=row[3],
                close=row[4],
                base_volume=row[5] if role == "trade" else None,
                index_reference=instrument.exchange_symbol if role == "index" else None,
            )
        except ArchiveReadError:
            raise
        except (ValueError, TypeError) as exc:
            raise ValueError(f"{location}: {exc}") from exc
        result.append(record)
    if first_unordered is not None:
        raise ArchiveReadError(
            "invalid_minute_bounds", f"{first_unordered}: unordered minute bounds"
        )
    return result


def _rate(text: str) -> str:
    """Normalize bounded scientific notation without changing the numeric value."""
    if (
        len(text) > 128
        or re.fullmatch(r"[+-]?[0-9]+(?:\.[0-9]+)?(?:[eE][+-]?[0-9]{1,3})?", text, re.ASCII) is None
    ):
        raise ValueError("invalid source funding rate")
    exponent = re.search(r"[eE]([+-]?[0-9]+)$", text)
    if exponent is not None and abs(int(exponent.group(1))) > 128:
        raise ValueError("source funding rate exceeds expansion limit")
    try:
        value = Decimal(text)
        if (
            not value.is_finite()
            or abs(value.as_tuple().exponent) > 200
            or abs(value.adjusted()) > 200
        ):
            raise ValueError("source funding rate exceeds expansion limit")
        normalized = format(value, "f") if "e" in text.lower() else text
        if len(normalized) > 256:
            raise ValueError("source funding rate exceeds expansion limit")
        return normalized
    except InvalidOperation as exc:
        raise ValueError("invalid source funding rate") from exc


def _funding_with_text(
    archive: VerifiedArchive, symbol: str, month: date
) -> list[tuple[PublishedFundingRate, str]]:
    """Validate a whole monthly file without inferring an event schedule."""
    instrument = _instrument(symbol)
    _check_millisecond_unit(archive.partition)
    if archive.partition != _partition(instrument.exchange_symbol, month, "funding"):
        raise ValueError("funding archive does not match requested product and month")
    rows = _rows(archive)
    if rows and rows[0] == ["calc_time", "funding_interval_hours", "last_funding_rate"]:
        rows = rows[1:]
        offset = 2
    else:
        offset = 1
    result = []
    previous = -1
    start = _day_ms(month.replace(day=1))
    end_day = (month.replace(day=28) + timedelta(days=4)).replace(day=1)
    end = _day_ms(end_day)
    for index, row in enumerate(rows):
        location = f"{archive.partition.relative_path} row {index + offset}"
        try:
            if len(row) != 3:
                raise ValueError("expected 3 fields")
            if not all(re.fullmatch(r"[0-9]+", row[i], re.ASCII) for i in (0, 1)):
                raise ValueError("invalid funding timestamp or interval")
            event, hours = int(row[0]), int(row[1])
            if not start <= event < end and _other_unit(event, start, end):
                raise ArchiveReadError(
                    "invalid_archive_unit", f"{location}: expected millisecond unit"
                )
            if not start <= event < end or event <= previous:
                raise ValueError("funding event outside month, duplicated or unordered")
            record = _api("PublishedFundingRate")(
                instrument=instrument,
                source=_source(archive, index + offset, "fundingRate"),
                clocks=_api("ObservationClocks")(),
                event_time=_timestamp(event),
                interval=_api("SourceInterval")(value=hours, unit="h"),
                rate=_rate(row[2]),
            )
        except ArchiveReadError:
            raise
        except (ValueError, TypeError) as exc:
            raise ValueError(f"{location}: {exc}") from exc
        result.append((record, row[2]))
        previous = event
    return result


def parse_funding(archive: VerifiedArchive, symbol: str, month: date) -> list[PublishedFundingRate]:
    return [record for record, _ in _funding_with_text(archive, symbol, month)]


_download = partial(download, timeout=30)


def _factory(
    role: str, *, fetch: Fetch | None = None, event_inventory: Inventory | None = None
) -> RowProviderSpec:
    provider, capability, dataset = _ROLES[role]

    def archive_partition(cell: CoverageCell) -> str:
        assert cell.symbol is not None and cell.day is not None
        return _partition(_instrument(cell.symbol).exchange_symbol, cell.day, role).relative_path

    binding = CryptoArchiveBinding(
        "binance-vision",
        dataset,
        archive_partition,
        funding_inventory_sources=(_FUNDING_HISTORY_SOURCE,) if role == "funding" else (),
    )

    def acquire(cells: frozenset[CoverageCell]) -> list[dict[str, Any]] | RowFetchResult:
        # Freeze independent event times and interval hours before any transport.
        schedules: dict[CoverageCell, tuple[tuple[int, int], ...]] = {}
        zero_days: dict[CoverageCell, FundingZeroEventDay] = {}
        for cell in cells:
            if cell.capability_id != capability:
                raise ValueError(f"{provider}: wrong capability in {cell!r}")
            if type(cell.day) is not date or not isinstance(cell.symbol, str):
                raise ValueError(f"{provider}: UTC day and qualified symbol required: {cell!r}")
            instrument = _instrument(cell.symbol)
            partition = _partition(instrument.exchange_symbol, cell.day, role)
            scope = (
                f"{provider}: role={role}, product={cell.symbol}, UTC day={cell.day}, "
                f"partition={partition.relative_path}"
            )
            if cell.interval != (None if role == "funding" else 1):
                raise ValueError(f"{scope}: invalid interval in {cell!r}")
            if role == "funding":
                key = (cell.symbol, cell.day)
                if not isinstance(event_inventory, Mapping) or key not in event_inventory:
                    raise ArchiveAcquisitionError(
                        "missing_funding_inventory", cell, partition.relative_path
                    )
                inventory = event_inventory[key]
                if isinstance(inventory, FundingZeroEventDay):
                    try:
                        inventory.validate(cell, binding)
                    except (TypeError, ValueError):
                        raise ArchiveAcquisitionError(
                            "invalid_funding_inventory", cell, partition.relative_path
                        ) from None
                    schedules[cell] = ()
                    zero_days[cell] = inventory
                    continue
                schedule = tuple(inventory.items()) if isinstance(inventory, Mapping) else ()
                start_us = _day_ms(cell.day) * 1000
                if (
                    not schedule
                    or any(
                        type(t) is not int
                        or not start_us <= t < start_us + 86_400_000_000
                        or type(hours) is not int
                        or hours <= 0
                        for t, hours in schedule
                    )
                    or any(a[0] >= b[0] for a, b in pairwise(schedule))
                ):
                    raise ArchiveAcquisitionError(
                        "invalid_funding_inventory", cell, partition.relative_path
                    )
                schedules[cell] = schedule
        archives: dict[Partition, VerifiedArchive] = {}
        output: list[dict[str, Any]] = []
        funding_rows: dict[Partition, list[tuple[PublishedFundingRate, str]]] = {}
        for cell in sorted(cells, key=lambda c: (c.symbol, c.day)):
            instrument = _instrument(cell.symbol)
            partition = _partition(instrument.exchange_symbol, cell.day, role)
            try:
                if partition not in archives:
                    archives[partition] = load_archive(
                        partition, _download if fetch is None else fetch
                    )
                archive = archives[partition]
                if role != "funding":
                    output.extend(
                        encode_crypto_row(capability, record)
                        for record in parse_prices(archive, cell.symbol, cell.day, role)
                    )
                else:
                    expected = schedules[cell]
                    zero_day = zero_days.get(cell)
                    if zero_day is not None and zero_day.archive_sha256 != archive.sha256:
                        raise ArchiveAcquisitionError(
                            "funding_inventory_mismatch", cell, partition.relative_path
                        )
                    if partition not in funding_rows:
                        funding_rows[partition] = _funding_with_text(archive, cell.symbol, cell.day)
                    records = [
                        (record, text)
                        for record, text in funding_rows[partition]
                        if _day_ms(cell.day)
                        <= record.event_time.value
                        < _day_ms(cell.day) + 86_400_000
                    ]
                    if (
                        tuple(
                            (record.event_time.microseconds, record.interval.value)
                            for record, _ in records
                        )
                        != expected
                    ):
                        raise ArchiveAcquisitionError(
                            "funding_inventory_mismatch", cell, partition.relative_path
                        )
                    output.extend(
                        encode_crypto_row(
                            capability,
                            record,
                            evidence={
                                "event_times_us": [t for t, _ in expected],
                                "expected_interval_hours": hours,
                                "source_rate_text": text,
                            },
                        )
                        for (record, text), (_, hours) in zip(records, expected, strict=True)
                    )
            except ArchiveAcquisitionError:
                raise
            except ArchiveReadError as exc:
                raise _PerpetualArchiveError(
                    exc.code,
                    cell,
                    partition.relative_path,
                    f"{provider}: role={role}, product={cell.symbol}, UTC day={cell.day}, "
                    f"partition={partition.relative_path}: {exc}",
                ) from exc
            except (ValueError, TypeError):
                raise ArchiveAcquisitionError(
                    "invalid_archive_rows", cell, partition.relative_path
                ) from None
        if zero_days:
            return RowFetchResult(
                output, covered_empty=frozenset(zero_days), funding_zero_days=zero_days
            )
        return output

    return RowProviderSpec(
        provider_id=provider,
        capability_id=capability,
        fields=("record",),
        pit_fields=(),
        cell_key=partial(crypto_row_cell_key, capability),
        fetch=acquire,
        supported_intervals=() if role == "funding" else (1,),
        source_identity=f"{provider}:vision-ms-v2",
        archive_binding=binding,
    )


def perpetual_trade(*, fetch: Fetch | None = None) -> RowProviderSpec:
    return _factory("trade", fetch=fetch)


def perpetual_mark(*, fetch: Fetch | None = None) -> RowProviderSpec:
    return _factory("mark", fetch=fetch)


def perpetual_index(*, fetch: Fetch | None = None) -> RowProviderSpec:
    return _factory("index", fetch=fetch)


def perpetual_funding(
    *, fetch: Fetch | None = None, event_inventory: Inventory | None = None
) -> RowProviderSpec:
    return _factory("funding", fetch=fetch, event_inventory=event_inventory)
