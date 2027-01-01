"""Lossless archive rows and coverage checks for qualified crypto history."""

from __future__ import annotations

import json
import re
from collections.abc import Iterable, Iterator, Mapping
from contextlib import contextmanager
from dataclasses import asdict, dataclass, fields
from datetime import UTC, date, datetime
from decimal import Decimal, Inexact, localcontext
from functools import cache
from hashlib import sha256
from importlib import import_module
from pathlib import Path
from tempfile import TemporaryDirectory
from typing import TYPE_CHECKING, Any

from joseph_dal.capability_ids import (
    CRYPTO_MINUTE_IDS,
    CRYPTO_PERPETUAL_FUNDING,
    CRYPTO_PERPETUAL_INDEX_MINUTE,
    CRYPTO_PERPETUAL_MARK_MINUTE,
    CRYPTO_PERPETUAL_TRADE_MINUTE,
    CRYPTO_SPOT_MINUTE,
    CRYPTO_SPOT_TRADE,
)
from joseph_dal.coverage import CoverageCell
from joseph_dal.partitioned import _unique_object
from joseph_dal.row_provider import (
    CryptoArchiveBinding,
    Row,
    RowProviderError,
    RowProviderSpec,
    iter_cells,
)

if TYPE_CHECKING:
    from joseph_dal.admission import AdmittedWindow
    from joseph_dal.batch import BatchProviderRegistration
    from joseph_dal.row_provider import CapabilityDescriptorRegistry
    from joseph_dal.verify import AdmittedRevision

_RECORDS = {
    CRYPTO_SPOT_MINUTE: ("SpotClosedMinute", "SPOT", None),
    CRYPTO_SPOT_TRADE: ("TradeDelivery", "SPOT", None),
    CRYPTO_PERPETUAL_TRADE_MINUTE: ("PerpetualPriceCandle", "LINEAR_PERP", "trade"),
    CRYPTO_PERPETUAL_MARK_MINUTE: ("PerpetualPriceCandle", "LINEAR_PERP", "mark"),
    CRYPTO_PERPETUAL_INDEX_MINUTE: ("PerpetualPriceCandle", "LINEAR_PERP", "index"),
    CRYPTO_PERPETUAL_FUNDING: ("PublishedFundingRate", "LINEAR_PERP", None),
}
_MICROSECONDS_PER_MINUTE = 60_000_000
_MINUTES_PER_DAY = 1440
_EPOCH = datetime(1970, 1, 1, tzinfo=UTC)
_SHA256 = re.compile(r"[0-9a-f]{64}")
_RATE_TEXT = re.compile(r"[+-]?[0-9]+(?:\.[0-9]+)?(?:[eE]([+-]?[0-9]{1,3}))?")
_MAX_RATE_TEXT_LENGTH = 128
FUNDING_ZERO_DAYS_PATH = "funding-zero-days.json"


@dataclass(frozen=True)
class FundingZeroEventDay:
    """Bind an independently verified full-day inventory receipt to one source partition."""

    archive_source: str
    archive_dataset: str
    archive_partition: str
    archive_sha256: str
    inventory_receipt: str
    inventory_sha256: str

    def validate(self, cell: CoverageCell, binding: CryptoArchiveBinding | None) -> None:
        if cell.capability_id != CRYPTO_PERPETUAL_FUNDING or binding is None:
            raise RowProviderError(f"{cell}: zero-event evidence requires a funding archive")
        validate_crypto_cells(CRYPTO_PERPETUAL_FUNDING, frozenset({cell}))
        assert cell.day is not None
        if (
            (self.archive_source, self.archive_dataset, self.archive_partition)
            != (binding.source, binding.dataset, binding.partition(cell))
            or not isinstance(self.archive_sha256, str)
            or not _SHA256.fullmatch(self.archive_sha256)
        ):
            raise RowProviderError(
                f"{cell}: zero-event evidence disagrees with the archive binding"
            )
        try:
            if not isinstance(self.inventory_receipt, str) or len(self.inventory_receipt) > 8192:
                raise ValueError
            digest = sha256(self.inventory_receipt.encode()).hexdigest()
            if digest != self.inventory_sha256 or digest == self.archive_sha256:
                raise ValueError
            receipt = json.loads(self.inventory_receipt, object_pairs_hook=_unique_object)
        except (ValueError, RecursionError):
            raise RowProviderError(
                f"{cell}: invalid independent funding inventory receipt"
            ) from None
        day_us = _MINUTES_PER_DAY * _MICROSECONDS_PER_MINUTE
        start_us = (cell.day - _EPOCH.date()).days * day_us
        if (
            not isinstance(receipt, dict)
            or receipt.keys()
            != {"source", "product", "start_us", "end_us", "event_times_us", "coverage_sha256"}
            or receipt["source"] not in binding.funding_inventory_sources
            or receipt["product"] != cell.symbol
            or type(receipt["start_us"]) is not int
            or type(receipt["end_us"]) is not int
            or receipt["start_us"] != start_us
            or receipt["end_us"] != start_us + day_us
            or receipt["event_times_us"] != []
            or not isinstance(receipt["coverage_sha256"], str)
            or not _SHA256.fullmatch(receipt["coverage_sha256"])
            or receipt["coverage_sha256"] in (self.archive_sha256, digest)
        ):
            raise RowProviderError(f"{cell}: independent inventory must prove the full UTC day")


def _encode_funding_zero_days(proofs: Mapping[CoverageCell, FundingZeroEventDay]) -> bytes:
    return json.dumps(
        [
            {"day": str(cell.day), "symbol": cell.symbol, "proof": asdict(proof)}
            for cell, proof in sorted(
                proofs.items(), key=lambda item: (str(item[0].day), item[0].symbol or "")
            )
        ],
        separators=(",", ":"),
        sort_keys=True,
    ).encode()


def _read_funding_zero_days(
    revision: AdmittedRevision, empty: frozenset[CoverageCell]
) -> dict[CoverageCell, FundingZeroEventDay]:
    present = any(item.path == FUNDING_ZERO_DAYS_PATH for item in revision.record.files)
    if not present and not empty:
        return {}
    if not present or not empty or revision.record.capability_id != CRYPTO_PERPETUAL_FUNDING:
        raise RowProviderError("archive empty coverage requires matching funding zero-day evidence")
    proofs: dict[CoverageCell, FundingZeroEventDay] = {}
    try:
        raw = json.loads(
            revision.read_bytes(FUNDING_ZERO_DAYS_PATH), object_pairs_hook=_unique_object
        )
        if not isinstance(raw, list) or len(raw) != len(empty):
            raise ValueError
        for entry in raw:
            if not isinstance(entry, dict) or entry.keys() != {"day", "symbol", "proof"}:
                raise ValueError
            cell = CoverageCell(
                CRYPTO_PERPETUAL_FUNDING, date.fromisoformat(entry["day"]), entry["symbol"]
            )
            if cell not in empty or cell in proofs or entry["day"] != str(cell.day):
                raise ValueError
            proofs[cell] = FundingZeroEventDay(**entry["proof"])
    except (TypeError, ValueError, RecursionError):
        raise RowProviderError("invalid funding zero-day evidence in revision") from None
    return proofs


def _validate_funding_rate_text(cell: CoverageCell, evidence: Mapping[str, Any], rate: str) -> None:
    original = evidence.get("source_rate_text")
    match = (
        _RATE_TEXT.fullmatch(original)
        if isinstance(original, str) and len(original) <= _MAX_RATE_TEXT_LENGTH
        else None
    )
    if match is None or abs(int(match.group(1) or 0)) > _MAX_RATE_TEXT_LENGTH:
        raise RowProviderError(f"{cell}: invalid original funding rate text")
    assert isinstance(original, str)
    decimal = Decimal(original)
    exponent = decimal.as_tuple().exponent
    if not isinstance(exponent, int) or abs(exponent) > 200 or abs(decimal.adjusted()) > 200:
        raise RowProviderError(f"{cell}: original funding rate text exceeds its expansion limit")
    canonical = format(decimal, "f") if match.group(1) is not None else original
    if len(canonical) > 256 or canonical != rate:
        raise RowProviderError(f"{cell}: original funding rate text disagrees with the record")


@cache
def _api_model(name: str) -> Any:
    # Crypto records are optional until the shared release pin includes them.
    try:
        return getattr(import_module("joseph_api"), name)
    except AttributeError as exc:
        raise RowProviderError("crypto history requires Joseph API crypto market records") from exc


def _clock_and_symbol(capability_id: str, record: Any) -> tuple[Any, str]:
    model, product, role = _RECORDS[capability_id]
    if type(record) is not _api_model(model):
        raise RowProviderError(f"{capability_id} requires {model}")
    observation = record.trade if capability_id == CRYPTO_SPOT_TRADE else record
    if observation.instrument.product != product or (role is not None and record.role != role):
        raise RowProviderError(f"{capability_id} record has a different product or price role")
    if record.source.locator.kind != "archive" or record.source.publication is not None:
        raise RowProviderError(f"{capability_id} requires original archive evidence")
    if capability_id in CRYPTO_MINUTE_IDS:
        if record.interval.microseconds != _MICROSECONDS_PER_MINUTE:
            raise RowProviderError(f"{capability_id} record requires a one-minute window")
        clock = record.window.start
    elif capability_id == CRYPTO_SPOT_TRADE:
        clock = observation.trade_time
    else:
        clock = record.event_time
    return clock, observation.instrument.symbol


def _archive_convention(capability_id: str) -> str:
    """Describe historical inspection without supplying any first-known clock."""
    if capability_id in CRYPTO_MINUTE_IDS:
        return "historical-viewpoint-bar-end-not-real-time-arrival"
    return "database-post-eod-not-real-time-arrival"


def encode_crypto_row(
    capability_id: str, record: Any, *, evidence: Mapping[str, Any] | None = None
) -> Row:
    """Encode an API archive record as one DAL row without numeric projection."""
    clock, symbol = _clock_and_symbol(capability_id, record)
    stamp = clock.to_datetime()
    return {
        "day": stamp.date(),
        "symbol": symbol,
        "timestamp": stamp.isoformat(),
        "availability_convention": _archive_convention(capability_id),
        **({"interval": 1} if capability_id in CRYPTO_MINUTE_IDS else {}),
        "record": record.model_dump_json(),
        **({"evidence": dict(evidence)} if evidence is not None else {}),
    }


def decode_crypto_row(capability_id: str, row: Mapping[str, Any]) -> Any:
    """Read the original API model from a verified DAL row."""
    raw = row.get("record")
    if not isinstance(raw, str):
        raise RowProviderError(f"{capability_id} requires an API record encoded as JSON")
    model, _, _ = _RECORDS[capability_id]
    record_type = _api_model(model)
    try:
        record = record_type.model_validate_json(raw)
    except ValueError:
        raise RowProviderError(f"{capability_id}: invalid archive record") from None
    clock, symbol = _clock_and_symbol(capability_id, record)
    try:
        stamp = datetime.fromisoformat(row["timestamp"])
    except (KeyError, TypeError, ValueError):
        raise RowProviderError(f"{capability_id} requires an explicit UTC timestamp") from None
    if (
        stamp != clock.to_datetime()
        or row.get("day") != stamp.astimezone(UTC).date()
        or row.get("symbol") != symbol
    ):
        raise RowProviderError(f"{capability_id} row key disagrees with the API record")
    crypto_row_cell_key(capability_id, row)
    return record


def validate_crypto_cells(capability_id: str, cells: Iterable[CoverageCell]) -> None:
    """Require a UTC day and a symbol qualified for the capability's product."""
    _, product, _ = _RECORDS[capability_id]
    route = rf"[A-Z0-9_]+\.{product}:[A-Z0-9_]+"
    if product == "LINEAR_PERP":
        route += r":[A-Z0-9_]+"
    for cell in cells:
        if cell.interval != (1 if capability_id in CRYPTO_MINUTE_IDS else None):
            raise RowProviderError(f"{capability_id} has an unsupported interval: {cell}")
        if (
            cell.capability_id != capability_id
            or type(cell.day) is not date
            or not isinstance(cell.symbol, str)
            or re.fullmatch(route, cell.symbol) is None
        ):
            raise RowProviderError(
                f"{capability_id} requires a qualified product and UTC day: {cell}"
            )


def crypto_row_cell_key(capability_id: str, row: Mapping[str, Any]) -> CoverageCell:
    """Form a coverage cell from a crypto archive row's explicit keys."""
    cell = CoverageCell(capability_id, row.get("day"), row.get("symbol"), row.get("interval"))
    validate_crypto_cells(capability_id, (cell,))
    return cell


def validate_crypto_cutoff(capability_id: str, row: Row, cutoff: datetime) -> None:
    record = decode_crypto_row(capability_id, row)
    elapsed = cutoff - _EPOCH
    micros = (elapsed.days * 86400 + elapsed.seconds) * 1_000_000 + elapsed.microseconds
    boundary = _api_model("EpochTimestamp")(value=micros, unit="us")
    visible = (
        record.visible_trade_at(boundary) == record.trade
        if capability_id == CRYPTO_SPOT_TRADE
        else record.is_visible_at(boundary)
    )
    if not visible:
        raise RowProviderError(f"{capability_id}: record or field unavailable by cutoff")


@contextmanager
def spot_decimal_context() -> Iterator[None]:
    """Sum archive quantities exactly, independent of the caller's precision."""
    with localcontext() as ctx:
        # Cover 64 integer and 62 fractional digits plus ten carry digits.
        ctx.prec = 160
        ctx.traps[Inexact] = True
        try:
            yield
        except Inexact as exc:
            raise RowProviderError("spot quantities exceed exact accumulation precision") from exc


@dataclass
class _SpotMinute:
    open: Decimal
    high: Decimal
    low: Decimal
    close: Decimal
    base_volume: Decimal = Decimal(0)
    quote_volume: Decimal = Decimal(0)
    trade_count: int = 0
    taker_buy_base_volume: Decimal = Decimal(0)
    taker_buy_quote_volume: Decimal = Decimal(0)


class SpotDaySummary:
    """Accumulate executions in source order under spot_decimal_context."""

    def __init__(self) -> None:
        self.minutes: list[_SpotMinute | None] = [None] * _MINUTES_PER_DAY

    def add(self, minute: int, price: Decimal, base: Decimal, quote: Decimal, buy: bool) -> None:
        totals = self.minutes[minute]
        if totals is None:
            totals = self.minutes[minute] = _SpotMinute(price, price, price, price)
        totals.high = max(totals.high, price)
        totals.low = min(totals.low, price)
        totals.close = price
        totals.base_volume += base
        totals.quote_volume += quote
        totals.trade_count += 1
        if buy:
            totals.taker_buy_base_volume += base
            totals.taker_buy_quote_volume += quote

    def check(self, minute: int, bar: Any) -> None:
        actual = self.minutes[minute]
        if actual is None:
            raise RowProviderError(f"minute {minute}: no trades")
        for field in fields(actual):
            expected = getattr(bar, field.name)
            value = getattr(actual, field.name)
            if Decimal(expected) != value:
                raise RowProviderError(
                    f"minute {minute}: {field.name} mismatch: bar={expected}, trades={value}"
                )


_SpotScope = tuple[date | None, str | None]
_PAIR_MEMO = "\0paired-archive"


@dataclass
class _CellInventory:
    archive: tuple[str, str, str, str, str] | None = None
    last_locator: int = -1
    last_clock: int | None = None
    clock_inventory: tuple[int, ...] = ()
    companion: str | None = None
    count: int = 0


def validate_crypto_history(
    demand: frozenset[CoverageCell],
    pairs: Iterable[tuple[CoverageCell, Mapping[str, Any]]],
    *,
    archive_binding: CryptoArchiveBinding | None = None,
    revision: AdmittedRevision | None = None,
    summaries: Mapping[_SpotScope, SpotDaySummary] | None = None,
    funding_zero_days: Mapping[CoverageCell, FundingZeroEventDay] | None = None,
) -> dict[CoverageCell, _CellInventory]:
    """Verify complete ordered cells and a single version of each archive partition."""
    inventories = {cell: _CellInventory() for cell in demand}
    zero_days = funding_zero_days or {}
    # A verified legacy revision can lack interval evidence on every funding row.
    require_hours: bool | None = True if revision is None or zero_days else None
    archive_versions: dict[tuple[str, str, str | None, str], tuple[str, str]] = {}
    for cell, proof in zero_days.items():
        if cell not in demand or not isinstance(proof, FundingZeroEventDay):
            raise RowProviderError(f"{cell}: unexpected funding zero-day evidence")
        proof.validate(cell, archive_binding)
        key = (proof.archive_source, proof.archive_dataset, cell.symbol, proof.archive_partition)
        version = (proof.archive_sha256, proof.archive_sha256)
        if archive_versions.setdefault(key, version) != version:
            raise RowProviderError(f"{cell}: multiple versions of one archive partition")
    trade_ids = {
        cell.symbol: set[str]() for cell in demand if cell.capability_id == CRYPTO_SPOT_TRADE
    }
    expected_archives = {}
    if archive_binding is not None:
        for cell in demand:
            try:
                partition = archive_binding.partition(cell)
            except (TypeError, ValueError):
                raise RowProviderError(
                    f"{cell}: cannot resolve registered archive partition"
                ) from None
            if not isinstance(partition, str) or not partition.strip():
                raise RowProviderError(f"{cell}: invalid registered archive partition")
            expected_archives[cell] = (archive_binding.source, archive_binding.dataset, partition)
    for cell, row in pairs:
        if cell not in inventories:
            raise RowProviderError(f"{cell}: crypto row outside requested coverage")
        if cell in zero_days:
            raise RowProviderError(f"{cell}: funding zero-event day carries rows")
        cap = cell.capability_id
        record = decode_crypto_row(cap, row)
        if crypto_row_cell_key(cap, row) != cell:
            raise RowProviderError(f"{cell}: crypto row key disagrees with its coverage cell")
        clock, symbol = _clock_and_symbol(cap, record)
        micros = clock.microseconds
        source = record.source
        locator = source.locator
        if (
            archive_binding is not None
            and (source.source, source.dataset, locator.partition) != expected_archives[cell]
        ):
            raise RowProviderError(f"{cell}: record disagrees with the registered archive binding")
        archive = (
            source.source,
            source.dataset,
            source.source_revision,
            locator.partition,
            locator.file_sha256,
        )
        entry = inventories[cell]
        if entry.archive is None:
            key = (source.source, source.dataset, symbol, locator.partition)
            version = (source.source_revision, locator.file_sha256.lower())
            if archive_versions.setdefault(key, version) != version:
                raise RowProviderError(f"{cell}: multiple versions of one archive partition")
        if (
            (entry.archive is not None and archive != entry.archive)
            or locator.row <= entry.last_locator
            or (entry.last_clock is not None and micros < entry.last_clock)
        ):
            raise RowProviderError(
                f"{cell}: mixed archive evidence or out-of-order row {locator.row}"
            )
        entry.archive = archive
        entry.last_locator = locator.row
        entry.last_clock = micros
        evidence = row.get("evidence")
        if cap in (CRYPTO_SPOT_MINUTE, CRYPTO_SPOT_TRADE):
            companion = (
                evidence.get("companion_source_revision") if isinstance(evidence, dict) else None
            )
            if (
                not isinstance(companion, str)
                or not _SHA256.fullmatch(companion)
                or companion == locator.file_sha256.lower()
                or (entry.companion is not None and entry.companion != companion)
            ):
                raise RowProviderError(f"{cell}: missing or conflicting paired archive digest")
            entry.companion = companion
            if summaries is not None:
                summary = summaries[cell.day, cell.symbol]
                minute = micros // _MICROSECONDS_PER_MINUTE % _MINUTES_PER_DAY
                if cap == CRYPTO_SPOT_TRADE:
                    trade = record.trade
                    if trade.quote_quantity is None or trade.aggressor not in ("BUY", "SELL"):
                        raise RowProviderError(f"{cell}: missing trade quote quantity or aggressor")
                    summary.add(
                        minute,
                        Decimal(trade.price),
                        Decimal(trade.base_quantity),
                        Decimal(trade.quote_quantity),
                        trade.aggressor == "BUY",
                    )
                else:
                    try:
                        summary.check(minute, record)
                    except RowProviderError as exc:
                        raise RowProviderError(f"{cell}: {exc}") from exc
        if cap in CRYPTO_MINUTE_IDS:
            if micros % (_MINUTES_PER_DAY * _MICROSECONDS_PER_MINUTE) != (
                entry.count * _MICROSECONDS_PER_MINUTE
            ):
                raise RowProviderError(
                    f"{cell}: missing or duplicate UTC minute at {clock.to_datetime()}"
                )
        elif cap == CRYPTO_SPOT_TRADE:
            # The economic key spans all days in this revision for the qualified product.
            ids = trade_ids[record.trade.instrument.symbol]
            trade_id = record.trade.trade_id
            if trade_id in ids:
                raise RowProviderError(f"{cell}: duplicate raw trade ID for the qualified product")
            ids.add(trade_id)
        else:
            raw = evidence.get("event_times_us") if isinstance(evidence, dict) else None
            if (
                not isinstance(raw, list)
                or not raw
                or any(type(value) is not int for value in raw)
                or raw != sorted(set(raw))
            ):
                raise RowProviderError(f"{cell}: funding requires an independent event inventory")
            assert isinstance(evidence, dict)
            has_hours = "expected_interval_hours" in evidence
            if require_hours is None:
                require_hours = has_hours
            if require_hours != has_hours:
                raise RowProviderError(f"{cell}: inconsistent funding interval evidence")
            if require_hours:
                hours = evidence["expected_interval_hours"]
                if (
                    type(hours) is not int
                    or hours <= 0
                    or record.interval.unit != "h"
                    or record.interval.value != hours
                ):
                    raise RowProviderError(f"{cell}: invalid or conflicting funding interval")
            _validate_funding_rate_text(cell, evidence, record.rate)
            inventory = tuple(raw)
            if (
                (entry.clock_inventory and entry.clock_inventory != inventory)
                or entry.count >= len(inventory)
                or inventory[entry.count] != micros
            ):
                raise RowProviderError(
                    f"{cell}: funding observations disagree with the event inventory"
                )
            entry.clock_inventory = inventory
        entry.count += 1
    for cell, entry in inventories.items():
        if cell in zero_days:
            continue
        expected = (
            _MINUTES_PER_DAY
            if cell.capability_id in CRYPTO_MINUTE_IDS
            else len(entry.clock_inventory)
            if cell.capability_id == CRYPTO_PERPETUAL_FUNDING
            else entry.count
        )
        if entry.count == 0 or entry.count != expected:
            raise RowProviderError(f"{cell}: incomplete archive coverage ({entry.count} rows)")
    if revision is not None and any(entry.companion for entry in inventories.values()):
        # Keep the evidence on this verified reader, including when its coverage is reused.
        revision._coverage_memo[_PAIR_MEMO] = inventories
    return inventories


def _check_reciprocal(cell: CoverageCell, left: _CellInventory, right: _CellInventory) -> None:
    assert left.archive is not None and right.archive is not None
    if (
        left.archive[0] != right.archive[0]
        or left.companion != right.archive[4].lower()
        or right.companion != left.archive[4].lower()
    ):
        raise RowProviderError(f"{cell}: conflicting reciprocal spot archive digests")


def validate_paired_archives(
    windows: Mapping[str, AdmittedWindow], registry: CapabilityDescriptorRegistry
) -> None:
    """Compare evidence only where both admitted scopes select the same UTC day and symbol."""
    from joseph_dal.admission import AdmissionError

    paired = [
        window
        for cap, window in windows.items()
        if registry.for_capability(cap).policy.paired_archive
    ]
    if len(paired) < 2:
        return
    selected: dict[_SpotScope, _CellInventory | None] = {}
    for window in paired:
        for scoped in window.result.revisions:
            inventory = scoped.revision._coverage_memo.get(_PAIR_MEMO, {})
            for cell in scoped.scope:
                key = (cell.day, cell.symbol)
                entry = inventory.get(cell)
                if key in selected:
                    other = selected[key]
                    if entry is None or other is None:
                        raise AdmissionError(f"{cell}: missing paired archive evidence")
                    try:
                        _check_reciprocal(cell, entry, other)
                    except RowProviderError as exc:
                        raise AdmissionError(str(exc)) from exc
                selected[key] = entry


def acquire_crypto_spot_pair(
    minute_registration: BatchProviderRegistration,
    trade_registration: BatchProviderRegistration,
    *,
    minute_demand: Iterable[CoverageCell],
    trade_demand: Iterable[CoverageCell],
    target_dir: Path,
) -> tuple[Path, Path]:
    """Dispatch explicitly authorized spot cells and atomically publish both revisions."""
    from joseph_dal.publish import _publish_no_replace, publish_revision
    from joseph_dal.row_registration import _Export, validate_intervals
    from joseph_dal.schemas import default_registry
    from joseph_dal.verify import admit_receipt_file

    minute = _spot_pair_spec(minute_registration, CRYPTO_SPOT_MINUTE)
    trade = _spot_pair_spec(trade_registration, CRYPTO_SPOT_TRADE)
    fetch_pair = minute.fetch_pair
    if (
        minute.provider_id == trade.provider_id
        or fetch_pair is None
        or fetch_pair is not trade.fetch_pair
        or minute.pair_source_identity != trade.pair_source_identity
    ):
        raise RowProviderError("spot pair registrations must share a versioned source and callback")
    minute_cells, trade_cells = frozenset(minute_demand), frozenset(trade_demand)
    trade_by_scope = {(cell.day, cell.symbol): cell for cell in trade_cells}
    if (
        not minute_cells
        or {(cell.day, cell.symbol) for cell in minute_cells} != trade_by_scope.keys()
    ):
        raise RowProviderError("spot pairing requires both explicit demands for the same UTC cells")
    validate_intervals(minute, minute_cells)
    validate_intervals(trade, trade_cells)

    minute_rows, trade_rows = fetch_pair(minute_cells, trade_cells)
    minute_pairs = _archive_pairs(minute, minute_cells, minute_rows)
    trade_pairs = _archive_pairs(trade, trade_cells, trade_rows)
    del minute_rows, trade_rows
    summaries = {scope: SpotDaySummary() for scope in trade_by_scope}
    with spot_decimal_context():
        trade_evidence = validate_crypto_history(
            trade_cells, trade_pairs, archive_binding=trade.archive_binding, summaries=summaries
        )
        minute_evidence = validate_crypto_history(
            minute_cells, minute_pairs, archive_binding=minute.archive_binding, summaries=summaries
        )
    for cell, bars in minute_evidence.items():
        _check_reciprocal(cell, bars, trade_evidence[trade_by_scope[cell.day, cell.symbol]])
    del summaries

    target_dir = Path(target_dir)
    target_dir.mkdir(parents=True, exist_ok=True)
    schema = default_registry()
    with TemporaryDirectory(prefix=".spot-pair-", dir=target_dir) as hidden:
        stage = Path(hidden) / "revisions"
        stage.mkdir()
        records = []
        for spec, pairs in ((minute, minute_pairs), (trade, trade_pairs)):
            cap = spec.capability_id
            descriptor = schema.for_capability(cap)
            writer = _Export(
                spec,
                descriptor.schema_version,
                pairs,
                date.max,
                descriptor.conditional_fields,
                frozenset(),
            )
            records.append(
                publish_revision(writer, cap, None, stage / cap, receipt_name="receipt.json")
            )

        identity = sha256("\n".join(record.to_json() for record in records).encode()).hexdigest()
        destination = target_dir / identity
        try:
            _publish_no_replace(stage, destination)
        except FileExistsError:
            for record in records:
                admit_receipt_file(destination / record.capability_id, "receipt.json", record)
    return destination / CRYPTO_SPOT_MINUTE, destination / CRYPTO_SPOT_TRADE


def _spot_pair_spec(registration: BatchProviderRegistration, capability_id: str) -> RowProviderSpec:
    from joseph_dal.schemas import default_registry

    spec = getattr(registration.provider, "row_spec", None)
    declaration = registration.capabilities.get(capability_id)
    if (
        not isinstance(spec, RowProviderSpec)
        or spec.capability_id != capability_id
        or spec.provider_id != registration.provider_id
        or declaration is None
        or declaration.source != spec.source
        or declaration.schema_version
        != default_registry().for_capability(capability_id).schema_version
        or "live" not in registration.transports
        or "file" not in registration.transports
        or getattr(registration.provider, "published_only", False)
        or registration._transport_budget is not None
    ):
        raise RowProviderError(f"{capability_id} requires an acquisition-enabled row registration")
    return spec


def _archive_pairs(
    spec: RowProviderSpec, cells: frozenset[CoverageCell], rows: Iterable[Row]
) -> list[tuple[CoverageCell, Row]]:
    requested = {cell: cell for cell in cells}
    return [(requested.get(cell, cell), row) for cell, row in iter_cells(spec, rows)]
