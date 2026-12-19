"""File-only daily ETF replay from independently pinned source and event evidence."""

from __future__ import annotations

import json
import math
import os
import re
from collections.abc import Collection, Iterator, Mapping
from datetime import UTC, date, datetime, time, timedelta
from decimal import Decimal
from pathlib import Path
from typing import Any, cast

import pyarrow.parquet as pq
from joseph_api import RevisionRecord

from joseph_dal.coverage import Coverage, CoverageCell
from joseph_dal.protocols import CapabilityDeclaration
from joseph_dal.verify import AdmittedRevision, admit_receipt_file

SOURCE = "cnequity-daily"
SCHEMA = "1"
CAPABILITY = "daily_bars"
RECEIPT = "daily_bars.revision.json"
_ROW = re.compile(r"(\d{4}-\d\d-\d\d) (\d{4}-\d\d-\d\d) 每10份派现金([\d.]+)元 (\d{4}-\d\d-\d\d)")


def _distributions(html: str, ticker: str) -> Iterator[tuple[str, str, Decimal, str]]:
    """Require a single complete table in the supported archive layout."""
    tables = [
        table
        for table in re.findall(r"<table\b[^>]*>(.*?)</table>", html, re.IGNORECASE | re.DOTALL)
        if "权益登记日" in table
    ]
    if len(tables) != 1 or ticker not in html:
        raise ValueError("invalid action archive")
    table = tables[0]
    rows = re.findall(r"<tr\b[^>]*>(.*?)</tr>", table, re.IGNORECASE | re.DOTALL)
    if not rows or len(rows) != len(re.findall(r"<tr\b", table, re.IGNORECASE)):
        raise ValueError("malformed distribution table")
    if "权益登记日" not in rows[0] or "除息日" not in rows[0]:
        raise ValueError("unsupported distribution header")
    for row in rows[1:]:
        text = " ".join(re.sub(r"<[^>]+>", " ", row).split())
        match = _ROW.fullmatch(re.sub(r"^\d{4}年 ", "", text))
        if not match:
            raise ValueError("unrecognized distribution row")
        record, ex, amount, payment = match.groups()
        yield record, ex, Decimal(amount) / 10, payment


def _unique_object(pairs: list[tuple[str, Any]]) -> dict[str, Any]:
    result: dict[str, Any] = {}
    for key, value in pairs:
        if key in result:
            raise ValueError("duplicate JSON key")
        result[key] = value
    return result


def _json(revision: Any, path: str) -> Any:
    with revision.open_verified(path) as file:
        return json.load(file, object_pairs_hook=_unique_object)


def _rows(revision: Any, dataset: str) -> Iterator[dict[str, Any]]:
    paths = sorted(
        f.path
        for f in revision.record.files
        if f.path.startswith(f"lake/{dataset}/") and f.path.endswith(".parquet")
    )
    if not paths:
        raise ValueError(f"missing {dataset} source")
    for path in paths:
        with revision.open_verified(path) as file:
            yield from pq.read_table(file).to_pylist()


def _snapshot(
    revision: Any,
) -> tuple[
    dict[tuple[str, date], tuple[float, int | float]],
    dict[str, date],
    dict[tuple[date, str], dict[str, Any]],
]:
    record = revision.record
    if (record.capability_id, record.source, record.schema_version) != (
        CAPABILITY,
        SOURCE,
        SCHEMA,
    ) or record.window is None:
        raise ValueError("daily revision identity mismatch")
    meta = _json(revision, "daily-metadata.json")
    inventory = _json(revision, "action-inventory.json")
    if not isinstance(meta, dict) or not isinstance(inventory, dict):
        raise TypeError("invalid daily evidence")
    start, end = record.window.start, record.window.end
    symbols = meta.get("symbols")
    if not isinstance(symbols, dict) or not symbols or len(set(symbols.values())) != len(symbols):
        raise ValueError("symbol mapping must be nonempty and unique")
    if any(
        not isinstance(k, str) or not k or not isinstance(v, str) or not v
        for k, v in symbols.items()
    ):
        raise ValueError("invalid symbol mapping")
    native = {v: k for k, v in symbols.items()}
    flags: dict[date, bool] = {}
    for row in _rows(revision, "trading_calendar"):
        day, flag = row.get("trade_date"), row.get("is_trading")
        if type(day) is not date or type(flag) is not bool or (day in flags and flags[day] != flag):
            raise ValueError("invalid or conflicting calendar")
        flags[day] = flag
    if not all(start + timedelta(days=i) in flags for i in range((end - start).days + 1)):
        raise ValueError("calendar does not cover the daily window")
    sessions = {d for d, flag in flags.items() if flag and start <= d <= end}
    listing: dict[str, date] = {}
    for row in _rows(revision, "instruments"):
        symbol = native.get(row.get("symbol"))
        if symbol is None:
            continue
        listed, delisted = row.get("list_date"), row.get("delist_date")
        if (
            symbol in listing
            or row.get("asset_type") != "etf"
            or type(listed) is not date
            or (delisted is not None and (type(delisted) is not date or delisted <= end))
        ):
            raise ValueError("invalid or unsupported ETF instrument")
        listing[symbol] = listed
    if set(listing) != set(symbols):
        raise ValueError("missing ETF instrument")
    halts: set[tuple[str, date]] = set()
    seen_status: set[tuple[str, date]] = set()
    for row in _rows(revision, "trading_status"):
        symbol, day, flag = (
            native.get(row.get("symbol")),
            row.get("trade_date"),
            row.get("is_trading"),
        )
        if symbol is None:
            continue
        if type(day) is not date or type(flag) is not bool or (symbol, day) in seen_status:
            raise ValueError("invalid or duplicate trading status")
        seen_status.add((symbol, day))
        if not flag and start <= day <= end:
            if day not in sessions:
                raise ValueError("halt outside trading session")
            halts.add((symbol, day))
    for source in ("halts", "conversions"):
        coverage = meta.get("coverage", {}).get(source)
        if coverage != {
            "start": start.isoformat(),
            "end": end.isoformat(),
            "complete": True,
        }:
            raise ValueError(f"missing independent {source} coverage declaration")
    expected_halts = {(x["symbol"], date.fromisoformat(x["day"])) for x in meta["halts"]}
    if len(expected_halts) != len(meta["halts"]) or halts != expected_halts:
        raise ValueError("halt evidence mismatch")
    terms: dict[tuple[date, str], dict[str, Any]] = {(d, s): {"tradable": False} for s, d in halts}
    inventories = inventory.get("symbols")
    if not isinstance(inventories, dict) or set(inventories) != set(symbols):
        raise ValueError("action coverage missing")
    for symbol, evidence in inventories.items():
        if (
            evidence.get("start") != start.isoformat()
            or evidence.get("end") != end.isoformat()
            or evidence.get("complete") is not True
            or not isinstance(evidence.get("events"), list)
            or not isinstance(evidence.get("conversions"), list)
        ):
            raise ValueError("action coverage incomplete")
        page = evidence.get("archive")
        if not isinstance(page, str) or page not in {f.path for f in record.files}:
            raise ValueError("missing action archive")
        with revision.open_verified(page) as file:
            html = file.read().decode("utf-8")
        found = sorted(
            row
            for row in _distributions(html, symbols[symbol].split(".")[0])
            if start <= date.fromisoformat(row[1]) <= end
        )
        expected = sorted(
            (x["record"], x["ex"], Decimal(str(x["cash"])), x["payment"])
            for x in evidence["events"]
        )
        if found != expected or len({x[1] for x in found}) != len(found):
            raise ValueError("action inventory differs from archived announcements")
        for record_day, ex, cash, payment in found:
            day = date.fromisoformat(ex)
            if (
                day not in sessions
                or date.fromisoformat(payment) not in sessions
                or date.fromisoformat(payment) < day
                or cash <= 0
                or not any(d < day for d, flag in flags.items() if flag)
                or max(d for d, flag in flags.items() if flag and d < day).isoformat() != record_day
            ):
                raise ValueError("invalid distribution")
            key = (day, symbol)
            if key in terms:
                raise ValueError("conflicting daily terms")
            terms[key] = {"dividend": float(cash * 10) / 10, "payment": payment}
    for evidence in inventories.values():
        for item in evidence["conversions"]:
            ratio = item["split"]
            if (
                type(item["round_up"]) is not bool
                or type(ratio) not in (int, float)
                or not math.isfinite(ratio)
                or ratio <= 0
                or not start <= date.fromisoformat(item["day"]) <= end
            ):
                raise ValueError("invalid independent conversion evidence")
    declared_conversions = [
        (item["symbol"], item["day"], Decimal(str(item["split"])), item["round_up"])
        for item in meta["conversions"]
    ]
    verified_conversions = [
        (symbol, item["day"], Decimal(str(item["split"])), item["round_up"])
        for symbol, evidence in inventories.items()
        for item in evidence["conversions"]
    ]
    if (
        len(set(declared_conversions)) != len(declared_conversions)
        or len(set(verified_conversions)) != len(verified_conversions)
        or set(declared_conversions) != set(verified_conversions)
    ):
        raise ValueError("conversion inventory differs from daily metadata")
    for action in meta["conversions"]:
        key = (date.fromisoformat(action["day"]), action["symbol"])
        if (
            key in terms
            or key[1] not in symbols
            or key[0] not in sessions
            or type(action["round_up"]) is not bool
            or type(action["split"]) not in (int, float)
            or not math.isfinite(action["split"])
            or action["split"] <= 0
        ):
            raise ValueError("invalid conversion evidence")
        terms[key] = {"split": action["split"], "round_up": action["round_up"]}
    bars: dict[tuple[str, date], tuple[float, int | float]] = {}
    bar_key: tuple[str, date]
    for row in _rows(revision, "daily_bars"):
        symbol, day = native.get(row.get("symbol")), row.get("trade_date")
        if symbol is None or type(day) is not date or not start <= day <= end:
            continue
        bar_key = (symbol, day)
        close, volume = row.get("close"), row.get("volume")
        if bar_key in bars or type(close) not in (int, float) or type(volume) not in (int, float):
            raise ValueError("invalid or duplicate daily bar")
        close, volume = float(cast(float, close)), cast(int | float, volume)
        if not math.isfinite(close) or not math.isfinite(volume) or close <= 0 or volume < 0:
            raise ValueError("invalid or duplicate daily bar")
        bars[bar_key] = (close, volume)
    expected_cells = {
        (s, d) for s in symbols for d in sessions if d >= listing[s] and (s, d) not in halts
    }
    if bars.keys() != expected_cells:
        raise ValueError("daily bar coverage differs from listings and halts")
    tolerance_value = meta.get("price_tolerance")
    if type(tolerance_value) not in (int, float):
        raise ValueError("an explicit price tolerance is required")
    tolerance = float(cast(float, tolerance_value))
    if not math.isfinite(tolerance) or not 0 < tolerance < 1:
        raise ValueError("an explicit price tolerance is required")
    previous: dict[str, float] = {}
    for (symbol, day), (close, _) in sorted(
        bars.items(), key=lambda item: (item[0][1], item[0][0])
    ):
        action = terms.get((day, symbol), {})
        if symbol in previous:
            basis = previous[symbol] - action.get("dividend", 0.0)
            if basis <= 0 or abs(close * action.get("split", 1.0) / basis - 1) > tolerance:
                raise ValueError("unexplained price change after daily terms")
        previous[symbol] = close
    for (day, symbol), action in terms.items():
        if "tradable" not in action and (symbol, day) not in bars:
            raise ValueError("daily term does not have a bar")
    return bars, listing, terms


def _configured(config: Mapping[str, Any]) -> tuple[AdmittedRevision, list[str]]:
    dal = config.get("dal", {})
    revisions = dal.get("revisions", {}).get(CAPABILITY, [])
    expected = dal.get("expected_records", {}).get(CAPABILITY)
    universe = config.get("universe")
    if (
        not isinstance(revisions, list)
        or len(revisions) != 1
        or not expected
        or not isinstance(universe, list)
    ):
        raise ValueError("daily revision, independent expected record and universe required")
    root, pin = Path(revisions[0]), Path(expected)
    if not root.is_absolute() or not pin.is_absolute():
        raise ValueError("daily revision paths must be absolute")
    lexical_root = Path(os.path.abspath(root))
    lexical_pin = Path(os.path.abspath(pin))
    if (
        lexical_pin.is_relative_to(lexical_root)
        or pin.resolve().is_relative_to(root.resolve())
        or pin.samefile(root / RECEIPT)
    ):
        raise ValueError("expected record must be independent of the revision")
    expected_record = RevisionRecord.model_validate_json(pin.read_text())
    revision = admit_receipt_file(root, RECEIPT, expected_record)
    _, listing, _ = _snapshot(revision)
    symbols = [
        item["symbol"]
        for item in universe
        if isinstance(item, Mapping) and isinstance(item.get("symbol"), str)
    ]
    if (
        len(symbols) != len(universe)
        or not symbols
        or len(set(symbols)) != len(symbols)
        or not set(symbols) <= listing.keys()
    ):
        raise ValueError("universe outside admitted ETF scope")
    return revision, symbols


class CnequityDailyBatchProvider:
    provider_id = "cnequity_daily"
    requires_expected_record = True
    single_revision = True
    transports = ("file",)
    receipt_name = RECEIPT
    capabilities = (
        CapabilityDeclaration(
            capability_id=CAPABILITY,
            schema_version=SCHEMA,
            source=SOURCE,
            history_mode="by_date",
        ),
    )

    @staticmethod
    def compatible(revision: AdmittedRevision) -> bool:
        record = revision.record
        return (record.capability_id, record.source, record.schema_version) == (
            CAPABILITY,
            SOURCE,
            SCHEMA,
        )

    @staticmethod
    def closed_week_before() -> date:
        today = date.today()
        return today - timedelta(days=today.weekday())

    @staticmethod
    def validate_daily_universe(config: Mapping[str, Any]) -> bool:
        try:
            _configured(config)
            return True
        except (ValueError, OSError):
            return False

    @staticmethod
    def daily_terms(
        config: Mapping[str, Any],
    ) -> tuple[dict[str, date], dict[tuple[date, str], dict[str, Any]]]:
        listings, events, _ = CnequityDailyBatchProvider.verified_daily_terms(config)
        return listings, events

    @staticmethod
    def verified_daily_terms(
        config: Mapping[str, Any],
    ) -> tuple[dict[str, date], dict[tuple[date, str], dict[str, Any]], RevisionRecord]:
        """Bind complete per-symbol action coverage to the admitted daily revision."""
        revision, symbols = _configured(config)
        _, listing, terms = _snapshot(revision)
        return (
            {s: listing[s] for s in symbols},
            {k: v for k, v in terms.items() if k[1] in symbols},
            revision.record,
        )

    @staticmethod
    def coverage(revision: AdmittedRevision) -> Coverage:
        bars, _, _ = _snapshot(revision)
        return Coverage(
            SOURCE,
            SCHEMA,
            frozenset(CoverageCell(CAPABILITY, d, s) for s, d in bars),
            True,
        )

    @staticmethod
    def iter_events(revision: AdmittedRevision, capability: str) -> Any:
        yield from CnequityDailyBatchProvider.iter_events_scoped(
            revision,
            capability,
            cells=CnequityDailyBatchProvider.coverage(revision).cells,
        )

    @staticmethod
    def iter_events_scoped(
        revision: AdmittedRevision, capability: str, *, cells: Collection[CoverageCell]
    ) -> Any:
        if capability != CAPABILITY:
            raise ValueError("daily capability mismatch")
        bars, _, _ = _snapshot(revision)
        for (symbol, day), (close, volume) in sorted(
            bars.items(), key=lambda pair: (pair[0][1], pair[0][0])
        ):
            cell = CoverageCell(CAPABILITY, day, symbol)
            if cell in cells:
                moment = datetime.combine(day, time(7), UTC)
                stamp = moment.isoformat()
                yield (
                    cell,
                    moment,
                    {
                        "day": day.isoformat(),
                        "subject": symbol,
                        "symbol": symbol,
                        "asset_type": "ETF",
                        "timestamp": stamp,
                        "known_at": stamp,
                        "close": close,
                        "volume": volume,
                    },
                )


def publish_daily_revision(
    lake: Path,
    archives: Path,
    metadata: Path,
    inventory: Path,
    destination: Path,
    *,
    start: date,
    end: date,
) -> RevisionRecord:
    """Publish a frozen revision after checking source and independent action inventory.

    The caller owns the source provenance and must retain a separate expected record.
    No live download or inference of absent corporate actions is performed.
    """
    import hashlib
    import shutil

    from joseph_api import RevisionFile, RevisionWindow

    from joseph_dal.protocols import Window
    from joseph_dal.publish import publish_revision

    class Staging:
        def export(self, capability: str, window: Window | None, out_dir: Path) -> RevisionRecord:
            if capability != CAPABILITY or window is None or window.end < window.start:
                raise ValueError("invalid daily publication window")
            sources: list[tuple[Path, str]] = []
            for group in (
                "daily_bars",
                "instruments",
                "trading_calendar",
                "trading_status",
            ):
                files = sorted((lake / group).rglob("*.parquet"))
                if not files:
                    raise ValueError(f"missing source dataset {group}")
                sources.extend(
                    (p, f"lake/{group}/{p.relative_to(lake / group).as_posix()}") for p in files
                )
            files = sorted(archives.glob("*.html"))
            if not files:
                raise ValueError("missing archived announcements")
            sources.extend((p, f"notices/{p.name}") for p in files)
            sources.extend(
                (
                    (metadata, "daily-metadata.json"),
                    (inventory, "action-inventory.json"),
                )
            )
            entries = []
            for source, name in sources:
                if source.is_symlink() or not source.is_file():
                    raise ValueError("source file must be regular and unlinked")
                target = out_dir / name
                target.parent.mkdir(parents=True, exist_ok=True)
                shutil.copyfile(source, target)
                content = target.read_bytes()
                entries.append(
                    RevisionFile(
                        path=name,
                        digest=hashlib.sha256(content).hexdigest(),
                        size=len(content),
                    )
                )
            files_record = tuple(entries)
            digest = RevisionRecord.compute_content_digest(CAPABILITY, SCHEMA, SOURCE, files_record)
            record = RevisionRecord(
                capability_id=CAPABILITY,
                schema_version=SCHEMA,
                source=SOURCE,
                revision_id=f"{CAPABILITY}:{digest}",
                content_digest=digest,
                files=files_record,
                window=RevisionWindow(start=window.start, end=window.end),
            )

            class Staged:
                def __init__(self) -> None:
                    self.record = record

                def open_verified(self, name: str) -> Any:
                    return (out_dir / name).open("rb")

            _snapshot(Staged())
            return record

    return publish_revision(
        Staging(),
        CAPABILITY,
        Window(start=start, end=end),
        Path(destination),
        receipt_name=RECEIPT,
    )


def publish_calendar_revision(
    source: Path, destination: Path, *, start: date, end: date
) -> RevisionRecord:
    """Publish a frozen calendar with explicit complete civil-day coverage."""
    import hashlib
    import shutil

    from joseph_api import RevisionFile, RevisionWindow

    from joseph_dal.protocols import Window
    from joseph_dal.publish import publish_revision

    class Staging:
        def export(self, capability: str, window: Window | None, out_dir: Path) -> RevisionRecord:
            if capability != "trading_calendar" or window is None or window.end < window.start:
                raise ValueError("invalid calendar publication window")
            paths = sorted(Path(source).rglob("*.parquet"))
            if not paths:
                raise ValueError("missing calendar source")
            entries = []
            flags: dict[date, bool] = {}
            for path in paths:
                if path.is_symlink() or not path.is_file():
                    raise ValueError("calendar source must be regular and unlinked")
                name = f"trading_calendar/{path.relative_to(source).as_posix()}"
                target = out_dir / name
                target.parent.mkdir(parents=True, exist_ok=True)
                shutil.copyfile(path, target)
                content = target.read_bytes()
                entries.append(
                    RevisionFile(
                        path=name,
                        digest=hashlib.sha256(content).hexdigest(),
                        size=len(content),
                    )
                )
                for row in pq.read_table(target).to_pylist():
                    day, flag = row.get("trade_date"), row.get("is_trading")
                    if (
                        type(day) is not date
                        or type(flag) is not bool
                        or (day in flags and flags[day] != flag)
                    ):
                        raise ValueError("invalid or conflicting calendar")
                    flags[day] = flag
            if not all(
                window.start + timedelta(days=i) in flags
                for i in range((window.end - window.start).days + 1)
            ):
                raise ValueError("calendar does not cover requested window")
            files = tuple(entries)
            schema, source_name = "cne-contract-0.25.0", "cnequity@0.25.0"
            digest = RevisionRecord.compute_content_digest(capability, schema, source_name, files)
            return RevisionRecord(
                capability_id=capability,
                schema_version=schema,
                source=source_name,
                revision_id=f"{capability}:{digest}",
                content_digest=digest,
                files=files,
                window=RevisionWindow(start=window.start, end=window.end),
            )

    return publish_revision(
        Staging(),
        "trading_calendar",
        Window(start=start, end=end),
        Path(destination),
        receipt_name="trading_calendar.revision.json",
    )
