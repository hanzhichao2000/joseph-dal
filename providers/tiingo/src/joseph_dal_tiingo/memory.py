"""In-memory Batch sources: Tiingo daily rows with actions and real exchange sessions.

Both sources serve a demand from memory and never touch a cache or work directory.
The daily source maps each internal symbol to the caller-verified Tiingo ticker, requests
every demanded session explicitly and requires a Tiingo adjusted close for every row.
The session close stamped on each row is a replay assumption taken from the exchange
calendar; it is not a receipt record and proves nothing about historical availability.
"""

from __future__ import annotations

from collections.abc import Iterator, Mapping, Sequence
from datetime import UTC, date, datetime, time, timedelta
from math import isfinite
from typing import Any

from joseph_dal.coverage import CoverageCell
from joseph_dal.protocols import CapabilityDeclaration

from . import InstrumentMapping, TiingoProvider

DAILY_CAPABILITY = "daily_bars"
CALENDAR_CAPABILITY = "trading_calendar"
DAILY_SCHEMA = "tiingo-daily-memory-v1"
CALENDAR_SCHEMA = "exchange-calendars-sessions-v1"
DAILY_DECLARATION = CapabilityDeclaration(
    capability_id=DAILY_CAPABILITY,
    source="tiingo",
    schema_version=DAILY_SCHEMA,
    history_mode="by_date",
)
CALENDAR_DECLARATION = CapabilityDeclaration(
    capability_id=CALENDAR_CAPABILITY,
    source="exchange_calendars",
    schema_version=CALENDAR_SCHEMA,
    history_mode="by_date",
)


class ExchangeCalendarSessions:
    """Sessions and scheduled closes of one exchange calendar, imported on first use.

    Early closes and daylight saving follow the calendar itself. Each close is a UTC
    instant because every DAL event time is UTC.
    """

    def __init__(self, name: str) -> None:
        if not isinstance(name, str) or not name.strip():
            raise ValueError("an exchange calendar name is required")
        try:
            import exchange_calendars as xc  # type: ignore[import-not-found]
        except ImportError as exc:
            raise ImportError(
                "exchange_calendars is required for in-memory Tiingo sessions; install "
                "exchange-calendars (for example exchange-calendars==4.13.4)"
            ) from exc
        self.name = name
        self._xc = xc

    def sessions(self, first: date, last: date) -> dict[date, datetime]:
        """Scheduled closes keyed by session date over the inclusive civil range."""
        if last < first:
            raise ValueError("calendar range end precedes its start")
        try:
            calendar = self._xc.get_calendar(
                self.name, start=first.isoformat(), end=(last + timedelta(days=1)).isoformat()
            )
        except Exception as exc:  # the calendar's own "no sessions" error
            if type(exc).__name__ == "NoSessionsError":
                return {}
            raise
        closes: dict[date, datetime] = {}
        for session, close in zip(calendar.sessions, calendar.closes, strict=True):
            day = date(session.year, session.month, session.day)
            if day > last:
                continue
            instant = close.to_pydatetime()
            if instant.utcoffset() is None:
                raise ValueError("exchange calendar returned a naive session close")
            closes[day] = instant.astimezone(UTC)
        return closes


def _mapping_date(value: object) -> date:
    if type(value) is date:
        return value
    if isinstance(value, str):
        parsed = date.fromisoformat(value)
        if parsed.isoformat() == value:
            return parsed
    raise ValueError("mapping dates must use YYYY-MM-DD")


def mappings(settings: Mapping[str, Any]) -> tuple[InstrumentMapping, ...]:
    """Caller-verified symbol-to-ticker mappings from host settings."""
    rows = settings.get("mappings")
    if not isinstance(rows, Sequence) or isinstance(rows, (str, bytes)) or not rows:
        raise ValueError("in-memory daily bars require explicit symbol-to-ticker mappings")
    result = []
    for row in rows:
        if not isinstance(row, Mapping) or set(row) != {"symbol", "ticker", "start", "end"}:
            raise ValueError("each mapping declares symbol, ticker, start and end")
        try:
            if not isinstance(row["symbol"], str) or not isinstance(row["ticker"], str):
                raise TypeError("symbol and ticker must be strings")
            result.append(
                InstrumentMapping(
                    symbol=row["symbol"],
                    ticker=row["ticker"],
                    start=_mapping_date(row["start"]),
                    end=_mapping_date(row["end"]),
                )
            )
        except (KeyError, TypeError, ValueError) as exc:
            raise ValueError(f"invalid Tiingo mapping: {exc}") from exc
    symbols = [item.symbol for item in result]
    tickers = [item.ticker.upper() for item in result]
    if len(set(symbols)) != len(symbols) or len(set(tickers)) != len(tickers):
        raise ValueError("Tiingo mappings must have distinct symbols and tickers")
    return tuple(result)


def _daily_row(item: Mapping[str, Any], day: date, close: datetime) -> dict[str, Any]:
    adjusted = item["adj_close"]
    if (
        isinstance(adjusted, bool)
        or not isinstance(adjusted, (int, float))
        or not isfinite(adjusted)
        or adjusted <= 0
    ):
        raise ValueError(f"Tiingo returned no usable adjusted close for {item['symbol']} {day}")
    actions = item["extra"]
    dividend, split = actions["dividend"], actions["split"]
    stamp = close.isoformat()
    row: dict[str, Any] = {
        "symbol": item["symbol"],
        "subject": item["symbol"],
        "day": day.isoformat(),
        "date": day.isoformat(),
        "asset_type": "ETF",
        "source": "tiingo",
        "price_basis": "unadjusted",
        "adj_close_basis": "vendor",
        "open": item["open"],
        "high": item["high"],
        "low": item["low"],
        "close": item["close"],
        "volume": item["volume"],
        "adj_close": adjusted,
        "dividend": dividend,
        "split": split,
        # The original replication credits a distribution on its ex-date when no payment
        # date is known. Tiingo publishes none, so that assumption is made explicit here.
        "payment": day.isoformat() if dividend else None,
        "tradable": True,
        "timestamp": stamp,
        "known_at": stamp,
        "availability_convention": "assumed_session_close_not_observed_arrival",
    }
    if split != 1:
        row["round_up"] = False
    return row


class TiingoDailyMemorySource:
    """``daily_bars`` rows from ``TiingoProvider.daily(..., include_actions=True)``."""

    provider_id = "tiingo"
    declaration = DAILY_DECLARATION
    availability = "assumed_session_close"

    def __init__(
        self, provider: TiingoProvider, mappings: Sequence[InstrumentMapping], calendar: str
    ) -> None:
        self._provider = provider
        self._mappings = tuple(mappings)
        self._calendar = ExchangeCalendarSessions(calendar)

    def rows(
        self, demand: frozenset[CoverageCell]
    ) -> Iterator[tuple[CoverageCell, datetime, Mapping[str, Any]]]:
        if not demand or any(cell.day is None or cell.symbol is None for cell in demand):
            raise ValueError("daily demand requires dated symbols")
        by_symbol = {mapping.symbol: mapping for mapping in self._mappings}
        symbols = {cell.symbol for cell in demand}
        if missing := symbols - by_symbol.keys():
            raise ValueError(f"no verified Tiingo mapping for {', '.join(sorted(missing))}")
        days = sorted({cell.day for cell in demand})
        for cell in demand:
            mapping = by_symbol[cell.symbol]
            if not mapping.start <= cell.day <= mapping.end:
                raise ValueError("requested dates must be within each mapping interval")
        closes = self._calendar.sessions(days[0], days[-1])
        if any(day not in closes for day in days):
            raise ValueError("a demanded day is not a session of the exchange calendar")
        for symbol in sorted(symbols):
            symbol_days = {cell.day for cell in demand if cell.symbol == symbol}
            for item in self._provider.daily(
                mapping=by_symbol[symbol], days=symbol_days, include_actions=True
            ):
                day = date.fromisoformat(str(item["date"])[:10])
                yield (
                    CoverageCell(DAILY_CAPABILITY, day, item["symbol"]),
                    closes[day],
                    _daily_row(item, day, closes[day]),
                )


class ExchangeCalendarMemorySource:
    """``trading_calendar`` rows: one civil day per cell with the exchange's session flag."""

    provider_id = "exchange_calendars"
    declaration = CALENDAR_DECLARATION
    availability = "scheduled_calendar"

    def __init__(self, calendar: str) -> None:
        self._calendar = ExchangeCalendarSessions(calendar)

    def rows(
        self, demand: frozenset[CoverageCell]
    ) -> Iterator[tuple[CoverageCell, datetime, Mapping[str, Any]]]:
        days = sorted(cell.day for cell in demand if cell.day is not None)
        closes = self._calendar.sessions(days[0], days[-1])
        for day in days:
            stamp = datetime.combine(day, time.min, tzinfo=UTC)
            yield (
                CoverageCell(CALENDAR_CAPABILITY, day, None),
                stamp,
                {
                    "trade_date": day,
                    "day": day,
                    "is_trading": day in closes,
                    "timestamp": stamp,
                },
            )


class ExchangeCalendarsMemoryProvider:
    """Registered ``exchange_calendars`` source: session flags only, never prices."""

    provider_id = "exchange_calendars"
    memory_batch = True
    cache_default = False
    transports = ("live",)
    replay_policy = "idempotent_refetch"
    capabilities = (CALENDAR_DECLARATION,)

    def memory_sources(self, capability: str, settings: Mapping[str, Any]) -> Any:
        if capability != CALENDAR_CAPABILITY:
            raise ValueError(f"exchange_calendars serves no {capability} capability")
        calendar = settings.get("calendar")
        if not isinstance(calendar, str) or not calendar.strip():
            raise ValueError("exchange_calendars requires the calendar name")
        return ExchangeCalendarMemorySource(calendar)


def daily_source(provider: TiingoProvider, settings: Mapping[str, Any]) -> TiingoDailyMemorySource:
    calendar = settings.get("calendar")
    if not isinstance(calendar, str) or not calendar.strip():
        raise ValueError("in-memory daily bars require the exchange calendar name")
    return TiingoDailyMemorySource(provider, mappings(settings), calendar)


__all__ = [
    "CALENDAR_CAPABILITY",
    "CALENDAR_DECLARATION",
    "CALENDAR_SCHEMA",
    "DAILY_CAPABILITY",
    "DAILY_DECLARATION",
    "DAILY_SCHEMA",
    "ExchangeCalendarMemorySource",
    "ExchangeCalendarSessions",
    "ExchangeCalendarsMemoryProvider",
    "TiingoDailyMemorySource",
    "daily_source",
    "mappings",
]
