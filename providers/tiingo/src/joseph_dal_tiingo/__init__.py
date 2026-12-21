"""Tiingo daily prices, held in memory unless explicitly published by a licensed user."""

from __future__ import annotations

import json
import math
import re
import threading
import time
import warnings
from collections.abc import Mapping
from dataclasses import dataclass
from datetime import date
from pathlib import Path
from typing import Any, cast
from urllib.error import HTTPError, URLError
from urllib.parse import urlencode
from urllib.request import HTTPRedirectHandler, Request, build_opener

from joseph_api import AuthDeclaration, Credentials, RevisionRecord

from joseph_dal import locate
from joseph_dal.protocols import CapabilityDeclaration, Window


class _NoRedirect(HTTPRedirectHandler):
    def redirect_request(
        self, req: Request, fp: Any, code: int, msg: str, headers: Any, newurl: str
    ) -> None:
        return None


@dataclass(frozen=True)
class InstrumentMapping:
    """Caller-verified mapping, valid only over the indicated inclusive dates."""

    symbol: str
    ticker: str
    start: date
    end: date

    def __post_init__(self) -> None:
        if not re.fullmatch(r"(?:NASDAQ|NYSE|NYSE_ARCA)\.[A-Z0-9][A-Z0-9.\-]*", self.symbol):
            raise ValueError("unsupported exchange-qualified symbol")
        if not re.fullmatch(r"[A-Za-z0-9][A-Za-z0-9-]*", self.ticker):
            raise ValueError("invalid Tiingo ticker")
        if type(self.start) is not date or type(self.end) is not date or self.end < self.start:
            raise ValueError("invalid mapping interval")


def _check_days(mapping: InstrumentMapping, days: set[date]) -> None:
    if not isinstance(mapping, InstrumentMapping):
        raise TypeError("an explicit instrument mapping is required")
    if not days or any(
        type(day) is not date or not mapping.start <= day <= mapping.end for day in days
    ):
        raise ValueError("requested dates must be within the mapping interval")


class TiingoProvider:
    provider_id = "tiingo"
    auth = AuthDeclaration(provider="tiingo", fields=("token",), allow_environment=True)
    transports = ("live", "file")
    replay_policy = "idempotent_refetch"
    # Hosts that cannot persist Tiingo rows admit this provider in memory only; file
    # preflight and persistent caches refuse it unless export is explicitly configured.
    memory_batch = True
    cache_default = False
    capabilities = (
        CapabilityDeclaration(
            capability_id="daily_bars",
            source="tiingo",
            schema_version="tiingo-daily-raw-adjusted-v2",
            history_mode="by_date",
        ),
    )

    def __init__(self, credentials: Credentials) -> None:
        self._credentials = credentials
        self._last_request = 0.0
        self._lock = threading.Lock()
        self._export_config: tuple[InstrumentMapping, frozenset[date], float] | None = None

    def configure_export(
        self,
        mapping: InstrumentMapping,
        days: set[date],
        *,
        enable_persistent_cache: bool = False,
        interval: float = 1.0,
    ) -> None:
        """Opt in to persistent export only when the user's source rights permit it."""
        if enable_persistent_cache is not True:
            raise ValueError(
                "persistent Tiingo export requires explicit opt-in and appropriate source rights"
            )
        if (
            not isinstance(mapping, InstrumentMapping)
            or not days
            or any(type(day) is not date or not mapping.start <= day <= mapping.end for day in days)
        ):
            raise ValueError("invalid export mapping or dates")
        self._export_config = (mapping, frozenset(days), interval)

    def daily(
        self,
        mapping: InstrumentMapping | None = None,
        days: set[date] | None = None,
        *,
        symbols: list[InstrumentMapping] | None = None,
        interval: float = 1.0,
        include_actions: bool = False,
    ) -> list[dict[str, object]]:
        """Fetch explicit trading dates into memory; caller must verify the mapping and dates."""
        if days is None:
            raise ValueError("Explicit trading dates required")
        if symbols is not None:
            if mapping is not None or not symbols:
                raise ValueError("Expected distinct mappings or a single mapping")
            # Validate the entire batch before the first quota-consuming request.
            seen_symbols: set[str] = set()
            seen_tickers: set[str] = set()
            for m in symbols:
                _check_days(m, days)
                ticker = m.ticker.upper()
                if m.symbol in seen_symbols or ticker in seen_tickers:
                    raise ValueError("Expected distinct mappings or a single mapping")
                seen_symbols.add(m.symbol)
                seen_tickers.add(ticker)
            return [
                row
                for m in symbols
                for row in self._daily(
                    m, days, interval=interval, warn_no_cache=True, include_actions=include_actions
                )
            ]
        if mapping is None:
            raise ValueError("Explicit instrument mapping required")
        return self._daily(
            mapping, days, interval=interval, warn_no_cache=True, include_actions=include_actions
        )

    def _daily(
        self,
        mapping: InstrumentMapping,
        days: set[date],
        *,
        interval: float = 1.0,
        warn_no_cache: bool,
        include_actions: bool = False,
    ) -> list[dict[str, object]]:
        _check_days(mapping, days)
        if type(interval) not in (int, float) or not math.isfinite(interval) or interval < 0:
            raise ValueError("interval must be finite and nonnegative")
        token = self._credentials.field("token")
        if not token:
            raise ValueError("missing Tiingo token")
        if warn_no_cache:
            warnings.warn(
                "Tiingo persistent cache is disabled: Starter terms prohibit persistent storage.",
                UserWarning,
                stacklevel=3,
            )
        url = (
            "https://api.tiingo.com/tiingo/daily/"
            + mapping.ticker
            + "/prices?"
            + urlencode({"startDate": min(days).isoformat(), "endDate": max(days).isoformat()})
        )
        request = Request(
            url, headers={"Authorization": "Token " + token, "Accept": "application/json"}
        )
        try:
            with self._lock:
                wait = interval - (time.monotonic() - self._last_request)
                if wait > 0:
                    time.sleep(wait)
                self._last_request = time.monotonic()
                with build_opener(_NoRedirect()).open(request, timeout=30) as response:
                    data = json.load(response)
        except HTTPError as exc:
            raise RuntimeError(f"Tiingo request failed with HTTP {exc.code}") from None
        except (URLError, OSError, ValueError):
            raise RuntimeError("Tiingo request failed") from None
        if not isinstance(data, list):
            raise TypeError("invalid Tiingo response")
        result: dict[date, dict[str, object]] = {}
        seen: set[date] = set()
        for item in data:
            if not isinstance(item, dict) or not isinstance(item.get("date"), str):
                raise TypeError("invalid Tiingo row")
            try:
                day = date.fromisoformat(item["date"][:10])
            except ValueError:
                raise ValueError("invalid Tiingo row date") from None
            if day < min(days) or day > max(days) or day in seen:
                raise ValueError("unexpected or duplicate Tiingo row")
            seen.add(day)
            if day not in days:
                continue
            values = {
                name: cast("int | float", item.get(name))
                for name in ("open", "high", "low", "close", "volume")
            }
            if any(
                type(v) not in (int, float) or not math.isfinite(v) or v < 0
                for v in values.values()
            ):
                raise ValueError("invalid Tiingo daily values")
            if (
                not values["low"]
                <= min(values["open"], values["close"])
                <= max(values["open"], values["close"])
                <= values["high"]
                or values["low"] == 0
            ):
                raise ValueError("invalid Tiingo price range")
            adj = item.get("adjClose")
            if adj is None:
                adj = math.nan
            elif type(adj) not in (int, float) or not math.isfinite(adj) or adj < 0:
                raise ValueError("invalid Tiingo adjusted close")
            extra = {}
            if include_actions:
                dividend, split = item.get("divCash"), item.get("splitFactor")
                if (
                    any(
                        type(v) not in (int, float) or not math.isfinite(v)
                        for v in (dividend, split)
                    )
                    or dividend < 0
                    or split <= 0
                ):
                    raise ValueError("invalid Tiingo corporate actions")
                extra = {"dividend": dividend, "split": split}
            result[day] = {
                "symbol": mapping.symbol,
                "date": day.isoformat(),
                "source": "tiingo",
                "price_basis": "unadjusted",
                "adj_close": adj,
                "open_interest": math.nan,
                "extra": extra,
                **values,
            }
        if set(result) != days:
            raise ValueError("Tiingo returned incomplete daily coverage")
        return [result[day] for day in sorted(result)]

    def export(self, capability: str, window: Window | None, out_dir: Path) -> RevisionRecord:
        if capability != "daily_bars" or window is None or self._export_config is None:
            raise ValueError("daily export requires an explicit window and persistent opt-in")
        mapping, days, interval = self._export_config
        if window.end < window.start or any(not window.start <= day <= window.end for day in days):
            raise ValueError("export dates must be inside the requested window")
        rows = self._daily(mapping, set(days), interval=interval, warn_no_cache=False)
        for row in rows:
            row["mapping"] = {
                "ticker": mapping.ticker,
                "start": mapping.start.isoformat(),
                "end": mapping.end.isoformat(),
            }
        from joseph_dal_tiingo.cache import _Batch

        return _Batch(rows).export(capability, window, out_dir)

    def locate(self, record: RevisionRecord, root: Path) -> Path:
        return locate(record, root)

    @staticmethod
    def validate_daily_universe(config: Mapping[str, Any]) -> bool:
        """Admit a host's daily universe against its declared in-memory settings.

        The host passes its configuration as a mapping. Every universe symbol needs exactly
        one caller-verified mapping, the replay window must lie inside every mapping interval,
        and no persistent admission setting may be present. Any other shape is refused before
        a request is made.
        """
        try:
            dal = config["dal"]
            if any(
                dal.get(key)
                for key in (
                    "cache_dir",
                    "revisions",
                    "replay_manifests",
                    "expected_records",
                    "corporate_actions",
                )
            ) or list(dal["sources"].get("daily_bars", ())) != ["tiingo"]:
                return False
            settings = dal["providers"]["tiingo"]
            if settings.get("cache", False) is not False:
                return False
            for source in dal["sources"].get("trading_calendar", ()):
                if dal["providers"][source].get("calendar") != settings.get("calendar"):
                    return False
            declared = memory.mappings(settings)
            universe = [item["symbol"] for item in config["universe"]]
            if not universe or len(set(universe)) != len(universe):
                return False
            if {item.symbol for item in declared} != set(universe):
                return False
            start, end = (
                date.fromisoformat(str(config["start"])),
                date.fromisoformat(str(config["end"])),
            )
            if any(item.start > start or item.end < end for item in declared):
                return False
            calendar = settings.get("calendar")
            return isinstance(calendar, str) and bool(calendar.strip())
        except (AttributeError, KeyError, TypeError, ValueError):
            return False

    def memory_sources(self, capability: str, settings: Mapping[str, Any]) -> Any:
        """Build the in-memory source for one capability from the host's settings."""
        if capability != "daily_bars":
            raise ValueError(f"Tiingo serves no {capability} capability in memory")
        return memory.daily_source(self, settings)


# memory imports this module's classes, so it is imported after they exist.
from . import memory

# Register cache.row_provider explicitly with caller-verified mappings and credentials.
# Entry-point discovery selects the in-memory provider.
DAL_PROVIDERS = {
    "tiingo": TiingoProvider,
    "exchange_calendars": memory.ExchangeCalendarsMemoryProvider,
}
