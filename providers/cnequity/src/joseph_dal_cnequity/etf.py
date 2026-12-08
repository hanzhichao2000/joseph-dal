"""ETF bundle assembly from a separately configured CNEquity runtime."""

from __future__ import annotations

import json
import math
import re
import subprocess
import tempfile
from collections.abc import Mapping
from dataclasses import dataclass
from datetime import date, timedelta
from pathlib import Path
from types import MappingProxyType
from typing import Any

import pyarrow.parquet as pq

from joseph_dal.protocols import Window

from .etf_inventory import write_dividend_evidence

ETF_CAPABILITY = "etf_daily_inputs"
ETF_SCHEMA = "cne-etf-inputs-v1"
_NATIVE_FILES = {
    "daily_bars": "daily-bars.parquet",
    "instruments": "instruments.parquet",
    "trading_calendar": "trading-calendar.parquet",
}
_RETURN_DEPENDENCIES = {"daily_bars", "instruments", "adj_factors", "corporate_actions"}
_REQUIRED_REVISIONS = _RETURN_DEPENDENCIES | {"trading_calendar"}
_SUPPORTED_VERSION = "0.25.0"

# Run inside the selected source environment. No source package is needed in DAL.
_SOURCE_QUERY = """
import json
import sys
from datetime import date
from importlib.metadata import version
from pathlib import Path

import polars as pl
from cnequity.config import load_config
from cnequity.query import load, load_with_receipt
from cnequity.storage.catalog_bridge import export_dataset

request = json.loads(sys.argv[1])
source_version = version('cnequity')
if source_version != request['source_version']:
    raise RuntimeError('CNEquity runtime version does not match the configured version')
cfg = load_config(Path(request['config_path']))
if Path(cfg.data_root).resolve() != Path(request['lake_root']).resolve():
    raise RuntimeError('CNEquity config does not resolve to the expected ETF lake root')
revision_map = request['revision_map']
query = dict(start=request['start'], end=request['end'], symbols=request['symbols'], config=cfg)
read = load_with_receipt('daily_bars', adjust='total_return', strict_adj=True,
                         require_replayable=True, revision_map=revision_map, **query)
read.frame.sort(['symbol', 'trade_date']).write_parquet(request['destination'])
actions = load('corporate_actions', end=request['end'], symbols=request['symbols'],
               config=cfg, revision=revision_map['corporate_actions'])
start = date.fromisoformat(request['start'])
end = date.fromisoformat(request['end'])
prior_payouts = actions.filter((pl.col('action_type') == 'cash_dividend') &
                               (pl.col('ex_date') < start) &
                               pl.col('payment_date').is_between(start, end))
if prior_payouts.height:
    raise ValueError('ETF bundle cannot qualify a pre-window ex-date paid inside the window')
actions = actions.filter(pl.col('ex_date').is_between(start, end))
if actions.filter(pl.col('action_type') != 'cash_dividend').height:
    raise ValueError('ETF bundle cannot qualify non-cash corporate actions')
native_revisions = {}
for name in ('daily_bars', 'instruments', 'trading_calendar'):
    bounds = {} if name == 'instruments' else {'start': start, 'end': end}
    native = export_dataset(cfg, name, Path(request['native_dir']), **bounds)
    native_revisions[name] = native['revision_id']
print(json.dumps({'source_version': source_version, 'receipt': read.receipt,
                  'actions': actions.to_dicts(), 'native_revisions': native_revisions}, default=str))
"""


@dataclass(frozen=True)
class EtfBundleConfig:
    """Explicit runtime and trusted pins for an opt-in ETF export."""

    python_bin: str
    config_path: Path
    lake_root: Path
    source_version: str
    symbols: tuple[str, ...]
    revision_map: Mapping[str, str]
    inventory_path: Path
    inventory_digest: str

    def __post_init__(self) -> None:
        if self.source_version != _SUPPORTED_VERSION:
            raise ValueError(f"ETF bundles require CNEquity {_SUPPORTED_VERSION}")
        if not all(
            path.is_absolute() for path in (Path(self.python_bin), self.config_path, self.lake_root)
        ):
            raise ValueError("ETF source interpreter, config, and lake paths must be absolute")
        if (
            not self.symbols
            or any(not isinstance(symbol, str) or not symbol.strip() for symbol in self.symbols)
            or len(set(self.symbols)) != len(self.symbols)
        ):
            raise ValueError("ETF symbols must be nonempty and unique")
        if set(self.revision_map) != _REQUIRED_REVISIONS or any(
            not isinstance(pin, str) or not pin.strip() for pin in self.revision_map.values()
        ):
            raise ValueError("ETF export requires exact source revision pins for all five inputs")
        if re.fullmatch(r"[a-f0-9]{64}", self.inventory_digest) is None:
            raise ValueError("ETF inventory digest must be a lowercase SHA-256")
        object.__setattr__(self, "symbols", tuple(self.symbols))
        object.__setattr__(self, "revision_map", MappingProxyType(dict(self.revision_map)))


def _read_source(
    config: EtfBundleConfig, window: Window, destination: Path, native_dir: Path
) -> dict[str, Any]:
    request = {
        "config_path": str(config.config_path),
        "lake_root": str(config.lake_root),
        "native_dir": str(native_dir),
        "source_version": config.source_version,
        "start": window.start.isoformat(),
        "end": window.end.isoformat(),
        "symbols": config.symbols,
        "revision_map": {key: config.revision_map[key] for key in sorted(_RETURN_DEPENDENCIES)},
        "destination": str(destination),
    }
    proc = subprocess.run(
        [config.python_bin, "-I", "-c", _SOURCE_QUERY, json.dumps(request)],
        capture_output=True,
        text=True,
        check=True,
    )
    report = json.loads(proc.stdout)
    if not isinstance(report, dict):
        raise TypeError("ETF source returned an invalid response")
    return report


def _validate_receipt(
    report: dict[str, Any], config: EtfBundleConfig, window: Window, row_count: int
) -> None:
    if report.get("source_version") != config.source_version:
        raise ValueError("ETF source runtime version does not match")
    receipt = report.get("receipt")
    if not isinstance(receipt, dict):
        raise TypeError("ETF source receipt is missing")
    request = {
        "start": window.start.isoformat(),
        "end": window.end.isoformat(),
        "symbols": list(config.symbols),
        "adjust": "total_return",
        "strict_adj": True,
    }
    coverage = receipt.get("coverage")
    if (
        receipt.get("schema_version") != 1
        or receipt.get("dataset") != "daily_bars"
        or receipt.get("request") != request
        or receipt.get("replayable") is not True
        or receipt.get("unpinned_datasets") != []
        or not isinstance(coverage, dict)
        or coverage.get("requested_start") != request["start"]
        or coverage.get("requested_end") != request["end"]
        or coverage.get("row_count") != row_count
    ):
        raise ValueError("ETF source receipt does not match the requested input scope")
    dependencies = receipt.get("dependencies")
    if not isinstance(dependencies, dict) or set(dependencies) != _RETURN_DEPENDENCIES:
        raise ValueError("ETF source receipt is missing its exact dependencies")
    for name, dependency in dependencies.items():
        if (
            not isinstance(dependency, dict)
            or dependency.get("revision_id") != config.revision_map[name]
        ):
            raise ValueError(f"ETF source receipt revision does not match the pin for {name}")


def _check_native_revisions(report: dict[str, Any], config: EtfBundleConfig) -> None:
    revisions = report.get("native_revisions")
    if not isinstance(revisions, dict) or set(revisions) != set(_NATIVE_FILES):
        raise ValueError("ETF native export returned incomplete revision pins")
    for name in _NATIVE_FILES:
        if revisions[name] != config.revision_map[name]:
            raise ValueError(f"ETF native revision does not match the pin for {name}")


def _native_table(config: EtfBundleConfig, native_dir: Path, name: str) -> Any:
    paths = sorted((native_dir / name).rglob("*.parquet"))
    if not paths:
        raise ValueError(f"ETF native export produced no files for {name}")
    filters = None if name == "trading_calendar" else [("symbol", "in", list(config.symbols))]
    return pq.read_table(paths, filters=filters)


def _sessions(calendar: Any, window: Window) -> set[date]:
    days = {}
    for row in calendar.select(["trade_date", "is_trading"]).to_pylist():
        day, flag = row["trade_date"], row["is_trading"]
        if type(day) is not date or type(flag) is not bool or day in days:
            raise ValueError("ETF calendar contains an invalid or duplicate date")
        days[day] = flag
    expected = {
        window.start + timedelta(days=offset)
        for offset in range((window.end - window.start).days + 1)
    }
    trading = {day for day, flag in days.items() if flag}
    if days.keys() != expected or not trading:
        raise ValueError("ETF calendar does not cover the exact requested window")
    return trading


def _check_instruments(instruments: Any, symbols: tuple[str, ...]) -> None:
    rows = instruments.select(["symbol", "asset_type"]).to_pylist()
    if (
        len(rows) != len(symbols)
        or {row["symbol"] for row in rows} != set(symbols)
        or any(row["asset_type"] != "etf" for row in rows)
    ):
        raise ValueError("ETF export requires a unique ETF instrument for each requested symbol")


def _check_prices(raw: Any, derived: Any, symbols: tuple[str, ...], trading: set[date]) -> None:
    def closes(table: Any, *, adjusted: bool) -> dict[tuple[str, date], float]:
        columns = ["symbol", "trade_date", "close"]
        if adjusted:
            columns += ["adj_close", "adj_is_exact"]
        values = {}
        for row in table.select(columns).to_pylist():
            key = row["symbol"], row["trade_date"]
            close = row["close"]
            if key in values or close is None or not math.isfinite(close) or close <= 0:
                raise ValueError("ETF prices contain an invalid or duplicate native close")
            if adjusted:
                price = row["adj_close"]
                if (
                    row["adj_is_exact"] is not True
                    or price is None
                    or not math.isfinite(price)
                    or price <= 0
                ):
                    raise ValueError("ETF total-return export contains an invalid adjusted close")
            values[key] = close
        return values

    raw_closes = closes(raw, adjusted=False)
    if raw_closes.keys() != {(symbol, day) for symbol in symbols for day in trading}:
        raise ValueError("ETF raw closes do not match the symbol/session scope")
    if closes(derived, adjusted=True) != raw_closes:
        raise ValueError("ETF total-return close keys or native prices differ from the raw export")


def stage_etf_bundle(config: EtfBundleConfig, window: Window, destination: Path) -> None:
    """Stage the bundle in an unpublished directory owned by the provider."""
    total_return = destination / "total-return.parquet"
    with tempfile.TemporaryDirectory(dir=destination.parent) as tmp:
        native_dir = Path(tmp)
        report = _read_source(config, window, total_return, native_dir)
        result = pq.read_table(total_return)
        _validate_receipt(report, config, window, result.num_rows)
        _check_native_revisions(report, config)
        native = {name: _native_table(config, native_dir, name) for name in _NATIVE_FILES}
    actions = report.get("actions")
    if not isinstance(actions, list) or any(not isinstance(row, dict) for row in actions):
        raise ValueError("ETF source cash-event read is unavailable")
    trading = _sessions(native["trading_calendar"], window)
    _check_instruments(native["instruments"], config.symbols)
    _check_prices(native["daily_bars"], result, config.symbols, trading)
    write_dividend_evidence(
        source_rows=actions,
        destination=destination,
        inventory_path=config.inventory_path,
        inventory_digest=config.inventory_digest,
        actions_revision=config.revision_map["corporate_actions"],
        symbols=config.symbols,
        window=window,
    )
    sorting = {
        "daily_bars": [("symbol", "ascending"), ("trade_date", "ascending")],
        "instruments": [("symbol", "ascending")],
        "trading_calendar": [("trade_date", "ascending")],
    }
    for name, filename in _NATIVE_FILES.items():
        pq.write_table(native[name].sort_by(sorting[name]), destination / filename)
    wrapper = {
        "source_version": config.source_version,
        "source_receipt": report["receipt"],
        "native_revisions": {name: config.revision_map[name] for name in _NATIVE_FILES},
        "dividend_inventory_digest": config.inventory_digest,
    }
    (destination / "source-receipt.json").write_text(
        json.dumps(wrapper, sort_keys=True), encoding="utf-8"
    )
