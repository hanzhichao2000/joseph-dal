from __future__ import annotations

import json
from dataclasses import dataclass
from datetime import date, timedelta
from hashlib import sha256
from pathlib import Path
from types import SimpleNamespace
from typing import Any

import pytest

from joseph_dal import cli, select_preflight
from joseph_dal.capability_ids import CANONICAL_CAPABILITY_IDS
from joseph_dal.counters import report_transport_attempt
from joseph_dal.coverage import CoverageCell
from joseph_dal.exceptions import DalHostError
from joseph_dal.export import export_window
from joseph_dal.protocols import CapabilityDeclaration
from joseph_dal.row_provider import RowProviderSpec
from joseph_dal.row_registration import register_row_provider
from joseph_dal.schemas import default_registry
from joseph_dal.streaming import _decode_scoped
from joseph_dal.verify import admit_receipt_file

PAST_WEEK = date(2024, 7, 1)
SIDECARS = {
    ".dal-managed.json",
    ".dal-receipt-proof",
    ".dal-access",
    ".dal-verified",
    ".dal-protected",
}


def namespace(root: Path, provider_id: str) -> Path:
    return root / f"provider-{sha256(provider_id.encode('ascii')).hexdigest()}"


@dataclass
class FixtureHandle:
    provider_id: str
    registration: Any
    calls: list[frozenset[CoverageCell]]
    prices: dict[str, Any]


def make_row_provider(
    provider_id: str,
    capability: str,
    *,
    fetch: Any = None,
    source_identity: str | None = None,
    cache_default: bool = True,
    supported_intervals: tuple[int, ...] = (),
    week: Any = None,
) -> FixtureHandle:
    schema = default_registry().for_capability(capability)
    if capability == "spot-bar":
        fields, pit = ("close", "amount"), ("close",)
    elif capability == "spot-bar-minute":
        fields, pit = ("close",), ()
    elif capability == "future-contract-catalog":
        fields, pit = ("product", "listing_date", "maturity_date"), ()
    elif capability == "execution-costs":
        fields, pit = ("rate", "multiplier"), ()
    elif capability == "trading-calendar":
        fields, pit = ("is_trading",), ()
    else:
        fields, pit = schema.fields, ()
    calls: list[frozenset[CoverageCell]] = []
    state: dict[str, Any] = {"value": 10.0}

    def row_for(cell: CoverageCell) -> dict[str, Any]:
        assert cell.day is not None
        stamp = cell.day.isoformat() + "T00:00:00+00:00"
        base: dict[str, Any] = {
            "day": cell.day.isoformat(),
            "symbol": cell.symbol,
            "known_at": stamp,
        }
        if capability == "spot-bar":
            base.update(close=state["value"] + cell.day.day, amount=100.0)
        elif capability == "spot-bar-minute":
            base.update(
                close=state["value"] + cell.day.day,
                interval=cell.interval,
                timestamp=stamp,
            )
        elif capability == "future-contract-catalog":
            base.update(
                product=cell.symbol,
                listing_date="2023-01-01",
                maturity_date="2025-01-01",
            )
        elif capability == "execution-costs":
            base.update(rate=0.001, multiplier=10.0)
        elif capability == "trading-calendar":
            base["is_trading"] = cell.day.weekday() < 5
        return base

    def default_fetch(cells: frozenset[CoverageCell]) -> list[dict[str, Any]]:
        calls.append(frozenset(cells))
        report_transport_attempt(capability, "ok", "initial", len(cells))
        return [
            row_for(cell)
            for cell in sorted(cells, key=lambda c: (c.day or date.min, c.symbol or ""))
        ]

    interval_ids = ("spot-bar-minute", "future-bar-minute")
    spec = RowProviderSpec(
        provider_id=provider_id,
        capability_id=capability,
        fields=fields,
        pit_fields=pit,
        cell_key=lambda row: CoverageCell(
            capability,
            date.fromisoformat(str(row["day"])[:10]),
            row.get("symbol"),
            row.get("interval") if capability in interval_ids else None,
        ),
        fetch=fetch or default_fetch,
        cache_default=cache_default,
        source_identity=source_identity,
        supported_intervals=supported_intervals
        or ((1, 5) if capability in ("spot-bar-minute", "future-bar-minute") else ()),
    )
    registration = register_row_provider(
        spec, registry=default_registry(), week=week or (lambda: PAST_WEEK)
    )
    handle = FixtureHandle(provider_id, registration, calls, state)
    return handle


def calendar_provider(
    provider_id: str = "fixture-cal",
    holidays: set[date] | None = None,
    fetch: Any = None,
):
    holidays = holidays if holidays is not None else set()

    def default_fetch(cells: frozenset[CoverageCell]) -> list[dict[str, Any]]:
        handle.calls.append(frozenset(cells))
        report_transport_attempt("calendar", "ok", "initial", len(cells))
        return [
            {
                "day": c.day.isoformat(),
                "symbol": None,
                "is_trading": c.day not in holidays and c.day.weekday() < 5,
                "known_at": c.day.isoformat() + "T00:00:00+00:00",
            }
            for c in sorted(cells, key=lambda c: c.day or date.min)
            if c.day is not None
        ]

    handle = make_row_provider(provider_id, "trading-calendar", fetch=fetch or default_fetch)
    return handle


def providers_map(*handles) -> dict[str, Any]:
    return {h.provider_id: h.registration for h in handles}


def read_rows(result: Any, capability: str) -> list[dict[str, Any]]:
    rows: list[dict[str, Any]] = []
    for item in result.revisions:
        for cell, _, row in _decode_scoped(item.provider, item.revision, capability, item.scope):
            if cell in item.scope:
                rows.append(row)
    return rows


def civil_days(start: date, end: date) -> list[date]:
    return [start + timedelta(days=i) for i in range((end - start).days + 1)]


def payload_files(root: Path) -> set[str]:
    return {
        p.relative_to(root).as_posix()
        for p in root.rglob("*")
        if p.is_file() and p.name not in SIDECARS
    }


def test_layout_matches_cache_published_revision(tmp_path):
    bars = make_row_provider("fix-bars", "spot-bar")
    cal = calendar_provider()
    providers = providers_map(bars, cal)
    settings = {"fix-bars": {"cache": True}}
    cells = frozenset(
        CoverageCell("spot-bar", date(2024, 1, 2) + timedelta(days=i), "AAA") for i in range(3)
    )
    cache_root = tmp_path / "cache"
    select_preflight(
        cells,
        ["fix-bars"],
        providers,
        work_dir=tmp_path / "ordinary-work",
        cache_dir=cache_root,
    )
    cache_dir_root = next(namespace(cache_root, "fix-bars").iterdir())
    manifest = export_window(
        "fix-bars",
        "spot-bar",
        start=date(2024, 1, 2),
        end=date(2024, 1, 4),
        symbols=["AAA"],
        providers=providers,
        provider_settings=settings,
        sources={"trading-calendar": ["fixture-cal"]},
        lake_dir=tmp_path / "lake",
    )
    chunk = manifest["chunks"][0]
    exported_root = Path(chunk["revisions"][0]["root"])
    assert exported_root.parent == namespace(tmp_path / "lake", "fix-bars")
    record = admit_receipt_file(exported_root, "receipt.json").record
    cache_record = admit_receipt_file(cache_dir_root, "receipt.json").record
    assert payload_files(exported_root) == {f.path for f in record.files} | {"receipt.json"}
    assert payload_files(cache_dir_root) == {f.path for f in cache_record.files} | {"receipt.json"}
    assert payload_files(exported_root) == payload_files(cache_dir_root)
    assert (exported_root / ".dal-protected").is_file()
    assert json.loads((tmp_path / "lake" / "export-manifest.json").read_text()) == manifest


def test_gap_only_dispatch_and_non_trading_days_excluded(tmp_path):
    bars = make_row_provider("fix-bars", "spot-bar")
    holiday = date(2024, 1, 3)
    cal = calendar_provider(holidays={holiday})
    providers = providers_map(bars, cal)
    lake = tmp_path / "lake"
    covered = frozenset({CoverageCell("spot-bar", date(2024, 1, 2), "AAA")})
    select_preflight(
        covered,
        ["fix-bars"],
        providers,
        work_dir=tmp_path / "seed-work",
        cache_dir=lake,
    )
    bars.calls.clear()
    manifest = export_window(
        "fix-bars",
        "spot-bar",
        start=date(2024, 1, 1),
        end=date(2024, 1, 7),
        symbols=["AAA", "BBB"],
        providers=providers,
        sources={"trading-calendar": ["fixture-cal"]},
        lake_dir=lake,
    )
    days = {c["day"] for c in manifest["chunks"][0]["demand"]}
    assert days == {"2024-01-01", "2024-01-02", "2024-01-04", "2024-01-05"}
    fetched = set().union(*bars.calls)
    fetched_days = {c.day for c in fetched if c.symbol == "AAA"}
    assert fetched_days == {date(2024, 1, 1), date(2024, 1, 4), date(2024, 1, 5)}
    assert holiday not in fetched_days
    assert date(2024, 1, 6) not in fetched_days and date(2024, 1, 7) not in fetched_days
    assert sum(1 for call in bars.calls) == 1


@pytest.mark.parametrize(
    ("capability", "interval", "symbols", "expected_symbol"),
    [
        ("spot-bar", None, ["AAA"], "AAA"),
        ("spot-bar-minute", 1, ["AAA"], "AAA"),
        ("future-contract-catalog", None, ["CFFEX.IF"], "CFFEX.IF"),
        ("execution-costs", None, None, None),
    ],
)
def test_generic_capability_cell_shapes(tmp_path, capability, interval, symbols, expected_symbol):
    bars = make_row_provider("fix-target", capability)
    cal = calendar_provider(holidays={date(2024, 1, 4)})
    providers = providers_map(bars, cal)
    manifest = export_window(
        "fix-target",
        capability,
        start=date(2024, 1, 2),
        end=date(2024, 1, 6),
        symbols=symbols,
        interval=interval,
        providers=providers,
        sources={"trading-calendar": ["fixture-cal"]},
        lake_dir=tmp_path / "lake",
        instrument_kind="etf" if capability == "execution-costs" else None,
    )
    demand = manifest["chunks"][0]["demand"]
    expected_days = {f"2024-01-0{d}" for d in (2, 3, 5)}
    assert {c["day"] for c in demand} == expected_days
    assert {c["symbol"] for c in demand} == {expected_symbol}
    if interval is not None:
        assert {c["interval"] for c in demand} == {interval}
    else:
        assert all("interval" not in c for c in demand)
    assert bars.calls


def _stub_capability_provider(
    provider_id: str, capability: str, *, history_mode: str = "by_date", cache_default: bool = True
) -> SimpleNamespace:
    class LiveClass:
        def __init__(self):
            raise AssertionError("provider activated during refused export")

    LiveClass.cache_default = cache_default
    declaration = CapabilityDeclaration(
        capability_id=capability,
        schema_version="1",
        source=provider_id,
        history_mode=history_mode,
    )
    return SimpleNamespace(
        provider_id=provider_id,
        provider=LiveClass,
        capabilities={capability: declaration},
        cache_default=cache_default,
    )


@pytest.mark.parametrize(
    ("capability", "history_mode", "match"),
    [
        ("corporate-action", "by_date", "event"),
        ("index-constituents", "snapshot_only", "snapshot"),
        ("future-contract-authority", "by_date", "authority"),
    ],
)
def test_unsupported_capabilities_refused_before_data_access(
    tmp_path, capability, history_mode, match
):
    cal = calendar_provider()
    bad = _stub_capability_provider("fix-bad", capability, history_mode=history_mode)
    providers = {"fix-bad": bad, cal.provider_id: cal.registration}
    with pytest.raises((ValueError, DalHostError), match=match):
        export_window(
            "fix-bad",
            capability,
            start=date(2024, 1, 2),
            end=date(2024, 1, 5),
            symbols=["AAA"],
            providers=providers,
            sources={"trading-calendar": ["fixture-cal"]},
            lake_dir=tmp_path / "lake",
        )
    assert cal.calls == []


def test_cache_false_and_missing_symbols_refused_before_data_access(tmp_path):
    bars = make_row_provider("fix-bars", "spot-bar")
    cal = calendar_provider()
    providers = providers_map(bars, cal)
    with pytest.raises((ValueError, DalHostError), match="cache"):
        export_window(
            "fix-bars",
            "spot-bar",
            start=date(2024, 1, 2),
            end=date(2024, 1, 5),
            symbols=["AAA"],
            providers=providers,
            provider_settings={"fix-bars": {"cache": False}},
            sources={"trading-calendar": ["fixture-cal"]},
            lake_dir=tmp_path / "lake",
        )
    with pytest.raises((ValueError, DalHostError), match="symbol"):
        export_window(
            "fix-bars",
            "spot-bar",
            start=date(2024, 1, 2),
            end=date(2024, 1, 5),
            symbols=None,
            providers=providers,
            sources={"trading-calendar": ["fixture-cal"]},
            lake_dir=tmp_path / "lake",
        )
    with pytest.raises((ValueError, DalHostError), match="trading-calendar"):
        export_window(
            "fix-bars",
            "spot-bar",
            start=date(2024, 1, 2),
            end=date(2024, 1, 5),
            symbols=["AAA"],
            providers=providers,
            sources={},
            lake_dir=tmp_path / "lake",
        )
    assert bars.calls == [] and cal.calls == []


def test_day_only_costs_refuses_symbols_and_minute_requires_interval(tmp_path):
    costs = make_row_provider("fix-costs", "execution-costs")
    minute = make_row_provider("fix-minute", "spot-bar-minute")
    cal = calendar_provider()
    providers = providers_map(costs, minute, cal)
    sources = {"trading-calendar": ["fixture-cal"]}
    with pytest.raises((ValueError, DalHostError), match="interval"):
        export_window(
            "fix-minute",
            "spot-bar-minute",
            start=date(2024, 1, 2),
            end=date(2024, 1, 3),
            symbols=["AAA"],
            providers=providers,
            sources=sources,
            lake_dir=tmp_path / "lake",
        )
    with pytest.raises((ValueError, DalHostError), match="symbol"):
        export_window(
            "fix-costs",
            "execution-costs",
            start=date(2024, 1, 2),
            end=date(2024, 1, 3),
            symbols=["AAA"],
            providers=providers,
            sources=sources,
            lake_dir=tmp_path / "lake",
            instrument_kind="etf",
        )
    assert costs.calls == [] and minute.calls == []


def test_cli_export_mirrors_ingest_arguments(tmp_path, monkeypatch):
    bars = make_row_provider("fix-bars", "spot-bar")
    cal = calendar_provider()
    providers = providers_map(bars, cal)
    monkeypatch.setattr(
        "joseph_dal.export.discover_export_providers",
        lambda names, **kwargs: providers,
    )
    config = {
        "dal": {
            "lake_dir": str(tmp_path / "configured-lake"),
            "providers": {"fix-bars": {"cache": True}},
            "sources": {"trading-calendar": ["fixture-cal"]},
        }
    }
    source_data = tmp_path / "source.json"
    source_data.write_text(json.dumps(config))
    rc = cli.main(
        [
            "export",
            "--provider",
            "fix-bars",
            "--capability",
            "spot-bar",
            "--source-data",
            str(source_data),
            "--start",
            "2024-01-02",
            "--end",
            "2024-01-03",
            "--symbols",
            "AAA,BBB",
        ]
    )
    assert rc == 0
    assert (tmp_path / "configured-lake" / "export-manifest.json").is_file()
    assert len(bars.calls) >= 1
    assert CANONICAL_CAPABILITY_IDS.get("spot-bar", "spot-bar") == "spot-bar"


def test_empty_month_chunks_are_skipped(tmp_path):
    bars = make_row_provider("fix-bars", "spot-bar")
    holidays = {date(2024, 1, d) for d in range(27, 32)} | {date(2024, 2, d) for d in (1, 2)}
    cal = calendar_provider(holidays=holidays)
    providers = providers_map(bars, cal)
    manifest = export_window(
        "fix-bars",
        "spot-bar",
        start=date(2024, 1, 27),
        end=date(2024, 2, 5),
        symbols=["AAA"],
        providers=providers,
        sources={"trading-calendar": ["fixture-cal"]},
        lake_dir=tmp_path / "lake",
    )
    assert len(manifest["chunks"]) == 1
    assert manifest["chunks"][0]["window"] == {"start": "2024-02-01", "end": "2024-02-05"}


def test_cli_refusal_returns_nonzero_diagnostic_before_fetch(tmp_path, monkeypatch, capsys):
    bars = make_row_provider("fix-bars", "spot-bar")
    cal = calendar_provider()
    providers = providers_map(bars, cal)
    monkeypatch.setattr(
        "joseph_dal.export.discover_export_providers",
        lambda names, **kwargs: providers,
    )
    source_data = tmp_path / "source.json"
    source_data.write_text(
        json.dumps(
            {
                "dal": {
                    "lake_dir": str(tmp_path / "lake"),
                    "providers": {},
                    "sources": {"trading-calendar": ["fixture-cal"]},
                }
            }
        )
    )
    rc = cli.main(
        [
            "export",
            "--provider",
            "fix-bars",
            "--capability",
            "spot-bar",
            "--source-data",
            str(source_data),
            "--start",
            "2024-01-02",
            "--end",
            "2024-01-03",
        ]
    )
    assert rc == 1
    assert "symbols" in capsys.readouterr().err
    assert bars.calls == [] and cal.calls == []


@pytest.mark.parametrize(
    "override",
    [
        {"symbols": ["BBB"]},
        {"start": date(2024, 1, 3), "end": date(2024, 1, 5)},
        {"start": date(2024, 1, 2), "end": date(2024, 1, 9)},
    ],
)
def test_different_symbols_or_window_same_lake_refused_without_mixing(tmp_path, override):
    from joseph_dal.export import read_export

    bars = make_row_provider("fix-bars", "spot-bar")
    cal = calendar_provider()
    providers = providers_map(bars, cal)
    lake = tmp_path / "lake"
    base_kwargs = {
        "start": date(2024, 1, 2),
        "end": date(2024, 1, 5),
        "symbols": ["AAA"],
        "providers": providers,
        "sources": {"trading-calendar": ["fixture-cal"]},
        "lake_dir": lake,
    }
    first = export_window("fix-bars", "spot-bar", **base_kwargs)
    first_rows = read_export(first, providers, work_dir=tmp_path / "replay-1")
    bars.calls.clear()
    cal.calls.clear()

    with pytest.raises(DalHostError, match="mismatch"):
        export_window("fix-bars", "spot-bar", **{**base_kwargs, **override})

    # Refused before calendar or target data access and manifest untouched.
    assert bars.calls == [] and cal.calls == []
    from joseph_dal.export import EXPORT_MANIFEST_NAME

    saved = json.loads((lake / EXPORT_MANIFEST_NAME).read_text())
    assert saved == first
    assert read_export(saved, providers, work_dir=tmp_path / "replay-2") == first_rows


def test_calendar_cache_false_refused_before_any_provider_call(tmp_path):
    bars = make_row_provider("fix-bars", "spot-bar")
    cal = calendar_provider()
    providers = providers_map(bars, cal)
    with pytest.raises(DalHostError, match="cache"):
        export_window(
            "fix-bars",
            "spot-bar",
            start=date(2024, 1, 2),
            end=date(2024, 1, 5),
            symbols=["AAA"],
            providers=providers,
            provider_settings={"fixture-cal": {"cache": False}},
            sources={"trading-calendar": ["fixture-cal"]},
            lake_dir=tmp_path / "lake",
        )
    assert bars.calls == [] and cal.calls == []


def test_unsupported_minute_interval_refused_before_calendar_calls(tmp_path):
    minute = make_row_provider("fix-minute", "spot-bar-minute", supported_intervals=(5,))
    cal = calendar_provider()
    providers = providers_map(minute, cal)
    with pytest.raises((DalHostError, ValueError), match="interval"):
        export_window(
            "fix-minute",
            "spot-bar-minute",
            start=date(2024, 1, 2),
            end=date(2024, 1, 5),
            symbols=["AAA"],
            interval=1,
            providers=providers,
            sources={"trading-calendar": ["fixture-cal"]},
            lake_dir=tmp_path / "lake",
        )
    assert minute.calls == [] and cal.calls == []


def test_failed_export_records_safe_row_diagnostic(tmp_path):
    from joseph_dal.row_provider import RowProviderError

    detail = "execution-terms CFFEX.IF2611 2026-11-02: invalid fixed_per_lot"

    def invalid(*args, **kwargs):
        raise RowProviderError(detail)

    bars = make_row_provider("fix-bars", "spot-bar", fetch=invalid)
    cal = calendar_provider()
    lake = tmp_path / "lake"
    with pytest.raises(DalHostError):
        export_window(
            "fix-bars",
            "spot-bar",
            start=PAST_WEEK,
            end=PAST_WEEK,
            symbols=["AAA"],
            providers=providers_map(bars, cal),
            sources={"trading-calendar": ["fixture-cal"]},
            lake_dir=lake,
        )
    manifest = json.loads((lake / "export-manifest.json").read_text())
    assert detail in manifest["chunks"][0]["error"]
    assert manifest["chunks"][0]["status"] == "failure"
    assert not list(namespace(lake, "fix-bars").rglob("receipt.json"))
