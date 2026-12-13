from __future__ import annotations

import hashlib
import importlib.metadata
import json
import runpy
import subprocess
import sys
from dataclasses import replace
from datetime import date
from pathlib import Path
from types import ModuleType, SimpleNamespace

import pyarrow as pa
import pyarrow.parquet as pq
import pytest
from joseph_dal_cnequity import CnequityProvider, EtfBundleConfig
from joseph_dal_cnequity.etf import _SOURCE_QUERY

from joseph_dal.protocols import Window
from joseph_dal.verify import admit_receipt_file

_CAPABILITY = "etf_daily_inputs"
_WINDOW = Window(start=date(2030, 1, 7), end=date(2030, 1, 8))
_SYMBOL = "ETF1"


def test_file_only_batch_decoder_is_registered_without_live_runtime() -> None:
    import joseph_dal_cnequity

    from joseph_dal.batch import discover_batch_providers

    registrations = discover_batch_providers([joseph_dal_cnequity])
    decoder = registrations["cnequity_etf"]
    assert decoder.transports == ("file",)
    assert decoder.capabilities[_CAPABILITY].source == "cnequity@0.25.0"


def test_file_only_batch_decoder_exposes_offline_read_methods() -> None:
    from inspect import getattr_static

    from joseph_dal_cnequity import CnequityEtfBatchProvider

    for method in ("compatible", "coverage", "iter_events", "closed_week_before"):
        assert isinstance(getattr_static(CnequityEtfBatchProvider, method, None), staticmethod)


def test_file_decoder_validates_and_reads_exported_snapshot(
    monkeypatch: pytest.MonkeyPatch, etf_request: EtfBundleConfig, tmp_path: Path
) -> None:
    from joseph_dal_cnequity import CnequityEtfBatchProvider

    _install_source(monkeypatch, etf_request)
    root = tmp_path / "revision"
    record = CnequityProvider(cne_bin="native-cne", etf_bundle=etf_request).export(
        _CAPABILITY, _WINDOW, root
    )
    admitted = admit_receipt_file(root, f"{_CAPABILITY}.revision.json", record)
    assert CnequityEtfBatchProvider.compatible(admitted)
    assert len(CnequityEtfBatchProvider.coverage(admitted).cells) == 2
    events = list(CnequityEtfBatchProvider.iter_events(admitted, _CAPABILITY))
    assert len(events) == 2
    assert events[0][1].isoformat() == "2030-01-07T07:00:00+00:00"
    assert events[0][2]["adj_is_exact"] is True
    assert len(CnequityEtfBatchProvider.calendar(admitted)) == 2


def test_file_decoder_requires_caller_expected_record(
    monkeypatch: pytest.MonkeyPatch, etf_request: EtfBundleConfig, tmp_path: Path
) -> None:
    import joseph_dal_cnequity

    from joseph_dal.batch import discover_batch_providers, select_preflight
    from joseph_dal.coverage import CoverageCell
    from joseph_dal.exceptions import RevisionVerificationError

    _install_source(monkeypatch, etf_request)
    root = tmp_path / "revision"
    record = CnequityProvider(cne_bin="native-cne", etf_bundle=etf_request).export(
        _CAPABILITY, _WINDOW, root
    )
    provider = joseph_dal_cnequity.CnequityEtfBatchProvider
    registrations = discover_batch_providers(
        [joseph_dal_cnequity], trusted_local_providers={"cnequity_etf": provider}
    )
    demand = {CoverageCell(_CAPABILITY, _WINDOW.start, _SYMBOL)}
    with pytest.raises(ValueError, match="expected record"):
        select_preflight(
            demand, ["cnequity_etf"], registrations, work_dir=tmp_path, revisions=(root,)
        )
    _, result = select_preflight(
        demand,
        ["cnequity_etf"],
        registrations,
        work_dir=tmp_path,
        revisions=(root,),
        expected_record=record,
    )
    assert result.manifest["status"] == "success"
    wrong = record.model_copy(update={"source": "wrong"})
    with pytest.raises(RevisionVerificationError):
        select_preflight(
            demand,
            ["cnequity_etf"],
            registrations,
            work_dir=tmp_path,
            revisions=(root,),
            expected_record=wrong,
        )


def test_direct_preflight_requires_independent_caller_pin(
    monkeypatch: pytest.MonkeyPatch, etf_request: EtfBundleConfig, tmp_path: Path
) -> None:
    from joseph_dal_cnequity import CnequityEtfBatchProvider

    from joseph_dal.coverage import CoverageCell
    from joseph_dal.exceptions import RevisionVerificationError
    from joseph_dal.preflight import SourceSpec, preflight
    from joseph_dal.preflight_cache import cached_preflight
    from joseph_dal.streaming import open_stream

    _install_source(monkeypatch, etf_request)
    root = tmp_path / "revision"
    record = CnequityProvider(cne_bin="native-cne", etf_bundle=etf_request).export(
        _CAPABILITY, _WINDOW, root
    )

    class DirectProvider(CnequityEtfBatchProvider):
        source = record.source
        schema_version = record.schema_version
        read_policy = "local_first"
        on_gap = "reject"

    demand = {CoverageCell(_CAPABILITY, _WINDOW.start, _SYMBOL)}
    provider = DirectProvider()
    provider.expected_record = record
    explicit = SourceSpec(provider, revisions=(root,))
    with pytest.raises(ValueError, match="expected record"):
        preflight(demand, explicit, persist_manifest=False)
    with pytest.raises(ValueError, match="expected record"):
        preflight(demand, SourceSpec(DirectProvider, revisions=(root,)), persist_manifest=False)
    with pytest.raises(ValueError, match="expected record"):
        cached_preflight(demand, provider, tmp_path / "empty-cache", persist_manifest=False)
    result = preflight(demand, explicit, expected_record=record, persist_manifest=False)
    stream = open_stream(result.revisions, _CAPABILITY)
    assert stream.next()["symbol"] == _SYMBOL
    replay = SourceSpec(provider, manifest=result.manifest)
    with pytest.raises(ValueError, match="expected record"):
        preflight(demand, replay, persist_manifest=False)
    wrong = record.model_copy(update={"source": "wrong"})
    with pytest.raises(RevisionVerificationError):
        preflight(demand, explicit, expected_record=wrong, persist_manifest=False)
    with pytest.raises(ValueError, match="expected record mismatch"):
        preflight(demand, replay, expected_record=wrong, persist_manifest=False)
    assert preflight(demand, replay, expected_record=record, persist_manifest=False).revisions


def test_narrow_scope_keeps_published_distribution_once(
    monkeypatch: pytest.MonkeyPatch, etf_request: EtfBundleConfig, tmp_path: Path
) -> None:
    import joseph_dal_cnequity

    from joseph_dal.batch import discover_batch_providers, select_preflight
    from joseph_dal.coverage import CoverageCell
    from joseph_dal.streaming import open_stream

    inventory = json.loads(etf_request.inventory_path.read_text())
    inventory["boundary_events"] = [
        {
            "symbol": _SYMBOL,
            "publication_date": "2030-01-06",
            "record_date": "2030-01-08",
            "ex_date": "2030-01-09",
            "payment_date": "2030-01-10",
            "cash_yuan_per_unit": "0.1",
            "notice_url": "https://example.org/notice",
            "notice_sha256": "a" * 64,
        }
    ]
    etf_request.inventory_path.write_text(json.dumps(inventory))
    etf_request = replace(
        etf_request,
        inventory_digest=hashlib.sha256(etf_request.inventory_path.read_bytes()).hexdigest(),
    )
    _install_source(monkeypatch, etf_request)
    root = tmp_path / "revision"
    record = CnequityProvider(cne_bin="native-cne", etf_bundle=etf_request).export(
        _CAPABILITY, _WINDOW, root
    )
    provider = joseph_dal_cnequity.CnequityEtfBatchProvider
    registrations = discover_batch_providers(
        [joseph_dal_cnequity], trusted_local_providers={"cnequity_etf": provider}
    )
    demand = {CoverageCell(_CAPABILITY, _WINDOW.end, _SYMBOL)}
    _, result = select_preflight(
        demand,
        ["cnequity_etf"],
        registrations,
        work_dir=tmp_path,
        revisions=(root,),
        expected_record=record,
    )
    stream = open_stream(result.revisions, _CAPABILITY)
    events = []
    while stream.peek() is not None:
        events.append(stream.next())
    distributions = [event for event in events if event.get("type") == "distribution"]
    assert len(distributions) == 1
    assert distributions[0]["timestamp"].isoformat() == "2030-01-06T15:59:59.999999+00:00"
    assert distributions[0]["record_date"] == "2030-01-08"
    assert distributions[0]["day"] == date(2030, 1, 6)
    assert distributions[0]["event_id"] == "a" * 64
    assert distributions[0]["amount_per_unit"] == "0.1"


@pytest.mark.parametrize(
    ("field", "value"),
    [
        ("notice_sha256", None),
        ("cash_yuan_per_unit", None),
        ("event_id", "conflict"),
        ("amount_per_unit", "0.2"),
    ],
)
def test_distribution_rejects_missing_or_conflicting_identity_and_amount(
    monkeypatch: pytest.MonkeyPatch,
    etf_request: EtfBundleConfig,
    tmp_path: Path,
    field: str,
    value: object,
) -> None:
    inventory = json.loads(etf_request.inventory_path.read_text())
    event = {
        "symbol": _SYMBOL,
        "publication_date": "2030-01-06",
        "record_date": "2030-01-08",
        "ex_date": "2030-01-09",
        "payment_date": "2030-01-10",
        "cash_yuan_per_unit": "0.1",
        "notice_url": "https://example.org/notice",
        "notice_sha256": "a" * 64,
    }
    event[field] = value
    inventory["boundary_events"] = [event]
    etf_request.inventory_path.write_text(json.dumps(inventory))
    etf_request = replace(
        etf_request,
        inventory_digest=hashlib.sha256(etf_request.inventory_path.read_bytes()).hexdigest(),
    )
    _install_source(monkeypatch, etf_request)
    with pytest.raises(ValueError):
        CnequityProvider(cne_bin="native-cne", etf_bundle=etf_request).export(
            _CAPABILITY, _WINDOW, tmp_path / "out"
        )


def test_decoder_rejects_duplicate_notice_identity(
    monkeypatch: pytest.MonkeyPatch, etf_request: EtfBundleConfig, tmp_path: Path
) -> None:
    from joseph_dal_cnequity import CnequityEtfBatchProvider

    inventory = json.loads(etf_request.inventory_path.read_text())
    event = {
        "symbol": _SYMBOL,
        "publication_date": "2030-01-06",
        "record_date": "2030-01-08",
        "ex_date": "2030-01-09",
        "payment_date": "2030-01-10",
        "cash_yuan_per_unit": "0.1",
        "notice_url": "https://example.org/notice",
        "notice_sha256": "a" * 64,
    }
    inventory["boundary_events"] = [event, {**event, "ex_date": "2030-01-10"}]
    etf_request.inventory_path.write_text(json.dumps(inventory))
    etf_request = replace(
        etf_request,
        inventory_digest=hashlib.sha256(etf_request.inventory_path.read_bytes()).hexdigest(),
    )
    _install_source(monkeypatch, etf_request)
    root = tmp_path / "revision"
    record = CnequityProvider(cne_bin="native-cne", etf_bundle=etf_request).export(
        _CAPABILITY, _WINDOW, root
    )
    revision = admit_receipt_file(root, f"{_CAPABILITY}.revision.json", record)
    with pytest.raises(ValueError, match="event identity"):
        CnequityEtfBatchProvider.coverage(revision)


@pytest.mark.parametrize("same_scope", [True, False])
def test_multiple_etf_scopes_are_rejected_before_any_event(
    monkeypatch: pytest.MonkeyPatch,
    etf_request: EtfBundleConfig,
    tmp_path: Path,
    same_scope: bool,
) -> None:
    import shutil

    import joseph_dal_cnequity

    from joseph_dal.batch import discover_batch_providers, select_preflight
    from joseph_dal.coverage import CoverageCell
    from joseph_dal.streaming import ScopedRevision, open_stream

    inventory = json.loads(etf_request.inventory_path.read_text())
    inventory["boundary_events"] = [
        {
            "symbol": _SYMBOL,
            "publication_date": "2030-01-06",
            "record_date": "2030-01-08",
            "ex_date": "2030-01-09",
            "payment_date": "2030-01-10",
            "cash_yuan_per_unit": "0.1",
            "notice_url": "https://example.org/notice",
            "notice_sha256": "a" * 64,
        }
    ]
    etf_request.inventory_path.write_text(json.dumps(inventory))
    etf_request = replace(
        etf_request,
        inventory_digest=hashlib.sha256(etf_request.inventory_path.read_bytes()).hexdigest(),
    )
    _install_source(monkeypatch, etf_request)
    root = tmp_path / "revision"
    record = CnequityProvider(cne_bin="native-cne", etf_bundle=etf_request).export(
        _CAPABILITY, _WINDOW, root
    )
    second_root = tmp_path / "revision-copy"
    shutil.copytree(root, second_root)
    second_revision = admit_receipt_file(second_root, f"{_CAPABILITY}.revision.json", record)
    provider = joseph_dal_cnequity.CnequityEtfBatchProvider
    registrations = discover_batch_providers(
        [joseph_dal_cnequity], trusted_local_providers={"cnequity_etf": provider}
    )
    first = CoverageCell(_CAPABILITY, _WINDOW.start, _SYMBOL)
    second = first if same_scope else CoverageCell(_CAPABILITY, _WINDOW.end, _SYMBOL)
    _, result = select_preflight(
        {first, second},
        ["cnequity_etf"],
        registrations,
        work_dir=tmp_path,
        revisions=(root,),
        expected_record=record,
    )
    with pytest.raises(ValueError, match="single.*revision"):
        select_preflight(
            {first, second},
            ["cnequity_etf"],
            registrations,
            work_dir=tmp_path,
            revisions=(root, second_root),
            expected_record=record,
        )
    selected = result.revisions[0]
    for decoder in (selected.provider, provider):
        revisions = (
            ScopedRevision(selected.revision, frozenset({first}), decoder),
            ScopedRevision(second_revision, frozenset({second}), decoder),
        )
        emitted = []
        with pytest.raises(ValueError, match="single.*revision"):
            stream = open_stream(iter(revisions), _CAPABILITY, single_revision=True)
            while stream.peek() is not None:
                emitted.append(stream.next())
        assert emitted == []


@pytest.fixture
def etf_request(tmp_path: Path) -> EtfBundleConfig:
    config = tmp_path / "selected.toml"
    config.write_text("", encoding="utf-8")
    inventory = tmp_path / "inventory.json"
    inventory.write_text(
        json.dumps(
            {
                "schema_version": 1,
                "corporate_actions_revision": "actions-test",
                "coverage": [
                    {
                        "symbol": _SYMBOL,
                        "start": "2030-01-07",
                        "end": "2030-01-08",
                        "checked_sources": ["issuer"],
                    }
                ],
                "events": [],
                "boundary_events": [],
            }
        ),
        encoding="utf-8",
    )
    return EtfBundleConfig(
        python_bin=str(tmp_path / "source-python"),
        config_path=config,
        lake_root=tmp_path / "selected-lake",
        source_version="0.25.0",
        symbols=(_SYMBOL,),
        revision_map={
            "daily_bars": "daily-test",
            "adj_factors": "factor-test",
            "corporate_actions": "actions-test",
            "instruments": "instruments-test",
            "trading_calendar": "calendar-test",
        },
        inventory_path=inventory,
        inventory_digest=hashlib.sha256(inventory.read_bytes()).hexdigest(),
    )


def _write_native(config: EtfBundleConfig, destination: Path, scenario: str) -> dict[str, str]:
    data = {
        "daily_bars": {
            "symbol": [_SYMBOL, _SYMBOL, "OTHER"],
            "trade_date": [
                _WINDOW.start,
                _WINDOW.end if scenario != "duplicate_raw" else _WINDOW.start,
                _WINDOW.end,
            ],
            "close": [10.0, 11.0, 20.0],
        },
        "trading_calendar": {
            "trade_date": [_WINDOW.start, _WINDOW.end],
            "is_trading": [True, scenario != "extra_session"],
        },
        "instruments": {"symbol": [_SYMBOL, "OTHER"], "asset_type": ["etf", "stock"]},
    }
    for name, rows in data.items():
        directory = destination / name
        directory.mkdir()
        pq.write_table(pa.table(rows), directory / "native.parquet")
    revisions = {name: config.revision_map[name] for name in data}
    if scenario == "advanced_calendar":
        revisions["trading_calendar"] = "new-calendar-revision"
    return revisions


def _install_source(
    monkeypatch: pytest.MonkeyPatch, config: EtfBundleConfig, scenario: str = "ok"
) -> None:
    def run(cmd: list[str], **kwargs: object) -> subprocess.CompletedProcess[str]:
        assert kwargs == {"capture_output": True, "text": True, "check": True}
        if cmd == ["native-cne", "--version"]:
            return subprocess.CompletedProcess(cmd, 0, stdout="cne version 0.25.0\n")
        assert cmd[:3] == [config.python_bin, "-I", "-c"]
        if scenario == "unavailable_native":
            raise subprocess.CalledProcessError(1, cmd)
        request = json.loads(cmd[-1])
        assert request["config_path"] == str(config.config_path)
        assert request["lake_root"] == str(config.lake_root)
        assert request["source_version"] == config.source_version
        keys = {"daily_bars", "instruments", "adj_factors", "corporate_actions"}
        assert request["revision_map"] == {key: config.revision_map[key] for key in keys}
        assert request["symbols"] == [_SYMBOL]
        assert request["start"] == "2030-01-07" and request["end"] == "2030-01-08"
        derived = {
            "symbol": [_SYMBOL, _SYMBOL],
            "trade_date": [_WINDOW.start, _WINDOW.end],
            "close": [10.0, 11.0 if scenario != "changed_close" else 9.0],
            "adj_close": [100.0, 110.0],
            "adj_is_exact": [True, True],
        }
        if scenario == "duplicate_derived":
            derived["trade_date"] = [_WINDOW.start, _WINDOW.start]
        pq.write_table(pa.table(derived), request["destination"])
        receipt = {
            "schema_version": 1,
            "dataset": "daily_bars",
            "request": dict(
                {k: request[k] for k in ("start", "end", "symbols")},
                adjust="total_return",
                strict_adj=scenario != "changed_request",
            ),
            "dependencies": {
                key: {"revision_id": config.revision_map[key]}
                for key in keys
                if key != "adj_factors" or scenario != "missing_pin"
            },
            "replayable": True,
            "unpinned_datasets": [],
            "coverage": {
                "requested_start": request["start"],
                "requested_end": request["end"],
                "row_count": 2,
            },
        }
        report = {
            "source_version": config.source_version if scenario != "wrong_version" else "0.1",
            "receipt": receipt,
            "actions": [] if scenario != "missing_actions" else None,
            "native_revisions": _write_native(config, Path(request["native_dir"]), scenario),
        }
        return subprocess.CompletedProcess(cmd, 0, stdout=json.dumps(report))

    monkeypatch.setattr(subprocess, "run", run)


def test_etf_bundle_is_opt_in(etf_request: EtfBundleConfig, tmp_path: Path) -> None:
    legacy = CnequityProvider(source_version=etf_request.source_version)
    assert _CAPABILITY not in {capability.capability_id for capability in legacy.capabilities}
    with pytest.raises(ValueError, match="unknown cnequity dataset"):
        legacy.export(_CAPABILITY, _WINDOW, tmp_path / "out")
    with pytest.raises(ValueError, match="exact source revision pins"):
        replace(etf_request, revision_map={"daily_bars": "daily-test"})


def test_etf_bundle_publishes_atomic_verified_files(
    monkeypatch: pytest.MonkeyPatch, etf_request: EtfBundleConfig, tmp_path: Path
) -> None:
    _install_source(monkeypatch, etf_request)
    provider = CnequityProvider(cne_bin="native-cne", etf_bundle=etf_request)
    assert _CAPABILITY in {capability.capability_id for capability in provider.capabilities}
    out = tmp_path / "out"
    revision = provider.export(_CAPABILITY, _WINDOW, out)
    assert provider.export(_CAPABILITY, _WINDOW, out) == revision
    assert {entry.path for entry in revision.files} == {
        "daily-bars.parquet",
        "dividend-inventory.json",
        "dividends.json",
        "instruments.parquet",
        "source-receipt.json",
        "total-return.parquet",
        "trading-calendar.parquet",
    }
    admitted = admit_receipt_file(out, f"{_CAPABILITY}.revision.json", revision)
    with admitted.open_verified("daily-bars.parquet") as source:
        bars = pq.read_table(source)
    assert bars["symbol"].to_pylist() == [_SYMBOL, _SYMBOL]
    assert bars["close"].to_pylist() == [10.0, 11.0]
    with admitted.open_verified("total-return.parquet") as source:
        assert pq.read_table(source)["adj_close"].to_pylist() == [100.0, 110.0]
    with admitted.open_verified("source-receipt.json") as source:
        receipt = json.load(source)
    assert receipt["native_revisions"]["trading_calendar"] == "calendar-test"
    assert receipt["source_version"] == etf_request.source_version
    assert receipt["dividend_inventory_digest"] == etf_request.inventory_digest
    with admitted.open_verified("dividends.json") as source:
        assert json.load(source)["events"] == []


@pytest.mark.parametrize(
    ("scenario", "error"),
    [
        ("wrong_version", "source runtime version"),
        ("changed_request", "receipt does not match the requested input scope"),
        ("missing_pin", "missing its exact dependencies"),
        ("missing_actions", "cash-event read is unavailable"),
        ("advanced_calendar", "revision does not match the pin for trading_calendar"),
        ("changed_close", "native prices differ from the raw export"),
        ("extra_session", "raw closes do not match the symbol/session scope"),
        ("duplicate_raw", "duplicate native close"),
        ("duplicate_derived", "duplicate native close"),
    ],
)
def test_etf_bundle_refuses_partial_or_mismatched_inputs(
    monkeypatch: pytest.MonkeyPatch,
    etf_request: EtfBundleConfig,
    tmp_path: Path,
    scenario: str,
    error: str,
) -> None:
    _install_source(monkeypatch, etf_request, scenario)
    out = tmp_path / "out"
    with pytest.raises(ValueError, match=error):
        CnequityProvider(cne_bin="native-cne", etf_bundle=etf_request).export(
            _CAPABILITY, _WINDOW, out
        )
    assert not out.exists()
    assert not list(tmp_path.glob(".out.staging-*"))


def test_etf_bundle_refuses_an_unavailable_native_input(
    monkeypatch: pytest.MonkeyPatch, etf_request: EtfBundleConfig, tmp_path: Path
) -> None:
    _install_source(monkeypatch, etf_request, "unavailable_native")
    out = tmp_path / "out"
    with pytest.raises(subprocess.CalledProcessError):
        CnequityProvider(cne_bin="native-cne", etf_bundle=etf_request).export(
            _CAPABILITY, _WINDOW, out
        )
    assert not out.exists()


def test_source_bridge_rejects_a_different_lake_root_before_any_read(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    script = tmp_path / "source-bridge.py"
    script.write_text(_SOURCE_QUERY, encoding="utf-8")
    expected_root = tmp_path / "expected-lake"
    config = ModuleType("cnequity.config")
    config.load_config = lambda _: SimpleNamespace(data_root=tmp_path / "wrong-lake")

    def unexpected_read(*args: object, **kwargs: object) -> None:
        pytest.fail("the source bridge attempted a read from the wrong lake")

    query = ModuleType("cnequity.query")
    query.load = unexpected_read
    query.load_with_receipt = unexpected_read
    catalog = ModuleType("cnequity.storage.catalog_bridge")
    catalog.export_dataset = unexpected_read
    for module in (ModuleType("polars"), config, query, catalog):
        monkeypatch.setitem(sys.modules, module.__name__, module)
    monkeypatch.setattr(importlib.metadata, "version", lambda _: "0.25.0")
    monkeypatch.setattr(
        sys,
        "argv",
        [
            str(script),
            json.dumps(
                {
                    "source_version": "0.25.0",
                    "lake_root": str(expected_root),
                    "config_path": str(tmp_path / "selected.toml"),
                }
            ),
        ],
    )
    with pytest.raises(RuntimeError, match="expected ETF lake root"):
        runpy.run_path(str(script))
