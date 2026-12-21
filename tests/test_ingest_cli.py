import json
from datetime import date

import pytest
from test_row_registration import make_spec, registry

from joseph_dal import cli
from joseph_dal.coverage import CoverageCell
from joseph_dal.row_registration import register_row_provider


def test_ingest_publishes_preflight_admitted_revision(tmp_path, monkeypatch, capsys):
    spec, calls = make_spec()
    reg = register_row_provider(spec, registry=registry())
    monkeypatch.setattr("joseph_dal.ingest.discover", lambda name: reg)
    monkeypatch.chdir(tmp_path)
    assert (
        cli.main(
            [
                "ingest",
                "--provider",
                "fixture",
                "--capability",
                "daily_bars",
                "--cells",
                '[{"day":"2024-01-02","symbol":"AAA"}]',
            ]
        )
        == 0
    )
    result = json.loads(capsys.readouterr().out)
    assert result["record"]["capability_id"] == "daily_bars"
    assert calls == [frozenset({CoverageCell("daily_bars", date(2024, 1, 2), "AAA")})]
    assert (tmp_path / result["root"] / "receipt.json").exists()


def test_private_layout_option_is_rejected_before_fetch(monkeypatch):
    spec, calls = make_spec()
    monkeypatch.setattr(
        "joseph_dal.ingest.discover", lambda name: register_row_provider(spec, registry=registry())
    )
    with pytest.raises(SystemExit):
        cli.main(
            [
                "ingest",
                "--provider",
                "fixture",
                "--capability",
                "daily_bars",
                "--cells",
                "[]",
                "--layout",
                "private",
            ]
        )
    assert not calls


def test_partial_ingest_fails_without_second_fetch(tmp_path, monkeypatch, capsys):
    spec, calls = make_spec()
    original = spec.fetch
    from dataclasses import replace

    def partial(cells):
        result = list(original(cells))
        return result[:1]

    reg = register_row_provider(replace(spec, fetch=partial), registry=registry())
    monkeypatch.setattr("joseph_dal.ingest.discover", lambda name: reg)
    monkeypatch.chdir(tmp_path)
    status = cli.main(
        [
            "ingest",
            "--provider",
            "fixture",
            "--capability",
            "daily_bars",
            "--cells",
            '[{"day":"2024-01-02","symbol":"AAA"},{"day":"2024-01-03","symbol":"AAA"}]',
        ]
    )
    assert status == 1
    assert len(calls) == 1
    assert "uncovered" in capsys.readouterr().err


def test_ingest_cache_registers_revision(tmp_path, monkeypatch, capsys):
    spec, calls = make_spec()
    reg = register_row_provider(spec, registry=registry())
    monkeypatch.setattr("joseph_dal.ingest.discover", lambda name: reg)
    monkeypatch.setenv("XDG_CACHE_HOME", str(tmp_path))
    assert (
        cli.main(
            [
                "ingest",
                "--provider",
                "fixture",
                "--capability",
                "daily_bars",
                "--cells",
                '[{"day":"2024-01-02","symbol":"AAA"}]',
                "--cache",
            ]
        )
        == 0
    )
    result = json.loads(capsys.readouterr().out)
    root = __import__("pathlib").Path(result["root"])
    assert root.is_dir() and root.is_relative_to(tmp_path / "joseph-dal")
    assert len(calls) == 1


def test_discovery_loads_selected_row_provider(monkeypatch):
    from types import ModuleType, SimpleNamespace

    from joseph_dal.ingest import discover

    spec, _ = make_spec()
    module = ModuleType("fixture_module")
    module.DAL_PROVIDERS = {"fixture": spec}
    entry = SimpleNamespace(name="fixture", module="fixture_module", load=lambda: spec)
    monkeypatch.setattr("joseph_dal.ingest._entry_points", lambda group: [entry])
    monkeypatch.setattr("joseph_dal.ingest.import_module", lambda name: module)
    monkeypatch.setattr("joseph_dal.ingest.default_registry", registry)
    registration = discover("fixture")
    assert registration.provider.row_spec is spec
