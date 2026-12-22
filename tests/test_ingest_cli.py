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
                "spot-bar",
                "--cells",
                '[{"day":"2024-01-02","symbol":"AAA"}]',
            ]
        )
        == 0
    )
    result = json.loads(capsys.readouterr().out)
    assert result["record"]["capability_id"] == "spot-bar"
    assert calls == [frozenset({CoverageCell("spot-bar", date(2024, 1, 2), "AAA")})]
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
                "spot-bar",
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
            "spot-bar",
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
                "spot-bar",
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


def test_installed_factory_discovery_and_source_data_ingest(tmp_path, monkeypatch, capsys):
    import importlib
    import sys

    package = tmp_path / "installed_fixture.py"
    package.write_text("""from joseph_dal.row_provider import RowProviderFactory, RowProviderSpec
from joseph_dal.coverage import CoverageCell

def build(*, root, mapping):
    if not isinstance(root, str) or not isinstance(mapping, dict):
        raise ValueError("invalid source settings")
    def fetch(cells):
        return [{"day": c.day, "symbol": c.symbol, "close": 4.0, "known_at": c.day.isoformat() + "T00:00:00Z"} for c in cells]
    return RowProviderSpec("fixture", "spot-bar", ("close",), ("close",),
        lambda row: CoverageCell("spot-bar", row["day"], row["symbol"]), fetch,
        cache_default=False, source_identity=root + ":" + mapping["A"])
factory = RowProviderFactory("fixture", "spot-bar", build)
DAL_PROVIDERS = {"fixture": factory}
""")
    metadata = tmp_path / "fixture_plugin-1.0.dist-info"
    metadata.mkdir()
    (metadata / "METADATA").write_text(
        "Metadata-Version: 2.1\nName: fixture-plugin\nVersion: 1.0\n"
    )
    (metadata / "entry_points.txt").write_text(
        "[joseph_dal.providers]\nfixture = installed_fixture:factory\n"
    )
    monkeypatch.syspath_prepend(str(tmp_path))
    importlib.invalidate_caches()
    sys.modules.pop("installed_fixture", None)
    config = tmp_path / "source.json"
    config.write_text(
        json.dumps({"dal": {"providers": {"fixture": {"root": "local", "mapping": {"A": "code"}}}}})
    )
    from joseph_dal.ingest import discover

    reg = discover(
        "fixture", provider_settings={"fixture": {"root": "local", "mapping": {"A": "code"}}}
    )
    assert reg.provider.row_spec.source == "local:code"
    assert reg.cache_default is False
    monkeypatch.chdir(tmp_path)
    assert (
        cli.main(
            [
                "ingest",
                "--provider",
                "fixture",
                "--capability",
                "spot-bar",
                "--source-data",
                str(config),
                "--cells",
                '[{"day":"2024-01-02","symbol":"AAA"}]',
            ]
        )
        == 0
    )
    assert json.loads(capsys.readouterr().out)["record"]["source"] == "local:code"
    with pytest.raises(Exception, match="fixture.*spot-bar.*unknown"):
        discover(
            "fixture", provider_settings={"fixture": {"root": "local", "mapping": {}, "unknown": 1}}
        )
    with pytest.raises(Exception, match="fixture.*spot-bar.*root"):
        discover("fixture", provider_settings={"fixture": {"root": 2, "mapping": {}}})


def test_cache_conflict_stops_before_discovery(tmp_path, monkeypatch, capsys):
    config = tmp_path / "source.json"
    config.write_text(json.dumps({"dal": {"providers": {"fixture": {"cache": False}}}}))
    monkeypatch.setattr("joseph_dal.ingest.discover", lambda *a, **kw: pytest.fail("activated"))
    assert (
        cli.main(
            [
                "ingest",
                "--provider",
                "fixture",
                "--capability",
                "spot-bar",
                "--cells",
                '[{"day":"2024-01-02","symbol":"AAA"}]',
                "--cache",
                "--source-data",
                str(config),
            ]
        )
        == 1
    )
    assert "dal.providers.fixture.cache=false" in capsys.readouterr().err
