from __future__ import annotations

import json
from datetime import date

from test_export import calendar_provider, make_row_provider, namespace, providers_map

from joseph_dal import cli
from joseph_dal.batch import resolve_cache_root
from joseph_dal.export import export_window

CAL_SOURCE = {"trading-calendar": ["fixture-cal"]}


def test_lake_dir_default_and_provider_location_override(tmp_path):
    bars = make_row_provider("fix-bars", "spot-bar")
    cal = calendar_provider()
    providers = providers_map(bars, cal)
    default_lake = tmp_path / "default-lake"
    override_lake = tmp_path / "override-lake"
    manifest = export_window(
        "fix-bars",
        "spot-bar",
        start=date(2024, 1, 2),
        end=date(2024, 1, 3),
        symbols=["AAA"],
        providers=providers,
        provider_settings={"fix-bars": {"location": str(override_lake)}},
        sources=CAL_SOURCE,
        lake_dir=default_lake,
    )
    assert namespace(override_lake, "fix-bars").is_dir()
    assert any(namespace(override_lake, "fix-bars").iterdir())
    assert not namespace(default_lake, "fix-bars").exists()
    saved = json.loads((default_lake / "export-manifest.json").read_text())
    assert saved["default_location"] == str(default_lake.resolve())
    assert saved["effective_location"] == str(override_lake.resolve())
    assert saved["chunks"][0]["effective_location"] == str(override_lake.resolve())
    assert manifest["effective_location"] == str(override_lake.resolve())


def test_fallback_to_default_cache_root(tmp_path, monkeypatch):
    monkeypatch.setenv("XDG_CACHE_HOME", str(tmp_path / "xdg"))
    bars = make_row_provider("fix-bars", "spot-bar")
    cal = calendar_provider()
    providers = providers_map(bars, cal)
    expected_root = resolve_cache_root()
    manifest = export_window(
        "fix-bars",
        "spot-bar",
        start=date(2024, 1, 2),
        end=date(2024, 1, 3),
        symbols=["AAA"],
        providers=providers,
        sources=CAL_SOURCE,
        lake_dir=None,
    )
    assert manifest["default_location"] == str(expected_root)
    assert expected_root.is_dir()
    assert (expected_root / "export-manifest.json").is_file()


def test_lake_dir_flag_beats_dal_lake_dir(tmp_path, monkeypatch):
    bars = make_row_provider("fix-bars", "spot-bar")
    cal = calendar_provider()
    providers = providers_map(bars, cal)
    monkeypatch.setattr(
        "joseph_dal.export.discover_export_providers",
        lambda names, **kwargs: providers,
    )
    config = {
        "dal": {
            "lake_dir": str(tmp_path / "config-lake"),
            "providers": {},
            "sources": CAL_SOURCE,
        }
    }
    source_data = tmp_path / "source.json"
    source_data.write_text(json.dumps(config))
    flag_lake = tmp_path / "flag-lake"
    assert (
        cli.main(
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
                "AAA",
                "--lake-dir",
                str(flag_lake),
            ]
        )
        == 0
    )
    assert (flag_lake / "export-manifest.json").is_file()
    assert not (tmp_path / "config-lake").exists()


def test_factory_provider_ignores_dal_location_setting(tmp_path):
    from types import ModuleType

    from joseph_dal.batch import discover_batch_providers
    from joseph_dal.row_provider import RowProviderFactory, RowProviderSpec
    from joseph_dal.schemas import default_registry

    def create(*, label: str = "x") -> RowProviderSpec:
        return RowProviderSpec(
            provider_id="factory-bars",
            capability_id="spot-bar",
            fields=("close", "amount"),
            pit_fields=(),
            cell_key=lambda row: None,
            fetch=lambda cells: [],
        )

    factory = RowProviderFactory(
        provider_id="factory-bars", capability_id="spot-bar", create=create
    )
    module = ModuleType("factory_mod")
    module.DAL_PROVIDERS = {"factory-bars": factory}
    location = tmp_path / "factory-lake"
    regs = discover_batch_providers(
        [module],
        schemas=default_registry(),
        provider_settings={"factory-bars": {"location": str(location), "label": "ok"}},
    )
    assert "factory-bars" in regs
