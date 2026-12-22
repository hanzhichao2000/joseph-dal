import copy
from datetime import date
from pathlib import Path

import pytest
from joseph_api import RevisionRecord

from joseph_dal import select_preflight
from joseph_dal.coverage import CoverageCell
from joseph_dal.exceptions import DalHostError, ProviderDiscoveryError
from joseph_dal.row_provider import (
    CapabilitySchema,
    RowProviderSpec,
    SchemaRegistry,
)
from joseph_dal.row_registration import register_row_provider
from joseph_dal.streaming import open_stream

CELL_A = CoverageCell("spot-bar", date(2024, 1, 2), "AAA")
CELL_B = CoverageCell("spot-bar", date(2024, 1, 3), "AAA")
SETTINGS = {"calendar": "XNYS", "mappings": [{"symbol": "AAA", "ticker": "AAA"}]}


def registration(**overrides):
    def fetch(cells):
        return [
            {
                "day": cell.day.isoformat(),
                "symbol": cell.symbol,
                "close": 10.0 + cell.day.day,
                "known_at": cell.day.isoformat() + "T00:00:00+00:00",
            }
            for cell in sorted(cells, key=lambda c: c.day)
        ]

    schemas = SchemaRegistry()
    schemas.register(CapabilitySchema("spot-bar", "1", fields=("close",), pit_fields=("close",)))
    base = {
        "provider_id": "fixture",
        "capability_id": "spot-bar",
        "fields": ("close",),
        "pit_fields": ("close",),
        "cell_key": lambda row: CoverageCell(
            "spot-bar", date.fromisoformat(row["day"]), row["symbol"]
        ),
        "fetch": fetch,
    }
    return register_row_provider(RowProviderSpec(**{**base, **overrides}), registry=schemas)


def run(tmp_path, reg, settings=None, **kwargs):
    return select_preflight(
        {CELL_A, CELL_B},
        ["fixture"],
        {"fixture": reg},
        work_dir=tmp_path / "work",
        cache_dir=tmp_path / "cache",
        provider_settings=settings,
        **kwargs,
    )


def rows_of(result, reg):
    if hasattr(result, "rows"):
        return [(stamp, dict(row)) for stamp, row in result.events()]
    stream = open_stream(result.revisions, "spot-bar", reg.provider)
    out = []
    while stream.peek() is not None:
        row = stream.next()
        out.append((None, {k: row[k] for k in ("day", "symbol", "close")}))
    return out


@pytest.mark.parametrize(
    ("default", "settings", "effective", "source"),
    [
        (False, None, False, "provider"),
        (False, {"fixture": {"cache": True}}, True, "configuration"),
        (True, {"fixture": {"cache": False}}, False, "configuration"),
        (False, {"other": {"cache": True}}, False, "provider"),
    ],
)
def test_cache_resolves_configuration_then_provider_then_true(
    tmp_path, default, settings, effective, source
):
    reg = registration(cache_default=default)
    _, result = run(tmp_path, reg, settings)
    assert result.manifest["cache"] == {"effective": effective, "source": source}
    assert (tmp_path / "cache").exists() is effective


def test_provider_without_a_declared_default_caches():
    from types import SimpleNamespace

    from joseph_dal.cache_policy import CachePolicy, resolve_cache_policy

    bare = SimpleNamespace(provider_id="x", provider=object)
    assert resolve_cache_policy(bare, None) == CachePolicy(True, "default")
    assert resolve_cache_policy(bare, {"x": {"cache": False}}) == CachePolicy(
        False, "configuration"
    )


def test_non_boolean_cache_setting_is_refused(tmp_path):
    with pytest.raises(DalHostError, match="cache.*bool"):
        run(tmp_path, registration(), {"fixture": {"cache": "no"}})


def test_uncached_run_writes_nothing_and_decides_like_the_cached_run(tmp_path, monkeypatch):
    writes = []
    real_open = Path.open
    real_mkdir = Path.mkdir
    real_write = Path.write_bytes

    def spy_open(self, mode="r", *a, **k):
        if any(flag in mode for flag in "wax+"):
            writes.append(self)
        return real_open(self, mode, *a, **k)

    def spy_mkdir(self, *a, **k):
        writes.append(self)
        return real_mkdir(self, *a, **k)

    def spy_write(self, *a, **k):
        writes.append(self)
        return real_write(self, *a, **k)

    reg = registration()
    cached_dir = tmp_path / "cached"
    cached_dir.mkdir()
    _, cached = run(cached_dir, reg)
    monkeypatch.setattr(Path, "open", spy_open)
    monkeypatch.setattr(Path, "mkdir", spy_mkdir)
    monkeypatch.setattr(Path, "write_bytes", spy_write)
    _, uncached = run(tmp_path, reg, {"fixture": {"cache": False}})
    assert writes == []
    assert not (tmp_path / "cache").exists() and not (tmp_path / "work").exists()
    assert uncached.revisions[0].record.files == ()
    assert [row["close"] for _, row in rows_of(uncached, reg)] == [
        row["close"] for _, row in rows_of(cached, reg)
    ]
    assert [row["symbol"] for _, row in rows_of(uncached, reg)] == ["AAA", "AAA"]


def test_uncached_row_provider_settings_pass_unchanged(tmp_path):
    seen = []
    reg = registration(fetch=lambda cells: seen.append(cells) or [])
    settings = {"fixture": {"cache": False, **copy.deepcopy(SETTINGS)}}
    before = copy.deepcopy(settings)
    with pytest.raises(Exception):  # noqa: B017 - empty fetch is a gap
        run(tmp_path, reg, settings)
    assert seen == [frozenset({CELL_A, CELL_B})]
    assert settings == before


@pytest.mark.parametrize(
    ("kwargs", "feature"),
    [
        (
            {
                "expected_record": RevisionRecord(
                    capability_id="spot-bar",
                    schema_version="1",
                    source="fixture",
                    revision_id="r",
                    content_digest="r",
                    files=(),
                )
            },
            "expected record",
        ),
        ({"corporate_actions": True}, "corporate-actions verification"),
        ({"contract_authority": True}, "contract authority"),
    ],
)
def test_uncached_source_refuses_pin_dependent_features_before_activation(
    tmp_path, kwargs, feature
):
    reg = registration(fetch=lambda cells: pytest.fail("provider activated"))
    with pytest.raises(DalHostError) as caught:
        run(tmp_path, reg, {"fixture": {"cache": False}}, **kwargs)
    message = str(caught.value)
    assert "fixture" in message and feature in message and "configuration" in message
    assert not (tmp_path / "cache").exists()


def test_cache_false_needs_a_row_provider(tmp_path):
    reg = registration()
    legacy = type("Legacy", (), {k: v for k, v in vars(reg.provider).items()})
    object.__setattr__(reg, "provider", legacy)
    del legacy.row_spec
    with pytest.raises(ProviderDiscoveryError, match="row provider"):
        run(tmp_path, reg, {"fixture": {"cache": False}})


def test_cached_run_persists_cache_provenance_in_the_on_disk_manifest(tmp_path):
    import json

    reg = registration()
    _, result = run(tmp_path, reg, {"fixture": {"cache": True}})
    on_disk = json.loads((tmp_path / "work" / "manifest.json").read_text())
    assert on_disk["cache"] == {"effective": True, "source": "configuration"}
    assert on_disk == json.loads(json.dumps(result.manifest))


def test_cache_false_refuses_a_published_only_registration_with_live_transport(tmp_path):
    reg = registration()
    object.__setattr__(reg, "provider", type("Replay", (reg.provider,), {"published_only": True}))
    with pytest.raises(ProviderDiscoveryError, match="published-only"):
        run(tmp_path, reg, {"fixture": {"cache": False}})


def test_non_bool_cache_default_on_a_custom_provider_is_refused():
    from types import SimpleNamespace

    from joseph_dal.cache_policy import resolve_cache_policy

    bare = SimpleNamespace(provider_id="x", provider=type("P", (), {"cache_default": "no"}))
    with pytest.raises(DalHostError, match="cache_default must be a bool"):
        resolve_cache_policy(bare, None)


@pytest.mark.parametrize("entry", ["off", ["cache"], None])
def test_non_mapping_provider_entry_is_a_configuration_error(tmp_path, entry):
    with pytest.raises(DalHostError, match=r"dal\.providers\.fixture must be a mapping"):
        run(tmp_path, registration(), {"fixture": entry})


def test_uncached_missing_diagnostic_is_checked_before_admission(tmp_path):
    row = {"day": "2024-01-02", "symbol": "AAA", "known_at": None}
    reg = registration(fetch=lambda cells: [row])
    settings = {"fixture": {"cache": False}}
    with pytest.raises(ValueError, match="absent fields without a missing diagnostic.*close"):
        select_preflight(
            {CELL_A},
            ["fixture"],
            {"fixture": reg},
            work_dir=tmp_path / "work",
            cache_dir=tmp_path / "cache",
            provider_settings=settings,
        )
    row["missing"] = ["close"]
    _, result = select_preflight(
        {CELL_A},
        ["fixture"],
        {"fixture": reg},
        work_dir=tmp_path / "work",
        cache_dir=tmp_path / "cache",
        provider_settings=settings,
    )
    assert next(iter(result.events()))[1]["missing"] == ["close"]
    assert result.manifest["cache"] == {"effective": False, "source": "configuration"}
