import json

import pytest
from joseph_api import AuthDeclaration, resolve_auth
from test_preflight_cache_fixture import FixtureProvider, cell

from joseph_dal.preflight import GapError, preflight
from joseph_dal.preflight_cache import cached_preflight


@pytest.mark.parametrize("declared", [False, True])
def test_dispatch_journal_redacts_optional_auth_source(tmp_path, declared):
    retained = tmp_path / "retained"
    retained.mkdir()
    provider = FixtureProvider(retained)
    credentials = resolve_auth(
        AuthDeclaration(provider="fixture", fields=("token",)),
        explicit={"token": "sentinel-secret"},
        xdg_config_home=str(tmp_path),
        home=tmp_path,
    )
    if declared:
        provider.auth_source = credentials.auth_source.as_dict()
    result = cached_preflight([cell("2024-01-02")], provider, retained)
    event = result.journal[0]
    if declared:
        assert event["auth_source"] == {
            "kind": "explicit",
            "path": None,
            "keys_present": ["token"],
        }
    else:
        assert "auth_source" not in event
    assert "auth_source" not in result.journal[-1]
    assert "sentinel-secret" not in json.dumps(result.journal)
    assert "sentinel-secret" not in json.dumps(result.manifest)
    assert "sentinel-secret" not in (provider.work_dir / "journal.jsonl").read_text()
    assert "sentinel-secret" not in (retained / "revision-1" / "receipt.json").read_text()


def test_invalid_auth_source_fails_before_dispatch_and_without_secret(tmp_path):
    retained = tmp_path / "retained"
    retained.mkdir()
    provider = FixtureProvider(retained)
    provider.auth_source = {
        "kind": "explicit",
        "path": None,
        "keys_present": ["token"],
        "value": "sentinel-secret",
    }
    with pytest.raises(ValueError, match="invalid auth_source") as error:
        cached_preflight([cell("2024-01-02")], provider, retained)
    assert "sentinel-secret" not in str(error.value)
    assert provider.calls == []


def test_strict_local_does_not_read_auth_source(tmp_path):
    class OfflineProvider(FixtureProvider):
        read_policy = "strict_local"

        @property
        def auth_source(self):
            pytest.fail("strict local must not read credential provenance")

    provider = OfflineProvider(tmp_path)
    with pytest.raises(GapError):
        preflight([cell("2024-01-02")], provider)


def test_cache_hit_does_not_read_auth_source(tmp_path):
    class CachedProvider(FixtureProvider):
        @property
        def auth_source(self):
            pytest.fail("cache hit must not read credential provenance")

    retained = tmp_path / "retained"
    retained.mkdir()
    provider = CachedProvider(retained)
    provider.publish("old", [{"day": "2024-01-02", "symbol": "A", "close": 10}])
    result = cached_preflight([cell("2024-01-02")], provider, retained)
    assert len(result.revisions) == 1
    assert result.journal == []
