import traceback
from dataclasses import dataclass
from datetime import date
from types import ModuleType

import pytest
from joseph_api.env import Declaration
from test_batch_preflight import _publish

from joseph_dal.batch import discover_batch_providers, select_preflight
from joseph_dal.coverage import Coverage, CoverageCell
from joseph_dal.exceptions import ProviderDiscoveryError
from joseph_dal.protocols import CapabilityDeclaration


def test_configured_session_used_for_cold_and_warm_preflight(tmp_path):
    calls = []
    cell = CoverageCell("daily", date(2024, 1, 2), "A")

    @dataclass(frozen=True)
    class Session:
        value: str

        def compatible(self, revision):
            calls.append(("compatible", self.value))
            return True

        def coverage(self, revision):
            calls.append(("coverage", self.value))
            return Coverage("configured", "1", frozenset({cell}), True)

        def iter_events(self, revision, capability):
            calls.append(("decode", self.value))
            return iter(())

        def closed_week_before(self):
            calls.append(("closed", self.value))
            return date(2024, 1, 8)

        def acquire(self, demand, *, target_dir):
            calls.append(("acquire", self.value))
            return [_publish(target_dir, "configured", demand)]

    class Provider:
        provider_id = "configured"
        transports = ("file",)
        capabilities = (
            CapabilityDeclaration(
                capability_id="daily",
                source="configured",
                schema_version="1",
                history_mode="by_date",
            ),
        )

        offline_declarations = (Declaration(owner="test", name="VALUE", required=True),)

        def __init__(self):
            raise AssertionError("live provider must not be constructed")

        @staticmethod
        def offline_session(values):
            return Session(values["VALUE"])

    module = ModuleType("configured_plugin")
    module.DAL_PROVIDERS = {"configured": Provider}
    values = {"VALUE": "original"}
    providers = discover_batch_providers([module], offline_config=values)
    values["VALUE"] = "changed"
    for _ in range(2):
        select_preflight(
            {cell},
            ["configured"],
            providers,
            work_dir=tmp_path / "work",
            cache_dir=tmp_path / "cache",
        )
    assert {name for name, _ in calls} >= {"acquire", "compatible", "coverage", "closed"}
    assert all(value == "original" for _, value in calls)


def test_conflicting_offline_declarations_fail_before_session_construction():
    class First:
        provider_id = "first"
        transports = ("file",)
        capabilities = ()
        offline_declarations = (Declaration(owner="first", name="JOSEPH_TEST_VALUE"),)

        @staticmethod
        def offline_session(values):
            raise AssertionError("must not construct")

    class Second:
        provider_id = "second"
        transports = ("file",)
        capabilities = ()
        offline_declarations = (Declaration(owner="second", name="JOSEPH_TEST_VALUE"),)

        @staticmethod
        def offline_session(values):
            raise AssertionError("must not construct")

    module = ModuleType("plugin")
    module.DAL_PROVIDERS = {"first": First, "second": Second}
    with pytest.raises(ProviderDiscoveryError, match="JOSEPH_TEST_VALUE"):
        discover_batch_providers([module])


def test_discovery_filters_unselected_provider_before_declaration_validation():
    class First:
        provider_id = "first"
        transports = ("file",)
        capabilities = ()
        offline_declarations = (Declaration(owner="first", name="JOSEPH_TEST_VALUE"),)

    class Second:
        provider_id = "second"
        transports = ("file",)
        capabilities = ()
        offline_declarations = (Declaration(owner="second", name="JOSEPH_TEST_VALUE"),)

    module = ModuleType("plugin")
    module.DAL_PROVIDERS = {"first": First, "second": Second}
    assert set(discover_batch_providers([module], provider_ids={"first"})) == {"first"}
    with pytest.raises(ProviderDiscoveryError, match="JOSEPH_TEST_VALUE"):
        discover_batch_providers([module], provider_ids={"first", "second"})
    with pytest.raises(ProviderDiscoveryError, match="JOSEPH_TEST_VALUE"):
        discover_batch_providers([module])


def test_missing_declared_field_fails_safely_before_file_access(tmp_path):
    class Provider:
        provider_id = "configured"
        transports = ("file",)
        capabilities = (
            CapabilityDeclaration(
                capability_id="daily",
                source="configured",
                schema_version="1",
                history_mode="by_date",
            ),
        )
        offline_declarations = (Declaration(owner="test", name="JOSEPH_TEST_ROOT", required=True),)

        @staticmethod
        def offline_session(values):
            raise AssertionError("must not construct")

    module = ModuleType("plugin")
    module.DAL_PROVIDERS = {"configured": Provider}
    providers = discover_batch_providers([module], offline_config={"OTHER": "secret-canary"})
    with pytest.raises(Exception) as error:
        select_preflight(
            {CoverageCell("daily", date(2024, 1, 2), "A")},
            ["configured"],
            providers,
            work_dir=tmp_path / "work",
            cache_dir=tmp_path / "cache",
        )
    assert "configured" in str(error.value)
    assert "JOSEPH_TEST_ROOT" in str(error.value)
    assert "secret-canary" not in str(error.value)
    assert not (tmp_path / "cache").exists()


def test_malformed_declared_field_has_safe_diagnostic(tmp_path):
    class BadConfig(ValueError):
        field = "JOSEPH_TEST_ROOT"

    class Provider:
        provider_id = "configured"
        transports = ("file",)
        capabilities = (
            CapabilityDeclaration(
                capability_id="daily",
                source="configured",
                schema_version="1",
                history_mode="by_date",
            ),
        )
        offline_declarations = (Declaration(owner="test", name="JOSEPH_TEST_ROOT", required=True),)

        @staticmethod
        def offline_session(values):
            raise BadConfig(values["JOSEPH_TEST_ROOT"])

    module = ModuleType("plugin")
    module.DAL_PROVIDERS = {"configured": Provider}
    providers = discover_batch_providers(
        [module], offline_config={"JOSEPH_TEST_ROOT": "secret-canary"}
    )
    with pytest.raises(Exception) as error:
        select_preflight(
            {CoverageCell("daily", date(2024, 1, 2), "A")},
            ["configured"],
            providers,
            work_dir=tmp_path / "work",
            cache_dir=tmp_path / "cache",
        )
    assert "configured" in str(error.value)
    assert "JOSEPH_TEST_ROOT" in str(error.value)
    assert "secret-canary" not in str(error.value)


def test_offline_factory_receives_only_declared_read_only_values(tmp_path):
    class Provider:
        provider_id = "configured"
        transports = ("file",)
        capabilities = (
            CapabilityDeclaration(
                capability_id="daily",
                source="configured",
                schema_version="1",
                history_mode="by_date",
            ),
        )
        offline_declarations = (Declaration(owner="test", name="VALUE", required=True),)

        @staticmethod
        def offline_session(values):
            assert dict(values) == {"VALUE": "admitted"}
            with pytest.raises(TypeError):
                values["VALUE"] = "changed"
            raise ValueError("expected stop")

    module = ModuleType("plugin")
    module.DAL_PROVIDERS = {"configured": Provider}
    providers = discover_batch_providers(
        [module], offline_config={"VALUE": "admitted", "OTHER_SECRET": "secret"}
    )
    with pytest.raises(Exception, match="ValueError"):
        select_preflight(
            {CoverageCell("daily", date(2024, 1, 2), "A")},
            ["configured"],
            providers,
            work_dir=tmp_path / "work",
            cache_dir=tmp_path / "cache",
        )


def test_offline_provider_requires_declarations():
    class Provider:
        provider_id = "configured"
        transports = ("file",)
        capabilities = ()
        offline_session = staticmethod(lambda values: None)

    module = ModuleType("plugin")
    module.DAL_PROVIDERS = {"configured": Provider}
    with pytest.raises(ProviderDiscoveryError, match="declarations"):
        discover_batch_providers([module])


def test_unsafe_offline_field_name_rejected_without_disclosure():
    class Provider:
        provider_id = "configured"
        transports = ("file",)
        capabilities = ()
        offline_declarations = (Declaration(owner="test", name="secret-canary\nunsafe"),)
        offline_session = staticmethod(lambda values: None)

    module = ModuleType("plugin")
    module.DAL_PROVIDERS = {"configured": Provider}
    with pytest.raises(ProviderDiscoveryError) as error:
        discover_batch_providers([module])
    assert "secret-canary" not in str(error.value)


def test_mutable_session_is_rejected_before_acquire(tmp_path):
    class Provider:
        provider_id = "configured"
        transports = ("file",)
        capabilities = (
            CapabilityDeclaration(
                capability_id="daily",
                source="configured",
                schema_version="1",
                history_mode="by_date",
            ),
        )
        offline_declarations = (Declaration(owner="test", name="VALUE"),)
        offline_session = staticmethod(lambda values: object())

    module = ModuleType("plugin")
    module.DAL_PROVIDERS = {"configured": Provider}
    providers = discover_batch_providers([module])
    with pytest.raises(ProviderDiscoveryError, match="immutable"):
        select_preflight(
            {CoverageCell("daily", date(2024, 1, 2), "A")},
            ["configured"],
            providers,
            work_dir=tmp_path / "work",
            cache_dir=tmp_path / "cache",
        )


def test_partition_equivalence_detects_session_scoped_decoder(tmp_path):
    from joseph_dal.batch import _BatchSource

    @dataclass(frozen=True)
    class Session:
        def iter_events_scoped(self, revision, capability, *, cells):
            return iter(())

    class Provider:
        provider_id = "configured"
        transports = ("file",)
        partition_digest_equivalence = True
        capabilities = (
            CapabilityDeclaration(
                capability_id="daily",
                source="configured",
                schema_version="1",
                history_mode="by_date",
            ),
        )
        offline_declarations = (Declaration(owner="test", name="VALUE"),)
        offline_session = staticmethod(lambda values: Session())

    module = ModuleType("plugin")
    module.DAL_PROVIDERS = {"configured": Provider}
    registrations = discover_batch_providers(
        [module], trusted_local_providers={"configured": Provider}
    )
    source = _BatchSource(
        registrations["configured"], Provider.capabilities[0], "strict_local", tmp_path, tmp_path
    )
    assert source._partition_digest_equivalence


def test_closed_week_failure_does_not_disclose_configuration(tmp_path, capsys):
    canary = str(tmp_path / "secret-path-canary")

    @dataclass(frozen=True)
    class Session:
        path: str

        def compatible(self, revision):
            return True

        def coverage(self, revision):
            return Coverage("configured", "1", frozenset(), True)

        def iter_events(self, revision, capability):
            return iter(())

        def closed_week_before(self):
            raise ValueError(self.path)

    class Provider:
        provider_id = "configured"
        transports = ("file",)
        capabilities = (
            CapabilityDeclaration(
                capability_id="daily",
                source="configured",
                schema_version="1",
                history_mode="by_date",
            ),
        )
        offline_declarations = (Declaration(owner="test", name="ROOT", required=True),)
        offline_session = staticmethod(lambda values: Session(values["ROOT"]))

    module = ModuleType("plugin")
    module.DAL_PROVIDERS = {"configured": Provider}
    providers = discover_batch_providers([module], offline_config={"ROOT": canary})
    with pytest.raises(Exception) as error:
        select_preflight(
            {CoverageCell("daily", date(2024, 1, 2), "A")},
            ["configured"],
            providers,
            work_dir=tmp_path / "work",
            cache_dir=tmp_path / "cache",
        )
    traceback.print_exception(error.value)
    stderr = capsys.readouterr().err
    manifest = (tmp_path / "work" / "manifest.json").read_text()
    assert "configured" in str(error.value)
    assert "closed-week" in str(error.value)
    assert all(canary not in value for value in (str(error.value), stderr, manifest))
    assert '"status": "failure"' in manifest


def test_storage_requirement_precedes_config_reads_and_activation():
    class NoReads(dict):
        def __iter__(self):
            raise AssertionError("configuration read")

        def keys(self):
            raise AssertionError("configuration read")

        def __getitem__(self, key):
            raise AssertionError("configuration read")

    class Normal:
        provider_id = "normal"
        transports = ("file",)
        capabilities = ()

        def __init__(self):
            raise AssertionError("activation")

    class Storage:
        provider_id = "storage"
        storage_location_required = True

    module = ModuleType("plugin")
    module.DAL_PROVIDERS = {"normal": Normal, "storage": Storage}
    with pytest.raises(ProviderDiscoveryError, match="provider 'storage'") as error:
        discover_batch_providers([module], offline_config=NoReads(VALUE="secret"))
    assert "secret" not in str(error.value)
