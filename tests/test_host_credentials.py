"""Discovery resolves credentials for declaring providers; admission precedes resolution."""

from __future__ import annotations

from pathlib import Path

import pytest
from joseph_api import AuthDeclaration, Credentials
from joseph_api.env import Registry

from joseph_dal import (
    PROVIDER_ENTRY_POINT_GROUP,
    LiveTransportRefused,
    ProviderDiscoveryError,
    discover_providers,
    host,
)

TOKEN = AuthDeclaration(provider="example", fields=("token",))
TOKEN_AND_SECRET = AuthDeclaration(provider="example", fields=("secret", "token"))


class PlainProvider:
    provider_id = "plain"
    transports: tuple[str, ...] = ("file",)
    replay_policy = "idempotent_refetch"

    @property
    def capabilities(self) -> tuple[object, ...]:
        return ()

    def export(self, capability: str, window: object, out_dir: Path) -> object:
        raise NotImplementedError

    def locate(self, record: object, root: Path) -> Path:
        return root


class DeclaringProvider:
    auth = TOKEN
    provider_id = "example"
    transports: tuple[str, ...] = ("file",)
    replay_policy = "idempotent_refetch"

    def __init__(self, credentials: Credentials) -> None:
        self.credentials = credentials

    @property
    def capabilities(self) -> tuple[object, ...]:
        return ()

    def export(self, capability: str, window: object, out_dir: Path) -> object:
        raise NotImplementedError

    def locate(self, record: object, root: Path) -> Path:
        return root


class InstanceTransportsDeclaring:
    auth = TOKEN
    provider_id = "example"
    replay_policy = "idempotent_refetch"

    def __init__(self, credentials: Credentials) -> None:
        self.credentials = credentials
        self.transports: tuple[str, ...] = ("file",)

    @property
    def capabilities(self) -> tuple[object, ...]:
        return ()

    def export(self, capability: str, window: object, out_dir: Path) -> object:
        raise NotImplementedError

    def locate(self, record: object, root: Path) -> Path:
        return root


@pytest.fixture
def isolated_home(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> tuple[Path, Path]:
    """Point HOME and XDG_CONFIG_HOME at empty temp dirs with no provider key in the environment."""
    home, xdg = tmp_path / "home", tmp_path / "xdg"
    home.mkdir()
    xdg.mkdir()
    monkeypatch.setenv("HOME", str(home))
    monkeypatch.setenv("XDG_CONFIG_HOME", str(xdg))
    monkeypatch.delenv("JOSEPH_EXAMPLE_TOKEN", raising=False)
    return home, xdg


def registered_key(name: str) -> tuple[str, str, str, str, str]:
    return ("fake-dist", "1.0", PROVIDER_ENTRY_POINT_GROUP, name, f"fake_module:{name}")


def test_non_declaring_provider_is_constructed_without_resolution(
    fake_entry_points, isolated_home, monkeypatch
):
    fake_entry_points({"plain": PlainProvider})
    calls: list[object] = []

    def _refuse(*args: object, **kwargs: object) -> None:
        calls.append(args)

    monkeypatch.setattr(host, "resolve_auth", _refuse)
    providers = discover_providers()
    assert isinstance(providers["plain"], PlainProvider)
    assert calls == []


def test_declaring_provider_receives_explicit_credentials(fake_entry_points, isolated_home):
    fake_entry_points({"declared": DeclaringProvider})
    providers = discover_providers(
        registry=Registry(),
        explicit={"token": "synthetic-explicit-value"},
    )
    credentials = providers["declared"].credentials
    assert credentials.field("token") == "synthetic-explicit-value"
    assert credentials.auth_source.kind == "explicit"
    assert credentials.auth_source.path is None
    assert credentials.auth_source.keys_present == ("token",)


def test_declaring_provider_resolves_from_shared_file(fake_entry_points, monkeypatch, tmp_path):
    home, xdg = tmp_path / "home", tmp_path / "xdg"
    home.mkdir()
    (xdg / "joseph").mkdir(parents=True)
    credential_file = xdg / "joseph" / ".env"
    credential_file.write_text("JOSEPH_EXAMPLE_TOKEN=from-file-value\n")
    credential_file.chmod(0o600)
    monkeypatch.setenv("HOME", str(home))
    monkeypatch.setenv("XDG_CONFIG_HOME", str(xdg))
    monkeypatch.delenv("JOSEPH_EXAMPLE_TOKEN", raising=False)
    fake_entry_points({"declared": DeclaringProvider})
    providers = discover_providers(registry=Registry())
    credentials = providers["declared"].credentials
    assert credentials.field("token") == "from-file-value"
    assert credentials.auth_source.as_dict() == {
        "kind": "file",
        "path": str(credential_file),
        "keys_present": ["token"],
    }


def test_failing_resolution_names_the_field(fake_entry_points, isolated_home):
    fake_entry_points({"declared": DeclaringProvider})
    with pytest.raises(ProviderDiscoveryError) as exc:
        discover_providers(registry=Registry())
    assert "credentials" in str(exc.value)
    assert "token" in str(exc.value)


def test_disallowed_environment_value_never_reaches_the_error(
    fake_entry_points, isolated_home, monkeypatch
):
    monkeypatch.setenv("JOSEPH_EXAMPLE_TOKEN", "synthetic-secret-value")
    fake_entry_points({"declared": DeclaringProvider})
    with pytest.raises(ProviderDiscoveryError) as exc:
        discover_providers(registry=Registry())
    assert "Disallowed environment source" in str(exc.value)
    assert "synthetic-secret-value" not in str(exc.value)


def test_instance_that_declares_credentials_is_refused(fake_entry_points):
    class InstanceDeclaring:
        def __init__(self) -> None:
            self.auth = TOKEN

    fake_entry_points({"broken": InstanceDeclaring()})
    with pytest.raises(ProviderDiscoveryError) as exc:
        discover_providers()
    assert str(exc.value) == "entry point 'broken' declares credentials but is not a class"


def test_declaring_provider_without_static_transports_is_refused(fake_entry_points, isolated_home):
    fake_entry_points({"declared": (InstanceTransportsDeclaring, "fake-dist", "1.0")})
    with pytest.raises(ProviderDiscoveryError) as exc:
        discover_providers(
            read_policy="strict_local",
            transport_registry={registered_key("declared"): ("file",)},
        )
    assert "transports statically" in str(exc.value)


def test_strict_local_refuses_declaring_live_provider_before_resolution(
    fake_entry_points, isolated_home, monkeypatch
):
    home, xdg = isolated_home
    calls = []

    def refuse_resolution(*args, **kwargs):
        calls.append(True)
        raise AssertionError("resolve_auth must not be called under strict_local")

    monkeypatch.setattr(host, "resolve_auth", refuse_resolution)

    class LiveDeclaring(DeclaringProvider):
        transports = ("live", "file")

    fake_entry_points({"declared": (LiveDeclaring, "fake-dist", "1.0")})
    with pytest.raises(LiveTransportRefused) as exc:
        discover_providers(
            read_policy="strict_local",
            transport_registry={registered_key("declared"): ("file",)},
        )
    assert exc.value.provider_id == "example"
    assert calls == []
    assert not (xdg / "joseph" / ".env").exists()
    assert not (home / ".joseph_core" / ".env").exists()


def test_conflicting_declarations_for_the_same_provider_are_refused(
    fake_entry_points, isolated_home
):
    class TokenProvider(DeclaringProvider):
        pass

    class TokenAndSecretProvider(DeclaringProvider):
        auth = TOKEN_AND_SECRET

    fake_entry_points({"first": TokenProvider, "second": TokenAndSecretProvider})
    with pytest.raises(ProviderDiscoveryError) as exc:
        discover_providers(
            registry=Registry(),
            explicit={"token": "synthetic-token-value"},
        )
    assert "conflicting credential declarations for example" in str(exc.value)
    assert "JOSEPH_EXAMPLE_SECRET" in str(exc.value)


def test_identical_declarations_for_the_same_provider_are_allowed(fake_entry_points, isolated_home):
    fake_entry_points({"first": DeclaringProvider, "second": DeclaringProvider})
    providers = discover_providers(
        registry=Registry(),
        explicit={"token": "synthetic-token-value"},
    )
    assert set(providers) == {"first", "second"}
    assert providers["first"].credentials.field("token") == "synthetic-token-value"
    assert providers["second"].credentials.field("token") == "synthetic-token-value"


def test_discovery_does_not_finalize_the_registry(fake_entry_points, isolated_home):
    fake_entry_points({"declared": DeclaringProvider})
    registry = Registry()
    discover_providers(registry=registry, explicit={"token": "synthetic-token-value"})
    with pytest.raises(RuntimeError):
        registry.owner_of("JOSEPH_EXAMPLE_TOKEN")


def test_storage_declaration_refused_before_any_credentials_or_activation(
    fake_entry_points, monkeypatch
):
    class StorageProvider:
        storage_location_required = True

    fake_entry_points({"normal": DeclaringProvider, "storage": StorageProvider})

    def forbidden(*args, **kwargs):
        raise AssertionError("credentials read")

    monkeypatch.setattr("joseph_dal.host.resolve_auth", forbidden)
    with pytest.raises(ProviderDiscoveryError, match="provider 'storage'"):
        discover_providers()


def test_property_capabilities_reject_retired_id_after_construction(fake_entry_points):
    from joseph_dal.protocols import CapabilityDeclaration

    class RetiredProvider(PlainProvider):
        @property
        def capabilities(self):
            return (
                CapabilityDeclaration(
                    capability_id="daily_bars",
                    schema_version="1",
                    source="fixture",
                    history_mode="by_date",
                ),
            )

    fake_entry_points({"retired": RetiredProvider})
    with pytest.raises(ProviderDiscoveryError, match="spot-bar"):
        discover_providers()


def test_static_retired_declaration_is_rejected_before_provider_activation(fake_entry_points):
    from joseph_dal.protocols import CapabilityDeclaration

    class RetiredProvider(PlainProvider):
        capabilities = (
            CapabilityDeclaration(
                capability_id="daily_bars",
                schema_version="1",
                source="fixture",
                history_mode="by_date",
            ),
        )

        def __init__(self):
            raise AssertionError("retired provider activated")

    fake_entry_points({"retired": RetiredProvider})
    with pytest.raises(ProviderDiscoveryError, match="spot-bar"):
        discover_providers()


def test_invalid_static_capabilities_rejected_before_provider_activation(fake_entry_points):
    class InvalidProvider(PlainProvider):
        capabilities = "not a declaration tuple"

        def __init__(self):
            raise AssertionError("invalid provider activated")

    fake_entry_points({"invalid": InvalidProvider})
    with pytest.raises(ProviderDiscoveryError, match="invalid declarations"):
        discover_providers()
