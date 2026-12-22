"""Host: entry-point discovery and strict-local admission. Protocols only; no provider behavior."""

from __future__ import annotations

from collections.abc import Iterable, Mapping
from importlib.metadata import EntryPoint, entry_points
from inspect import getattr_static
from pathlib import Path
from typing import cast

from joseph_api import AuthDeclaration, RevisionRecord, resolve_auth
from joseph_api.env import Registry

from joseph_dal.capability_ids import CANONICAL_CAPABILITY_IDS
from joseph_dal.exceptions import LiveTransportRefused, ProviderDiscoveryError
from joseph_dal.protocols import (
    PROVIDER_ENTRY_POINT_GROUP,
    AuthDeclaring,
    DataProvider,
    OnGap,
    ReadPolicy,
    Transport,
)
from joseph_dal.row_provider import RowProviderFactory, RowProviderSpec

TransportKey = tuple[str, str, str, str, str]


def discover_providers(
    group: str = PROVIDER_ENTRY_POINT_GROUP,
    *,
    read_policy: ReadPolicy = "live",
    on_gap: OnGap = "dispatch",
    transport_registry: Mapping[TransportKey, tuple[Transport, ...]] | None = None,
    registry: Registry | None = None,
    explicit: Mapping[str, str] | None = None,
    controlled: bool = False,
) -> dict[str, DataProvider]:
    """Discover providers; strict-local trusts only caller-controlled exact registrations.

    Registration keys are distribution name, version, entry-point group, name and value.
    The caller must independently trust the registered installed distribution's code.

    A provider that declares credentials (``AuthDeclaring``) is admitted under ``read_policy``
    before any credential source is touched, then constructed with the set resolved by
    ``resolve_auth`` from the explicit field-name mapping, the shared file, or an allowed
    environment source. ``registry`` is optional and never finalized here: the caller owns the
    registry lifecycle, and the reservations recorded during discovery affect unknown-key
    diagnostics only after the caller finalizes.
    """
    if read_policy not in ("live", "strict_local", "local_first"):
        raise ValueError(f"unknown read policy: {read_policy!r}")
    if on_gap not in ("dispatch", "reject"):
        raise ValueError(f"unknown gap policy: {on_gap!r}")
    providers: dict[str, DataProvider] = {}
    declarations: dict[str, AuthDeclaration] = {}
    eps = _entry_points(group)
    if read_policy == "strict_local":
        registry_entries = transport_registry if transport_registry is not None else {}
        for ep in eps:
            key = _transport_key(ep)
            if key is None or registry_entries.get(key) != ("file",):
                raise LiveTransportRefused(ep.name)
    loaded = [(ep, _load_entry_point(ep)) for ep in eps]
    for ep, obj in loaded:
        _refuse_storage_requirement(ep.name, obj)
        _refuse_mixed_provider(ep.name, obj)
        if isinstance(obj, (RowProviderFactory, RowProviderSpec)):
            _check_capability_ids(ep.name, (obj.capability_id,))
        else:
            capabilities = getattr_static(obj, "capabilities", ())
            # A protocol property is evaluated after construction; static tuples are
            # checked before credentials or provider activation.
            if isinstance(obj, type) and isinstance(capabilities, property):
                continue
            if not isinstance(obj, type):
                capabilities = getattr(obj, "capabilities", ())
            if not isinstance(capabilities, tuple):
                raise ProviderDiscoveryError(f"provider {ep.name!r} has invalid declarations")
            _check_capability_ids(ep.name, (item.capability_id for item in capabilities))
    for ep, obj in loaded:
        if isinstance(obj, (RowProviderFactory, RowProviderSpec)):
            # Row entries are activated by batch discovery with a schema and source settings.
            if obj.provider_id != ep.name or isinstance(obj, DataProvider):
                raise ProviderDiscoveryError(f"invalid row entry point {ep.name!r}")
            continue
        if isinstance(obj, AuthDeclaring):
            obj = _construct_declaring(
                ep.name, obj, read_policy, declarations, registry, explicit, controlled
            )
        if isinstance(obj, type):
            obj = obj()
        if not isinstance(obj, DataProvider):
            raise ProviderDiscoveryError(f"entry point {ep.name!r} does not implement DataProvider")
        _check_capability_ids(ep.name, (item.capability_id for item in obj.capabilities))
        providers[ep.name] = obj
    return providers


def _check_capability_ids(name: str, identifiers: Iterable[str]) -> None:
    for capability in identifiers:
        replacement = CANONICAL_CAPABILITY_IDS.get(capability, capability)
        if replacement != capability:
            raise ProviderDiscoveryError(
                f"provider {name!r} declares retired capability {capability!r}; use {replacement!r}"
            )


def _entry_points(group: str) -> list[EntryPoint]:
    try:
        return list(entry_points(group=group))
    except TypeError as exc:
        raise ProviderDiscoveryError(f"cannot read entry-point group {group!r}: {exc}") from exc


def _load_entry_point(ep: EntryPoint) -> object:
    try:
        return ep.load()
    except Exception as exc:
        raise ProviderDiscoveryError(f"entry point {ep.name!r} failed to load: {exc}") from exc


def _refuse_mixed_provider(name: str, provider: object) -> None:
    if isinstance(provider, (RowProviderSpec, RowProviderFactory)) or callable(
        getattr(provider, "fetch", None)
    ):
        for method in ("acquire", "export"):
            if callable(getattr(provider, method, None)):
                raise ProviderDiscoveryError(f"provider {name!r} exposes both fetch and {method}")


def _refuse_storage_requirement(name: str, provider: object) -> None:
    """Reject explicit storage requirements before configuration or activation."""
    marker = getattr(provider, "storage_location_required", False)
    if type(marker) is not bool or marker:
        raise ProviderDiscoveryError(f"provider {name!r} has an unsupported storage declaration")


def _construct_declaring(
    name: str,
    obj: AuthDeclaring,
    read_policy: ReadPolicy,
    declarations: dict[str, AuthDeclaration],
    registry: Registry | None,
    explicit: Mapping[str, str] | None,
    controlled: bool,
) -> object:
    """Admit a declaring provider class, then construct it with resolved credentials."""
    if not isinstance(obj, type):
        raise ProviderDiscoveryError(
            f"entry point {name!r} declares credentials but is not a class"
        )
    try:
        admit(cast("DataProvider", obj), read_policy)
    except AttributeError as exc:
        raise ProviderDiscoveryError(
            "a declaring provider must expose transports statically"
        ) from exc
    declaration = obj.auth
    previous = declarations.get(declaration.provider)
    if previous is not None:
        keys = previous.disagreeing_keys(declaration)
        if keys:
            raise ProviderDiscoveryError(
                f"conflicting credential declarations for {declaration.provider}: {keys}"
            )
    declarations[declaration.provider] = declaration
    try:
        credentials = resolve_auth(
            declaration, registry=registry, explicit=explicit, controlled=controlled
        )
        instance = cast("DataProvider", obj(credentials=credentials))
    except ValueError as exc:
        raise ProviderDiscoveryError(f"entry point {name!r} credentials: {exc}") from exc
    return instance


def _transport_key(ep: EntryPoint) -> TransportKey | None:
    dist = ep.dist
    if dist is None:
        return None
    name = dist.metadata.get("Name")
    version = dist.version
    if not name or not version:
        return None
    return (name, version, ep.group, ep.name, ep.value)


def admit(provider: DataProvider, read_policy: ReadPolicy) -> None:
    """Check an already constructed provider; discovery must enforce policy earlier."""
    if read_policy == "strict_local" and provider.transports != ("file",):
        raise LiveTransportRefused(provider.provider_id)


def locate(record: RevisionRecord, root: Path) -> Path:
    """Default locator: the record's files are relative to ``root``; the first file must exist."""
    if not record.files:
        raise FileNotFoundError(f"revision {record.revision_id!r} lists no files")
    return root / record.files[0].path


__all__ = ["admit", "discover_providers", "locate"]
