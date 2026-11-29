"""Host: entry-point discovery and strict-local admission. Protocols only; no provider behavior."""

from __future__ import annotations

from collections.abc import Mapping
from importlib.metadata import EntryPoint, entry_points
from pathlib import Path

from joseph_api import RevisionRecord

from joseph_dal.exceptions import LiveTransportRefused, ProviderDiscoveryError
from joseph_dal.protocols import (
    PROVIDER_ENTRY_POINT_GROUP,
    DataProvider,
    OnGap,
    ReadPolicy,
    Transport,
)

TransportKey = tuple[str, str, str, str, str]


def discover_providers(
    group: str = PROVIDER_ENTRY_POINT_GROUP,
    *,
    read_policy: ReadPolicy = "live",
    on_gap: OnGap = "dispatch",
    transport_registry: Mapping[TransportKey, tuple[Transport, ...]] | None = None,
) -> dict[str, DataProvider]:
    """Discover providers; strict-local trusts only caller-controlled exact registrations.

    Registration keys are distribution name, version, entry-point group, name and value.
    The caller must independently trust the registered installed distribution's code.
    """
    if read_policy not in ("live", "strict_local", "local_first"):
        raise ValueError(f"unknown read policy: {read_policy!r}")
    if on_gap not in ("dispatch", "reject"):
        raise ValueError(f"unknown gap policy: {on_gap!r}")
    providers: dict[str, DataProvider] = {}
    try:
        eps = list(entry_points(group=group))
    except TypeError as exc:  # pragma: no cover - platform metadata differences
        raise ProviderDiscoveryError(f"cannot read entry-point group {group!r}: {exc}") from exc
    if read_policy == "strict_local":
        registry = transport_registry if transport_registry is not None else {}
        for ep in eps:
            key = _transport_key(ep)
            if key is None or registry.get(key) != ("file",):
                raise LiveTransportRefused(ep.name)
    for ep in eps:
        try:
            obj = ep.load()
        except Exception as exc:
            raise ProviderDiscoveryError(f"entry point {ep.name!r} failed to load: {exc}") from exc
        if isinstance(obj, type):
            obj = obj()
        if not isinstance(obj, DataProvider):
            raise ProviderDiscoveryError(f"entry point {ep.name!r} does not implement DataProvider")
        providers[ep.name] = obj
    return providers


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
