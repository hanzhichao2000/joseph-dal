"""Distribution-scoped preflight without eager provider activation."""

from __future__ import annotations

from collections.abc import Iterable, Iterator, Mapping, Sequence
from dataclasses import dataclass, field
from datetime import date, datetime
from hashlib import sha256
from importlib.metadata import EntryPoint
from inspect import getattr_static
from pathlib import Path
from re import fullmatch
from typing import Any, cast

from joseph_api import AuthDeclaration
from joseph_api.env import Registry

from joseph_dal.coverage import Coverage, CoverageCell
from joseph_dal.exceptions import (
    DalHostError,
    LiveTransportRefused,
    ProviderDiscoveryError,
    UnsupportedDemand,
)
from joseph_dal.host import (
    TransportKey,
    _construct_declaring,
    _transport_key,
    scoped_entry_points,
)
from joseph_dal.preflight import GapError, PreflightResult, SourceSpec, preflight
from joseph_dal.preflight_cache import cached_preflight
from joseph_dal.protocols import (
    PROVIDER_ENTRY_POINT_GROUP,
    AuthDeclaring,
    CapabilityDeclaration,
    OnGap,
    ReadPolicy,
    Transport,
)
from joseph_dal.verify import AdmittedRevision


def _validate_provider_id(name: str) -> None:
    if fullmatch(r"[A-Za-z0-9][A-Za-z0-9_.-]*", name) is None:
        raise ProviderDiscoveryError(f"invalid batch provider ID {name!r}")


def _check_cache_namespace(path: Path) -> None:
    if path.is_symlink() or (path.exists() and not path.is_dir()):
        raise DalHostError("provider cache namespace must be a real directory")


@dataclass(frozen=True)
class BatchProviderRegistration:
    """Installed declaration plus caller-owned admission settings for later acquisition."""

    entry: EntryPoint
    provider: type[Any]
    transports: tuple[Transport, ...]
    capabilities: Mapping[str, CapabilityDeclaration]
    registry: Registry | None = field(repr=False)
    explicit: Mapping[str, str] | None = field(repr=False)
    controlled: bool
    trusted_local: bool

    def activate(self, read_policy: ReadPolicy) -> object:
        if read_policy == "strict_local" and (
            not self.trusted_local or self.transports != ("file",)
        ):
            raise LiveTransportRefused(self.entry.name)
        try:
            if isinstance(self.provider, AuthDeclaring):
                return _construct_declaring(
                    self.entry.name,
                    self.provider,
                    read_policy,
                    {},
                    self.registry,
                    self.explicit,
                    self.controlled,
                )
            return self.provider()
        except Exception as exc:  # noqa: BLE001
            raise DalHostError(
                f"provider {self.entry.name!r} could not activate ({type(exc).__name__})"
            ) from None


def discover_batch_providers(
    distributions: Sequence[str],
    *,
    transport_registry: Mapping[TransportKey, tuple[Transport, ...]] | None = None,
    registry: Registry | None = None,
    explicit: Mapping[str, str] | None = None,
    controlled: bool = False,
) -> dict[str, BatchProviderRegistration]:
    """Load declarations from named packages without resolving auth or constructing providers."""
    entries = scoped_entry_points(distributions, PROVIDER_ENTRY_POINT_GROUP)
    for name in entries:
        _validate_provider_id(name)
    providers: dict[str, BatchProviderRegistration] = {}
    declarations: dict[str, AuthDeclaration] = {}
    for name, entry in entries.items():
        try:
            provider = entry.load()
        except Exception as exc:  # noqa: BLE001
            raise ProviderDiscoveryError(
                f"provider {name!r} failed to load ({type(exc).__name__})"
            ) from None
        if not isinstance(provider, type) or getattr(provider, "provider_id", None) != name:
            raise ProviderDiscoveryError(
                f"provider {name!r} must register a class with a matching provider_id"
            )
        capabilities = getattr(provider, "capabilities", None)
        transports = getattr(provider, "transports", None)
        if (
            not isinstance(capabilities, tuple)
            or not all(isinstance(item, CapabilityDeclaration) for item in capabilities)
            or not isinstance(transports, tuple)
            or not transports
            or any(transport not in ("live", "file") for transport in transports)
        ):
            raise ProviderDiscoveryError(f"provider {name!r} has invalid declarations")
        capabilities_by_id = {item.capability_id: item for item in capabilities}
        if len(capabilities_by_id) != len(capabilities):
            raise ProviderDiscoveryError(f"provider {name!r} repeats a capability ID")
        if isinstance(provider, AuthDeclaring):
            auth = provider.auth
            if not isinstance(auth, AuthDeclaration):
                raise ProviderDiscoveryError(f"provider {name!r} has an invalid auth declaration")
            previous = declarations.get(auth.provider)
            if previous is not None and previous.disagreeing_keys(auth):
                raise ProviderDiscoveryError(
                    f"provider {name!r} has conflicting credential declarations"
                )
            declarations[auth.provider] = auth
        key = _transport_key(entry)
        providers[name] = BatchProviderRegistration(
            entry,
            provider,
            transports,
            capabilities_by_id,
            registry,
            explicit,
            controlled,
            key is not None
            and transport_registry is not None
            and transport_registry.get(key) == ("file",),
        )
    return providers


@dataclass
class _BatchSource:
    registration: BatchProviderRegistration
    declaration: CapabilityDeclaration
    read_policy: ReadPolicy
    work_dir: Path
    target_dir: Path
    on_gap: OnGap = "dispatch"
    exclusive_scopes: bool = True

    @property
    def source(self) -> str:
        return self.declaration.source

    @property
    def schema_version(self) -> str:
        return self.declaration.schema_version

    @property
    def receipt_name(self) -> str:
        return cast(str, getattr(self.registration.provider, "receipt_name", "receipt.json"))

    def _check_offline_methods(self, *, cached: bool) -> None:
        methods = ["compatible", "coverage", "iter_events"]
        if cached:
            methods.append("closed_week_before")
        for method in methods:
            descriptor = getattr_static(self.registration.provider, method, None)
            if not isinstance(descriptor, (staticmethod, classmethod)):
                raise ProviderDiscoveryError(
                    f"provider {self.registration.entry.name!r} requires an offline {method} method"
                )

    def closed_week_before(self) -> date:
        return cast(date, self.registration.provider.closed_week_before())

    def compatible(self, revision: AdmittedRevision) -> bool:
        try:
            compatible = self.registration.provider.compatible(revision)
        except Exception as exc:  # noqa: BLE001
            raise self._failed("compatibility check", exc) from None
        if type(compatible) is not bool:
            raise DalHostError(
                f"provider {self.registration.entry.name!r} returned invalid compatibility"
            )
        return compatible

    def coverage(self, revision: AdmittedRevision) -> Coverage:
        try:
            value = self.registration.provider.coverage(revision)
        except Exception as exc:  # noqa: BLE001
            raise self._failed("coverage check", exc) from None
        if not isinstance(value, Coverage) or (
            (value.source, value.schema_version) != (self.source, self.schema_version)
            or any(cell.capability_id != self.declaration.capability_id for cell in value.cells)
        ):
            raise DalHostError(
                f"provider {self.registration.entry.name!r} returned invalid coverage"
            )
        return value

    def iter_events(
        self, revision: AdmittedRevision, capability: str
    ) -> Iterator[tuple[CoverageCell, datetime, Any]]:
        try:
            yield from self.registration.provider.iter_events(revision, capability)
        except Exception as exc:  # noqa: BLE001
            raise self._failed("revision decoding", exc) from None

    def acquire(self, demand: frozenset[CoverageCell]) -> Iterator[Path]:
        self.target_dir.mkdir(parents=True, exist_ok=True)
        _check_cache_namespace(self.target_dir)
        provider = self.registration.activate(self.read_policy)
        acquire = getattr(provider, "acquire", None)
        if not callable(acquire):
            raise ProviderDiscoveryError(
                f"provider {self.registration.entry.name!r} requires an acquire method"
            )
        try:
            roots = tuple(acquire(demand, target_dir=self.target_dir))
        except (GapError, UnsupportedDemand):
            raise
        except Exception as exc:  # noqa: BLE001
            raise self._failed("acquisition", exc) from None
        _check_cache_namespace(self.target_dir)
        namespace = self.target_dir.resolve()
        if any(
            not isinstance(root, Path)
            or root.name.startswith(".")
            or root.parent.resolve() != namespace
            for root in roots
        ):
            raise DalHostError(
                f"provider {self.registration.entry.name!r} returned a revision outside its cache layout"
            )
        yield from sorted(self.target_dir / root.name for root in roots)

    def _failed(self, operation: str, error: Exception) -> DalHostError:
        return DalHostError(
            f"provider {self.registration.entry.name!r} failed {operation} ({type(error).__name__})"
        )


def select_preflight(
    demand: Iterable[CoverageCell],
    provider_ids: Sequence[str],
    providers: Mapping[str, BatchProviderRegistration],
    *,
    work_dir: Path,
    cache_dir: Path | None = None,
    revisions: tuple[Path, ...] = (),
    manifest: Mapping[str, Any] | None = None,
    read_policy: ReadPolicy = "local_first",
) -> tuple[str, PreflightResult]:
    """Resolve one nonempty capability demand, trying each provider for the whole demand."""
    requested = frozenset(demand)
    capabilities = {cell.capability_id for cell in requested}
    if len(capabilities) != 1:
        raise ValueError("preflight requires a nonempty demand for one capability")
    if not provider_ids or len(set(provider_ids)) != len(provider_ids):
        raise ValueError("preflight requires distinct provider IDs in priority order")
    for provider_id in provider_ids:
        _validate_provider_id(provider_id)
    missing = set(provider_ids) - providers.keys()
    if missing:
        raise ProviderDiscoveryError(f"providers not registered: {sorted(missing)}")
    pinned = bool(revisions) or manifest is not None
    if pinned:
        if cache_dir is not None or len(provider_ids) != 1 or (revisions and manifest is not None):
            raise ValueError("explicit replay needs one provider and no automatic cache lookup")
        read_policy = "strict_local"
    elif cache_dir is None or read_policy != "local_first":
        raise ValueError("automatic preflight needs a cache directory and local_first policy")

    capability = next(iter(capabilities))
    last_gap = requested
    for provider_id in provider_ids:
        registration = providers[provider_id]
        declaration = registration.capabilities.get(capability)
        if declaration is None:
            continue
        provider_cache = None
        if cache_dir is not None:
            provider_cache = (
                cache_dir / f"provider-{sha256(provider_id.encode('ascii')).hexdigest()}"
            )
            _check_cache_namespace(provider_cache)
        source = _BatchSource(
            registration, declaration, read_policy, work_dir, provider_cache or work_dir
        )
        source._check_offline_methods(cached=provider_cache is not None)
        spec = SourceSpec(source, revisions=revisions, manifest=manifest)
        try:
            result = (
                cached_preflight(requested, spec, provider_cache)
                if provider_cache is not None
                else preflight(requested, spec)
            )
        except GapError as exc:
            if pinned:
                raise
            last_gap = exc.gaps
            continue
        except UnsupportedDemand:
            if pinned:
                raise
            continue
        return provider_id, result
    raise GapError(last_gap)
