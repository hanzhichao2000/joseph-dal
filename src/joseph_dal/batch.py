"""Preflight for selected plugin modules without eager provider activation."""

from __future__ import annotations

import copy
import json
import os
from collections.abc import Callable, Iterable, Iterator, Mapping, Sequence
from contextlib import contextmanager
from contextvars import ContextVar
from dataclasses import dataclass, field, replace
from datetime import UTC, date, datetime
from functools import cache, partial
from hashlib import sha256
from inspect import getattr_static
from pathlib import Path
from re import fullmatch
from threading import Lock
from types import MappingProxyType, ModuleType
from typing import Any, cast

from joseph_api import AuthDeclaration, Credentials, RevisionRecord
from joseph_api.env import Declaration, Registry

from joseph_dal._cache_index import CacheIndex
from joseph_dal._cache_store import (
    maintain_cache_root,
    mark_managed,
    record_access,
    retire_corrupt,
)
from joseph_dal.budget import TransportBudget
from joseph_dal.cache_policy import check_uncached_features, resolve_cache_policy
from joseph_dal.capability_ids import (
    CANONICAL_CAPABILITY_IDS,
    LEGACY_EXPLICIT_MINUTE_IDS,
    LEGACY_MINUTE_INTERVALS,
)
from joseph_dal.contract_binding import ContractBinding, contract_binding_scope
from joseph_dal.counters import source_counter_scope
from joseph_dal.coverage import Coverage, CoverageCell
from joseph_dal.exceptions import (
    ArchiveAcquisitionError,
    DalHostError,
    LiveTransportRefused,
    ProviderDiscoveryError,
    UnsupportedDemand,
)
from joseph_dal.futures_schema import safe_validation_reason
from joseph_dal.host import (
    _construct_declaring,
    _refuse_mixed_provider,
    _refuse_storage_requirement,
)
from joseph_dal.memory_batch import MEMORY_MODE, admit_memory
from joseph_dal.preflight import (
    GapError,
    PreflightResult,
    SourceSpec,
    _cells,
    _persist_work_manifest,
    _preflight,
)
from joseph_dal.preflight_cache import _cached_preflight
from joseph_dal.protocols import (
    AuthDeclaring,
    CapabilityDeclaration,
    OnGap,
    ReadPolicy,
    Transport,
)
from joseph_dal.row_provider import (
    RowProviderError,
    RowProviderFactory,
    RowProviderSpec,
    SchemaReaderMissing,
    SchemaRegistry,
    SchemaVersionRefused,
)
from joseph_dal.streaming import _decode_scoped
from joseph_dal.verify import AdmittedRevision, _AdmissionMemo, admit_receipt_file


def _validate_provider_id(name: str) -> None:
    if not isinstance(name, str) or fullmatch(r"[A-Za-z0-9][A-Za-z0-9_.-]*", name) is None:
        raise ProviderDiscoveryError(f"invalid batch provider ID {name!r}")


def _check_cache_namespace(path: Path) -> None:
    if path.is_symlink() or (path.exists() and not path.is_dir()):
        raise DalHostError("provider cache namespace must be a real directory")


def resolve_cache_root(cache_dir: Path | None = None) -> Path:
    """Resolve the batch cache root without creating it."""
    if cache_dir is not None:
        return Path(cache_dir).expanduser().resolve()
    xdg = os.environ.get("XDG_CACHE_HOME")
    base = Path(xdg) if xdg and Path(xdg).is_absolute() else Path.home() / ".cache"
    return (base / "joseph-dal").resolve()


def _location_root(
    provider_id: str,
    provider_settings: Mapping[str, Mapping[str, Any]] | None,
    default_root: Path,
) -> Path:
    entry = (provider_settings or {}).get(provider_id)
    location = entry.get("location") if isinstance(entry, Mapping) else None
    if location is None:
        return default_root
    if not isinstance(location, str) or not location.strip():
        raise DalHostError(f"dal.providers.{provider_id}.location must be a path string")
    return Path(location).expanduser().resolve()


def cache_publication_hook(
    registration: BatchProviderRegistration,
    capability: str,
    cache_dir: Path | None = None,
    *,
    maintain: bool = True,
) -> Callable[[Path, RevisionRecord], None]:
    """Bind a verified publisher to this registration's existing cache index."""
    declaration = registration.capabilities[capability]
    namespace = resolve_cache_root(cache_dir) / (
        f"provider-{sha256(registration.provider_id.encode('ascii')).hexdigest()}"
    )
    _check_cache_namespace(namespace)
    source = _BatchSource(
        registration, declaration, "local_first", namespace, namespace, maintain=maintain
    )
    source._check_offline_methods(cached=True)

    def published(root: Path, record: RevisionRecord) -> None:
        _check_cache_namespace(namespace)
        root = Path(root)
        if root.is_symlink() or root.name.startswith(".") or root.parent.resolve() != namespace:
            raise DalHostError("published revision is outside provider cache namespace")
        root = namespace / root.name
        receipt = root / source.receipt_name
        before = receipt.stat()
        revision = admit_receipt_file(root, source.receipt_name, record)
        after = receipt.stat()
        if (
            before.st_dev,
            before.st_ino,
            before.st_mtime_ns,
            before.st_ctime_ns,
            before.st_size,
        ) != (after.st_dev, after.st_ino, after.st_mtime_ns, after.st_ctime_ns, after.st_size):
            raise DalHostError("published receipt changed during verification")
        if (record.source, record.capability_id) != (declaration.source, capability):
            raise DalHostError("published revision is incompatible with the cache index")
        if record.schema_version != declaration.schema_version:
            if declaration.previous_schema_version is None:
                raise DalHostError("published revision is incompatible with the cache index")
            if record.schema_version != declaration.previous_schema_version:
                raise SchemaVersionRefused(
                    capability,
                    record.schema_version,
                    declaration.schema_version,
                    declaration.previous_schema_version,
                )
        if not source.compatible(revision):
            raise DalHostError("published revision is incompatible with the cache index")
        coverage = source.coverage(revision)
        if not coverage.supported:
            raise DalHostError("published revision has unsupported coverage")
        if maintain:
            mark_managed(root, source.receipt_name, record, revision._root_identity, after)
            record_access(root, revision._root_identity, source.receipt_name, record)
        index = source._cache_index(namespace)
        index.register(root, coverage.cells, after, revision._root_identity)
        if maintain:
            maintain_cache_root(namespace.parent)

    return published


@dataclass
class _BatchMaintenance:
    lock: Lock = field(default_factory=Lock)
    roots: set[Path] = field(default_factory=set)

    def start(self, root: Path) -> None:
        with self.lock:
            if root not in self.roots:
                maintain_cache_root(root)
                self.roots.add(root)


_acquisition_observer: ContextVar[Callable[[RevisionRecord, datetime], None] | None] = ContextVar(
    "dal_acquisition_observer", default=None
)


@contextmanager
def acquisition_observer(callback: Callable[[RevisionRecord, datetime], None]) -> Iterator[None]:
    """Observe newly created revisions, without attributing a time to cache hits."""
    token = _acquisition_observer.set(callback)
    try:
        yield
    finally:
        _acquisition_observer.reset(token)


@dataclass(frozen=True)
class BatchProviderRegistration:
    """Provider declaration plus caller-owned admission settings for later acquisition."""

    provider_id: str
    provider: type[Any]
    transports: tuple[Transport, ...]
    capabilities: Mapping[str, CapabilityDeclaration]
    registry: Registry | None = field(repr=False)
    explicit: Mapping[str, str] | None = field(repr=False)
    controlled: bool
    trusted_local: bool
    offline_config: Mapping[str, str] = field(default_factory=dict, repr=False)
    _admission_memo: _AdmissionMemo = field(
        default_factory=_AdmissionMemo, repr=False, compare=False
    )
    _cache_indexes: dict[tuple[Path, str, str], CacheIndex] = field(
        default_factory=dict, repr=False, compare=False
    )
    _maintenance: _BatchMaintenance = field(
        default_factory=_BatchMaintenance, repr=False, compare=False
    )

    _transport_budget: TransportBudget | None = field(default=None, repr=False, compare=False)

    @property
    def cache_default(self) -> bool:
        """The provider's declared cache default; providers that declare none cache."""
        return getattr(self.provider, "cache_default", True) is not False

    @property
    def memory_batch(self) -> bool:
        """A live provider whose rows are admitted in memory; file preflight refuses it."""
        return getattr(self.provider, "memory_batch", False) is True

    def memory_source(self, capability: str, settings: Mapping[str, Any]) -> Any:
        """Activate under the live policy and build the in-memory source for one capability."""
        if capability not in self.capabilities:
            raise UnsupportedDemand(f"provider {self.provider_id!r} has no {capability} capability")
        provider = self.activate("live")
        factory = getattr(provider, "memory_sources", None)
        if not callable(factory):
            raise ProviderDiscoveryError(
                f"provider {self.provider_id!r} requires a memory_sources method"
            )
        try:
            source = factory(capability, dict(settings))
        except Exception as exc:  # noqa: BLE001
            raise DalHostError(
                f"provider {self.provider_id!r} could not configure in-memory {capability} "
                f"({type(exc).__name__})"
            ) from None
        if (
            getattr(source, "provider_id", None) != self.provider_id
            or getattr(getattr(source, "declaration", None), "capability_id", None) != capability
            or not callable(getattr(source, "rows", None))
        ):
            raise DalHostError(
                f"provider {self.provider_id!r} returned an invalid in-memory source"
            )
        return source

    def activate(self, read_policy: ReadPolicy) -> object:
        if read_policy == "strict_local" and (
            not self.trusted_local or self.transports != ("file",)
        ):
            raise LiveTransportRefused(self.provider_id)
        try:
            if isinstance(self.provider, AuthDeclaring):
                return _construct_declaring(
                    self.provider_id,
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
                f"provider {self.provider_id!r} could not activate ({type(exc).__name__})"
            ) from None


def _check_rejected_environment(provider: object, offline_config: Mapping[str, str] | None) -> None:
    rejected = getattr(provider, "rejected_environment_names", ())
    if not isinstance(rejected, tuple) or any(
        not isinstance(item, str) or fullmatch(r"[A-Z][A-Z0-9_]*", item) is None
        for item in rejected
    ):
        raise ProviderDiscoveryError("invalid rejected environment field names")
    for item in rejected:
        if item in os.environ or (offline_config is not None and item in offline_config):
            raise ProviderDiscoveryError(f"rejected environment field {item}")


def _restrict_fetch(spec: RowProviderSpec, budget: TransportBudget) -> RowProviderSpec:
    def fetch(cells: frozenset[CoverageCell]) -> Any:
        if not cells or not cells <= budget.cells:
            raise ProviderDiscoveryError("fetch outside authorized transport scope")
        return spec.fetch(cells)

    return replace(spec, fetch=fetch)


def discover_batch_providers(
    modules: Sequence[ModuleType],
    *,
    trusted_local_providers: Mapping[str, type[Any]] | None = None,
    trusted_budget_factories: Mapping[str, tuple[RowProviderFactory, str]] | None = None,
    registry: Registry | None = None,
    explicit: Mapping[str, str] | None = None,
    controlled: bool = False,
    offline_config: Mapping[str, str] | None = None,
    provider_ids: set[str] | frozenset[str] | None = None,
    schemas: SchemaRegistry | None = None,
    provider_settings: Mapping[str, Mapping[str, Any]] | None = None,
) -> dict[str, BatchProviderRegistration]:
    """Read module registrations without activation, optionally selecting provider IDs."""
    exports: dict[str, type[Any]] = {}
    specs: dict[str, RowProviderSpec] = {}
    declarations: dict[str, AuthDeclaration] = {}
    selected: dict[str, Any] = {}
    ready = False

    def credentials_for(auth: AuthDeclaration) -> Credentials:
        from joseph_api import resolve_auth

        if not ready:
            raise ProviderDiscoveryError("credentials are unavailable during discovery")
        return resolve_auth(auth, registry=registry, explicit=explicit, controlled=controlled)

    for module in modules:
        entries = vars(module).get("DAL_PROVIDERS", {})
        if not isinstance(entries, Mapping):
            raise ProviderDiscoveryError(f"{module.__name__!r} DAL_PROVIDERS must be a mapping")
        for name, provider in entries.items():
            if provider_ids is not None and name not in provider_ids:
                continue
            _validate_provider_id(name)
            if name in selected:
                raise ProviderDiscoveryError(f"conflicting batch provider registration {name!r}")
            _refuse_mixed_provider(name, provider)
            _refuse_storage_requirement(name, provider)
            _check_rejected_environment(provider, offline_config)
            selected[name] = provider

    for name, provider in selected.items():
        settings_for_source = (provider_settings or {}).get(name, {})
        binding = None
        if isinstance(settings_for_source, Mapping) and "transport_budget" in settings_for_source:
            binding = settings_for_source["transport_budget"]
            if (
                not isinstance(binding, TransportBudget)
                or binding.provider_id != name
                or not isinstance(provider, RowProviderFactory)
                or any(cell.capability_id != provider.capability_id for cell in binding.cells)
            ):
                raise ProviderDiscoveryError(
                    f"provider {name!r} requires a matching budget-aware row factory"
                )
            trusted = (trusted_budget_factories or {}).get(name)
            if trusted is None or trusted[0] is not provider or trusted[1] != binding.revision:
                raise ProviderDiscoveryError(
                    f"provider {name!r} lacks an audited transport binding"
                )
        if isinstance(provider, RowProviderFactory):
            from inspect import Parameter, signature

            if (
                provider.provider_id != name
                or not provider.capability_id
                or not callable(provider.create)
            ):
                raise ProviderDiscoveryError(
                    f"row factory {name!r} has invalid identity or callable"
                )
            factory_settings = (provider_settings or {}).get(name, {})
            if not isinstance(factory_settings, Mapping) or any(
                not isinstance(key, str) for key in factory_settings
            ):
                raise ProviderDiscoveryError(
                    f"provider {name!r} capability {provider.capability_id!r} settings must be a mapping"
                )
            values = dict(factory_settings)
            if provider.credential_declaration is not None:
                auth = provider.credential_declaration
                if not isinstance(auth, AuthDeclaration) or "credentials" in values:
                    raise ProviderDiscoveryError(
                        f"provider {name!r} requires host-managed credentials"
                    )
                previous = declarations.get(auth.provider)
                if previous is not None and previous.disagreeing_keys(auth):
                    raise ProviderDiscoveryError(
                        f"provider {name!r} has conflicting credential declarations"
                    )
                declarations[auth.provider] = auth
                values["credentials"] = cache(partial(credentials_for, auth))
            cache_setting = values.pop("cache", True)
            location_setting = values.pop("location", None)
            if location_setting is not None and (
                not isinstance(location_setting, str) or not location_setting.strip()
            ):
                raise ProviderDiscoveryError(
                    f"provider {name!r} capability {provider.capability_id!r} "
                    "setting 'location' must be a path string"
                )
            if type(cache_setting) is not bool:
                raise ProviderDiscoveryError(
                    f"provider {name!r} capability {provider.capability_id!r} setting 'cache' must be bool"
                )
            try:
                factory_signature = signature(provider.create)
                if binding is not None and "session" in factory_signature.parameters:
                    raise TypeError("restricted acquisition cannot use a caller-managed session")
                if any(
                    p.kind == Parameter.VAR_KEYWORD for p in factory_signature.parameters.values()
                ):
                    raise TypeError("factory must declare its settings explicitly")
                factory_signature.bind(**values)
            except TypeError as exc:
                raise ProviderDiscoveryError(
                    f"provider {name!r} capability {provider.capability_id!r} setting error: {exc}"
                ) from None
            try:
                spec = provider.create(**values)
            except (TypeError, ValueError) as exc:
                raise ProviderDiscoveryError(
                    f"provider {name!r} capability {provider.capability_id!r} invalid settings {sorted(values)} ({type(exc).__name__})"
                ) from None
            if not isinstance(spec, RowProviderSpec) or (
                spec.provider_id,
                spec.capability_id,
            ) != (name, provider.capability_id):
                raise ProviderDiscoveryError(
                    f"row factory {name!r} capability {provider.capability_id!r} returned invalid spec"
                )
            _refuse_storage_requirement(name, spec)
            _check_rejected_environment(spec, offline_config)
            _refuse_mixed_provider(name, spec)
            _refuse_row_schema_version(name, spec, spec.capability_id)
            specs[name] = _restrict_fetch(spec, binding) if binding is not None else spec
            continue
        if isinstance(provider, RowProviderSpec):
            if provider.provider_id != name:
                raise ProviderDiscoveryError(
                    f"row provider {name!r} must register with a matching provider_id"
                )
            _refuse_row_schema_version(name, provider, provider.capability_id)
            specs[name] = provider
            continue
        if not isinstance(provider, type) or getattr(provider, "provider_id", None) != name:
            raise ProviderDiscoveryError(
                f"provider {name!r} must register a class with a matching provider_id"
            )
        if callable(getattr(provider, "fetch", None)):
            _refuse_row_schema_version(name, provider, getattr(provider, "capability_id", None))
        exports[name] = provider

    providers: dict[str, BatchProviderRegistration] = {}
    maintenance = _BatchMaintenance()
    offline_declarations: dict[str, Declaration] = {}
    for name, provider in exports.items():
        settings = getattr(provider, "offline_declarations", ())
        if (
            not isinstance(settings, tuple)
            or not all(isinstance(item, Declaration) for item in settings)
            or (getattr(provider, "offline_session", None) is not None and not settings)
        ):
            raise ProviderDiscoveryError(f"provider {name!r} has invalid offline declarations")
        for setting in settings:
            if (
                not isinstance(setting.name, str)
                or fullmatch(r"[A-Z][A-Z0-9_]*", setting.name) is None
            ):
                raise ProviderDiscoveryError(f"provider {name!r} has invalid offline field name")
            previous_setting = offline_declarations.get(setting.name)
            if previous_setting is not None and previous_setting != setting:
                raise ProviderDiscoveryError(
                    f"provider {name!r} has conflicting offline declaration {setting.name}"
                )
            offline_declarations[setting.name] = setting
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
        published_only = getattr(provider, "published_only", False)
        if type(published_only) is not bool or (published_only and transports != ("file",)):
            raise ProviderDiscoveryError(
                f"provider {name!r} has invalid published-only declaration"
            )
        memory_batch = getattr(provider, "memory_batch", False)
        if type(memory_batch) is not bool or (
            memory_batch and not callable(getattr(provider, "memory_sources", None))
        ):
            raise ProviderDiscoveryError(f"provider {name!r} has invalid in-memory declaration")
        for item in capabilities:
            canonical = CANONICAL_CAPABILITY_IDS.get(item.capability_id, item.capability_id)
            if canonical != item.capability_id and not getattr(provider, "legacy_adapter", None):
                raise ProviderDiscoveryError(
                    f"provider {name!r} declares retired capability {item.capability_id!r}; use {canonical!r}"
                )
            if item.projected_from is not None and (
                not item.projected_from
                or any(not upstream.strip() for upstream in item.projected_from)
            ):
                raise ProviderDiscoveryError(
                    f"provider {name!r} capability {item.capability_id!r} has an invalid "
                    "projected_from: a projection names its upstream capabilities"
                )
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
        providers[name] = BatchProviderRegistration(
            name,
            provider,
            transports,
            capabilities_by_id,
            registry,
            explicit,
            controlled,
            trusted_local_providers is not None and trusted_local_providers.get(name) is provider,
            MappingProxyType(dict(offline_config or {})),
            _maintenance=maintenance,
        )
    for name, spec in specs.items():
        if schemas is None:
            raise ProviderDiscoveryError(
                f"row provider {name!r} requires a capability schema registry"
            )
        from joseph_dal.row_registration import register_row_provider

        providers[name] = register_row_provider(
            spec, registry=schemas, controlled=controlled, offline_config=offline_config
        )
        binding = (provider_settings or {}).get(name, {}).get("transport_budget")
        if binding is not None:
            providers[name] = replace(providers[name], _transport_budget=binding)
    ready = True
    return providers


def _refuse_row_schema_version(name: str, provider: object, capability: object) -> None:
    """A row provider references a capability; DAL alone supplies its schema version."""
    missing = object()
    if getattr_static(provider, "schema_version", missing) is missing:
        declared = getattr(provider, "capabilities", None)
        if not declared:
            return
        capability = capability or getattr(next(iter(declared)), "capability_id", None)
    raise ProviderDiscoveryError(
        f"row provider {name!r} declares a schema_version for capability {capability!r}; "
        "DAL supplies the schema version from its registry"
    )


@dataclass
class _BatchSource:
    registration: BatchProviderRegistration
    declaration: CapabilityDeclaration
    read_policy: ReadPolicy
    work_dir: Path
    target_dir: Path
    on_gap: OnGap = "dispatch"
    exclusive_scopes: bool = True
    maintain: bool = True
    index_codes: Mapping[CoverageCell, str] | None = field(default=None, repr=False)
    offline: Any = field(init=False, repr=False)
    configured: bool = field(init=False, default=False)

    def __post_init__(self) -> None:
        factory = getattr(self.registration.provider, "offline_session", None)
        if factory is None:
            self.offline = self.registration.provider
            return
        if not callable(factory) or self.registration.transports != ("file",):
            raise ProviderDiscoveryError(
                f"provider {self.registration.provider_id!r} has invalid offline session declaration"
            )
        settings = getattr(self.registration.provider, "offline_declarations", ())
        for setting in settings:
            value = self.registration.offline_config.get(setting.name)
            if setting.required and (not isinstance(value, str) or not value.strip()):
                raise DalHostError(
                    f"provider {self.registration.provider_id!r} missing offline configuration field {setting.name}"
                )
        try:
            values = MappingProxyType(
                {
                    item.name: self.registration.offline_config[item.name]
                    for item in settings
                    if item.name in self.registration.offline_config
                }
            )
            self.offline = factory(values)
        except Exception as exc:  # noqa: BLE001
            error_field = getattr(exc, "field", None)
            if isinstance(error_field, str) and error_field in {item.name for item in settings}:
                raise DalHostError(
                    f"provider {self.registration.provider_id!r} invalid offline field {error_field}"
                ) from None
            raise DalHostError(
                f"provider {self.registration.provider_id!r} failed offline configuration ({type(exc).__name__})"
            ) from None
        params = getattr(type(self.offline), "__dataclass_params__", None)
        if params is None or not params.frozen:
            raise ProviderDiscoveryError(
                f"provider {self.registration.provider_id!r} requires an immutable offline session"
            )
        self.configured = True

    @property
    def legacy_adapter(self) -> dict[str, str] | None:
        return getattr(self.registration.provider, "legacy_adapter", None)

    @property
    def legacy_capability_id(self) -> str | None:
        return getattr(self.registration.provider, "legacy_capability_id", None)

    @property
    def single_revision(self) -> bool:
        return getattr(self.registration.provider, "single_revision", False) is True

    @property
    def requires_expected_record(self) -> bool:
        return getattr(self.registration.provider, "requires_expected_record", False) is True

    @property
    def _admission_memo(self) -> _AdmissionMemo:
        return self.registration._admission_memo

    def _cache_index(self, root: Path) -> CacheIndex:
        key = (root.resolve(), self.receipt_name, self.declaration.capability_id)
        return self.registration._cache_indexes.setdefault(key, CacheIndex(key[0], key[1]))

    def _register_cache_revision(self, root: Path, record: RevisionRecord) -> None:
        cache_publication_hook(
            self.registration,
            self.declaration.capability_id,
            self.target_dir.parent,
            maintain=self.maintain,
        )(root, record)

    def _retire_corrupt_revision(self, root: Path) -> bool:
        return retire_corrupt(
            root,
            self.receipt_name,
            self.source,
            self.schema_version,
            self.declaration.capability_id,
        )

    def _record_cache_access(self, revision: AdmittedRevision) -> None:
        record_access(revision._root, revision._root_identity, self.receipt_name, revision.record)

    def _start_cache(self) -> None:
        if self.maintain:
            self.registration._maintenance.start(self.target_dir.parent)

    @property
    def auth_source(self) -> Mapping[str, Any] | None:
        """Credential provenance a row provider declared; never the credential itself."""
        hook = getattr(self.registration.provider, "auth_source", None)
        return hook() if callable(hook) else None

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
        provider = self.registration.provider
        missing = object()
        scoped = self.offline if self.configured else provider
        if getattr_static(scoped, "iter_events_scoped", missing) is not missing:
            methods.append("iter_events_scoped")
        if cached:
            methods.append(
                "closed_week_before_for_revision"
                if getattr(provider, "published_only", False)
                else "closed_week_before"
            )
        for method in methods:
            descriptor = getattr_static(provider, method, None)
            if self.configured:
                valid = callable(getattr(self.offline, method, None))
            else:
                valid = isinstance(descriptor, (staticmethod, classmethod))
            if not valid:
                raise ProviderDiscoveryError(
                    f"provider {self.registration.provider_id!r} requires an offline {method} method"
                )

    def closed_week_before(self) -> date:
        try:
            return cast(date, self.offline.closed_week_before())
        except Exception as exc:  # noqa: BLE001
            raise self._failed("closed-week check", exc) from None

    @property
    def published_only(self) -> bool:
        return getattr(self.registration.provider, "published_only", False) is True

    def closed_week_before_for_revision(self, revision: AdmittedRevision) -> date:
        try:
            return cast(date, self.offline.closed_week_before_for_revision(revision))
        except Exception as exc:  # noqa: BLE001
            raise self._failed("closed-week check", exc) from None

    def admit_schema_version(self, version: str) -> None:
        method = getattr(self.registration.provider, "admit_schema_version", None)
        if method is None:
            raise ValueError("revision identity mismatch")
        method(version)

    def compatible(self, revision: AdmittedRevision) -> bool:
        try:
            compatible = self.offline.compatible(revision)
        except (SchemaVersionRefused, SchemaReaderMissing):
            raise
        except Exception as exc:  # noqa: BLE001
            raise self._failed("compatibility check", exc) from None
        if type(compatible) is not bool:
            raise DalHostError(
                f"provider {self.registration.provider_id!r} returned invalid compatibility"
            )
        return compatible

    def coverage(self, revision: AdmittedRevision) -> Coverage:
        # A revision's coverage is a function of its verified bytes; compute it once per reader.
        key = self.registration.provider_id
        from joseph_dal.row_registration import (
            _research_catalog_reader,
            is_research_catalog_provider,
        )

        if isinstance(
            self.registration, BatchProviderRegistration
        ) and is_research_catalog_provider(self.registration.provider):
            cutoff = _research_catalog_reader(self.registration.provider).research_catalog_cutoff
            key += "\0research:" + cutoff.isoformat()
        cached: Coverage | None = revision._coverage_memo.get(key)
        if cached is not None:
            return cached
        try:
            value = self.offline.coverage(revision)
        except Exception as exc:  # noqa: BLE001
            raise self._failed("coverage check", exc) from None
        if not isinstance(value, Coverage) or (
            (value.source, value.schema_version) != (self.source, revision.record.schema_version)
            or any(cell.capability_id != self.declaration.capability_id for cell in value.cells)
        ):
            raise DalHostError(
                f"provider {self.registration.provider_id!r} returned invalid coverage"
            )
        revision._coverage_memo[key] = value
        return value

    def covered_empty(self, revision: AdmittedRevision) -> frozenset[CoverageCell]:
        """Return verified empty cells from a partition or trusted legacy decoder."""
        method = getattr(self.offline, "covered_empty", None)
        if method is None:
            return frozenset()
        try:
            from joseph_dal.partitioned import _MANIFEST_PATH, read_partition_manifest

            value = method(revision)
            coverage = self.coverage(revision)
            if not isinstance(value, frozenset) or not value <= coverage.cells:
                raise ValueError("invalid empty coverage proof")
            declared = {f.path for f in revision.record.files}
            if _MANIFEST_PATH in declared or "row-format.json" in declared:
                manifest = read_partition_manifest(revision)
                proven = manifest.empty_cells
                if self.legacy_adapter is not None and self.legacy_capability_id:
                    interval = LEGACY_MINUTE_INTERVALS.get(self.legacy_capability_id)
                    proven = frozenset(
                        CoverageCell(
                            self.declaration.capability_id,
                            cell.day,
                            cell.symbol,
                            cell.interval
                            if self.legacy_capability_id in LEGACY_EXPLICIT_MINUTE_IDS
                            else interval,
                        )
                        for cell in proven
                    )
                if not value <= proven:
                    raise ValueError("invalid empty coverage proof")
            elif value and not (
                self.registration.trusted_local and self.legacy_adapter is not None
            ):
                raise ValueError("invalid empty coverage proof")
            return value
        except Exception as exc:
            raise DalHostError(f"{self._failed('empty coverage proof', exc)}: {exc}") from exc

    def iter_events(
        self, revision: AdmittedRevision, capability: str
    ) -> Iterator[tuple[CoverageCell, datetime, Any]]:
        try:
            yield from self.offline.iter_events(revision, capability)
        except Exception as exc:  # noqa: BLE001
            raise self._failed("revision decoding", exc) from None

    @property
    def _partition_digest_equivalence(self) -> bool:
        provider = self.registration.provider
        return (
            self.registration.trusted_local
            and vars(provider).get("partition_digest_equivalence") is True
            and callable(getattr(self.offline, "iter_events_scoped", None))
        )

    @property
    def iter_events_scoped(self) -> Callable[..., Iterator[tuple[CoverageCell, datetime, Any]]]:
        missing = object()
        target = self.offline if self.configured else self.registration.provider
        if getattr_static(target, "iter_events_scoped", missing) is missing:
            raise AttributeError("provider has no scoped decoder")
        return self._iter_events_scoped

    def _iter_events_scoped(
        self, revision: AdmittedRevision, capability: str, *, cells: frozenset[CoverageCell]
    ) -> Iterator[tuple[CoverageCell, datetime, Any]]:
        try:
            yield from _decode_scoped(self.offline, revision, capability, cells)
        except Exception as exc:  # noqa: BLE001
            raise self._failed("revision decoding", exc) from None

    def acquire(self, demand: frozenset[CoverageCell]) -> Iterator[Path]:
        if self.registration.memory_batch:
            raise ProviderDiscoveryError(
                f"provider {self.registration.provider_id!r} serves demands in memory only; "
                "file preflight and persistent caches are refused"
            )
        if self.read_policy == "strict_local" and (
            not self.registration.trusted_local or self.registration.transports != ("file",)
        ):
            raise LiveTransportRefused(self.registration.provider_id)
        method = "acquire"
        request: frozenset[CoverageCell] | Mapping[CoverageCell, str] = demand
        if self.index_codes is not None:
            method = "acquire_index_constituents"
            if demand - self.index_codes.keys():
                raise DalHostError("constituent acquisition requires a resolved provider code")
            request = MappingProxyType({cell: self.index_codes[cell] for cell in demand})
        self.target_dir.mkdir(parents=True, exist_ok=True)
        _check_cache_namespace(self.target_dir)
        provider = self.offline if self.configured else self.registration.activate(self.read_policy)
        acquire = getattr(provider, method, None)
        if not callable(acquire):
            raise ProviderDiscoveryError(
                f"provider {self.registration.provider_id!r} requires an {method} method"
            )
        observer = _acquisition_observer.get()
        existing = {entry.name for entry in self.target_dir.iterdir()} if observer else set()
        failure: DalHostError | None = None
        try:
            roots = tuple(acquire(request, target_dir=self.target_dir))
        except (GapError, UnsupportedDemand):
            raise
        except Exception as exc:  # noqa: BLE001
            failure = self._failed("acquisition", exc, demand=demand)
        if failure is not None:
            raise failure from failure.__cause__
        _check_cache_namespace(self.target_dir)
        namespace = self.target_dir.resolve()
        if any(
            not isinstance(root, Path)
            or root.name.startswith(".")
            or root.parent.resolve() != namespace
            for root in roots
        ):
            raise DalHostError(
                f"provider {self.registration.provider_id!r} returned a revision outside its cache layout"
            )
        if observer:
            for root in roots:
                if root.name not in existing:
                    reader = admit_receipt_file(root, self.receipt_name)
                    observer(reader.record, datetime.now(UTC))
        yield from sorted(self.target_dir / root.name for root in roots)

    def _failed(
        self,
        operation: str,
        error: Exception,
        *,
        demand: frozenset[CoverageCell] = frozenset(),
    ) -> DalHostError:
        spec = getattr(self.registration.provider, "row_spec", None)
        binding = spec.archive_binding if isinstance(spec, RowProviderSpec) else None
        kind = type(error).__name__
        safe: Exception | None = None
        if isinstance(error, ArchiveAcquisitionError) or (
            binding is not None and operation == "acquisition"
        ):
            kind = (
                "ArchiveAcquisitionError"
                if isinstance(error, ArchiveAcquisitionError)
                else "provider error"
            )
            if (
                operation == "acquisition"
                and binding is not None
                and isinstance(error, ArchiveAcquisitionError)
            ):
                try:
                    cell = error.cell
                    if type(cell) is CoverageCell and cell in demand:
                        safe = ArchiveAcquisitionError(error.code, cell, binding.partition(cell))
                except Exception:  # noqa: BLE001 - the diagnostic is optional and must stay bounded
                    safe = None
        elif (reason := safe_validation_reason(error)) is not None:
            safe = RowProviderError(reason)
        failure = DalHostError(
            f"provider {self.registration.provider_id!r} failed {operation} ({kind})"
        )
        if safe is not None:
            failure = DalHostError(f"{failure}: {safe}")
            failure.__cause__ = safe
        return failure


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
    allow_partial: bool = False,
    persist_manifest: bool = True,
    expected_record: RevisionRecord | None = None,
    provider_settings: Mapping[str, Mapping[str, Any]] | None = None,
    corporate_actions: bool = False,
    contract_authority: bool = False,
    maintain: bool = True,
    contract_binding: ContractBinding | None = None,
    catalog_binding_provenance: Mapping[str, Any] | None = None,
) -> tuple[str, PreflightResult]:
    """Resolve one nonempty capability demand, trying each provider for the whole demand.

    ``provider_settings`` is ``dal.providers``: its ``cache`` key (else the provider's declared
    default, else ``True``) is resolved per provider and recorded in ``manifest["cache"]``. A
    provider resolving to ``cache=False`` is served from rows in memory and refuses the pin-dependent
    features before it activates.
    """
    if type(persist_manifest) is not bool:
        raise TypeError("persist_manifest must be bool")
    if type(maintain) is not bool:
        raise TypeError("maintain must be bool")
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
    for pid in provider_ids:
        settings = (provider_settings or {}).get(pid, {})
        if providers[pid]._transport_budget is not None and len(provider_ids) != 1:
            raise ProviderDiscoveryError("budgeted preflight requires exactly one provider")
        if isinstance(settings, Mapping) and "transport_budget" in settings:
            bound = providers[pid]._transport_budget
            if bound is None or bound is not settings["transport_budget"] or len(provider_ids) != 1:
                raise ProviderDiscoveryError("budget must be bound at single-provider discovery")
    pinned = bool(revisions) or manifest is not None
    policies = {
        pid: resolve_cache_policy(providers[pid], provider_settings) for pid in provider_ids
    }
    from joseph_dal.schemas import default_capability_registry

    capability = next(iter(capabilities))
    registry = default_capability_registry()
    exact_archive_replay = (
        capability in registry and registry.for_capability(capability).policy.exact_archive_replay
    )
    if exact_archive_replay and (len(provider_ids) != 1 or not policies[provider_ids[0]].effective):
        raise ValueError("crypto history requires one row provider with revision storage")
    for provider_id, policy in policies.items():
        if providers[provider_id].memory_batch and policy.effective:
            raise ProviderDiscoveryError(
                f"provider {provider_id!r} serves demands in memory only; persistent cache refused"
            )
        check_uncached_features(
            provider_id,
            policy,
            expected_record=expected_record,
            pinned_revisions=pinned,
            corporate_actions=corporate_actions,
            contract_authority=contract_authority,
        )
    if allow_partial and (
        pinned
        or read_policy != "local_first"
        or len(provider_ids) != 1
        or providers[provider_ids[0]].transports != ("file",)
    ):
        raise ValueError("partial preflight requires one automatic local-first file provider")
    if pinned:
        if cache_dir is not None or len(provider_ids) != 1 or (revisions and manifest is not None):
            raise ValueError("explicit replay needs one provider and no automatic cache lookup")
        read_policy = "strict_local"
    elif read_policy != "local_first":
        raise ValueError("automatic preflight needs local_first policy")
    else:
        cache_dir = resolve_cache_root(cache_dir)

    replacement = CANONICAL_CAPABILITY_IDS.get(capability, capability)
    if replacement != capability:
        raise ValueError(f"retired capability {capability!r}; use {replacement!r}")
    last_gap = requested
    last_manifest: dict[str, Any] | None = None
    last_payload: dict[str, Any] | None = None
    last_memory_manifest: dict[str, Any] | None = None
    file_manifest_persisted = False
    host_totals: dict[str, int] = {}
    collected_field_gaps: list[dict[str, Any]] = []
    seen_field_gap_keys: set[str] = set()
    pass_totals = {"initial": 0, "field_gap_requery": 0, "total": 0}
    persisted_snapshot: dict[str, Any] | None = None

    def accumulate_host(manifest: dict[str, Any] | None) -> None:
        if manifest is None:
            return
        for key, value in manifest.get("host_counters", {}).items():
            if type(value) is int:
                host_totals[key] = host_totals.get(key, 0) + value

    def collect_gap_evidence(
        manifest: dict[str, Any] | None, payload: dict[str, Any] | None
    ) -> None:
        entries = []
        if payload and isinstance(payload.get("field_gaps"), list):
            entries = [e for e in payload["field_gaps"] if isinstance(e, dict)]
        elif manifest and isinstance(manifest.get("field_gaps"), list):
            entries = [e for e in manifest["field_gaps"] if isinstance(e, dict)]
        for entry in entries:
            key = json.dumps(entry, sort_keys=True)
            if key not in seen_field_gap_keys:
                seen_field_gap_keys.add(key)
                collected_field_gaps.append(copy.deepcopy(entry))
        raw_passes = (
            payload.get("pass_counts")
            if payload and isinstance(payload.get("pass_counts"), dict)
            else manifest.get("pass_counts")
            if manifest
            else None
        )
        if isinstance(raw_passes, dict):
            for key in pass_totals:
                value = raw_passes.get(key)
                if type(value) is int:
                    pass_totals[key] += value

    def finalize_manifest(manifest: dict[str, Any], *, persist: bool = True) -> None:
        nonlocal persisted_snapshot
        manifest["source_counters"] = sink.summary()
        if host_totals:
            manifest["host_counters"] = dict(host_totals)
        if persist and persist_manifest and work_dir is not None and manifest != persisted_snapshot:
            _persist_work_manifest(work_dir, manifest)
        persisted_snapshot = copy.deepcopy(manifest)

    with source_counter_scope() as sink:
        for provider_id in provider_ids:
            registration = providers[provider_id]
            declaration = registration.capabilities.get(capability)
            if declaration is None:
                continue
            if (
                getattr(registration.provider, "requires_expected_record", False)
                and expected_record is None
            ):
                raise ValueError("provider requires a caller expected record")
            policy = policies[provider_id]
            if not policy.effective:
                row_spec = getattr(registration.provider, "row_spec", None)
                if getattr(registration.provider, "published_only", False):
                    raise ProviderDiscoveryError(
                        f"provider {provider_id!r} is published-only and cannot resolve cache=False "
                        f"from {policy.source}"
                    )
                if (row_spec is None and not registration.memory_batch) or (
                    registration.transports == ("file",)
                ):
                    raise ProviderDiscoveryError(
                        f"provider {provider_id!r} resolves cache=False from {policy.source} "
                        "but is not a live row provider"
                    )
                from joseph_dal.row_registration import RowMemorySource

                if registration.memory_batch:
                    settings = dict((provider_settings or {}).get(provider_id, {}))
                    settings.pop("cache", None)
                    source_rows = registration.memory_source(capability, settings)
                else:
                    assert row_spec is not None
                    source_rows = RowMemorySource(
                        row_spec,
                        declaration,
                        registration.provider.row_conditional_fields,
                        registration.provider.row_covered_empty,
                        registration.provider.row_optional_pit_fields,
                        registration.provider.row_schema_fields,
                        schema_pit_fields=registration.provider.row_schema_pit_fields,
                    )
                try:
                    with (
                        source_counter_scope() as memory_sink,
                        contract_binding_scope(contract_binding),
                    ):
                        memory_sink.begin_dispatch()
                        try:
                            admitted = admit_memory(requested, source_rows)
                        finally:
                            memory_sink.end_dispatch()
                        admitted.manifest["source_counters"] = memory_sink.summary()
                except GapError as exc:
                    collect_gap_evidence(None, exc.payload)
                    last_gap = exc.gaps
                    last_payload = exc.payload
                    last_memory_manifest = {
                        "status": "failure",
                        "mode": MEMORY_MODE,
                        "revisions": [],
                        "source": source_rows.declaration.source,
                        "schema_version": source_rows.declaration.schema_version,
                        "capability_id": capability,
                        "read_policy": MEMORY_MODE,
                        "availability": source_rows.availability,
                        "demand": _cells(requested),
                        "gaps": _cells(last_gap),
                        "cache": policy.provenance(),
                        "nested_live_transport": None,
                        "strict_local_zero_host_live": None,
                        "strict_local_zero_live": None,
                    }
                    continue
                admitted.manifest["cache"] = policy.provenance()
                if catalog_binding_provenance is not None:
                    admitted.manifest["catalog_binding"] = json.loads(
                        json.dumps(dict(catalog_binding_provenance))
                    )
                admitted.manifest["source_counters"] = sink.summary()
                if host_totals:
                    admitted.manifest["host_counters"] = dict(host_totals)
                if file_manifest_persisted and persist_manifest and work_dir is not None:
                    _persist_work_manifest(work_dir, admitted.manifest)
                return provider_id, admitted
            provider_cache = None
            if cache_dir is not None:
                namespace_root = _location_root(provider_id, provider_settings, cache_dir)
                provider_cache = (
                    namespace_root / f"provider-{sha256(provider_id.encode('ascii')).hexdigest()}"
                )
                _check_cache_namespace(provider_cache)
            source = _BatchSource(
                registration,
                declaration,
                read_policy,
                work_dir,
                provider_cache or work_dir,
                on_gap="reject"
                if provider_cache is not None
                and (allow_partial or getattr(registration.provider, "published_only", False))
                else "dispatch",
                maintain=maintain,
            )
            source._check_offline_methods(
                cached=provider_cache is not None
                and not (exact_archive_replay and expected_record is not None)
            )
            spec = SourceSpec(source, revisions=revisions, manifest=manifest)
            try:
                result = (
                    _cached_preflight(
                        requested,
                        spec,
                        provider_cache,
                        allow_partial=allow_partial,
                        persist_manifest=persist_manifest,
                        expected_record=expected_record,
                        cache_provenance=policy.provenance(),
                        contract_binding=contract_binding,
                        catalog_binding_provenance=catalog_binding_provenance,
                    )
                    if provider_cache is not None
                    else _preflight(
                        requested,
                        spec,
                        persist_manifest=persist_manifest,
                        expected_record=expected_record,
                        cache_provenance=policy.provenance(),
                        contract_binding=contract_binding,
                        catalog_binding_provenance=catalog_binding_provenance,
                    )
                )
            except GapError as exc:
                persisted_snapshot = (
                    copy.deepcopy(exc.manifest)
                    if persist_manifest and exc.manifest is not None
                    else None
                )
                if persisted_snapshot is not None:
                    file_manifest_persisted = True
                accumulate_host(exc.manifest)
                collect_gap_evidence(exc.manifest, exc.payload)
                last_memory_manifest = None
                if exc.manifest is not None:
                    last_manifest = exc.manifest
                if pinned:
                    if exc.manifest is not None:
                        finalize_manifest(exc.manifest)
                        exc.payload["source_counters"] = copy.deepcopy(
                            exc.manifest["source_counters"]
                        )
                        exc.payload["host_counters"] = copy.deepcopy(exc.manifest["host_counters"])
                    raise
                last_gap = exc.gaps
                last_payload = exc.payload
                continue
            except UnsupportedDemand as exc:
                exc_manifest = exc.__dict__.get("manifest")
                persisted_snapshot = (
                    copy.deepcopy(exc_manifest)
                    if persist_manifest and exc_manifest is not None
                    else None
                )
                if persisted_snapshot is not None:
                    file_manifest_persisted = True
                accumulate_host(exc_manifest)
                collect_gap_evidence(exc_manifest, None)
                last_memory_manifest = None
                if exc_manifest is not None:
                    last_manifest = exc_manifest
                if pinned:
                    if exc_manifest is not None:
                        finalize_manifest(exc_manifest)
                    raise
                last_gap = requested
                continue
            persisted_snapshot = (
                copy.deepcopy(result.manifest) if persist_manifest and not result.gaps else None
            )
            accumulate_host(result.manifest)
            if result.gaps:
                result.manifest["source_counters"] = sink.summary()
                if host_totals:
                    result.manifest["host_counters"] = dict(host_totals)
            else:
                finalize_manifest(result.manifest)
            return provider_id, result
        if last_memory_manifest is not None:
            final_manifest = dict(last_memory_manifest)
            final_manifest["gaps"] = _cells(last_gap)
            final_manifest["error"] = "GapError"
            final_manifest["host_counters"] = dict(host_totals)
        else:
            final_manifest = (
                dict(last_manifest)
                if last_manifest is not None
                else {
                    "capability_id": capability,
                    "read_policy": read_policy,
                    "demand": _cells(requested),
                }
            )
            final_manifest.update(
                {
                    "status": "failure",
                    "gaps": _cells(last_gap),
                    "error": "GapError",
                    "host_counters": dict(host_totals),
                }
            )
        final_manifest["field_gaps"] = copy.deepcopy(collected_field_gaps)
        final_manifest["pass_counts"] = dict(pass_totals)
        finalize_manifest(final_manifest, persist=file_manifest_persisted)
        final_payload: dict[str, Any] = dict(last_payload) if last_payload else {}
        final_payload.update(
            {
                "missing_cells": copy.deepcopy(final_manifest["gaps"]),
                "field_gaps": copy.deepcopy(final_manifest["field_gaps"]),
                "incompatible_candidates": copy.deepcopy(
                    final_manifest.get("incompatible_candidates", [])
                ),
                "source_counters": copy.deepcopy(final_manifest["source_counters"]),
                "host_counters": copy.deepcopy(final_manifest.get("host_counters", {})),
                "pass_counts": dict(pass_totals),
                "passes": pass_totals["total"],
            }
        )
        final_payload.setdefault("capability_id", capability)
        if final_manifest.get("source") is not None:
            final_payload.setdefault("source", final_manifest["source"])
        if final_manifest.get("schema_version") is not None:
            final_payload.setdefault("schema_version", final_manifest["schema_version"])
        error = GapError(last_gap, payload=final_payload)
        error.manifest = final_manifest
        raise error
