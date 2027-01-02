"""External-sha256 manifest bundles with role-pinned receipts and subset replay."""

from __future__ import annotations

import json
import os
import re
from collections.abc import Iterable, Mapping
from copy import deepcopy
from dataclasses import dataclass, field, replace
from datetime import date, datetime
from hashlib import sha256
from pathlib import Path
from types import MappingProxyType
from typing import TYPE_CHECKING, Any
from weakref import ReferenceType, ref

from joseph_api import RevisionRecord

from joseph_dal.batch import select_preflight
from joseph_dal.contract_binding import ContractBinding, ManifestRef, contract_binding_scope
from joseph_dal.coverage import CoverageCell
from joseph_dal.exceptions import DalHostError
from joseph_dal.preflight import GapError, PreflightResult, _cells
from joseph_dal.schemas import default_capability_registry
from joseph_dal.verify import admit_receipt_file

if TYPE_CHECKING:
    from joseph_dal.row_provider import CapabilityDescriptor, CapabilityDescriptorRegistry
    from joseph_dal.streaming import Stream

_REQUIRED_REF_KEYS = ("root", "revision_id", "content_digest", "scope")


def role_from_preflight_manifest(manifest: Mapping[str, Any] | str | Path) -> dict[str, Any]:
    """Convert one successful preflight manifest into a manifest bundle role entry."""
    doc = (
        dict(json.loads(Path(manifest).read_text(encoding="utf-8")))
        if isinstance(manifest, (str, Path))
        else dict(manifest)
    )
    if (
        doc.get("status") != "success"
        or not isinstance(doc.get("revisions"), list)
        or not doc["revisions"]
    ):
        raise ValueError("role conversion requires a successful preflight manifest with revisions")
    if "snapshot" in doc:
        return _snapshot_role(doc)[1]
    refs = []
    for item in doc["revisions"]:
        record = item["record"]
        descriptor = default_capability_registry().descriptors_by_id.get(
            record.get("capability_id")
        )
        expected = record if descriptor and descriptor.policy.exact_archive_replay else None
        refs.append(_receipt_reference(item["root"], record, item["scope"], expected))
    return {"revisions": refs}


def _receipt_reference(
    root: str, record: Mapping[str, Any], scope: Any, expected: Mapping[str, Any] | None
) -> dict[str, Any]:
    ref = {
        "root": root,
        "revision_id": record["revision_id"],
        "content_digest": record["content_digest"],
        "scope": scope,
    }
    if expected is not None:
        ref["record"] = deepcopy(dict(expected))
    return ref


def write_bundle_manifest(path: str | Path, roles: Mapping[str, Any]) -> ManifestRef:
    """Write a read-only manifest bundle file and return its external sha256 pin."""
    target = Path(path)
    document = {"version": 1, "roles": dict(roles)}
    raw = json.dumps(document, sort_keys=True, indent=2).encode("utf-8") + b"\n"
    target.parent.mkdir(parents=True, exist_ok=True)
    target.write_bytes(raw)
    return ManifestRef(path=target, sha256=sha256(raw).hexdigest())


def declared_fixed(providers: Any, provider_ids: Any) -> bool:
    ids = tuple(provider_ids)
    return bool(ids) and all(
        getattr(providers[pid].provider, "published_only", False) is True for pid in ids
    )


def _snapshot_role(doc: Mapping[str, Any]) -> tuple[ManifestRef, dict[str, Any]]:
    """Reopen the authenticated bundle, resolving relative roots at the original file."""
    link = doc["snapshot"]
    if not isinstance(link, dict) or set(link) != {"path", "sha256", "root", "pin", "provider"}:
        raise ValueError("invalid direct snapshot binding")
    ref = ManifestRef(link["path"], link["sha256"])
    path, raw, _ = _read_bundle(ref)
    cap = doc["capability_id"]
    role = _bundle_roles(raw).get(cap)
    if not isinstance(role, dict) or set(role) != {"root", "pin", "scope"}:
        raise ValueError("missing original snapshot role")
    root = (path.parent / role["root"]).resolve()
    scope = _parse_scope(doc["demand"], cap)
    revisions = doc["revisions"]
    if (
        str(root) != link["root"]
        or role["pin"] != link["pin"]
        or not scope <= _parse_scope(role["scope"], cap)
        or len(revisions) != 1
        or revisions[0]["scope"] != _cells(scope)
    ):
        raise ValueError("direct snapshot binding or scope mismatch")
    return ref, {"root": str(root), "pin": role["pin"], "scope": _cells(scope)}


def _direct_preflight(
    registration: Any,
    pin: Any,
    ref: ManifestRef | None,
    cells: frozenset[CoverageCell],
    options: dict[str, Any],
) -> PreflightResult | None:
    from joseph_dal.batch import _BatchSource
    from joseph_dal.cache_policy import resolve_cache_policy
    from joseph_dal.preflight import _preflight
    from joseph_dal.row_provider import check_missing
    from joseph_dal.row_registration import _fetch, native_snapshot_provider
    from joseph_dal.verify import _full_verification
    from joseph_dal.verify_cache import personal_key

    replay = options["manifest"]
    provider = registration.provider
    if (
        pin is None
        or not native_snapshot_provider(provider)
        or provider.row_spec.capability_id != "future-bar"
        or _full_verification()
        or personal_key()
        or options.get("expected_record") is not None
        or registration._transport_budget is not None
        or "transport_budget"
        in (options.get("provider_settings") or {}).get(registration.provider_id, {})
    ):
        return None
    from joseph_dal.lake_admission import direct_revision

    if replay is not None:
        ref, _ = _snapshot_role(replay)
    if ref is None:
        return None
    link = {
        "path": str(ref.path.resolve()),
        "sha256": ref.sha256,
        "root": str(pin.root.resolve()),
        "pin": pin.digest,
        "provider": registration.provider_id,
    }
    if not cells <= pin.scope:
        raise ValueError("direct snapshot request outside fixed scope")
    # Run the native fetch, including row and field-clock validation. Only a
    # successful selection can supply an already admitted offline reader.
    pairs, empty, _ = _fetch(
        provider.row_spec,
        cells,
        optional_pit_fields=provider.row_optional_pit_fields,
        schema_fields=provider.row_schema_fields,
        schema_pit_fields=provider.row_schema_pit_fields,
    )
    item = direct_revision(registration, pin, cells)
    if item is None:
        return None
    if empty or {cell for cell, _ in pairs} != cells:
        raise ValueError("direct snapshot fetch coverage mismatch")
    for cell, row in pairs:
        check_missing(
            provider.row_spec, cell, row, conditional_fields=provider.row_conditional_fields
        )
    declaration = registration.capabilities[provider.row_spec.capability_id]
    if replay is not None and (
        replay.get("status") != "success"
        or replay["snapshot"] != link
        or replay.get("source") != declaration.source
        or replay.get("schema_version") != declaration.schema_version
        or replay.get("capability_id") != declaration.capability_id
        or replay.get("demand") != _cells(cells)
        or replay["revisions"]
        != [
            {
                "root": str(item.revision._root),
                "record": json.loads(item.revision.record.to_json()),
                "scope": _cells(cells),
            }
        ]
    ):
        raise ValueError("direct snapshot replay identity or demand mismatch")
    work = options["work_dir"]
    source = _BatchSource(registration, declaration, "strict_local", work, work, on_gap="reject")
    source._check_offline_methods(cached=False)
    return _preflight(
        cells,
        source,
        snapshot_selection=(item, link),
        persist_manifest=options["persist_manifest"],
        cache_provenance=resolve_cache_policy(
            registration, options["provider_settings"]
        ).provenance(),
        catalog_binding_provenance=options.get("catalog_binding_provenance"),
    )


def fixed_preflight(*args: Any, **kwargs: Any) -> Any:
    """Run inner source preflight with ambient and explicit row-trimming binding cleared."""
    kwargs.pop("contract_binding", None)
    pin = kwargs.pop("snapshot_pin", None)
    ref = kwargs.pop("bundle_ref", None)
    replay = kwargs.get("manifest")
    direct_replay = replay is not None and "snapshot" in replay
    if direct_replay or (pin is not None and ref is not None and replay is None):
        (name,) = args[1]
        with contract_binding_scope(None):
            result = _direct_preflight(args[2][name], pin, ref, frozenset(args[0]), kwargs)
        if result is not None:
            return name, result
        if direct_replay:
            raise ValueError(
                "direct snapshot evidence unavailable for replay, use the original fixed bundle"
            )
    if not kwargs.get("revisions") and kwargs.get("manifest") is None:
        requested = frozenset(args[0])
        capabilities = {c.capability_id for c in requested}
        provider_ids, providers = args[1], args[2]
        if len(capabilities) == 1 and len(provider_ids) == 1:
            cap = next(iter(capabilities))
            spec = getattr(providers[provider_ids[0]].provider, "row_spec", None)
            if spec is not None and spec.evidence_type == "snapshot":
                base_dir = Path(kwargs.get("cache_dir") or kwargs["work_dir"])
                kwargs["revisions"] = snapshot_revisions(
                    cap,
                    requested,
                    provider_ids[0],
                    providers,
                    base_dir / "snapshot-revisions" / cap,
                )
                kwargs["cache_dir"] = None
                kwargs["manifest"] = None
                kwargs["read_policy"] = "strict_local"
    with contract_binding_scope(None):
        return select_preflight(*args, contract_binding=None, **kwargs)


def _parse_scope(raw_scope: Any, capability: str) -> frozenset[CoverageCell]:
    from joseph_dal.admission import AdmissionError

    if not isinstance(raw_scope, list) or not raw_scope:
        raise AdmissionError(f"manifest role {capability!r} requires a nonempty fixed scope")
    cells: set[CoverageCell] = set()
    for item in raw_scope:
        if (
            not isinstance(item, dict)
            or set(item)
            not in (
                {"capability_id", "day", "symbol"},
                {"capability_id", "day", "symbol", "interval"},
            )
            or item.get("capability_id") != capability
            or (item["day"] is not None and not isinstance(item["day"], str))
            or (item["symbol"] is not None and not isinstance(item["symbol"], str))
            or ("interval" in item and not isinstance(item["interval"], int))
        ):
            raise AdmissionError(f"invalid fixed scope entry for manifest role {capability!r}")
        try:
            cells.add(
                CoverageCell(
                    capability,
                    date.fromisoformat(item["day"]) if item["day"] else None,
                    item["symbol"],
                    item.get("interval"),
                )
            )
        except ValueError as exc:
            raise AdmissionError(
                f"invalid fixed scope date for role {capability!r}: {exc}"
            ) from None
    if len(cells) != len(raw_scope):
        raise AdmissionError(f"manifest role {capability!r} fixed scope has duplicate cells")
    return frozenset(cells)


@dataclass(frozen=True)
class BundleRole:
    capability: str
    source: str
    schema_version: str
    entries: tuple[tuple[str, dict[str, Any], frozenset[CoverageCell]], ...]
    covered: frozenset[CoverageCell]
    kind: str = "receipt"
    lake_pin: Any = None
    research_catalog: bool = False
    expected_record: RevisionRecord | None = None

    def receipt_entry(self) -> dict[str, Any]:
        return {
            "revisions": [
                _receipt_reference(root, rec, _cells(scope), rec if self.expected_record else None)
                for root, rec, scope in self.entries
            ]
        }

    def preflight_manifest(self, requested: frozenset[CoverageCell]) -> dict[str, Any]:
        from joseph_dal.admission import AdmissionError

        missing = requested - self.covered
        if missing:
            sample = sorted((c.day.isoformat() if c.day else "", str(c.symbol)) for c in missing)[
                :5
            ]
            raise AdmissionError(
                f"manifest role {self.capability!r} fixed scope mismatch: "
                f"{len(missing)} requested cells outside fixed scope (e.g. {sample})"
            ) from GapError(missing)
        revisions = []
        for root, record_json, scope in self.entries:
            projected = scope & requested
            if projected:
                revisions.append(
                    {"root": root, "record": dict(record_json), "scope": _cells(projected)}
                )
        return {
            "status": "success",
            "source": self.source,
            "schema_version": self.schema_version,
            "capability_id": self.capability,
            "demand": _cells(requested),
            "revisions": revisions,
        }


@dataclass(frozen=True)
class BundleManifestPlan:
    roles: Mapping[str, BundleRole]

    def expected_records(self) -> dict[str, RevisionRecord]:
        return {
            capability: role.expected_record
            for capability, role in self.roles.items()
            if role.expected_record is not None
        }

    def receipt_manifest(
        self, capability: str, requested: frozenset[CoverageCell]
    ) -> Mapping[str, Any] | None:
        from joseph_dal.admission import AdmissionError

        role = self.roles.get(capability)
        if role is None:
            raise AdmissionError(f"manifest has no fixed role for capability {capability!r}")
        return role.preflight_manifest(requested) if role.kind == "receipt" else None


def validate_expected_pin(
    descriptor: CapabilityDescriptor,
    revision_count: int,
    *,
    has_manifest: bool,
    has_expected: bool,
) -> None:
    """A per-capability replay manifest never replaces an explicit expected pin."""
    from joseph_dal.admission import AdmissionError

    capability = descriptor.capability_id
    if has_expected and revision_count != 1:
        raise AdmissionError(
            f"expected record for capability {capability!r} requires exactly one pinned revision"
        )
    if (
        descriptor.policy.exact_archive_replay
        and (revision_count or has_manifest)
        and not has_expected
    ):
        raise AdmissionError(f"{capability}: missing independent expected record")


def check_expected_location(
    path: Path, resolved: Path, root: Path, receipts: Iterable[Path]
) -> None:
    """Reject expectations stored in the revision or aliasing its receipt."""
    if (
        path.absolute().is_relative_to(root)
        or resolved.is_relative_to(root)
        or (path.parent.resolve() / path.name).is_relative_to(root)
    ):
        raise ValueError("expected record must be outside its revision")
    for receipt in receipts:
        try:
            aliases_receipt = resolved.samefile(receipt)
        except FileNotFoundError:
            continue
        if aliases_receipt:
            raise ValueError("expected record must be independent of the receipt")


@dataclass(frozen=True)
class _PreparedBundle:
    pid: int
    path: Path
    digest: str
    roots: tuple[Path, ...]
    plan: BundleManifestPlan
    # One successful immutable subset comparison per role. Never retain a snapshot.
    compared: dict[str, ReferenceType[frozenset[CoverageCell]]] = field(
        default_factory=dict, compare=False, repr=False
    )


# One immutable snapshot-only plan. Never retain providers, requests, consumer
# cutoffs or admitted receipts. A different binding takes the normal cold path.
_MAX_BUNDLE_BYTES = 16 * 1024**2
_prepared_bundle: _PreparedBundle | None = None


def _role_source(
    request: Any, registry: Any, validated_sources: Mapping[str, tuple[str, ...]], role_key: str
) -> tuple[Any, str, str]:
    from joseph_dal.admission import AdmissionError

    try:
        canonical = registry.validate(role_key)
    except ValueError as exc:
        raise AdmissionError(f"invalid manifest role key {role_key!r}: {exc}") from None
    if canonical != role_key:
        raise AdmissionError(f"manifest role key must be canonical capability id, got {role_key!r}")
    provider_ids = validated_sources.get(canonical)
    if not provider_ids:
        raise AdmissionError(f"manifest role {role_key!r} has no configured source")
    if len(provider_ids) != 1:
        raise AdmissionError(f"manifest role {role_key!r} requires exactly one source provider")
    registration = request.providers[provider_ids[0]]
    declaration = registration.capabilities.get(canonical)
    if declaration is None:
        raise AdmissionError(
            f"manifest role provider {provider_ids[0]!r} lacks capability {canonical!r}"
        )
    source = declaration.source
    schema_version = declaration.schema_version
    return registration, source, schema_version


def _check_bundle_demands(request: Any, registry: Any, roles: Mapping[str, BundleRole]) -> None:
    from joseph_dal.admission import AdmissionError

    for raw_capability, raw_cells in request.demands.items():
        demanded = registry.validate(raw_capability) if isinstance(raw_capability, str) else None
        if demanded is None or demanded not in roles:
            raise AdmissionError(
                f"manifest has no fixed role for demanded capability {raw_capability!r}"
            )
        cells = frozenset(raw_cells)
        if cells and not cells <= roles[demanded].covered:
            raise AdmissionError(
                f"manifest role {demanded!r} fixed scope mismatch: demand outside fixed scope"
            ) from GapError(cells - roles[demanded].covered)


def _read_bundle(ref: ManifestRef) -> tuple[Path, bytes, str]:
    from joseph_dal.admission import AdmissionError

    path = ref.path.resolve()
    try:
        raw = path.read_bytes()
    except OSError as exc:
        raise AdmissionError(f"manifest file unreadable: {exc}") from None
    digest = sha256(raw).hexdigest()
    if digest != ref.sha256.lower():
        raise AdmissionError("manifest file sha256 mismatch")
    return path, raw, digest


def _bundle_roles(raw: bytes) -> Mapping[str, Any]:
    from joseph_dal.admission import AdmissionError

    try:
        doc = json.loads(raw.decode("utf-8"))
    except (UnicodeError, ValueError) as exc:
        raise AdmissionError(f"manifest file is not valid JSON: {exc}") from None
    if not isinstance(doc, dict):
        raise AdmissionError("manifest bundle must be a JSON object")
    if type(doc.get("version")) is not int or doc.get("version") != 1:
        raise AdmissionError("manifest bundle version must be integer 1")
    roles = doc.get("roles")
    if set(doc) != {"version", "roles"} or not isinstance(roles, Mapping):
        raise AdmissionError("manifest bundle requires exactly version and a roles mapping")
    return roles


def _check_bundle_cache(
    roles: Iterable[str], registry: CapabilityDescriptorRegistry, cache_dir: Path | None
) -> None:
    from joseph_dal.admission import AdmissionError

    if cache_dir is not None:
        for role in roles:
            descriptor = registry.descriptors_by_id.get(role)
            if descriptor is not None and descriptor.policy.exact_archive_replay:
                raise AdmissionError(
                    f"manifest archive role {role!r} cannot combine with cache_dir"
                )


def validate_bundle_cache_config(
    ref: ManifestRef, registry: CapabilityDescriptorRegistry, cache_dir: Path | None
) -> None:
    """Check cache compatibility from authenticated bundle roles without reading revisions."""
    if cache_dir is not None:
        _, raw, _ = _read_bundle(ref)
        _check_bundle_cache(_bundle_roles(raw), registry, cache_dir)


def load_bundle_plan(
    request: Any,
    registry: Any,
    validated_sources: Mapping[str, tuple[str, ...]],
) -> BundleManifestPlan:
    """Authenticate manifest bytes, then independently verify every role's receipts and scope."""
    from joseph_dal.admission import AdmissionError

    global _prepared_bundle
    ref = request.manifest
    if request.authority is not None:
        raise AdmissionError(
            "manifest replay uses independently pinned roles without an authority receipt"
        )
    if request.read_policy == "live":
        raise AdmissionError("manifest replay refuses live read policy")
    supplied_path = ref.path
    manifest_path, raw, digest = _read_bundle(ref)
    prepared = _prepared_bundle
    if (
        prepared is not None
        and prepared.pid == os.getpid()
        and prepared.path == manifest_path
        and prepared.digest == digest
    ):
        for root, role in zip(prepared.roots, prepared.plan.roles.values(), strict=True):
            _, source, version = _role_source(request, registry, validated_sources, role.capability)
            if (source, version) != (role.source, role.schema_version):
                break
            if root.resolve() != role.lake_pin.root:
                break
        else:
            # LakeChecks still verifies each current provider, pin layout and
            # interval before consumption. No caller authorization is cached.
            _check_bundle_cache(prepared.plan.roles, registry, request.cache_dir)
            _check_bundle_demands(request, registry, prepared.plan.roles)
            return prepared.plan
    roles_doc = _bundle_roles(raw)
    _check_bundle_cache(roles_doc, registry, request.cache_dir)
    roots: list[Path] = []
    roles: dict[str, BundleRole] = {}
    for role_key, entry in roles_doc.items():
        canonical = role_key
        registration, source, schema_version = _role_source(
            request, registry, validated_sources, role_key
        )
        exact_archive = registry.for_capability(canonical).policy.exact_archive_replay
        if not isinstance(entry, Mapping):
            raise AdmissionError(f"manifest role {role_key!r} must be an object")
        receipt_name = getattr(registration.provider, "receipt_name", "receipt.json")

        if any(k in entry for k in ("pin", "root", "scope")):
            from joseph_dal.lake_admission import LakePin
            from joseph_dal.lake_snapshot import snapshot_layout

            if exact_archive:
                raise AdmissionError(f"{canonical}: manifest requires exactly one archive receipt")
            if "revisions" in entry or set(entry) != {"pin", "root", "scope"}:
                raise AdmissionError(
                    f"manifest role {canonical!r} must use either receipt or snapshot pin reference, not both"
                )
            pin_hex = entry["pin"]
            snap_root_value = entry["root"]
            if not isinstance(pin_hex, str) or re.fullmatch(r"[0-9a-f]{64}", pin_hex) is None:
                raise AdmissionError(
                    f"manifest role {canonical!r} snapshot pin must be 64 hex chars"
                )
            if not isinstance(snap_root_value, str) or not snap_root_value.strip():
                raise AdmissionError(f"manifest role {canonical!r} snapshot root must be nonempty")
            scope = _parse_scope(entry["scope"], canonical)
            snap_root = Path(snap_root_value)
            if not snap_root.is_absolute():
                snap_root = manifest_path.parent / snap_root
            roots.append(snap_root)
            snap_root = snap_root.resolve()
            try:
                _, interval = snapshot_layout(snap_root, pin_hex, canonical)
            except (ValueError, KeyError, TypeError, OSError) as exc:
                raise AdmissionError(
                    f"manifest role {canonical!r} snapshot pin invalid: {exc}"
                ) from None
            if any(c.interval != interval for c in scope):
                raise AdmissionError(f"manifest role {canonical!r} scope interval mismatch")
            roles[canonical] = BundleRole(
                canonical,
                source,
                schema_version,
                (),
                scope,
                kind="snapshot",
                lake_pin=LakePin(snap_root, pin_hex, scope),
            )
            continue
        if (
            set(entry) != {"revisions"}
            or not isinstance(entry.get("revisions"), list)
            or not entry["revisions"]
        ):
            raise AdmissionError(
                f"manifest role {role_key!r} requires only a nonempty revisions list"
            )
        entries: list[tuple[str, dict[str, Any], frozenset[CoverageCell]]] = []
        covered: set[CoverageCell] = set()
        research_catalog = False
        expected = None
        if exact_archive and len(entry["revisions"]) != 1:
            raise AdmissionError(f"{canonical}: manifest requires exactly one archive receipt")
        for item in entry["revisions"]:
            if not isinstance(item, Mapping) or any(k not in item for k in _REQUIRED_REF_KEYS):
                raise AdmissionError(
                    f"manifest role {canonical!r} reference missing required fields"
                )
            root_value = item["root"]
            if not isinstance(root_value, str) or not root_value.strip():
                raise AdmissionError(f"manifest role {canonical!r} reference has invalid root")
            if not isinstance(item["revision_id"], str) or not item["revision_id"]:
                raise AdmissionError(f"manifest role {canonical!r} reference missing revision_id")
            if not isinstance(item["content_digest"], str) or not item["content_digest"]:
                raise AdmissionError(
                    f"manifest role {canonical!r} reference missing content_digest"
                )
            scope = _parse_scope(item["scope"], canonical)
            root_path = Path(root_value)
            if not root_path.is_absolute():
                root_path = manifest_path.parent / root_path
            root_path = root_path.resolve()
            try:
                if exact_archive:
                    check_expected_location(
                        supplied_path, manifest_path, root_path, (root_path / receipt_name,)
                    )
                    if not isinstance(item.get("record"), Mapping):
                        raise ValueError("manifest requires a complete expected record")
                    expected = RevisionRecord.model_validate(item.get("record"))
                    if item["record"] != json.loads(expected.to_json()):
                        raise ValueError("manifest requires a complete expected record")
                admitted = admit_receipt_file(root_path, receipt_name, expected)
            except (DalHostError, ValueError, OSError) as exc:
                raise AdmissionError(
                    f"manifest role {canonical!r} receipt verification failed: {exc}"
                ) from None
            record = admitted.record
            if (
                record.capability_id != canonical
                or record.revision_id != item["revision_id"]
                or record.content_digest != item["content_digest"]
                or record.source != source
                or record.schema_version != schema_version
            ):
                raise AdmissionError(
                    f"manifest role {canonical!r} revision reference digest or identity mismatch"
                )
            try:
                from joseph_dal.row_store import (
                    CATALOG_MEMBERS_PATH,
                    verify_research_catalog_integrity,
                )

                is_research = canonical == "future-contract-catalog" and any(
                    f.path == CATALOG_MEMBERS_PATH for f in admitted.record.files
                )
                if is_research:
                    from joseph_dal.row_provider import RowProviderSpec

                    spec = getattr(registration.provider, "row_spec", None)
                    if not isinstance(spec, RowProviderSpec) or spec.capability_id != canonical:
                        raise ValueError("research receipt requires a row catalog provider")
                    value = verify_research_catalog_integrity(admitted, spec=spec)
                    research_catalog = True
                else:
                    value = registration.provider.coverage(admitted)
            except Exception as exc:
                raise AdmissionError(
                    f"manifest role {canonical!r} coverage check failed: {type(exc).__name__}"
                ) from exc
            if (
                value.supported is not True
                or (value.source, value.schema_version) != (source, schema_version)
                or any(c.capability_id != canonical for c in value.cells)
                or not scope <= value.cells
            ):
                raise AdmissionError(
                    f"manifest role {canonical!r} scope is not covered by pinned receipt"
                )
            entries.append((str(root_path), json.loads((expected or record).to_json()), scope))
            covered.update(scope)
        roles[canonical] = BundleRole(
            canonical,
            source,
            schema_version,
            tuple(entries),
            frozenset(covered),
            research_catalog=research_catalog,
            expected_record=expected,
        )
    _check_bundle_demands(request, registry, roles)
    plan = BundleManifestPlan(MappingProxyType(roles))
    if len(raw) <= _MAX_BUNDLE_BYTES and len(roots) == len(roles):
        _prepared_bundle = _PreparedBundle(os.getpid(), manifest_path, digest, tuple(roots), plan)
    return plan


def _without_binding(ctx: Any) -> Any:
    return replace(ctx, contract_binding=None)


def window_stream_for(
    window: Any, result: PreflightResult, cutoff: datetime | None
) -> Stream[Any, Any]:
    """Open one fixed manifest window stream with real cutoff ceiling and binding isolation."""
    from joseph_dal.streaming import open_stream

    ctx = window.context
    ceiling = ctx.cutoff if (window.isolate_binding and ctx is not None) else None
    if ceiling is not None and (
        cutoff is None or (cutoff.utcoffset() is not None and cutoff > ceiling)
    ):
        cutoff = ceiling
    return open_stream(
        result.revisions,
        window.capability_id,
        cutoff=cutoff,
        isolate_binding=window.isolate_binding,
        projection_binding=(
            ctx.contract_binding
            if window.isolate_binding and window.capability_id == "execution-terms" and ctx
            else None
        ),
    )


def bundle_lake_checks(
    request: Any, bundle: Any, registry: Any, validated_sources: Any, cls: Any
) -> Any:
    """Construct LakeChecks once for manifest snapshot roles or legacy passthrough."""
    if bundle is None:
        return cls(request, validated_sources)
    from joseph_dal.lake_admission import LakePin

    pins: dict[str, Any] = {}
    for role_key, role in bundle.roles.items():
        if role.kind != "snapshot":
            continue
        pins[role_key] = LakePin(role.lake_pin.root, role.lake_pin.digest, role.covered)
    lake_req = replace(
        request,
        context=_without_binding(request.context),
        capability_contexts={
            k: _without_binding(v) for k, v in request.capability_contexts.items()
        },
        allow_partial=False,
    )
    sources = {c: validated_sources[c] for c in pins}
    return cls(lake_req, sources, snapshot_pins=pins)


def _verified_empty_catalog_cell(
    cat_window: Any, cell: CoverageCell, product: str, day: Any, cutoff: Any
) -> None:
    """Prove one zero-row catalog cell via true empty_cells plus complete clock evidence <= cutoff."""
    from joseph_dal.admission import AdmissionError
    from joseph_dal.universe_filter import admitted_catalog

    if not isinstance(cutoff, datetime) or cutoff.utcoffset() is None:
        raise AdmissionError(
            f"manifest empty catalog roster for {product} on {day} requires timezone-aware cutoff"
        )
    covering = [scoped for scoped in cat_window.result.revisions if cell in scoped.scope]
    if len(covering) != 1:
        raise AdmissionError(
            f"manifest empty catalog cell {product} on {day} has {len(covering)} covering revisions"
        )
    scoped = covering[0]
    cb = getattr(scoped.provider, "covered_empty", None)
    if not callable(cb):
        raise AdmissionError(f"manifest catalog cell {cell} has no empty coverage verifier")
    try:
        empty_cells = cb(scoped.revision)
    except Exception as exc:
        raise AdmissionError(f"manifest catalog empty proof failed: {exc}") from exc
    if not isinstance(empty_cells, frozenset) or cell not in empty_cells:
        raise AdmissionError(
            f"manifest zero-row catalog cell for {product} on {day} lacks true empty_cells proof"
        )
    try:
        rows, _ = admitted_catalog(cat_window.result, cell, cutoff)
    except (ValueError, TypeError) as exc:
        raise AdmissionError(f"invalid empty catalog proof for {product} on {day}: {exc}") from exc
    if rows:
        raise AdmissionError(f"manifest empty catalog cell for {product} on {day} carries rows")


def snapshot_revisions(
    capability: str,
    cells: frozenset[CoverageCell],
    provider_id: str,
    providers: Mapping[str, Any],
    target_dir: Path,
) -> tuple[Path, ...]:
    """Materialize pinned LakeRows fetches into fresh revision directories without cache lookup."""
    from joseph_dal.admission import AdmissionError

    provider: Any = providers[provider_id].activate("local_first")
    target_dir.mkdir(parents=True, exist_ok=True)
    roots = tuple(provider.acquire(cells, target_dir=target_dir))
    if not roots:
        raise AdmissionError(f"manifest snapshot role {capability!r} produced no revisions")
    return roots


def require_research_terms_proof(
    request: Any, bundle: BundleManifestPlan | None, lake: Any
) -> None:
    """Require explicit member admission when consuming terms in a research bundle."""
    if bundle is None or "execution-terms" not in request.demands:
        return
    role = bundle.roles.get("future-contract-catalog")
    pin = lake.pins.get("future-contract-catalog")
    from joseph_dal.admission import AdmissionError
    from joseph_dal.lake_snapshot import _is_research_catalog_snapshot

    research = (role is not None and role.research_catalog) or (
        pin is not None and _is_research_catalog_snapshot(pin.root, pin.digest)
    )
    if research and (
        request.research_catalog_cutoff is None or not request.physical_member_demands
    ):
        raise AdmissionError("research bundle execution-terms requires explicit member proof")


def _scope_hit(lake: Any) -> None:
    # Only equality/subset checks in finish() follow. Do not copy an entire
    # immutable role into a mutable set for every short request.
    for cap, pin in lake.pins.items():
        lake.seen[cap] = pin.scope


def _covers_fixed_scope(
    bundle: BundleManifestPlan, cap: str, pin: Any, available: frozenset[CoverageCell]
) -> bool:
    prepared = _prepared_bundle
    role = bundle.roles[cap]
    scope: frozenset[CoverageCell] = pin.scope
    if (
        prepared is None
        or prepared.plan is not bundle
        or prepared.pid != os.getpid()
        or type(scope) is not frozenset
        or type(available) is not frozenset
        or role.covered is not scope
        or role.lake_pin.root != pin.root
        or role.lake_pin.digest != pin.digest
    ):
        return scope <= available
    previous = prepared.compared.get(cap)
    if previous is not None and previous() is available:
        return True
    if not scope <= available:
        return False
    prepared.compared[cap] = ref(available)
    return True


def _reuse_role_scopes(bundle: BundleManifestPlan, lake: Any) -> bool:
    """Reuse full coverage only while every current snapshot still proves it."""
    from joseph_dal.admission import AdmissionError
    from joseph_dal.lake_snapshot import _cached_snapshot, _capability_key

    if not lake.pins or lake.pins.keys() != bundle.roles.keys():
        return False
    for cap, pin in lake.pins.items():
        role = bundle.roles[cap]
        if role.kind != "snapshot" or role.covered != pin.scope:
            return False
        if not lake.seen.get(cap, set()) <= pin.scope:
            raise AdmissionError(f"invalid lake snapshot {cap}: demand outside fixed scope")
        key = _capability_key(pin.root.resolve(), pin.digest, cap)
        try:
            entry = _cached_snapshot(key)
        except ValueError as exc:
            raise AdmissionError(f"invalid lake snapshot {cap}: {exc}") from exc
        if entry is None or not _covers_fixed_scope(bundle, cap, pin, entry.scope):
            return False
        if cap == "future-contract-catalog":
            # The clocks mapping is mutable. Object identity does not prove coverage.
            if not entry.receipts or entry.clocks.keys() != pin.scope:
                return False
        elif entry.receipts:
            return False
    _scope_hit(lake)
    return True


def verify_snapshot_role_scopes(
    request: Any, bundle: BundleManifestPlan, lake: Any, validated_sources: Any
) -> None:
    """Verify complete role scope for snapshot pins not already verified by demanded windows."""
    from joseph_dal.admission import AdmissionError
    from joseph_dal.lake_snapshot import (
        _is_research_catalog_snapshot,
        _snapshot_inputs,
        _verify_research_snapshot_scope,
    )

    if _reuse_role_scopes(bundle, lake):
        return
    for cap, pin in lake.pins.items():
        if frozenset(lake.seen.get(cap, ())) == pin.scope:
            continue
        role = bundle.roles.get(cap)
        if role is None or role.kind != "snapshot":
            continue
        # Demanded cells already passed context-cutoff checks in the admission loop; this pass
        # proves pin content integrity and complete scope, including cells outside demand
        # cutoffs, without copying the verified rows.
        try:
            if cap == "future-contract-catalog" and _is_research_catalog_snapshot(
                pin.root, pin.digest, for_scope_check=True
            ):
                clocks, _covered_empty = _verify_research_snapshot_scope(
                    pin.root, pin.digest, populate_cache=True
                )
            else:
                _rows, clocks, _covered_empty = _snapshot_inputs(
                    pin.root, pin.digest, pin.scope, scope_only=True
                )
        except ValueError as exc:
            raise AdmissionError(f"invalid lake snapshot {cap}: {exc}") from exc
        if cap == "future-contract-catalog" and set(clocks) != pin.scope:
            raise AdmissionError(f"manifest snapshot role {cap!r} lacks complete catalog clocks")
        lake.seen[cap] = set(pin.scope)


def finish_lake_scope(
    request: Any,
    bundle: BundleManifestPlan | None,
    lake: Any,
    derived_demands: Mapping[str, frozenset[CoverageCell]],
    validated_sources: Any,
) -> None:
    """Verify remaining manifest snapshot role scopes and close lake scope checks."""
    if bundle is not None and lake.pins:
        verify_snapshot_role_scopes(request, bundle, lake, validated_sources)
    keep = {k: v for k, v in derived_demands.items() if k in lake.pins}
    lake.finish(derived_demands if bundle is None else keep)


def manifest_terms_context(
    context: Any,
    original_context: Any,
    cat_window: Any,
    requested: frozenset[CoverageCell],
    cat_cap: str,
) -> Any:
    """Projection binding for fixed manifest TERMS: caller binding or verified catalog roster."""
    from joseph_dal.admission import AdmissionError

    if original_context.contract_binding is not None:
        return replace(context, contract_binding=original_context.contract_binding)
    products = set(original_context.catalog_products or ())
    if not products:
        return context
    days = {c.day for c in requested if c.day is not None}
    if not days or cat_window is None:
        raise AdmissionError(
            "manifest catalog_products for execution-terms requires admitted catalog roster coverage"
        )

    grouped: dict[tuple[str, Any], set[str]] = {}
    for product in products:
        for day in days:
            if CoverageCell(cat_cap, day, product) not in cat_window.scope:
                raise AdmissionError(
                    f"manifest catalog role has no verified coverage for {product} on {day}"
                )
            grouped[(product, day)] = set()
    for row in cat_window.events():
        rday = row.get("day")
        if isinstance(rday, str):
            rday = date.fromisoformat(rday)
        key = (row.get("product"), rday)
        symbol = row.get("symbol")
        if key in grouped and isinstance(symbol, str) and symbol:
            grouped[key].add(symbol)
    cutoff = context.cutoff if context.cutoff is not None else original_context.cutoff
    for (product, day), symbols in grouped.items():
        if not symbols:
            _verified_empty_catalog_cell(
                cat_window, CoverageCell(cat_cap, day, product), product, day, cutoff
            )
    binding = ContractBinding({key: tuple(sorted(values)) for key, values in grouped.items()})
    return replace(context, contract_binding=binding)
