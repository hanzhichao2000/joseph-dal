"""Republish verified files and validate receipt-bound authority lineage."""

from __future__ import annotations

import hashlib
import json
import shutil
from collections.abc import Callable, Iterable, Mapping
from dataclasses import dataclass
from pathlib import Path

from joseph_api import RevisionFile, RevisionRecord, RevisionWindow

from joseph_dal.exceptions import RevisionVerificationError
from joseph_dal.protocols import Window
from joseph_dal.publish import publish_revision
from joseph_dal.schemas import capability_descriptor_for_receipt
from joseph_dal.verify import AdmittedRevision, _safe_path, admit_receipt_file


def revision_identity(record: RevisionRecord) -> dict[str, str]:
    """Return the complete identity used for authority lineage comparisons."""
    identity = {
        key: getattr(record, key)
        for key in ("capability_id", "schema_version", "source", "revision_id", "content_digest")
    }
    identity["record_digest"] = hashlib.sha256(record.to_json().encode()).hexdigest()
    return identity


def authority_lineage(records: Iterable[RevisionRecord]) -> bytes:
    """Encode source identities for inclusion as a file in an authority revision."""
    identities = [revision_identity(record) for record in records]
    if not identities:
        raise ValueError("authority must name at least one source revision")
    identities.sort(key=lambda item: tuple(item.values()))
    if len({tuple(item.values()) for item in identities}) != len(identities):
        raise ValueError("duplicate authority source revision")
    return json.dumps({"derived_from": identities}, sort_keys=True, separators=(",", ":")).encode()


def validate_authority(
    authority: AdmittedRevision,
    sources: Iterable[AdmittedRevision],
    *,
    path: str,
    expected_record: RevisionRecord | None = None,
) -> None:
    """Check receipt-bound lineage; historical authority requires an independent pin."""
    capability = authority.record.capability_id
    try:
        descriptor = capability_descriptor_for_receipt(capability)
    except ValueError:
        raise RevisionVerificationError("not a future-contract-authority revision")
    if not descriptor.policy.provider_flags.authority_receipt:
        raise RevisionVerificationError("not a future-contract-authority revision")
    policy = descriptor.policy.resolve(legacy_capability_id=capability)
    if policy.requires_expected_record and expected_record is None:
        raise RevisionVerificationError(
            "historical contract-authority requires its exact expected record"
            if policy.exact_expected_record
            else "authority requires its expected record"
        )
    if policy.exact_expected_record and (
        expected_record is None or authority.record != expected_record
    ):
        raise RevisionVerificationError(
            "historical contract-authority requires its exact expected record"
        )
    if expected_record is not None and authority.record != expected_record:
        raise RevisionVerificationError("authority expected record mismatch")
    try:
        raw = json.loads(authority.read_bytes(path))
        if not isinstance(raw, dict) or set(raw) != {"derived_from"}:
            raise ValueError("invalid authority record")
        entries = raw["derived_from"]
        keys = {
            "capability_id",
            "schema_version",
            "source",
            "revision_id",
            "content_digest",
            "record_digest",
        }
        if (
            not isinstance(entries, list)
            or not entries
            or any(
                not isinstance(entry, dict)
                or set(entry) != keys
                or any(not isinstance(value, str) or not value for value in entry.values())
                for entry in entries
            )
        ):
            raise ValueError("invalid authority lineage")
        listed = {tuple(entry[key] for key in sorted(keys)) for entry in entries}
        if len(listed) != len(entries):
            raise ValueError("duplicate authority lineage")
        for source in sources:
            identity = revision_identity(source.record)
            if tuple(identity[key] for key in sorted(keys)) not in listed:
                raise RevisionVerificationError(
                    f"admitted source is not listed in authority: source={identity!r}; "
                    f"authority={revision_identity(authority.record)!r}"
                )
    except (ValueError, TypeError, UnicodeError) as exc:
        raise RevisionVerificationError(f"invalid authority lineage: {exc}") from exc


@dataclass(frozen=True)
class LoadedAuthority:
    """Verified authority with a provenance-ready unpinned receipt."""

    revision: AdmittedRevision

    def provenance(self) -> dict[str, object]:
        return {"receipt": self.revision.record.model_dump(mode="json"), "pinned": False}


def load_authority(
    root: Path,
    receipt_name: str,
    sources: Iterable[AdmittedRevision],
    *,
    lineage_path: str,
    expected_record: RevisionRecord | None = None,
) -> LoadedAuthority:
    """Load an unpinned authority and verify its lineage before use."""
    authority = admit_receipt_file(root, receipt_name, expected_record)
    validate_authority(authority, sources, path=lineage_path, expected_record=expected_record)
    return LoadedAuthority(authority)


class _FileProjection:
    def __init__(
        self,
        source: AdmittedRevision,
        payload: Mapping[str, str],
        metadata: Mapping[str, bytes],
        source_name: str,
        schema_version: str,
    ) -> None:
        self.source = source
        self.payload = dict(payload)
        self.metadata = dict(metadata)
        self.source_name = source_name
        self.schema_version = schema_version

    def export(self, capability: str, window: Window | None, out_dir: Path) -> RevisionRecord:
        paths = list(self.payload.values()) + list(self.metadata)
        if not paths or len(paths) != len(set(paths)) or any(not _safe_path(p) for p in paths):
            raise RevisionVerificationError("unsafe or duplicate projected file path")
        files = []
        source_files = {entry.path: entry for entry in self.source.record.files}
        for source_path, dest_path in self.payload.items():
            dest = out_dir / dest_path
            dest.parent.mkdir(parents=True, exist_ok=True)
            with self.source.open_verified(source_path) as inp, dest.open("xb") as out:
                shutil.copyfileobj(inp, out)
            entry = source_files[source_path]
            files.append(RevisionFile(path=dest_path, size=entry.size, digest=entry.digest))
        for path, data in self.metadata.items():
            dest = out_dir / path
            dest.parent.mkdir(parents=True, exist_ok=True)
            dest.write_bytes(data)
            files.append(
                RevisionFile(path=path, size=len(data), digest=hashlib.sha256(data).hexdigest())
            )
        files.sort(key=lambda entry: entry.path)
        digest = RevisionRecord.compute_content_digest(
            capability, self.schema_version, self.source_name, files
        )
        revision_window = RevisionWindow(start=window.start, end=window.end) if window else None
        scope = (
            f"{digest}:{window.start.isoformat()}:{window.end.isoformat()}" if window else digest
        )
        return RevisionRecord(
            capability_id=capability,
            source=self.source_name,
            schema_version=self.schema_version,
            files=tuple(files),
            content_digest=digest,
            window=revision_window,
            revision_id=hashlib.sha256(scope.encode()).hexdigest(),
        )


def publish_files(
    source: AdmittedRevision,
    capability: str,
    window: Window,
    destination: Path,
    *,
    payload: Mapping[str, str],
    metadata: Mapping[str, bytes],
    source_name: str,
    schema_version: str,
    receipt_name: str,
    on_published: Callable[[Path, RevisionRecord], None] | None = None,
) -> RevisionRecord:
    """Publish verified payload files and caller-supplied projection metadata for one window."""
    if window.start > window.end:
        raise ValueError("window start is after end")
    record = publish_revision(
        _FileProjection(source, payload, metadata, source_name, schema_version),
        capability,
        window,
        destination,
        receipt_name=receipt_name,
    )
    if on_published is not None:
        on_published(destination, record)
    return record
