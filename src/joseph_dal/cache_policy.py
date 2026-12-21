"""Cache policy for a source: resolved, recorded in provenance, and checked against pins.

``cache`` resolves from the provider's entry in ``dal.providers``, then the provider's
declared ``cache_default``, then ``True``. A source that resolves to ``False`` is served
from rows admitted in memory for the run; its rows never become a revision, so a feature
that pins a revision cannot be combined with it.
"""

from __future__ import annotations

from collections.abc import Mapping
from dataclasses import dataclass
from typing import Any, Literal

from joseph_dal.exceptions import DalHostError

CacheSource = Literal["configuration", "provider", "default"]


@dataclass(frozen=True)
class CachePolicy:
    effective: bool
    source: CacheSource

    def provenance(self) -> dict[str, Any]:
        return {"effective": self.effective, "source": self.source}


def resolve_cache_policy(
    registration: Any, provider_settings: Mapping[str, Mapping[str, Any]] | None
) -> CachePolicy:
    """Resolve ``cache`` for one provider registration; other settings are not touched."""
    provider_id = registration.provider_id
    settings = provider_settings or {}
    entry = settings.get(provider_id)
    if provider_id in settings and not isinstance(entry, Mapping):
        raise DalHostError(f"dal.providers.{provider_id} must be a mapping")
    if entry is not None and "cache" in entry:
        value = entry["cache"]
        if type(value) is not bool:
            raise DalHostError(f"dal.providers.{provider_id}.cache must be a bool")
        return CachePolicy(value, "configuration")
    declared = getattr(registration.provider, "cache_default", None)
    if declared is not None:
        if type(declared) is not bool:
            raise DalHostError(f"provider {provider_id!r} cache_default must be a bool")
        return CachePolicy(declared, "provider")
    return CachePolicy(True, "default")


def check_uncached_features(
    provider_id: str,
    policy: CachePolicy,
    *,
    expected_record: object | None = None,
    pinned_revisions: bool = False,
    corporate_actions: bool = False,
    contract_authority: bool = False,
) -> None:
    """Refuse ``cache=False`` beside a revision pin, before any provider activates."""
    if policy.effective:
        return
    features = (
        (expected_record is not None, "expected record"),
        (pinned_revisions, "pinned revisions or replay manifest"),
        (corporate_actions, "corporate-actions verification"),
        (contract_authority, "contract authority"),
    )
    for present, feature in features:
        if present:
            raise DalHostError(
                f"source {provider_id!r} resolves cache=False from {policy.source} and cannot "
                f"be combined with {feature}: it needs a published revision to pin"
            )
