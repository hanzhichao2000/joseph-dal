"""Resolve one provider per capability before ordinary grouped admission."""

from __future__ import annotations

from collections.abc import Mapping, Sequence
from dataclasses import replace

from joseph_dal.admission import AdmissionError, AdmissionRequest


def resolve_profile(
    request: AdmissionRequest,
    *,
    selections: Mapping[str, str] | None = None,
    allowed: Mapping[str, Sequence[str]] | None = None,
) -> AdmissionRequest:
    """Apply explicit whole-window choices without activating any provider.

    Allowed alternatives come from independent policy. Replan and authorize the
    resolved request separately. Existing pinned inputs cannot be rebound.
    """
    choices = selections or {}
    if choices.keys() - request.sources.keys():
        raise AdmissionError("selection outside configured capabilities")
    sources = {}
    for capability, configured in request.sources.items():
        if (
            not isinstance(configured, Sequence)
            or isinstance(configured, (str, bytes))
            or not configured
            or any(not isinstance(p, str) or not p.strip() for p in configured)
            or len(set(configured)) != len(configured)
        ):
            raise AdmissionError(f"invalid source configuration for {capability!r}")
        selected = choices.get(capability, configured[0])
        if selected != configured[0]:
            permitted = (allowed or {}).get(capability, ())
            if (
                not isinstance(permitted, Sequence)
                or isinstance(permitted, (str, bytes))
                or selected not in configured
                or selected not in permitted
            ):
                raise AdmissionError(f"source change not authorized for {capability!r}")
            if (
                request.manifest
                or request.authority
                or any(
                    capability in pins
                    for pins in (
                        request.revisions,
                        request.expected_records,
                        request.replay_manifests,
                        request.lake_snapshots,
                    )
                )
            ):
                raise AdmissionError(f"cannot change pinned source for {capability!r}")
        registration = request.providers.get(selected)
        if (
            registration is None
            or registration.provider_id != selected
            or capability not in registration.capabilities
        ):
            raise AdmissionError(f"provider {selected!r} not registered for {capability!r}")
        sources[capability] = (selected,)
    return replace(request, sources=sources)
