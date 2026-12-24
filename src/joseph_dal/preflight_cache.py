"""Opt-in discovery for pinned local-first preflight."""

from __future__ import annotations

from collections.abc import Iterable, Mapping
from pathlib import Path
from typing import Any

from joseph_api import RevisionRecord

from joseph_dal.contract_binding import ContractBinding
from joseph_dal.coverage import CoverageCell
from joseph_dal.preflight import PreflightResult, SourceSpec, _preflight


def cached_preflight(
    demand: Iterable[CoverageCell],
    source: SourceSpec | Any,
    cache_dir: Path,
    *,
    persist_manifest: bool = True,
    expected_record: RevisionRecord | None = None,
) -> PreflightResult:
    return _cached_preflight(
        demand,
        source,
        cache_dir,
        persist_manifest=persist_manifest,
        expected_record=expected_record,
    )


def _cached_preflight(
    demand: Iterable[CoverageCell],
    source: SourceSpec | Any,
    cache_dir: Path,
    *,
    allow_partial: bool = False,
    persist_manifest: bool = True,
    expected_record: RevisionRecord | None = None,
    cache_provenance: Mapping[str, Any] | None = None,
    contract_binding: ContractBinding | None = None,
    catalog_binding_provenance: Mapping[str, Any] | None = None,
) -> PreflightResult:
    spec = source if isinstance(source, SourceSpec) else SourceSpec(source)
    if getattr(spec.source, "read_policy", "live") != "local_first":
        raise ValueError("cached preflight requires local_first read policy")
    if spec.revisions or spec.manifest is not None:
        raise ValueError(
            "cached preflight cannot combine cache discovery with explicit revisions or replay"
        )
    return _preflight(
        demand,
        spec,
        cache_dir=cache_dir,
        allow_partial=allow_partial,
        persist_manifest=persist_manifest,
        expected_record=expected_record,
        cache_provenance=cache_provenance,
        contract_binding=contract_binding,
        catalog_binding_provenance=catalog_binding_provenance,
    )
