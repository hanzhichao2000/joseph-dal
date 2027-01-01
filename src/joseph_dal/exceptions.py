"""Host exceptions. None of them names a provider unless the caller passed one in."""

from __future__ import annotations

from datetime import date
from re import fullmatch
from typing import Literal

from joseph_dal.coverage import CoverageCell


class DalHostError(Exception):
    """Base class for joseph-dal host errors."""


class ConfigError(ValueError):
    """Generic configuration or pin-boundary error raised before data access."""


class ProviderDiscoveryError(DalHostError):
    """A provider declaration could not be discovered, loaded, or validated."""


class UnsupportedDemand(DalHostError):
    """A provider explicitly cannot service a requested demand."""


class LiveTransportRefused(DalHostError):
    """A provider with a live transport was requested under strict-local mode."""

    def __init__(self, provider_id: str) -> None:
        super().__init__(
            f"provider {provider_id!r} declares a live transport; strict_local refuses it"
        )
        self.provider_id = provider_id


class RevisionVerificationError(DalHostError):
    """A revision does not match its receipt. `missing` names the file when one is absent."""

    def __init__(self, message: str, missing: str | None = None) -> None:
        super().__init__(message)
        self.missing = missing


ArchiveFailureCode = Literal[
    "missing_funding_inventory",
    "invalid_funding_inventory",
    "funding_inventory_mismatch",
    "missing_archive",
    "archive_fetch_failed",
    "invalid_checksum_sidecar",
    "checksum_mismatch",
    "invalid_archive_zip",
    "invalid_archive_unit",
    "invalid_archive_rows",
    "missing_minute",
    "duplicate_minute",
    "invalid_minute_bounds",
]
_ARCHIVE_REASONS: dict[ArchiveFailureCode, str] = {
    "missing_funding_inventory": "independent funding inventory missing",
    "invalid_funding_inventory": "invalid funding inventory",
    "funding_inventory_mismatch": "funding inventory mismatch",
    "missing_archive": "missing archive",
    "archive_fetch_failed": "archive fetch failed",
    "invalid_checksum_sidecar": "invalid checksum sidecar",
    "checksum_mismatch": "archive checksum mismatch",
    "invalid_archive_zip": "invalid ZIP archive",
    "invalid_archive_unit": "expected millisecond timestamps",
    "invalid_archive_rows": "invalid archive rows",
    "missing_minute": "missing UTC minute coverage",
    "duplicate_minute": "duplicate UTC minute",
    "invalid_minute_bounds": "unordered or invalid UTC minute bounds",
}


class ArchiveAcquisitionError(ValueError):
    """An acquisition failure with a bounded reason and a declared archive coordinate."""

    def __init__(self, code: ArchiveFailureCode, cell: CoverageCell, partition: str) -> None:
        if (
            code not in _ARCHIVE_REASONS
            or not fullmatch(r"[a-z][a-z0-9-]{0,63}", cell.capability_id)
            or not isinstance(cell.symbol, str)
            or not fullmatch(r"[A-Z0-9_.:]{1,96}", cell.symbol)
            or type(cell.day) is not date
            or not isinstance(partition, str)
            or not fullmatch(r"[A-Za-z0-9_./-]{1,240}", partition)
            or any(part in ("", ".", "..") for part in partition.split("/"))
        ):
            raise ValueError("invalid archive diagnostic")
        self.code = code
        self.cell = cell
        self.partition = partition
        super().__init__(
            f"{cell.capability_id} {cell.symbol} {cell.day.isoformat()}: "
            f"{_ARCHIVE_REASONS[code]} (partition={partition})"
        )
