"""Integrity checks for public daily and monthly Binance Vision archives."""

from __future__ import annotations

import hashlib
import io
import re
import zipfile
from collections.abc import Callable
from dataclasses import dataclass
from pathlib import PurePosixPath
from urllib.error import HTTPError
from urllib.request import HTTPRedirectHandler, build_opener
from zlib import error as ZlibError

from joseph_dal.counters import report_transport_attempt
from joseph_dal.exceptions import ArchiveFailureCode

BASE_URL = "https://data.binance.vision/data/"
_MAX_MEMBER_BYTES = 1_000_000_000
_SHA256 = re.compile(r"[0-9a-fA-F]{64}")


@dataclass(frozen=True)
class Partition:
    """A path under data/, its sole expected ZIP member and explicit clock unit."""

    relative_path: str
    member: str
    unit: str


@dataclass(frozen=True)
class VerifiedArchive:
    """Verified member bytes and the digest of the original ZIP."""

    payload: bytes
    sha256: str
    partition: Partition


class ArchiveReadError(ValueError):
    """Classify a verified archive read failure before adding an acquisition cell."""

    def __init__(self, code: ArchiveFailureCode, message: str) -> None:
        super().__init__(message)
        self.code = code


class _NoRedirect(HTTPRedirectHandler):
    """Keep a single request on the verified archive host."""

    def redirect_request(self, req, fp, code, msg, headers, newurl):
        return None


def download(url: str, *, timeout: int) -> bytes:
    """Send a single request without implicit retries or redirect hops."""
    with build_opener(_NoRedirect).open(url, timeout=timeout) as response:
        return response.read()


def _fetch_bytes(fetch: Callable[[str], bytes], url: str) -> bytes:
    endpoint = "archive-checksum" if url.endswith(".CHECKSUM") else "archive-zip"
    ok = False
    try:
        data = fetch(url)
        ok = isinstance(data, bytes)
    except FileNotFoundError:
        raise ArchiveReadError("missing_archive", "missing archive") from None
    except HTTPError as exc:
        if exc.code in (404, 410):
            raise ArchiveReadError("missing_archive", "missing archive") from None
        raise ArchiveReadError("archive_fetch_failed", "archive fetch failed") from None
    except Exception:  # noqa: BLE001 - injected downloaders may raise arbitrary exceptions
        raise ArchiveReadError("archive_fetch_failed", "archive fetch failed") from None
    finally:
        report_transport_attempt(endpoint, "ok" if ok else "failed", "initial", 1)
    if not ok:
        raise ArchiveReadError("archive_fetch_failed", "archive fetch must return bytes")
    return data


def load_archive(partition: Partition, fetch: Callable[[str], bytes]) -> VerifiedArchive:
    """Fetch and verify a ZIP and its sidecar without extracting filesystem paths."""
    path = PurePosixPath(partition.relative_path)
    allowed = (
        "spot/daily/trades/",
        "spot/daily/klines/",
        "futures/um/daily/klines/",
        "futures/um/daily/markPriceKlines/",
        "futures/um/daily/indexPriceKlines/",
        "futures/um/monthly/fundingRate/",
    )
    if (
        not partition.relative_path.startswith(allowed)
        or path.is_absolute()
        or ".." in path.parts
        or str(path) != partition.relative_path
        or not partition.relative_path.endswith(".zip")
        or partition.member != path.name[:-4] + ".csv"
    ):
        raise ValueError(f"invalid archive partition: {partition.relative_path!r}")
    if partition.unit not in {"ms", "us"}:
        raise ArchiveReadError("invalid_archive_unit", "unsupported timestamp unit")
    url = BASE_URL + partition.relative_path
    try:
        sidecar = _fetch_bytes(fetch, url + ".CHECKSUM").decode("ascii").strip().split()
    except UnicodeError:
        raise ArchiveReadError("invalid_checksum_sidecar", "invalid checksum sidecar") from None
    if (
        len(sidecar) != 2
        or not _SHA256.fullmatch(sidecar[0])
        or sidecar[1].lstrip("*") != path.name
    ):
        raise ArchiveReadError("invalid_checksum_sidecar", "invalid checksum sidecar")
    data = _fetch_bytes(fetch, url)
    digest = hashlib.sha256(data).hexdigest()
    if digest != sidecar[0].lower():
        raise ArchiveReadError("checksum_mismatch", "archive checksum mismatch")
    try:
        with zipfile.ZipFile(io.BytesIO(data)) as archive:
            members = archive.infolist()
            if len(members) != 1 or members[0].filename != partition.member:
                raise ArchiveReadError(
                    "invalid_archive_zip", "archive must contain exactly the expected member"
                )
            if members[0].file_size > _MAX_MEMBER_BYTES:
                raise ArchiveReadError("invalid_archive_zip", "archive member exceeds size limit")
            payload = archive.read(members[0])
    except zipfile.BadZipFile as exc:
        message = "File is not a zip file"
        reason = message if str(exc) == message else "invalid ZIP archive"
        raise ArchiveReadError("invalid_archive_zip", reason) from None
    except (OSError, EOFError, RuntimeError, UnicodeError, ZlibError):
        raise ArchiveReadError("invalid_archive_zip", "invalid ZIP archive") from None
    return VerifiedArchive(payload=payload, sha256=digest, partition=partition)
