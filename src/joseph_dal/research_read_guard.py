"""Scoped admission of independently pinned research settlement rows."""

from __future__ import annotations

import hashlib
import json
from collections.abc import Iterator
from contextlib import contextmanager
from contextvars import ContextVar
from datetime import date, datetime
from pathlib import Path
from typing import Any

from joseph_dal.research_settlement import DailyEvidence, decide

_CONTEXT: ContextVar[Any] = ContextVar("research_close_context", default=None)


def _document(path: Path, expected: str) -> dict[str, Any]:
    raw = path.read_bytes()
    if len(expected) != 64 or hashlib.sha256(raw).hexdigest() != expected:
        raise ValueError("research evidence digest mismatch")
    obj = json.loads(raw)
    if not isinstance(obj, dict):
        raise TypeError("invalid research document")
    return obj


@contextmanager
def research_close_context(
    *, bundle: Path, bundle_sha256: str, sidecar: Path, sidecar_sha256: str
) -> Iterator[None]:
    """Authorize only the pinned rows established by the two exact local documents.

    The caller must independently establish these expected digests and the authority
    and provenance of the evidence; a checksum alone is not authentication.
    """
    b = _document(bundle, bundle_sha256)
    s = _document(sidecar, sidecar_sha256)
    role = b["roles"]["future-bar"]
    if (
        s["bundle_sha256"] != bundle_sha256
        or s["pin"] != role["pin"]
        or s["policy"] != "research-close-v1"
    ):
        raise ValueError("research manifest mismatch")
    rows = {}
    for r in s["estimates"]:
        e = dict(r["evidence"])
        e["trading_day"] = date.fromisoformat(e["trading_day"])
        for k in ("settle_visible_at", "close_visible_at"):
            e[k] = datetime.fromisoformat(e[k])
        proof = DailyEvidence(**e)
        d = decide(
            proof,
            expected_contract=r["contract"],
            expected_day=date.fromisoformat(r["trading_day"]),
            cutoff=datetime.fromisoformat(r["cutoff"]),
            research_view=datetime.fromisoformat(r["research_view"]),
            allow_estimate=True,
        )
        if (
            not d.estimated
            or d.identity != r["identity"]
            or d.price != r["price"]
            or r["symbol"] != d.contract
            or r["day"] != str(d.trading_day)
            or r["basis"] != "close"
            or r["estimated"] is not True
            or r["reason"] != d.reason
            or r["policy"] != d.policy
            or datetime.fromisoformat(r["visible_at"]) != d.visible_at
        ):
            raise ValueError("invalid research receipt")
        key = (str(d.trading_day), d.contract)
        if key in rows:
            raise ValueError("duplicate research receipt")
        rows[key] = (d.identity, d.price, d.visible_at)
    if not rows:
        raise ValueError("empty research receipts")
    root = (bundle.parent / role["root"]).resolve()
    token = _CONTEXT.set((root, role["pin"], rows))
    try:
        yield
    finally:
        _CONTEXT.reset(token)


def guard_rows(root: Path, pin: str, rows: list[dict[str, Any]]) -> None:
    context = _CONTEXT.get()
    pinned = context is not None and context[:2] == (root.resolve(), pin)
    for row in rows:
        key = (str(row.get("day")), row.get("symbol"))
        marker = row.get("settlement_estimated")
        basis = row.get("settlement_basis")
        identity = row.get("settlement_evidence")
        suspicious = (
            (pinned and key in context[2])
            or marker is not None
            or basis is not None
            or identity is not None
            or str(row.get("availability_basis", "")).startswith("research-close-v1")
        )
        if not suspicious:
            continue
        if not pinned:
            raise ValueError("research settlement requires scoped evidence")
        if marker is not True or basis != "close":
            raise ValueError("invalid research settlement marker")
        receipt = context[2].get(key)
        clocks = [row.get("timestamp"), row.get("known_at")]
        for name in ("availability", "field_known_at"):
            mapping = row.get(name)
            if not isinstance(mapping, dict):
                raise TypeError("invalid research clocks")
            clocks.append(mapping.get("settle"))
        times = [datetime.fromisoformat(v) if isinstance(v, str) else v for v in clocks]
        if (
            receipt is None
            or identity != receipt[0]
            or any(stamp != receipt[2] for stamp in times)
            or any(type(row.get(f)) not in (int, float) for f in ("settle", "close"))
            or row.get("settle") != receipt[1]
            or row.get("close") != receipt[1]
        ):
            raise ValueError("research settlement receipt mismatch")
