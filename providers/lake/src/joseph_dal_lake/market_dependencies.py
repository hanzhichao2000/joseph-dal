"""Stage locally observed market dependencies in immutable Lake leaves."""

from __future__ import annotations

import copy
import hashlib
import json
import tempfile
from collections.abc import Callable
from contextlib import closing
from datetime import UTC, date, datetime
from pathlib import Path
from typing import Any, cast

from joseph_dal.batch import select_preflight
from joseph_dal.coverage import CoverageCell
from joseph_dal.lake_snapshot import Cutover, LakeExport, current_snapshot, snapshot_inputs
from joseph_dal.row_provider import RowProviderSpec
from joseph_dal.row_registration import register_row_provider
from joseph_dal.schemas import default_registry
from joseph_dal_lake.library import (
    LakeLibrary,
    _check_doc_source,
    _read_verified_manifest,
    _scope_from_json,
    _verify_registration,
    _verify_registration_file,
    leaf_relative_path,
)


def _indexed(lib: Any, reg: Any) -> bool:
    if not lib.index_path.exists():
        return False
    with closing(lib._connect(write=False)) as conn:
        if not lib._index_current(conn):
            return False
        args = (reg.leaf, reg.pin)
        cursor = conn.execute("SELECT * FROM registrations WHERE leaf=? AND pin=?", args)
        record = cursor.fetchone()
        if not record or dict(zip((c[0] for c in cursor.description), record)) != reg.to_record():
            return False
        actual = set(conn.execute("SELECT day,symbol FROM coverage WHERE leaf=? AND pin=?", args))
        return actual == {(c.day.isoformat(), c.symbol or "") for c in reg.scope}


def _valid_text(value: object) -> bool:
    return isinstance(value, str) and bool(value.strip()) and value == value.strip()


def _date(value: object) -> str:
    if not isinstance(value, str) or date.fromisoformat(value).isoformat() != value:
        raise ValueError("expected canonical ISO date")
    return value


def _clock(value: object) -> str:
    if not isinstance(value, str) or datetime.fromisoformat(value).utcoffset() is None:
        raise ValueError("known_at must be timezone-aware ISO")
    return value


def _calendar(rows: list[dict[str, Any]]) -> list[dict[str, Any]]:
    if not isinstance(rows, list) or not rows:
        raise ValueError("calendar must be nonempty")
    result = []
    seen = set()
    for row in rows:
        if not isinstance(row, dict) or set(row) != {"day", "is_trading", "source", "known_at"}:
            raise ValueError("invalid calendar fields")
        day = _date(row["day"])
        if type(row["is_trading"]) is not bool or not _valid_text(row["source"]):
            raise ValueError("invalid calendar value or source")
        _clock(row["known_at"])
        if day in seen:
            raise ValueError("duplicate calendar day")
        seen.add(day)
        result.append(dict(row))
    return sorted(result, key=lambda row: row["day"])


def _root(root: Path) -> Path:
    path = Path(root).expanduser().absolute()
    if path.resolve() != path:
        raise ValueError("lake root must not contain symlinks")
    return path


def _family(revision: str, exchange: str, kind: str, rows: list[dict[str, Any]]) -> str:
    content = json.dumps(
        [revision, exchange, kind, rows], sort_keys=True, separators=(",", ":"), ensure_ascii=True
    )
    return "market-dependency-" + hashlib.sha256(content.encode()).hexdigest()


def _candidates(rows: list[dict[str, Any]], exchange: str) -> list[dict[str, Any]]:
    if not isinstance(rows, list):
        raise TypeError("candidates must be a list")
    result, seen = [], set()
    for row in rows:
        if not isinstance(row, dict) or set(row) != {
            "symbol",
            "exchange",
            "asset",
            "start",
            "end",
            "source",
            "known_at",
        }:
            raise ValueError("invalid candidate fields")
        if (
            any(not _valid_text(row[k]) for k in ("symbol", "exchange", "asset", "source"))
            or row["exchange"] != exchange
        ):
            raise ValueError("invalid candidate identity")
        if row["symbol"] in seen:
            raise ValueError("duplicate candidate symbol")
        seen.add(row["symbol"])
        _clock(row["known_at"])
        if row["start"] is not None:
            _date(row["start"])
        if row["end"] is not None:
            _date(row["end"])
        if row["start"] is not None and row["end"] is not None and row["start"] >= row["end"]:
            raise ValueError("invalid candidate interval")
        result.append(dict(row))
    return sorted(result, key=lambda row: row["symbol"])


def _verify_candidates(
    leaf: Path, pin: str, source: str, expected: list[dict[str, Any]] | None = None
) -> None:
    doc = _read_verified_manifest(leaf, pin)
    _check_doc_source(doc, capability="customized-data", interval=None, source=source)
    scope = _scope_from_json(doc["scope"])
    rows, _ = snapshot_inputs(leaf, pin, scope)
    payloads = [r.get("payload") for r in rows]
    if len(rows) != len(scope) or any(not isinstance(p, dict) for p in payloads):
        raise ValueError("invalid candidate snapshot")
    if {CoverageCell("customized-data", r["day"], r.get("symbol")) for r in rows} != scope:
        raise ValueError("candidate coverage mismatch")
    checked_payloads = cast(list[dict[str, Any]], payloads)
    _candidates(checked_payloads, leaf.parent.name)
    for row in rows:
        payload = row["payload"]
        if (
            row["symbol"] != payload["symbol"]
            or row["known_at"] != payload["known_at"]
            or row["data_provider"] != source
            or payload["source"] != source
            or row["day"] != datetime.fromisoformat(payload["known_at"]).date()
        ):
            raise ValueError("candidate observation mismatch")
    if expected is not None and sorted(checked_payloads, key=lambda p: p["symbol"]) != expected:
        raise ValueError("candidate snapshot differs from input")


def _registered(
    lib: LakeLibrary, leaf: Path, family: str, exchange: str, source: str, pin: str
) -> None:
    rel = leaf.relative_to(lib.root).as_posix()
    record = lib._check_record_path(rel, pin, must_exist=False)
    if not record.exists():
        reg = _verify_registration(
            lib.root,
            leaf,
            source_family=family,
            market="CN",
            exchange=exchange,
            pin=pin,
            source=source,
            acquisition_origin="legacy_import",
            imported_at=None,
        )
        lib._write_record(reg)
        record = lib._check_record_path(rel, pin, must_exist=True)
    reg = _verify_registration_file(lib.root, record)
    if not _indexed(lib, reg):
        lib._record_index_unlocked(reg)
        if not _indexed(lib, reg):
            raise ValueError("unverified dependency index")


def _publish_calendar(
    lib: LakeLibrary, exchange: str, revision: str, rows: list[dict[str, Any]]
) -> tuple[str, str]:
    cap = "trading-calendar"
    source = rows[0]["source"]
    family = _family(revision, exchange, cap, rows)
    rel = leaf_relative_path(family, "CN", exchange, cap, None)
    leaf = lib.root / rel
    lib._check_leaf_paths(rel, must_exist=False)
    pin = current_snapshot(leaf)
    if pin:
        # A deterministic leaf name binds all inputs; verify its contents before recovery.
        _verify_calendar(leaf, pin, source, rows)
        _registered(lib, leaf, family, exchange, source, pin)
        return rel.as_posix(), pin
    leaf.mkdir(parents=True, exist_ok=True)
    lib._check_leaf_paths(rel, must_exist=True)
    cells = frozenset(CoverageCell(cap, date.fromisoformat(r["day"]), None) for r in rows)
    data = [
        {
            "day": r["day"],
            "timestamp": r["known_at"],
            "known_at": r["known_at"],
            "is_trading": r["is_trading"],
        }
        for r in rows
    ]
    provider = register_row_provider(
        RowProviderSpec(
            provider_id="local_dependency",
            capability_id=cap,
            fields=("is_trading",),
            pit_fields=("is_trading",),
            source_identity=source,
            cell_key=lambda r: CoverageCell(cap, date.fromisoformat(r["day"]), None),
            fetch=lambda demand: [
                r for r in data if CoverageCell(cap, date.fromisoformat(r["day"]), None) in demand
            ],
            transports=("file",),
        ),
        registry=default_registry(),
    )
    with tempfile.TemporaryDirectory(prefix="dependency-", dir=leaf) as scratch:
        work = Path(scratch)
        _, selected = select_preflight(
            cells,
            [provider.provider_id],
            {provider.provider_id: provider},
            work_dir=work / "work",
            cache_dir=work / "export",
            persist_manifest=False,
        )
        if selected.gaps or frozenset().union(*(r.scope for r in selected.revisions)) != cells:
            raise ValueError("dependency preflight incomplete")
        chunk = copy.deepcopy(selected.manifest)
        window = {"start": rows[0]["day"], "end": rows[-1]["day"]}
        chunk.update(
            window=window,
            cells=copy.deepcopy(chunk["demand"]),
            effective_location=str(work / "export"),
        )
        manifest = {
            "version": 1,
            "status": "complete",
            "provider": provider.provider_id,
            "capability": cap,
            "effective_location": str(work / "export"),
            "expected_chunks": [window],
            "chunks": [chunk],
            "interval": None,
        }
        times = {r["record"]["revision_id"]: datetime.now(UTC) for r in chunk["revisions"]}
        export = LakeExport(
            manifest, times, "Asia/Shanghai", "unknown", "dependency-observation-v1", "identity"
        )
        cut = Cutover(
            "CN", cap, None, max(c.day for c in cells if c.day is not None), source, source
        )
        pin = lib._publish_locked(
            family,
            "CN",
            exchange,
            [export],
            cells,
            cutover=cut,
            parent=None,
            acquisition_origin="legacy_import",
        ).pin
    _verify_calendar(leaf, pin, source, rows)
    _registered(lib, leaf, family, exchange, source, pin)
    return rel.as_posix(), pin


def _publish_candidates(
    lib: LakeLibrary, exchange: str, revision: str, rows: list[dict[str, Any]]
) -> tuple[str, str]:
    cap = "customized-data"
    source = rows[0]["source"]
    family = _family(revision, exchange, cap, rows)
    rel = leaf_relative_path(family, "CN", exchange, cap, None)
    leaf = lib.root / rel
    lib._check_leaf_paths(rel, must_exist=False)
    pin = current_snapshot(leaf)
    if pin:
        # A deterministic leaf name binds all inputs; verify its contents before recovery.
        _verify_candidates(leaf, pin, source, rows)
        _registered(lib, leaf, family, exchange, source, pin)
        return rel.as_posix(), pin
    leaf.mkdir(parents=True, exist_ok=True)
    lib._check_leaf_paths(rel, must_exist=True)
    cells = frozenset(
        CoverageCell(cap, datetime.fromisoformat(r["known_at"]).date(), r["symbol"]) for r in rows
    )
    data = [
        {
            "symbol": r["symbol"],
            "day": datetime.fromisoformat(r["known_at"]).date().isoformat(),
            "timestamp": r["known_at"],
            "known_at": r["known_at"],
            "payload": r,
        }
        for r in rows
    ]
    provider = register_row_provider(
        RowProviderSpec(
            provider_id="local_dependency",
            capability_id=cap,
            fields=("payload",),
            pit_fields=(),
            source_identity=source,
            cell_key=lambda r: CoverageCell(cap, date.fromisoformat(r["day"]), r["symbol"]),
            fetch=lambda demand: [
                r
                for r in data
                if CoverageCell(cap, date.fromisoformat(r["day"]), r["symbol"]) in demand
            ],
            transports=("file",),
        ),
        registry=default_registry(),
    )
    with tempfile.TemporaryDirectory(prefix="dependency-", dir=leaf) as scratch:
        work = Path(scratch)
        _, selected = select_preflight(
            cells,
            [provider.provider_id],
            {provider.provider_id: provider},
            work_dir=work / "work",
            cache_dir=work / "export",
            persist_manifest=False,
        )
        if selected.gaps or frozenset().union(*(r.scope for r in selected.revisions)) != cells:
            raise ValueError("dependency preflight incomplete")
        chunk = copy.deepcopy(selected.manifest)
        window = {
            "start": min(c.day.isoformat() for c in cells if c.day is not None),
            "end": max(c.day.isoformat() for c in cells if c.day is not None),
        }
        chunk.update(
            window=window,
            cells=copy.deepcopy(chunk["demand"]),
            effective_location=str(work / "export"),
        )
        manifest = {
            "version": 1,
            "status": "complete",
            "provider": provider.provider_id,
            "capability": cap,
            "effective_location": str(work / "export"),
            "expected_chunks": [window],
            "chunks": [chunk],
            "interval": None,
        }
        times = {r["record"]["revision_id"]: datetime.now(UTC) for r in chunk["revisions"]}
        export = LakeExport(
            manifest, times, "Asia/Shanghai", "unknown", "dependency-observation-v1", "identity"
        )
        cut = Cutover(
            "CN", cap, None, max(c.day for c in cells if c.day is not None), source, source
        )
        pin = lib._publish_locked(
            family,
            "CN",
            exchange,
            [export],
            cells,
            cutover=cut,
            parent=None,
            acquisition_origin="legacy_import",
        ).pin
    _verify_candidates(leaf, pin, source, rows)
    _registered(lib, leaf, family, exchange, source, pin)
    return rel.as_posix(), pin


def _verify_calendar(
    leaf: Path, pin: str, source: str, expected: list[dict[str, Any]] | None = None
) -> dict[str, bool]:
    doc = _read_verified_manifest(leaf, pin)
    _check_doc_source(doc, capability="trading-calendar", interval=None, source=source)
    scope = _scope_from_json(doc["scope"])
    rows, _ = snapshot_inputs(leaf, pin, scope)
    if (
        len(rows) != len(scope)
        or {CoverageCell("trading-calendar", r["day"], r.get("symbol")) for r in rows} != scope
    ):
        raise ValueError("calendar coverage mismatch")
    for row in rows:
        if (
            row.get("data_provider") != source
            or type(row.get("is_trading")) is not bool
            or row.get("symbol") is not None
        ):
            raise ValueError("invalid calendar observation")
        _clock(row.get("known_at"))
    if expected is not None:
        actual = {
            (r["day"].isoformat(), r["is_trading"], r["known_at"], r["data_provider"]) for r in rows
        }
        if actual != {(r["day"], r["is_trading"], r["known_at"], r["source"]) for r in expected}:
            raise ValueError("calendar snapshot differs from input")

    return {r["day"].isoformat(): r["is_trading"] for r in rows}


def stage(
    root: Path,
    exchange: str,
    revision: str,
    calendar: list[dict[str, Any]],
    candidates: list[dict[str, Any]],
    *,
    recheck: Callable[[], None] | None = None,
) -> dict[str, str]:
    if not _valid_text(exchange) or not _valid_text(revision):
        raise ValueError("exchange and revision required")
    rows = _calendar(calendar)
    candidate_rows = _candidates(candidates, exchange)
    lib = LakeLibrary(_root(root))
    result = {}
    with lib.writer_lock():
        if recheck:
            recheck()
        for source in sorted({r["source"] for r in rows}):
            group = [r for r in rows if r["source"] == source]
            leaf, pin = _publish_calendar(lib, exchange, revision, group)
            result[leaf] = pin
        for source in sorted({r["source"] for r in candidate_rows}):
            group = [r for r in candidate_rows if r["source"] == source]
            leaf, pin = _publish_candidates(lib, exchange, revision, group)
            result[leaf] = pin
    return result


def read(
    root: Path, pins: dict[str, str], *, dates: dict[tuple[str, str], bool] | None = None
) -> dict[str, str]:
    """Reverify pins; caller may already hold the root writer lock."""
    if not isinstance(pins, dict) or not pins:
        raise ValueError("pins must be nonempty")
    lib = LakeLibrary(_root(root), create=False)
    if dates is None:
        dates = {}
    for rel, pin in pins.items():
        path = Path(rel)
        if (
            not isinstance(rel, str)
            or path.is_absolute()
            or path.as_posix() != rel
            or ".." in path.parts
        ):
            raise ValueError("invalid dependency leaf")
        if (
            len(path.parts) != 4
            or not path.parts[0].startswith("market-dependency-")
            or path.parts[1] != "CN"
            or path.parts[3] not in ("trading-calendar", "customized-data")
        ):
            raise ValueError("invalid dependency leaf")
        lib._check_leaf_paths(path, must_exist=True)
        record = lib._check_record_path(rel, pin, must_exist=True)
        reg = _verify_registration_file(lib.root, record)
        if reg.leaf != rel or reg.pin != pin or not _indexed(lib, reg):
            raise ValueError("dependency registration mismatch")
        if path.parts[3] == "trading-calendar":
            for day, flag in _verify_calendar(lib.root / path, pin, reg.source).items():
                if dates.setdefault((path.parts[2], day), flag) != flag:
                    raise ValueError("conflicting delivered calendars")
        else:
            _verify_candidates(lib.root / path, pin, reg.source)
    return dict(pins)
