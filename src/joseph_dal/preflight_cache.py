"""Opt-in discovery for pinned local-first preflight."""

from __future__ import annotations

import json
import os
import sys
import tempfile
from collections.abc import Callable, Iterable, Mapping
from datetime import date
from pathlib import Path

from joseph_api import RevisionRecord

from joseph_dal.coverage import Coverage, CoverageCell
from joseph_dal.exceptions import RevisionVerificationError
from joseph_dal.journal import RequestJournal
from joseph_dal.preflight import Adapter, PinInput, TrustedExtractors, preflight
from joseph_dal.verify import AdmittedRevision, admit_receipt_file, admit_revision


def trusted_manifest_pins(
    manifests: Iterable[tuple[Path, Mapping[str, Path]]],
) -> Callable[[Path], RevisionRecord | None]:
    bindings: dict[Path, RevisionRecord] = {}
    all_records: dict[str, RevisionRecord] = {}
    for path, roots in manifests:
        data = json.loads(path.read_text())
        if not isinstance(data, dict) or data.get("status") != "success":
            raise ValueError("trusted manifest must record success")
        new = data.get("new_pins")
        reused = data.get("reused_pins")
        if not isinstance(new, list) or not isinstance(reused, list):
            raise TypeError("invalid trusted manifest pins")
        records: dict[str, RevisionRecord] = {}
        for raw in new + reused:
            record = RevisionRecord.model_validate(raw)
            previous = records.get(record.revision_id)
            if previous is not None and previous != record:
                raise ValueError("ambiguous revision id in manifest")
            records[record.revision_id] = record
            previous = all_records.get(record.revision_id)
            if previous is not None and previous != record:
                raise ValueError("ambiguous revision id across manifests")
            all_records[record.revision_id] = record
        for revision_id, root in roots.items():
            if revision_id not in records:
                raise ValueError("root binding references absent revision")
            record = records[revision_id]
            if root in bindings and bindings[root] != record:
                raise ValueError("ambiguous root binding")
            bindings[root] = record
    return bindings.get


class CoverageCache:
    def __init__(
        self,
        index: Path,
        retained: Path,
        *,
        receipt_name: str | None = None,
        trusted_pin: Callable[[Path], RevisionRecord | None] | None = None,
    ):
        if receipt_name is not None and (
            not receipt_name
            or receipt_name.startswith(("/", "~"))
            or "\\" in receipt_name
            or "\x00" in receipt_name
            or any(part in ("", ".", "..") for part in receipt_name.split("/"))
        ):
            raise ValueError("unsafe receipt name")
        self.index = index
        self.retained = retained
        self.receipt_name = receipt_name
        self.trusted_pin = trusted_pin

    def read_index(self) -> object:
        try:
            value = json.loads((self.index / "preflight-coverage-index.json").read_text())
            if (
                isinstance(value, dict)
                and value.get("format") == "joseph-dal.preflight-coverage-index"
                and type(value.get("version")) is int
                and value["version"] == 1
                and isinstance(value.get("rows"), list)
            ):
                return value["rows"]
        except (OSError, ValueError, UnicodeError, RecursionError):
            pass
        return None

    def write_index(self, rows: list[dict[str, object]]) -> None:
        target = self.index / "preflight-coverage-index.json"
        temporary: str | None = None
        try:
            self.index.mkdir(parents=True, exist_ok=True)
            try:
                current = json.loads(target.read_text())
            except FileNotFoundError:
                pass
            except (ValueError, UnicodeError, RecursionError):
                return
            else:
                if (
                    not isinstance(current, dict)
                    or current.get("format") != "joseph-dal.preflight-coverage-index"
                    or type(current.get("version")) is not int
                    or current["version"] != 1
                ):
                    return
            with tempfile.NamedTemporaryFile(mode="w", dir=self.index, delete=False) as stream:
                temporary = stream.name
                json.dump(
                    {"format": "joseph-dal.preflight-coverage-index", "version": 1, "rows": rows},
                    stream,
                )
            os.replace(temporary, target)
            temporary = None
        except OSError:
            pass
        finally:
            if temporary is not None:
                try:
                    os.unlink(temporary)
                except OSError:
                    pass

    def candidates(self) -> list[PinInput]:
        if self.receipt_name is None or self.trusted_pin is None:
            raise ValueError("receipt_name and independent trusted_pin are required")
        if self.receipt_name is not None:
            result: list[PinInput] = []
            try:
                roots = sorted(self.retained.iterdir())
            except FileNotFoundError:
                return result
            for root in roots:
                if root.name.startswith(".") or root.is_symlink() or not root.is_dir():
                    continue
                try:
                    pin = self.trusted_pin(root)
                    if pin is None:
                        continue
                    admit_receipt_file(root, self.receipt_name, pin)
                    result.append(PinInput(root, pin.to_json(), pin))
                except (OSError, UnicodeError, ValueError, RevisionVerificationError):
                    continue
            return result


def cached_preflight(
    *,
    cache: CoverageCache,
    today: date,
    week_start: Callable[[date], date] | None = None,
    demand: Iterable[CoverageCell],
    source: str,
    schema_version: str,
    capability_id: str,
    extractors: TrustedExtractors,
    compatible: Callable[[AdmittedRevision], bool],
    compare: Callable[[AdmittedRevision, AdmittedRevision, frozenset[CoverageCell]], bool | None]
    | None = None,
    journal: RequestJournal,
    manifest_path: Path,
    run_id: str,
    request_id: str,
    on_gap: str = "dispatch",
    adapter_factory: Callable[[], Adapter] | None = None,
) -> tuple[AdmittedRevision, ...]:
    requested = frozenset(demand)
    if any(cell.capability_id != capability_id or cell.day is None for cell in requested):
        raise ValueError("expected one dated capability")
    if week_start is None:
        raise ValueError("trusted trading week boundary is required")
    boundary = week_start(today)
    if type(boundary) is not date or boundary > today:
        raise ValueError("invalid trading week boundary")
    reused: list[PinInput] = []
    covered: set[CoverageCell] = set()
    eligible: list[frozenset[CoverageCell]] = []
    admitted: list[AdmittedRevision] = []
    index_rows: list[dict[str, object]] = []

    def require_equal(
        left: AdmittedRevision, right: AdmittedRevision, cells: frozenset[CoverageCell]
    ) -> None:
        if not cells:
            return
        try:
            equal = compare(left, right, cells) if compare else None
        except Exception as exc:
            raise ValueError(
                f"cannot establish equality: {left.record.revision_id} {right.record.revision_id}"
            ) from exc
        if equal is not True:
            raise ValueError(
                f"cannot establish equality: {left.record.revision_id} {right.record.revision_id}"
            )

    def verified_cells(
        items: Iterable[tuple[AdmittedRevision, frozenset[CoverageCell]]],
    ) -> set[CoverageCell]:
        result: set[CoverageCell] = set()
        for reader, cells in items:
            try:
                for entry in reader.record.files:
                    reader.read_bytes(entry.path)
            except (OSError, RevisionVerificationError):
                continue
            result.update(cells)
        return result

    try:
        hint = cache.read_index()
        candidates = cache.candidates()
        records: dict[str, RevisionRecord] = {}
        for item in candidates:
            previous_record = records.get(item.pin.revision_id)
            if previous_record is not None and previous_record != item.pin:
                raise ValueError(f"conflicting revision id: {item.pin.revision_id}")
            records[item.pin.revision_id] = item.pin
        if isinstance(hint, list):
            requested_coordinates = {
                (cell.capability_id, cell.day.isoformat(), cell.symbol)
                for cell in requested
                if cell.day is not None
            }
            preferred: set[str] = set()
            for row in hint:
                if not isinstance(row, dict) or not isinstance(row.get("revision_id"), str):
                    continue
                cells = row.get("cells")
                if not isinstance(cells, list):
                    continue
                for cell in cells:
                    if not isinstance(cell, dict):
                        continue
                    capability, day, symbol = (
                        cell.get("capability_id"),
                        cell.get("day"),
                        cell.get("symbol"),
                    )
                    if (
                        isinstance(capability, str)
                        and isinstance(day, str)
                        and (symbol is None or isinstance(symbol, str))
                        and (capability, day, symbol) in requested_coordinates
                    ):
                        preferred.add(row["revision_id"])
                        break
            candidates.sort(key=lambda item: item.pin.revision_id not in preferred)
        for item in candidates:
            if (item.pin.source, item.pin.schema_version, item.pin.capability_id) != (
                source,
                schema_version,
                capability_id,
            ):
                continue
            try:
                reader = admit_revision(item.root, item.receipt, item.pin)
                if compatible(reader) is not True:
                    continue
                value = extractors.get(item.pin)(reader)
                if (
                    value.source != source
                    or value.schema_version != schema_version
                    or not value.supported
                ):
                    continue
                if any(c.capability_id != capability_id for c in value.cells):
                    continue
                historical = frozenset(
                    c for c in value.cells if c.day is not None and c.day < boundary
                )
                if historical:
                    index_rows.append(
                        {
                            "revision_id": item.pin.revision_id,
                            "cells": [
                                {
                                    "capability_id": c.capability_id,
                                    "day": c.day.isoformat() if c.day is not None else None,
                                    "symbol": c.symbol,
                                }
                                for c in sorted(historical, key=lambda c: (c.day, c.symbol or ""))
                            ],
                        }
                    )
                cells = historical & requested
            except (
                ValueError,
                OSError,
                RevisionVerificationError,
                KeyError,
                TypeError,
                AttributeError,
                IndexError,
            ):
                continue
            if not cells:
                continue
            for previous_cells, previous_reader in zip(eligible, admitted, strict=True):
                require_equal(previous_reader, reader, cells & previous_cells)
            admitted.append(reader)
            eligible.append(cells)
            covered.update(cells)
            reused.append(item)
        cache.write_index(index_rows)
    except BaseException:
        verified = verified_cells(zip(admitted, eligible, strict=True))
        print(
            f"preflight finished reused={len(covered)} remaining={len(requested - verified)} "
            f"verified={len(verified)}",
            file=sys.stderr,
        )
        raise
    verified = verified_cells(zip(admitted, eligible, strict=True))
    print(
        f"preflight reused={len(covered)} remaining={len(requested - verified)} "
        f"verified={len(verified)}",
        file=sys.stderr,
    )
    dispatch_started = False
    extracted: list[tuple[AdmittedRevision, frozenset[CoverageCell]]] = []
    returned: list[tuple[AdmittedRevision, frozenset[CoverageCell]]] = []

    def extract(reader: AdmittedRevision) -> Coverage:
        if compatible(reader) is not True:
            raise ValueError("incompatible value semantics")
        value = extractors.get(reader.record)(reader)
        if (
            value.supported
            and value.source == source
            and value.schema_version == schema_version
            and all(cell.capability_id == capability_id for cell in value.cells)
        ):
            cells = value.cells & requested
            if dispatch_started:
                for previous_reader, previous_cells in returned:
                    require_equal(previous_reader, reader, cells & previous_cells)
            else:
                cells = frozenset(
                    cell for cell in cells if cell.day is not None and cell.day < boundary
                )
            returned.append((reader, cells))
        if not dispatch_started:
            historical = frozenset(
                cell for cell in value.cells if cell.day is not None and cell.day < boundary
            )
            value = Coverage(
                value.source, value.schema_version, historical & requested, value.supported
            )
        if (
            value.supported
            and value.source == source
            and value.schema_version == schema_version
            and all(cell.capability_id == capability_id for cell in value.cells)
        ):
            extracted.append((reader, value.cells & requested))
        return value

    def factory() -> Adapter:
        if adapter_factory is None:
            raise ValueError("adapter factory required for dispatch")
        adapter = adapter_factory()

        def dispatch(gaps: frozenset[CoverageCell]) -> Iterable[PinInput]:
            nonlocal dispatch_started
            result = tuple(adapter(gaps))
            for item in result:
                previous = records.get(item.pin.revision_id)
                if previous is not None and previous != item.pin:
                    raise ValueError(f"conflicting revision id: {item.pin.revision_id}")
                records[item.pin.revision_id] = item.pin
            dispatch_started = True
            return result

        return dispatch

    try:
        result = preflight(
            demand=requested,
            source=source,
            schema_version=schema_version,
            pins=reused,
            extractors=TrustedExtractors({(source, schema_version, capability_id): extract}),
            journal=journal,
            manifest_path=manifest_path,
            run_id=run_id,
            request_id=request_id,
            read_policy="local_first",
            on_gap=on_gap,
            adapter_factory=factory,
        )
        print(
            f"preflight reused={len(covered)} remaining=0 verified={len(requested)}",
            file=sys.stderr,
        )
        return result
    finally:
        verified = verified_cells(extracted)
        print(
            f"preflight finished reused={len(covered)} remaining={len(requested - verified)} "
            f"verified={len(verified)}",
            file=sys.stderr,
        )
