"""Restricted projection of applicable economics for proved research members."""

from __future__ import annotations

import warnings
from collections.abc import Iterable, Iterator, Mapping
from dataclasses import dataclass
from datetime import date, datetime, timedelta
from typing import Any

from joseph_dal.admission import AdmissionError, AdmittedWindow, _MemoryEventStream
from joseph_dal.contract_binding import contract_binding_scope
from joseph_dal.coverage import CoverageCell
from joseph_dal.futures_schema import _canonical_contract_symbol, validate_trading_row
from joseph_dal.physical_member import PhysicalMemberDemand, _date
from joseph_dal.row_provider import _clocked_fields, missing_required_fields
from joseph_dal.schemas import EXECUTION_TERMS
from joseph_dal.streaming import _decode_scoped


@dataclass(frozen=True)
class _ResearchTermsWindow(AdmittedWindow):
    """Keep the window cutoff. Only the proved leg may use its recorded fee schedule."""

    members: tuple[PhysicalMemberDemand, ...] = ()

    def iter_events(
        self, cells: Iterable[CoverageCell] | None = None, *, cutoff: datetime | None = None
    ) -> Iterator[tuple[datetime, Any]]:
        requested = self.scope if cells is None else self._check_requested(cells)
        ceiling = self._effective_cutoff(cutoff)
        needed: dict[tuple[date, str], datetime] = {}
        products: dict[date, set[str]] = {}
        for m in self.members:
            if CoverageCell(self.capability_id, m.day, None) in requested:
                products.setdefault(m.day, set()).add(m.product)
                key = (m.day, m.symbol)
                needed[key] = min(m.cutoff, needed.get(key, m.cutoff))
        if ceiling is None or any(value > ceiling for value in needed.values()):
            raise AdmissionError("research terms require a member proof by the read cutoff")
        result = self.select(requested)
        found: dict[tuple[Any, str], tuple[datetime, Any]] = {}
        with contract_binding_scope(None):
            for scoped in result.revisions:
                scoped.revision._verify_files()
                for cell, stamp, row in _decode_scoped(
                    scoped.provider, scoped.revision, self.capability_id, scoped.scope
                ):
                    if cell not in scoped.scope:
                        continue
                    if (
                        cell.day is None
                        or not isinstance(row, Mapping)
                        or _date(row.get("day")) != cell.day
                    ):
                        raise ValueError("execution-terms row outside its dated cell")
                    symbol = row.get("symbol")
                    if not isinstance(symbol, str):
                        continue
                    matched = next(
                        (
                            candidate
                            for product in products.get(cell.day, ())
                            if (
                                candidate := (cell.day, _canonical_contract_symbol(symbol, product))
                            )
                            in needed
                        ),
                        None,
                    )
                    if matched is None:
                        continue
                    key = matched
                    if key in found:
                        raise ValueError("ambiguous execution-terms for proved member")
                    missing_fields = missing_required_fields(EXECUTION_TERMS, dict(row))
                    marked = set(row.get("missing") or ()) | set(row.get("_dal_missing") or ())
                    if missing_fields or any(
                        name in marked and row.get(name) is not None
                        for name in EXECUTION_TERMS.fields
                    ):
                        raise ValueError(
                            f"missing or inconsistent execution-terms fields for {key}"
                        )
                    validate_trading_row(row, cell.day, terms=True)
                    if stamp.utcoffset() != timedelta(0) or row.get("known_at") is None:
                        raise ValueError("execution-terms require recorded availability")
                    _clocked_fields(dict(row), stamp, EXECUTION_TERMS.pit_fields)
                    if stamp > needed[key]:
                        warnings.warn(
                            f"research_execution_terms_clock_assumed {key[1]} on {key[0]} "
                            f"recorded {stamp.isoformat()} after {needed[key].isoformat()}",
                            UserWarning,
                            stacklevel=2,
                        )
                    found[key] = stamp, row
        if missing := needed.keys() - found.keys():
            raise ValueError(f"missing execution-terms for proved members {sorted(missing)}")
        yield from sorted(found.values(), key=lambda pair: pair[0])

    def open_stream(
        self, cells: Iterable[CoverageCell] | None = None, *, cutoff: datetime | None = None
    ) -> _MemoryEventStream:
        return _MemoryEventStream(self.iter_events(cells, cutoff=cutoff))
