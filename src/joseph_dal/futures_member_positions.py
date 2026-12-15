"""Versioned member positions for exchange-listed physical futures contracts."""

from __future__ import annotations

import json
from collections.abc import Iterable, Iterator, Mapping
from dataclasses import dataclass
from datetime import UTC, date, datetime
from itertools import pairwise
from pathlib import Path
from typing import Annotated, Any, Literal

from joseph_api import Exchange, RevisionRecord
from joseph_api.symbol_utils import extract_variety_and_date, validate_symbol_contract
from pydantic import (
    AwareDatetime,
    BaseModel,
    ConfigDict,
    Field,
    TypeAdapter,
    field_validator,
    model_validator,
)

from joseph_dal.batch import BatchProviderRegistration, select_preflight
from joseph_dal.coverage import Coverage, CoverageCell
from joseph_dal.exceptions import DalHostError, LiveTransportRefused
from joseph_dal.preflight import GapError
from joseph_dal.verify import AdmittedRevision

CAPABILITY = "futures-member-positions"
SCHEMA_VERSION = "1"
PAYLOAD = "futures-member-positions.json"
_TOP_COUNT = 20
_Digest = Annotated[str, Field(pattern=r"^[a-f0-9]{64}$")]
_Quantity = Annotated[int, Field(ge=0)] | Annotated[float, Field(ge=0, allow_inf_nan=False)]


def member_position_cell(symbol: str, trading_date: date) -> CoverageCell:
    """Use the canonical exchange-prefixed symbol with its physical delivery month."""
    exchange, contract = validate_symbol_contract(symbol)
    try:
        _, delivery_month = extract_variety_and_date(contract)
        date.fromisoformat(f"{delivery_month}-01")
    except ValueError:
        raise ValueError(f"expected a physical futures symbol: {symbol!r}") from None
    if exchange is Exchange.UNKNOWN or type(trading_date) is not date:
        raise ValueError("expected a known exchange and an exchange trading date")
    return CoverageCell(CAPABILITY, trading_date, symbol)


class MemberPosition(BaseModel):
    model_config = ConfigDict(extra="forbid", frozen=True, strict=True)

    member: str
    quantity: _Quantity | None
    source_rank: Annotated[int, Field(ge=1)] | None = None

    @field_validator("member")
    @classmethod
    def _member(cls, value: str) -> str:
        if not value or value != value.strip():
            raise ValueError("expected a nonblank member identifier or name")
        return value


class MemberPositionSide(BaseModel):
    model_config = ConfigDict(extra="forbid", frozen=True, strict=True)

    outcome: Literal["top20", "short", "unproven"]
    unit: str | None
    ranking: Literal["source", "derived"] | None
    rows: tuple[MemberPosition, ...]
    completeness_evidence_sha256: _Digest | None = None

    @model_validator(mode="after")
    def _validate_coverage(self) -> MemberPositionSide:
        members = {row.member for row in self.rows}
        ranks = [row.source_rank for row in self.rows if row.source_rank is not None]
        if len(members) != len(self.rows) or len(set(ranks)) != len(ranks):
            raise ValueError("duplicate side member or source rank")
        if self.unit is not None and (not self.unit or self.unit != self.unit.strip()):
            raise ValueError("expected a nonblank side unit")
        known_rows = [row for row in self.rows if row.quantity is not None]
        if known_rows and self.unit is None:
            raise ValueError("known quantities require a side unit")
        ranked_quantities = sorted(
            (row.source_rank, row.quantity)
            for row in known_rows
            if row.source_rank is not None and row.quantity is not None
        )
        if any(left[1] < right[1] for left, right in pairwise(ranked_quantities)):
            raise ValueError("source rank order contradicts known quantities")
        if self.outcome == "unproven":
            return self
        complete = self.outcome == "short" or self.ranking == "derived"
        if complete and self.completeness_evidence_sha256 is None:
            raise ValueError("complete side requires evidence")
        if self.outcome == "short":
            if len(self.rows) >= _TOP_COUNT:
                raise ValueError("confirmed short side has at least 20 members")
            if self.ranking == "source" and sorted(ranks) != list(range(1, len(self.rows) + 1)):
                raise ValueError("confirmed short side has nonconsecutive source ranks")
        elif self.ranking == "source":
            quantities_by_rank = dict(ranked_quantities)
            if not set(range(1, _TOP_COUNT + 1)) <= quantities_by_rank.keys():
                raise ValueError("source Top-20 requires known quantities at ranks 1 through 20")
            boundary = quantities_by_rank[_TOP_COUNT]
            if any(
                row.source_rank is None and row.quantity is not None and row.quantity > boundary
                for row in known_rows
            ):
                raise ValueError("unranked quantity exceeds the source rank-20 quantity")
        elif (
            self.ranking != "derived"
            or len(known_rows) != len(self.rows)
            or len(self.rows) < _TOP_COUNT
        ):
            raise ValueError("derived Top-20 requires at least 20 complete member positions")
        return self

    def top20(self) -> tuple[MemberPosition, ...]:
        """Return the independently ranked observations only for a sufficient side."""
        if self.outcome != "top20":
            return ()
        if self.ranking == "source":
            ranked = (row for row in self.rows if row.source_rank is not None)
            return tuple(sorted(ranked, key=lambda row: row.source_rank or 0)[:_TOP_COUNT])
        return tuple(
            sorted(self.rows, key=lambda row: (-(row.quantity or 0), row.member))[:_TOP_COUNT]
        )


class MemberPositionReport(BaseModel):
    model_config = ConfigDict(extra="forbid", frozen=True, strict=True)

    symbol: str
    trading_date: date
    observed_at: AwareDatetime
    report_at: AwareDatetime | None = None
    available_at: AwareDatetime | None = None
    availability_evidence_sha256: _Digest | None = None
    evidence_sha256: Annotated[tuple[_Digest, ...], Field(min_length=1)]
    long: MemberPositionSide
    short: MemberPositionSide

    @model_validator(mode="after")
    def _validate_report(self) -> MemberPositionReport:
        member_position_cell(self.symbol, self.trading_date)
        if (self.available_at is None) != (self.availability_evidence_sha256 is None):
            raise ValueError("historical availability requires a time and evidence digest")
        return self

    @property
    def cell(self) -> CoverageCell:
        return member_position_cell(self.symbol, self.trading_date)


@dataclass(frozen=True)
class MemberPositionRead:
    reports: tuple[MemberPositionReport, ...]
    revision: RevisionRecord


_REPORTS = TypeAdapter(tuple[MemberPositionReport, ...])


def _unique_fields(pairs: list[tuple[str, Any]]) -> dict[str, Any]:
    fields: dict[str, Any] = {}
    for name, value in pairs:
        if name in fields:
            raise ValueError("duplicate field in member-position payload")
        fields[name] = value
    return fields


def _reports(revision: AdmittedRevision) -> dict[CoverageCell, MemberPositionReport]:
    pin = revision.record
    if (pin.capability_id, pin.schema_version) != (CAPABILITY, SCHEMA_VERSION):
        raise ValueError(f"wrong member-position capability or schema for {pin.revision_id!r}")
    payload = revision.read_bytes(PAYLOAD)
    json.loads(payload, object_pairs_hook=_unique_fields)
    reports: dict[CoverageCell, MemberPositionReport] = {}
    for report in _REPORTS.validate_json(payload):
        if report.cell in reports:
            raise ValueError(f"duplicate member-position coordinate: {report.cell!r}")
        if pin.window is not None and not pin.window.start <= report.trading_date <= pin.window.end:
            raise ValueError(f"member-position coordinate outside pin window: {report.cell!r}")
        reports[report.cell] = report
    return reports


def member_positions_coverage(revision: AdmittedRevision) -> Coverage:
    """Validate positions and extract their exact cells from verified revision bytes."""
    return Coverage(revision.record.source, SCHEMA_VERSION, frozenset(_reports(revision)), True)


def iter_member_position_events(
    revision: AdmittedRevision, capability: str
) -> Iterator[tuple[CoverageCell, datetime, MemberPositionReport]]:
    """Yield events in acquisition order; the event clock is the observation time."""
    if capability != CAPABILITY:
        raise ValueError(f"unsupported member-position capability: {capability!r}")
    reports = sorted(_reports(revision).values(), key=lambda report: report.observed_at)
    for report in reports:
        yield report.cell, report.observed_at.astimezone(UTC), report


def read_member_positions(
    coordinates: Iterable[tuple[str, date]],
    *,
    provider_id: str,
    providers: Mapping[str, BatchProviderRegistration],
    revision: Path,
    pin: RevisionRecord,
    work_dir: Path,
    cutoff: datetime | None = None,
) -> MemberPositionRead:
    """Admit one selected file provider and return its pinned reports in demand order."""
    cells = tuple(member_position_cell(symbol, day) for symbol, day in coordinates)
    if cutoff is not None and cutoff.utcoffset() is None:
        raise ValueError("member-position cutoff must be timezone-aware")
    if (pin.capability_id, pin.schema_version) != (CAPABILITY, SCHEMA_VERSION):
        raise ValueError(f"wrong member-position capability or schema for {pin.revision_id!r}")
    try:
        registration = providers.get(provider_id)
        if registration is not None and (
            not registration.trusted_local or registration.transports != ("file",)
        ):
            raise LiveTransportRefused(provider_id)
        _, result = select_preflight(
            cells,
            (provider_id,),
            providers,
            work_dir=work_dir,
            revisions=(revision,),
            expected_record=pin,
            persist_manifest=False,
        )
        (scoped,) = result.revisions
        reports = _reports(scoped.revision)
        gaps = set(cells) - (reports.keys() & scoped.scope)
        if cutoff is not None:
            gaps.update(
                cell
                for cell in cells
                if (report := reports.get(cell)) is not None
                and (report.available_at is None or report.available_at > cutoff)
            )
        if gaps:
            raise GapError(gaps)
    except (ValueError, DalHostError) as exc:
        exc.add_note(f"Member positions provider {provider_id!r}, revision {pin.revision_id!r}")
        raise
    return MemberPositionRead(tuple(reports[cell] for cell in cells), scoped.revision.record)
