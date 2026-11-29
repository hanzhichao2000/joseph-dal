"""Source-specific exact calendar gap acquisition."""

from __future__ import annotations

from datetime import date, datetime
from pathlib import Path
from uuid import uuid4

from joseph_dal.coverage import CoverageCell
from joseph_dal.preflight import PinInput
from joseph_dal.protocols import Window
from joseph_dal_cnequity import CnequityProvider


class CalendarAcquisition:
    def __init__(self, provider: CnequityProvider, root: Path):
        self.provider = provider
        self.root = Path(root)

    def __call__(self, gaps: frozenset[CoverageCell]) -> tuple[PinInput, ...]:
        for cell in gaps:
            if (
                cell.capability_id != "trading_calendar"
                or not isinstance(cell.day, date)
                or isinstance(cell.day, datetime)
                or cell.symbol is not None
                or cell.day < date(2023, 11, 26)
            ):
                raise ValueError("unsupported calendar gap")
        days = sorted(cell.day for cell in gaps if cell.day is not None)
        groups: list[tuple[date, date]] = []
        for day in days:
            if groups and (day - groups[-1][1]).days == 1:
                groups[-1] = (groups[-1][0], day)
            else:
                groups.append((day, day))
        result = []
        for start, end in groups:
            root = self.root / uuid4().hex
            pin = self.provider.export(
                "trading_calendar",
                Window(start=start, end=end),
                root,
                exact_calendar=True,
                allow_partial=True,
            )
            result.append(PinInput(root, pin.to_json(), pin))
        return tuple(result)
