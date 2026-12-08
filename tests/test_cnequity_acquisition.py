from datetime import date
from pathlib import Path

import pytest
from fake_cne import LakeConfigurer, default_lake
from joseph_dal_cnequity import CnequityProvider, CoverageError

from joseph_dal.coverage import CoverageCell
from joseph_dal.protocols import Window


def test_exact_calendar_partial_and_full_without_full_calendar(
    cne: LakeConfigurer, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    lake = default_lake()
    lake["calendar"]["holes"] = ["2024-02-02"]
    provider = CnequityProvider(cne_bin=cne(lake), source_version="0.25.0")

    def forbidden():
        raise AssertionError("full calendar lookup")

    monkeypatch.setattr(provider, "_temporary_calendar", forbidden)
    window = Window(start=date(2024, 2, 1), end=date(2024, 2, 3))
    with pytest.raises(CoverageError):
        provider.export("trading_calendar", window, tmp_path / "full", exact_calendar=True)
    assert not (tmp_path / "full").exists()
    record = provider.export(
        "trading_calendar", window, tmp_path / "partial", exact_calendar=True, allow_partial=True
    )
    assert record.window.start == window.start


def test_adapter_dispatches_only_contiguous_calendar_gaps(
    cne: LakeConfigurer, tmp_path: Path
) -> None:
    from joseph_dal_cnequity.acquisition import CalendarAcquisition
    from joseph_dal_cnequity.coverage import extract_coverage

    from joseph_dal.verify import admit_revision

    provider = CnequityProvider(cne_bin=cne(default_lake()), source_version="0.25.0")
    adapter = CalendarAcquisition(provider, tmp_path / "operator")
    cells = frozenset(
        CoverageCell("trading_calendar", date(2024, 2, day), None) for day in (1, 2, 4)
    )
    pins = tuple(adapter(cells))
    assert len(pins) == 2
    actual = set()
    for item in pins:
        actual.update(extract_coverage(admit_revision(item.root, item.receipt, item.pin)).cells)
    assert actual == cells
    assert len({item.root for item in pins}) == 2
    assert all(item.root.parent == tmp_path / "operator" for item in pins)
    assert {item.root for item in adapter(cells)}.isdisjoint(item.root for item in pins)


@pytest.mark.parametrize(
    "cell",
    [
        CoverageCell("daily_bars", date(2024, 2, 1), None),
        CoverageCell("trading_calendar", date(2024, 2, 1), "X"),
        CoverageCell("trading_calendar", None, None),
    ],
)
def test_adapter_rejects_invalid_cells_before_cli(
    cne: LakeConfigurer, tmp_path: Path, cell: CoverageCell
) -> None:
    from joseph_dal_cnequity.acquisition import CalendarAcquisition

    provider = CnequityProvider(cne_bin="/nonexistent", source_version="0.25.0")
    with pytest.raises(ValueError):
        tuple(CalendarAcquisition(provider, tmp_path / "operator")(frozenset({cell})))
    assert not (tmp_path / "operator").exists()


@pytest.mark.parametrize("case", ["outside", "conflict", "invalid"])
@pytest.mark.parametrize("exact", [False, True])
def test_calendar_rejects_bad_staged_rows(
    cne: LakeConfigurer, tmp_path: Path, monkeypatch: pytest.MonkeyPatch, case: str, exact: bool
) -> None:
    import pyarrow as pa
    import pyarrow.parquet as pq

    provider = CnequityProvider(cne_bin=cne(default_lake()), source_version="0.25.0")
    original = provider._export_raw

    def corrupt(out: Path, window: Window | None, datasets: list[str]):
        report = original(out, window, datasets)
        path = next((out / "trading_calendar").rglob("*.parquet"))
        if case == "outside":
            days, flags = [date(2024, 2, 3)], [True]
        elif case == "conflict":
            days, flags = [date(2024, 2, 1), date(2024, 2, 1)], [True, False]
        else:
            days, flags = [date(2024, 2, 1)], [None]
        pq.write_table(pa.table({"trade_date": days, "is_trading": flags}), path)
        return report

    monkeypatch.setattr(provider, "_export_raw", corrupt)
    out = tmp_path / "bad"
    with pytest.raises(CoverageError):
        provider.export(
            "trading_calendar",
            Window(start=date(2024, 2, 1), end=date(2024, 2, 2)),
            out,
            exact_calendar=exact,
            allow_partial=exact,
        )
    assert not out.exists()


def test_public_preflight_partial_response_remains_gap(cne: LakeConfigurer, tmp_path: Path) -> None:
    from test_cnequity_preflight_integration import PublicCalendarProvider

    from joseph_dal.preflight import GapError, preflight

    lake = default_lake()
    lake["calendar"]["holes"] = ["2024-02-02"]
    provider = CnequityProvider(cne_bin=cne(lake), source_version="0.25.0")
    source = PublicCalendarProvider(
        provider, tmp_path / "operator", tmp_path / "run", "local_first"
    )
    cells = {CoverageCell("trading_calendar", date(2024, 2, d), None) for d in (1, 2, 3)}
    with pytest.raises(GapError) as exc:
        preflight(cells, source)
    assert exc.value.gaps == {CoverageCell("trading_calendar", date(2024, 2, 2), None)}
    assert source.requests == [frozenset(cells)]
    assert [event["type"] for event in exc.value.journal] == ["asked", "partial"]
    assert exc.value.manifest["status"] == "failure"


def test_adapter_partial_response_remains_gap(cne: LakeConfigurer, tmp_path: Path) -> None:
    from joseph_dal_cnequity.acquisition import CalendarAcquisition
    from joseph_dal_cnequity.coverage import extract_coverage

    from joseph_dal.journal import RequestJournal
    from joseph_dal.preflight import GapError, TrustedExtractors
    from joseph_dal.preflight import _legacy_preflight as preflight

    lake = default_lake()
    lake["calendar"]["holes"] = ["2024-02-02"]
    provider = CnequityProvider(cne_bin=cne(lake), source_version="0.25.0")
    cells = {CoverageCell("trading_calendar", date(2024, 2, d), None) for d in (1, 2, 3)}
    with pytest.raises(GapError) as exc:
        preflight(
            demand=cells,
            source="cnequity@0.25.0",
            schema_version="cne-contract-0.25.0",
            pins=[],
            extractors=TrustedExtractors(
                {("cnequity@0.25.0", "cne-contract-0.25.0", "trading_calendar"): extract_coverage}
            ),
            journal=RequestJournal(tmp_path / "journal"),
            manifest_path=tmp_path / "manifest",
            run_id="run",
            request_id="req",
            read_policy="local_first",
            adapter_factory=lambda: CalendarAcquisition(provider, tmp_path / "operator"),
        )
    assert exc.value.gaps == {CoverageCell("trading_calendar", date(2024, 2, 2), None)}


def test_calendar_export_uses_revision_coverage(cne: LakeConfigurer, tmp_path: Path) -> None:
    from joseph_dal_cnequity.coverage import extract_coverage

    from joseph_dal.verify import admit_revision

    lake = default_lake()
    lake["calendar"].update(first="2013-10-08", last="2026-09-30", holes=["2014-01-01"])
    provider = CnequityProvider(cne_bin=cne(lake), source_version="0.25.0")
    window = Window(start=date(2013, 10, 8), end=date(2026, 9, 30))
    root = tmp_path / "long"
    record = provider.export("trading_calendar", window, root)
    cells = extract_coverage(admit_revision(root, record.to_json(), record)).cells
    assert CoverageCell("trading_calendar", date(2013, 10, 8), None) in cells
    assert CoverageCell("trading_calendar", date(2026, 9, 30), None) in cells
    assert CoverageCell("trading_calendar", date(2014, 1, 1), None) not in cells
    with pytest.raises(CoverageError):
        provider.export("trading_calendar", window, tmp_path / "strict", exact_calendar=True)
    with pytest.raises((CoverageError, RuntimeError), match="no files|empty"):
        provider.export(
            "trading_calendar",
            Window(start=date(2010, 1, 1), end=date(2010, 1, 2)),
            tmp_path / "empty",
        )


def test_adapter_accepts_older_calendar_gap(cne: LakeConfigurer, tmp_path: Path) -> None:
    from joseph_dal_cnequity.acquisition import CalendarAcquisition
    from joseph_dal_cnequity.coverage import extract_coverage

    from joseph_dal.verify import admit_revision

    lake = default_lake()
    lake["calendar"]["first"] = "2013-10-08"
    provider = CnequityProvider(cne_bin=cne(lake), source_version="0.25.0")
    cell = CoverageCell("trading_calendar", date(2013, 10, 8), None)
    (pin,) = CalendarAcquisition(provider, tmp_path / "operator")(frozenset({cell}))
    assert extract_coverage(admit_revision(pin.root, pin.receipt, pin.pin)).cells == {cell}


def test_calendar_empty_parquet_is_refused(
    cne: LakeConfigurer, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    import pyarrow as pa
    import pyarrow.parquet as pq

    provider = CnequityProvider(cne_bin=cne(default_lake()), source_version="0.25.0")
    original = provider._export_raw

    def empty(out: Path, window: Window | None, datasets: list[str]):
        report = original(out, window, datasets)
        path = next((out / "trading_calendar").rglob("*.parquet"))
        pq.write_table(
            pa.table(
                {
                    "trade_date": pa.array([], type=pa.date32()),
                    "is_trading": pa.array([], type=pa.bool_()),
                }
            ),
            path,
        )
        return report

    monkeypatch.setattr(provider, "_export_raw", empty)
    with pytest.raises(CoverageError, match="empty"):
        provider.export(
            "trading_calendar",
            Window(start=date(2024, 2, 1), end=date(2024, 2, 1)),
            tmp_path / "empty",
        )
