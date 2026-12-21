from datetime import date

from joseph_dal_cnequity import CnequityProvider
from joseph_dal_cnequity.rows import daily_bars, index_constituents, trading_calendar
from test_cnequity_daily_batch import publish
from test_cnequity_etf import _CAPABILITY, _WINDOW, _install_source
from test_cnequity_index_constituents import DAY, _revision, _row

from joseph_dal.coverage import CoverageCell
from joseph_dal.row_registration import register_row_provider
from joseph_dal.schemas import default_registry
from joseph_dal.verify import admit_receipt_file


def _roundtrip(spec, cell, tmp_path):
    tmp_path.mkdir()
    registration = register_row_provider(spec, registry=default_registry())
    root = next(registration.provider().acquire(frozenset({cell}), target_dir=tmp_path))
    revision = admit_receipt_file(root, "receipt.json", None)
    return list(
        registration.provider().iter_events_scoped(
            revision, cell.capability_id, cells=frozenset({cell})
        )
    )


def test_daily_rows_preserve_scoped_values(evidence, tmp_path):
    root = tmp_path / "old"
    record = publish(evidence, root)
    revision = admit_receipt_file(root, "daily_bars.revision.json", record)
    spec = daily_bars(revision)
    cell = CoverageCell("daily_bars", date(2030, 1, 8), "SSE.000001")
    rows = _roundtrip(spec, cell, tmp_path / "new")
    assert len(rows) == 1
    assert rows[0][2]["close"] == 9.9
    assert rows[0][2]["volume"] == 100


def test_calendar_rows_are_scoped(monkeypatch, etf_request, tmp_path):
    _install_source(monkeypatch, etf_request)
    root = tmp_path / "old"
    record = CnequityProvider(cne_bin="native-cne", etf_bundle=etf_request).export(
        _CAPABILITY, _WINDOW, root
    )
    revision = admit_receipt_file(root, f"{_CAPABILITY}.revision.json", record)
    cell = CoverageCell("trading_calendar", date(2030, 1, 7), None)
    rows = _roundtrip(trading_calendar(revision), cell, tmp_path / "new")
    assert len(rows) == 1 and rows[0][2]["is_trading"] is True


def test_constituent_rows_retain_incomplete_snapshot(tmp_path):
    root = tmp_path / "old"
    record = _revision(
        root, [_row("000001.SZ"), _row("000002.SZ"), _row("600000.SH", index="000300.SH")]
    )
    revision = admit_receipt_file(root, "index_constituents.revision.json", record)
    cell = CoverageCell("index_constituents", DAY, "399006.SZ")
    rows = _roundtrip(index_constituents(revision), cell, tmp_path / "new")
    assert len(rows) == 1
    assert rows[0][2]["membership"]["members"] == ("000001.SZ", "000002.SZ")
    assert rows[0][2]["membership"]["known_at"] is None
    assert rows[0][2]["membership"]["complete"] is False
