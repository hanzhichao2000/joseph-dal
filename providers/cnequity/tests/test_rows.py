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


def test_constituent_consumer_parity_and_pinned_replay(tmp_path):
    from datetime import UTC, datetime

    import joseph_dal_cnequity as cne
    import pytest

    from joseph_dal.batch import discover_batch_providers
    from joseph_dal.exceptions import RevisionVerificationError
    from joseph_dal.index_constituents import (
        IndexConstituentCoordinate,
        IndexConstituentObservation,
        IndexDirectory,
        IndexMapping,
        read_index_constituents,
    )

    old_root = tmp_path / "old"
    record = _revision(
        old_root, [_row("000001.SZ"), _row("000002.SZ"), _row("600000.SH", index="000300.SH")]
    )
    old_revision = admit_receipt_file(old_root, "index_constituents.revision.json", record)
    old_class = cne.CnequityIndexConstituentsProvider
    old_registration = discover_batch_providers(
        [cne], trusted_local_providers={old_class.provider_id: old_class}
    )[old_class.provider_id]
    spec = index_constituents(old_revision)
    registration = register_row_provider(spec, registry=default_registry())
    requested = CoverageCell("index_constituents", DAY, "399006.SZ")
    other = CoverageCell("index_constituents", DAY, "000300.SH")
    destination = tmp_path / "published"
    destination.mkdir()
    new_root = next(registration.provider().acquire(frozenset({requested}), target_dir=destination))
    new_revision = admit_receipt_file(new_root, "receipt.json", None)
    assert registration.provider().coverage(new_revision).cells == frozenset({requested})
    assert other not in registration.provider().coverage(new_revision).cells
    old_observation = next(
        obs
        for cell, _, obs in old_class.iter_events(old_revision, "index_constituents")
        if cell == requested
    )
    stored = next(
        registration.provider().iter_events_scoped(
            new_revision, "index_constituents", cells=frozenset({requested})
        )
    )[2]
    new_observation = IndexConstituentObservation.model_validate(
        {name: stored[name] for name in ("provider_code", "membership", "weights")}
    )
    assert new_observation == old_observation

    def directory(source):
        return IndexDirectory(
            version="1",
            mappings=(
                IndexMapping(
                    index_id="399006.SZ",
                    issuer="CNI",
                    venue="SZ",
                    source=source,
                    code="399006.SZ",
                    valid_from=DAY,
                ),
            ),
        )

    coordinate = IndexConstituentCoordinate(
        index="399006.SZ", session=DAY, cutoff=datetime(2023, 12, 29, 7, tzinfo=UTC)
    )
    old = read_index_constituents(
        (coordinate,),
        directory(record.source),
        old_registration,
        work_dir=tmp_path / "old-work",
        revisions=(old_root,),
        expected_record=record,
    )
    new_directory = directory(spec.source)
    new = read_index_constituents(
        (coordinate,),
        new_directory,
        registration,
        work_dir=tmp_path / "new-work",
        revisions=(new_root,),
        expected_record=new_revision.record,
    )
    assert new.cells == old.cells
    assert new.cells[0].gap == "incomplete_membership"
    assert new.cells[0].members == ()
    replay = read_index_constituents(
        (coordinate,),
        new_directory,
        registration,
        work_dir=tmp_path / "replay-work",
        pin=new.pin,
        expected_record=new_revision.record,
    )
    assert replay.cells == new.cells
    with pytest.raises(RevisionVerificationError, match="expected"):
        read_index_constituents(
            (coordinate,),
            new_directory,
            registration,
            work_dir=tmp_path / "bad-work",
            revisions=(new_root,),
            expected_record=record,
        )
