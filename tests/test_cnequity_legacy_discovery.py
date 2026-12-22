from datetime import UTC, date, datetime
from pathlib import Path

import pytest
from cne_legacy_fixture import restore
from joseph_dal_cnequity import DAL_PROVIDERS

from joseph_dal.batch import discover_batch_providers, select_preflight
from joseph_dal.coverage import CoverageCell
from joseph_dal.exceptions import RevisionVerificationError
from joseph_dal.streaming import open_stream


@pytest.mark.parametrize(
    ("name", "capability"),
    [
        ("derived_daily_bars", "spot-bar"),
        ("cnequity_daily", "spot-bar"),
        ("cnequity_calendar", "trading-calendar"),
        ("cnequity_index_constituents", "index-constituents"),
    ],
)
def test_root_and_single_provider_discovery_keep_read_only_identity(name, capability):
    import joseph_dal_cnequity as plugin

    all_providers = discover_batch_providers([plugin])
    selected = discover_batch_providers([plugin], provider_ids={name})
    assert all_providers[name].provider is selected[name].provider is DAL_PROVIDERS[name]
    provider = selected[name].provider
    assert tuple(selected[name].capabilities) == (capability,)
    assert provider.provider_id == name
    assert provider.requires_expected_record is True
    assert provider.transports == ("file",)
    with pytest.raises(ValueError, match="read-only"):
        list(provider().acquire(frozenset(), target_dir=Path("unused")))


@pytest.mark.parametrize("name", ["cnequity_daily", "cnequity_calendar"])
def test_discovered_legacy_pin_requires_expected_record_and_preserves_rows(tmp_path, name):
    import joseph_dal_cnequity as plugin

    is_daily = name == "cnequity_daily"
    root = tmp_path / "historical"
    record = restore("daily" if is_daily else "calendar", root)
    provider = DAL_PROVIDERS[name]
    regs = discover_batch_providers(
        [plugin], provider_ids={name}, trusted_local_providers={name: provider}
    )
    capability = "spot-bar" if is_daily else "trading-calendar"
    day = date(2030, 1, 7) if is_daily else date(2024, 2, 1)
    cell = CoverageCell(capability, day, "SSE.000001" if is_daily else None)
    with pytest.raises(ValueError, match="expected record"):
        select_preflight({cell}, [name], regs, work_dir=tmp_path / "missing", revisions=(root,))
    wrong = record.model_copy(update={"source": "incorrect"})
    with pytest.raises(RevisionVerificationError, match="pin mismatch"):
        select_preflight(
            {cell},
            [name],
            regs,
            work_dir=tmp_path / "wrong",
            revisions=(root,),
            expected_record=wrong,
        )
    _, result = select_preflight(
        {cell},
        [name],
        regs,
        work_dir=tmp_path / "work",
        revisions=(root,),
        expected_record=record,
    )
    assert result.revisions[0].revision.record == record
    from datetime import UTC, datetime

    event = open_stream(result.revisions, capability).next()
    assert event["availability_basis"] == "assumed"
    with pytest.raises(ValueError, match="assumed replay"):
        open_stream(result.revisions, capability, cutoff=datetime(2031, 1, 1, tzinfo=UTC)).next()
    assert event["close"] == 10.0 if is_daily else event["is_trading"] is True
    if is_daily:
        expected = tmp_path / "expected.json"
        expected.write_text(record.to_json())
        config = {
            "universe": [{"symbol": "SSE.000001"}],
            "dal": {
                "revisions": {"daily_bars": [root]},
                "expected_records": {"daily_bars": expected},
            },
        }
        assert provider.validate_daily_universe(config)
        listings, terms, pin = provider.verified_daily_terms(config)
        assert listings == {"SSE.000001": date(2030, 1, 7)}
        assert terms[(date(2030, 1, 8), "SSE.000001")]["dividend"] == 0.1
        assert pin == record
        assert provider.daily_terms(config) == (listings, terms)
        assert not provider.validate_daily_universe({**config, "universe": [{"symbol": "NO"}]})


def test_index_original_pin_requires_expected_and_preserves_decoded_snapshot(tmp_path):
    import joseph_dal_cnequity as plugin
    from test_cnequity_index_constituents import DAY, _revision, _row

    name = "cnequity_index_constituents"
    root = tmp_path / "historical"
    record = _revision(root, [_row("000001.SZ"), _row("000002.SZ")])
    provider = DAL_PROVIDERS[name]
    regs = discover_batch_providers(
        [plugin], provider_ids={name}, trusted_local_providers={name: provider}
    )
    cell = CoverageCell("index-constituents", DAY, "399006.SZ")
    with pytest.raises(ValueError, match="expected record"):
        select_preflight({cell}, [name], regs, work_dir=tmp_path / "missing", revisions=(root,))
    with pytest.raises(RevisionVerificationError, match="pin mismatch"):
        select_preflight(
            {cell},
            [name],
            regs,
            work_dir=tmp_path / "wrong",
            revisions=(root,),
            expected_record=record.model_copy(update={"source": "incorrect"}),
        )
    _, result = select_preflight(
        {cell}, [name], regs, work_dir=tmp_path / "work", revisions=(root,), expected_record=record
    )
    assert result.revisions[0].revision.record == record
    snapshot = open_stream(result.revisions, "index-constituents").next()
    assert snapshot.membership.members == ("000001.SZ", "000002.SZ")
    assert snapshot.membership.complete is False
    assert snapshot.membership.known_at is None
    assert snapshot.membership.acquired_at == datetime(2026, 11, 26, tzinfo=UTC)


def test_discovered_daily_adapter_accepts_canonical_keys_with_original_pin_and_events(tmp_path):
    import joseph_dal_cnequity as plugin

    root = tmp_path / "historical"
    record = restore("daily", root)
    expected = tmp_path / "expected.json"
    expected.write_text(record.to_json())
    provider = discover_batch_providers([plugin], provider_ids={"cnequity_daily"})[
        "cnequity_daily"
    ].provider
    legacy = {
        "universe": [{"symbol": "SSE.000001"}],
        "dal": {"revisions": {"daily_bars": [root]}, "expected_records": {"daily_bars": expected}},
    }
    canonical = {
        "universe": legacy["universe"],
        "dal": {"revisions": {"spot-bar": [root]}, "expected_records": {"spot-bar": expected}},
    }
    assert provider.validate_daily_universe(canonical)
    assert provider.verified_daily_terms(canonical) == provider.verified_daily_terms(legacy)
    listings, terms, pin = provider.verified_daily_terms(canonical)
    assert listings == {"SSE.000001": date(2030, 1, 7)}
    assert terms[(date(2030, 1, 8), "SSE.000001")]["dividend"] == 0.1
    assert terms[(date(2030, 1, 8), "SSE.000001")]["payment"] == "2030-01-09"
    assert pin == record and pin.capability_id == "daily_bars"
    assert provider.daily_terms(canonical) == (listings, terms)
    assert canonical["dal"]["revisions"] == {"spot-bar": [root]}
    assert canonical["dal"]["expected_records"] == {"spot-bar": expected}
    both = {
        "universe": legacy["universe"],
        "dal": {
            "revisions": {"spot-bar": [root], "daily_bars": [root]},
            "expected_records": {"spot-bar": expected, "daily_bars": expected},
        },
    }
    assert provider.validate_daily_universe(both)
    assert provider.verified_daily_terms(both) == (listings, terms, record)
    mixed = {
        "universe": legacy["universe"],
        "dal": {"revisions": {"spot-bar": [root]}, "expected_records": {"daily_bars": expected}},
    }
    assert provider.verified_daily_terms(mixed) == (listings, terms, record)


@pytest.mark.parametrize(
    "kind",
    [
        "revision_conflict",
        "expected_conflict",
        "alias",
        "wrong_record",
        "tampered_event",
        "outside_universe",
    ],
)
def test_discovered_daily_adapter_rejects_bad_canonical_configuration(tmp_path, kind):
    import joseph_dal_cnequity as plugin

    root = tmp_path / "historical"
    record = restore("daily", root)
    expected = tmp_path / "expected.json"
    expected.write_text(record.to_json())
    revisions = {"spot-bar": [root]}
    records = {"spot-bar": expected}
    universe = [{"symbol": "SSE.000001"}]
    if kind == "revision_conflict":
        revisions["daily_bars"] = [tmp_path / "other"]
    elif kind == "expected_conflict":
        records["daily_bars"] = tmp_path / "other.json"
    elif kind == "alias":
        records["spot-bar"] = root / "daily_bars.revision.json"
    elif kind == "wrong_record":
        expected.write_text(record.model_copy(update={"source": "incorrect"}).to_json())
    elif kind == "tampered_event":
        (root / "notices" / "000001.html").write_text("tampered")
    else:
        universe = [{"symbol": "OUTSIDE"}]
    provider = discover_batch_providers([plugin], provider_ids={"cnequity_daily"})[
        "cnequity_daily"
    ].provider
    config = {"universe": universe, "dal": {"revisions": revisions, "expected_records": records}}
    if kind in ("wrong_record", "tampered_event"):
        with pytest.raises(RevisionVerificationError):
            provider.validate_daily_universe(config)
    else:
        assert provider.validate_daily_universe(config) is False
    if kind in ("revision_conflict", "expected_conflict"):
        with pytest.raises(ValueError, match="conflicting daily"):
            provider.verified_daily_terms(config)
    else:
        with pytest.raises((ValueError, RevisionVerificationError)):
            provider.verified_daily_terms(config)
