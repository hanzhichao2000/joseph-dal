from dataclasses import replace
from datetime import timedelta

import pytest
from test_historical_research_rows import AT_18, AT_19, BAR, CELL, DAY, OBSERVED, fetch, source

from joseph_dal import AdmissionContext, AdmissionError, AdmissionRequest, admit_capabilities
from joseph_dal.batch import discover_batch_providers
from joseph_dal.export import export_window
from joseph_dal.lake_snapshot import Cutover, LakeExport, publish_snapshot
from joseph_dal.row_registration import register_row_provider
from joseph_dal.schemas import default_registry
from joseph_dal.vector_validate import make_scope, row_table, validate_batch


@pytest.mark.parametrize(
    "fields,expected",
    [
        ({}, AT_18),
        ({"known_at": BAR + timedelta(hours=1)}, BAR + timedelta(hours=1)),
        ({"known_at": AT_19}, AT_19),
        ({"source_known_at": AT_19}, AT_19),
        ({"source_publication_at": AT_19}, AT_19),
        ({"published_at": AT_19}, AT_19),
        ({"publication_timestamp": AT_19.isoformat(), "known_at": AT_18}, AT_19),
        ({"observed_at": OBSERVED, "fetched_at": OBSERVED + timedelta(hours=1)}, AT_18),
    ],
)
def test_source_preserves_real_clocks_and_rejects_legacy_identity(tmp_path, fields, expected):
    provider, row = fetch(source(tmp_path, fields))
    assert row["known_at"] == row["timestamp"] == expected
    assert row["bar_timestamp"] == BAR
    assert not provider.source.startswith("cnequity-daily-assumed:")
    if "observed_at" in fields:
        assert row["observed_at"] == OBSERVED
        assert row["source_fetched_at"] == fields["fetched_at"]
    if "known_at" in fields:
        assert row["source_known_at"] == fields["known_at"]


@pytest.mark.parametrize(
    "fields",
    [
        {"known_at": AT_18, "source_known_at": AT_19},
        {"publication_timestamp": AT_18, "source_publication_at": AT_19},
        {"source_field_known_at": {"close": AT_19}},
        {"source_publication_status": "lost"},
        {"availability_convention": "unknown"},
    ],
)
def test_conflicting_or_unmapped_clocks_are_refused(tmp_path, fields):
    with pytest.raises(ValueError, match="source clock"):
        fetch(source(tmp_path, fields))


def test_ordinary_lake_rejects_incomplete_or_forged_clock(tmp_path):
    _, row = fetch(source(tmp_path))
    scope = make_scope(
        "spot-bar", {CELL: ("r", OBSERVED)}, "source", "Asia/Shanghai", None, None, False
    )
    assert row["availability_basis"] == "assumed"
    assert scope.check(AT_18, row)[0] == CELL
    assert validate_batch(scope.with_events([AT_18, BAR]), row_table([row, row])).to_pylist() == [
        True,
        False,
    ]
    for change in (
        {"research_convention": None},
        {"availability_basis": "historical-research"},
        {"known_at": BAR},
        {"research_available_at": BAR.isoformat()},
        {"source_publication_at": AT_19},
        {"source_observation_status": "lost"},
    ):
        with pytest.raises(ValueError):
            scope.check(AT_18, {**row, **change})
        assert validate_batch(
            scope.with_events([AT_18]), row_table([{**row, **change}])
        ).to_pylist() == [False]
    with pytest.raises(ValueError):
        scope.check(BAR, row)
    with pytest.raises(ValueError):
        scope.check(
            AT_18,
            {"day": DAY, "symbol": CELL.symbol, "known_at": AT_18, "availability_basis": "assumed"},
        )


@pytest.mark.parametrize(
    "fields,visible",
    [({}, AT_18), ({"known_at": AT_19}, AT_19), ({"source_known_at": AT_19}, AT_19)],
)
def test_ordinary_export_lake_cold_warm_and_cutoff(tmp_path, fields, visible):
    import joseph_dal_lake
    from joseph_dal_cnequity.rows import calendar_source

    settings = source(tmp_path, fields)
    provider, _ = fetch(settings)
    providers = {
        spec.provider_id: register_row_provider(spec, registry=default_registry())
        for spec in (provider, calendar_source(**settings))
    }
    root = tmp_path / "snapshot"
    doc = export_window(
        provider.provider_id,
        "spot-bar",
        start=DAY,
        end=DAY,
        providers=providers,
        symbols=[CELL.symbol],
        sources={"trading-calendar": ["cnequity_calendar_rows"]},
        lake_dir=root / "batch",
    )
    revision = doc["chunks"][0]["revisions"][0]
    batch = LakeExport(
        doc,
        {revision["record"]["revision_id"]: OBSERVED},
        "Asia/Shanghai",
        "fraction",
        "v1",
        "identity",
    )
    pin = publish_snapshot(
        root,
        [batch],
        [CELL],
        cutover=Cutover("test", "spot-bar", None, DAY, doc["chunks"][0]["source"], "later"),
        parent=None,
    )
    name = "lake_spot_bar"
    lake = discover_batch_providers(
        [joseph_dal_lake],
        provider_ids={name},
        schemas=default_registry(),
        provider_settings={name: {"root": str(root), "pin": pin}},
    )
    req = AdmissionRequest(
        demands={"spot-bar": [CELL]},
        providers=lake,
        sources={"spot-bar": [name]},
        work_dir=tmp_path / "work",
        cache_dir=tmp_path / "cache",
        context=AdmissionContext(cutoff=visible),
    )
    early = visible - timedelta(microseconds=1)
    for folder in ("cold", "warm"):
        window = admit_capabilities(replace(req, work_dir=tmp_path / folder)).capability("spot-bar")
        ((stamp, row),) = window.iter_events()
        assert stamp == row["known_at"] == visible
        assert row["fetched_at"] == OBSERVED
        assert not list(window.iter_events(cutoff=early))
        with pytest.raises(AdmissionError, match="cutoff"):
            admit_capabilities(
                replace(
                    req,
                    work_dir=tmp_path / (folder + "-early"),
                    context=AdmissionContext(cutoff=early),
                )
            )
