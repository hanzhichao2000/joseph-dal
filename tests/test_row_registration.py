from datetime import date
from pathlib import Path

import pytest
from conftest import v1_test_registry

from joseph_dal.batch import _BatchSource
from joseph_dal.coverage import CoverageCell
from joseph_dal.preflight import GapError, SourceSpec, _preflight, preflight
from joseph_dal.row_provider import (
    CapabilitySchema,
    RowProviderError,
    RowProviderSpec,
    SchemaRegistry,
)
from joseph_dal.row_registration import register_row_provider
from joseph_dal.streaming import open_stream

CELL_A = CoverageCell("spot-bar", date(2024, 1, 2), "AAA")
CELL_B = CoverageCell("spot-bar", date(2024, 1, 3), "AAA")


def rows_for(cells):
    return [
        {
            "day": cell.day.isoformat(),
            "symbol": cell.symbol,
            "close": 10.0,
            "amount": 100.0,
            "known_at": cell.day.isoformat() + "T00:00:00+00:00",
        }
        for cell in sorted(cells, key=lambda c: (c.day, c.symbol or ""))
    ]


def make_spec(**overrides):
    calls = []

    def fetch(cells):
        calls.append(frozenset(cells))
        return rows_for(cells)

    base = {
        "provider_id": "fixture",
        "capability_id": "spot-bar",
        "fields": ("close", "amount"),
        "pit_fields": ("close",),
        "cell_key": lambda row: CoverageCell(
            "spot-bar", date.fromisoformat(row["day"]), row["symbol"]
        ),
        "fetch": fetch,
    }
    base.update(overrides)
    return RowProviderSpec(**base), calls


def registry():
    reg = SchemaRegistry()
    reg.register(
        CapabilitySchema(
            capability_id="spot-bar",
            schema_version="1",
            fields=("close", "amount"),
            pit_fields=("close",),
        )
    )
    return reg


def acquire(tmp_path: Path, cells, spec=None):
    spec, calls = spec or make_spec()
    registration = register_row_provider(spec, registry=registry())
    source = _BatchSource(
        registration,
        registration.capabilities["spot-bar"],
        "local_first",
        tmp_path / "work",
        tmp_path / "target",
    )
    roots = list(source.acquire(frozenset(cells)))
    return registration, roots, calls


def spy_on_publication(monkeypatch):
    import sys

    from joseph_dal import publish, row_registration

    callers = []
    real = publish.publish_revision

    def spy(*args, **kwargs):
        callers.append(sys._getframe(1).f_globals["__name__"])
        return real(*args, **kwargs)

    monkeypatch.setattr(publish, "publish_revision", spy)
    monkeypatch.setattr(row_registration, "publish_revision", spy)
    return callers


def test_acquire_publishes_through_dal_and_reads_back(tmp_path, monkeypatch):
    callers = spy_on_publication(monkeypatch)
    registration, roots, calls = acquire(tmp_path, {CELL_A, CELL_B})
    assert calls == [frozenset({CELL_A, CELL_B})]
    assert len(roots) == 1
    assert callers == ["joseph_dal.row_registration"]
    provider = registration.provider

    result = preflight(
        {CELL_A, CELL_B},
        SourceSpec(provider, revisions=tuple(roots)),
        persist_manifest=False,
    )
    assert not result.gaps
    stream = open_stream(result.revisions, "spot-bar", provider)
    seen = []
    while stream.peek() is not None:
        seen.append(stream.next())
    assert len(seen) == 2
    assert {row["close"] for row in seen} == {10.0}


def test_coverage_and_scoped_reads(tmp_path):
    registration, roots, _ = acquire(tmp_path, {CELL_A, CELL_B})
    provider = registration.provider
    result = preflight(
        {CELL_A},
        SourceSpec(provider, revisions=tuple(roots)),
        persist_manifest=False,
    )
    admitted = result.revisions[0].revision
    coverage = provider.coverage(admitted)
    assert {CELL_A, CELL_B} <= set(coverage.cells)
    events = list(provider.iter_events_scoped(admitted, "spot-bar", cells=frozenset({CELL_A})))
    assert [cell for cell, _, _ in events] == [CELL_A]


def test_unrequested_cells_are_refused(tmp_path):
    spec, _ = make_spec(fetch=lambda cells: rows_for({CELL_A, CELL_B}))
    registration = register_row_provider(spec, registry=registry())
    with pytest.raises(RowProviderError, match="unrequested"):
        list(registration.provider().acquire(frozenset({CELL_A}), target_dir=tmp_path / "t1"))


def test_multiple_events_per_cell_survive_scoped_and_full_reads(tmp_path):
    (first,) = rows_for({CELL_A})
    second = {**first, "close": 20.0}
    spec, _ = make_spec(fetch=lambda cells: [first, second])
    registration, roots, _ = acquire(tmp_path, {CELL_A}, spec=(spec, []))
    result = preflight(
        {CELL_A}, SourceSpec(registration.provider, revisions=tuple(roots)), persist_manifest=False
    )
    revision = result.revisions[0].revision
    full = list(registration.provider.iter_events(revision, "spot-bar"))
    scoped = list(
        registration.provider.iter_events_scoped(revision, "spot-bar", cells=frozenset({CELL_A}))
    )
    assert full == scoped
    assert [row["close"] for _, _, row in full] == [10.0, 20.0]


def test_empty_fetch_publishes_nothing(tmp_path):
    spec, _ = make_spec(fetch=lambda cells: [])
    _, roots, _ = acquire(tmp_path, {CELL_A}, spec=(spec, []))
    assert roots == []


def test_requested_cell_missing_from_a_revision_fails_naming_it(tmp_path):
    spec, _ = make_spec(fetch=lambda cells: rows_for({CELL_A}))
    registration, _, _ = acquire(tmp_path, {CELL_A, CELL_B}, spec=(spec, []))
    source = _BatchSource(
        registration,
        registration.capabilities["spot-bar"],
        "local_first",
        tmp_path / "work2",
        tmp_path / "target",
        on_gap="reject",
    )
    with pytest.raises(GapError) as caught:
        _preflight({CELL_A, CELL_B}, source, tmp_path / "target", persist_manifest=False)
    assert caught.value.gaps == {CELL_B}
    assert "day=datetime.date(2024, 1, 3)" in str(caught.value)
    assert "AAA" in str(caught.value)


def test_multiple_events_keep_individual_missing_diagnostics(tmp_path):
    first = {**rows_for({CELL_A})[0], "close": None, "missing": ["close"]}
    second = {**rows_for({CELL_A})[0], "amount": None, "missing": ["amount"]}
    spec, _ = make_spec(fetch=lambda cells: [first, second])
    registration, roots, _ = acquire(tmp_path, {CELL_A}, spec=(spec, []))
    result = preflight(
        {CELL_A}, SourceSpec(registration.provider, revisions=tuple(roots)), persist_manifest=False
    )
    revision = result.revisions[0].revision
    events = list(registration.provider.iter_events(revision, "spot-bar"))
    assert [row["missing"] for _, _, row in events] == [["close"], ["amount"]]


def test_attested_empty_cells_are_published_and_admitted(tmp_path):
    spec, _ = make_spec(fetch=lambda cells: rows_for({CELL_A}))
    registration = register_row_provider(
        spec, registry=registry(), covered_empty=lambda demand, rows: {CELL_B}
    )
    roots = list(registration.provider().acquire(frozenset({CELL_A, CELL_B}), target_dir=tmp_path))
    result = preflight(
        {CELL_A, CELL_B},
        SourceSpec(registration.provider, revisions=tuple(roots)),
        persist_manifest=False,
    )
    revision = result.revisions[0].revision
    assert registration.provider.covered_empty(revision) == {CELL_B}
    source = _BatchSource(
        registration,
        registration.capabilities["spot-bar"],
        "local_first",
        tmp_path / "work",
        tmp_path,
    )
    assert source.covered_empty(revision) == {CELL_B}
    assert [cell for cell, _, _ in registration.provider.iter_events(revision, "spot-bar")] == [
        CELL_A
    ]


def test_empty_attestation_must_be_requested_and_disjoint_from_rows(tmp_path):
    spec, _ = make_spec(fetch=lambda cells: rows_for({CELL_A}))
    for empty in ({CELL_A}, {CELL_B}):
        registration = register_row_provider(
            spec, registry=registry(), covered_empty=lambda demand, rows, empty=empty: empty
        )
        with pytest.raises(RowProviderError, match="empty"):
            list(registration.provider().acquire(frozenset({CELL_A}), target_dir=tmp_path))


def test_all_empty_revision_is_admitted(tmp_path):
    spec, _ = make_spec(fetch=lambda cells: [])
    registration = register_row_provider(
        spec, registry=registry(), covered_empty=lambda demand, rows: demand
    )
    roots = list(registration.provider().acquire(frozenset({CELL_A}), target_dir=tmp_path))
    result = preflight(
        {CELL_A}, SourceSpec(registration.provider, revisions=tuple(roots)), persist_manifest=False
    )
    revision = result.revisions[0].revision
    assert registration.provider.covered_empty(revision) == {CELL_A}
    assert list(registration.provider.iter_events(revision, "spot-bar")) == []


def test_multiple_timestamped_events_in_one_cell(tmp_path):
    from datetime import UTC, datetime

    reg = SchemaRegistry()
    reg.register(CapabilitySchema("spot-bar", "1", ("bar_timestamp", "close")))
    stamps = [datetime(2024, 1, 2, 9, 30, tzinfo=UTC), datetime(2024, 1, 2, 9, 35, tzinfo=UTC)]
    spec, _ = make_spec(
        fields=("bar_timestamp", "close"),
        pit_fields=(),
        fetch=lambda cells: [
            {"day": "2024-01-02", "symbol": "AAA", "bar_timestamp": stamp, "close": 1.0}
            for stamp in stamps
        ],
    )
    registration = register_row_provider(spec, registry=reg)
    roots = tuple(registration.provider().acquire(frozenset({CELL_A}), target_dir=tmp_path))
    result = preflight(
        {CELL_A}, SourceSpec(registration.provider, revisions=roots), persist_manifest=False
    )
    revision = result.revisions[0].revision
    full = list(registration.provider.iter_events(revision, "spot-bar"))
    scoped = list(
        registration.provider.iter_events_scoped(revision, "spot-bar", cells=frozenset({CELL_A}))
    )
    assert full == scoped
    assert [row["bar_timestamp"] for _, _, row in full] == stamps


def test_row_timestamp_and_metadata_survive_scoped_read(tmp_path):
    from datetime import UTC, datetime

    late = datetime(2024, 1, 2, 10, tzinfo=UTC)
    early = datetime(2024, 1, 2, 9, tzinfo=UTC)
    common = rows_for({CELL_A})[0]
    rows = [
        {
            **common,
            "timestamp": late,
            "known_at": early,
            "field_known_at": {"close": late},
            "field_evidence": {"close": "record"},
            "symbol": "OTHER",
        },
        {**common, "timestamp": early, "known_at": early, "field_known_at": {"close": early}},
    ]
    spec, _ = make_spec(cell_key=lambda row: CELL_A, fetch=lambda cells: rows)
    registration, roots, _ = acquire(tmp_path, {CELL_A}, spec=(spec, []))
    result = preflight(
        {CELL_A}, SourceSpec(registration.provider, revisions=tuple(roots)), persist_manifest=False
    )
    rev = result.revisions[0].revision
    full = list(registration.provider.iter_events(rev, "spot-bar"))
    scoped = list(
        registration.provider.iter_events_scoped(rev, "spot-bar", cells=frozenset({CELL_A}))
    )
    assert full == scoped
    assert [stamp for _, stamp, _ in full] == [early, late]
    assert full[1][2]["field_known_at"] == {"close": late}
    assert full[1][2]["field_evidence"] == {"close": "record"}
    assert full[1][2]["symbol"] == "OTHER"


def test_naive_event_timestamp_is_rejected(tmp_path):
    from datetime import datetime

    row = {**rows_for({CELL_A})[0], "timestamp": datetime(2024, 1, 2, 9)}
    spec, _ = make_spec(fetch=lambda cells: [row])
    registration = register_row_provider(spec, registry=registry())
    with pytest.raises(RowProviderError, match="timestamp"):
        list(registration.provider().acquire(frozenset({CELL_A}), target_dir=tmp_path))


def test_fetch_result_carries_empty_attestation_cached_and_memory(tmp_path):
    from dataclasses import replace

    from joseph_dal.batch import select_preflight
    from joseph_dal.row_provider import RowFetchResult

    spec, _ = make_spec(fetch=lambda cells: RowFetchResult(rows_for({CELL_A}), frozenset({CELL_B})))
    spec = replace(spec, cache_default=True)
    registration = register_row_provider(spec, registry=registry())
    (tmp_path / "revisions").mkdir()
    roots = tuple(
        registration.provider().acquire(
            frozenset({CELL_A, CELL_B}), target_dir=tmp_path / "revisions"
        )
    )
    revision = (
        preflight(
            {CELL_A, CELL_B},
            SourceSpec(registration.provider, revisions=roots),
            persist_manifest=False,
        )
        .revisions[0]
        .revision
    )
    assert registration.provider.covered_empty(revision) == frozenset({CELL_B})
    _, result = select_preflight(
        {CELL_A, CELL_B},
        ["fixture"],
        {"fixture": registration},
        work_dir=tmp_path / "work",
        provider_settings={"fixture": {"cache": False}},
    )
    assert result.manifest["covered_empty"] == [
        {"capability_id": "spot-bar", "day": "2024-01-03", "symbol": "AAA"}
    ]
    assert len(list(result.events())) == 1


def test_memory_multi_event_time_and_row_payload(tmp_path):
    from datetime import UTC, datetime

    from joseph_dal.batch import select_preflight

    late = datetime(2024, 1, 2, 10, tzinfo=UTC)
    early = datetime(2024, 1, 2, 9, tzinfo=UTC)
    base = rows_for({CELL_A})[0]
    rows = [
        {**base, "symbol": "OTHER", "timestamp": late, "field_known_at": {"close": late}},
        {**base, "symbol": "OTHER", "timestamp": early},
    ]
    spec, _ = make_spec(cell_key=lambda row: CELL_A, fetch=lambda demand: rows)
    registration = register_row_provider(spec, registry=registry())
    _, result = select_preflight(
        {CELL_A},
        ["fixture"],
        {"fixture": registration},
        work_dir=tmp_path,
        provider_settings={"fixture": {"cache": False}},
    )
    events = list(result.events())
    assert [stamp for stamp, _ in events] == [early, late]
    assert events[1][1]["field_known_at"] == {"close": late}
    assert events[1][1]["symbol"] == "OTHER"


@pytest.mark.parametrize("cache", [True, False])
@pytest.mark.parametrize(
    "variant", ["vendor", "estimate", "missing", "nan_missing", "unlabelled", "bad_estimate"]
)
def test_amount_admission_on_cached_and_memory_paths(tmp_path, cache, variant):
    from math import nan

    from joseph_dal.batch import select_preflight
    from joseph_dal.exceptions import DalHostError

    cell = CoverageCell("future-bar", date(2024, 1, 2), "AAA")
    fields = (
        "amount",
        "amount_basis",
        "amount_derived_from",
        "amount_estimator",
        "amount_estimator_version",
        "amount_exact",
    )
    row = {
        "day": cell.day.isoformat(),
        "symbol": "AAA",
        "amount": 10.0,
        "amount_basis": "vendor_reported",
        "amount_derived_from": None,
        "amount_estimator": None,
        "amount_estimator_version": None,
        "amount_exact": None,
    }
    if variant in ("estimate", "bad_estimate"):
        row.update(
            amount_basis="estimated",
            amount_derived_from=["volume", "multiplier", "high", "low", "close"],
            amount_estimator="typical_price_notional",
            amount_estimator_version="1",
            amount_exact=False,
        )
    if variant == "bad_estimate":
        row["amount_estimator"] = None
    if variant == "unlabelled":
        row["amount_basis"] = None
    if variant in ("missing", "nan_missing"):
        row.update(
            amount=nan if variant == "nan_missing" else None, amount_basis=None, missing=["amount"]
        )
    fetch_calls = []

    def fetch(cells):
        fetch_calls.append(cells)
        return [row]

    spec = RowProviderSpec("fixture", "future-bar", fields, ("amount",), lambda value: cell, fetch)
    reg = register_row_provider(spec, registry=v1_test_registry())

    def run():
        return select_preflight(
            {cell},
            ["fixture"],
            {"fixture": reg},
            work_dir=tmp_path / "work",
            cache_dir=tmp_path / "cache",
            provider_settings={"fixture": {"cache": cache}},
        )

    if variant in ("unlabelled", "bad_estimate"):
        with pytest.raises((RowProviderError, DalHostError), match="amount|acquisition"):
            run()
    elif variant in ("missing", "nan_missing") and cache:
        # Normative field coverage: missing required amount is a field gap on file preflight
        # (one bounded re-query, then structured failure), not silent consumer exclusion.
        import json

        from joseph_dal.preflight import GapError

        with pytest.raises(GapError) as caught:
            run()
        assert len(fetch_calls) == 2
        assert any(
            "amount" in entry["missing_fields"] for entry in caught.value.payload["field_gaps"]
        )
        manifest = json.loads((tmp_path / "work" / "manifest.json").read_text())
        assert manifest["status"] == "failure"
        assert manifest["field_gaps"]
    else:
        # Uncached memory admission returns missing diagnostics for consumers to exclude.
        _, result = run()
        assert not result.gaps


@pytest.mark.parametrize(
    "field", ["amount_estimator", "amount_estimator_version", "amount_derived_from", "amount_exact"]
)
@pytest.mark.parametrize("cache", [True, False])
def test_estimated_amount_refuses_each_missing_applicable_label(tmp_path, field, cache):
    from joseph_dal.batch import select_preflight
    from joseph_dal.exceptions import DalHostError

    cell = CoverageCell("future-bar", date(2024, 1, 2), "AAA")
    fields = (
        "amount",
        "amount_basis",
        "amount_derived_from",
        "amount_estimator",
        "amount_estimator_version",
        "amount_exact",
    )
    row = {
        "amount": 12.0,
        "amount_basis": "estimated",
        "amount_derived_from": ["volume", "multiplier", "high", "low", "close"],
        "amount_estimator": "typical_price_notional",
        "amount_estimator_version": "1",
        "amount_exact": False,
    }
    row[field] = None
    spec = RowProviderSpec(
        "fixture", "future-bar", fields, ("amount",), lambda value: cell, lambda cells: [row]
    )
    reg = register_row_provider(spec, registry=v1_test_registry())
    with pytest.raises((RowProviderError, DalHostError), match="amount|acquisition"):
        select_preflight(
            {cell},
            ["fixture"],
            {"fixture": reg},
            work_dir=tmp_path,
            cache_dir=tmp_path / "cache",
            provider_settings={"fixture": {"cache": cache}},
        )


def test_empty_only_memory_fetch_yields_no_events(tmp_path):
    from joseph_dal.batch import select_preflight
    from joseph_dal.row_provider import RowFetchResult

    spec, _ = make_spec(fetch=lambda cells: RowFetchResult([], frozenset(cells)))
    reg = register_row_provider(spec, registry=registry())
    _, result = select_preflight(
        {CELL_A},
        ["fixture"],
        {"fixture": reg},
        work_dir=tmp_path,
        provider_settings={"fixture": {"cache": False}},
    )
    assert list(result.events()) == []
    assert result.revisions[0].scope == frozenset({CELL_A})
    assert result.manifest["covered_empty"][0]["symbol"] == "AAA"


def test_nested_fields_use_stable_encoding_across_different_keys(tmp_path):

    cell = CoverageCell("future-contract-authority", CELL_A.day, CELL_A.symbol)
    fields = ("observed_at", "fields")
    rows = [
        {
            "observed_at": "2024-01-02T09:00:00+00:00",
            "fields": {"listing_date": {"value": "2020-01-01", "source": "evidence"}},
        },
        {
            "observed_at": "2024-01-02T10:00:00+00:00",
            "fields": {"margin_rate": {"value": 0.1, "source": "evidence"}},
        },
    ]
    spec = RowProviderSpec(
        "fixture",
        "future-contract-authority",
        fields,
        fields,
        lambda row: cell,
        lambda demand: rows,
    )
    reg = register_row_provider(spec, registry=v1_test_registry())
    roots = tuple(reg.provider().acquire(frozenset({cell}), target_dir=tmp_path))
    rev = (
        preflight({cell}, SourceSpec(reg.provider, revisions=roots), persist_manifest=False)
        .revisions[0]
        .revision
    )
    decoded = list(reg.provider.iter_events(rev, "future-contract-authority"))
    assert [row["fields"] for _, _, row in decoded] == [row["fields"] for row in rows]


@pytest.mark.parametrize("cache", [True, False])
@pytest.mark.parametrize("basis", ["vendor_reported", None])
@pytest.mark.parametrize(
    "field,value",
    [
        ("amount_derived_from", ["volume"]),
        ("amount_estimator", "stale"),
        ("amount_estimator_version", "1"),
        ("amount_exact", False),
    ],
)
def test_non_estimate_rejects_stale_estimator_metadata(tmp_path, cache, basis, field, value):
    from joseph_dal.batch import select_preflight
    from joseph_dal.exceptions import DalHostError

    cell = CoverageCell("future-bar", date(2024, 1, 2), "AAA")
    fields = (
        "amount",
        "amount_basis",
        "amount_derived_from",
        "amount_estimator",
        "amount_estimator_version",
        "amount_exact",
    )
    row = {
        "amount": 3.0 if basis else None,
        "amount_basis": basis,
        "amount_derived_from": None,
        "amount_estimator": None,
        "amount_estimator_version": None,
        "amount_exact": None,
    }
    row[field] = value
    if basis is None:
        row["missing"] = ["amount"]
    spec = RowProviderSpec(
        "fixture", "future-bar", fields, ("amount",), lambda row: cell, lambda demand: [row]
    )
    reg = register_row_provider(spec, registry=v1_test_registry())
    with pytest.raises((RowProviderError, DalHostError), match="amount|acquisition"):
        select_preflight(
            {cell},
            ["fixture"],
            {"fixture": reg},
            work_dir=tmp_path,
            cache_dir=tmp_path / "cache",
            provider_settings={"fixture": {"cache": cache}},
        )


def test_acquisition_destination_distinguishes_typed_payload(tmp_path):
    from datetime import UTC, datetime

    value = {"extra": (1, 2)}

    def fetch(cells):
        return [{**rows_for({CELL_A})[0], "metadata": value["extra"]}]

    spec, _ = make_spec(fetch=fetch)
    registration = register_row_provider(spec, registry=registry())
    (first,) = registration.provider().acquire(frozenset({CELL_A}), target_dir=tmp_path)
    value["extra"] = [1, 2]
    (second,) = registration.provider().acquire(frozenset({CELL_A}), target_dir=tmp_path)
    assert first != second
    instant = datetime(2024, 1, 2, 10, tzinfo=UTC)
    value["extra"] = instant
    (third,) = registration.provider().acquire(frozenset({CELL_A}), target_dir=tmp_path)
    value["extra"] = str(instant)
    (fourth,) = registration.provider().acquire(frozenset({CELL_A}), target_dir=tmp_path)
    assert third != fourth


@pytest.mark.parametrize("cache", [True, False])
@pytest.mark.parametrize("diagnostic", [True, False])
def test_absent_optional_weight_requires_diagnostic_on_both_paths(tmp_path, cache, diagnostic):
    from joseph_dal.batch import select_preflight
    from joseph_dal.exceptions import DalHostError

    cell = CoverageCell("index-constituents", date(2024, 1, 2), "INDEX")
    row = {"weights": None}
    if diagnostic:
        row["missing"] = ["weights"]
    spec = RowProviderSpec(
        "fixture",
        "index-constituents",
        ("weights",),
        ("weights",),
        lambda row: cell,
        lambda demand: [row],
    )
    reg = register_row_provider(spec, registry=v1_test_registry())

    def run():
        return select_preflight(
            {cell},
            ["fixture"],
            {"fixture": reg},
            work_dir=tmp_path,
            cache_dir=tmp_path / "cache",
            provider_settings={"fixture": {"cache": cache}},
        )

    if diagnostic:
        assert not run()[1].gaps
    else:
        with pytest.raises(
            (RowProviderError, DalHostError), match="missing diagnostic|acquisition"
        ):
            run()


def test_empty_only_acquisition_distinguishes_none_and_empty_symbol(tmp_path):
    from joseph_dal.row_provider import RowFetchResult

    spec, _ = make_spec(fetch=lambda cells: RowFetchResult([], cells))
    registration = register_row_provider(spec, registry=registry())
    null_cell = CoverageCell("spot-bar", CELL_A.day, None)
    blank_cell = CoverageCell("spot-bar", CELL_A.day, "")
    (null_root,) = registration.provider().acquire(frozenset({null_cell}), target_dir=tmp_path)
    (blank_root,) = registration.provider().acquire(frozenset({blank_cell}), target_dir=tmp_path)
    assert null_root != blank_root
    for root, cell in ((null_root, null_cell), (blank_root, blank_cell)):
        result = preflight(
            {cell}, SourceSpec(registration.provider, revisions=(root,)), persist_manifest=False
        )
        revision = result.revisions[0].revision
        assert registration.provider.covered_empty(revision) == frozenset({cell})
    both = frozenset({null_cell, blank_cell})
    (both_root,) = registration.provider().acquire(both, target_dir=tmp_path)
    assert both_root not in {null_root, blank_root}
    result = preflight(
        both, SourceSpec(registration.provider, revisions=(both_root,)), persist_manifest=False
    )
    assert registration.provider.covered_empty(result.revisions[0].revision) == both


@pytest.mark.parametrize("cache", [True, False])
def test_contract_day_nan_amount_without_diagnostic_is_refused(tmp_path, cache):
    from joseph_dal.batch import select_preflight
    from joseph_dal.exceptions import DalHostError

    cell = CoverageCell("future-bar", date(2024, 1, 2), "AAA")
    spec = RowProviderSpec(
        "fixture",
        "future-bar",
        ("amount", "amount_basis"),
        ("amount",),
        lambda row: cell,
        lambda demand: [{"amount": float("nan"), "amount_basis": None}],
    )
    reg = register_row_provider(spec, registry=v1_test_registry())
    with pytest.raises((RowProviderError, DalHostError), match="missing diagnostic|acquisition"):
        select_preflight(
            {cell},
            ["fixture"],
            {"fixture": reg},
            work_dir=tmp_path,
            cache_dir=tmp_path / "cache",
            provider_settings={"fixture": {"cache": cache}},
        )


def test_day_is_typed_on_both_paths_without_changing_other_metadata(tmp_path):
    from datetime import UTC, datetime

    from joseph_dal.batch import select_preflight

    stamp = datetime(2024, 1, 2, 12, tzinfo=UTC)
    row = {
        **rows_for({CELL_A})[0],
        "timestamp": stamp,
        "label": "2024-01-02",
        "field_known_at": {"close": stamp},
    }
    spec, _ = make_spec(fetch=lambda cells: [row])
    reg = register_row_provider(spec, registry=registry())
    for cache in (True, False):
        _, result = select_preflight(
            {CELL_A},
            ["fixture"],
            {"fixture": reg},
            work_dir=tmp_path / "work",
            cache_dir=tmp_path / "cache",
            provider_settings={"fixture": {"cache": cache}},
        )
        if cache:
            output = next(reg.provider.iter_events(result.revisions[0].revision, "spot-bar"))[2]
        else:
            output = next(result.events())[1]
        assert type(output["day"]) is date and output["day"] == CELL_A.day
        assert output["label"] == "2024-01-02"
        assert output["field_known_at"] == {"close": stamp}


def test_identical_rows_under_distinct_source_pins_coexist(tmp_path):
    from joseph_dal.verify import admit_receipt_file

    published = {}
    for identity in ("mapping-a", "mapping-b"):
        reg, [root], _ = acquire(tmp_path, {CELL_A}, make_spec(source_identity=identity))
        published[identity] = reg.provider, root, admit_receipt_file(root, "receipt.json").record
    assert len({root for _, root, _ in published.values()}) == 2
    for identity, (provider, root, pin) in published.items():
        admitted = admit_receipt_file(root, "receipt.json", pin)
        assert pin.source == identity
        assert provider.compatible(admitted)
        assert [cell for cell, _, _ in provider.iter_events(admitted, "spot-bar")] == [CELL_A]


def test_cache_reacquires_when_requested_fields_expand(tmp_path):
    from joseph_dal.batch import select_preflight

    def run(fields):
        spec, calls = make_spec(fields=fields)
        registration = register_row_provider(spec, registry=registry())
        _, result = select_preflight(
            {CELL_A},
            ["fixture"],
            {"fixture": registration},
            work_dir=tmp_path / "work",
            cache_dir=tmp_path / "cache",
        )
        [item] = result.revisions
        return item.revision, registration.provider, calls

    narrow, reader, _ = run(("close",))
    wide, provider, calls = run(("close", "amount"))
    assert not provider.compatible(narrow)
    assert reader.compatible(wide)
    assert calls == [frozenset({CELL_A})]
    [(_, _, row)] = provider.iter_events(wide, "spot-bar")
    assert row["amount"] == 100
    assert not run(("close", "amount"))[2]


def test_cached_row_provider_fills_only_missing_cells(tmp_path):
    from joseph_dal.batch import select_preflight

    spec, calls = make_spec()
    registration = register_row_provider(spec, registry=registry())

    def run(cells):
        return select_preflight(
            cells,
            ["fixture"],
            {"fixture": registration},
            work_dir=tmp_path / "work",
            cache_dir=tmp_path / "cache",
            persist_manifest=False,
        )[1]

    assert not run({CELL_A}).gaps
    assert not run({CELL_A}).gaps
    result = run({CELL_A, CELL_B})
    assert not result.gaps
    assert set().union(*(revision.scope for revision in result.revisions)) == {CELL_A, CELL_B}
    assert calls == [frozenset({CELL_A}), frozenset({CELL_B})]


@pytest.mark.parametrize("clock", ["late", "missing", "field_late"])
def test_close_only_pit_rejects_unavailable_fields_in_storage_and_memory(tmp_path, clock):
    from datetime import UTC, datetime, timedelta

    from joseph_dal.memory_batch import admit_memory
    from joseph_dal.row_registration import RowMemorySource

    stamp = datetime(2024, 1, 2, 12, tzinfo=UTC)
    late = stamp + timedelta(hours=1)
    row = {"day": "2024-01-02", "symbol": "AAA", "timestamp": stamp, "close": 10.0}
    if clock == "late":
        row["known_at"] = late
    if clock == "field_late":
        row.update(known_at=stamp, availability={"close": late})
    spec, _ = make_spec(fields=("close",), fetch=lambda cells: [row])
    registration = register_row_provider(spec, registry=registry())
    memory = RowMemorySource(spec, registration.capabilities["spot-bar"])
    with pytest.raises(ValueError, match="unavailable|explicit"):
        list(registration.provider().acquire(frozenset({CELL_A}), target_dir=tmp_path))
    with pytest.raises(ValueError, match="unavailable|explicit"):
        admit_memory({CELL_A}, memory)


def test_assumed_daily_time_is_replay_only(tmp_path):
    from datetime import UTC, datetime

    row = {**rows_for({CELL_A})[0], "known_at": None, "availability_basis": "assumed"}
    spec, _ = make_spec(pit_fields=(), fetch=lambda cells: [row])
    registration, roots, _ = acquire(tmp_path, {CELL_A}, spec=(spec, []))
    result = preflight(
        {CELL_A}, SourceSpec(registration.provider, revisions=tuple(roots)), persist_manifest=False
    )
    assert open_stream(result.revisions, "spot-bar").next()["close"] == 10
    with pytest.raises(ValueError, match="assumed replay"):
        open_stream(result.revisions, "spot-bar", cutoff=datetime(2024, 1, 3, tzinfo=UTC)).next()


@pytest.mark.parametrize("paired", [False, True])
def test_archive_dispatch_and_storage_follow_descriptor(monkeypatch, tmp_path, paired):
    from dataclasses import replace

    import pyarrow as pa
    import pyarrow.parquet as pq

    from joseph_dal import schemas
    from joseph_dal.capability_ids import CRYPTO_PERPETUAL_FUNDING, CRYPTO_SPOT_TRADE
    from joseph_dal.row_provider import CapabilityReview, CryptoArchiveBinding
    from joseph_dal.verify import admit_receipt_file

    cap = "fixture-archive-events"
    original = schemas.capability_descriptor(
        CRYPTO_SPOT_TRADE if paired else CRYPTO_PERPETUAL_FUNDING
    )
    schema = replace(original.schema, capability_id=cap)
    renamed = replace(original, capability_id=cap, schema=schema)
    descriptors = schemas.default_capability_registry(declared={cap: renamed})
    monkeypatch.setattr(schemas, "_capability_registry", lambda: descriptors)
    registry = SchemaRegistry()
    registry.register(schema, review=CapabilityReview(cap, (), "fact", {"record": "archive"}))
    cell = CoverageCell(cap, CELL_A.day, CELL_A.symbol)
    row = {"day": cell.day, "symbol": cell.symbol, "record": "example"}

    def fetch(cells):
        assert not paired, "paired acquisition called the single-source transport"
        return [row]

    spec = RowProviderSpec(
        "fixture",
        cap,
        schema.fields,
        (),
        lambda item: cell,
        fetch,
        archive_binding=CryptoArchiveBinding("fixture", cap, lambda item: "fixture.zip"),
    )
    if paired:
        spec = replace(spec, pair_source_identity="fixture@1", fetch_pair=lambda *args: ([], []))
    provider = register_row_provider(spec, registry=registry).provider()
    assert provider.single_revision
    if paired:
        with pytest.raises(RowProviderError, match="explicit paired dispatch"):
            list(provider.acquire(frozenset({cell}), target_dir=tmp_path))
        return
    (root,) = provider.acquire(frozenset({cell}), target_dir=tmp_path)
    revision = admit_receipt_file(root, "receipt.json")
    assert revision.read_bytes("boundary.txt") == date.max.isoformat().encode()
    (path,) = (root / "partitions").glob("*.parquet")
    assert pq.read_schema(path).field("record").type == pa.large_string()
    ((seen, _, payload),) = provider.iter_events(revision, cap)
    assert seen == cell and payload["record"] == "example"
    assert not revision._partition_rows


def test_snapshot_revision_rechecks_published_target_without_restaging(tmp_path, monkeypatch):
    from test_manifest_replay import _bundle, _lake_env, _request, _snap_role

    from joseph_dal import AdmissionError, admit_capabilities, lake_admission, publish

    # Exercise legacy publication reuse when no direct source proof can be retained.
    monkeypatch.setattr("joseph_dal.lake_snapshot._direct_eligible", lambda doc: False)
    monkeypatch.setenv("JOSEPH_DAL_FULL_VERIFICATION", "0")
    root, pin, cell, providers, pid, _, _ = _lake_env(tmp_path)
    cap = cell.capability_id
    ref = _bundle(tmp_path, {cap: _snap_role(root, pin, {cell})})
    request = _request(
        tmp_path, "repeat", {cap: {cell}}, {cap: [pid]}, providers, ref, read_policy="strict_local"
    )
    stages = []
    write = publish._write_receipt

    def measure(path, name, record):
        write(path, name, record)
        stages.append(sum(p.stat().st_size for p in path.rglob("*") if p.is_file()))

    monkeypatch.setattr(publish, "_write_receipt", measure)

    def read():
        result = admit_capabilities(request)
        assert result.provenance[cap]["lake_snapshot"] == pin
        (row,) = result.events(cap)
        assert row["close"] == 11.0
        return result.capability(cap).result.revisions[0].revision

    first = read()
    assert len(stages) == 1 and stages[0] > 0
    assert read().record == first.record
    assert len(stages) == 1
    first._root.rename(tmp_path / "removed")
    assert read().record == first.record
    assert stages == [stages[0]] * 2
    monkeypatch.setenv("JOSEPH_DAL_FULL_VERIFICATION", "1")
    assert read().record == first.record
    assert stages == [stages[0]] * 3
    monkeypatch.setenv("JOSEPH_DAL_FULL_VERIFICATION", "0")

    decode = lake_admission._decode_scoped

    def changed(*args):
        for key, stamp, row in decode(*args):
            yield key, stamp, row | {"close": 99.0}

    monkeypatch.setattr(lake_admission, "_decode_scoped", changed)
    with pytest.raises(AdmissionError, match="decoded revisions"):
        read()
    assert len(stages) == 3


@pytest.mark.parametrize(
    "damage", ["schema_version", "revision_id", "window", "data", "missing_receipt"]
)
def test_snapshot_revision_rejects_changed_winner(tmp_path, monkeypatch, damage):
    from joseph_api import RevisionWindow
    from test_manifest_replay import _lake_env

    from joseph_dal import RevisionVerificationError
    from joseph_dal.schemas import default_registry
    from joseph_dal.verify import admit_receipt_file

    monkeypatch.setenv("JOSEPH_DAL_FULL_VERIFICATION", "0")
    _, _, cell, providers, pid, _, _ = _lake_env(tmp_path)
    calls = spy_on_publication(monkeypatch)

    def acquire_snapshot():
        provider = providers[pid].activate("local_first")
        return next(provider.acquire(frozenset({cell}), target_dir=tmp_path))

    dest = acquire_snapshot()
    receipt = dest / "receipt.json"
    if damage == "data":
        next(dest.rglob("*.parquet")).write_bytes(b"broken")
    elif damage == "missing_receipt":
        receipt.unlink()
    else:
        record = admit_receipt_file(dest, "receipt.json").record
        # The content digest does not bind the window.
        value = RevisionWindow(start=cell.day, end=cell.day) if damage == "window" else "wrong"
        receipt.write_text(record.model_copy(update={damage: value}).to_json())
    before = {p: p.read_bytes() for p in dest.rglob("*") if p.is_file()}
    with pytest.raises(RevisionVerificationError):
        acquire_snapshot()
    assert before == {p: p.read_bytes() for p in dest.rglob("*") if p.is_file()}
    assert len(calls) == 1

    # A new registration cannot learn the expected record from the existing target.
    providers[pid] = register_row_provider(
        providers[pid].provider.row_spec, registry=default_registry()
    )
    with pytest.raises(RevisionVerificationError):
        acquire_snapshot()
    assert len(calls) == 2


def test_snapshot_revision_keeps_personal_proofs_separate(tmp_path, monkeypatch):
    from test_manifest_replay import _lake_env

    from joseph_dal.verify_cache import personal_replay

    monkeypatch.setenv("JOSEPH_DAL_FULL_VERIFICATION", "0")
    monkeypatch.setenv("JOSEPH_DAL_PERSONAL_RESEARCH", "1")
    _, _, cell, providers, pid, _, _ = _lake_env(tmp_path)
    calls = spy_on_publication(monkeypatch)
    provider = providers[pid].activate("local_first")
    for digest in ("a" * 64, "a" * 64, "b" * 64, None):
        with personal_replay(digest):
            (dest,) = provider.acquire(frozenset({cell}), target_dir=tmp_path)
            assert dest.is_dir()
    assert len(calls) == 3


def test_pinned_calendar_months_preserve_empty_cells_and_identity(tmp_path, monkeypatch):
    from dataclasses import replace

    from test_export import calendar_provider
    from test_lake_snapshot import D, E

    from joseph_dal.lake_admission import LakeRows
    from joseph_dal.row_provider import RowFetchResult
    from joseph_dal.schemas import default_registry
    from joseph_dal.verify import admit_receipt_file

    cap = "trading-calendar"
    jan, feb, mar, blank = (
        CoverageCell(cap, day, None)
        for day in (D, E, E.replace(month=3), E.replace(month=3, day=2))
    )
    cells = frozenset({jan, feb, mar, blank})

    def row(cell, hour):
        stamp = f"2025-01-01T{hour:02}:00:00Z"
        return {
            "day": str(cell.day),
            "symbol": None,
            "is_trading": True,
            "timestamp": stamp,
            "known_at": stamp,
        }

    calls = []
    rows = [row(mar, 1), row(jan, 3), row(jan, 0)]
    empty = {feb, blank}

    def fetch(demand):
        calls.append(demand)
        return RowFetchResult(rows, covered_empty=frozenset(empty))

    monkeypatch.setattr(LakeRows, "__call__", lambda self, demand: fetch(demand))
    spec = replace(
        calendar_provider().registration.provider.row_spec,
        evidence_type="snapshot",
        transports=("file",),
        fetch=LakeRows(tmp_path, "a" * 64),
    )

    def provider(spec):
        return register_row_provider(spec, registry=default_registry(), week=lambda: D).provider()

    pinned = provider(spec)
    ordinary = provider(replace(spec, fetch=fetch))

    def acquire(source=pinned):
        return list(source.acquire(cells, target_dir=tmp_path))

    left, right = acquire()
    assert calls == [cells]
    for path, scope, blanks, count in (
        (left, {jan, feb}, {feb}, 2),
        (right, {mar, blank}, {blank}, 1),
    ):
        revision = admit_receipt_file(path, "receipt.json")
        assert set(pinned.coverage(revision).cells) == scope
        assert pinned.covered_empty(revision) == blanks
        assert len(list(pinned.iter_events(revision, cap))) == count
    with pytest.raises(RowProviderError, match="row timestamps overlap partition order"):
        acquire(ordinary)

    # Even with reverse fetch order, an equal boundary keeps the original destination.
    rows[0] = row(mar, 3)
    (unsplit,) = acquire()
    assert acquire(ordinary) == [unsplit]
    rows[0]["timestamp"] = "2025-01-01"
    with pytest.raises(RowProviderError, match="timezone-aware"):
        acquire()
    empty.add(mar)
    with pytest.raises(RowProviderError, match="invalid covered empty"):
        acquire()
    rows.clear()
    empty.add(jan)
    (all_empty,) = acquire()
    assert pinned.covered_empty(admit_receipt_file(all_empty, "receipt.json")) == cells
    empty.clear()
    assert acquire() == []


def test_other_lake_rows_still_reject_month_overlap(tmp_path, monkeypatch):
    from joseph_dal.lake_admission import LakeRows

    cells = frozenset({CELL_A, CoverageCell("spot-bar", date(2024, 2, 1), "AAA")})

    def fetch(self, demand):
        rows = rows_for(demand)
        for row, stamp in zip(rows, ("2024-03-02", "2024-03-01"), strict=True):
            row["timestamp"] = stamp + "T00:00:00Z"
        return rows

    monkeypatch.setattr(LakeRows, "__call__", fetch)
    spec, _ = make_spec(
        fetch=LakeRows(tmp_path, "a" * 64), evidence_type="snapshot", transports=("file",)
    )
    with pytest.raises(RowProviderError, match="row timestamps overlap partition order"):
        provider = register_row_provider(spec, registry=registry()).provider()
        list(provider.acquire(cells, target_dir=tmp_path))
