from datetime import UTC, date, datetime, timedelta

import pytest

from joseph_dal.coverage import CoverageCell
from joseph_dal.preflight import SourceSpec, preflight
from joseph_dal.row_provider import RowProviderError, RowProviderSpec
from joseph_dal.row_registration import register_row_provider
from joseph_dal.schemas import default_registry
from joseph_dal.streaming import open_stream

DAY = date(2024, 1, 2)
CLOCK = datetime(2024, 1, 2, 15, tzinfo=UTC)
CELL = CoverageCell("corporate-action", DAY, "X")


def event(event_id, **changes):
    return {
        "day": DAY.isoformat(),
        "symbol": "X",
        "event_id": event_id,
        "event_type": "dividend",
        "publication_date": DAY.isoformat(),
        "cash_dividend": 1.0,
        "timestamp": CLOCK,
        "known_at": CLOCK,
        **changes,
    }


def spec(rows):
    return RowProviderSpec(
        "fixture",
        "corporate-action",
        ("event_id", "event_type", "publication_date", "cash_dividend"),
        ("event_type", "publication_date", "cash_dividend"),
        lambda row: CoverageCell("corporate-action", date.fromisoformat(row["day"]), row["symbol"]),
        lambda cells: rows,
    )


def test_events_are_separate_multiple_and_cutoff_scoped(tmp_path):
    provider = register_row_provider(
        spec([event("one"), event("two")]), registry=default_registry()
    ).provider
    (root,) = provider().acquire(frozenset({CELL}), target_dir=tmp_path)
    result = preflight({CELL}, SourceSpec(provider, revisions=(root,)), persist_manifest=False)
    with pytest.raises(ValueError, match="cutoff"):
        open_stream(result.revisions, "corporate-action", provider)
    before = open_stream(
        result.revisions, "corporate-action", provider, cutoff=CLOCK - timedelta(microseconds=1)
    )
    assert before.peek() is None
    at = open_stream(result.revisions, "corporate-action", provider, cutoff=CLOCK)
    assert [at.next()["event_id"], at.next()["event_id"]] == ["one", "two"]
    assert at.peek() is None
    bar_cell = CoverageCell("spot-bar", DAY, "X")
    bar_spec = RowProviderSpec(
        "fixture-bar",
        "spot-bar",
        ("close",),
        ("close",),
        lambda row: bar_cell,
        lambda cells: [{"day": DAY.isoformat(), "symbol": "X", "close": 12.0, "known_at": CLOCK}],
    )
    bar_provider = register_row_provider(bar_spec, registry=default_registry()).provider
    (bar_root,) = bar_provider().acquire(frozenset({bar_cell}), target_dir=tmp_path)
    bars = preflight(
        {bar_cell}, SourceSpec(bar_provider, revisions=(bar_root,)), persist_manifest=False
    )
    bar_stream = open_stream(bars.revisions, "spot-bar", bar_provider)
    assert bar_stream.next()["close"] == 12.0
    assert bar_stream.peek() is None
    with pytest.raises(ValueError, match="identity mismatch"):
        preflight(
            {CoverageCell("spot-bar", DAY, "X")},
            SourceSpec(provider, revisions=(root,)),
            persist_manifest=False,
        )


@pytest.mark.parametrize(
    "changes",
    [
        {"known_at": None},
        {"timestamp": None},
        {"timestamp": CLOCK - timedelta(seconds=1)},
        {"publication_date": "2024-01-03"},
        {"known_at": datetime(2024, 1, 2, 15)},
    ],
)
def test_event_without_trustworthy_clock_is_refused_before_publication(tmp_path, changes):
    provider = register_row_provider(
        spec([event("one", **changes)]), registry=default_registry()
    ).provider
    with pytest.raises(RowProviderError, match="publication_date|timestamp"):
        list(provider().acquire(frozenset({CELL}), target_dir=tmp_path))
    assert not list(tmp_path.iterdir())


def test_duplicate_event_identity_is_refused(tmp_path):
    provider = register_row_provider(
        spec([event("same"), event("same")]), registry=default_registry()
    ).provider
    with pytest.raises(RowProviderError, match="duplicate"):
        list(provider().acquire(frozenset({CELL}), target_dir=tmp_path))


def test_memory_path_fails_closed_without_cutoff_support():
    from joseph_dal.memory_batch import admit_memory
    from joseph_dal.row_registration import RowMemorySource

    row_spec = spec([event("one")])
    registration = register_row_provider(row_spec, registry=default_registry())
    source = RowMemorySource(row_spec, registration.capabilities["corporate-action"])
    with pytest.raises(ValueError, match="cutoff-aware"):
        admit_memory({CELL}, source)


def test_event_dates_are_normalized_on_published_read(tmp_path):
    fields = (
        "event_id",
        "event_type",
        "publication_date",
        "record_date",
        "ex_date",
        "payment_date",
    )
    row = event("one", record_date="2024-01-03", ex_date="2024-01-04", payment_date="2024-01-05")
    source = RowProviderSpec(
        "fixture-dates",
        "corporate-action",
        fields,
        fields[1:],
        lambda row: CELL,
        lambda cells: [row],
    )
    provider = register_row_provider(source, registry=default_registry()).provider
    (root,) = provider().acquire(frozenset({CELL}), target_dir=tmp_path)
    result = preflight({CELL}, SourceSpec(provider, revisions=(root,)), persist_manifest=False)
    actual = open_stream(result.revisions, "corporate-action", provider, cutoff=CLOCK).next()
    assert [
        actual[name] for name in ("publication_date", "record_date", "ex_date", "payment_date")
    ] == [date(2024, 1, 2), date(2024, 1, 3), date(2024, 1, 4), date(2024, 1, 5)]


def status_spec(rows):
    return RowProviderSpec(
        "status",
        "security-status",
        ("listing_date", "listed", "tradable"),
        (),
        lambda row: CoverageCell("security-status", DAY, row["symbol"]),
        lambda cells: rows,
    )


def status(**changes):
    return {
        "day": DAY.isoformat(),
        "symbol": "X",
        "listing_date": date(2024, 1, 3),
        "listed": False,
        "tradable": False,
        "known_at": CLOCK,
        "field_known_at": dict.fromkeys(("listing_date", "listed", "tradable"), CLOCK),
        **changes,
    }


def test_status_coverage_and_explicit_prelisting(tmp_path):
    cell = CoverageCell("security-status", DAY, "X")
    provider = register_row_provider(status_spec([status()]), registry=default_registry()).provider
    (root,) = provider().acquire(frozenset({cell}), target_dir=tmp_path)
    result = preflight({cell}, SourceSpec(provider, revisions=(root,)), persist_manifest=False)
    row = open_stream(result.revisions, "security-status", provider).next()
    assert row["listing_date"] == date(2024, 1, 3)
    assert row["listed"] is False and row["tradable"] is False
    missing = CoverageCell("security-status", DAY, "Y")
    with pytest.raises(ValueError):
        preflight({missing}, SourceSpec(provider, revisions=(root,)), persist_manifest=False)


@pytest.mark.parametrize(
    "changes",
    [
        {"listing_date": "2024-01-03"},
        {"listing_date": datetime(2024, 1, 3)},
        {"listed": 0},
        {"tradable": 0},
        {"listed": True},
        {"tradable": True},
    ],
)
def test_invalid_status_rejected(tmp_path, changes):
    cell = CoverageCell("security-status", DAY, "X")
    provider = register_row_provider(
        status_spec([status(**changes)]), registry=default_registry()
    ).provider
    with pytest.raises(RowProviderError):
        list(provider().acquire(frozenset({cell}), target_dir=tmp_path))


def test_duplicate_status_rejected(tmp_path):
    cell = CoverageCell("security-status", DAY, "X")
    provider = register_row_provider(
        status_spec([status(), status()]), registry=default_registry()
    ).provider
    with pytest.raises(RowProviderError, match="duplicate"):
        list(provider().acquire(frozenset({cell}), target_dir=tmp_path))


def test_status_cannot_declare_partial_schema():
    from dataclasses import replace

    with pytest.raises(RowProviderError, match="all security-status fields"):
        register_row_provider(
            replace(status_spec([]), fields=("listing_date", "listed")), registry=default_registry()
        )


def test_status_empty_coverage_is_not_a_status(tmp_path):
    from joseph_dal.row_provider import RowFetchResult

    cell = CoverageCell("security-status", DAY, "X")
    from dataclasses import replace

    source = replace(status_spec([]), fetch=lambda cells: RowFetchResult([], covered_empty={cell}))
    provider = register_row_provider(source, registry=default_registry()).provider
    with pytest.raises(RowProviderError, match="requires a row"):
        list(provider().acquire(frozenset({cell}), target_dir=tmp_path))


@pytest.mark.parametrize(
    ("kind", "cash", "currency", "ratio", "payment", "expected"),
    [
        ("dividend", 1.0, "CNY", None, None, ()),
        ("conversion", None, None, 1.1, None, ()),
        ("dividend", None, "CNY", None, None, ("cash_dividend",)),
        ("dividend", 1.0, None, None, None, ("currency",)),
        ("conversion", None, None, None, None, ("conversion_ratio",)),
        ("dividend", None, "CNY", 1.1, None, ("cash_dividend",)),
        ("conversion", 1.0, None, 1.1, None, ("currency",)),
        ("conversion", None, "CNY", 1.1, None, ("cash_dividend",)),
        ("conversion", None, None, 1.1, DAY, ("cash_dividend", "currency")),
        ("conversion", None, "CNY", 1.1, DAY, ("cash_dividend",)),
        ("conversion", 0.0, None, 1.1, None, ("currency",)),
        ("mixed", 1.0, "CNY", None, None, ("conversion_ratio",)),
        ("unknown", None, None, 1.1, None, ("cash_dividend", "currency")),
    ],
)
def test_action_required_fields_match_preflight(
    tmp_path, kind, cash, currency, ratio, payment, expected
):
    from joseph_dal.row_provider import missing_required_fields
    from joseph_dal.schemas import CORPORATE_ACTION

    fields = (
        "event_id",
        "event_type",
        "publication_date",
        "cash_dividend",
        "currency",
        "conversion_ratio",
        "payment_date",
    )
    row = event(
        "one",
        event_type=kind,
        cash_dividend=cash,
        currency=currency,
        conversion_ratio=ratio,
        payment_date=payment,
    )
    row["missing"] = [name for name in fields if row[name] is None]
    helper = missing_required_fields(CORPORATE_ACTION, row, fields)
    source = RowProviderSpec(
        "fixture-applicability",
        "corporate-action",
        fields,
        fields[1:],
        lambda row: CELL,
        lambda cells: [row],
    )
    provider = register_row_provider(source, registry=default_registry()).provider
    (root,) = provider().acquire(frozenset({CELL}), target_dir=tmp_path)
    result = preflight({CELL}, SourceSpec(provider, revisions=(root,)), persist_manifest=False)
    assert bool(result.gaps) == bool(expected)
    assert helper == expected
    entries = result.manifest["field_gaps"]
    assert {field for entry in entries for field in entry["missing_fields"]} == set(expected)


def test_action_required_fields_handle_null_nan_and_missing_diagnostics():
    from joseph_dal.row_provider import missing_required_fields
    from joseph_dal.schemas import CORPORATE_ACTION

    fields = ("cash_dividend", "currency", "conversion_ratio")
    dividend = {"event_type": "dividend", "cash_dividend": 1.0, "currency": "CNY"}
    assert missing_required_fields(CORPORATE_ACTION, dividend, fields) == ()
    assert missing_required_fields(
        CORPORATE_ACTION, {**dividend, "cash_dividend": float("nan")}, fields
    ) == ("cash_dividend",)
    assert missing_required_fields(
        CORPORATE_ACTION, {**dividend, "missing": ["cash_dividend", "conversion_ratio"]}, fields
    ) == ("cash_dividend",)
    assert (
        missing_required_fields(
            CORPORATE_ACTION, {**dividend, "currency": None}, ("cash_dividend", "conversion_ratio")
        )
        == ()
    )

    conversion = {"event_type": "conversion", "conversion_ratio": 1.1}
    assert missing_required_fields(
        CORPORATE_ACTION, {**conversion, "currency": "CNY", "missing": ["cash_dividend"]}, fields
    ) == ("cash_dividend",)
    assert (
        missing_required_fields(CORPORATE_ACTION, {**conversion, "currency": float("nan")}, fields)
        == ()
    )
    assert (
        missing_required_fields(
            CORPORATE_ACTION, {**conversion, "cash_dividend": float("nan")}, fields
        )
        == ()
    )
    assert missing_required_fields(
        CORPORATE_ACTION, {**conversion, "missing": ["conversion_ratio"]}, fields
    ) == ("conversion_ratio",)
    assert (
        missing_required_fields(
            CORPORATE_ACTION, {**dividend, "conversion_ratio": float("nan")}, fields
        )
        == ()
    )
    assert missing_required_fields(
        CORPORATE_ACTION, {**dividend, "missing": ["event_type"]}, fields
    ) == ("conversion_ratio",)
