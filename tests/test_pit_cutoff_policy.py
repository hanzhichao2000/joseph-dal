from datetime import UTC, datetime, timedelta

import pytest

from joseph_dal.row_provider import _schema_clocked_fields

STAMP = datetime(2025, 1, 2, 10, tzinfo=UTC)


@pytest.mark.parametrize(
    ("capability", "field", "extra"),
    [
        ("future-bar", "close", {}),
        ("future-contract-catalog", "product", {}),
        ("execution-terms", "effective_from", {}),
        ("spot-bar-minute", "close", {"asset_type": "INDEX"}),
    ],
)
def test_schema_clock_requires_field_evidence_and_honors_cutoff(capability, field, extra):
    row = {field: 1, **extra}
    with pytest.raises(ValueError, match="explicit"):
        _schema_clocked_fields(capability, row, STAMP)
    row["field_known_at"] = {field: STAMP + timedelta(seconds=1)}
    with pytest.raises(ValueError, match="unavailable"):
        _schema_clocked_fields(capability, row, STAMP)
    row["field_known_at"] = {field: STAMP}
    _schema_clocked_fields(capability, row, STAMP)


@pytest.mark.parametrize("mode", ["fixed", "memory"])
@pytest.mark.parametrize("clock", ["missing", "late", "all_late", "valid"])
def test_future_bar_cutoff_is_enforced_by_admission_and_reads(tmp_path, mode, clock):
    from test_capability_admission import _event_revision, _file_provider, _request

    from joseph_dal import (
        AdmissionContext,
        AdmissionError,
        ContractBinding,
        CoverageCell,
        admit_capabilities,
    )
    from joseph_dal.row_provider import RowProviderSpec
    from joseph_dal.row_registration import register_row_provider
    from joseph_dal.schemas import default_registry

    cap = "future-bar"
    day = STAMP.date()
    cell = CoverageCell(cap, day, "CFFEX.IF2502")
    # Event is available at noon; the actual decision cutoff is 10:00.
    event_stamp = STAMP + timedelta(hours=2) if clock in ("late", "all_late") else STAMP
    row = {"day": day.isoformat(), "symbol": cell.symbol, "close": 3.0}
    if clock != "missing":
        row["field_known_at"] = {"close": (event_stamp if clock == "late" else STAMP).isoformat()}
    if mode == "fixed":
        event = (cell, event_stamp if clock == "all_late" else STAMP, row)
        reg = _file_provider("pit", cap, [event])
        revision = tmp_path / "revision"
        _event_revision(revision, cap, [event])
        pins = {cap: [revision]}
    else:
        row |= {"timestamp": event_stamp}
        if clock != "missing":
            row["known_at"] = STAMP
        spec = RowProviderSpec(
            "pit", cap, ("close",), (), lambda row: cell, lambda cells: [row], cache_default=False
        )
        reg = register_row_provider(spec, registry=default_registry())
        pins = {}
    request = _request(
        tmp_path / "work",
        {cap: {cell}},
        {cap: ["pit"]},
        {"pit": reg},
        revisions=pins,
        context=AdmissionContext(
            instrument_kind="futures",
            cutoff=STAMP,
            contract_binding=ContractBinding({("CFFEX.IF", day): (cell.symbol,)}),
        ),
    )
    if clock == "valid":
        result = admit_capabilities(request)
        assert cell in result.capability(cap).scope
        assert len(list(result.events(cap, cutoff=STAMP))) == 1
    else:
        with pytest.raises(
            (AdmissionError, ValueError), match="explicit|unavailable|no row available"
        ):
            admit_capabilities(request)


def test_index_context_without_row_asset_type_requires_clock():
    row = {"close": 3.0}
    with pytest.raises(ValueError, match="explicit"):
        _schema_clocked_fields("spot-bar-minute", row, STAMP, index_context=True)
    row["known_at"] = STAMP
    _schema_clocked_fields("spot-bar-minute", row, STAMP, index_context=True)


@pytest.mark.parametrize("clock", ["missing", "late", "valid"])
def test_index_context_enforces_clock_without_row_asset_type(tmp_path, clock):
    from test_capability_admission import (
        _authority_revision,
        _event_revision,
        _file_provider,
        _request,
    )

    from joseph_dal import (
        AdmissionContext,
        AdmissionError,
        AuthorityContext,
        CoverageCell,
        admit_capabilities,
    )
    from joseph_dal.verify import admit_receipt_file

    cap = "spot-bar-minute"
    cell = CoverageCell(cap, STAMP.date(), "IDX", 5)
    row = {"day": STAMP.date().isoformat(), "symbol": "IDX", "close": 2.0}
    if clock != "missing":
        row["known_at"] = (STAMP if clock == "valid" else STAMP + timedelta(hours=1)).isoformat()
    event = (cell, STAMP, row)
    reg = _file_provider("idx", cap, [event])
    root = tmp_path / "revision"
    record = _event_revision(root, cap, [event])
    authority_root = tmp_path / "authority"
    authority_record = _authority_revision(authority_root, [record])
    authority = AuthorityContext(
        admit_receipt_file(authority_root, "receipt.json", authority_record), pinned=True
    )
    request = _request(
        tmp_path / "work",
        {cap: {cell}},
        {cap: ["idx"]},
        {"idx": reg},
        revisions={cap: [root]},
        authority=authority,
        context=AdmissionContext(
            instrument_kind="index", authority_binding="standalone", cutoff=STAMP
        ),
    )
    if clock == "valid":
        assert cell in admit_capabilities(request).capability(cap).scope
    else:
        with pytest.raises(AdmissionError, match="point-in-time validation failed"):
            admit_capabilities(request)


@pytest.mark.parametrize("mode", ["fixed", "memory"])
def test_all_late_rows_rejected_when_cutoff_is_given_at_read(tmp_path, mode):
    from test_capability_admission import _event_revision, _file_provider, _request

    from joseph_dal import AdmissionContext, ContractBinding, CoverageCell, admit_capabilities
    from joseph_dal.row_provider import RowProviderSpec
    from joseph_dal.row_registration import register_row_provider
    from joseph_dal.schemas import default_registry

    cap = "future-bar"
    cell = CoverageCell(cap, STAMP.date(), "CFFEX.IF2502")
    late = STAMP + timedelta(hours=2)
    row = {
        "day": STAMP.date().isoformat(),
        "symbol": cell.symbol,
        "close": 3.0,
        "known_at": STAMP.isoformat(),
    }
    if mode == "fixed":
        event = (cell, late, row)
        reg = _file_provider("pit", cap, [event])
        root = tmp_path / "revision"
        _event_revision(root, cap, [event])
        pins = {cap: [root]}
    else:
        row["timestamp"] = late
        spec = RowProviderSpec(
            "pit", cap, ("close",), (), lambda row: cell, lambda cells: [row], cache_default=False
        )
        reg = register_row_provider(spec, registry=default_registry())
        pins = {}
    request = _request(
        tmp_path / "work",
        {cap: {cell}},
        {cap: ["pit"]},
        {"pit": reg},
        revisions=pins,
        context=AdmissionContext(
            instrument_kind="futures",
            contract_binding=ContractBinding({("CFFEX.IF", STAMP.date()): (cell.symbol,)}),
        ),
    )
    result = admit_capabilities(request)
    assert len(list(result.events(cap))) == 1
    with pytest.raises(ValueError, match="no row available by cutoff"):
        list(result.events(cap, cutoff=STAMP))
    with pytest.raises(ValueError, match="no row available by cutoff"):
        result.stream(cap, cutoff=STAMP)


@pytest.mark.parametrize("bad_clock", ["missing", "late"])
def test_fixed_unrequested_contract_still_requires_valid_clock(tmp_path, bad_clock):
    from test_capability_admission import _event_revision, _file_provider, _request
    from test_futures_schema import terms_row

    from joseph_dal import (
        AdmissionContext,
        AdmissionError,
        ContractBinding,
        CoverageCell,
        admit_capabilities,
    )

    cap = "execution-terms"
    cell = CoverageCell(cap, STAMP.date(), None)
    first = terms_row() | {
        "symbol": "CFFEX.IF2502",
        "timestamp": STAMP.isoformat(),
        "known_at": STAMP.isoformat(),
    }
    second = first | {"symbol": "CFFEX.IC2502"}
    if bad_clock == "missing":
        second.pop("known_at")
    else:
        second["known_at"] = (STAMP + timedelta(hours=1)).isoformat()
    events = [(cell, STAMP, first), (cell, STAMP, second)]
    reg = _file_provider("pit", cap, events)
    root = tmp_path / "revision"
    _event_revision(root, cap, events)
    request = _request(
        tmp_path / "work",
        {cap: {cell}},
        {cap: ["pit"]},
        {"pit": reg},
        revisions={cap: [root]},
        context=AdmissionContext(
            instrument_kind="futures",
            cutoff=STAMP,
            contract_binding=ContractBinding({("CFFEX.IF", STAMP.date()): ("CFFEX.IF2502",)}),
        ),
    )
    with pytest.raises(AdmissionError, match="point-in-time validation failed"):
        admit_capabilities(request)
