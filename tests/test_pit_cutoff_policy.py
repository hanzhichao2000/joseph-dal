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


def _admitted_index_window(tmp_path, monkeypatch):
    import joseph_dal

    captured = []
    original = joseph_dal.admit_capabilities

    def capture(request):
        admitted = original(request)
        captured.append(admitted)
        return admitted

    with monkeypatch.context() as patch:
        patch.setattr(joseph_dal, "admit_capabilities", capture)
        test_index_context_enforces_clock_without_row_asset_type(tmp_path, "valid")
    return captured[0].window("spot-bar-minute")


def test_index_stream_prechecks_once_and_direct_iteration_prechecks(tmp_path, monkeypatch):
    from joseph_dal import streaming

    window = _admitted_index_window(tmp_path, monkeypatch)
    calls = []
    original = streaming._decode_scoped

    def counted(*args, **kwargs):
        calls.append(1)
        return original(*args, **kwargs)

    monkeypatch.setattr(streaming, "_decode_scoped", counted)
    stream = window.open_stream()
    assert len(calls) == 1
    assert stream.peek() == STAMP
    assert len(calls) == 2
    stream.close()
    calls.clear()
    assert len(list(window.iter_events())) == 1
    assert len(calls) == 2


def test_index_stream_rechecks_changed_file_at_first_read(tmp_path, monkeypatch):
    window = _admitted_index_window(tmp_path, monkeypatch)
    stream = window.open_stream()
    (tmp_path / "revision" / "data").write_text("changed")
    from joseph_dal.exceptions import DalHostError

    with pytest.raises(DalHostError, match="failed revision decoding") as error:
        stream.peek()
    assert type(error.value) is DalHostError
    assert str(error.value) == "provider 'idx' failed revision decoding (RevisionVerificationError)"
    stream.close()


def test_index_stream_checks_earlier_cutoff_at_open(tmp_path, monkeypatch):
    window = _admitted_index_window(tmp_path, monkeypatch)
    with pytest.raises(ValueError, match="unavailable|no row available"):
        window.open_stream(cutoff=STAMP - timedelta(seconds=1))
    with pytest.raises(ValueError, match="unavailable|no row available"):
        list(window.iter_events(cutoff=STAMP - timedelta(seconds=1)))


def test_index_stream_uses_binding_at_first_read(tmp_path, monkeypatch):
    from joseph_dal import streaming

    window = _admitted_index_window(tmp_path, monkeypatch)
    stream = window.open_stream()

    class EmptyBinding:
        def for_cell(self, cell):
            return ()

    monkeypatch.setattr(streaming, "current_contract_binding", lambda: EmptyBinding())
    assert stream.peek() is None
    stream.close()


def test_index_stream_checks_field_clock_and_closes_on_read_error(tmp_path, monkeypatch):
    from joseph_dal import streaming

    window = _admitted_index_window(tmp_path, monkeypatch)
    original = streaming._decode_scoped
    stream = window.open_stream()
    closed = []

    def bad_clock(*args, **kwargs):
        try:
            for cell, stamp, row in original(*args, **kwargs):
                yield cell, stamp, {k: v for k, v in row.items() if k != "known_at"}
        finally:
            closed.append(True)

    monkeypatch.setattr(streaming, "_decode_scoped", bad_clock)
    with pytest.raises(ValueError, match="explicit"):
        stream.peek()
    assert closed == [True]
    stream.close()


def test_index_all_late_is_rejected_at_open(tmp_path, monkeypatch):
    from joseph_dal import streaming

    window = _admitted_index_window(tmp_path, monkeypatch)
    original = streaming._decode_scoped

    def late(*args, **kwargs):
        for cell, stamp, row in original(*args, **kwargs):
            yield cell, stamp + timedelta(hours=1), row

    monkeypatch.setattr(streaming, "_decode_scoped", late)
    with pytest.raises(ValueError, match="no row available"):
        window.open_stream()
    with pytest.raises(ValueError, match="no row available"):
        list(window.iter_events())


def test_index_stream_rechecks_if_binding_changes_before_first_read(tmp_path, monkeypatch):
    from joseph_dal import ContractBinding, streaming
    from joseph_dal.contract_binding import contract_binding_scope, current_contract_binding

    window = _admitted_index_window(tmp_path, monkeypatch)
    original = streaming._decode_scoped
    binding = ContractBinding(by_day={STAMP.date(): ()})
    calls = []

    def dependent(*args, **kwargs):
        calls.append(current_contract_binding())
        for cell, stamp, row in original(*args, **kwargs):
            if current_contract_binding() is binding:
                stamp += timedelta(hours=1)
            yield cell, stamp, row

    monkeypatch.setattr(streaming, "_decode_scoped", dependent)
    stream = window.open_stream()
    with contract_binding_scope(binding), pytest.raises(ValueError, match="no row available"):
        stream.peek()
    assert calls == [None, binding]
    stream.close()


def test_index_stream_later_verification_failure_is_not_rechecked(tmp_path, monkeypatch):
    from joseph_dal import manifest_replay
    from joseph_dal.exceptions import RevisionVerificationError

    window = _admitted_index_window(tmp_path, monkeypatch)
    stream = window.open_stream()
    closed = []

    class FailingStream:
        def __init__(self):
            self.first = True

        def peek(self):
            if self.first:
                return STAMP
            raise RevisionVerificationError("later")

        def next(self):
            self.first = False
            return {"close": 2.0, "known_at": STAMP.isoformat()}

        def close(self):
            closed.append(True)

    monkeypatch.setattr(manifest_replay, "window_stream_for", lambda *args: FailingStream())
    assert stream.next()["close"] == 2.0
    with pytest.raises(RevisionVerificationError, match="later"):
        stream.peek()
    assert closed == [True]
    stream.close()
