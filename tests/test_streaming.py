import hashlib
from datetime import UTC, date, datetime
from pathlib import Path

import pytest
from joseph_api import RevisionFile, RevisionRecord

from joseph_dal import RevisionVerificationError, admit_revision
from joseph_dal.coverage import CoverageCell
from joseph_dal.streaming import ScopedRevision, open_stream

CELL = CoverageCell("bars", date(2024, 1, 2), "A")
OTHER = CoverageCell("bars", date(2024, 1, 2), "B")
T1 = datetime(2024, 1, 2, 1, tzinfo=UTC)
T2 = datetime(2024, 1, 2, 2, tzinfo=UTC)


@pytest.fixture
def admitted(tmp_path):
    def make(capability="bars"):
        root = tmp_path / str(len(list(tmp_path.iterdir())))
        root.mkdir()
        data = b"fixture"
        (root / "data").write_bytes(data)
        (root / "other").mkdir()
        (root / "other" / "data").write_bytes(data)
        files = tuple(
            RevisionFile(path=path, size=len(data), digest=hashlib.sha256(data).hexdigest())
            for path in ("data", "other/data")
        )
        record = RevisionRecord(
            capability_id=capability,
            schema_version="1",
            source="source",
            revision_id=root.name,
            content_digest=RevisionRecord.compute_content_digest(capability, "1", "source", files),
            files=files,
        )
        return admit_revision(root, record.to_json(), record)

    return make


class Provider:
    def __init__(self, rows=()):
        self.rows = iter(rows)
        self.calls = 0

    def iter_events(self, revision, capability):
        self.calls += 1
        return iter(next(self.rows))


def test_scope_order_peek_and_exhaustion(admitted):
    provider = Provider(
        [[(OTHER, T2, "excluded"), (CELL, T1, "first")], [(CELL, T1, "equal"), (CELL, T2, "last")]]
    )
    cursor = open_stream(
        [
            ScopedRevision(admitted(), frozenset({CELL})),
            ScopedRevision(admitted(), frozenset({CELL})),
        ],
        "bars",
        provider,
    )
    assert cursor.peek() == cursor.peek() == T1
    assert cursor.next() == "first"
    assert cursor.next() == "equal"
    assert cursor.next() == "last"
    assert cursor.peek() is None and cursor.peek() is None
    for _ in range(2):
        with pytest.raises(StopIteration):
            cursor.next()


def test_decrease_fails_without_retracting_earlier_event(admitted):
    provider = Provider([[(CELL, T2, "delivered")], [(CELL, T1, "invalid")]])
    cursor = open_stream(
        [
            ScopedRevision(admitted(), frozenset({CELL})),
            ScopedRevision(admitted(), frozenset({CELL})),
        ],
        "bars",
        provider,
    )
    assert cursor.next() == "delivered"
    with pytest.raises(ValueError, match="decreas"):
        cursor.peek()
    with pytest.raises(ValueError, match="decreas"):
        cursor.next()


def test_close_closes_active_iterator_and_does_not_complete(admitted):
    closed = []

    def rows():
        try:
            yield CELL, T1, "one"
            yield CELL, T2, "two"
        finally:
            closed.append(True)

    cursor = open_stream(
        [ScopedRevision(admitted(), frozenset({CELL}))], "bars", Provider([rows()])
    )
    assert cursor.peek() == T1
    cursor.close()
    assert closed == [True]
    with pytest.raises(ValueError, match="closed"):
        cursor.peek()


def test_provider_error_and_invalid_time_propagate(admitted):
    class FailingProvider:
        def iter_events(self, revision, capability):
            raise ValueError("incompatible")

    cursor = open_stream([ScopedRevision(admitted(), frozenset({CELL}))], "bars", FailingProvider())
    with pytest.raises(ValueError, match="incompatible"):
        cursor.peek()
    cursor = open_stream(
        [ScopedRevision(admitted(), frozenset({CELL}))],
        "bars",
        Provider([[(CELL, datetime(2024, 1, 2), "bad")]]),
    )
    with pytest.raises(ValueError, match="UTC"):
        cursor.peek()


def test_scope_capability_mismatch_fails_before_decoder(admitted):
    provider = Provider()
    cursor = open_stream(
        [ScopedRevision(admitted(), frozenset({CoverageCell("other", None, None)}))],
        "bars",
        provider,
    )
    with pytest.raises(ValueError, match="capability"):
        cursor.peek()
    assert provider.calls == 0


def test_non_admitted_revision_rejected_before_decoder():
    provider = Provider([[]])
    cursor = open_stream([ScopedRevision([], frozenset({CELL}))], "bars", provider)
    with pytest.raises((TypeError, ValueError)):
        cursor.peek()
    assert provider.calls == 0


def test_revision_capability_mismatch_rejected_before_decoder(admitted):
    provider = Provider([[]])
    cursor = open_stream([ScopedRevision(admitted("other"), frozenset({CELL}))], "bars", provider)
    with pytest.raises(ValueError, match="capability"):
        cursor.peek()
    assert provider.calls == 0


@pytest.mark.parametrize("change", ["contents", "missing", "replacement", "symlink"])
def test_modified_admitted_file_rejected_before_decoder(admitted, tmp_path: Path, change):
    revision = admitted()
    # The decoder never requests this path. A scoped read still verifies it.
    target = tmp_path / "0" / "other" / "data"
    if change == "contents":
        target.write_bytes(b"changed")
    elif change == "missing":
        target.unlink()
    elif change == "replacement":
        replacement = target.with_name("replacement")
        replacement.write_bytes(target.read_bytes())
        replacement.replace(target)
    else:
        directory = target.parent
        moved = directory.with_name("moved")
        directory.rename(moved)
        directory.symlink_to(moved, target_is_directory=True)

    provider = Provider([[]])
    cursor = open_stream([ScopedRevision(revision, frozenset({CELL}))], "bars", provider)
    with pytest.raises(RevisionVerificationError):
        cursor.peek()
    assert provider.calls == 0


@pytest.mark.parametrize("bound", [True, False])
def test_stream_prefers_scoped_decoder_and_still_filters_output(admitted, bound):
    revision = admitted()
    scope = frozenset({CELL})
    calls = []

    class ScopedProvider(Provider):
        def iter_events_scoped(self, revision, capability, *, cells):
            calls.append((revision, capability, cells))
            yield OTHER, T1, "excluded"
            yield CELL, T2, "included"

    provider = ScopedProvider()
    cursor = open_stream(
        (ScopedRevision(revision, scope, provider if bound else None),),
        "bars",
        None if bound else provider,
    )
    assert cursor.peek() == cursor.peek() == T2
    assert cursor.next() == "included"
    assert cursor.peek() is None
    assert calls == [(revision, "bars", scope)]
    assert calls[0][2] is scope
    assert provider.calls == 0


def test_empty_scope_is_eof_without_decoding(admitted):
    provider = Provider()
    cursor = open_stream((ScopedRevision(admitted(), frozenset()),), "bars", provider)
    assert cursor.peek() is None
    with pytest.raises(StopIteration):
        cursor.next()
    assert provider.calls == 0


def test_scoped_decoder_type_error_is_sticky_and_does_not_fall_back(admitted):
    expected = TypeError("decoder failed")

    class ScopedProvider(Provider):
        def iter_events_scoped(self, revision, capability, *, cells):
            raise expected

    provider = ScopedProvider([[]])
    cursor = open_stream((ScopedRevision(admitted(), frozenset({CELL})),), "bars", provider)
    for read in (cursor.peek, cursor.next):
        with pytest.raises(TypeError) as error:
            read()
        assert error.value is expected
    assert provider.calls == 0
    cursor.close()
    cursor.close()
    with pytest.raises(ValueError, match="closed"):
        cursor.peek()


def test_single_stream_inversion_rejected(admitted):
    provider = Provider([[(CELL, T2, "first"), (CELL, T1, "backwards")]])
    cursor = open_stream([ScopedRevision(admitted(), frozenset({CELL}))], "bars", provider)
    assert cursor.next() == "first"
    with pytest.raises(ValueError, match="decreas"):
        cursor.peek()
    with pytest.raises(ValueError, match="decreas"):
        cursor.next()


def test_inner_stream_inversion_rejected_in_merged_streams(admitted):
    day_a = CoverageCell("bars", date(2024, 1, 2), "A")
    day_b = CoverageCell("bars", date(2024, 1, 3), "B")
    early = datetime(2024, 1, 2, 1, tzinfo=UTC)
    late = datetime(2024, 1, 3, 1, tzinfo=UTC)
    from datetime import timedelta

    early2 = early + timedelta(minutes=5)
    # Two disjoint scopes with overlapping windows (both days 2..3 covered across revisions).
    r1 = admitted()
    r2 = admitted()
    scope1 = frozenset({day_a, day_b})
    scope2 = frozenset(
        {
            CoverageCell("bars", date(2024, 1, 2), "B"),
            CoverageCell("bars", date(2024, 1, 3), "A"),
        }
    )
    # Provider yields an inversion inside the first stream while second stream overlaps in time.
    rows1 = [(day_b, late, "r1-late"), (day_a, early, "r1-early-backwards")]
    rows2 = [
        (CoverageCell("bars", date(2024, 1, 2), "B"), early2, "r2-a"),
        (CoverageCell("bars", date(2024, 1, 3), "A"), late, "r2-b"),
    ]

    class TwoProv(Provider):
        def __init__(self):
            super().__init__()
            self.count = 0

        def iter_events(self, revision, capability):
            self.count += 1
            return iter(rows1 if self.count == 1 else rows2)

    cursor = open_stream(
        [ScopedRevision(r1, scope1), ScopedRevision(r2, scope2)], "bars", TwoProv()
    )
    with pytest.raises(ValueError, match="decreas"):
        while cursor.peek() is not None:
            cursor.next()
    cursor.close()
