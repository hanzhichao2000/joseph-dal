import json
from dataclasses import dataclass
from datetime import date

import pytest
from joseph_api import AuthDeclaration, AuthSource

from joseph_dal import discover_providers
from joseph_dal.coverage import CoverageCell
from joseph_dal.journal import RequestJournal


@dataclass(frozen=True)
class Cell:
    capability_id: str
    day: date | None
    symbol: str | None


def test_interrupted_asked_survives_reopen_without_replay(tmp_path):
    path = tmp_path / "events.jsonl"
    cell = Cell("prices", date(2024, 1, 2), "ABC")
    RequestJournal(path).asked("run", "request", [cell])
    events = RequestJournal(path).events()
    assert events == [
        {
            "type": "asked",
            "run_id": "run",
            "request_id": "request",
            "cells": [{"capability_id": "prices", "day": "2024-01-02", "symbol": "ABC"}],
        }
    ]
    assert RequestJournal(path).events() == events


@pytest.mark.parametrize(
    "covered,kind,missing",
    [([], "empty", ["A", "B"]), (["A"], "partial", ["B"]), (["A", "B"], "received", [])],
)
def test_outcomes_record_only_verified_cells_and_remaining_gaps(tmp_path, covered, kind, missing):
    cells = [Cell("prices", None, symbol) for symbol in ("A", "B")]
    journal = RequestJournal(tmp_path / "events")
    journal.asked("run", "req", cells)
    journal.outcome("run", "req", [cell for cell in cells if cell.symbol in covered])
    outcome = RequestJournal(tmp_path / "events").events()[-1]
    assert outcome["type"] == kind
    assert [cell["symbol"] for cell in outcome["observed_cells"]] == covered
    assert [cell["symbol"] for cell in outcome["missing_cells"]] == missing


def test_rejects_unasked_duplicate_outcomes_and_foreign_cells(tmp_path):
    journal = RequestJournal(tmp_path / "events")
    a, b = Cell("prices", None, "A"), Cell("prices", None, "B")
    with pytest.raises(ValueError):
        journal.outcome("run", "req", [a])
    journal.asked("run", "req", [a])
    with pytest.raises(ValueError):
        journal.asked("run", "req", [a])
    with pytest.raises(ValueError):
        journal.outcome("run", "req", [b])
    journal.outcome("run", "req", [])
    with pytest.raises(ValueError):
        journal.outcome("run", "req", [])
    assert len(journal.events()) == 2


@pytest.mark.parametrize(
    "records",
    [
        [{"type": "asked"}],
        [{"type": "asked", "run_id": "", "request_id": "q", "cells": []}],
        [
            {
                "type": "asked",
                "run_id": "r",
                "request_id": "q",
                "cells": [{"capability_id": "x", "day": "2024-02-30", "symbol": None}],
            }
        ],
        [
            {
                "type": "received",
                "run_id": "r",
                "request_id": "q",
                "observed_cells": [],
                "missing_cells": [],
            }
        ],
        [
            {
                "type": "asked",
                "run_id": "r",
                "request_id": "q",
                "cells": [{"capability_id": "x", "day": None, "symbol": None}],
            },
            {
                "type": "received",
                "run_id": "r",
                "request_id": "q",
                "observed_cells": [],
                "missing_cells": [],
            },
        ],
    ],
)
def test_malformed_complete_records_fail_closed(tmp_path, records):
    path = tmp_path / "events"
    path.write_text("".join(json.dumps(record) + "\n" for record in records))
    journal = RequestJournal(path)
    with pytest.raises(ValueError):
        journal.events()
    with pytest.raises(ValueError):
        journal.asked("another", "request", [Cell("x", None, None)])


@pytest.mark.parametrize(
    "outcome",
    [
        {"type": "empty", "observed_cells": [], "missing_cells": []},
        {"type": "partial", "observed_cells": ["a"], "missing_cells": ["a"]},
        {"type": "received", "observed_cells": ["b"], "missing_cells": []},
        {"type": "received", "observed_cells": ["a", "a"], "missing_cells": []},
        {"type": "partial", "observed_cells": ["a"], "missing_cells": []},
    ],
)
def test_outcome_must_exactly_partition_request_with_correct_type(tmp_path, outcome):
    cells = {symbol: {"capability_id": "x", "day": None, "symbol": symbol} for symbol in ("a", "b")}
    asked = {"type": "asked", "run_id": "r", "request_id": "q", "cells": [cells["a"]]}
    record = {"run_id": "r", "request_id": "q", **outcome}
    for field in ("observed_cells", "missing_cells"):
        record[field] = [cells[symbol] for symbol in record[field]]
    path = tmp_path / "events"
    path.write_text(json.dumps(asked) + "\n" + json.dumps(record) + "\n")
    with pytest.raises(ValueError):
        RequestJournal(path).events()


@pytest.mark.parametrize("duplicate", ["asked", "outcome"])
def test_duplicate_request_or_outcome_fails_closed(tmp_path, duplicate):
    path = tmp_path / "events"
    journal = RequestJournal(path)
    journal.asked("r", "q", [Cell("x", None, None)])
    if duplicate == "outcome":
        journal.outcome("r", "q", [])
    last = path.read_text().splitlines()[-1]
    with path.open("a") as file:
        file.write(last + "\n")
    with pytest.raises(ValueError):
        journal.events()


def test_duplicate_json_keys_fail_closed(tmp_path):
    path = tmp_path / "events"
    path.write_text(
        '{"type":"empty","type":"asked","run_id":"r","request_id":"q",'
        '"cells":[{"capability_id":"x","day":null,"symbol":null}]}\n'
    )
    with pytest.raises(ValueError):
        RequestJournal(path).events()


def test_carriage_return_between_valid_records_fails_closed(tmp_path):
    path = tmp_path / "events"
    first = b'{"type":"asked","run_id":"r","request_id":"q1","cells":[{"capability_id":"x","day":null,"symbol":null}]}'
    second = b'{"type":"asked","run_id":"r","request_id":"q2","cells":[{"capability_id":"x","day":null,"symbol":null}]}'
    payload = first + b"\r" + second + b"\n"
    path.write_bytes(payload)
    journal = RequestJournal(path)
    with pytest.raises(ValueError):
        journal.events()
    with pytest.raises(ValueError):
        journal.asked("r", "q3", [Cell("x", None, None)])
    assert path.read_bytes() == payload


def test_empty_journal_is_readable(tmp_path):
    path = tmp_path / "events"
    path.write_bytes(b"")
    assert RequestJournal(path).events() == []


def test_incomplete_tail_fails_closed(tmp_path):
    path = tmp_path / "events"
    RequestJournal(path).asked("run", "req", [Cell("calendar", None, None)])
    with path.open("ab") as file:
        file.write(b'{"type":')
    with pytest.raises(ValueError):
        RequestJournal(path).events()
    with pytest.raises(ValueError):
        RequestJournal(path).asked("run", "other", [Cell("calendar", None, None)])


def test_discovered_file_credentials_flow_to_request_journal(
    tmp_path, monkeypatch, fake_entry_points
):
    class Provider:
        auth = AuthDeclaration("example", ("username", "password"))
        provider_id = "example"
        transports = ("file",)
        replay_policy = "idempotent_refetch"
        capabilities = ()

        def __init__(self, credentials):
            self.credentials = credentials

        def export(self, capability, window, out_dir):
            raise NotImplementedError

        def locate(self, record, root):
            return root

    home, xdg = tmp_path / "home", tmp_path / "xdg"
    home.mkdir()
    credential_file = xdg / "joseph" / ".env"
    credential_file.parent.mkdir(parents=True)
    credential_file.write_text(
        "JOSEPH_EXAMPLE_USERNAME=synthetic-user-value\n"
        "JOSEPH_EXAMPLE_PASSWORD=synthetic-password-value\n"
    )
    credential_file.chmod(0o600)
    monkeypatch.setenv("HOME", str(home))
    monkeypatch.setenv("XDG_CONFIG_HOME", str(xdg))
    monkeypatch.delenv("JOSEPH_EXAMPLE_USERNAME", raising=False)
    monkeypatch.delenv("JOSEPH_EXAMPLE_PASSWORD", raising=False)
    fake_entry_points({"declared": Provider})
    credentials = discover_providers()["declared"].credentials
    path = tmp_path / "events"
    journal = RequestJournal(path)
    cells = [Cell("prices", None, "ABC")]
    journal.asked("run", "request", cells, auth_source=credentials.auth_source.as_dict())
    journal.outcome("run", "request", cells)
    events = RequestJournal(path).events()
    assert events[0]["auth_source"] == {
        "kind": "file",
        "path": str(credential_file),
        "keys_present": ["username", "password"],
    }
    assert events[1]["type"] == "received"
    assert "auth_source" not in events[1]
    assert "synthetic-user-value" not in path.read_text()
    assert "synthetic-password-value" not in path.read_text()


def test_asked_persists_the_auth_source_record(tmp_path):
    path = tmp_path / "events"
    journal = RequestJournal(path)
    journal.asked(
        "run",
        "request",
        [Cell("prices", None, "ABC")],
        auth_source={"kind": "file", "path": "/tmp/example.env", "keys_present": ("token",)},
    )
    events = journal.events()
    assert events[-1]["auth_source"] == {
        "kind": "file",
        "path": "/tmp/example.env",
        "keys_present": ["token"],
    }
    journal.outcome("run", "request", [Cell("prices", None, "ABC")])
    resolved = RequestJournal(path).events()
    assert resolved[-1]["type"] == "received"
    assert "auth_source" not in resolved[-1]
    assert RequestJournal(path).events() == resolved


def test_asked_without_auth_source_writes_no_auth_source_key(tmp_path):
    journal = RequestJournal(tmp_path / "events")
    journal.asked("run", "request", [Cell("x", None, None)])
    assert "auth_source" not in journal.events()[-1]


def test_auth_source_as_dict_from_a_resolved_set_round_trips(tmp_path):
    record = AuthSource(kind="explicit", path=None, keys_present=("token",)).as_dict()
    journal = RequestJournal(tmp_path / "events")
    journal.asked("run", "request", [Cell("x", None, None)], auth_source=record)
    assert journal.events() == [
        {
            "type": "asked",
            "run_id": "run",
            "request_id": "request",
            "cells": [{"capability_id": "x", "day": None, "symbol": None}],
            "auth_source": {"kind": "explicit", "path": None, "keys_present": ["token"]},
        }
    ]


@pytest.mark.parametrize(
    "auth_source",
    [
        "file",
        42,
        {"kind": "mystery", "path": None, "keys_present": []},
        {"kind": "legacy_file", "path": None, "keys_present": []},
        {"kind": 42, "path": None, "keys_present": []},
        {"kind": "file", "path": 7, "keys_present": []},
        {"kind": "file", "path": None, "keys_present": "token"},
        {"kind": "file", "path": None, "keys_present": [1]},
        {"kind": "file", "path": None, "keys_present": ["a", 2]},
        {"kind": "file", "path": None},
        {"kind": "file"},
        {"path": None, "keys_present": []},
        {"kind": "file", "path": None, "keys_present": [], "extra": True},
    ],
)
def test_asked_rejects_invalid_auth_source_without_appending(tmp_path, auth_source):
    path = tmp_path / "events"
    journal = RequestJournal(path)
    with pytest.raises(ValueError, match="invalid auth_source"):
        journal.asked("run", "request", [Cell("x", None, None)], auth_source=auth_source)
    assert RequestJournal(path).events() == []


ASKED = {
    "type": "asked",
    "run_id": "r",
    "request_id": "q",
    "cells": [{"capability_id": "x", "day": None, "symbol": None}],
}


@pytest.mark.parametrize(
    "auth_source",
    [
        {"kind": "mystery", "path": None, "keys_present": []},
        {"kind": "file", "path": 7, "keys_present": []},
        {"kind": "file", "path": None, "keys_present": [7]},
        {"kind": "file", "path": None, "keys_present": [], "extra": True},
        {"kind": "file", "path": None},
        None,
    ],
)
def test_reader_rejects_tampered_auth_source(tmp_path, auth_source):
    record = dict(ASKED)
    record["auth_source"] = auth_source
    path = tmp_path / "events"
    path.write_text(json.dumps(record) + "\n")
    with pytest.raises(ValueError):
        RequestJournal(path).events()
    with pytest.raises(ValueError):
        RequestJournal(path).asked("r", "q2", [Cell("x", None, None)])


def test_outcome_records_never_carry_auth_source(tmp_path):
    outcome = {
        "type": "empty",
        "run_id": "r",
        "request_id": "q",
        "observed_cells": [],
        "missing_cells": [],
        "auth_source": {"kind": "file", "path": None, "keys_present": []},
    }
    path = tmp_path / "events"
    path.write_text(json.dumps(ASKED) + "\n" + json.dumps(outcome) + "\n")
    with pytest.raises(ValueError):
        RequestJournal(path).events()


@pytest.mark.parametrize("capability", ["spot-bar-minute", "future-bar-minute", "index-bar-minute"])
@pytest.mark.parametrize("verified", [[], [5], [1, 5]])
def test_minute_journal_preserves_interval_identity(tmp_path, capability, verified):
    path = tmp_path / "events"
    cells = [CoverageCell(capability, date(2024, 1, 2), "ABC", n) for n in (1, 5)]
    RequestJournal(path).asked("run", "req", cells)
    with pytest.raises(ValueError, match="not requested"):
        RequestJournal(path).outcome(
            "run", "req", [CoverageCell(capability, cells[0].day, "ABC", 15)]
        )
    RequestJournal(path).outcome("run", "req", [c for c in cells if c.interval in verified])
    asked, outcome = RequestJournal(path).events()
    assert [c["interval"] for c in asked["cells"]] == [1, 5]
    assert [c["interval"] for c in outcome["observed_cells"]] == verified
    assert [c["interval"] for c in outcome["missing_cells"]] == [
        n for n in (1, 5) if n not in verified
    ]


def test_old_minute_journal_does_not_infer_interval(tmp_path):
    path = tmp_path / "events"
    cell = {"capability_id": "spot-bar-minute", "day": None, "symbol": "ABC"}
    old = {"type": "asked", "run_id": "run", "request_id": "req", "cells": [cell]}
    path.write_text(json.dumps(old) + "\n")
    journal = RequestJournal(path)
    assert journal.events() == [old]
    with pytest.raises(ValueError, match="not requested"):
        journal.outcome("run", "req", [CoverageCell("spot-bar-minute", None, "ABC", 5)])
    journal.outcome("run", "req", [])
    assert journal.events()[-1]["missing_cells"] == [cell]


@pytest.mark.parametrize(
    ("capability", "interval"),
    [("spot-bar-minute", n) for n in (True, False, 0, -1, 1.5, "5", None)] + [("spot-bar", 5)],
)
def test_journal_rejects_invalid_interval_on_write_and_read(tmp_path, capability, interval):
    from types import SimpleNamespace

    path = tmp_path / "events"
    journal = RequestJournal(path)
    cell = {"capability_id": capability, "day": None, "symbol": "ABC", "interval": interval}
    with pytest.raises(ValueError, match="interval"):
        journal.asked("run", "req", [SimpleNamespace(**cell)])
    record = {"type": "asked", "run_id": "run", "request_id": "req", "cells": [cell]}
    path.write_text(json.dumps(record) + "\n")
    with pytest.raises(ValueError, match="interval"):
        journal.events()


def test_file_lock_reports_contention_without_blocking(tmp_path):
    from joseph_dal._locks import LOCK_EX, LOCK_NB, LOCK_UN, flock

    path = tmp_path / "lock"
    with path.open("a+b") as first, path.open("a+b") as second:
        flock(first, LOCK_EX)
        with pytest.raises(BlockingIOError):
            flock(second, LOCK_EX | LOCK_NB)
        flock(first, LOCK_UN)
        flock(second, LOCK_EX | LOCK_NB)
        flock(second, LOCK_UN)
