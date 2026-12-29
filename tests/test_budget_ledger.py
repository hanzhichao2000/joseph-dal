from datetime import UTC, datetime, timedelta
from multiprocessing import get_context

import pytest

from joseph_dal.budget import Authorization, BudgetError, BudgetLedger


def authorization():
    return Authorization(
        "auth",
        datetime.now(UTC) + timedelta(days=1),
        datetime.now(UTC) - timedelta(days=1),
        {"source": ["scope"]},
        3,
        {"source": 3},
    )


def test_restart_and_unresolved_are_charged(tmp_path):
    auth = authorization()
    path = tmp_path / "budget"
    ledger = BudgetLedger.create(path, auth)
    ledger.reserve("one", "source", "scope")
    ledger.finish("one", "failed")
    ledger.reserve("two", "source", "scope")
    reopened = BudgetLedger(path, auth)
    reopened.reserve("three", "source", "scope")
    with pytest.raises(BudgetError):
        reopened.reserve("four", "source", "scope")
    assert reopened.summary()["pending"] == 2
    assert reopened.summary()["finished"] == 1


def _reserve(path, auth, attempt, queue):
    try:
        BudgetLedger(path, auth).reserve(attempt, "source", "scope")
        queue.put(True)
    except BudgetError:
        queue.put(False)


def test_last_slot_race(tmp_path):
    auth = authorization()
    path = tmp_path / "budget"
    ledger = BudgetLedger.create(path, auth)
    ledger.reserve("one", "source", "scope")
    ledger.reserve("two", "source", "scope")
    ctx = get_context("spawn")
    queue = ctx.Queue()
    processes = [ctx.Process(target=_reserve, args=(path, auth, str(i), queue)) for i in range(2)]
    for process in processes:
        process.start()
    for process in processes:
        process.join(10)
        assert process.exitcode == 0
    assert sorted([queue.get(timeout=2), queue.get(timeout=2)]) == [False, True]


def test_corrupt_or_changed_authorization_fails_closed(tmp_path):
    auth = authorization()
    path = tmp_path / "budget"
    ledger = BudgetLedger.create(path, auth)
    ledger.reserve("one", "source", "scope")
    with path.open("ab") as file:
        file.write(b"{")
    with pytest.raises(BudgetError):
        BudgetLedger(path, auth).reserve("two", "source", "scope")


def test_scope_limits_idempotence_and_authorization_identity(tmp_path):
    auth = Authorization(
        "auth",
        datetime.now(UTC) + timedelta(days=1),
        datetime.now(UTC) - timedelta(days=1),
        {"a": ["one"], "b": ["two"]},
        3,
        {"a": 1, "b": 2},
    )
    path = tmp_path / "budget"
    ledger = BudgetLedger.create(path, auth)
    ledger.reserve("a1", "a", "one")
    ledger.finish("a1", "failed")
    ledger.finish("a1", "failed")
    with pytest.raises(BudgetError):
        ledger.finish("a1", "ok")
    with pytest.raises(BudgetError):
        ledger.reserve("a2", "a", "one")
    with pytest.raises(BudgetError):
        ledger.reserve("b1", "b", "one")
    ledger.reserve("b1", "b", "two")
    with pytest.raises(BudgetError):
        ledger.reserve("b1", "b", "two")
    changed = Authorization(
        "auth", auth.expires_at, auth.valid_from, auth.scopes, 100, auth.source_limits
    )
    with pytest.raises(BudgetError):
        BudgetLedger(path, changed).reserve("b2", "b", "two")
    assert ledger.summary()["by_source"]["a"]["remaining"] == 0


def test_expired_missing_and_malformed_ledger_fail_closed(tmp_path):
    now = datetime.now(UTC)
    auth = Authorization(
        "expired",
        now - timedelta(seconds=1),
        now - timedelta(days=1),
        {"source": ["scope"]},
        1,
        {"source": 1},
    )
    path = tmp_path / "budget"
    with pytest.raises(BudgetError):
        BudgetLedger(path, auth).reserve("one", "source", "scope")
    ledger = BudgetLedger.create(path, auth)
    with pytest.raises(BudgetError):
        ledger.reserve("one", "source", "scope")
    with path.open("ab") as file:
        file.write(b'{"type":"reserve","type":"finish"}\n')
    with pytest.raises(BudgetError):
        ledger.summary()


def test_reject_lost_complete_event_or_second_ledger(tmp_path):
    auth = authorization()
    path = tmp_path / "ledger"
    ledger = BudgetLedger.create(path, auth)
    before = path.read_bytes()
    ledger.reserve("first", "source", "scope")
    with pytest.raises(BudgetError):
        BudgetLedger.create(tmp_path / "other", auth)
    path.write_bytes(before)
    with pytest.raises(BudgetError, match="checkpoint"):
        ledger.reserve("again", "source", "scope")


def test_physical_failure_and_interrupted_completion(tmp_path, monkeypatch):
    from dataclasses import replace

    from joseph_dal.budget import TransportBudget
    from joseph_dal.coverage import CoverageCell

    cells = frozenset({CoverageCell("spot-bar", None, "S")})
    keys = frozenset({TransportBudget.request_key("query", {"date": "D"})})
    auth = replace(
        authorization(), scopes={"source": [TransportBudget.scope_for("feed", cells, keys, "rev")]}
    )
    ledger = BudgetLedger.create(tmp_path / "ledger", auth)
    binding = TransportBudget(ledger, "source", "feed", cells, keys, "rev")
    with (
        pytest.raises(BudgetError, match="physical request"),
        binding.attempt("query", {"date": "D-1"}),
    ):
        pytest.fail("unapproved extension")
    assert ledger.summary()["reserved"] == 0
    assert ledger.summary()["measured_sends"] is None
    with pytest.raises(TimeoutError), binding.attempt("query", {"date": "D"}):
        raise TimeoutError
    with binding.attempt("query", {"date": "D"}):
        pass

    def broken(*args):
        raise BudgetError("storage unavailable")

    monkeypatch.setattr(ledger, "finish", broken)
    with pytest.raises(BudgetError, match="storage"), binding.attempt("query", {"date": "D"}):
        pass
    assert ledger.summary()["pending"] == 1
    assert ledger.summary()["finished"] == 2
    with pytest.raises(BudgetError, match="exhausted"), binding.attempt("query", {"date": "D"}):
        pytest.fail("sent over limit")
    monkeypatch.setattr(ledger, "reserve", broken)
    with pytest.raises(BudgetError, match="storage"), binding.attempt("query", {"date": "D"}):
        pytest.fail("sent before reservation")


def test_discovery_refuses_session_before_construction(tmp_path):
    from dataclasses import replace
    from types import ModuleType

    from joseph_dal import CoverageCell, ProviderDiscoveryError, discover_batch_providers
    from joseph_dal.budget import TransportBudget
    from joseph_dal.row_provider import RowProviderFactory

    def create(*, session, transport_budget):
        pytest.fail("factory must not run")

    cells = frozenset({CoverageCell("spot-bar", None, "S")})
    keys = frozenset({TransportBudget.request_key("query", {"date": "D"})})
    auth = replace(
        authorization(), scopes={"source": [TransportBudget.scope_for("feed", cells, keys, "rev")]}
    )
    ledger = BudgetLedger.create(tmp_path / "ledger", auth)
    binding = TransportBudget(ledger, "source", "feed", cells, keys, "rev")
    module = ModuleType("fixture")
    module.DAL_PROVIDERS = {"feed": RowProviderFactory("feed", "spot-bar", create)}

    def ignores_budget(*, transport_budget):
        pytest.fail("unaudited factory must not run")

    untrusted = ModuleType("impostor")
    untrusted.DAL_PROVIDERS = {"feed": RowProviderFactory("feed", "spot-bar", ignores_budget)}
    trusted = {"feed": (module.DAL_PROVIDERS["feed"], "rev")}
    with pytest.raises(ProviderDiscoveryError, match="audited transport"):
        discover_batch_providers(
            [untrusted],
            trusted_budget_factories=trusted,
            provider_settings={"feed": {"transport_budget": binding}},
        )
    with pytest.raises(ProviderDiscoveryError, match="caller-managed session"):
        discover_batch_providers(
            [module],
            trusted_budget_factories=trusted,
            provider_settings={"feed": {"transport_budget": binding}},
        )
    assert ledger.summary()["reserved"] == 0
