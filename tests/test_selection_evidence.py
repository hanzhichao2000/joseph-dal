import hashlib
import json
from datetime import UTC, date, datetime, timedelta, timezone

import pytest
from joseph_api import RevisionFile, RevisionRecord
from test_futures_universe_admitted_catalog import admitted

from joseph_dal.coverage import CoverageCell
from joseph_dal.futures_universe import FuturesUniverseFilter
from joseph_dal.selection_evidence import SelectionEvidencePolicy, admit_selection_evidence
from joseph_dal.universe_filter import DataError, Resolved

DAY = date(2024, 1, 3)
PREV = date(2024, 1, 2)
EARLY = datetime(2024, 1, 2, 10, tzinfo=UTC)
CUTOFF = datetime(2024, 1, 3, 1, 35, tzinfo=UTC)
PRODUCT = "CFFEX.IF"
SYMBOLS = [f"CFFEX.IF240{i}" for i in range(1, 5)]
UNITS = (("close", "points"), ("volume", "lots"), ("open_interest", "lots"))
POLICY = SelectionEvidencePolicy("source-a", "1", UNITS, "Asia/Shanghai", "calendar-source")
SELECTOR = PRODUCT + "*1"


def catalog(tmp_path):
    from dataclasses import replace

    tmp_path.mkdir()
    rows = [
        {
            "symbol": symbol,
            "product": PRODUCT,
            "listing_date": "2023-01-01",
            "maturity_date": f"2024-0{i}-20",
            "known_at": EARLY.isoformat(),
        }
        for i, symbol in enumerate(SYMBOLS, 1)
    ]
    result = admitted(tmp_path, rows, True, complete_known_at=EARLY.isoformat())
    scoped = result.revisions[0]

    class TimelyCatalog:
        def coverage(self, revision):
            return scoped.provider.coverage(revision)

        def iter_events(self, revision, capability):
            for cell, _, row in scoped.provider.iter_events(revision, capability):
                yield cell, EARLY, row

    return replace(result, revisions=(replace(scoped, provider=TimelyCatalog()),))


def original():
    return {
        "schema": "selection-original-1",
        "source": "source-a",
        "source_version": "1",
        "definitions": {
            "close": "session-close",
            "volume": "session-volume",
            "open_interest": "session-open-interest",
        },
        "product": PRODUCT,
        "day": PREV.isoformat(),
        "timezone": "Asia/Shanghai",
        "ordinary": True,
        "event_at": EARLY.isoformat(),
        "viewpoint": EARLY.isoformat(),
        "observed_at": "2026-01-01T00:00:00+00:00",
        "actual_known_at": None,
        "units": dict(UNITS),
        "rows": [
            {
                "symbol": symbol,
                "fields": {
                    field: {
                        "value": value,
                        "availability": EARLY.isoformat(),
                        "known_at": EARLY.isoformat(),
                    }
                    for field, value in (
                        ("close", 100),
                        ("volume", i * 10),
                        ("open_interest", i * 100),
                    )
                },
            }
            for i, symbol in enumerate(SYMBOLS, 1)
        ],
    }


def pin(tmp_path, payload):
    tmp_path.mkdir()
    data = json.dumps(payload).encode()
    (tmp_path / "original.json").write_bytes(data)
    files = (
        RevisionFile(path="original.json", size=len(data), digest=hashlib.sha256(data).hexdigest()),
    )
    record = RevisionRecord(
        capability_id="future-bar",
        schema_version="selection-original-1",
        source="source-a",
        revision_id="original",
        content_digest=RevisionRecord.compute_content_digest(
            "future-bar", "selection-original-1", "source-a", files
        ),
        files=files,
    )
    return record


def calendar(path):
    from joseph_dal.coverage import Coverage
    from joseph_dal.preflight import PreflightResult
    from joseph_dal.streaming import ScopedRevision
    from joseph_dal.verify import admit_revision

    path.mkdir()
    data = json.dumps([PREV.isoformat(), DAY.isoformat()]).encode()
    (path / "data").write_bytes(data)
    files = (RevisionFile(path="data", size=len(data), digest=hashlib.sha256(data).hexdigest()),)
    record = RevisionRecord(
        capability_id="trading-calendar",
        schema_version="1",
        source="calendar-source",
        revision_id="calendar",
        content_digest=RevisionRecord.compute_content_digest(
            "trading-calendar", "1", "calendar-source", files
        ),
        files=files,
    )
    revision = admit_revision(path, record.to_json(), record)
    cells = frozenset(CoverageCell("trading-calendar", day, None) for day in (PREV, DAY))

    class Provider:
        def coverage(self, revision):
            return Coverage("calendar-source", "1", cells, True, complete=True)

        def iter_events(self, revision, capability):
            for text in json.loads(revision.read_bytes("data")):
                day = date.fromisoformat(text)
                yield (
                    CoverageCell("trading-calendar", day, None),
                    EARLY,
                    {
                        "day": day,
                        "is_trading": True,
                        "known_at": EARLY,
                        "field_known_at": {"is_trading": EARLY},
                    },
                )

    return PreflightResult((ScopedRevision(revision, cells, Provider()),), [], {})


def prepare(path, cat, payload, policy=POLICY):
    record = pin(path, payload)
    return admit_selection_evidence(
        path,
        record.to_json(),
        record,
        catalog=cat,
        calendar=calendar(path.parent / (path.name + "-calendar")),
        day=DAY,
        previous_day=PREV,
        cutoff=CUTOFF,
        selector=SELECTOR,
        instance="instance",
        config={},
        policy=policy,
    )


def resolve(cat, evidence, **overrides):
    selector = overrides.get("selector", SELECTOR)
    instance = overrides.get("instance", "instance")
    cutoff = overrides.get("cutoff", CUTOFF)
    config = overrides.get("config", {})
    return FuturesUniverseFilter().resolve(
        DAY,
        PREV,
        {"catalog": cat, "cutoff": cutoff, "daily_bars": evidence},
        selector,
        instance,
        config,
    )


def prepared_observations(cat, evidence, selector=SELECTOR, config=None):
    from joseph_dal.daily_selection import daily_catalog

    config = config or {}
    cell = CoverageCell("future-contract-catalog", PREV, PRODUCT)
    _, identities = daily_catalog(cat, cell, CUTOFF)
    demand = FuturesUniverseFilter().observation_demand(
        DAY, PREV, cat, CUTOFF, selector, config=config
    )
    return evidence.observations(
        demand.items,
        identities,
        context=(DAY, PREV, CUTOFF, selector, "instance", tuple(sorted(config.items()))),
    )


def test_pinned_original_produces_selection_only(tmp_path):
    from dataclasses import FrozenInstanceError

    cat = catalog(tmp_path / "catalog")
    evidence = prepare(tmp_path / "original", cat, original())
    result = resolve(cat, evidence)
    assert isinstance(result, DataError)
    assert result.cause == "selection evidence requires a verified admission context"
    rows, identities = prepared_observations(cat, evidence)
    assert {r["symbol"] for r in rows} == set(SYMBOLS)
    assert any(x.startswith("selection-policy:") for x in identities)
    assert isinstance(resolve(cat, evidence, instance="other"), DataError)
    assert isinstance(resolve(cat, evidence, selector=PRODUCT + "%1"), DataError)
    assert isinstance(resolve(cat, evidence, cutoff=CUTOFF + timedelta(microseconds=1)), DataError)
    assert isinstance(resolve(cat, evidence, config={"min_volume": 0}), DataError)
    assert not hasattr(evidence, "prepare")
    with pytest.raises(FrozenInstanceError):
        evidence._context = ()


@pytest.mark.parametrize(
    "kind,reason",
    [
        ("missing", "missing candidate evidence"),
        ("late", "field outside permitted clock"),
        ("clock", "conflicting field clocks"),
        ("units", "identity or units mismatch"),
        ("wrong_symbol", "unexpected or duplicate candidate"),
        ("event", "inconsistent original clocks"),
        ("missing_field", "missing required volume"),
        ("zero_close", "invalid close"),
    ],
)
def test_original_rejections(tmp_path, kind, reason):
    cat = catalog(tmp_path / "catalog")
    data = original()
    if kind == "missing":
        data["rows"].pop()
    elif kind == "late":
        fact = data["rows"][2]["fields"]["volume"]
        fact["availability"] = fact["known_at"] = (CUTOFF + timedelta(microseconds=1)).isoformat()
    elif kind == "clock":
        data["rows"][2]["fields"]["volume"]["known_at"] = (EARLY + timedelta(seconds=1)).isoformat()
    elif kind == "units":
        data["units"]["volume"] = "unknown"
    elif kind == "wrong_symbol":
        data["rows"][0]["symbol"] = "CFFEX.IH2401"
    elif kind == "event":
        data["event_at"] = (CUTOFF + timedelta(microseconds=1)).isoformat()
    elif kind == "missing_field":
        del data["rows"][0]["fields"]["volume"]
    elif kind == "zero_close":
        data["rows"][0]["fields"]["close"]["value"] = 0
    with pytest.raises(ValueError, match=reason):
        prepare(tmp_path / "original", cat, data)


def test_timezone_equal_cutoff_and_actual_unknown(tmp_path):
    cat = catalog(tmp_path / "catalog")
    data = original()
    fact = data["rows"][0]["fields"]["volume"]
    fact["availability"] = CUTOFF.isoformat()
    fact["known_at"] = CUTOFF.astimezone(timezone(timedelta(hours=8))).isoformat()
    evidence = prepare(tmp_path / "research", cat, data)
    assert prepared_observations(cat, evidence)[0][0]["volume"]["known_at"] == CUTOFF
    actual = SelectionEvidencePolicy(
        "source-a", "1", UNITS, "Asia/Shanghai", "calendar-source", clock="actual"
    )
    with pytest.raises(ValueError, match="missing or invalid evidence clock"):
        prepare(tmp_path / "actual", cat, data, actual)


def test_tampering_and_unauthorized_source_rejected(tmp_path):
    cat = catalog(tmp_path / "catalog")
    path = tmp_path / "original"
    evidence = prepare(path, cat, original())
    (path / "original.json").write_text("{}")
    assert isinstance(resolve(cat, evidence), DataError)
    with pytest.raises(ValueError, match="source or schema mismatch"):
        prepare(
            tmp_path / "wrong",
            cat,
            original(),
            SelectionEvidencePolicy("other", "1", UNITS, "Asia/Shanghai", "calendar-source"),
        )
    with pytest.raises(ValueError, match="unsupported"):
        SelectionEvidencePolicy(
            "source-a", "1", UNITS, "Asia/Shanghai", "calendar-source", version="2"
        )


def test_full_lake_control_and_late_whole_row(tmp_path):
    import joseph_dal_lake
    from test_export import calendar_provider, providers_map

    from joseph_dal import (
        AdmissionContext,
        AdmissionError,
        AdmissionRequest,
        admit_capabilities,
        write_bundle_manifest,
    )
    from joseph_dal.batch import discover_batch_providers
    from joseph_dal.daily_selection import DailyBars
    from joseph_dal.export import export_window
    from joseph_dal.lake_snapshot import Cutover, LakeExport, publish_snapshot
    from joseph_dal.preflight import _cells
    from joseph_dal.row_provider import RowProviderSpec
    from joseph_dal.row_registration import register_row_provider
    from joseph_dal.schemas import default_registry

    cat = catalog(tmp_path / "catalog")
    evidence = prepare(tmp_path / "original", cat, original())
    rows, _ = prepared_observations(cat, evidence)
    assert {r["symbol"] for r in rows} == set(SYMBOLS)
    assert isinstance(resolve(cat, evidence), DataError)
    cells = {CoverageCell("future-bar", PREV, symbol) for symbol in SYMBOLS}

    def make_and_admit(label, when):
        base = tmp_path / label
        base.mkdir()
        schema = default_registry().for_capability("future-bar")
        rows = []
        for i, symbol in enumerate(SYMBOLS, 1):
            row = {
                "day": PREV.isoformat(),
                "symbol": symbol,
                "product": PRODUCT,
                "subject": symbol,
                "timestamp": when,
                "known_at": when,
                "open": 100.0,
                "high": 110.0,
                "low": 90.0,
                "close": 100.0,
                "volume": i * 10.0,
                "open_interest": i * 100.0,
                "settle": 100.0,
                "amount": i * 1000.0,
                "amount_basis": "vendor_reported",
                "amount_derived_from": None,
                "amount_estimator": None,
                "amount_estimator_version": None,
                "amount_exact": None,
            }
            row["field_known_at"] = {k: when for k in schema.pit_fields if row.get(k) is not None}
            if when > CUTOFF:
                for field in ("close", "volume", "open_interest"):
                    row["field_known_at"][field] = EARLY
            rows.append(row)
        name = "selection_test_daily"
        registration = register_row_provider(
            RowProviderSpec(
                name,
                "future-bar",
                schema.fields,
                schema.pit_fields,
                lambda row: CoverageCell("future-bar", PREV, row["symbol"]),
                lambda requested: [
                    r for r in rows if CoverageCell("future-bar", PREV, r["symbol"]) in requested
                ],
            ),
            registry=default_registry(),
            transports=("file",),
        )
        doc = export_window(
            name,
            "future-bar",
            start=PREV,
            end=PREV,
            providers=providers_map(calendar_provider()) | {name: registration},
            symbols=SYMBOLS,
            sources={"trading-calendar": ["fixture-cal"]},
            lake_dir=base / "export",
            work_dir=base / "export-work",
        )
        rid = doc["chunks"][0]["revisions"][0]["record"]["revision_id"]
        snapshot_pin = publish_snapshot(
            base,
            [
                LakeExport(
                    doc,
                    {rid: datetime(2025, 1, 1, tzinfo=UTC)},
                    "UTC",
                    "synthetic",
                    "v1",
                    "identity",
                )
            ],
            cells,
            cutover=Cutover(
                "test",
                "future-bar",
                None,
                PREV,
                doc["chunks"][0]["source"],
                doc["chunks"][0]["source"],
            ),
            parent=None,
        )
        provider_name = "lake_future_bar"
        settings = {provider_name: {"root": str(base), "pin": snapshot_pin}}
        providers = discover_batch_providers(
            [joseph_dal_lake],
            provider_ids={provider_name},
            schemas=default_registry(),
            provider_settings=settings,
        )
        bundle = write_bundle_manifest(
            base / "bundle.json",
            {"future-bar": {"root": str(base), "pin": snapshot_pin, "scope": _cells(cells)}},
        )
        request = AdmissionRequest(
            demands={"future-bar": cells},
            sources={"future-bar": [provider_name]},
            providers=providers,
            provider_settings=settings,
            work_dir=base / "work",
            cache_dir=base / "cache",
            manifest=bundle,
            read_policy="strict_local",
            context=AdmissionContext(cutoff=CUTOFF),
        )
        return admit_capabilities(request).capability("future-bar").candidates[0].result

    full = make_and_admit("early", EARLY)
    plugin = FuturesUniverseFilter()
    demand = plugin.observation_demand(DAY, PREV, cat, CUTOFF, SELECTOR, config={})
    bars = DailyBars(
        cat,
        CoverageCell("future-contract-catalog", PREV, PRODUCT),
        CUTOFF,
        full.revisions[0].revision.record.source,
    )
    assert not bars.prepare(demand, lambda requested: full).gaps
    control = resolve(cat, bars)
    assert isinstance(control, Resolved) and control.contract == SYMBOLS[-1]
    with pytest.raises(AdmissionError, match="cutoff"):
        make_and_admit("late", CUTOFF + timedelta(microseconds=1))


def test_zero_volume_and_required_field_minimum(tmp_path):
    cat = catalog(tmp_path / "catalog")
    data = original()
    data["rows"][0]["fields"]["volume"]["value"] = 0
    assert (
        prepared_observations(cat, prepare(tmp_path / "zero", cat, data))[0][0]["volume"]["value"]
        == 0
    )
    limited = original()
    for row in limited["rows"]:
        del row["fields"]["volume"]
        del row["fields"]["close"]
    record = pin(tmp_path / "interest", limited)
    cal = calendar(tmp_path / "interest-calendar")
    evidence = admit_selection_evidence(
        tmp_path / "interest",
        record.to_json(),
        record,
        catalog=cat,
        calendar=cal,
        day=DAY,
        previous_day=PREV,
        cutoff=CUTOFF,
        selector=PRODUCT + "%1",
        instance="instance",
        config={},
        policy=POLICY,
    )
    rows, _ = prepared_observations(cat, evidence, selector=PRODUCT + "%1")
    assert all(set(row) == {"symbol", "open_interest"} for row in rows)
    with pytest.raises(ValueError, match="missing required volume"):
        admit_selection_evidence(
            tmp_path / "interest",
            record.to_json(),
            record,
            catalog=cat,
            calendar=cal,
            day=DAY,
            previous_day=PREV,
            cutoff=CUTOFF,
            selector=PRODUCT + "%1",
            instance="instance",
            config={"min_volume": 0},
            policy=POLICY,
        )


def test_calendar_is_required_and_bound_to_policy(tmp_path):
    from dataclasses import replace

    from joseph_dal.preflight import PreflightResult

    cat = catalog(tmp_path / "catalog")
    record = pin(tmp_path / "raw", original())
    cal = calendar(tmp_path / "calendar")
    scope = cal.revisions[0].scope
    incomplete = PreflightResult(
        (replace(cal.revisions[0], scope=frozenset(c for c in scope if c.day == PREV)),), [], {}
    )
    kwargs = {
        "catalog": cat,
        "calendar": incomplete,
        "day": DAY,
        "previous_day": PREV,
        "cutoff": CUTOFF,
        "selector": SELECTOR,
        "instance": "instance",
        "config": {},
        "policy": POLICY,
    }
    with pytest.raises(ValueError, match="incomplete calendar evidence"):
        admit_selection_evidence(tmp_path / "raw", record.to_json(), record, **kwargs)
    kwargs["calendar"] = cal
    kwargs["policy"] = SelectionEvidencePolicy("source-a", "1", UNITS, "Asia/Shanghai", "wrong")
    with pytest.raises(ValueError, match="calendar source or schema mismatch"):
        admit_selection_evidence(tmp_path / "raw", record.to_json(), record, **kwargs)


def test_unknown_revision_schema_is_rejected_before_read(tmp_path):
    cat = catalog(tmp_path / "catalog")
    cal = calendar(tmp_path / "calendar")
    record = pin(tmp_path / "original", original())
    legacy = record.model_copy(update={"schema_version": "2"})
    with pytest.raises(ValueError, match="source or schema mismatch"):
        admit_selection_evidence(
            tmp_path / "original",
            legacy.to_json(),
            legacy,
            catalog=cat,
            calendar=cal,
            day=DAY,
            previous_day=PREV,
            cutoff=CUTOFF,
            selector=SELECTOR,
            instance="instance",
            config={},
            policy=POLICY,
        )


def test_late_catalog_event_is_not_silently_dropped(tmp_path):
    from dataclasses import replace

    cat = catalog(tmp_path / "catalog")
    scoped = cat.revisions[0]

    class LateLast:
        def coverage(self, revision):
            return scoped.provider.coverage(revision)

        def iter_events(self, revision, capability):
            for i, (cell, timestamp, row) in enumerate(
                scoped.provider.iter_events(revision, capability)
            ):
                yield cell, CUTOFF + timedelta(microseconds=1) if i == 3 else timestamp, row

    late = replace(cat, revisions=(replace(scoped, provider=LateLast()),))
    record = pin(tmp_path / "raw", original())
    with pytest.raises(ValueError, match="catalog event after cutoff"):
        admit_selection_evidence(
            tmp_path / "raw",
            record.to_json(),
            record,
            catalog=late,
            calendar=calendar(tmp_path / "calendar"),
            day=DAY,
            previous_day=PREV,
            cutoff=CUTOFF,
            selector=SELECTOR,
            instance="instance",
            config={},
            policy=POLICY,
        )


def test_failed_manifest_gap_and_empty_catalog_do_not_bypass_binding(tmp_path):
    from dataclasses import replace

    cat = catalog(tmp_path / "catalog")
    evidence = prepare(tmp_path / "original", cat, original())
    empty = admitted(tmp_path, [], True, complete_known_at=EARLY.isoformat())
    assert isinstance(resolve(empty, evidence), DataError)
    cell = CoverageCell("future-contract-catalog", PREV, PRODUCT)
    assert isinstance(resolve(replace(cat, gaps=frozenset({cell})), evidence), DataError)
    bad = replace(cat, manifest={"status": "failure", "capability_id": "wrong"})
    assert isinstance(resolve(bad, evidence), DataError)


def test_receipt_expected_record_and_window_cannot_be_changed(tmp_path):
    from joseph_api.revisions import RevisionWindow

    cat = catalog(tmp_path / "catalog")
    cal = calendar(tmp_path / "calendar")
    path = tmp_path / "raw"
    record = pin(path, original())
    kwargs = {
        "catalog": cat,
        "calendar": cal,
        "day": DAY,
        "previous_day": PREV,
        "cutoff": CUTOFF,
        "selector": SELECTOR,
        "instance": "instance",
        "config": {},
        "policy": POLICY,
    }
    changed = record.model_copy(
        update={"window": RevisionWindow(start=date(2030, 1, 1), end=date(2030, 1, 2))}
    )
    with pytest.raises(ValueError, match="differs from expected record"):
        admit_selection_evidence(path, changed.to_json(), record, **kwargs)
    with pytest.raises(ValueError, match="window does not cover"):
        admit_selection_evidence(path, changed.to_json(), changed, **kwargs)


def test_restricted_expiry_threshold_does_not_use_unbound_calendar(tmp_path):
    cat = catalog(tmp_path / "catalog")
    cal = calendar(tmp_path / "calendar")
    record = pin(tmp_path / "raw", original())
    config = {"min_sessions_before_expiry": 0}
    evidence = admit_selection_evidence(
        tmp_path / "raw",
        record.to_json(),
        record,
        catalog=cat,
        calendar=cal,
        day=DAY,
        previous_day=PREV,
        cutoff=CUTOFF,
        selector=SELECTOR,
        instance="instance",
        config=config,
        policy=POLICY,
    )
    for later in (date(2024, 1, 4), date(2024, 5, 4)):
        outcome = FuturesUniverseFilter().resolve(
            DAY,
            PREV,
            {"catalog": cat, "cutoff": CUTOFF, "daily_bars": evidence, "calendar": [DAY, later]},
            SELECTOR,
            "instance",
            config,
        )
        assert isinstance(outcome, DataError)
        assert outcome.cause == "restricted evidence lacks expiry calendar coverage"


def test_unused_future_metadata_is_not_in_decision_receipt(tmp_path):
    cat = catalog(tmp_path / "catalog")
    data = original()
    selector = PRODUCT + "%1"
    cal = calendar(tmp_path / "calendar")

    def run(name, payload):
        path = tmp_path / name
        record = pin(path, payload)
        evidence = admit_selection_evidence(
            path,
            record.to_json(),
            record,
            catalog=cat,
            calendar=cal,
            day=DAY,
            previous_day=PREV,
            cutoff=CUTOFF,
            selector=selector,
            instance="instance",
            config={},
            policy=POLICY,
        )
        return prepared_observations(cat, evidence, selector=selector)

    first = run("one", data)
    data["rows"][0]["fields"]["volume"] = {
        "value": 123,
        "availability": data["observed_at"],
        "known_at": data["observed_at"],
    }
    second = run("two", data)
    assert first == second


def test_known_late_actual_and_future_viewpoint_are_isolated(tmp_path):
    cat = catalog(tmp_path / "catalog")
    data = original()
    data["actual_known_at"] = (CUTOFF + timedelta(days=1)).isoformat()
    with pytest.raises(ValueError, match="known actual arrival after cutoff"):
        prepare(tmp_path / "research", cat, data)
    data = original()
    data["actual_known_at"] = EARLY.isoformat()
    data["viewpoint"] = (CUTOFF + timedelta(days=1)).isoformat()
    with pytest.raises(ValueError, match="viewpoint after cutoff"):
        prepare(
            tmp_path / "actual",
            cat,
            data,
            SelectionEvidencePolicy(
                "source-a", "1", UNITS, "Asia/Shanghai", "calendar-source", clock="actual"
            ),
        )


def test_self_declared_pin_and_policy_do_not_authorize_selection(tmp_path):
    from dataclasses import replace

    cat = catalog(tmp_path / "catalog")
    data = original()
    data["units"]["volume"] = "unknown"
    data["rows"][0]["fields"]["volume"]["value"] = 9999
    data["rows"][0]["fields"]["open_interest"]["value"] = 9999
    policy = replace(POLICY, units=tuple(data["units"].items()))
    evidence = prepare(tmp_path / "self-declared", cat, data, policy)
    outcome = resolve(cat, evidence)
    assert isinstance(outcome, DataError)
    assert outcome.cause == "selection evidence requires a verified admission context"


def test_timely_catalog_events_and_empty_without_extra_evidence(tmp_path):
    from joseph_dal.universe_filter import NormalNull

    cat = catalog(tmp_path / "catalog")
    events = list(
        cat.revisions[0].provider.iter_events(cat.revisions[0].revision, "future-contract-catalog")
    )
    assert len(events) == 4
    assert all(timestamp <= CUTOFF for _, timestamp, _ in events)
    empty = admitted(tmp_path, [], True, complete_known_at=EARLY.isoformat())
    outcome = FuturesUniverseFilter().resolve(
        DAY, PREV, {"catalog": empty, "cutoff": CUTOFF}, SELECTOR, "instance", {}
    )
    assert isinstance(outcome, NormalNull)


def test_required_known_time_after_observation_is_isolated(tmp_path):
    cat = catalog(tmp_path / "catalog")
    data = original()
    data["observed_at"] = EARLY.isoformat()
    fact = data["rows"][0]["fields"]["volume"]
    fact["availability"] = fact["known_at"] = (EARLY + timedelta(seconds=1)).isoformat()
    with pytest.raises(ValueError, match="field outside permitted clock"):
        prepare(tmp_path / "original", cat, data)


def test_fixed_lake_catalog_ignores_ambient_projection(tmp_path):
    from test_manifest_replay import _bundle, _cat_terms_lake_roles, _request

    from joseph_dal import AdmissionContext, admit_capabilities
    from joseph_dal.contract_binding import (
        ContractBinding,
        contract_binding_scope,
        current_contract_binding,
    )
    from joseph_dal.daily_selection import daily_catalog

    roles, providers, sources, cats, terms, days, cutoff, symbol, _ = _cat_terms_lake_roles(
        tmp_path
    )
    cell = next(iter(cats))
    context = AdmissionContext(
        instrument_kind="futures",
        session_days=frozenset(days),
        catalog_products=frozenset({cell.symbol}),
        cutoff=cutoff,
    )
    request = _request(
        tmp_path,
        "fixed",
        {cell.capability_id: cats, "execution-terms": terms},
        sources,
        providers,
        _bundle(tmp_path, roles, name="fixed-bundle.json"),
        context=context,
        read_policy="strict_local",
    )
    window = admit_capabilities(request).capability(cell.capability_id)
    plugin = FuturesUniverseFilter()
    for symbols in (None, (), ("CFFEX.ZZ2599",), None):
        binding = None if symbols is None else ContractBinding({(cell.symbol, cell.day): symbols})
        with contract_binding_scope(binding):
            assert len(list(window.events())) == 1
            rows, _ = daily_catalog(window.result, cell, cutoff)
            assert [row["symbol"] for row in rows] == [symbol]
            result = plugin.resolve(
                cell.day + timedelta(days=1),
                cell.day,
                {"catalog": window.result, "cutoff": cutoff},
                cell.symbol + "@1",
                "instance",
                {},
            )
            assert isinstance(result, Resolved) and result.contract == symbol
            assert current_contract_binding() is binding


def test_verified_partial_catalog_scope_selects_only_covered_product(tmp_path):
    from dataclasses import replace

    from test_capability_admission import _file_provider
    from test_futures_universe_admitted_catalog import CUTOFF as CATALOG_CUTOFF
    from test_futures_universe_admitted_catalog import Catalog

    from joseph_dal import AdmissionContext, AdmissionError, AdmissionRequest, admit_capabilities
    from joseph_dal.daily_selection import daily_catalog

    catalog(tmp_path / "original-catalog")
    cap = "future-contract-catalog"
    covered = CoverageCell(cap, PREV, PRODUCT)
    missing = CoverageCell(cap, PREV, "CFFEX.IC")
    registered = _file_provider("catalog", cap, [], source="test")

    class CatalogProvider(registered.provider):
        coverage = staticmethod(Catalog.coverage)
        iter_events = staticmethod(Catalog.iter_events)

    registered = replace(registered, provider=CatalogProvider)
    request = AdmissionRequest(
        demands={cap: {covered, missing}},
        sources={cap: ["catalog"]},
        providers={"catalog": registered},
        work_dir=tmp_path / "work",
        revisions={cap: [tmp_path / "original-catalog" / "complete"]},
        context=AdmissionContext(cutoff=CATALOG_CUTOFF),
        allow_partial=True,
        read_policy="strict_local",
    )
    window = admit_capabilities(request).window(cap)
    assert window.gaps == {missing}
    assert window.candidates[0].result.manifest["status"] == "partial"
    with pytest.raises(ValueError, match="invalid catalog preflight manifest"):
        daily_catalog(window.candidates[0].result, covered, CATALOG_CUTOFF)
    scoped = window.select({covered})
    assert scoped.manifest["status"] == "success" and not scoped.gaps
    rows, _ = daily_catalog(scoped, covered, CATALOG_CUTOFF)
    assert {row["symbol"] for row in rows} == set(SYMBOLS)
    with pytest.raises(ValueError, match="invalid catalog preflight manifest"):
        daily_catalog(replace(scoped, manifest={}), covered, CATALOG_CUTOFF)
    with pytest.raises(ValueError, match="catalog has an admitted gap"):
        daily_catalog(replace(scoped, gaps=frozenset({covered})), covered, CATALOG_CUTOFF)
    forged = dict(scoped.manifest, revisions=[])
    with pytest.raises(ValueError, match="catalog manifest does not bind target revision"):
        daily_catalog(replace(scoped, manifest=forged), covered, CATALOG_CUTOFF)
    forged_gap = dict(scoped.manifest, gaps=scoped.manifest["demand"])
    with pytest.raises(ValueError, match="invalid catalog preflight manifest"):
        daily_catalog(replace(scoped, manifest=forged_gap), covered, CATALOG_CUTOFF)
    with pytest.raises(AdmissionError, match="insufficient coverage"):
        window.select({missing})
