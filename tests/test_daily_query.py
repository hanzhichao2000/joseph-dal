"""Exercise the daily CLI and example against DAL selection and synthetic files."""

import json
import runpy
import sys
from datetime import UTC, date, datetime
from hashlib import sha256
from importlib.metadata import EntryPoint
from pathlib import Path
from types import ModuleType

import pytest
from joseph_api import RevisionFile, RevisionRecord

from joseph_dal import CapabilityDeclaration, CoverageCell
from joseph_dal.cli import main
from joseph_dal.coverage import Coverage

CAP = "future-bar"
DAY = "2024-01-02"
NEXT = "2024-01-03"
SCRIPT = Path(__file__).parents[1] / "examples" / "daily_query.py"


class Published:
    provider_id = "sample"
    transports = ("file",)
    published_only = True
    capabilities = (
        CapabilityDeclaration(
            capability_id=CAP, schema_version="1", source="example", history_mode="by_date"
        ),
    )

    def __init__(self):
        pytest.fail("queried provider must not activate")

    @staticmethod
    def acquire(*args, **kwargs):
        pytest.fail("cache reads and gap diagnostics must never contact upstream")

    @staticmethod
    def compatible(revision):
        return True

    @staticmethod
    def closed_week_before_for_revision(revision):
        return date(2024, 1, 8)

    @classmethod
    def coverage(cls, revision):
        cells = frozenset(cell for cell, _, _ in cls.iter_events(revision, CAP))
        return Coverage("example", "1", cells, True)

    @staticmethod
    def iter_events(revision, capability):
        for row in json.loads(revision.read_bytes("data")):
            day = date.fromisoformat(row["day"])
            yield (
                CoverageCell(
                    capability,
                    day,
                    row["product"],
                    5 if capability == "future-bar-minute" else None,
                ),
                datetime(2024, 1, day.day, 16, tzinfo=UTC),
                row,
            )


def row(day=DAY, product="A", symbol="X.A1"):
    return {
        "day": day,
        "product": product,
        "symbol": symbol,
        "open": 10,
        "high": 13,
        "low": 9,
        "close": 12,
        "settle": 11,
        "volume": 0,
        "open_interest": None,
        "known_at": day + "T16:00:00Z",
        "availability": {"settle": day + "T16:00:00Z", "open_interest": None},
    }


def publish(cache, name, *rows):
    root = cache / ("provider-" + sha256(b"sample").hexdigest()) / name
    root.mkdir(parents=True)
    payload = json.dumps(rows).encode()
    (root / "data").write_bytes(payload)
    files = (RevisionFile(path="data", size=len(payload), digest=sha256(payload).hexdigest()),)
    record = RevisionRecord(
        capability_id=CAP,
        schema_version="1",
        source="example",
        revision_id=name,
        files=files,
        content_digest=RevisionRecord.compute_content_digest(CAP, "1", "example", files),
    )
    (root / "receipt.json").write_text(record.to_json())


@pytest.fixture
def plugin(monkeypatch):
    module = ModuleType("sample_plugin")
    module.Published = Published
    module.DAL_PROVIDERS = {"sample": Published}
    monkeypatch.setitem(sys.modules, module.__name__, module)
    return module


@pytest.fixture
def query(tmp_path, monkeypatch, capsys, plugin):

    def run(*days, product="A", symbol="X.A1", listing=False):
        args = [str(SCRIPT), "--module", plugin.__name__]
        args.extend(
            ["--list"]
            if listing
            else [
                "--provider",
                "sample",
                "--cache-dir",
                str(tmp_path),
                "--days",
                *days,
                "--symbol",
                symbol,
                "--product",
                product,
            ]
        )
        monkeypatch.setattr(sys, "argv", args)
        with pytest.raises(SystemExit) as exit_info:
            runpy.run_path(str(SCRIPT), run_name="__main__")
        data = json.loads(capsys.readouterr().out)
        assert exit_info.value.code == (0 if data["status"] in ("complete", "listed") else 1)
        return data

    return run


@pytest.fixture
def daily(plugin, monkeypatch, capsys, tmp_path):
    monkeypatch.setenv("XDG_CACHE_HOME", str(tmp_path))

    def installed(group):
        assert group == "joseph_dal.providers"
        return [EntryPoint(name="sample", value=f"{plugin.__name__}:Published", group=group)]

    monkeypatch.setattr("joseph_dal.daily._entry_points", installed)

    def run(*args, exit_code=0):
        status = main(["daily", *args])
        output = capsys.readouterr()
        assert status == exit_code, output
        return json.loads(output.out)

    return run


REQUEST = ("--provider", "sample", "--product", "A", "--symbol", "X.A1", "--days", DAY, NEXT)


def test_daily_discovery_and_default_cache(daily, tmp_path):
    cache = tmp_path / "joseph-dal"
    listing = daily("--list")
    assert listing["capability"] == CAP
    assert listing["installed_capabilities"] == {"sample": [CAP]}
    assert listing["symbol_example"] == "X.A1"
    assert listing["capability_details"]["sample"][CAP] == {"schema": "1", "query": "daily"}
    assert listing["providers"]["sample"]["schema"] == "1"
    assert listing["providers"]["sample"]["source"] == "example"
    assert isinstance(listing["fields"], list)
    assert {"day", "symbol", "close", "settle", "volume"} <= set(listing["fields"])
    assert listing["cache_dir"] == str(cache)
    assert not cache.exists()

    miss = daily(*REQUEST, exit_code=1)
    assert miss["status"] == "gap"
    assert miss["product_missing_days"] == [DAY, NEXT]
    assert "rows" not in miss

    publish(cache, "one", row(), row(NEXT))
    first = daily(*REQUEST)
    assert first["status"] == "complete"
    assert first["rows"] == [row(), row(NEXT)]
    assert first["receipts"][0]["revision_id"] == "one"
    assert daily(*REQUEST) == first


@pytest.mark.parametrize("value", [None, "missing"])
def test_daily_required_fields_fail_without_partial_rows(daily, tmp_path, value):
    first = row()
    second = row(NEXT)
    if value == "missing":
        del second["open_interest"]
    publish(tmp_path, "one", first, second)
    result = daily(
        "--cache-dir", str(tmp_path), *REQUEST, "--require-field", "open_interest", exit_code=1
    )
    assert result["status"] == "gap"
    assert result["field_gaps"] == {DAY: ["open_interest"], NEXT: ["open_interest"]}
    assert "rows" not in result


def test_daily_preserves_extra_fields(daily, tmp_path):
    sample = row()
    sample["extra_metadata"] = {"value": None}
    publish(tmp_path, "one", sample)
    result = daily(
        "--cache-dir",
        str(tmp_path),
        "--provider",
        "sample",
        "--product",
        "A",
        "--symbol",
        "X.A1",
        "--days",
        DAY,
    )
    assert result["rows"] == [sample]


def test_daily_preflight_recommends_only_exact_provider(daily, plugin, monkeypatch, tmp_path):
    class Other(Published):
        provider_id = "other"

    plugin.Other = Other
    plugin.DAL_PROVIDERS["other"] = Other
    monkeypatch.setattr(
        "joseph_dal.daily._entry_points",
        lambda group: [
            EntryPoint(name="sample", value=f"{plugin.__name__}:Published", group=group),
            EntryPoint(name="other", value=f"{plugin.__name__}:Other", group=group),
        ],
    )
    publish(tmp_path, "wrong", row(symbol="X.A2"))
    root = tmp_path / ("provider-" + sha256(b"other").hexdigest())
    root.mkdir()
    publish(tmp_path, "right", row())
    (tmp_path / ("provider-" + sha256(b"sample").hexdigest()) / "right").rename(root / "right")
    result = daily(
        "--preflight",
        "--cache-dir",
        str(tmp_path),
        "--product",
        "A",
        "--symbol",
        "X.A1",
        "--days",
        DAY,
    )
    assert result["recommendations"] == ["other"]
    assert result["candidates"]["sample"]["contract_missing_days"] == [DAY]


def test_preflight_auth_breaks_ties_after_priority(daily, plugin, monkeypatch, tmp_path):
    from joseph_api import AuthDeclaration

    class Ready(Published):
        provider_id = "zready"
        auth = AuthDeclaration("zready", ("token",), allow_environment=True)

    plugin.Ready = Ready
    plugin.DAL_PROVIDERS["zready"] = Ready
    monkeypatch.setenv("HOME", str(tmp_path))
    monkeypatch.setenv("JOSEPH_ZREADY_TOKEN", "secret-canary")
    monkeypatch.setattr(
        "joseph_dal.daily._entry_points",
        lambda group: [
            EntryPoint(name=n, value=f"{plugin.__name__}:{c}", group=group)
            for n, c in [("sample", "Published"), ("zready", "Ready")]
        ],
    )
    publish(tmp_path, "one", row())
    import shutil

    shutil.copytree(
        tmp_path / ("provider-" + sha256(b"sample").hexdigest()),
        tmp_path / ("provider-" + sha256(b"zready").hexdigest()),
    )
    args = (
        "--preflight",
        "--cache-dir",
        str(tmp_path),
        "--product",
        "A",
        "--symbol",
        "X.A1",
        "--days",
        DAY,
    )
    result = daily(*args)
    assert result["recommendations"] == ["zready", "sample"]
    assert "secret-canary" not in json.dumps(result)
    assert daily(*args, "--provider-priority", "sample")["recommendations"] == ["sample", "zready"]


def test_complete_cache_beats_credentialed_empty_cache(daily, plugin, monkeypatch, tmp_path):
    from joseph_api import AuthDeclaration

    class Ready(Published):
        provider_id = "ready"
        auth = AuthDeclaration("ready", ("token",), allow_environment=True)

    plugin.Ready = Ready
    plugin.DAL_PROVIDERS["ready"] = Ready
    monkeypatch.setenv("HOME", str(tmp_path))
    monkeypatch.setenv("JOSEPH_READY_TOKEN", "secret-canary")
    monkeypatch.setattr(
        "joseph_dal.daily._entry_points",
        lambda group: [
            EntryPoint(name=n, value=f"{plugin.__name__}:{c}", group=group)
            for n, c in [("sample", "Published"), ("ready", "Ready")]
        ],
    )
    publish(tmp_path, "one", row())
    result = daily(
        "--preflight",
        "--provider-priority",
        "ready",
        "--cache-dir",
        str(tmp_path),
        "--product",
        "A",
        "--symbol",
        "X.A1",
        "--days",
        DAY,
    )
    assert result["recommendations"] == ["sample"]
    assert result["candidates"]["ready"]["status"] == "gap"
    assert "secret-canary" not in json.dumps(result)


def test_preflight_isolates_provider_failure(daily, plugin, monkeypatch, tmp_path):
    class Broken(Published):
        provider_id = "broken"

    plugin.Broken = Broken
    plugin.DAL_PROVIDERS["broken"] = Broken
    monkeypatch.setattr(
        "joseph_dal.daily._entry_points",
        lambda group: [
            EntryPoint(name=n, value=f"{plugin.__name__}:{c}", group=group)
            for n, c in [("sample", "Published"), ("broken", "Broken")]
        ],
    )
    publish(tmp_path, "one", row())
    import joseph_dal.daily as module

    original = module.select_preflight

    def select(demand, providers, registrations, **kwargs):
        if providers == ["broken"]:
            raise RuntimeError("sensitive error")
        return original(demand, providers, registrations, **kwargs)

    monkeypatch.setattr(module, "select_preflight", select)
    result = daily(
        "--preflight",
        "--cache-dir",
        str(tmp_path),
        "--product",
        "A",
        "--symbol",
        "X.A1",
        "--days",
        DAY,
    )
    assert result["recommendations"] == ["sample"]
    assert result["candidates"]["broken"]["status"] == "error"
    assert "sensitive error" not in json.dumps(result)


@pytest.fixture
def bars_query(plugin, monkeypatch, capsys, tmp_path):
    class Bars(Published):
        supported_intervals = (5,)

        @staticmethod
        def iter_events(revision, capability):
            for item in json.loads(revision.read_bytes("data")):
                product = item.get("product", item.get("subject"))
                yield (
                    CoverageCell(capability, date.fromisoformat(item["day"]), product, 5),
                    datetime.fromisoformat(item["known_at"]),
                    item,
                )

        capabilities = (
            CapabilityDeclaration(
                capability_id="future-bar-minute",
                schema_version="1",
                source="example",
                history_mode="by_date",
            ),
        )

        @classmethod
        def coverage(cls, revision):
            return Coverage(
                "example",
                "1",
                frozenset(cell for cell, _, _ in cls.iter_events(revision, "future-bar-minute")),
                True,
            )

    plugin.Published = Bars
    plugin.DAL_PROVIDERS["sample"] = Bars
    monkeypatch.setattr(
        "joseph_dal.daily._entry_points",
        lambda group: [
            EntryPoint(name="sample", value=f"{plugin.__name__}:Published", group=group)
        ],
    )

    def run(items, start, end, *extra):
        publish(tmp_path, "one", *items)
        receipt = next(tmp_path.glob("*/one/receipt.json"))
        record = RevisionRecord.from_json(receipt.read_text())
        replacement = RevisionRecord(
            capability_id="future-bar-minute",
            schema_version="1",
            source="example",
            revision_id="one",
            files=record.files,
            content_digest=RevisionRecord.compute_content_digest(
                "future-bar-minute", "1", "example", record.files
            ),
        )
        receipt.write_text(replacement.to_json())
        code = main(
            [
                "bars",
                "--capability",
                "future-bar-minute",
                "--interval",
                "5",
                "--provider",
                "sample",
                "--product",
                "A",
                "--symbol",
                "X.A1",
                "--start",
                start,
                "--end",
                end,
                "--cache-dir",
                str(tmp_path),
                *extra,
            ]
        )
        return code, json.loads(capsys.readouterr().out)

    return run


@pytest.mark.parametrize(
    ("start", "end", "timestamps"),
    [
        (
            "2024-01-02T06:00:00+08:00",
            "2024-01-02T07:00:00+08:00",
            ["2024-01-02T06:00:00+08:00", "2024-01-02T07:00:00+08:00"],
        ),
        (
            "2024-01-02T07:55:00+08:00",
            "2024-01-02T08:05:00+08:00",
            ["2024-01-02T07:55:00+08:00", "2024-01-02T08:05:00+08:00"],
        ),
    ],
)
def test_bars_coverage_uses_local_dates(bars_query, start, end, timestamps):
    items = [dict(row(), timestamp=timestamp) for timestamp in timestamps]
    code, result = bars_query(items, start, end)
    assert code == 0, result
    assert result["days"] == [DAY]
    assert result["rows"] == items


def test_bars_rejects_mixed_offsets_before_cache_access(bars_query, monkeypatch):
    def refuse(*args, **kwargs):
        pytest.fail("mixed offsets must be rejected before cache access")

    monkeypatch.setattr("joseph_dal.daily.resolve_cache_root", refuse)
    code, result = bars_query(
        [dict(row(), timestamp="2024-01-02T10:00:00Z")],
        "2024-01-02T18:00:00+08:00",
        "2024-01-03T05:00:00-05:00",
    )
    assert code == 1
    assert result["status"] == "error"
    assert result["rows_verification"] == "unknown"
    assert "rows" not in result


@pytest.mark.parametrize("conflicting", [True, False])
def test_bars_accept_subject_only_and_reject_ambiguous_product(bars_query, conflicting):
    stamp = DAY + "T09:35:00+08:00"
    item = dict(row(), timestamp=stamp, subject="B" if conflicting else "A")
    if not conflicting:
        del item["product"]
    code, result = bars_query([item], stamp, stamp)
    if conflicting:
        assert code == 1 and "rows" not in result
    else:
        assert code == 0 and result["rows"] == [item]


def test_bars_sort_and_repeated_required_fields(bars_query):
    later = dict(row(), timestamp="2024-01-02T10:30:00Z", open_interest=4)
    earlier = dict(row(), timestamp="2024-01-02T10:00:00Z", open_interest=5)
    code, result = bars_query(
        [later, earlier],
        "2024-01-02T09:00:00Z",
        "2024-01-02T11:00:00Z",
        "--require-field",
        "close",
        "--require-field",
        "open_interest",
    )
    assert code == 0
    assert result["rows"] == [earlier, later]


def test_bars_repeated_required_fields_fail_closed(bars_query):
    sample = dict(row(), timestamp="2024-01-02T10:00:00Z")
    del sample["close"]
    code, result = bars_query(
        [sample],
        "2024-01-02T09:00:00Z",
        "2024-01-02T11:00:00Z",
        "--require-field",
        "close",
        "--require-field",
        "open_interest",
    )
    assert code == 1
    assert result["status"] == "gap"
    assert list(result["field_gaps"].values()) == [["close", "open_interest"]]
    assert "rows" not in result


def test_bars_preflight_error_does_not_claim_rows_absent(bars_query, monkeypatch):
    def fail(*args, **kwargs):
        raise RuntimeError("private-canary")

    monkeypatch.setattr("joseph_dal.daily.select_preflight", fail)
    code, result = bars_query(
        [dict(row(), timestamp="2024-01-02T10:00:00Z")],
        "2024-01-02T09:00:00Z",
        "2024-01-02T11:00:00Z",
    )
    assert code == 1
    assert result["status"] == "error"
    assert result["rows_verification"] == "unknown"
    assert result["interval_completeness"] == "unknown"
    assert result["point_in_time"] == "unverified"
    assert "rows" not in result and "private-canary" not in json.dumps(result)


def test_explicit_preflight_failure_is_safe_and_never_falls_back(daily, monkeypatch):
    def fail(*args, **kwargs):
        raise RuntimeError("private-canary")

    monkeypatch.setattr("joseph_dal.daily.select_preflight", fail)
    result = daily("--preflight", *REQUEST, exit_code=1)
    assert result["status"] == "error"
    assert result["provider"] == "sample"
    assert "rows" not in result and "recommendations" not in result
    assert "private-canary" not in json.dumps(result)


@pytest.mark.parametrize("case", ["present", "absent", "duplicate", "field", "filter"])
def test_bars_reads_verified_rows_with_independent_states(
    plugin, monkeypatch, capsys, tmp_path, case
):
    class Bars(Published):
        supported_intervals = (5,)
        capabilities = (
            CapabilityDeclaration(
                capability_id="future-bar-minute",
                schema_version="1",
                source="example",
                history_mode="by_date",
            ),
        )

    @classmethod
    def coverage(cls, revision):
        cells = frozenset(cell for cell, _, _ in cls.iter_events(revision, "future-bar-minute"))
        return Coverage("example", "1", cells, True)

    Bars.coverage = coverage
    plugin.Published = Bars
    plugin.DAL_PROVIDERS["sample"] = Bars
    monkeypatch.setattr(
        "joseph_dal.daily._entry_points",
        lambda group: [
            EntryPoint(name="sample", value=f"{plugin.__name__}:Published", group=group)
        ],
    )
    sample = dict(row(), timestamp="2024-01-02T10:00:00+00:00")
    items = [sample, dict(sample)] if case == "duplicate" else [sample]
    if case == "absent":
        items = [dict(sample, timestamp="2024-01-02T12:00:00+00:00")]
    if case == "filter":
        items = [dict(sample, timestamp="2024-01-02T12:00:00+00:00"), sample]
    publish(tmp_path, "one", *items)
    receipt = next(tmp_path.glob("*/one/receipt.json"))
    record = RevisionRecord.from_json(receipt.read_text())
    replacement = RevisionRecord(
        capability_id="future-bar-minute",
        schema_version="1",
        source="example",
        revision_id="one",
        files=record.files,
        content_digest=RevisionRecord.compute_content_digest(
            "future-bar-minute", "1", "example", record.files
        ),
    )
    receipt.write_text(replacement.to_json())
    status = main(
        [
            "bars",
            "--capability",
            "future-bar-minute",
            "--interval",
            "5",
            "--provider",
            "sample",
            "--product",
            "A",
            "--symbol",
            "X.A1",
            "--start",
            "2024-01-02T09:00:00+00:00",
            "--end",
            "2024-01-02T11:00:00+00:00",
            "--cache-dir",
            str(tmp_path),
        ]
        + (["--require-field", "open_interest"] if case == "field" else [])
    )
    result = json.loads(capsys.readouterr().out)
    assert status == (0 if case in ("present", "filter") else 1)
    assert (
        result["status"]
        == {
            "present": "complete",
            "filter": "complete",
            "absent": "gap",
            "field": "gap",
            "duplicate": "conflict",
        }[case]
    )
    if case in ("present", "filter"):
        assert result["rows"] == [sample]
    else:
        assert "rows" not in result
    if case == "absent":
        advice = result["next_step"]
        assert "exact symbol" in advice and "time interval" in advice
        assert advice.index("time interval") < advice.index("Publish")
    assert (
        result["rows_verification"],
        result["interval_completeness"],
        result["point_in_time"],
    ) == ("absent" if case == "absent" else "verified", "unknown", "unverified")


def test_daily_preflight_verifies_contract_and_receipt(daily, tmp_path):
    publish(tmp_path, "one", row(), row(NEXT))
    args = ("--cache-dir", str(tmp_path), *REQUEST)
    result = daily("--preflight", *args)
    assert result["covered_days"] == [DAY, NEXT]
    assert "rows" not in result
    assert result["receipts"] == daily(*args)["receipts"]


@pytest.mark.parametrize("mode", [(), ("--preflight",)])
def test_daily_combined_product_and_contract_gaps(daily, tmp_path, mode):
    publish(tmp_path, "one", row(), row(NEXT, symbol="X.A2"))
    third = "2024-01-04"
    result = daily(*mode, "--cache-dir", str(tmp_path), *REQUEST, third, exit_code=1)
    assert result["status"] == "gap"
    assert result["covered_days"] == [DAY]
    assert result["contract_missing_days"] == [NEXT]
    assert result["product_missing_days"] == [third]
    assert result["next_step"]
    assert "rows" not in result


@pytest.mark.parametrize("request_args", [(), REQUEST])
def test_daily_bad_capability_guides_retry(daily, request_args):
    result = daily("--capability", "contract-days", *request_args, exit_code=1)
    assert result["status"] == "unsupported"
    assert CAP in result["next_step"]
    assert "rows" not in result


@pytest.mark.parametrize(
    ("attribute", "value"),
    [("published_only", False), ("requires_expected_record", True)],
)
def test_daily_ineligible_installed_provider_is_not_queried(
    daily, monkeypatch, tmp_path, attribute, value
):
    publish(tmp_path, "one", row(), row(NEXT))
    monkeypatch.setattr(Published, attribute, value, raising=False)
    listing = daily("--list")
    assert "sample" not in listing["providers"]
    assert listing["capability_details"]["sample"][CAP]["query"] is None
    result = daily("--cache-dir", str(tmp_path), *REQUEST, exit_code=1)
    assert result["status"] == "unsupported"
    assert "rows" not in result


def test_lookup_and_repeat_on_another_contract(tmp_path, query):
    publish(tmp_path, "one", row(), row(NEXT))
    publish(tmp_path, "two", row(NEXT, "B", "X.B2"))
    assert query(listing=True)["providers"]["sample"]["schema"] == "1"
    first = query(DAY, NEXT)
    assert first["status"] == "complete"
    assert first["rows"] == [row(), row(NEXT)]
    assert first["receipts"][0]["revision_id"] == "one"
    for _ in range(2):
        second = query(NEXT, symbol="X.B2", product="B")
        assert second["rows"] == [row(NEXT, "B", "X.B2")]
        assert second["receipts"][0]["revision_id"] == "two"


@pytest.mark.parametrize("different_contract", [False, True])
def test_missing_day_or_wrong_contract_is_not_success(tmp_path, query, different_contract):
    publish(tmp_path, "one", row())
    if different_contract:
        publish(tmp_path, "two", row(NEXT, symbol="X.A2"))
    result = query(DAY, NEXT)
    assert result["status"] == "gap"
    assert result["missing_days"] == [NEXT]
    assert result["symbol"] == "X.A1"
    assert result["next_step"] and "rows" not in result


@pytest.mark.parametrize("in_one_revision", [False, True])
def test_conflicts_fail_closed(tmp_path, query, in_one_revision):
    other = dict(row(), close=99)
    if in_one_revision:
        publish(tmp_path, "one", row(), other)
    else:
        publish(tmp_path, "one", row())
        publish(tmp_path, "two", other)
    result = query(DAY)
    assert result["status"] == "conflict"
    if in_one_revision:
        assert "multiple rows" in result["next_step"]
    assert "rows" not in result


def test_reject_acquiring_provider(monkeypatch, query):
    monkeypatch.setattr(Published, "published_only", False)
    assert not query(listing=True)["providers"]
    assert query(DAY)["status"] == "unsupported"


def test_record_required_provider_and_damaged_file(monkeypatch, query, tmp_path):
    publish(tmp_path, "one", row())
    with monkeypatch.context() as context:
        context.setattr(Published, "requires_expected_record", True, raising=False)
        assert query(DAY)["status"] == "unsupported"
    next(tmp_path.glob("*/one/data")).write_bytes(b"damaged")
    result = query(DAY)
    assert result["status"] in ("error", "gap")
    assert "rows" not in result


def test_suffix_miss_recommends_emitted_symbol_before_republication(tmp_path, query):
    publish(tmp_path, "one", row())
    miss = query(DAY, symbol="A1.X")
    assert miss["status"] == "gap" and miss["coverage_level"] == "contract"
    assert "rows" not in miss
    hint = miss["next_step"]
    assert "exact symbol" in hint
    assert hint.index("EX.PRODUCT1") < hint.index("Publish")
    assert query(DAY, symbol="X.A1")["status"] == "complete"
    product_gap = query(NEXT)
    assert product_gap["coverage_level"] == "product"
    assert "EX.PRODUCT1" not in product_gap["next_step"]


@pytest.mark.parametrize("duplicate", [True, False])
def test_daily_refuses_ambiguous_or_mismatched_entry_point(daily, plugin, monkeypatch, duplicate):
    def installed(group):
        entry = EntryPoint(name="sample", value=f"{plugin.__name__}:Published", group=group)
        return [entry, entry] if duplicate else [entry]

    if not duplicate:
        monkeypatch.setattr(plugin, "Published", object)
    monkeypatch.setattr("joseph_dal.daily._entry_points", installed)
    result = daily(*REQUEST, exit_code=1)
    assert result["status"] == "error"
    assert "rows" not in result


def test_daily_refuses_ambiguous_cache_on_preflight(daily, tmp_path):
    publish(tmp_path, "one", row(), row(NEXT))
    publish(tmp_path, "two", dict(row(), close=19))
    result = daily("--preflight", "--cache-dir", str(tmp_path), *REQUEST, exit_code=1)
    assert result["status"] == "conflict"
    assert "rows" not in result


def test_bars_supports_spot_bar_minute(plugin, monkeypatch, capsys, tmp_path):
    class Bars(Published):
        supported_intervals = (1, 5)
        capabilities = (
            CapabilityDeclaration(
                capability_id="spot-bar-minute",
                schema_version="1",
                source="example",
                history_mode="by_date",
            ),
        )

        @staticmethod
        def iter_events(revision, capability):
            for item in json.loads(revision.read_bytes("data")):
                yield (
                    CoverageCell(
                        capability,
                        date.fromisoformat(item["day"]),
                        item["symbol"],
                        1,
                    ),
                    datetime.fromisoformat(item["known_at"]),
                    item,
                )

        @classmethod
        def coverage(cls, revision):
            return Coverage(
                "example",
                "1",
                frozenset(cell for cell, _, _ in cls.iter_events(revision, "spot-bar-minute")),
                True,
            )

    plugin.Published = Bars
    plugin.DAL_PROVIDERS["sample"] = Bars
    monkeypatch.setattr(
        "joseph_dal.daily._entry_points",
        lambda group: [
            EntryPoint(name="sample", value=f"{plugin.__name__}:Published", group=group)
        ],
    )
    sample = dict(row(), timestamp="2024-01-02T10:00:00+00:00")
    publish(tmp_path, "one", sample)
    receipt = next(tmp_path.glob("*/one/receipt.json"))
    record = RevisionRecord.from_json(receipt.read_text())
    replacement = RevisionRecord(
        capability_id="spot-bar-minute",
        schema_version="1",
        source="example",
        revision_id="one",
        files=record.files,
        content_digest=RevisionRecord.compute_content_digest(
            "spot-bar-minute", "1", "example", record.files
        ),
    )
    receipt.write_text(replacement.to_json())
    status = main(
        [
            "bars",
            "--capability",
            "spot-bar-minute",
            "--interval",
            "1",
            "--provider",
            "sample",
            "--product",
            "A",
            "--symbol",
            "X.A1",
            "--start",
            "2024-01-02T09:00:00+00:00",
            "--end",
            "2024-01-02T11:00:00+00:00",
            "--cache-dir",
            str(tmp_path),
        ]
    )
    result = json.loads(capsys.readouterr().out)
    assert status == 0, result
    assert result["rows"] == [sample]


def test_bars_missing_days_keep_local_coverage_not_utc_instants(bars_query):
    rows = [dict(row(), timestamp=f"{DAY}T06:{minute}:00+08:00") for minute in (35, 40)]
    code, result = bars_query(
        rows, f"{DAY}T06:30:00+08:00", f"{DAY}T07:30:00+08:00", "--require-field", "open_interest"
    )
    assert code == 1
    assert result["field_gaps"] == {
        "2024-01-01T22:35:00+00:00": ["open_interest"],
        "2024-01-01T22:40:00+00:00": ["open_interest"],
    }
    assert result["missing_days"] == [DAY]
    assert "rows" not in result


@pytest.mark.parametrize("extra", [("--provider", "unknown"), ("--capability", "contract-bar-5m")])
def test_bars_unsupported_guides_to_discovery(bars_query, extra):
    code, result = bars_query([row()], f"{DAY}T09:00:00Z", f"{DAY}T10:00:00Z", *extra)
    assert code == 1
    assert result["status"] == "unsupported"
    assert "joseph-dal daily --list" in result["next_step"]
    assert "installed_capabilities" in result["next_step"]
    assert "future-bar-minute" in result["next_step"]


def test_capability_suggestions_use_installed_declarations_without_cache(daily, monkeypatch):
    name = "other-series"
    declaration = CapabilityDeclaration(
        capability_id=name, schema_version="1", source="example", history_mode="by_date"
    )
    monkeypatch.setattr(Published, "capabilities", (*Published.capabilities, declaration))
    monkeypatch.setattr("joseph_dal.daily.select_preflight", lambda *a, **kw: pytest.fail("cache"))
    unknown = daily("--capability", "other-serie", *REQUEST, exit_code=1)
    assert unknown["status"] == "unsupported"
    assert unknown["reason"] == "unregistered_capability"
    assert unknown["suggestions"] == [name]
    registered = daily("--capability", name, *REQUEST, exit_code=1)
    assert registered["status"] == "unsupported"
    assert registered["reason"] == "unsupported_capability"
    assert "suggestions" not in registered


def test_example_capability_hint_uses_explicit_module(plugin, monkeypatch, capsys):
    monkeypatch.setattr(
        "joseph_dal.daily._entry_points", lambda group: pytest.fail("unrelated discovery")
    )
    monkeypatch.setattr(
        sys,
        "argv",
        [str(SCRIPT), "--module", plugin.__name__, "--list", "--capability", "future-ba"],
    )
    with pytest.raises(SystemExit) as exc:
        runpy.run_path(str(SCRIPT), run_name="__main__")
    assert exc.value.code == 1
    assert json.loads(capsys.readouterr().out)["suggestions"] == [CAP]


def test_list_includes_row_schema_without_activating_factory(daily, plugin, monkeypatch):
    from joseph_dal.row_provider import RowProviderFactory

    def create(*, source_record):
        pytest.fail("listing must not activate the source")

    factory = RowProviderFactory("costs", "execution-costs", create)
    monkeypatch.setattr(plugin, "factory", factory, raising=False)
    monkeypatch.setitem(plugin.DAL_PROVIDERS, "costs", factory)
    monkeypatch.setattr(
        "joseph_dal.daily._entry_points",
        lambda group: [
            EntryPoint(name="sample", value=f"{plugin.__name__}:Published", group=group),
            EntryPoint(name="costs", value=f"{plugin.__name__}:factory", group=group),
        ],
    )
    listing = daily("--list")
    assert "sample" in listing["installed_capabilities"]
    assert listing["capability_details"]["costs"]["execution-costs"] == {
        "schema": "1",
        "query": None,
    }


@pytest.mark.parametrize(
    "conflict", [None, "instrument_only", "instrument", "product_subject", "coverage"]
)
def test_spot_minute_symbol_only_query_uses_exact_symbol_coverage(
    plugin, monkeypatch, capsys, tmp_path, conflict
):
    class Bars(Published):
        supported_intervals = (5,)
        capabilities = (
            CapabilityDeclaration(
                capability_id="spot-bar-minute",
                schema_version="1",
                source="example",
                history_mode="by_date",
            ),
        )

        @staticmethod
        def iter_events(revision, capability):
            for item in json.loads(revision.read_bytes("data")):
                yield (
                    CoverageCell(
                        capability,
                        date.fromisoformat(item["day"]),
                        item.get("symbol", item["instrument"]),
                        5,
                    ),
                    datetime.fromisoformat(item["known_at"]),
                    item,
                )

        @classmethod
        def coverage(cls, revision):
            return Coverage(
                "example",
                "1",
                frozenset(cell for cell, _, _ in cls.iter_events(revision, "spot-bar-minute")),
                True,
            )

    plugin.Published = Bars
    plugin.DAL_PROVIDERS["sample"] = Bars
    monkeypatch.setattr(
        "joseph_dal.daily._entry_points",
        lambda group: [
            EntryPoint(name="sample", value=f"{plugin.__name__}:Published", group=group)
        ],
    )
    sample = {
        "day": DAY,
        "symbol": "EX.A1",
        "instrument": "EX.A1",
        "timestamp": "2024-01-02T02:30:00+00:00",
        "known_at": "2024-01-02T02:30:00+00:00",
        "close": 10,
    }
    if conflict == "instrument_only":
        sample.pop("symbol")
    elif conflict == "instrument":
        sample["instrument"] = "EX.OTHER"
    elif conflict == "product_subject":
        sample.update(product="A", subject="B")
    elif conflict == "coverage":
        sample["symbol"] = "EX.OTHER"
    publish(tmp_path, "one", sample)
    receipt = next(tmp_path.glob("*/one/receipt.json"))
    record = RevisionRecord.from_json(receipt.read_text())
    receipt.write_text(
        RevisionRecord(
            capability_id="spot-bar-minute",
            schema_version="1",
            source="example",
            revision_id="one",
            files=record.files,
            content_digest=RevisionRecord.compute_content_digest(
                "spot-bar-minute", "1", "example", record.files
            ),
        ).to_json()
    )
    status = main(
        [
            "bars",
            "--capability",
            "spot-bar-minute",
            "--interval",
            "5",
            "--provider",
            "sample",
            "--symbol",
            "EX.A1",
            "--start",
            "2024-01-02T02:00:00+00:00",
            "--end",
            "2024-01-02T03:00:00+00:00",
            "--cache-dir",
            str(tmp_path),
        ]
    )
    result = json.loads(capsys.readouterr().out)
    if conflict in (None, "instrument_only"):
        assert status == 0, result
        assert result["rows"] == [sample]
    else:
        assert status == 1, result
        assert result["status"] == ("gap" if conflict == "coverage" else "error")
        assert "rows" not in result


def test_spot_minute_query_reads_row_store_without_synthetic_timestamp(
    plugin, monkeypatch, capsys, tmp_path
):
    from joseph_dal.row_provider import RowProviderSpec
    from joseph_dal.row_registration import register_row_provider
    from joseph_dal.schemas import default_registry

    cell = CoverageCell("spot-bar-minute", date(2024, 1, 2), "EX.A1", 5)
    row = {
        "day": date(2024, 1, 2),
        "symbol": "EX.A1",
        "instrument": "EX.A1",
        "bar_timestamp": "2024-01-02T10:25:00+08:00",
        "known_at": "2024-01-02T10:30:00+08:00",
        "close": 10.0,
    }
    spec = RowProviderSpec(
        "sample",
        "spot-bar-minute",
        ("bar_timestamp", "instrument", "close"),
        ("close",),
        lambda row: cell,
        lambda cells: [row],
        transports=("file",),
        supported_intervals=(5,),
    )
    provider = register_row_provider(
        spec, registry=default_registry(), published_only=True, week=lambda: date(2024, 1, 8)
    ).provider
    target = tmp_path / ("provider-" + sha256(b"sample").hexdigest())
    target.mkdir()
    assert len(tuple(provider().acquire(frozenset({cell}), target_dir=target))) == 1
    plugin.Published = provider
    plugin.DAL_PROVIDERS["sample"] = provider
    monkeypatch.setattr(
        "joseph_dal.daily._entry_points",
        lambda group: [
            EntryPoint(name="sample", value=f"{plugin.__name__}:Published", group=group)
        ],
    )
    status = main(
        [
            "bars",
            "--capability",
            "spot-bar-minute",
            "--interval",
            "5",
            "--provider",
            "sample",
            "--symbol",
            "EX.A1",
            "--start",
            "2024-01-02T10:00:00+08:00",
            "--end",
            "2024-01-02T11:00:00+08:00",
            "--cache-dir",
            str(tmp_path),
        ]
    )
    result = json.loads(capsys.readouterr().out)
    assert status == 0, result
    assert result["rows"][0]["symbol"] == "EX.A1"
    assert result["rows"][0]["known_at"] == "2024-01-02T10:30:00+08:00"
