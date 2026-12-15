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

CAP = "contract-day"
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
                CoverageCell(capability, day, row["product"]),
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
    assert "sample" not in daily("--list")["providers"]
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
