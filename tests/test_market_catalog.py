from copy import deepcopy

import pytest

from joseph_dal.market_catalog import completeness, member_digest, resolve


def record(**overrides):
    row = {
        "identity": "id1",
        "symbol": "510000.SH",
        "asset": "etf",
        "exchange": "SH",
        "start": "2010-01-01",
        "end": None,
        "through": "2020-12-31",
        "known_at": "2010-01-01T00:00:00+00:00",
        "clock": "verified",
        "source": "a",
        "pin": "p1",
    }
    row.update(overrides)
    return row


def run(rows, day="2020-01-01", **kwargs):
    return resolve(rows, day, "etf", "SH", **kwargs)


def test_listing_delisting_and_open_end():
    rows = [
        record(identity="future", symbol="future", start="2021-01-01", through="2022-01-01"),
        record(identity="delist", symbol="delist", end="2020-01-02"),
        record(identity="unknown", symbol="unknown", through=None),
        record(identity="loose", symbol="loose", start=None),
    ]
    result = run(rows)
    assert [x["identity"] for x in result["members"]] == ["delist"]
    assert {x["identity"] for x in result["unknown"]} == {"unknown", "loose"}
    assert run([rows[1]], "2020-01-02")["excluded"] == [rows[1]]


def test_asset_types_and_unknown_classification():
    rows = [
        record(identity="gold", symbol="gold"),
        record(identity="bond", symbol="bond"),
        record(identity="lof", symbol="lof", asset="lof"),
        record(identity="unknown", symbol="unknown", asset=None),
    ]
    result = run(rows)
    assert {r["identity"] for r in result["members"]} == {"gold", "bond"}
    assert result["excluded"] == [rows[2]]
    assert result["unknown"] == [rows[3]]
    assert resolve([record(asset="index")], "2020-01-01", "index", "SH")["members"]
    assert resolve([record(asset="futures")], "2020-01-01", "futures", "SH")["members"]
    with pytest.raises(ValueError):
        resolve([], "2020-01-01", "lof", "SH")


def test_reuse_and_identity_conflicts_are_isolated():
    rows = [record(), record(identity="id2"), record(identity="id3", symbol="ok")]
    result = run(rows)
    assert len(result["conflicts"]) == 2
    assert [r["identity"] for r in result["members"]] == ["id3"]
    earlier = record(identity="id2", end="2019-01-01")
    assert run([rows[0], earlier])["members"] == [rows[0]]
    assert len(run([record(), record(symbol="other", source="b")])["conflicts"]) == 2


def test_cutoff_revisions_and_field_clocks():
    old = record(end="2021-01-01")
    late = record(end="2019-01-01", known_at="2022-01-01T00:00:00+00:00", pin="p2")
    assert run([old, late], as_of="2020-01-02T00:00:00+00:00")["members"] == [old]
    assert not run([old, late], as_of="2023-01-02T00:00:00+00:00")["members"]
    fields = {
        k: "2010-01-01T00:00:00+00:00"
        for k in ("identity", "symbol", "asset", "exchange", "start", "end", "through")
    }
    fields["symbol"] = "2021-01-01T00:00:00+00:00"
    row = record(field_known_at=fields)
    assert run([row], as_of="2020-01-02T00:00:00+00:00")["excluded"] == [row]
    row = record(clock="observed")
    assert run([row], as_of="2020-01-02T00:00:00+00:00")["unknown"] == [row]
    with pytest.raises(ValueError):
        run([], as_of="2020-01-01T00:00:00")


def test_empty_receipt_and_independent_binding():
    result = run([])
    receipt = {
        "verified": True,
        "independent": True,
        "delisted_covered": True,
        "source": "audit",
        "pin": "p",
        "day": "2020-01-01",
        "asset": "etf",
        "exchange": "SH",
        "members_sha256": member_digest([]),
        "clock": "verified",
        "known_at": "2019-12-31T00:00:00+00:00",
    }
    assert completeness(
        result,
        receipt,
        day="2020-01-01",
        asset="etf",
        exchange="SH",
        as_of="2020-01-01T00:00:00+00:00",
    )
    for key in ("independent", "verified", "delisted_covered"):
        changed = deepcopy(receipt)
        changed[key] = False
        assert not completeness(result, changed, day="2020-01-01", asset="etf", exchange="SH")
    assert not completeness(
        run([record(through=None)]),
        receipt,
        day="2020-01-01",
        asset="etf",
        exchange="SH",
    )


def test_duplicate_sources_count_one_and_retain_evidence():
    first = record(source="a", pin="a1")
    second = record(source="b", pin="b1")
    one = run([first, second])
    reversed_result = run([second, first])
    assert one["members"] == reversed_result["members"] == [first]
    assert one["excluded"] == [second]
    assert member_digest(one["members"]) == member_digest([first, second])
    assert len(run([first, record(source="b", start="2011-01-01")])["conflicts"]) == 2


def test_changed_start_is_not_assumed_to_be_a_new_interval_or_old_truth():
    old = record(start="2010-01-01")
    corrected = record(
        start="2021-01-01", through="2022-12-31", known_at="2022-01-01T00:00:00+00:00", pin="p2"
    )
    assert run([old, corrected], as_of="2020-01-02T00:00:00+00:00")["members"] == [old]
    result = run([old, corrected], as_of="2023-01-02T00:00:00+00:00")
    assert result["members"] == []
    assert result["unknown"] == [old, corrected]
    # An unverified later claim cannot silently replace an earlier verified one.
    corrected["clock"] = "observed"
    result = run([old, corrected], as_of="2023-01-02T00:00:00+00:00")
    assert result["members"] == []
    assert len(result["unknown"]) == 2


def test_large_roster_has_bounded_identity_comparisons():
    class Counted(str):
        comparisons = 0
        __hash__ = str.__hash__

        def __eq__(self, other):
            type(self).comparisons += 1
            return super().__eq__(other)

    rows = [record(identity=Counted(f"id-{i}"), symbol=Counted(f"sym-{i}")) for i in range(3000)]
    result = run(rows)
    assert len(result["members"]) == 3000
    assert not result["unknown"] and not result["conflicts"]
    assert Counted.comparisons < 30000


@pytest.mark.parametrize(
    "other",
    [
        {"end": "2020-01-01"},
        {"start": "2020-01-02", "through": "2021-01-01"},
        {"asset": "lof"},
    ],
    ids=["delisted", "future-listing", "different-classification"],
)
def test_conflicting_sources_cannot_certify_history(other):
    from joseph_dal_lake.market_plan import _history

    first = record()
    second = record(source="b", pin="b", **other)
    proof = {
        "verified": True,
        "independent": True,
        "delisted_covered": True,
        "source": "audit",
        "pin": "proof",
        "day": "2020-01-01",
        "asset": "etf",
        "exchange": "SH",
        "members_sha256": member_digest([first]),
        "clock": "verified",
        "known_at": "2019-01-01T00:00:00+00:00",
    }
    catalog = run([first, second], as_of="2020-01-01T16:00:00+00:00")
    assert not catalog["members"]
    assert len(catalog["conflicts"]) == 2
    assert not completeness(catalog, proof, day="2020-01-01", asset="etf", exchange="SH")
    demand = {
        "asset": "etf",
        "fields": ["close"],
        "frequency": "1d",
        "adjustment": "raw",
        "purpose": "research",
        "sources": ["a"],
    }
    inventory = {
        "symbol": first["symbol"],
        "adjustment": "raw",
        "frequency": "1d",
        "purpose": "research",
        "verified_fields": ["close"],
        "registered": True,
        "readback": True,
        "pin": "inventory",
        "clock": "verified",
        "field_known_at": {"close": "2019-01-01T00:00:00+00:00"},
    }
    snapshot = {
        "history": {
            "SH": {
                "2020-01-01": {
                    "records": [first, second],
                    "proof": proof,
                    "verified_inventory": {"a": {"id1": inventory}},
                }
            }
        }
    }
    history = _history(
        demand, "SH", {"2020-01-01": "open"}, snapshot, "2020-01-01T16:00:00+00:00", True
    )
    assert history["verified"] == 0
    assert history["complete"] is False
    assert history["expected"] is None


def test_cross_source_conflicts_respect_visibility_and_revisions():
    first = record()
    future = record(source="b", asset="lof", known_at="2021-01-01T00:00:00+00:00")
    before = run([first, future], as_of="2020-01-01T16:00:00+00:00")
    assert before["members"] == [first] and not before["conflicts"]
    after = run([first, future], as_of="2021-01-01T00:00:00+00:00")
    assert len(after["conflicts"]) == 2
    replacement = record(source="b", asset="etf", known_at="2022-01-01T00:00:00+00:00", pin="new")
    assert (
        len(run([first, future, replacement], as_of="2021-06-01T00:00:00+00:00")["conflicts"]) == 2
    )
    assert len(run([first, future, replacement], as_of="2023-01-01T00:00:00+00:00")["members"]) == 1
    observed = record(source="b", asset="lof", clock="observed")
    unknown = run([first, observed], as_of="2020-01-01T16:00:00+00:00")
    assert not unknown["members"] and len(unknown["unknown"]) == 2


def test_classification_conflict_is_by_stable_identity_not_just_symbol():
    first = record()
    other = record(source="b", asset="lof", symbol="renamed")
    result = run([first, other])
    assert not result["members"]
    assert len(result["conflicts"]) == 2


def test_code_with_different_asset_and_identity():
    rows = [record(), record(identity="other", asset="lof", source="b")]
    result = run(rows)
    assert not result["members"] and len(result["conflicts"]) == 2


def test_unclassified_future_version_does_not_change_past():
    future = record(asset=None, known_at="2021-01-01T00:00:00+00:00")
    result = run([record(), future], as_of="2020-04-01T00:00:00+00:00")
    assert (
        result["members"] == [record()] and result["excluded"] == [future] and not result["unknown"]
    )
