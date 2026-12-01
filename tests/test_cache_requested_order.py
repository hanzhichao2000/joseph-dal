from test_preflight import revision
from test_preflight_cache import Provider, cell

from joseph_dal.preflight import SourceSpec
from joseph_dal.preflight_cache import cached_preflight


def test_requested_order_and_duplicates_do_not_change_coverage(tmp_path):
    retained = tmp_path / "retained"
    retained.mkdir()
    pin = revision(retained / "pin", ["2024-01-03", "2024-01-02"])
    (pin.root / "receipt.json").write_text(pin.receipt)
    provider = Provider()
    result = cached_preflight([cell(3), cell(2), cell(3)], SourceSpec(provider), retained)
    assert result.revisions[0].scope == frozenset({cell(2), cell(3)})
    assert provider.requests == []
