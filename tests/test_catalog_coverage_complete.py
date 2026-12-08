from datetime import date

from joseph_dal.coverage import Coverage, CoverageCell


def test_coverage_completeness_is_explicit_and_defaults_false():
    cell = CoverageCell("contract-catalog", date(2024, 1, 2), "CFFEX.IF")
    sparse = Coverage("source", "1", frozenset({cell}), True)
    complete = Coverage("source", "1", frozenset({cell}), True, complete=True)
    assert sparse.complete is False
    assert complete.complete is True
