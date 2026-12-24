"""Admission context vocabulary and derived-window conflict tests."""

from __future__ import annotations

from datetime import UTC, datetime
from hashlib import sha256
from pathlib import Path

import pytest
from test_capability_admission import (
    DAY,
    NEXT,
    STAMP,
    _authority_revision,
    _event_revision,
    _file_provider,
    _request,
)

from joseph_dal import (
    AdmissionContext,
    AdmissionError,
    AdmissionRequest,
    AuthorityContext,
    CoverageCell,
    admit_capabilities,
)
from joseph_dal.verify import admit_receipt_file


def test_undeclared_context_binding_and_instrument_kind_are_rejected(tmp_path: Path) -> None:
    capability = "spot-bar-minute"
    cell = CoverageCell(capability, DAY, "X", 5)
    event = (
        cell,
        STAMP,
        {"day": DAY.isoformat(), "symbol": "X", "close": 1.0},
    )
    calls: list[str] = []
    provider = _file_provider("etf", capability, [event], calls=calls)
    root = tmp_path / "revision"
    _event_revision(root, capability, [event])
    for context, message in (
        (AdmissionContext(authority_binding="future"), "authority_binding 'future'"),
        (
            AdmissionContext(instrument_kind="indx", authority_binding="standalone"),
            "instrument_kind 'indx'",
        ),
    ):
        with pytest.raises(AdmissionError, match=message):
            admit_capabilities(
                _request(
                    tmp_path,
                    {capability: {cell}},
                    {capability: ["etf"]},
                    {"etf": provider},
                    revisions={capability: [root]},
                    context=context,
                )
            )
        assert calls == []


def test_explicit_binding_cannot_downgrade_derived_futures_window(tmp_path: Path) -> None:
    capability = "spot-bar-minute"
    first = CoverageCell(capability, DAY, "X", 5)
    second = CoverageCell(capability, NEXT, "X", 5)
    first_event = (
        first,
        STAMP,
        {"day": DAY.isoformat(), "symbol": "X", "close": 1.0},
    )
    second_event = (
        second,
        datetime(2024, 1, 3, 7, tzinfo=UTC),
        {"day": NEXT.isoformat(), "symbol": "X", "close": 2.0},
    )
    cache = tmp_path / "cache"
    records = []
    for name, event in (("one", first_event), ("two", second_event)):
        namespace = cache / ("provider-" + sha256(name.encode()).hexdigest())
        records.append(_event_revision(namespace / "revision", capability, [event]))
    provider_one = _file_provider("one", capability, [first_event])
    provider_two = _file_provider("two", capability, [second_event], published_only=True)
    governed_event = (
        CoverageCell("future-bar-minute", DAY, "IF", 5),
        STAMP,
        {"day": DAY.isoformat(), "symbol": "IF", "close": 3.0},
    )
    governed_provider = _file_provider("gov", "future-bar-minute", [governed_event])
    authority_root = tmp_path / "authority"
    authority_record = _authority_revision(authority_root, records)
    authority = AuthorityContext(
        admit_receipt_file(authority_root, "receipt.json", authority_record),
        pinned=True,
    )

    def request(context: AdmissionContext) -> AdmissionRequest:
        return _request(
            tmp_path,
            {capability: {first, second}},
            {capability: ["one", "two"], "future-bar-minute": ["gov"]},
            {"one": provider_one, "two": provider_two, "gov": governed_provider},
            cache_dir=cache,
            allow_partial=True,
            authority=authority,
            context=context,
        )

    for context in (
        AdmissionContext(instrument_kind="tradable_spot"),
        AdmissionContext(instrument_kind="tradable_spot", authority_binding="futures"),
    ):
        with pytest.raises(
            AdmissionError,
            match="ambiguous published spot-bar-minute source in futures authority window",
        ):
            admit_capabilities(request(context))
    with pytest.raises(AdmissionError, match="authority_binding 'future'"):
        admit_capabilities(
            request(AdmissionContext(instrument_kind="tradable_spot", authority_binding="future"))
        )
    with pytest.raises(AdmissionError, match="conflicts with the derived futures authority window"):
        admit_capabilities(
            request(
                AdmissionContext(instrument_kind="tradable_spot", authority_binding="standalone")
            )
        )


def test_catalog_products_validation_normalization_and_merge() -> None:
    from joseph_dal.admission import _merge_context

    assert AdmissionContext().catalog_products is None
    ctx = AdmissionContext(catalog_products=["CFFEX.IF", "SHFE.rb"])
    assert ctx.catalog_products == frozenset({"CFFEX.IF", "SHFE.rb"})
    assert isinstance(ctx.catalog_products, frozenset)
    assert AdmissionContext(catalog_products=()).catalog_products == frozenset()

    for bad in (
        "CFFEX.IF",
        123,
        ("CFFEX.IF2401",),
        ("IF",),
        ("CFFEX.IF%1",),
        ("UNKNOWN.IF",),
        ("CFFEX.IF ",),
        ("",),
        (123,),
    ):
        with pytest.raises(AdmissionError, match="catalog_products"):
            AdmissionContext(catalog_products=bad)  # type: ignore[arg-type]

    base = AdmissionContext(catalog_products=frozenset({"CFFEX.IF"}))
    assert _merge_context(base, AdmissionContext()).catalog_products == frozenset({"CFFEX.IF"})
    assert _merge_context(
        base, AdmissionContext(catalog_products={"SHFE.rb"})
    ).catalog_products == (frozenset({"SHFE.rb"}))
    assert _merge_context(base, AdmissionContext(catalog_products=())).catalog_products == (
        frozenset()
    )
