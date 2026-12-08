from __future__ import annotations

import hashlib
import json
from datetime import date
from pathlib import Path
from typing import Any

import pytest
from joseph_dal_cnequity.etf_inventory import write_dividend_evidence

from joseph_dal.protocols import Window

_SYMBOL = "ETF.TEST"
_NOTICE_DIGEST = "a" * 64
_WINDOW = Window(start=date(2024, 1, 2), end=date(2024, 1, 8))


def _event() -> dict[str, Any]:
    return {
        "symbol": _SYMBOL,
        "ex_date": "2024-01-04",
        "record_date": "2024-01-03",
        "payment_date": "2024-01-08",
        "cash_yuan_per_unit": "0.041",
        "publication_date": "2024-01-02",
        "notice_url": "https://example.org/fund-distribution.pdf",
        "notice_sha256": _NOTICE_DIGEST,
    }


def _inventory() -> dict[str, Any]:
    return {
        "schema_version": 1,
        "corporate_actions_revision": "actions-revision",
        "coverage": [
            {
                "symbol": _SYMBOL,
                "start": "2024-01-02",
                "end": "2024-01-08",
                "checked_sources": ["issuer announcements"],
            }
        ],
        "events": [_event()],
        "boundary_events": [],
    }


def _published() -> dict[str, Any]:
    return {
        "symbol": _SYMBOL,
        "ex_date": "2024-01-04",
        "payment_date": "2024-01-08",
        "cash_dividend": 0.040999999999999995,
        "action_type": "cash_dividend",
        "payment_source": f"fund_notice:exchange:notice:sha256:{_NOTICE_DIGEST}",
    }


def _write(
    tmp_path: Path,
    inventory: dict[str, Any],
    rows: list[dict[str, Any]],
    *,
    digest: str | None = None,
) -> bytes:
    path = tmp_path / "reviewed.json"
    content = json.dumps(inventory).encode()
    path.write_bytes(content)
    write_dividend_evidence(
        source_rows=rows,
        destination=tmp_path,
        inventory_path=path,
        inventory_digest=digest if digest is not None else hashlib.sha256(content).hexdigest(),
        actions_revision="actions-revision",
        symbols=(_SYMBOL,),
        window=_WINDOW,
    )
    return content


def test_dividend_artifact_uses_reviewed_cny_amount_and_retains_boundary(tmp_path: Path) -> None:
    inventory = _inventory()
    inventory["boundary_events"] = [
        _event()
        | {"record_date": "2024-01-08", "ex_date": "2024-01-09", "payment_date": "2024-01-11"}
    ]
    content = _write(tmp_path, inventory, [_published()])
    assert json.loads((tmp_path / "dividends.json").read_text()) == {
        "schema_version": 1,
        "currency": "CNY",
        "amount_basis": "per_unit",
        "events": [_event()],
    }
    assert (tmp_path / "dividend-inventory.json").read_bytes() == content


def test_reviewed_zero_publishes_typed_empty_but_rejects_false_zero(tmp_path: Path) -> None:
    inventory = _inventory() | {"events": []}
    _write(tmp_path, inventory, [])
    artifact = json.loads((tmp_path / "dividends.json").read_text())
    assert (artifact["currency"], artifact["amount_basis"], artifact["events"]) == (
        "CNY",
        "per_unit",
        [],
    )
    with pytest.raises(ValueError, match="unexpected published dividend"):
        _write(tmp_path, inventory, [_published()])
    with pytest.raises(ValueError, match="coverage symbols mismatch"):
        _write(tmp_path, inventory | {"coverage": []}, [])


@pytest.mark.parametrize(
    ("rows", "error"),
    [
        ([], "missing reviewed events"),
        ([_published(), _published()], "duplicate published"),
        ([_published() | {"ex_date": "2024-01-05"}], "unexpected published"),
        ([_published() | {"cash_dividend": 0.08}], "cash amount differs"),
        ([_published() | {"payment_date": "2024-01-05"}], "payment date differs"),
        ([_published() | {"cash_dividend": "Infinity"}], "finite and positive"),
        ([_published() | {"payment_source": "notice:sha256:" + "b" * 64}], "notice hash differs"),
    ],
)
def test_rejects_source_event_mismatches(
    tmp_path: Path, rows: list[dict[str, Any]], error: str
) -> None:
    with pytest.raises(ValueError, match=error):
        _write(tmp_path, _inventory(), rows)
    assert not (tmp_path / "dividends.json").exists()


def test_rejects_inventory_digest_revision_and_coverage_drift(tmp_path: Path) -> None:
    inventory = _inventory()
    with pytest.raises(ValueError, match="digest mismatch"):
        _write(tmp_path, inventory, [_published()], digest="b" * 64)
    with pytest.raises(ValueError, match="revision mismatch"):
        _write(tmp_path, inventory | {"corporate_actions_revision": "advanced"}, [_published()])
    inventory["coverage"][0]["end"] = "2024-01-07"
    with pytest.raises(ValueError, match="coverage window mismatch"):
        _write(tmp_path, inventory, [_published()])


def test_rejects_duplicate_or_conflicting_reviewed_cash_events(tmp_path: Path) -> None:
    inventory = _inventory() | {"events": [_event(), _event() | {"cash_yuan_per_unit": "0.05"}]}
    with pytest.raises(ValueError, match="duplicate or conflicting reviewed"):
        _write(tmp_path, inventory, [_published()])


def test_pre_window_ex_date_with_in_window_payment_is_unsupported(tmp_path: Path) -> None:
    inventory = _inventory() | {
        "boundary_events": [
            _event()
            | {
                "publication_date": "2023-12-26",
                "record_date": "2023-12-28",
                "ex_date": "2023-12-29",
            }
        ]
    }
    with pytest.raises(ValueError, match="unsupported dividend boundary"):
        _write(tmp_path, inventory, [_published()])
