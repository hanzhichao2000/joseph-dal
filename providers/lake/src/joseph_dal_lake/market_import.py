"""Plan and apply fixed-parent imports of local market observations."""

from collections.abc import Callable
from pathlib import Path

from joseph_dal.sync import _digest

from . import observations


def _key(row):
    return row["symbol"], row["day"]


def _plan(root, source, exchange, rows, parent, prior):
    incoming = observations._validate(rows, exchange)
    previous = {_key(row): row for row in observations._validate(prior, exchange)}
    present = 0
    for row in incoming:
        old = previous.get(_key(row))
        if old is not None:
            if old != row:
                raise ValueError("conflicting observation revision")
            present += 1
    return {
        "parent": parent,
        "present": present,
        "incoming": len(incoming) - present,
        "total": len(incoming),
        "digest": _digest(
            [str(Path(root).expanduser().absolute()), source, exchange, parent, incoming]
        ),
    }


def inspect_rows(root: Path, source: str, exchange: str, rows: list[dict]) -> dict:
    """Inspect the current pinned leaf without modifying it."""
    parent, prior = observations.read(root, source, exchange)
    return _plan(root, source, exchange, rows, parent, prior)


def apply_rows(
    root: Path,
    source: str,
    exchange: str,
    rows: list[dict],
    plan: dict,
    recheck: Callable[[], None],
) -> dict:
    """Recheck caller evidence immediately before append; append enforces its parent lock.

    A retry may repair registration after publication only when the current snapshot
    is the exact planned result and its recorded parent is the planned parent.
    """
    if not isinstance(plan, dict) or set(plan) != {
        "parent",
        "present",
        "incoming",
        "total",
        "digest",
    }:
        raise ValueError("invalid import plan")
    parent = plan["parent"]
    if parent is not None and (not isinstance(parent, str) or not parent):
        raise ValueError("invalid parent")
    if parent is None:
        prior = []
    else:
        read_pin, prior = observations.read(root, source, exchange, pin=parent)
        if read_pin != parent:
            raise ValueError("parent readback mismatch")
    expected_plan = _plan(root, source, exchange, rows, parent, prior)
    if expected_plan != plan or any(
        type(plan[k]) is not int for k in ("present", "incoming", "total")
    ):
        raise ValueError("stale or invalid import plan")
    incoming = observations._validate(rows, exchange)
    expected = {_key(row): row for row in prior}
    expected.update({_key(row): row for row in incoming})
    expected_rows = observations._validate(list(expected.values()), exchange)
    current, current_rows = observations.read(root, source, exchange)
    if not incoming:
        if current != parent:
            raise ValueError("stale parent snapshot")
        return {"pin": current, "added": 0, "verified": 0}
    if current != parent:
        _, _, leaf = observations._identity(root, source, exchange)
        if (
            current is None
            or observations._read_verified_manifest(leaf, current)["parent"] != parent
            or current_rows != expected_rows
        ):
            raise ValueError("stale parent snapshot")
        # append with no new coordinates repairs an interrupted registration under lock.
        append_parent = current
    else:
        append_parent = parent
    pin = observations.append(root, source, exchange, incoming, append_parent, recheck=recheck)
    read_pin, readback = observations.read(root, source, exchange, pin=pin)
    if read_pin != pin or readback != expected_rows:
        raise ValueError("published observations failed exact readback")
    if append_parent != parent:
        return {"pin": pin, "added": 0, "recovered": plan["incoming"], "verified": len(incoming)}
    return {"pin": pin, "added": plan["incoming"], "verified": len(incoming)}
