"""Shared pure primitives for futures eligibility and stable score ordering."""

from datetime import date
from typing import TypeVar

_T = TypeVar("_T")


def active(listed: date, expiry: date, listing_day: date, expiry_day: date) -> bool:
    return listed <= listing_day and expiry >= expiry_day


def order_scores(candidates: list[_T], scores: list[float]) -> list[_T]:
    """Order descending while preserving the caller's tie order."""
    if len(candidates) != len(scores):
        raise ValueError("candidate and score counts differ")
    return [candidates[i] for i in sorted(range(len(scores)), key=scores.__getitem__, reverse=True)]
