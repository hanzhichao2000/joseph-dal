"""Request-scoped sink for plugin-reported transport attempts and live clients.

ContextVar values do not propagate to worker threads; reporting must happen on the
thread that runs ``fetch``.
"""

from __future__ import annotations

from collections.abc import Iterator
from contextlib import contextmanager
from contextvars import ContextVar
from typing import Any, Literal

Outcome = Literal["ok", "failed"]
AttemptKind = Literal["page", "retry", "initial"]


class CounterSink:
    def __init__(self) -> None:
        self.attempts = 0
        self.ok = 0
        self.failed = 0
        self.pages = 0
        self.retries = 0
        self.initial = 0
        self.by_endpoint: dict[str, int] = {}
        self.batch_min = 0
        self.batch_max = 0
        self.batch_sum = 0
        self.live_client_constructions = 0
        self.dispatches = 0
        self.observed_dispatches = 0
        self._dispatch_starts: list[int] = []

    def begin_dispatch(self) -> None:
        self._dispatch_starts.append(self.attempts)
        self.dispatches += 1

    def end_dispatch(self) -> None:
        start = self._dispatch_starts.pop()
        if self.attempts > start:
            self.observed_dispatches += 1

    def record_attempt(
        self, endpoint: str, outcome: Outcome, kind: AttemptKind, batch_size: int
    ) -> None:
        if self.attempts == 0 or batch_size < self.batch_min:
            self.batch_min = batch_size
        if self.attempts == 0 or batch_size > self.batch_max:
            self.batch_max = batch_size
        self.attempts += 1
        self.batch_sum += batch_size
        self.by_endpoint[endpoint] = self.by_endpoint.get(endpoint, 0) + 1
        if outcome == "ok":
            self.ok += 1
        else:
            self.failed += 1
        if kind == "page":
            self.pages += 1
        elif kind == "retry":
            self.retries += 1
        else:
            self.initial += 1

    def record_construction(self) -> None:
        self.live_client_constructions += 1

    def summary(self) -> dict[str, Any]:
        return {
            "attempts": self.attempts,
            "by_outcome": {"ok": self.ok, "failed": self.failed},
            "by_endpoint": dict(self.by_endpoint),
            "pages": self.pages,
            "retries": self.retries,
            "initial": self.initial,
            "batch_sizes": {
                "min": self.batch_min,
                "max": self.batch_max,
                "sum": self.batch_sum,
            },
            "live_client_constructions": self.live_client_constructions,
            "dispatches": self.dispatches,
            "observed_dispatches": self.observed_dispatches,
            "measured": self.observed_dispatches == self.dispatches,
        }


_SINK: ContextVar[CounterSink | None] = ContextVar("source_counter_sink", default=None)


@contextmanager
def source_counter_scope() -> Iterator[CounterSink]:
    """Yield the active sink in this context, or create one when none is active."""
    existing = _SINK.get()
    if existing is not None:
        yield existing
        return
    sink = CounterSink()
    token = _SINK.set(sink)
    try:
        yield sink
    finally:
        _SINK.reset(token)


def report_transport_attempt(
    endpoint: str, outcome: Outcome, kind: AttemptKind, batch_size: int
) -> None:
    """Report one physical vendor transport request at the plugin sending boundary."""
    if not isinstance(endpoint, str) or not endpoint or "://" in endpoint or "@" in endpoint:
        raise ValueError("endpoint must be an endpoint class or name without URL credentials")
    if outcome not in ("ok", "failed"):
        raise ValueError(f"invalid transport outcome: {outcome!r}")
    if kind not in ("page", "retry", "initial"):
        raise ValueError(f"invalid transport attempt kind: {kind!r}")
    if type(batch_size) is not int or batch_size < 0:
        raise ValueError("batch_size must be a non-negative integer")
    sink = _SINK.get()
    if sink is not None:
        sink.record_attempt(endpoint, outcome, kind, batch_size)


def report_live_client_construction() -> None:
    """Report construction of one live vendor client at the plugin."""
    sink = _SINK.get()
    if sink is not None:
        sink.record_construction()
