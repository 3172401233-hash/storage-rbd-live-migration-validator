"""Deterministic virtual clock and event loop.

All actors schedule callbacks on the same clock, so tests are fully
reproducible: no real sleeps, threads or wall-clock jitter.
"""

import heapq
import itertools


class VirtualClock:
    def __init__(self, start: float = 0.0):
        self._now = float(start)
        self._events = []
        self._seq = itertools.count()

    @property
    def now(self) -> float:
        return self._now

    def call_at(self, when: float, callback, *args, **kwargs):
        handle = (when, next(self._seq), callback, args, kwargs)
        heapq.heappush(self._events, handle)
        return handle

    def call_after(self, delay: float, callback, *args, **kwargs):
        return self.call_at(self._now + max(0.0, delay), callback, *args, **kwargs)

    def cancel(self, handle) -> None:
        if handle is not None:
            handle[-1]["_cancelled"] = True

    def pending(self) -> int:
        return sum(1 for ev in self._events if not ev[-1].get("_cancelled"))

    def run_until_idle(self, max_events: int = 1_000_000, deadline: float | None = None):
        processed = 0
        while self._events and processed < max_events:
            when, _, callback, args, kwargs = heapq.heappop(self._events)
            if kwargs.pop("_cancelled", False):
                continue
            if deadline is not None and when > deadline:
                heapq.heappush(self._events, (when, next(self._seq), callback, args, kwargs))
                break
            self._now = when
            callback(*args, **kwargs)
            processed += 1
        return processed

    def run_until(self, predicate, timeout: float = 1000.0, max_events: int = 1_000_000):
        limit = self._now + timeout
        processed = 0
        while not predicate() and self._events and processed < max_events:
            when, _, callback, args, kwargs = heapq.heappop(self._events)
            if kwargs.pop("_cancelled", False):
                continue
            if when > limit:
                heapq.heappush(self._events, (when, next(self._seq), callback, args, kwargs))
                break
            self._now = when
            callback(*args, **kwargs)
            processed += 1
        return predicate()

    def advance(self, delta: float, max_events: int = 1_000_000):
        return self.run_until(lambda: False, timeout=delta, max_events=max_events)
