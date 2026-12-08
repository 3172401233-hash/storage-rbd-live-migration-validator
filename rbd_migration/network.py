"""Simulated network with latency and injectable partitions.

Partitions are directional: ``block(a, b)`` drops messages from ``a`` to
``b``.  Delivery is decided at send time, mirroring the Rados watch/notify
behaviour where a partitioned client's requests time out instead of being
queued silently.
"""

from dataclasses import dataclass, field
from typing import Any, Callable


@dataclass
class Message:
    src: str
    dst: str
    kind: str
    payload: dict = field(default_factory=dict)
    epoch: int | None = None


class Network:
    def __init__(self, clock, base_latency: float = 0.002, jitter: float = 0.0):
        self.clock = clock
        self.base_latency = base_latency
        self.jitter = jitter
        self.endpoints: dict[str, Any] = {}
        self._blocked: set[tuple[str, str]] = set()
        self.stats = {"sent": 0, "delivered": 0, "dropped": 0, "delayed": 0}
        self._latency_fn: Callable[[Message], float] | None = None

    def register(self, name: str, endpoint) -> None:
        self.endpoints[name] = endpoint

    def set_latency_fn(self, fn: Callable[[Message], float]) -> None:
        self._latency_fn = fn

    def partition(self, a: str, b: str) -> None:
        """Fully isolate ``a`` and ``b`` in both directions."""
        self._blocked.add((a, b))
        self._blocked.add((b, a))

    def block_one_way(self, src: str, dst: str) -> None:
        self._blocked.add((src, dst))

    def heal(self, a: str, b: str) -> None:
        self._blocked.discard((a, b))
        self._blocked.discard((b, a))

    def heal_all(self) -> None:
        self._blocked.clear()

    def is_blocked(self, src: str, dst: str) -> bool:
        return (src, dst) in self._blocked

    def _latency(self, msg: Message) -> float:
        if self._latency_fn is not None:
            return max(0.0, self._latency_fn(msg))
        return self.base_latency

    def send(self, msg: Message) -> bool:
        self.stats["sent"] += 1
        if self.is_blocked(msg.src, msg.dst):
            self.stats["dropped"] += 1
            return False
        endpoint = self.endpoints.get(msg.dst)
        if endpoint is None:
            self.stats["dropped"] += 1
            return False
        delay = self._latency(msg)
        if delay > 0:
            self.stats["delayed"] += 1
            self.clock.call_after(delay, endpoint.handle_message, msg)
        else:
            self.clock.call_at(self.clock.now, endpoint.handle_message, msg)
        self.stats["delivered"] += 1
        return True

    def send_after(self, delay: float, msg: Message) -> bool:
        def _do_send():
            self.send(msg)

        self.clock.call_after(delay, _do_send)
        return True
