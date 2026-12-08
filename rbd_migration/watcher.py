"""RBD watcher / writer client.

A watcher caches the exclusive-lock epoch it last observed and presents it
on every write.  The crucial safety property modelled here: after being
fenced (blacklisted + epoch bump on the cluster), a watcher may reconnect,
retry, flush its queued writes, etc., but every one of those attempts is
rejected by the store.  No client-side retry can resurrect a stale writer.
"""

from dataclasses import dataclass
from enum import Enum

from .network import Message
from .store import WriteResult


class WatcherStatus(Enum):
    CONNECTED = "connected"
    PARTITIONED = "partitioned"
    FENCED = "fenced"


@dataclass
class PendingWrite:
    oid: str
    data: object
    version: int | None
    attempts: int = 0


class Watcher:
    def __init__(self, clock, network, store, watcher_id: str, role: str = "source_writer",
                 request_timeout: float = 1.0, max_retries: int = 2):
        self.clock = clock
        self.network = network
        self.store = store
        self.id = watcher_id
        self.role = role
        self.request_timeout = request_timeout
        self.max_retries = max_retries
        self.status = WatcherStatus.CONNECTED
        self.epoch: int | None = None
        self.pending: list[PendingWrite] = []
        self.inflight: dict[int, PendingWrite] = {}
        self._nonce = 0
        self.counters = {
            "submitted": 0,
            "committed": 0,
            "rejected_fenced": 0,
            "rejected_other": 0,
            "timeouts": 0,
            "retries": 0,
        }
        self.committed: list[tuple[str, int]] = []
        self.fenced_at: float | None = None
        self.network.register(watcher_id, self)
        ok, epoch = store.acquire_lock(watcher_id)
        if ok:
            self.epoch = epoch

    # ------------------------------------------------------------- connectivity
    def mark_partitioned(self) -> None:
        if self.status != WatcherStatus.FENCED:
            self.status = WatcherStatus.PARTITIONED

    def invalidate(self) -> None:
        """Cluster-side fence observed: drop authority immediately."""
        self.status = WatcherStatus.FENCED
        self.fenced_at = self.clock.now
        self.epoch = None
        for pw in list(self.pending):
            self._reject(pw, WriteResult.FENCED)
        self.pending.clear()

    def reconnect(self) -> bool:
        """Attempt to re-establish the watch after a network interruption."""
        ok, epoch = self.store.acquire_lock(self.id)
        if self.store.is_blacklisted(self.id):
            self.status = WatcherStatus.FENCED
            self.fenced_at = self.clock.now
            return False
        if ok:
            self.status = WatcherStatus.CONNECTED
            self.epoch = epoch
            return True
        self.status = WatcherStatus.FENCED
        self.fenced_at = self.clock.now
        return False

    # ------------------------------------------------------------------ writes
    def submit_write(self, oid: str, data: object, version: int | None = None) -> bool:
        self.counters["submitted"] += 1
        pw = PendingWrite(oid, data, version)
        if self.status == WatcherStatus.FENCED or self.store.is_blacklisted(self.id):
            self.status = WatcherStatus.FENCED
            self._reject(pw, WriteResult.FENCED)
            return False
        if self.status == WatcherStatus.PARTITIONED:
            self.pending.append(pw)
            return False
        self._dispatch(pw)
        return True

    def _dispatch(self, pw: PendingWrite) -> None:
        self._nonce += 1
        nonce = self._nonce
        self.inflight[nonce] = pw
        pw.attempts += 1
        msg = Message(
            src=self.id,
            dst=self.store.name,
            kind="write",
            payload={"nonce": nonce, "oid": pw.oid, "data": pw.data, "version": pw.version},
            epoch=self.epoch,
        )
        delivered = self.network.send(msg)
        if not delivered:
            self.clock.call_after(0.0, self._on_timeout, nonce)
        else:
            self.clock.call_after(self.request_timeout, self._on_timeout, nonce)

    def _on_timeout(self, nonce: int) -> None:
        pw = self.inflight.pop(nonce, None)
        if pw is None:
            return
        self.counters["timeouts"] += 1
        if self.status == WatcherStatus.FENCED or self.store.is_blacklisted(self.id):
            self.status = WatcherStatus.FENCED
            self._reject(pw, WriteResult.FENCED)
        elif self.status == WatcherStatus.PARTITIONED:
            self.pending.append(pw)
        elif pw.attempts <= self.max_retries:
            self.counters["retries"] += 1
            self.clock.call_after(0.0, self._dispatch, pw)
        else:
            self._reject(pw, WriteResult.FENCED)

    def flush_pending(self) -> int:
        """Replay queued writes after reconnect (all must fail if fenced)."""
        queued = self.pending
        self.pending = []
        for pw in queued:
            if self.status == WatcherStatus.FENCED:
                self._reject(pw, WriteResult.FENCED)
            else:
                self._dispatch(pw)
        return len(queued)

    # -------------------------------------------------------------- store replies
    def handle_message(self, msg: Message) -> None:
        if msg.kind != "write_ack":
            return
        nonce = msg.payload["nonce"]
        pw = self.inflight.pop(nonce, None)
        if pw is None:
            return
        result = WriteResult(msg.payload["result"])
        if result == WriteResult.OK:
            self.counters["committed"] += 1
            self.committed.append((pw.oid, self.clock.now))
        elif result == WriteResult.FENCED:
            self.status = WatcherStatus.FENCED
            self.fenced_at = self.clock.now
            self._reject(pw, result)
        else:
            self._reject(pw, result)

    def _reject(self, pw: PendingWrite, result: WriteResult) -> None:
        if result == WriteResult.FENCED:
            self.counters["rejected_fenced"] += 1
        else:
            self.counters["rejected_other"] += 1

    # ------------------------------------------------------------------ utility
    @property
    def committed_count(self) -> int:
        return self.counters["committed"]

    def drain(self) -> None:
        """Force a fence-aware rejection of everything still buffered."""
        for pw in list(self.pending):
            self._reject(pw, WriteResult.FENCED)
        self.pending.clear()
        for nonce, pw in list(self.inflight.items()):
            self._reject(pw, WriteResult.FENCED)
        self.inflight.clear()
