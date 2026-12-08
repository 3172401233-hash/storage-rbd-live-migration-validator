r"""Migration coordinator enforcing a single authoritative writer.

State machine::

    IDLE -> COPYING -> CUTOVER_AWAIT_DRAIN -> CUTOVER_FINALIZING -> COMPLETED
                                  \-> ROLLING_BACK -> ROLLED_BACK

Hard safety rules implemented here:

1. The source watcher is fenced (blacklist + epoch bump) *before* the
   target takes write authority; overlapping authority is impossible.
2. The barrier snapshot must reach READY before the importer may read it;
   a second import task starting early is rejected at the gate.
3. Cutover downtime starts when source authority is revoked and ends when
   target authority accepts the first write, giving a measurable window.
4. Rollback restores source authority and refuses to delete any object
   version that carried a committed write.
"""

from dataclasses import dataclass
from enum import Enum

from .network import Message
from .store import SnapshotState, WriteResult
from .watcher import WatcherStatus


class MigrationState(Enum):
    IDLE = "idle"
    COPYING = "copying"
    CUTOVER_AWAIT_DRAIN = "cutover_await_drain"
    CUTOVER_FINALIZING = "cutover_finalizing"
    COMPLETED = "completed"
    ROLLING_BACK = "rolling_back"
    ROLLED_BACK = "rolled_back"
    FAILED = "failed"


@dataclass
class MigrationMetrics:
    copy_objects: int = 0
    copy_bytes: int = 0
    copy_started_at: float = 0.0
    copy_finished_at: float = 0.0
    downtime_start: float | None = None
    downtime_end: float | None = None
    baseline_rtt: float = 0.0
    effective_rtt: float = 0.0
    divergence_events: int = 0
    rejected_early_imports: int = 0
    rollback_preserved_objects: int = 0

    @property
    def copy_duration(self) -> float:
        return max(0.0, self.copy_finished_at - self.copy_started_at)

    @property
    def downtime(self) -> float:
        if self.downtime_start is None:
            return 0.0
        end = self.downtime_end if self.downtime_end is not None else self.downtime_start
        return max(0.0, end - self.downtime_start)

    @property
    def throughput_ratio(self) -> float:
        """Pipeline throughput vs the original link at the same concurrency.

        With ``N`` objects and concurrency ``C`` the pipeline duration is
        ``(N / C) * rtt`` for both links, so the ratio collapses to
        ``baseline_rtt / effective_rtt`` regardless of object count.
        """
        if self.baseline_rtt <= 0 or self.effective_rtt <= 0:
            return 0.0
        return self.baseline_rtt / self.effective_rtt


class MigrationCoordinator:
    def __init__(self, clock, network, source_store, target_store,
                 source_watcher, importer_id: str = "importer",
                 concurrency: int = 8, object_size: int = 4 * 1024 * 1024,
                 fence_latency: float = 0.05, snapshot_ready_latency: float = 0.1,
                 lock_handoff_latency: float = 0.05, probe_latency: float = 0.002):
        self.clock = clock
        self.network = network
        self.source = source_store
        self.target = target_store
        self.source_watcher = source_watcher
        self.importer_id = importer_id
        self.concurrency = concurrency
        self.object_size = object_size
        self.fence_latency = fence_latency
        self.snapshot_ready_latency = snapshot_ready_latency
        self.lock_handoff_latency = lock_handoff_latency
        self.probe_latency = probe_latency
        self.state = MigrationState.IDLE
        self.epoch = 0
        self.metrics = MigrationMetrics()
        self._inflight = 0
        self._queue: list[str] = []
        self._copied: set[str] = set()
        self._dirty: set[str] = set()
        self._snapshot_name = "migrate-barrier"
        self._committed_before_fence: dict[str, int] = {}
        self.notes: list[str] = []
        network.register("coordinator", self)

    # ------------------------------------------------------------- lifecycle API
    def start(self, object_ids: list[str], baseline_rtt: float,
              effective_rtt: float | None = None) -> bool:
        if self.state != MigrationState.IDLE:
            self.notes.append(f"start rejected in state {self.state.value}")
            return False
        self.metrics.baseline_rtt = baseline_rtt
        self.metrics.effective_rtt = effective_rtt if effective_rtt is not None else baseline_rtt
        self.metrics.copy_started_at = self.clock.now
        self.state = MigrationState.COPYING
        self._queue = list(object_ids)
        self._pump()
        return True

    def begin_cutover(self, drain_timeout: float = 5.0) -> bool:
        if self.state != MigrationState.COPYING:
            return False
        self.state = MigrationState.CUTOVER_AWAIT_DRAIN
        self._await_drain(drain_timeout)
        return True

    def rollback(self, reason: str = "manual") -> bool:
        if self.state in (MigrationState.COMPLETED, MigrationState.ROLLED_BACK):
            return False
        self.notes.append(f"rollback: {reason}")
        self.state = MigrationState.ROLLING_BACK
        self._preserve_committed_objects()
        self.target.blacklist.add(self.importer_id)
        self.source.blacklist.discard(self.source_watcher.id)
        if self.source.lock is not None and self.source.lock.holder == "coordinator":
            epoch = self.source.transfer_lock(self.source_watcher.id)
        else:
            ok, epoch = self.source.acquire_lock(self.source_watcher.id)
            if not ok:
                raise RuntimeError("rollback could not restore source write authority")
        self.source_watcher.epoch = epoch
        self.source_watcher.status = type(self.source_watcher.status).CONNECTED
        self.metrics.rollback_preserved_objects = len(self._committed_before_fence)
        self.state = MigrationState.ROLLED_BACK
        return True

    # ------------------------------------------------------------ copy pipeline
    def _pump(self) -> None:
        while self._inflight < self.concurrency and self._queue:
            oid = self._queue.pop(0)
            self._inflight += 1
            self.clock.call_after(self.metrics.effective_rtt, self._finish_copy, oid)

    def _finish_copy(self, oid: str) -> None:
        self._inflight -= 1
        source_obj = self.source.read(oid)
        if source_obj is not None:
            result = self.target.write(
                self.importer_id, self._target_epoch(), oid, source_obj.data,
            )
            if result != WriteResult.OK:
                self.notes.append(f"copy of {oid} rejected: {result.value}")
            else:
                self._copied.add(oid)
                self.metrics.copy_objects += 1
                self.metrics.copy_bytes += self.object_size
        if self.state == MigrationState.COPYING:
            self._pump()
            if not self._queue and self._inflight == 0:
                self.metrics.copy_finished_at = self.clock.now

    def _target_epoch(self) -> int:
        epoch = self.target.current_epoch()
        if epoch is None:
            _, epoch = self.target.acquire_lock(self.importer_id)
        return epoch

    def note_dirty(self, oid: str) -> None:
        self._dirty.add(oid)

    # ------------------------------------------------------------------ cutover
    def _await_drain(self, timeout: float) -> None:
        deadline = self.clock.now + timeout

        def _check():
            if self.state != MigrationState.CUTOVER_AWAIT_DRAIN:
                return
            watcher_drained = (
                not self.source_watcher.inflight
                and (
                    not self.source_watcher.pending
                    or self.source_watcher.status == WatcherStatus.PARTITIONED
                )
            )
            if self._inflight == 0 and watcher_drained:
                self._finalize()
            elif self.clock.now >= deadline:
                self.rollback("drain timeout")
            else:
                self.clock.call_after(0.01, _check)

        self.clock.call_after(0.01, _check)

    def _finalize(self) -> None:
        self.state = MigrationState.CUTOVER_FINALIZING
        # 1. Barrier snapshot must become stable before target imports it.
        self.source.prepare_snapshot(self._snapshot_name)
        self.clock.call_after(self.snapshot_ready_latency, self._step_fence)

    def _step_fence(self) -> None:
        # 2. Fence the old writer BEFORE granting target write authority.
        self.metrics.downtime_start = self.clock.now
        self.clock.call_after(self.fence_latency, self._step_after_fence)

    def _step_after_fence(self) -> None:
        fence_epoch = self.source.fence_and_acquire("coordinator", self.source_watcher.id)
        self.epoch = fence_epoch
        self.source_watcher.invalidate()
        self.source_watcher.drain()
        self.source.mark_snapshot_ready(self._snapshot_name)
        self._verify_no_divergence()
        self._copy_dirty_tail()
        # 3. Hand write authority to the target importer.
        self.clock.call_after(self.lock_handoff_latency, self._step_handoff)

    def _step_handoff(self) -> None:
        target_epoch = self.target.fence_and_acquire(self.importer_id, "coordinator")
        self.clock.call_after(self.probe_latency, self._step_probe, target_epoch)

    def _step_probe(self, target_epoch: int) -> None:
        probe = self.target.write(self.importer_id, target_epoch, ".__cutover_probe__", 1)
        assert probe == WriteResult.OK
        self.metrics.downtime_end = self.clock.now
        self.state = MigrationState.COMPLETED

    def request_import(self, client_id: str) -> bool:
        """Gate every importer: snapshot must be stable and only one runs."""
        if self.source.snapshot_state(self._snapshot_name) != SnapshotState.READY:
            self.metrics.rejected_early_imports += 1
            self.notes.append(
                f"import by {client_id} rejected: snapshot "
                f"{self.source.snapshot_state(self._snapshot_name).value}"
            )
            return False
        if self.target.lock is not None and self.target.lock.holder not in (client_id, self.importer_id):
            self.metrics.rejected_early_imports += 1
            return False
        return True

    def _copy_dirty_tail(self) -> None:
        for oid in sorted(self._dirty):
            source_version = self.source.read_snapshot_version(self._snapshot_name, oid)
            current = self.source.read(oid)
            if current is None or source_version != current.version:
                continue
            self.target.write(self.importer_id, self._target_epoch(), oid, current.data)

    def _verify_no_divergence(self) -> None:
        for oid, version in self.source.snapshots[self._snapshot_name].objects.items():
            target_obj = self.target.read(oid)
            if target_obj is not None and target_obj.version > version:
                self.metrics.divergence_events += 1

    def _preserve_committed_objects(self) -> None:
        self._committed_before_fence = dict(self.source.dump_versions())

    # -------------------------------------------------------------- network hook
    def handle_message(self, msg: Message) -> None:
        if msg.kind == "import_request":
            allowed = self.request_import(msg.src)
            self.network.send(Message(
                src="coordinator",
                dst=msg.src,
                kind="import_gate",
                payload={"allowed": allowed},
            ))
