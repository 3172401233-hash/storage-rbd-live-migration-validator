"""In-memory model of the Rados primitives RBD relies on.

The store enforces the safety properties a real Ceph cluster provides:

* object versions are monotonic and stale writes are rejected;
* an exclusive lock carries a fencing epoch, and every write must present
  the current epoch plus a client that is not blacklisted;
* snapshots move through PREPARING -> READY so importers cannot read a
  snapshot that is still mutating;
* blacklisted clients stay fenced across reconnects (the epoch bump is
  persisted cluster-side, not held in client memory).
"""

from dataclasses import dataclass, field
from enum import Enum
from typing import Any

from .network import Message


class SnapshotState(Enum):
    NON_EXISTENT = "non_existent"
    PREPARING = "preparing"
    READY = "ready"
    DELETED = "deleted"


class WriteResult(Enum):
    OK = "ok"
    FENCED = "fenced"          # blacklisted or stale lock epoch
    SNAPSHOT_BUSY = "snapshot_busy"
    STALE_VERSION = "stale_version"
    NO_LOCK = "no_lock"


@dataclass
class ObjectVersion:
    oid: str
    version: int
    data: Any = None


@dataclass
class Snapshot:
    name: str
    state: SnapshotState = SnapshotState.PREPARING
    objects: dict[str, int] = field(default_factory=dict)
    created_at: float = 0.0
    ready_at: float = 0.0


@dataclass
class LockInfo:
    holder: str
    epoch: int
    acquired_at: float


class RadosStore:
    def __init__(self, clock, network, name: str):
        self.clock = clock
        self.network = network
        self.name = name
        self.objects: dict[str, ObjectVersion] = {}
        self.lock: LockInfo | None = None
        self.blacklist: set[str] = set()
        self.snapshots: dict[str, Snapshot] = {}
        self.audit: list[dict] = []
        self.counters = {
            "writes_ok": 0,
            "writes_fenced": 0,
            "writes_stale": 0,
            "writes_no_lock": 0,
            "reads": 0,
        }
        network.register(name, self)

    # ------------------------------------------------------------------ locks
    def acquire_lock(self, client_id: str) -> tuple[bool, int | None]:
        if client_id in self.blacklist:
            self._audit("lock_denied_blacklist", client=client_id)
            return False, None
        if self.lock is None:
            self.lock = LockInfo(client_id, 1, self.clock.now)
            self._audit("lock_acquired", client=client_id, epoch=1)
            return True, 1
        if self.lock.holder == client_id:
            return True, self.lock.epoch
        self._audit("lock_denied_held", client=client_id, holder=self.lock.holder)
        return False, None

    def fence_and_acquire(self, new_holder: str, old_holder: str) -> int:
        """Ceph-style blacklist operation: fence the old writer for good."""
        self.blacklist.add(old_holder)
        epoch = 1 if self.lock is None else self.lock.epoch + 1
        self.lock = LockInfo(new_holder, epoch, self.clock.now)
        self._audit(
            "fence_and_acquire",
            client=new_holder,
            fenced=old_holder,
            epoch=epoch,
        )
        return epoch

    def current_epoch(self) -> int | None:
        return None if self.lock is None else self.lock.epoch

    def is_blacklisted(self, client_id: str) -> bool:
        return client_id in self.blacklist

    def transfer_lock(self, new_holder: str) -> int:
        """Hand the exclusive lock to an already authorised successor.

        Used by the coordinator during rollback: the caller is the current
        lock holder, so this is an authority transfer rather than a fence.
        A fresh epoch is issued regardless, invalidating every cached token.
        """
        assert self.lock is not None, "no lock to transfer"
        assert new_holder not in self.blacklist, "cannot hand lock to blacklisted client"
        epoch = self.lock.epoch + 1
        old_holder = self.lock.holder
        self.lock = LockInfo(new_holder, epoch, self.clock.now)
        self._audit("lock_transferred", client=new_holder, previous=old_holder, epoch=epoch)
        return epoch

    # ------------------------------------------------------------------ writes
    def write(self, client_id: str, epoch: int | None, oid: str, data: Any,
              version: int | None = None) -> WriteResult:
        if client_id in self.blacklist:
            self.counters["writes_fenced"] += 1
            self._audit("write_fenced_blacklist", client=client_id, oid=oid)
            return WriteResult.FENCED
        if self.lock is None:
            self.counters["writes_no_lock"] += 1
            return WriteResult.NO_LOCK
        if epoch != self.lock.epoch or self.lock.holder != client_id:
            self.counters["writes_fenced"] += 1
            self._audit(
                "write_fenced_epoch",
                client=client_id,
                oid=oid,
                got_epoch=epoch,
                want_epoch=self.lock.epoch,
            )
            return WriteResult.FENCED
        current = self.objects.get(oid)
        if current is not None and version is not None and version != current.version:
            self.counters["writes_stale"] += 1
            self._audit("write_stale", client=client_id, oid=oid)
            return WriteResult.STALE_VERSION
        next_version = 1 if current is None else current.version + 1
        self.objects[oid] = ObjectVersion(oid, next_version, data)
        self.counters["writes_ok"] += 1
        return WriteResult.OK

    def read(self, oid: str) -> ObjectVersion | None:
        self.counters["reads"] += 1
        return self.objects.get(oid)

    # --------------------------------------------------------------- snapshots
    def prepare_snapshot(self, name: str) -> Snapshot:
        assert name not in self.snapshots, f"snapshot {name} already exists"
        snap = Snapshot(name=name, created_at=self.clock.now)
        self.snapshots[name] = snap
        self._audit("snapshot_prepare", snapshot=name)
        return snap

    def mark_snapshot_ready(self, name: str) -> None:
        snap = self.snapshots[name]
        snap.objects = {oid: obj.version for oid, obj in self.objects.items()}
        snap.state = SnapshotState.READY
        snap.ready_at = self.clock.now
        self._audit("snapshot_ready", snapshot=name, objects=len(snap.objects))

    def snapshot_state(self, name: str) -> SnapshotState:
        snap = self.snapshots.get(name)
        return SnapshotState.NON_EXISTENT if snap is None else snap.state

    def read_snapshot_version(self, name: str, oid: str) -> int | None:
        snap = self.snapshots[name]
        assert snap.state == SnapshotState.READY, "snapshot is not stable"
        return snap.objects.get(oid)

    def delete_snapshot(self, name: str) -> None:
        self.snapshots[name].state = SnapshotState.DELETED
        self._audit("snapshot_deleted", snapshot=name)

    # ------------------------------------------------------------------ helpers
    def _audit(self, event: str, **fields) -> None:
        record = {"time": self.clock.now, "store": self.name, "event": event}
        record.update(fields)
        self.audit.append(record)

    # --------------------------------------------------------------- messaging
    def handle_message(self, msg: Message) -> None:
        if msg.kind == "write":
            payload = msg.payload
            result = self.write(
                msg.src,
                msg.epoch,
                payload["oid"],
                payload["data"],
                payload.get("version"),
            )
            ack = Message(
                src=self.name,
                dst=msg.src,
                kind="write_ack",
                payload={"nonce": payload["nonce"], "result": result.value},
            )
            self.network.send(ack)

    def dump_versions(self) -> dict[str, int]:
        return {oid: obj.version for oid, obj in self.objects.items()}
