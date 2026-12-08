"""Wiring helper that assembles a complete migration world on a virtual clock."""

from dataclasses import dataclass

from .clock import VirtualClock
from .coordinator import MigrationCoordinator
from .network import Network
from .store import RadosStore
from .watcher import Watcher


@dataclass
class MigrationWorld:
    clock: VirtualClock
    network: Network
    source: RadosStore
    target: RadosStore
    watcher: Watcher
    coordinator: MigrationCoordinator


def build_world(concurrency: int = 8, base_latency: float = 0.002,
                request_timeout: float = 1.0, object_size: int = 4 * 1024 * 1024,
                fence_latency: float = 0.05, snapshot_ready_latency: float = 0.1,
                lock_handoff_latency: float = 0.05, probe_latency: float = 0.002) -> MigrationWorld:
    clock = VirtualClock()
    network = Network(clock, base_latency=base_latency)
    source = RadosStore(clock, network, "source_pool")
    target = RadosStore(clock, network, "target_pool")
    watcher = Watcher(
        clock, network, source, "watcher-0",
        role="source_writer", request_timeout=request_timeout,
    )
    coordinator = MigrationCoordinator(
        clock, network, source, target, watcher,
        importer_id="importer-0", concurrency=concurrency, object_size=object_size,
        fence_latency=fence_latency,
        snapshot_ready_latency=snapshot_ready_latency,
        lock_handoff_latency=lock_handoff_latency,
        probe_latency=probe_latency,
    )
    return MigrationWorld(clock, network, source, target, watcher, coordinator)


def seed_objects(world: MigrationWorld, count: int, prefix: str = "obj") -> list[str]:
    """Populate the source with committed objects via the legitimate writer."""
    ids = []
    for index in range(count):
        oid = f"{prefix}-{index:05d}"
        ids.append(oid)
        world.watcher.submit_write(oid, f"v{index}")
    world.clock.run_until_idle()
    return ids
