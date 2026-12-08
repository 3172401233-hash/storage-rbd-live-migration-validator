"""Acceptance scenario 3: network partition during migration.

The source writer loses connectivity mid-flight; on the other side the
coordinator fences it and finishes cutover.  When the partition heals the
watcher reconnects and flushes buffered writes - all of them must fail.
"""

import unittest

from rbd_migration.coordinator import MigrationState
from rbd_migration.topology import build_world, seed_objects
from rbd_migration.watcher import WatcherStatus


class NetworkPartitionTest(unittest.TestCase):
    def setUp(self):
        self.world = build_world(concurrency=4, base_latency=0.002)
        self.ids = seed_objects(self.world, 50)

    def test_partitioned_writer_stays_fenced_after_heal(self):
        world = self.world
        watcher, clock, net = world.watcher, world.clock, world.network

        world.coordinator.start(self.ids, baseline_rtt=0.002, effective_rtt=0.0024)
        clock.advance(0.01)

        # Partition strikes: new writes time out and buffer locally.
        net.partition(watcher.id, world.source.name)
        watcher.mark_partitioned()
        watcher.submit_write("obj-partition-1", "buffered")
        watcher.submit_write("obj-partition-2", "buffered-2")
        clock.run_until_idle()
        self.assertEqual(watcher.status, WatcherStatus.PARTITIONED)
        self.assertEqual(len(watcher.pending), 2)

        # Coordinator side completes cutover despite the unreachable writer.
        world.coordinator.begin_cutover()
        clock.run_until_idle()
        self.assertEqual(world.coordinator.state, MigrationState.COMPLETED)
        self.assertTrue(world.source.is_blacklisted(watcher.id))

        # Partition heals: reconnect and flush must not resurrect the writer.
        net.heal(watcher.id, world.source.name)
        reconnected = watcher.reconnect()
        self.assertFalse(reconnected)
        # invalidate() already rejected the buffered writes at fence time;
        # any later flush is a no-op and still cannot land data.
        flushed = watcher.flush_pending()
        self.assertEqual(flushed, 0)
        watcher.submit_write("obj-partition-3", "after-heal")
        clock.run_until_idle()

        self.assertEqual(watcher.status, WatcherStatus.FENCED)
        self.assertNotIn("obj-partition-1", world.source.objects)
        self.assertNotIn("obj-partition-2", world.source.objects)
        self.assertNotIn("obj-partition-3", world.source.objects)
        self.assertEqual(world.coordinator.metrics.divergence_events, 0)
        self.assertGreaterEqual(watcher.counters["rejected_fenced"], 3)

    def test_only_one_authority_ever_holds_source_lock(self):
        world = self.world
        holders = []

        original = world.source.fence_and_acquire

        def spy(new_holder, old_holder):
            epoch = original(new_holder, old_holder)
            holders.append((world.clock.now, new_holder, old_holder, epoch))
            return epoch

        world.source.fence_and_acquire = spy
        world.coordinator.start(self.ids, baseline_rtt=0.002)
        world.clock.run_until_idle()
        world.coordinator.begin_cutover()
        world.clock.run_until_idle()

        self.assertEqual(len(holders), 1)
        _, new_holder, old_holder, _ = holders[0]
        self.assertEqual(old_holder, world.watcher.id)
        self.assertNotEqual(new_holder, old_holder)
        self.assertEqual(world.source.lock.holder, "coordinator")
        self.assertEqual(world.target.lock.holder, "importer-0")


if __name__ == "__main__":
    unittest.main()
