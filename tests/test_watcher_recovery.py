"""Acceptance scenario 1: old watcher reconnects after migration completes.

Every path the stale writer can take (retry, queued flush, reconnect then
write) must be fenced.  Zero divergent writes may land on the source.
"""

import unittest

from rbd_migration.store import WriteResult
from rbd_migration.topology import build_world, seed_objects
from rbd_migration.watcher import WatcherStatus


class WatcherRecoveryTest(unittest.TestCase):
    def setUp(self):
        self.world = build_world(concurrency=4)
        self.ids = seed_objects(self.world, 40)

    def _complete_migration(self):
        world = self.world
        world.coordinator.start(self.ids, baseline_rtt=0.002)
        world.clock.run_until_idle()
        self.assertTrue(world.coordinator.begin_cutover())
        world.clock.run_until_idle()

    def test_migration_completes(self):
        self._complete_migration()
        from rbd_migration.coordinator import MigrationState
        self.assertEqual(self.world.coordinator.state, MigrationState.COMPLETED)

    def test_stale_writer_is_blacklisted_and_epoch_bumped(self):
        world = self.world
        old_epoch = world.watcher.epoch
        self._complete_migration()
        self.assertTrue(world.source.is_blacklisted(world.watcher.id))
        self.assertGreater(world.source.current_epoch(), old_epoch)
        self.assertEqual(world.watcher.status, WatcherStatus.FENCED)

    def test_reconnect_cannot_restore_authority(self):
        world = self.world
        self._complete_migration()
        accepted = world.watcher.reconnect()
        self.assertFalse(accepted)
        self.assertEqual(world.watcher.status, WatcherStatus.FENCED)
        ok, epoch = world.source.acquire_lock(world.watcher.id)
        self.assertFalse(ok)
        self.assertIsNone(epoch)

    def test_post_fence_writes_are_rejected_on_every_path(self):
        world = self.world
        self._complete_migration()
        versions_before = world.source.dump_versions()

        # Direct retry after reconnect attempt.
        world.watcher.reconnect()
        world.watcher.submit_write("obj-stale-1", "evil")
        # Replay of writes that were queued while partitioned.
        world.watcher.status = WatcherStatus.PARTITIONED
        world.watcher.submit_write("obj-stale-2", "evil-queued")
        world.watcher.status = WatcherStatus.FENCED
        world.watcher.flush_pending()
        world.clock.run_until_idle()

        self.assertEqual(world.source.dump_versions(), versions_before)
        self.assertNotIn("obj-stale-1", world.source.objects)
        self.assertNotIn("obj-stale-2", world.source.objects)
        self.assertGreaterEqual(world.watcher.counters["rejected_fenced"], 2)
        self.assertEqual(world.source.counters["writes_ok"], len(self.ids))

    def test_no_divergence_event_recorded(self):
        self._complete_migration()
        self.assertEqual(self.world.coordinator.metrics.divergence_events, 0)

    def test_audit_trail_shows_fencing(self):
        world = self.world
        self._complete_migration()
        events = [record["event"] for record in world.source.audit]
        self.assertIn("fence_and_acquire", events)
        fence = next(r for r in world.source.audit if r["event"] == "fence_and_acquire")
        self.assertEqual(fence["fenced"], world.watcher.id)
        post_fence_writes = [
            r for r in world.source.audit
            if r["time"] >= fence["time"] and r["event"].startswith("write")
        ]
        self.assertTrue(all(r["event"] != "write" for r in post_fence_writes))
        self.assertTrue(
            all(r["event"].startswith("write_fenced") for r in post_fence_writes)
        )


if __name__ == "__main__":
    unittest.main()
