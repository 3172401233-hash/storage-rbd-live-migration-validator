"""SLO enforcement and rollback durability.

* cutover downtime <= 30 s
* migration throughput >= 70 % of the original link
* source/target divergent writes == 0
* rollback preserves every committed object
"""

import unittest

from rbd_migration.coordinator import MigrationState
from rbd_migration.store import WriteResult
from rbd_migration.topology import build_world, seed_objects


DOWNTIME_BUDGET = 30.0
THROUGHPUT_FLOOR = 0.70


class MigrationSLOTest(unittest.TestCase):
    def test_downtime_within_30_seconds(self):
        world = build_world(concurrency=8)
        ids = seed_objects(world, 200)
        world.coordinator.start(ids, baseline_rtt=0.002, effective_rtt=0.0024)
        world.clock.run_until_idle()
        world.coordinator.begin_cutover()
        world.clock.run_until_idle()
        metrics = world.coordinator.metrics
        self.assertGreater(metrics.downtime, 0.0)
        self.assertLessEqual(metrics.downtime, DOWNTIME_BUDGET)

    def test_downtime_budget_breach_is_detected(self):
        # Negative control: an inflated cutover path blows the 30 s budget.
        world = build_world(
            concurrency=8,
            fence_latency=30.0,
            snapshot_ready_latency=15.0,
            lock_handoff_latency=5.0,
        )
        ids = seed_objects(world, 50)
        world.coordinator.start(ids, baseline_rtt=0.002)
        world.clock.run_until_idle()
        world.coordinator.begin_cutover()
        world.clock.run_until_idle()
        self.assertGreater(world.coordinator.metrics.downtime, DOWNTIME_BUDGET)

    def test_throughput_at_least_70_percent(self):
        world = build_world(concurrency=8)
        ids = seed_objects(world, 200)
        # 20% per-copy latency penalty -> pipeline should remain well above 70%.
        world.coordinator.start(ids, baseline_rtt=0.002, effective_rtt=0.0024)
        world.clock.run_until_idle()
        world.coordinator.begin_cutover()
        world.clock.run_until_idle()
        metrics = world.coordinator.metrics
        self.assertGreaterEqual(metrics.throughput_ratio, THROUGHPUT_FLOOR)
        self.assertEqual(metrics.copy_objects, len(ids))

    def test_throughput_below_floor_is_detected(self):
        # Negative control: a >30% latency penalty must violate the SLO.
        world = build_world(concurrency=8)
        ids = seed_objects(world, 200)
        world.coordinator.start(ids, baseline_rtt=0.002, effective_rtt=0.004)
        world.clock.run_until_idle()
        self.assertLess(world.coordinator.metrics.throughput_ratio, THROUGHPUT_FLOOR)

    def test_zero_divergent_writes_end_to_end(self):
        world = build_world(concurrency=4)
        ids = seed_objects(world, 60)
        watcher = world.watcher
        world.coordinator.start(ids, baseline_rtt=0.002)
        world.clock.advance(0.005)
        # Continuous writes from the legitimate writer during bulk copy.
        for i in range(10):
            oid = f"obj-live-{i:03d}"
            watcher.submit_write(oid, f"live-{i}")
            world.coordinator.note_dirty(oid)
        world.clock.run_until_idle()
        world.coordinator.begin_cutover()
        # Let the cutover run until the fence callback has invalidated
        # the stale writer.
        from rbd_migration.watcher import WatcherStatus
        reached = world.clock.run_until(
            lambda: watcher.status == WatcherStatus.FENCED, timeout=5.0
        )
        self.assertTrue(reached)
        watcher.submit_write("obj-rogue", "nope")
        watcher.submit_write("obj-rogue-2", "nope-2")
        world.clock.run_until_idle()

        self.assertEqual(world.coordinator.metrics.divergence_events, 0)
        self.assertNotIn("obj-rogue", world.source.objects)
        self.assertNotIn("obj-rogue-2", world.source.objects)
        self.assertEqual(world.coordinator.state, MigrationState.COMPLETED)

    def test_target_matches_source_versions_at_cutover(self):
        world = build_world(concurrency=4)
        ids = seed_objects(world, 40)
        world.coordinator.start(ids, baseline_rtt=0.002)
        world.clock.run_until_idle()
        world.coordinator.begin_cutover()
        world.clock.run_until_idle()
        snap = world.source.snapshots[world.coordinator._snapshot_name]
        for oid, source_version in snap.objects.items():
            target_obj = world.target.read(oid)
            self.assertIsNotNone(target_obj, oid)
            self.assertEqual(target_obj.version, source_version, oid)


class RollbackTest(unittest.TestCase):
    def test_rollback_restores_source_authority(self):
        world = build_world(concurrency=4)
        ids = seed_objects(world, 40)
        world.coordinator.start(ids, baseline_rtt=0.002)
        world.clock.run_until_idle()
        # Force the fence to happen first, then fail the drain -> rollback.
        world.source.fence_and_acquire("coordinator", world.watcher.id)
        world.watcher.status = type(world.watcher.status).FENCED
        self.assertTrue(world.coordinator.rollback(reason="inject failure"))
        self.assertEqual(world.coordinator.state, MigrationState.ROLLED_BACK)
        ok, epoch = world.source.acquire_lock(world.watcher.id)
        self.assertTrue(ok)
        self.assertEqual(world.source.lock.holder, world.watcher.id)
        self.assertEqual(world.watcher.epoch, epoch)

    def test_rollback_keeps_every_committed_object(self):
        world = build_world(concurrency=4)
        ids = seed_objects(world, 40)
        committed_versions = world.source.dump_versions()
        world.coordinator.start(ids, baseline_rtt=0.002)
        world.clock.run_until_idle()
        world.source.fence_and_acquire("coordinator", world.watcher.id)
        world.coordinator.rollback(reason="drain timeout")
        world.clock.run_until_idle()
        self.assertEqual(world.source.dump_versions(), committed_versions)
        self.assertEqual(
            world.coordinator.metrics.rollback_preserved_objects,
            len(committed_versions),
        )

    def test_writes_resume_on_source_after_rollback(self):
        world = build_world(concurrency=4)
        ids = seed_objects(world, 20)
        world.coordinator.start(ids, baseline_rtt=0.002)
        world.clock.run_until_idle()
        world.source.fence_and_acquire("coordinator", world.watcher.id)
        world.watcher.status = type(world.watcher.status).FENCED
        world.coordinator.rollback(reason="test")
        world.clock.run_until_idle()
        world.watcher.submit_write("obj-after-rollback", "resumed")
        world.clock.run_until_idle()
        self.assertIn("obj-after-rollback", world.source.objects)
        self.assertEqual(world.watcher.counters["committed"], len(ids) + 1)

    def test_importer_is_fenced_on_rollback(self):
        world = build_world(concurrency=4)
        ids = seed_objects(world, 20)
        world.coordinator.start(ids, baseline_rtt=0.002)
        world.clock.run_until_idle()
        world.source.fence_and_acquire("coordinator", world.watcher.id)
        world.coordinator.rollback(reason="test")
        self.assertTrue(world.target.is_blacklisted("importer-0"))


if __name__ == "__main__":
    unittest.main()
