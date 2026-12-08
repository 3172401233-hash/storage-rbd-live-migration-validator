"""Acceptance scenario 2: a second import task starts before snapshot is stable.

The coordinator gate must reject importers while the barrier snapshot is
PREPARING / non-existent and admit them only once it is READY.
"""

import unittest

from rbd_migration.coordinator import MigrationState
from rbd_migration.store import SnapshotState
from rbd_migration.topology import build_world, seed_objects


class PartialImportTest(unittest.TestCase):
    def setUp(self):
        self.world = build_world(concurrency=4)
        self.ids = seed_objects(self.world, 30)

    def test_import_before_cutover_is_rejected(self):
        world = self.world
        world.coordinator.start(self.ids, baseline_rtt=0.002)
        world.clock.run_until_idle()
        # Snapshot does not even exist yet during bulk copy.
        self.assertEqual(
            world.source.snapshot_state(world.coordinator._snapshot_name),
            SnapshotState.NON_EXISTENT,
        )
        self.assertFalse(world.coordinator.request_import("importer-rogue"))
        self.assertGreaterEqual(world.coordinator.metrics.rejected_early_imports, 1)

    def test_preparing_snapshot_blocks_importer(self):
        world = self.world
        world.source.prepare_snapshot(world.coordinator._snapshot_name)
        self.assertEqual(
            world.source.snapshot_state(world.coordinator._snapshot_name),
            SnapshotState.PREPARING,
        )
        self.assertFalse(world.coordinator.request_import("importer-rogue"))

    def test_import_gate_opens_after_ready(self):
        world = self.world
        world.coordinator.start(self.ids, baseline_rtt=0.002)
        world.clock.run_until_idle()
        world.coordinator.begin_cutover()
        world.clock.run_until_idle()
        self.assertEqual(world.coordinator.state, MigrationState.COMPLETED)
        self.assertEqual(
            world.source.snapshot_state(world.coordinator._snapshot_name),
            SnapshotState.READY,
        )
        self.assertTrue(world.coordinator.request_import("importer-0"))

    def test_rogue_import_never_mutates_target(self):
        world = self.world
        world.coordinator.start(self.ids, baseline_rtt=0.002)
        world.clock.run_until_idle()
        allowed = world.coordinator.request_import("importer-rogue")
        self.assertFalse(allowed)
        # Even a direct write attempt by the rogue client is epoch-rejected.
        result = world.target.write("importer-rogue", 99, "obj-00001", "tamper")
        from rbd_migration.store import WriteResult
        self.assertEqual(result, WriteResult.FENCED)

    def test_snapshot_read_while_preparing_asserts(self):
        world = self.world
        world.source.prepare_snapshot(world.coordinator._snapshot_name)
        with self.assertRaises(AssertionError):
            world.source.read_snapshot_version(world.coordinator._snapshot_name, "obj-00000")


if __name__ == "__main__":
    unittest.main()
