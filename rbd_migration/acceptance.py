"""Runnable acceptance harness: executes the three required scenarios and
emits a machine-readable report against the stated SLOs.

Usage::

    python3 -m rbd_migration.acceptance
    python3 -m rbd_migration.acceptance --json
"""

import argparse
import json
import unittest

from rbd_migration.coordinator import MigrationState
from rbd_migration.topology import build_world, seed_objects
from rbd_migration.watcher import WatcherStatus

DOWNTIME_BUDGET = 30.0
THROUGHPUT_FLOOR = 0.70


def scenario_watcher_recovery():
    world = build_world(concurrency=4)
    ids = seed_objects(world, 100)
    world.coordinator.start(ids, baseline_rtt=0.002, effective_rtt=0.0024)
    world.clock.run_until_idle()
    world.coordinator.begin_cutover()
    world.clock.run_until_idle()

    watcher = world.watcher
    watcher.reconnect()
    for index in range(20):
        watcher.submit_write(f"stale-{index}", "x")
    watcher.flush_pending()
    world.clock.run_until_idle()

    return {
        "name": "watcher_recovery",
        "state": world.coordinator.state.value,
        "stale_writes_submitted": 20,
        "stale_writes_fenced": watcher.counters["rejected_fenced"],
        "divergence_events": world.coordinator.metrics.divergence_events,
        "pass": (
            watcher.status == WatcherStatus.FENCED
            and watcher.counters["rejected_fenced"] >= 20
            and world.coordinator.metrics.divergence_events == 0
        ),
    }


def scenario_partial_import():
    world = build_world(concurrency=4)
    ids = seed_objects(world, 60)
    world.coordinator.start(ids, baseline_rtt=0.002)
    world.clock.run_until_idle()

    early = world.coordinator.request_import("importer-rogue")
    probe_snap = "probe-preparing"
    world.source.prepare_snapshot(probe_snap)
    during_prepare = world.coordinator.request_import("importer-rogue")
    world.source.delete_snapshot(probe_snap)
    world.coordinator.begin_cutover()
    world.clock.run_until_idle()
    after_ready = world.coordinator.request_import("importer-0")

    return {
        "name": "partial_import",
        "state": world.coordinator.state.value,
        "accepted_before_snapshot": early,
        "accepted_while_preparing": during_prepare,
        "accepted_when_ready": after_ready,
        "rejected_early_imports": world.coordinator.metrics.rejected_early_imports,
        "pass": (
            early is False
            and during_prepare is False
            and after_ready is True
            and world.coordinator.metrics.rejected_early_imports >= 2
        ),
    }


def scenario_network_partition():
    world = build_world(concurrency=4)
    ids = seed_objects(world, 100)
    watcher, clock, net = world.watcher, world.clock, world.network
    world.coordinator.start(ids, baseline_rtt=0.002, effective_rtt=0.0026)
    clock.advance(0.01)

    net.partition(watcher.id, world.source.name)
    watcher.mark_partitioned()
    for index in range(10):
        watcher.submit_write(f"buffered-{index}", "b")
    clock.run_until_idle()
    world.coordinator.begin_cutover()
    clock.run_until_idle()

    net.heal(watcher.id, world.source.name)
    reconnect_ok = watcher.reconnect()
    watcher.flush_pending()
    for index in range(10):
        watcher.submit_write(f"post-heal-{index}", "p")
    clock.run_until_idle()

    landed = [name for name in world.source.objects if name.startswith(("buffered-", "post-heal-"))]
    return {
        "name": "network_partition",
        "state": world.coordinator.state.value,
        "reconnect_succeeded": reconnect_ok,
        "post_heal_fenced": watcher.counters["rejected_fenced"],
        "unauthorised_objects_landed": len(landed),
        "divergence_events": world.coordinator.metrics.divergence_events,
        "pass": (
            reconnect_ok is False
            and watcher.status == WatcherStatus.FENCED
            and len(landed) == 0
            and world.coordinator.metrics.divergence_events == 0
        ),
    }


def scenario_slo():
    world = build_world(concurrency=8)
    ids = seed_objects(world, 500)
    world.coordinator.start(ids, baseline_rtt=0.002, effective_rtt=0.0024)
    world.clock.run_until_idle()
    world.coordinator.begin_cutover()
    world.clock.run_until_idle()
    metrics = world.coordinator.metrics
    return {
        "name": "slo",
        "downtime_seconds": round(metrics.downtime, 4),
        "downtime_budget_seconds": DOWNTIME_BUDGET,
        "throughput_ratio": round(metrics.throughput_ratio, 4),
        "throughput_floor": THROUGHPUT_FLOOR,
        "copy_objects": metrics.copy_objects,
        "divergence_events": metrics.divergence_events,
        "pass": (
            metrics.downtime <= DOWNTIME_BUDGET
            and metrics.throughput_ratio >= THROUGHPUT_FLOOR
            and metrics.divergence_events == 0
            and world.coordinator.state == MigrationState.COMPLETED
        ),
    }


def scenario_rollback():
    world = build_world(concurrency=4)
    ids = seed_objects(world, 80)
    committed = world.source.dump_versions()
    world.coordinator.start(ids, baseline_rtt=0.002)
    world.clock.run_until_idle()
    world.source.fence_and_acquire("coordinator", world.watcher.id)
    world.watcher.invalidate()
    world.coordinator.rollback(reason="simulated drain failure")
    world.clock.run_until_idle()
    world.watcher.submit_write("obj-resumed", "ok")
    world.clock.run_until_idle()

    return {
        "name": "rollback",
        "state": world.coordinator.state.value,
        "committed_objects_preserved": world.source.dump_versions().keys() >= committed.keys(),
        "preserved_count": world.coordinator.metrics.rollback_preserved_objects,
        "writes_resume": "obj-resumed" in world.source.objects,
        "pass": (
            world.coordinator.state == MigrationState.ROLLED_BACK
            and world.source.dump_versions().keys() >= committed.keys()
            and "obj-resumed" in world.source.objects
        ),
    }


def run_unit_tests() -> tuple[bool, int, int]:
    loader = unittest.TestLoader()
    suite = loader.discover(start_dir="tests")
    result = unittest.TextTestRunner(verbosity=0).run(suite)
    total = result.testsRun
    failed = len(result.failures) + len(result.errors)
    return failed == 0, total - failed, total


def build_report() -> dict:
    unit_pass, unit_ok, unit_total = run_unit_tests()
    scenarios = [
        scenario_watcher_recovery(),
        scenario_partial_import(),
        scenario_network_partition(),
        scenario_slo(),
        scenario_rollback(),
    ]
    return {
        "slo": {
            "downtime_max_seconds": DOWNTIME_BUDGET,
            "throughput_min_ratio": THROUGHPUT_FLOOR,
            "divergent_writes_required": 0,
        },
        "unit_tests": {"passed": unit_pass, "ok": unit_ok, "total": unit_total},
        "scenarios": scenarios,
        "all_pass": unit_pass and all(item["pass"] for item in scenarios),
    }


def main() -> int:
    parser = argparse.ArgumentParser(description="RBD live-migration acceptance harness")
    parser.add_argument("--json", action="store_true", help="emit raw JSON only")
    args = parser.parse_args()
    report = build_report()
    if args.json:
        print(json.dumps(report, indent=2, ensure_ascii=False))
    else:
        print("RBD live-migration acceptance report")
        print("=" * 42)
        unit = report["unit_tests"]
        print(f"unit tests: {unit['ok']}/{unit['total']} passed")
        for scenario in report["scenarios"]:
            verdict = "PASS" if scenario["pass"] else "FAIL"
            print(f"[{verdict}] {scenario['name']}")
            for key, value in scenario.items():
                if key not in ("name", "pass"):
                    print(f"    {key}: {value}")
        print("=" * 42)
        print("OVERALL:", "PASS" if report["all_pass"] else "FAIL")
    return 0 if report["all_pass"] else 1


if __name__ == "__main__":
    raise SystemExit(main())
