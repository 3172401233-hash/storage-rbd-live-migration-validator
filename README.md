# storage-rbd-live-migration-validator

验证 RBD 在线迁移期间的单权威写入（single authoritative writer）、watcher fencing、
快照屏障与回滚持久性。仓库不依赖真实 Ceph 集群：使用确定性虚拟时钟和事件循环，
精确建模 Rados 排他锁 epoch、blacklist、快照稳定性状态、复制流水线和网络分区，
使验收测试可重复、无 flaky。

## 验收目标与映射

| 要求 | 实现位置 | 验证测试 |
| --- | --- | --- |
| 源/目标分叉写入必须为零 | `store.RadosStore.write` 的 epoch + blacklist 裁决；`coordinator._verify_no_divergence` | `test_zero_divergent_writes_end_to_end`、`test_no_divergence_event_recorded` |
| 迁移期间只有一个权威写入端 | fence 先于目标授权（`coordinator._step_after_fence` → `_step_handoff`），集群侧持久 epoch | `test_only_one_authority_ever_holds_source_lock`、`test_stale_writer_is_blacklisted_and_epoch_bumped` |
| 旧 watcher 重连后继续写必须被拒 | blacklist 跨重连持久化；`Watcher.invalidate` 立即失效本地 token | `tests/test_watcher_recovery.py`、`test_partitioned_writer_stays_fenced_after_heal` |
| snapshot 未稳定时禁止第二个导入任务 | 快照 `PREPARING → READY` 状态机 + `coordinator.request_import` 门控 | `tests/test_partial_import.py` |
| 切换停机时间 ≤ 30s | `MigrationMetrics.downtime`：fence 生效到目标接受首个探测写 | `test_downtime_within_30_seconds`（含超预算负向对照） |
| 迁移吞吐 ≥ 原链路 70% | 同并发下 `baseline_rtt / effective_rtt` 的流水线吞吐比 | `test_throughput_at_least_70_percent`（含低于阈值负向对照） |
| 回滚不丢失已提交对象 | `coordinator.rollback` 保全源对象版本并归还锁 | `tests/test_slo_and_rollback.py::RollbackTest` |

## 核心安全不变量

1. **Fencing 顺序**：源 writer 先被 blacklist 且锁 epoch 递增，之后目标端才获得写权限；
   两个权威窗口不可能重叠。
2. **Fence 持久化在集群侧**：watcher 进程内缓存的 epoch 失效后，重连、重试、
   分区期间缓存写入的 flush 都由 `RadosStore` 拒绝，客户端逻辑无法绕过。
3. **快照屏障**：屏障快照处于 `PREPARING` 或不存在时，任何导入任务都被门控拒绝；
   只有 `READY` 后才允许读取快照版本。
4. **回滚语义**：回滚把锁通过 `transfer_lock`（递增新 epoch）归还原 writer，
   已提交对象版本原样保留，并对目标导入器做 blacklist。

## 目录结构

```
rbd_migration/
  clock.py        虚拟时钟与确定性事件循环
  network.py      可注入延迟、可双向/单向分区的消息网络
  store.py        Rados 原语：对象版本、排他锁 epoch、blacklist、快照状态机
  watcher.py      写入客户端：重连、超时重试、fencing 后全路径拒绝
  coordinator.py  迁移状态机、复制流水线、cutover、回滚与指标
  topology.py     装配一个完整迁移世界
  acceptance.py   可运行验收报告（三场景 + SLO + 回滚）
tests/            23 个 unittest 用例，含两个负向对照
```

## 运行

无需第三方依赖，Python 3.10+（开发环境为 3.14）。

```bash
# 单元/场景测试
python3 -m unittest discover -s tests -v

# 完整验收报告（人类可读）
python3 -m rbd_migration.acceptance

# 机器可读报告，退出码 0=全部通过，1=存在失败
python3 -m rbd_migration.acceptance --json
```

## 建模边界

这是 RBD/Rados 安全语义的**行为级模拟器**，不是 Ceph 源码分支：不经过真实 OSD、
MDS 网络栈或 librbd。所有时序来自虚拟时钟，SLO 的绝对数值（如 0.1s 停机）用于
验证机制与预算比较；真实环境接入时需把 `store.py` 的裁决点替换为对
`rbd task migration prepare/commit/abort` 与 monitor blacklist 的实际调用，
测试场景与断言保持不变。
