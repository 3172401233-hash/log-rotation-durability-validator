# log-rotation-durability-validator

零外部依赖的 Python 标准库参考实现与故障校验器。它把题面中的轮转、压缩、截断、磁盘水位、进程重启和重复投递拆成可复现剧本，并用真实临时文件、SQLite 持久状态、gzip 压缩和配对性能基准验证以下约束：

- 已进入持久批处理链路的日志在轮转、压缩失败和进程重启后不丢。
- 同一批日志在下游只产生一次有效写入；重试依靠批 ID 和下游幂等账本。
- 文件身份同时使用设备、inode、`statx` 出生时间和采集器分配的 `file_uid`；rename 保持同一身份，inode 复用或截断产生新的世代，offset 不跨文件/世代复用。
- 磁盘水位不足时，写入端在落盘前收到 `DiskPressureError`，健康状态暴露为 `disk_pressure`。
- 压缩队列、打开句柄、offset 缓存、重试状态和内存账本都有显式上限。
- 轮转恢复、采集吞吐、写入 P99 和资源上限由 `validate.py` 自动判定并写入 JSON 报告。

## 一分钟运行

```bash
./run_checks.sh
```

脚本依次执行编译检查、20 个 `unittest` 用例和快速验收门禁。快速验收包含 9 个核心故障剧本、4 个随机种子矩阵、朴素基线 canary、100k 记录吞吐配对基准和 3 轮、每轮 500 次持久写 P99 配对基准，本机通常约 10 秒完成。

也可以单独运行：

```bash
python3 -m unittest discover -s tests -v
python3 validate.py --quick
python3 validate.py                 # 更大的种子矩阵和性能样本
python3 validate.py --quick --no-write-report
```

报告写入：

- `artifacts/log-rotation-durability-report.json`：完整门禁、剧本、性能和资源快照。
- `artifacts/result.json`：只包含总体结果和门禁列表。

运行环境为 Python 3.10+；当前开发和验证环境是 Python 3.14.4、Ubuntu 26.04 / WSL2、Linux 6.18。不需要网络、第三方包、root、Docker 或外部数据库。

## 故障与强制机制

| 题面故障 | 本实现的处理 | 对应验证 |
| --- | --- | --- |
| 旧文件删除后未确认日志丢失 | 源文件回收必须同时满足所有批次 `delivered`、`durable_offset >= size`、压缩归档存在且校验通过；否则保留源文件 | `rotation_crash_exactly_once`、`compression_failure_nonblocking` |
| 多个采集器同时读同一文件 | 采集器启动时获取 `state/collector.lock` 的 `flock`；第二个采集器收到 `CollectorAlreadyRunning`，锁随进程关闭/退出释放 | `single_collector_leader_lock` |
| inode 复用后从旧 offset 继续 | 身份键为 `(device, inode, birth_ns)`，另有持久 UUID；新出生时间或新物理身份分配新 `file_uid` 和 `incarnation`，offset 从 0 开始 | `inode_reuse_does_not_reuse_offset` |
| rename 后轮转文件被当成新文件 | `statx` 出生时间在 rename 后不变，按物理身份找到原 `file_uid`，只更新路径和 ctime | `test_birth_identity_survives_rename...` |
| 截断后旧 offset 指向新内容 | 检测到尺寸回退或外部 truncate 事件时，旧世代标记 `truncated`，创建 `generation+1` 的新世代；批 ID 包含世代和偏移 | `truncation_starts_new_offset_generation` |
| 磁盘接近上限仍继续接收 | `DiskGuard` 在每次写批前检查剩余空间和使用率水位；不足则在调用文件写入前抛错并计数 | `disk_pressure_exposed_before_accept` |
| 压缩失败长期阻塞采集 | 压缩进入有界队列；worker 流式 gzip、校验、原子 rename；失败进入带退避的持久重试，采集和投递继续 | `compression_failure_nonblocking` |
| 重启后同一批重复提交 | 批次状态存 SQLite；启动把残留 `in_flight` 恢复为 `pending`；下游收据表以 `batch_id` 为主键，重试返回 duplicate | `crash_after_accept_retry`、`test_durable_record_sink_is_idempotent` |
| 内存状态无上限 | `Limits` 限制打开文件数、压缩队列条数/字节、offset LRU、重试 LRU、批大小和内存预算；超限时抛 `CapacityError` 或淘汰 | `real_memory_and_queue_caps`、`test_units.py` |
| 朴素实现无法证明校验有效 | 保留 path-only offset、双采集器、压缩先行阻塞、重启全量重放四个缺陷基线，验证它们稳定复现事故 | `naive_baseline_canary_reproduces_incidents` |

## 数据流

```text
LogWriter
  └─ DiskGuard 水位检查
       └─ app.log 追加写入

LogCollector.poll_once()
  ├─ discover_paths()
  │    └─ fingerprint_path(): dev + ino + statx btime/ctime
  ├─ reconcile()
  │    ├─ rename：按物理身份续接 file_uid
  │    ├─ inode 复用：新 file_uid
  │    └─ truncate：新 incarnation generation
  ├─ OpenHandlePool（LRU，max_open_files）
  ├─ 按完整行读取有界 chunk
  ├─ DurableStore.batches：batch_id = hash(file_uid, incarnation,
  │                                      generation, start, end, sha256)
  ├─ Downstream.deliver(batch)
  │    └─ SqliteDownstream / RecordedSqliteDownstream：batch_id 主键幂等
  └─ mark_batch_delivered()：批次 delivered，incarnation.durable_offset 单调推进

Archiver
  ├─ BoundedQueue(max_compression_jobs, max_compression_bytes)
  ├─ GzipCompressor：分块压缩 -> gzip 完整性读取 -> 原子 rename -> fsync 目录
  ├─ 失败：SQLite 重试状态 + 指数退避，不阻塞采集
  └─ reclaim_source_if_safe()：归档 verified 且所有批次 delivered 后才删除源文件
```

SQLite 使用 WAL 和 `synchronous=FULL`。批次元数据、文件世代、压缩任务、重试状态和事件都落盘；进程重启后从同一状态目录恢复。测试中的 `RecordedSqliteDownstream` 还记录每条 `log-seq` 的出现次数，端到端剧本要求每条记录恰好出现一次。

## 性能门禁口径

性能数字来自本机真实操作，不是固定输出：

- 轮转恢复：从执行 rename 和追加轮转后日志开始，到 `poll_once()` 发现新世代并完成读取为止；门禁 `recovery_ms <= 5000`。当前快速剧本实测通常为 1–4 ms。
- 采集吞吐：基线是按行读取并投递的朴素 path-offset tailer；加固链路使用 1 MiB 批、SQLite 批状态和持久幂等下游。快速档每轮 100,000 条、3 轮，取中位数比值；门禁 `hardened_tps / baseline_tps >= 0.85`。
- 写入 P99：在仓库所在 ext4 文件系统上，对 64 KiB 批做配对的 `write + fsync`；基线是裸 `os.write + os.fsync`，加固路径是 `LogWriter.append_batch(durable=True)`，包含磁盘水位检查、行/批大小校验和计数。快速档运行 3 轮、每轮 500 个配对样本，取各轮 P99 比值的中位数，门禁 `median(round ratios) <= 1.10`。磁盘水位检查使用 1 秒短缓存，对应生产中由磁盘监控周期刷新水位；功能剧本仍使用 `cache_ttl_ms=0` 和伪造磁盘立即验证拒绝路径。
- 资源上限：探针使用 `max_open_files=2`、`max_compression_jobs=2`、`max_offset_entries=2`、`memory_budget_bytes=12288` 等小上限，确认句柄池、LRU 和内存账本不会越过配置。

共享 WSL2/宿主机会造成 fsync 和调度抖动，因此报告同时保留每轮明细和合并 P99；CI 中若机器负载很高，应固定 CPU、使用独立磁盘或提高样本量。门禁阈值本身没有放宽。

## 目录结构

```text
log_rotation_validator/
  model.py          # 配置、枚举、错误、批次/任务模型、百分位和 SLO 数据结构
  bounded.py        # 内存账本、有界队列、有界 LRU、打开句柄池
  identity.py       # statx 出生时间、物理身份、确定性 batch_id、目录 fsync
  storage.py        # SQLite 事务状态：文件身份、世代、批次、压缩任务、事件
  downstream.py     # 内存/持久幂等下游、脚本故障下游、记录级审计下游
  disk.py           # 真实/伪造磁盘用量和水位门禁
  writer.py         # 带磁盘门禁和大小限制的日志写入器、安全 rotate/truncate
  archiver.py       # 有界压缩队列、流式 gzip、校验、原子替换和安全回收
  collector.py      # 采集主循环、身份对账、截断世代、投递、恢复、锁和资源快照
  baseline.py       # 题面缺陷的朴素基线和 canary
  scenarios.py      # 9 个核心剧本、资源探针和多种子随机矩阵
  performance.py    # 吞吐配对基准和持久写 P99 配对基准
  acceptance.py     # 门禁聚合、JSON 报告和退出状态
  pipeline.py       # 公共导出
validate.py         # 命令行验收入口
run_checks.sh      # compileall + unittest + quick validation
tests/              # 20 个 unittest
artifacts/          # 验收 JSON 报告
```

## 程序化使用

```python
from log_rotation_validator.acceptance import run_validation
from log_rotation_validator.scenarios import run_core_scenarios, run_seed_matrix

report = run_validation(quick=True)
print(report.ok)

for scenario in run_core_scenarios():
    assert scenario["passed"], scenario["violations"]

for seed_result in run_seed_matrix((1, 2, 3, 4)):
    assert seed_result["passed"], seed_result["violations"]
```

直接驱动采集器时，最小顺序是创建 `Limits`、`DiskGuard`、`DurableStore` 和幂等下游；构造 `LogCollector`；调用 `acquire_leader()`；反复 `poll_once()`；最后 `close()`。`scenarios.py` 中的 `open_world()` 和各剧本展示了完整的重启、轮转、压缩和故障注入顺序。

## 保证边界与生产映射

这个仓库是可执行的参考实现和校验器，不是现成的 Filebeat、Fluent Bit 或 Vector 插件。它证明状态机和验收方法可以在标准库环境中复现；生产落地时应替换为对应的真实组件：

- 用 `inotify`/`fanotify` 或更短轮询周期捕获 rename、truncate 和删除；当前确定性剧本通过真实文件操作和显式 truncate 事件驱动。
- 下游使用 Kafka/对象存储/日志服务的幂等 producer、事务 outbox 或服务端去重键；`SqliteDownstream` 只负责在本地证明幂等协议。
- 磁盘水位应来自定期 `statfs`/节点指标和压缩队列字节预算，写入端使用本地背压或准入拒绝，而不是等 `ENOSPC`。
- 轮转策略优先使用 rename + 新建文件并通知采集器；`copytruncate` 存在丢弃未读字节的固有窗口。本实现能检测截断并切换世代、拒绝复用 offset，但无法找回在采集前已被外部截断删除且尚未持久化的数据。
- 若要求断电而非仅进程崩溃后不丢，SQLite 保持 `synchronous=FULL`，并对日志写入的关键确认点使用 `fsync`；普通缓冲追加适合吞吐路径，批次持久化和下游提交构成恢复边界。
