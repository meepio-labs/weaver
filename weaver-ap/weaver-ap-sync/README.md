# weaver-ap-sync · AP 跨节点同步

> 制品：`com.meepio.middleware:weaver-ap-sync` ｜ 父模块：`weaver-ap` ｜ 相关文档：[AP 总览](../README.md) · [整体架构设计](../../docs/architecture-design.md) · [流程图集](../../docs/flowcharts.md)

## 1. 模块定位

实现 AP 链路的节点间最终一致同步：按来源 `(epoch, seq)` 校验变更、Gap 缓冲与区间补齐、单源内部快照对齐、墓碑水位同步、服务摘要校验与修复，以及慢 peer 的非阻塞发送策略。模块只包含同步逻辑与 SPI，具体网络传输由 `weaver-server-grpc` 实现 `SyncTransport`。

## 2. 包结构与核心类

| 包 | 核心类 | 职责 |
|---|---|---|
| `ap.sync.api` | `SyncTransport`、`SyncBatch`、`SyncState`、`PullChangesCommand`、`EpochAnnouncement`、`EpochAnnounceAck`、`ServiceDigestResult` | 同步传输 SPI 与同步过程的数据结构/状态枚举 |
| `ap.sync.coordinator` | `ApSyncCoordinator` | 为每个 `(source, service)` 维护同步状态：按 `(epoch, seq)` 校验；未知 source/epoch 进入 `SNAPSHOT_SYNCING` 并缓冲实时事件；`syncStep` 拉取单源 `InternalApSnapshot` 安装后回放缓冲；透传 `prunedThroughSeq` 驱动墓碑 GC |
| `ap.sync.gap` | `GapBuffer` | 有界 Gap 缓冲（默认 1000 条）：检测到 `changeId > applied + 1` 时先缓冲实时变更，区间补齐后顺序应用并回放；溢出改为全量快照 |
| `ap.sync.sender` | `ClusterSyncSender` | 按 peer 批量推送变更；队列满时丢弃该 peer 当前批次并标记待补拉，绝不阻塞本地写 |
| `ap.sync.digest` | `ServiceDigestCalculator` | 计算服务级摘要（用于 30s 周期反熵校验） |
| `ap.sync.repair` | `ServiceDigestRepairer` | 摘要不一致时发起修复：仅本地不领先时向对端拉取快照对齐（`SKIPPED_LOCAL_AHEAD` 保护），单服务 single-flight |

## 3. 核心流程

1. **实时变更**：本地写成功事件经 `ClusterSyncSender` 推给 peer（`ClusterSync` bidi 流）；
2. **顺序校验**：对端 `ApSyncCoordinator` 校验 `(epoch, seq)`：`seq <= applied` 丢弃；`seq == applied + 1` 直接应用；`seq > applied + 1` 进入 Gap 缓冲并触发区间拉取；
3. **Gap 补齐**：通过 `PullChanges` 拉取缺失区间，按序应用后回放缓冲；缓冲溢出或区间被裁剪（`prunedThroughSeq`）则升级为拉取单源 `InternalApSnapshot`；
4. **快照对齐**：未知 source/epoch 或新 epoch 通告时先进入 `SNAPSHOT_SYNCING`，拉取并安装快照，回放期间缓冲的实时事件；
5. **摘要反熵**：`ServiceDigestRepairer` 周期比较服务摘要，不一致且本地不领先时拉取对端快照对齐；固定发起方向避免双向风暴；
6. **墓碑闭环**：发送端日志截断水位通过 `applyPrunedThroughSeq` 同步给接收端，接收端清理该水位之前的墓碑。

## 4. 关键约束

- 同步失败/队列满**不阻塞本地写路径**，只影响该 peer 的收敛速度与待补拉标记；
- 摘要只用于发现静默丢失/链路异常，不作为主同步链路；
- 单服务对齐 single-flight，避免并发快照风暴；
- `SyncTransport` 只抽象传输，不在本模块引入 gRPC 依赖（便于单测注入内存实现）。

## 5. 依赖关系

- 依赖 `weaver-ap-core`、`weaver-ap-model`、`weaver-common`、`weaver-foundation`、`weaver-observability`。
- 由 `weaver-server-grpc`（`GrpcSyncTransport`）与 `weaver-server-core`（`ClusterRuntime` 周期调度）装配使用。

## 6. 测试

- 单测覆盖顺序/重复/旧 epoch、Gap 缓冲与回放、截断/溢出/无进度、bootstrap anchor、墓碑 prune 水位、摘要修复发起方向与 `SKIPPED_LOCAL_AHEAD` 保护。
