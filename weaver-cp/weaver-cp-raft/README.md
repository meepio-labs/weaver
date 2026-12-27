# weaver-cp-raft · CP Raft 状态机与存储

> 制品：`com.meepio.middleware:weaver-cp-raft` ｜ 父模块：`weaver-cp` ｜ 相关文档：[CP 总览](../README.md) · [整体架构设计](../../docs/architecture-design.md) · [流程图集](../../docs/flowcharts.md)

## 1. 模块定位

CP 控制面的共识与持久化核心：适配 JRaft，实现确定性状态机 `CpStateMachine` / `CpRaftStateMachine`、幂等表与确定性 GC、状态机快照（v1/v2）、读模式（ReadIndex / LeaseRead）、纯 Java 文件日志存储与确定性二进制编解码。

## 2. 包结构与核心类

| 包 | 核心类 | 职责 |
|---|---|---|
| `cp.raft.config` | `CpRaftOptions` | Raft 选项：组 ID、节点地址、数据目录、快照阈值、读模式开关、幂等 GC 参数等 |
| `cp.raft.node` | `CpRaftNode`、`JraftCpRaftNode` | Raft 节点接口与 JRaft 实现：启动/停止、提交提案、ReadIndex/LeaseRead 查询、快照触发、Leader 判定 |
| `cp.raft.statemachine` | `CpStateMachine`、`CpRaftStateMachine`、`CpApplyCompletion` | 确定性状态机：应用 `CpCommand`，执行 ACL/命名空间/配额校验、幂等去重（返回首次结果）、原子替换投影缓存；`CpApplyCompletion` 用于异步提案等待 |
| `cp.raft.idempotency` | `IdempotencyTable`、`IdempotencyPolicy`、`IdempotencyResponseGuard` | 幂等表与 GC 策略：按日志内 `proposedAtMs` 判定过期，不依赖本地时钟；`IdempotencyResponseGuard` 对响应体做大小上限与两级校验（64KB） |
| `cp.raft.storage` | `FileLogStorage`、`WeaverJRaftServiceFactory` | 纯 Java 文件日志/元数据存储与 JRaft 服务工厂（避免依赖 RocksDB 等本地库） |
| `cp.raft.codec` / `cp.raft.internal.codec` | `CpWritePayloadCodec`、`CpBinaryIO`、`CpCommandCodec`、`CpPayloadCodec`、`CpStateSnapshotCodec` | 确定性编解码：命令/载荷/状态快照二进制格式；v2 快照末尾追加 `probePolicies`，兼容解码 v1 |

## 3. 核心流程与约束

- **写路径**：`CpWriteService` 构造 `CpCommand` → `JraftCpRaftNode.propose` → Raft 复制与多数派提交 → `CpRaftStateMachine.apply` 校验策略/幂等并更新投影 → 返回 `CpWriteResult`；重复幂等键直接返回首次结果；
- **读路径**：默认 `ReadIndex`（确认领导权 + 等待本地 apply 追平）；`LEASE_READ` 可选且租约不确定时降级；`LOCAL_CACHE_READ` 显式 opt-in；
- **健康永不进 Raft**：状态机与日志载荷不包含任何健康状态字段；
- **确定性要求**：状态机应用过程不得读取系统时钟/随机数/环境；幂等表 GC 使用日志中的 `proposedAtMs`，保证多副本状态一致；
- **快照**：`CpStateSnapshotCodec` 独立格式，与 `InternalApSnapshot`、客户端快照、SDK 磁盘快照完全分离；快照包含幂等表、索引、策略等，避免与 AP 结构混用；
- **幂等响应上限**：响应体超过 64KB 或校验失败时拒绝/降级，防止大 payload 导致日志与快照膨胀。

## 4. 依赖关系

- 依赖 `weaver-cp-model`、`weaver-cp-view`、`weaver-foundation`、`weaver-common`、`weaver-runtime`、`weaver-observability`，以及 JRaft 核心库。
- 被 `weaver-cp-service`、`weaver-server-core`（`CpRuntime`）使用。

## 5. 测试

- 单测覆盖确定性应用、幂等重放与 GC、快照 v1/v2 编解码兼容、损坏快照拒绝、ReadIndex/LeaseRead 行为与文件日志恢复。
