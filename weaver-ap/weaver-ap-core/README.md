# weaver-ap-core · AP 核心状态机

> 制品：`com.meepio.middleware:weaver-ap-core` ｜ 父模块：`weaver-ap` ｜ 相关文档：[AP 总览](../README.md) · [整体架构设计](../../docs/architecture-design.md) · [流程图集](../../docs/flowcharts.md)

## 1. 模块定位

AP 数据面的核心状态机：以 `ApEngine` 为门面，按 `ServiceKey` 维护懒创建的服务状态（`ServiceApState`），在分片内串行处理会话、注册、心跳、条件删除、宽限/TTL 清理、远端变更应用、epoch 重置、健康翻转与内部快照捕获。本模块不依赖 gRPC/Spring/CP，是纯内存状态机 + 可注入时钟。

## 2. 包结构与核心类

| 包 | 核心类 | 职责 |
|---|---|---|
| `ap.core.api` | `ApEngine`、`ApplyResult`、`HelloResult`、`HeartbeatResult` | 对外唯一门面与结果枚举：会话操作、注册/注销/心跳、远端应用、epoch reset、健康翻转、快照、查询与日志视图 |
| `ap.core.shard` | `ServiceApState` | 单服务 AP 状态：不可变实例表（`PersistentMap`）、墓碑、健康 overlay、origin 变更日志、旋转状态与 `apRev`；写路径生成新不可变状态 |
| `ap.core.session` | `SessionTable`、`IdGenerator`、`UuidIdGenerator`、`SessionExpiry` | 会话表与生命周期（ACTIVE/GRACE/CLOSED）；resume token 轮换；宽限期与 TTL 到期计算（会话模型 `SessionInfo`/`SessionState` 位于 `weaver-ap-model`） |
| `ap.core.changelog` | `OriginChangeLog`、`ChangeEventSizer` | 本节点 origin 变更日志：按时间（5min）/字节（256MB/服务）/条数（50w/服务）先到先截断；节点级总预算 4GB；截断清理对应墓碑；支持区间拉取与 prune 水位 |
| `ap.core.instance` | `RegisterOutcome` | 批量注册的单条结果（逐条部分成功，不回滚整批） |
| `ap.core.listener` | `ServiceChangeListener` | 服务变更监听 SPI：通知推送/监控在某服务 `apRev` 推进时标脏；监听器实现必须非阻塞 |

## 3. 核心写路径

| 操作 | 关键语义 |
|---|---|
| `openSession` / `hello` | 新建会话返回 `sessionId` + `resumeToken`；resume 成功轮换 token（旧 token 失效）且返回 `resumed=true`；resume 失败不报 `SESSION_NOT_FOUND`，由上层新建会话并返回 `resumed=false`、`code=OK` |
| `register` | 校验会话 ACTIVE；内容与现有记录相同的重注册幂等（不分配 seq、不推进 `apRev`）；新实例/内容变化分配 `eventVersion`、写记录、分配 `seq` 生成变更事件并推进 `apRev` |
| `heartbeat` | 纯续租：刷新会话/实例最后心跳时间，不分配 seq、不广播、不推送、不推进 `apRev` |
| `deregister` / `closeSession` | 校验归属（sessionId/sourceNodeId）与事件版本后写墓碑 + 生成 `DEREGISTER` 事件；旧归属不能覆盖新注册 |
| `disconnectSession` / `expireDisconnectGrace` | 断连进入宽限期（默认 3s）；到期执行条件删除并生成墓碑，返回实际删除数 |
| `expireSessionTtl` | 周期兜底扫描；判定使用扫描时刻的新 HLC（防止心跳后元数据更新导致实例泄漏），删除前仍校验归属与事件版本 |
| `applyRemoteChange` | 按来源 `(epoch, seq)` 校验顺序：旧/重复丢弃，不连续返回需补齐（由 `GapBuffer`/快照对齐处理）；应用后推进 source anchor 与服务 `apRev` |
| `resetSourceForNewEpoch` | 收到某来源更高 epoch：清理该来源在本服务旧实例与旧 anchor，标记需按新 epoch 做基线快照对齐 |
| `probeHealth` | 写入本探测节点视角的健康 overlay；仅在状态翻转时生成 `HEALTH_STATUS` 事件；持续相同结果不产生事件、不占日志、不推进 `apRev` |
| `captureInternalSnapshot` / `install*Snapshot` | O(1) 获取不可变视图引用（`PersistentMap`）+ anchor 向量 + 墓碑 + 健康 overlay；安装单源快照或整体 bootstrap 快照 |
| `pullOrigin` / `pruneOriginLog` / `applyPrunedThroughSeq` | 增量区间拉取或返回「已超窗需全量快照」；接收端按 `prunedThroughSeq` 清理墓碑，形成墓碑 GC 闭环 |

## 4. 关键约束

- **分片串行**：同一 `ServiceKey` 的状态变更串行执行；分片线程内禁止阻塞 RPC/sleep/等待 Future；
- **条件删除**：任何删除（注销、宽限、TTL、驱逐）必须校验归属与事件版本，防止旧墓碑覆盖新注册；
- **COW 快照**：使用 `PersistentMap` 结构共享，禁止分片线程全量复制实例表；
- **健康不进 Raft/CP**：健康只写 AP overlay 与 AP 变更日志；
- **LWW 声明**：跨 source 冲突只保证最终收敛，不支持业务级互斥语义（需要互斥请走 CP 持久实例 + 版本号 CAS）。

## 5. 依赖关系

- 依赖 `weaver-ap-model`、`weaver-foundation`、`weaver-common`、`weaver-observability`。
- 被 `weaver-ap-sync`、`weaver-ap-push`、`weaver-server-probe`、`weaver-server-grpc`、`weaver-server-core` 等使用。

## 6. 测试

- 单测覆盖注册幂等、条件删除、心跳零事件、宽限/TTL 清理、epoch reset、远端应用顺序、健康翻转、日志截断与墓碑 GC、快照安装。
