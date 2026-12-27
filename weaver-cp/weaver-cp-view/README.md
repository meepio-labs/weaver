# weaver-cp-view · CP 投影缓存与读一致性

> 制品：`com.meepio.middleware:weaver-cp-view` ｜ 父模块：`weaver-cp` ｜ 相关文档：[CP 总览](../README.md) · [整体架构设计](../../docs/architecture-design.md)

## 1. 模块定位

把 CP 状态机应用后的权威状态投影为**不可变只读视图**，供 AP+CP 合并视图、服务目录、管理查询与探测调度读取。同时定义 CP 读一致性等级与读策略。投影缓存只读、不持有 Raft 逻辑。

## 2. 包结构与核心类

| 包 | 核心类 | 职责 |
|---|---|---|
| `cp.view.projection` | `CpProjectionCache`、`CpServiceProjection`、`CpViewState` | 投影缓存：`CpViewState` 为不可变全量投影（持久实例、服务策略、ACL、配额、命名空间、探测策略、`cpRev` 等）；`CpServiceProjection` 为按服务的投影；状态机 apply 后原子替换并通知监听者 |
| `cp.view.api` | `CpProjectionView`、`CpViewReader` | 对外只读端口：按服务键读取投影、按查询读取配置/配额/ACL/探测策略等 |
| `cp.view.read` | `ConsistencyLevel`、`CpReadConsistencyPolicy` | 读一致性：`READ_INDEX`（默认强一致，确认领导权并等待 apply 追平）、`LOCAL_CACHE_READ`（显式 opt-in 的本地缓存读）、`LEASE_READ`（可选，租约失效/不确定时降级 ReadIndex） |
| `cp.view.watch` | `CpViewListener`、`CpViewChange` | 投影变更监听：`PushDispatcher` 注册监听，仅在受影响服务且 `cpRev` 推进时标脏 |
| `cp.view.digest` | `CpViewDigest` | 投影摘要：用于比较/调试与一致性观测 |

## 3. 关键语义与约束

- **不可变视图**：任何读取都拿到不可变快照引用，读路径无锁、无副作用；
- **只读不写**：投影缓存不直接修改状态，只由 Raft 状态机 apply 结果驱动更新；
- **cpRev 语义**：每次影响客户端可见内容的 CP 变更推进对应服务 `cpRev`；探测策略写入不推进 `cpRev`、不触发客户端推送；
- **默认强一致**：`CpReadService` 默认走 `ReadIndex`；`LOCAL_CACHE_READ` 只能显式开启；
- **健康隔离**：投影视图不包含健康状态；健康始终由 AP overlay 提供并合并到客户端视图；
- **Watch 语义**：监听者必须快速返回，禁止阻塞状态机 apply 线程。

## 4. 依赖关系

- 依赖 `weaver-cp-model`、`weaver-foundation`。
- 被 `weaver-cp-raft`、`weaver-cp-service`、`weaver-ap-push`、`weaver-ap-bridge`、`weaver-server-probe`、`weaver-server-core` 等只读使用。

## 5. 测试

- 单测覆盖投影原子替换、按服务投影、`cpRev` 推进、Watch 通知、读一致性策略选择与摘要稳定性。
