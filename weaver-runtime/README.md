# weaver-runtime · 服务端运行支撑

> 制品：`com.meepio.middleware:weaver-runtime` ｜ 层：服务端运行支撑 ｜ 相关文档：[整体架构设计](../docs/architecture-design.md) · [架构说明](../docs/architecture.md) · [并发与线程模型](../docs/architecture.md#10-并发与线程模型)

## 1. 模块定位

提供服务端专用的基础运行设施：按 key 分片的串行执行器、命名线程工厂、有界队列与令牌桶限流。该模块只服务服务端，SDK 禁止依赖。

## 2. 包结构与核心类

| 包 | 核心类 | 职责 |
|---|---|---|
| `runtime.executor` | `KeyedShardExecutor` | 按 key（通常是 `ServiceKey`）哈希到固定分片，分片内单线程串行执行任务，保证单服务状态变更无锁串行；提供关闭与任务拒绝语义 |
| `runtime.executor` | `NamedThreadFactory` | 统一线程命名与守护/非守护配置，便于线程栈与监控排查 |
| `runtime.queue` | `BoundedQueue` | 有界队列封装：容量约束与溢出策略，避免无界积压导致 OOM |
| `runtime.ratelimit` | `TokenBucket` | 令牌桶：管理面限流与后续接入层限速使用，支持突发与补充速率 |

## 3. 关键语义与约束

- **分片串行**：AP 状态变更（注册、注销、心跳、远端应用、健康翻转、epoch 重置）在 `ServiceKey` 对应分片内串行执行，避免多锁死锁；分片内**禁止**阻塞 RPC、`sleep`、同步等待 Future；
- **单服务瓶颈声明**：M1/M2 不做服务内子分片；超大单服务（数万实例、高频变更）会受单分片串行限制，需要业务侧拆 `serviceKey`（namespace/group/serviceName，group 可作业务分组）分流或后续引入子分片；
- **快照 O(1)**：分片线程内不得全量复制实例表，配合 `foundation.collection.PersistentMap` 通过不可变引用捕获快照；
- **有界优先**：所有队列/缓冲区必须有界，溢出走明确降级路径（丢弃、标记补拉、返回 `OVERLOADED`/`RATE_LIMITED`），不得无限增长；
- **线程可达性**：线程池/调度器通过 `NamedThreadFactory` 命名，便于监控与故障定位。

## 4. 依赖关系

- 依赖 `weaver-foundation`。
- 被 `weaver-cp-raft`、`weaver-server-probe`、`weaver-server-admin`、`weaver-server-core` 等服务端模块使用；SDK 禁止依赖。

## 5. 测试

- 单测覆盖分片哈希稳定性、同 key 串行顺序、关闭拒绝、队列有界行为与令牌桶补充/突发语义。
