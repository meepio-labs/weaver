# weaver-ap-model · AP 领域模型

> 制品：`com.meepio.middleware:weaver-ap-model` ｜ 父模块：`weaver-ap` ｜ 相关文档：[AP 总览](../README.md) · [整体架构设计](../../docs/architecture-design.md)

## 1. 模块定位

定义 AP 链路的不可变领域模型：服务/实例键、实例注册与权威记录、健康 overlay、变更事件、来源 anchor、会话信息与内部快照。模型层**不包含状态机逻辑、线程与网络**，只提供数据结构与纯比较/判定辅助。

## 2. 包结构与核心类

| 包 | 核心类 | 职责 |
|---|---|---|
| `ap.model.instance` | `ServiceKey`（`namespace/group/serviceName`，group 必填非空；cluster 为实例属性）、`InstanceKey`、`InstanceRegistration`（含必填 `cluster`）、`InstanceRecord`（含 `cluster`）、`EventVersion`、`Durability`、`DeleteReason` | 服务坐标与实例唯一键；注册请求体；权威记录（含归属 `sourceNodeId/epoch/sessionId`、事件版本、HLC、墓碑与删除原因）；持久性枚举 |
| `ap.model.health` | `HealthKey`、`HealthRecord`、`HealthStatus`、`HealthConvergence` | 健康 overlay：按「实例键 + 探测来源节点」记录 HLC 与状态；`HealthConvergence` 负责多来源收敛（HLC 最新优先，同 HLC 按来源节点 ID 字典序 tie-break） |
| `ap.model.change` | `ChangeId`、`ChangeType`、`ChangeEvent` | 变更事件模型：`ChangeId=(epoch, seq)`；`ChangeType` 标识注册/注销/健康翻转等；`ChangeEvent` 携带来源、版本、记录/墓碑信息，用于同步与增量拉取 |
| `ap.model.anchor` | `SourceAnchor` | 单个 source 在单个服务上的 `(sourceNodeId, epoch, appliedChangeId)` 锚点，也是内部快照的组成部分 |
| `ap.model.session` | `SessionInfo`、`SessionState` | 会话信息（sessionId、resumeToken、sourceNodeId、epoch、状态与时间信息）；会话是临时实例生命周期载体 |
| `ap.model.snapshot` | `InternalApSnapshot` | 服务级内部快照：实例集合（含墓碑）、健康 overlay、各 source anchor 与 `prunedThroughSeq` 水位；**仅供集群内部 bootstrap/对齐，永不下发 SDK** |

## 3. 关键语义

- **不可变模型**：所有模型对象不可变，跨线程共享安全，便于快照 O(1) 引用；
- **事件版本**：`EventVersion` 基于 HLC + 来源节点，用于同源顺序与跨源 LWW 裁决；AP 跨 source 并发更新只保证最终收敛，不承诺「先写先赢」；
- **墓碑**：删除不物理移除，而是写墓碑标记 + `DeleteReason`；墓碑参与同步/内部快照与 GC 水位闭环；
- **健康与实例分离**：`HealthRecord` 独立于 `InstanceRecord`，不同探测节点的结论由 `HealthConvergence` 收敛，不修改实例记录本身；
- **内部快照隔离**：`InternalApSnapshot` 包含 anchor、墓碑、健康 overlay 与日志裁剪水位，与客户端视图类型完全分离。

## 4. 依赖关系

- 依赖 `weaver-foundation`。
- 被 `weaver-ap-core`、`weaver-ap-sync`、`weaver-ap-push`、`weaver-ap-bridge`、`weaver-cp-*` 及服务端装配模块使用。

## 5. 测试

- 由 `weaver-ap-core` 等模块的测试覆盖模型比较、健康收敛、版本与墓碑语义。
