# weaver-ap · AP 临时实例链路（聚合模块）

> 制品：`com.meepio.middleware:weaver-ap`（`pom` 聚合）｜ 层：AP 数据面 ｜ 相关文档：[整体架构设计](../docs/architecture-design.md) · [架构说明](../docs/architecture.md) · [流程图集](../docs/flowcharts.md)

## 1. 模块定位

AP（可用性优先）链路承载**临时实例**的注册、心跳、注销、会话生命周期、健康 overlay、集群同步、SWIM 成员管理与客户端推送。它不依赖 Raft，不把健康状态写入 CP；网络分区时优先可用性，依赖 SWIM + epoch + 墓碑/快照完成最终收敛。

## 2. 子模块清单

| 子模块 | 职责 | 依赖（内部） | 文档 |
|---|---|---|---|
| `weaver-ap-model` | AP 领域模型：实例、健康 overlay、变更事件、anchor、内部快照、会话 | foundation | [README](weaver-ap-model/README.md) |
| `weaver-ap-core` | AP 核心状态机：会话/注册/心跳/条件删除/日志/远端应用/epoch reset/健康翻转/快照 | ap-model、foundation、common、observability | [README](weaver-ap-core/README.md) |
| `weaver-ap-sync` | 集群同步：按 source `(epoch, seq)` 校验、Gap 缓冲、快照对齐、摘要修复 | ap-core、ap-model、common、foundation、observability | [README](weaver-ap-sync/README.md) |
| `weaver-ap-membership` | 成员与纪元：SWIM 探测/怀疑/死亡/驱逐、成员合并、epoch 注册表 | common、foundation | [README](weaver-ap-membership/README.md) |
| `weaver-ap-push` | 客户端推送：视图投影、AP+CP 合并、Dirty 合并、订阅注册表、分发引擎 | ap-core、ap-model、ap-bridge、cp-model、cp-view、common、foundation、observability | [README](weaver-ap-push/README.md) |
| `weaver-ap-bridge` | AP/CP 跨域只读桥接：服务键归一化与 CP 投影查找 | ap-model、cp-model、cp-view | [README](weaver-ap-bridge/README.md) |

## 3. 依赖方向

```text
foundation + common
        │
        ▼
   ap-model ──► ap-core ──► ap-sync
        │          │    └──► ap-push ──► (只读) cp-view / cp-model
        │          └──► ap-bridge
        └──► ap-membership
```

规则：`ap-*` 之间只允许自上而下依赖，不允许反向或循环依赖；`ap-push` 只读 CP 投影，禁止反向让 CP 依赖 AP；健康 overlay 只存在于 AP 模型与 AP 状态机，永不进入 CP/Raft。

## 4. 核心红线

1. **健康 overlay 独立**：健康状态按 `HealthKey(instanceKey, healthSourceNodeId)` 保存，不写入实例元数据、不进 CP/Raft；
2. **SUSPECT 不驱逐**：只有 SWIM `DEAD` 才触发 source 下线驱逐；epoch 变更触发 `resetSourceForNewEpoch`；
3. **条件删除**：删除/超时清理必须校验归属（sessionId/sourceNodeId）与事件版本，防止旧墓碑覆盖新注册；
4. **心跳零事件**：心跳只续租，不分配 seq、不推进 `apRev`、不推送；
5. **快照 O(1)**：分片内使用不可变状态引用捕获快照，禁止全量复制；
6. **四类快照隔离**：`InternalApSnapshot` 永不下发 SDK，客户端视图由 `ap-push` 独立投影。
