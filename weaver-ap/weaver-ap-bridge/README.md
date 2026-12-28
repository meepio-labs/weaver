# weaver-ap-bridge · AP/CP 只读桥接

> 制品：`com.meepio.middleware:weaver-ap-bridge` ｜ 父模块：`weaver-ap` ｜ 相关文档：[AP 总览](../README.md) · [整体架构设计](../../docs/architecture-design.md)

## 1. 模块定位

提供 AP 与 CP 两个领域之间的**只读桥接最小层**：AP `ServiceKey` 与 CP `CpServiceKey` 三元组字段映射，以及基于 CP 投影的服务键查找。该模块刻意保持很小，不承载状态、网络、推送或决策逻辑，避免 AP 与 CP 双向耦合。

## 2. 包结构与核心类

| 包 | 核心类 | 职责 |
|---|---|---|
| `ap.bridge` | `CpServiceKeyAdapter` | 服务键类型映射（`ServiceKey` ↔ `CpServiceKey` 三元组）与 CP 投影键查找辅助（集群信息在实例属性中，不参与服务键） |

## 3. 设计约束

- **只读单向**：仅允许 AP 侧适配器读取 CP 投影模型/视图，禁止 CP 依赖 AP；
- **无状态**：不持有缓存、不启动线程、不做网络调用；
- **集中映射**：namespace/group/serviceName 精确匹配且禁止跨组回退，避免各调用点各自拼凑造成视图/策略查不到；
- **依赖最小化**：只依赖模型与视图模块（`weaver-ap-model`、`weaver-cp-model`、`weaver-cp-view`），不依赖状态机/Raft/传输层。

## 4. 依赖关系

- 依赖 `weaver-ap-model`、`weaver-cp-model`、`weaver-cp-view`。
- 被 `weaver-ap-push`、`weaver-server-probe`、`weaver-server-core` 使用。

## 5. 测试

- 单测覆盖服务键类型映射、查找键构造与边界输入校验。
