# weaver-cp-model · CP 领域模型

> 制品：`com.meepio.middleware:weaver-cp-model` ｜ 父模块：`weaver-cp` ｜ 相关文档：[CP 总览](../README.md) · [整体架构设计](../../docs/architecture-design.md)

## 1. 模块定位

定义 CP 链路的不可变领域模型：写命令与各类载荷、持久实例、策略/配额/ACL/命名空间/服务级探测策略、状态快照与幂等记录。模型层只包含数据结构、确定性编码所需的稳定字段与纯策略判定（`AclMatcher`），不含 Raft 与网络逻辑。

## 2. 包结构与核心类

| 包 | 核心类 | 职责 |
|---|---|---|
| `cp.model.command` | `CpCommand`、`CpOperation`、`CpWritePayload` | 写命令封装与操作类型枚举：`PUT_NAMESPACE`、`PUT_PERSISTENT_INSTANCE`、`DELETE_PERSISTENT_INSTANCE`、`PUT_SERVICE_POLICY`、`PUT_ACL_ENTRY`、`PUT_QUOTA_POLICY`、`PUT_PROBE_POLICY`；命令携带幂等键与 `proposedAtMs`（日志内时间，用于幂等 GC） |
| `cp.model.command.payload` | `PersistentInstanceWrite`、`PersistentInstanceDelete`、`ServicePolicyWrite`、`AclEntryWrite`、`QuotaPolicyWrite`、`NamespaceWrite`、`ProbePolicyWrite` | 各操作的确定性载荷对象；载荷解析/规范化/摘要由 `cp-service` 与 `cp-raft` 的编解码器处理 |
| `cp.model.persistent` | `CpServiceKey`、`CpInstanceKey`、`PersistentInstance`、`PersistentInstanceSpec` | 持久实例领域模型与唯一键；`CpServiceKey` 为 `(namespace, group, serviceName)` 三元组（group 必填非空）；cluster 为 `PersistentInstanceSpec.cluster` 必填实例属性 |
| `cp.model.policy` | `NamespaceConfig`、`ServicePolicy`、`QuotaPolicy`、`AclEntry`、`AclMatcher`、`ServiceProbePolicy` | 命名空间启停、服务默认权重/标签、配额、ACL 条目与匹配器（拒绝优先；配置条目后白名单默认拒绝；`*` 通配）；服务级主动探测策略（仅节点内部使用，不下发客户端） |
| `cp.model.result` | `CpApplyResult`、`CpWriteResult` | 状态机应用结果与写请求结果（含重复请求返回首次结果、错误码等） |
| `cp.model.state` | `CpStateSnapshot` | 状态机完整状态快照模型（持久实例、策略、ACL、配额、命名空间、探测策略、已应用索引等） |
| `cp.model.idempotency` | `IdempotencyKey`、`IdempotencyRecord` | 幂等键与记录：记录首次响应、过期时间等信息，用于重试返回与 GC |

## 3. 关键语义

- **确定性**：模型字段必须可稳定序列化/摘要，不能包含本地时间、随机数或非确定集合顺序；`proposedAtMs` 由提案方生成并随日志复制，状态机只使用日志内值；
- **健康隔离**：模型没有健康状态字段；探测策略同属 CP 配置，但探测结果只写 AP overlay；
- **ACL 语义**：`AclMatcher` 执行“显式拒绝优先于允许；未配置 ACL 时默认放行；配置后无命中默认拒绝”；
- **幂等响应边界**：幂等记录中的响应体有大小上限（64KB）与两级校验，避免大 payload 击穿 Raft 快照；业务需控制写请求体积；
- **兼容演进**：枚举序号参与确定性日志编解码，新增/调整枚举需评估兼容性并走协议评审。

## 4. 依赖关系

- 依赖 `weaver-foundation`、`weaver-common`。
- 被 `weaver-cp-view`、`weaver-cp-raft`、`weaver-cp-service`、`weaver-ap-push`（只读）、`weaver-ap-bridge`、`weaver-server-probe`、`weaver-server-grpc`、`weaver-server-admin` 等使用。

## 5. 测试

- 单测覆盖 `AclMatcher`、配额/命名空间校验、载荷构造、幂等键稳定性与快照模型完备性。
