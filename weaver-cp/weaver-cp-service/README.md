# weaver-cp-service · CP 控制面应用服务

> 制品：`com.meepio.middleware:weaver-cp-service` ｜ 父模块：`weaver-cp` ｜ 相关文档：[CP 总览](../README.md) · [整体架构设计](../../docs/architecture-design.md)

## 1. 模块定位

CP 控制面对外应用服务层：解析与规范化写请求、计算请求哈希与幂等键、提交 Raft 提案；解析读查询、执行读屏障并编码结果；提供 AP+CP 合并的统一服务目录分页。对上层（gRPC / 管理 HTTP）暴露统一门面 `CpControlService`。

## 2. 包结构与核心类

| 包 | 核心类 | 职责 |
|---|---|---|
| `cp.service.api` | `CpControlService`、`CpWriteInput`/`CpWriteOutcome`、`CpReadInput`/`CpReadOutcome` | 控制面门面与输入/输出模型；gRPC `CpWrite`/`CpRead` 与管理 HTTP `/cp/write`、`/cp/read` 共用 |
| `cp.service` | `DefaultCpControlService` | 默认门面实现：组合写/读/目录服务 |
| `cp.service.write` | `CpWriteService`、`CpOperationParser`、`CpRequestHash` | 写路径：解析载荷、规范化为 `CpCommand`、计算请求哈希/幂等键、提交状态机；处理策略/配额/ACL/命名空间/持久实例/探测策略写入 |
| `cp.service.read` | `CpReadService`、`CpQueryParser`、`CpQuery`、`CpReadPayloadCodec` | 读路径：解析 `service/...`、`namespace/...`、`quota/...`、`acl`、`probe/...` 查询；执行读一致性策略并编码确定性载荷 |
| `cp.service.catalog` | `ServiceCatalogService`、`ServiceCatalogSource`、`ListServicesQuery`、`ListServicesPage`、`ServiceRef`、`ServiceListEntry` | 统一服务目录：合并 AP 服务目录源（`ServiceCatalogSource` 由 `weaver-server-core` 的 `ApServiceCatalogSource` 实现）与 CP 投影，支持分页与过滤 |

## 3. 写操作与权限

| 操作 | 载荷 | 权限/约束 |
|---|---|---|
| `PUT_NAMESPACE` | `NamespaceWrite` | `ADMIN`；控制命名空间启停 |
| `PUT_SERVICE_POLICY` | `ServicePolicyWrite` | `ADMIN`；服务默认权重/标签等 |
| `PUT_ACL_ENTRY` | `AclEntryWrite` | `ADMIN`；ACL 条目 |
| `PUT_QUOTA_POLICY` | `QuotaPolicyWrite` | `ADMIN`；实例/服务配额 |
| `PUT_PERSISTENT_INSTANCE` | `PersistentInstanceWrite` | `WRITE`；持久实例写入（需命名空间启用、配额允许） |
| `DELETE_PERSISTENT_INSTANCE` | `PersistentInstanceDelete` | `WRITE`；删除类不拦截命名空间禁用 |
| `PUT_PROBE_POLICY` | `ProbePolicyWrite` | `ADMIN`；受命名空间启停保护；不推进 `cpRev` |

> 管理 HTTP 的 CP 写会携带已认证主体 `principalId`；gRPC `CpWrite` 当前未携带主体时按 `anonymous` 处理（数据面 ACL 待 Token/mTLS 认证后扩展）。

## 4. 读查询语法

- `service/{namespace}/{serviceName}` 或 `service/{namespace}/{serviceName}/{cluster}`：单服务 CP 投影（CP 默认 cluster 为空串）；
- `namespace/{namespace}`：命名空间配置；
- `quota/{namespace}/{serviceName}`：生效配额（`serviceName` 可为 `*`）；
- `acl`：全部 ACL 条目；
- `probe/{namespace}/{serviceName}[/{cluster}]`：服务级探测策略（未配置返回 `found=false`）。

## 5. 约束

- 写路径不做本地状态变更，全部通过状态机提案保证线性一致；
- 读默认强一致（`READ_INDEX`）；`LOCAL_CACHE_READ` 必须显式 opt-in；
- 幂等键由请求内容哈希派生，重试同一请求直接返回首次结果；
- 独立 `weaver-cp-service` 不直接依赖 gRPC/HTTP 传输，传输适配在 `weaver-server-grpc` / `weaver-server-admin`。

## 6. 依赖关系

- 依赖 `weaver-cp-model`、`weaver-cp-view`、`weaver-cp-raft`、`weaver-foundation`、`weaver-common`。
- 被 `weaver-server-grpc`、`weaver-server-admin`（通过 `CpAdminPort` 适配）、`weaver-server-core`（`CpRuntime` 装配）使用。

## 7. 测试

- 单测覆盖载荷解析/规范化、请求哈希幂等、读查询解析与编码、服务目录分页、权限与命名空间/配额拒绝路径。
