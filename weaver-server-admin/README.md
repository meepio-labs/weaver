# weaver-server-admin · 管理后台 HTTP 后端

> 制品：`com.meepio.middleware:weaver-server-admin` ｜ 层：运维适配层 ｜ 相关文档：[整体架构设计](../docs/architecture-design.md) · [接入文档 §7](../docs/integration-guide.md) · 控制台页面：[weaver-console](../weaver-console/README.md)

## 1. 模块定位

管理后台的 HTTP 薄适配层：提供运维管理 API（只读查询、受控同步动作、CP 读写转发）、鉴权/角色/限流/审计、健康探针、Prometheus 文本指标与内置单页控制台路由。它**不持有 AP/CP 状态**，只通过 `AdminPorts` 端口调用服务端组合根注入的适配器；能力未启用时端口为 `null`，路由返回 `UNSUPPORTED`。

## 2. 包结构与核心类

| 包 | 核心类 | 职责 |
|---|---|---|
| `server.admin` | `AdminPorts` | 管理面领域端口聚合：服务目录、实例、会话、推送、集群、同步、CP、指标、健康 |
| `server.admin.http` | `AdminHttpServer`、`AdminDispatcher`、`AdminHttpRequest`/`AdminHttpResponse`、`AdminHttpSupport`、`HttpErrorMapper` | JDK `HttpServer` 传输与交换；路由分发、限流、统一异常/错误映射；拆分处理器组 `AdminQueryHandlers`（查询）、`AdminCpHandlers`（CP 读写）、`AdminSyncHandlers`（同步动作）；`AdminJsonViews` 输出 JSON 视图 |
| `server.admin.http` | `AdminConsolePage` | 从 classpath 加载 `weaver-console` 的 `/console/index.html`，在 `GET /`、`/index.html`、`/weaver/admin/`、`/weaver/admin/console` 提供免鉴权页面 |
| `server.admin.auth` | `AdminAuthenticator`、`AdminPrincipal`、`AdminRole`、`StaticBearerTokenAuthenticator` | 静态 Bearer Token 认证；角色 `VIEWER` / `OPERATOR` / `ADMIN`；令牌规格 `principalId:role:token` |
| `server.admin.audit` | `AdminAuditLog`、`AdminAuditRecord`、`AdminAuditRecorder`、`InMemoryAdminAuditLog`、`FileAdminAuditLog` | 审计记录与存储：默认有界内存；配置 `--admin-audit-file` 后异步 JSON Lines 追加 + 批量 fsync，停机排空；不记录明文令牌或请求体 |
| `server.admin.config` | `AdminServerConfig` | 管理面独立配置（监听地址/端口/令牌/审计文件/限流参数），默认仅回环且拒绝匿名 |
| `server.admin.service` / `instance` / `session` / `push` / `cluster` / `sync` / `cp` / `metrics` / `health` / `query` | 各 `*Port`、`*View`、分页/查询对象 | 管理视图模型与领域端口契约；合并视图与内部调试视图分离；会话视图永不输出 `resumeToken` |

## 3. 路由与安全

- **路由前缀**：`/weaver/admin/v1`，与数据面 gRPC 端口分离；
- **页面路由（免鉴权）**：`GET /`、`GET /index.html`、`GET /weaver/admin/`、`GET /weaver/admin/console`（静态单页，不含凭据）；
- **探针（免鉴权、不占读限流额度）**：`/healthz`（存活）、`/readyz`（组件就绪，未就绪返回 503 与检查明细）；
- **指标**：`/metrics`（JSON）与 `/metrics/prometheus`（`text/plain; version=0.0.4`，需 `VIEWER` 令牌）；
- **查询路由**：服务目录/实例/会话/推送/集群/同步/指标/审计等只读接口，受角色与读限流控制；
- **受控动作**：摘要校验/快照对齐等同步动作需 `OPERATOR`；CP 读写转发走 `CpAdminPort`（写需相应角色）；
- **独立资源**：独立线程池 + 令牌桶限流（通用与写/维护分档）；管理面异常/限流不影响数据面。

## 4. 依赖关系

- 内部仅依赖 `weaver-common`、`weaver-foundation`、`weaver-runtime`、`weaver-console` 与 Jackson（协议/JSON 序列化），不依赖 AP/CP 状态机；
- 领域适配由 `weaver-server-core` 的 `server.wiring` 实现并注入 `AdminPorts`。

## 5. 测试

- 单测覆盖路由匹配、鉴权/角色、限流、审计写入与排空、错误码映射、JSON 视图、控制台页面路由、探针与 Prometheus 输出。

## 逻辑分组（group）查询

- 服务目录 `GET /weaver/admin/v1/services` 支持可选查询参数 `?group=gray` 精确过滤；服务摘要/实例/单实例/同步状态接口必须显式携带 `?group=`（缺失返回 400）；
- 服务标识 JSON 固定输出 `namespace/group/serviceName/path`（`path` 为 `namespace/group/serviceName`）；cluster 是实例视图字段 `instance.cluster`，不再是服务标识维度；
- 内置控制台已提供 group 过滤输入与实例查询 group/cluster 参数；服务详情/实例路径不再包含 cluster 段；CP 读查询支持 `service/{ns}/{svc}/{group}` 与 `probe/{ns}/{svc}/{group}`。
