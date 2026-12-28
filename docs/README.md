# Weaver · 经纬（Meepio 自研注册中心）文档索引

> 冻结设计基线：[registry-design.md](../registry-design.md)（v1.2）。本文档集是设计基线的工程落地说明，
> 描述**当前代码实现范围**、架构拆分、关键流程与接入方式。协议语义、SLA、裁决规则以设计基线为唯一权威，
> 本文档不重新定义协议，只解释"代码现在长什么样、流程怎么走、怎么接"。

## 1. 文档清单与阅读顺序

| 顺序 | 文档 | 内容 | 适合读者 |
|---|---|---|---|
| 1 | [registry-design.md](../registry-design.md) | v1.2 完整设计方案（协议、裁决、SLA、里程碑、风险） | 所有人，评审基线 |
| 2 | [architecture-design.md](architecture-design.md) | **整体架构设计文档（含 Mermaid 流程图）**：设计目标与红线、系统上下文/逻辑分层/部署拓扑、模块依赖、领域模型、AP 写路径、跨节点同步、SWIM/epoch、CP 写/读路径、推送与快照、健康探测、SDK 生命周期、管理后台、一致性与故障矩阵 | 所有人，架构评审入口 |
| 3 | [architecture.md](architecture.md) | 工程架构说明：模块/包细节、状态机与同步/推送链路、并发模型、配置、实现状态矩阵 | 研发、架构评审 |
| 4 | [flowcharts.md](flowcharts.md) | 详细流程图集（26 张 Mermaid）：会话生命周期、注册/心跳/注销、宽限/TTL 清理、Gap 补齐、epoch 重置、SWIM 裁决、发版风暴合并推送、订阅应用、快照对齐、读路径、管理 HTTP 请求与装配流程 | 研发、测试、运维 |
| 5 | [modules.md](modules.md) | 模块详细文档索引：每个 Maven 模块（基础、AP、CP、服务端、SDK、演示）的独立 README（定位/边界/包结构/核心类/流程/依赖/测试） | 研发、接入方、运维 |
| 6 | [integration-guide.md](integration-guide.md) | 接入文档：服务端部署形态、协议与帧、配置项、SDK 接入（Java / Spring / Boot 2 / Boot 3 / Go）、当前可用 API 示例、错误码与重试、指标告警、管理 HTTP 管理 API 与边界、验收清单 | 业务接入方、SDK 研发、运维 |
| 7 | [backlog.md](backlog.md) | 后续待办与生产就绪清单：地址发现 / 去静态地址化；**Go-Live 检查清单**（P0/P1/P2、故障演练、容量与恢复验收场景） | 研发、架构、测试、运维 |
| 8 | [compatibility-guide.md](compatibility-guide.md) | **协议 / 状态 / 快照演进规范与 PR 检查清单**：分类兼容规则、变更决策树、影响文件速查、测试要求、可直接复制的评审 checklist 与常见反模式 | 研发、架构评审、测试 |

## 2. 实现状态总览

当前仓库是 **M1a 基础子集 + M1b 集群接线（多节点 AP 同步 / SWIM 成员运行 / 摘要对齐）+ M2 CP 控制面（JRaft 状态机 / 幂等表 / 投影缓存 / ReadIndex 读模式 / CP gRPC 控制面 / AP+CP 合并视图）+ 运维管理 API 后端（`weaver-server-admin` 管理 HTTP 薄适配层 + `weaver-server-core` 管理端口装配）+ 节点 epoch 水位持久化 + 主动健康探测（CP 服务级探测策略 + TCP/HTTP(S)/gRPC 探测，`server.probe`）+ 配置文件加载（`--config`）+ 普通 Java / Go / Spring / Spring Boot 2 / Spring Boot 3 完整客户端接入**：单节点 AP 核心语义、配套纯逻辑组件、`DiscoveryService` 的会话/订阅/快照拉取 gRPC 链路、`ClusterService` 的节点间同步/成员/epoch/摘要/内部快照 RPC 与 `ClusterRuntime` 调度、服务端运行时核心 `weaver-server-core` 与三种启动形态（原生启动器 `weaver-server` 支持单节点、`--seed` 集群模式、`--cp` CP 控制面模式、默认关闭的 `--admin-http` 管理 HTTP 模式、`--data-dir` epoch 水位持久化与 `--config` Properties 配置文件；普通 Spring `weaver-server-spring`；Spring Boot 2/3 starter）、`weaver-sdk`（OpenSession/心跳/批量注册/自动补注册/订阅/快照校验/断线重连/`SdkDiskSnapshot` 冷启动兜底）、`weaver-sdk-spring`、`weaver-sdk-spring-boot-starter`、`weaver-sdk-spring-boot3-starter` 以及 `weaver-sdk-go`（Go 1.23+ 独立 module）已实现并通过单测；**独立控制台前端页面工程**、DELTA 增量推送（默认关闭）与 MASS_CHURN 完整链路尚在规划中（管理 HTTP 后端已可被独立控制台或运维脚本接入）。

| 能力域 | 状态 | 说明 |
|---|---|---|
| proto 协议定义（`weaver-proto`） | 已冻结并生成 | `service_discovery.proto`，`weaver.v1`，Java 包 `com.meepio.middleware.weaver.proto` |
| 公共基础（foundation / common / runtime / observability） | 已实现 | foundation：可注入时钟、HLC、版本二元组、稳定序列化、持久化 Map；common：错误码与配置；runtime：分片执行器、有界队列、令牌桶；observability：`MetricsRegistry`（Counter/Gauge）、指标常量、Trace |
| AP 领域模型（ap-model） | 已实现 | 实例、健康 overlay、变更事件、anchor、内部快照、会话模型；四类快照类型分离 |
| AP 核心（ap-core） | 已实现 | 会话表、注册幂等、心跳纯续租、条件删除、宽限期/TTL、显式 Close 立即删除、origin 日志、墓碑水位 GC、远端 (epoch,seq) 校验、epoch reset、健康翻转、O(1) 快照指针；支持服务变更监听器（`ap.listener`） |
| 集群同步（ap-sync + server.cluster） | 已接线 | `ApSyncCoordinator`（per-source `(epoch, seq)` 校验、Gap 缓冲、快照对齐、`prunedThroughSeq` 墓碑水位）、`ClusterSyncSender`（慢 peer 丢弃并标记补拉）、`ServiceDigestRepairer`（摘要对齐，本地领先保护 `SKIPPED_LOCAL_AHEAD`）、`ClusterRuntime` 周期调度（SWIM / 同步 / 摘要） |
| SWIM 成员 / epoch 注册表（ap-membership） | 已接线 | `SwimRuntime` 运行 Gossip 与探测、`MemberStateMerger` 同代次 `DEAD > SUSPECT > ALIVE`、DEAD 宽限期驱逐与更高 incarnation ALIVE 取消驱逐、`EpochRegistry` 启动 `AnnounceEpoch` 通告与 epoch 回退拒绝 |
| 推送（ap-push） | 已接入 gRPC | 客户端快照投影、Dirty 合并窗口、订阅注册表（`ap.push.subscription`）、合并分发引擎（`ap.push.dispatch`）、有界推送流会话（`server.grpc.stream`） |
| gRPC 服务（server-grpc） | 已接线 | 错误码映射、proto 映射器、`DiscoveryServiceImpl`：`OpenSession`（会话帧全链路）、`Subscribe`（先基线后合并推送）、`FetchServiceSnapshot`（分片快照）、`CpWrite`/`CpRead`/`ListServices`（启用 CP 时路由到 `CpControlService`，未启用返回 UNIMPLEMENTED）；`ClusterServiceImpl`：`AnnounceEpoch`/`Ping`/`Gossip`/`ClusterSync`/`PullChanges`/`FetchInternalSnapshot`/`ServiceDigest` 全部接入并校验 `protocol_version`；`transport` 包提供 `GrpcSyncTransport`/`GrpcMembershipTransport`/`DefaultClusterPeerResolver` |
| CP 链路（weaver-cp-*） | 已实现（M2 核心） | `weaver-cp-model`（命令/结果/状态/持久实例/策略/幂等记录）、`weaver-cp-codec`（轻量确定性二进制编解码，供服务端与 SDK 共用，不依赖 JRaft）、`weaver-cp-view`（`CpProjectionCache` 不可变投影，删除后保留空投影墓碑维持 `cpRev` 单调）、`weaver-cp-raft`（JRaft 状态机、幂等表、快照、ReadIndex/LeaseRead、纯 Java 文件日志存储）、`weaver-cp-service`（`CpWriteService`/`CpReadService`/`ServiceCatalogService` 与 `DefaultCpControlService`） |
| 服务端运行时核心（server-core）与原生启动器（server） | 已实现（单节点 + 集群模式 + CP 模式 + 管理 HTTP 模式 + epoch 持久化 + 主动探测 + 配置文件加载；原生 / 普通 Spring / Boot 2/3 三种启动形态） | `weaver-server-core`：`DiscoveryNodeServer` 组合根（AP 引擎 + 推送 + gRPC Server + `ClusterService` + 可选 `CpRuntime` + 可选 `AdminHttpServer` + 可选 `ProbeScheduler` 装配）、`ServerOptions` 启动选项、`MaintenanceScheduler`（宽限期 1s / TTL 15s 周期清理）、`ClusterRuntime`（SWIM/同步/摘要调度、DEAD 驱逐、epoch 通告）、`CpRuntime`（JRaft 启动/停止、投影缓存注入推送、控制面服务注入 gRPC、共享节点指标注册表）、`server.wiring` 管理端口适配器（服务目录/实例/会话/推送/集群/同步/CP/指标/健康探针）、`NodeEpochStore`/`NodeEpochBootstrap`（`epoch.state` 原子持久化、回退拒绝、nodeId 绑定）、`SeedNode`、独立模块 `weaver-server-probe` 的 `server.probe`（rendezvous hash 指派、TCP/HTTP(S)/gRPC 探测、CP 服务级策略、阈值防抖、指数退避、探测指标）；`weaver-server` 仅保留原生启动器：`WeaverServerMain` 命令行入口、`ServerArgs`（`--config`/`--data-dir`/`--advertise-host`/`--up-epoch`/可重复 `--seed`/`--cp*`/`--admin-*`）、`ServerConfigFile`（`--config` UTF-8 Properties 强校验加载与 `weaver.registry.*` 覆盖） |
| 服务端 Spring 支持 | 已实现（普通 Spring + Boot 2 + Boot 3） | `weaver-server-spring`（普通 Spring `WeaverServerConfiguration` / `ServerPropertyBinder` / `ServerEnabledCondition`，共享 `WeaverServerProperties`/`WeaverServerLifecycle`/版本校验）+ `weaver-server-spring-boot-starter`（Boot 2，Java 8，`spring.factories`）+ `weaver-server-spring-boot3-starter`（Boot 3，target 17，`AutoConfiguration.imports`）：按 `weaver.server.*` 创建并随容器启停 `DiscoveryNodeServer`，服务端 lifecycle phase 低于 SDK 客户端，支持 `weaver.server.enabled=false` 退出与 Bean 覆盖 |
| 管理控制台前端模块（`weaver-console`） | 已实现（独立模块，静态单页） | 独立维护 `console/index.html`（无外部 CDN/npm 构建），由 `weaver-server-admin` classpath 加载并在 `http://<admin-host>:<admin-port>/`、`/index.html`、`/weaver/admin/console` 提供；当前推荐管理 HTTP 随 Discovery Node 同进程运行（独立端口/线程池、默认回环），不单独拆管理后台进程；管理 API 需读取本节点 AP/CP/推送/集群运行时内存态，独立进程会引入跨节点聚合复杂度；多节点统一入口可用反向代理或后续管理聚合网关 |
| 管理后台（server-admin） | 已实现管理 API 后端 + 内置管理页面 | `weaver-server-admin`：管理 HTTP 传输与交换处理、Bearer Token 静态认证与 VIEWER/OPERATOR/ADMIN 角色、独立线程池与令牌桶限流、内存或异步 JSON Lines 文件审计（`--admin-audit-file`，停机排空刷盘）、统一错误码映射、分页与 JSON 视图、四类路由只读/受控动作/CP 读写、免鉴权 `/healthz` `/readyz` 探针与需鉴权 Prometheus 文本指标 `/metrics/prometheus`；提供免鉴权内置单页管理控制台（浏览器打开 `http://<admin-host>:<admin-port>/` 或 `/weaver/admin/console`，页面调用管理 API 仍需输入 Token）；`weaver-server-core` 通过 `AdminPortsFactory` + `server.wiring` 适配器把 AP/CP/推送/集群运行时/健康状态投影为 `AdminPorts`。独立大型控制台前端工程仍按 §12.4 可独立交付 |
| 演示工程（`weaver-demo` / `weaver-demo-spring-boot`） | 已实现 | `weaver-demo`：Provider/Consumer 普通 Java SDK 示例、启动脚本、管理 HTTP `.http`/curl 示例、3 节点 Docker Compose；`weaver-demo-spring-boot`：Spring Boot 2 Demo，同一进程内嵌 Server（`weaver-server-spring-boot-starter`）+ SDK 自动注册（`weaver-sdk-spring-boot-starter`），Web 18080（`/hello`、`/view`）、管理控制台 19091 |
| 客户端 SDK（`weaver-sdk`） | 已实现基础版 | 普通 Java（JDK 8+）：会话/心跳/批量注册与自动补注册/订阅与快照校验/断线重连与重订阅/`SdkDiskSnapshot` 本地磁盘缓存（默认关闭，`allowStaleOnStartup` 显式开启，stale 视图仅 `getServiceView` 可见、不进监听器、不参与版本比较） |
| Go SDK（`weaver-sdk-go`） | 已实现基础版 | Go 1.23+ 独立 module：会话/心跳/Resume/断线重连（token 轮换与 `resumed=false` 降级）、批量注册/自动补注册/注销、订阅与完整快照分片重组/SHA-256 校验、`need_snapshot` 回退 `FetchServiceSnapshot`；Provider/Consumer 示例与真实 Java Server 集成测试；当前明文 gRPC（无 TLS/DELTA/本地磁盘缓存/持久实例写） |
| Spring 集成（`weaver-sdk-spring`） | 已实现 | Spring Framework 5.3.x / 6.x：`discovery.*` 配置绑定（`DiscoveryProperties` / `RegistrationProperties` / `DiscoveryPropertyBinder`）、`WeaverClientConfiguration`、`WeaverClientLifecycle`（`SmartLifecycle` 自动启停与可选自动注册）、`WeaverClientFactoryBean`、`WeaverCompatibility` 启动期版本校验 |
| Boot 2 starter（`weaver-sdk-spring-boot-starter`） | 已实现 | Boot 2.x + JDK 8 target：`spring.factories` 自动装配、`@ConditionalOnMissingBean` 覆盖、可选 Actuator 健康指示、Boot 主版本守卫 |
| Boot 3 starter（`weaver-sdk-spring-boot3-starter`） | 已实现 | Boot 3.x + 独立 target 17：`AutoConfiguration.imports` 自动装配、独立包名避免与 Boot 2 冲突、启动校验 Boot 3 / JDK 17+ |
| 主动健康探测（`weaver-server-probe` / `server.probe`） | 已实现（含 CP 服务级策略 + gRPC） | `ProbeScheduler`：全局策略总开关（默认关闭）、rendezvous hash 指派、TCP / HTTP(S) / gRPC 健康协议探测、CP 服务级 `ServiceProbePolicy` 覆盖（`enabled=false` 跳过，启用时覆盖类型/路径/端口/gRPC 服务名/间隔/超时/阈值）、成功/失败阈值防抖、指数退避 + 抖动、接管保持最后状态、无 ALIVE 节点不误摘、删除竞态丢弃、`probe_*`/`health_flip_total` 指标；探测结果只走 AP overlay，探测策略写走 CP Raft（快照 v4 持久化，服务键为三元组 + 实例级 cluster） |
| 策略执行（ACL / 配额 / 命名空间 / 探测策略） | 已实现基础版 | `AclMatcher` + `CpStateMachine`：CP 写路径 ACL（拒绝优先、白名单默认拒绝）、命名空间禁用拒绝、持久实例/服务数 CP 配额、探测策略写 ADMIN 校验；`DataPlanePolicyGuard`：数据面注册/订阅/快照拉取的命名空间启停与本地近似配额校验（批量注册逐实例部分成功）；数据面 ACL 待 Token/mTLS 认证后扩展 |
| MASS_CHURN、DELTA、压测 | 未实现 | `RegistryConfig` 已预留参数与默认开关（`disableDeltaPush=true`）；AP+CP 合并视图已接入推送（快照推送模式）；真实多节点/发版风暴压测与故障注入待补 |

## 3. 工程坐标

- 基础包名：`com.meepio.middleware.weaver`（**禁止任何包名包含 `jd`**）
- 根 POM：`groupId=com.meepio.middleware`，`artifactId=weaver`，`version=0.3.0`
- 构建：Maven 多模块，`maven.compiler.release=8`；`weaver-sdk-spring-boot3-starter` 与 `weaver-server-spring-boot3-starter` 独立 target 17（Spring Boot 3 硬约束）
- 验证：在仓库根目录 `weaver/` 执行 `mvn -o test`（JUnit 5 + AssertJ；离线仓库验证，模块级验证用 `-pl <module> -am`）
- 快速演示：见 [weaver-demo/README.md](../weaver-demo/README.md)（一键脚本 `bash weaver-demo/bin/run-all-demo.sh`：启动单节点服务端 → Provider 注册 → Consumer 订阅；另含管理 HTTP 示例与 3 节点 Docker Compose）

## 4. 文档维护规则

1. 协议语义 / 裁决规则变更 → 先改 `registry-design.md`，再改 proto 与代码，最后同步本文档集；
2. 模块、包结构、接口或配置变更 → 同步更新 `architecture.md` 对应章节（模块清单 + 根 POM + 架构说明三者一致）；
3. 新增接入能力 / 错误码 / 指标 / 配置项 → 同步更新 `integration-guide.md`；
4. 流程图与代码行为不一致时以代码与设计基线为准，并立即修复流程图。
