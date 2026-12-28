# Weaver · 经纬 架构说明（工程落地视角）

> 权威设计基线：[registry-design.md](../registry-design.md)（v1.2 冻结版）。
> 本文档只描述**当前代码仓库的真实结构**与设计基线在工程中的落点，不重新定义协议。
> 凡标注「规划」的能力，当前仓库尚未实现，请勿在接入或评审中当作已交付能力引用。
> 系统级总体架构与核心流程图见 [architecture-design.md](architecture-design.md)；各模块详细文档索引见 [modules.md](modules.md)；协议/状态/快照演进规范与 PR 检查清单见 [compatibility-guide.md](compatibility-guide.md)。

## 1. 定位与总体分层

Weaver 是 AP/CP 混合的注册中心：

- **AP 层**：临时实例注册、会话与心跳、健康 overlay、跨节点变更同步、客户端快照推送。最终一致，追求高可用与低延迟。
- **CP 层（已实现核心链路）**：持久实例、服务策略、ACL、配额、幂等写。基于 JRaft 强一致，健康状态**永不进入 CP**。
- **接入层**：Discovery Node 对外提供 gRPC 双向会话流与订阅流，对内对接 AP 状态机与 CP 客户端；客户端 SDK 只感知接入节点，不感知 Raft。
- **运维层（管理 API 后端 + 内置单页控制台已实现，独立大型前端可按需交付）**：管理 HTTP 薄适配层（`weaver-server-admin`）提供只读元数据查询、受控同步动作、CP 读写转发及内置单页 HTML 管理控制台（`/`、`/weaver/admin/console`）；独立大型前端控制台按设计 §12.4 可单独交付，不嵌入数据面进程；策略/配额/ACL/服务级探测策略的 CP 写均已可通过管理 HTTP 与 CP 控制面完成，DELTA 灰度仍属后续规划。

```
                        ┌──────────────────────────────┐
   业务应用 / SDK  ───► │        Discovery Node         │
   (Java/Spring/Boot)   │  ┌───────────┐ ┌───────────┐  │
                        │  │  AP 链路   │ │  CP 链路   │  │
                        │  │ 会话/实例  │ │ 策略/ACL   │  │
                        │  │ 健康/推送  │ │ (JRaft)   │  │
                        │  └─────┬─────┘ └─────┬─────┘  │
                        └────────┼─────────────┼────────┘
                     ClusterSync │             │ Raft
                    (epoch,seq)  ▼             ▼
                          兄弟 Discovery 节点集群
```

**当前仓库已落地的是 M1a 基础子集 + M1b 集群接线 + M2 CP 核心链路 + 管理 HTTP 后端 + 节点 epoch 持久化 + 主动健康探测（含 CP 服务级探测策略与 gRPC 健康协议探测）**：单节点 AP 核心语义、纯逻辑组件、`DiscoveryService` 会话/订阅/快照拉取 gRPC 链路、`ClusterService` 节点间同步/成员/epoch/摘要/内部快照 RPC 与 `ClusterRuntime` 周期调度（SWIM 成员运行、`(epoch, seq)` 变更同步、摘要对齐、慢 peer 丢弃补拉）、CP JRaft 状态机/幂等表/投影缓存/ReadIndex 读模式/控制面服务（`CpWrite`/`CpRead`/`ListServices`）与 AP+CP 合并视图推送、可执行服务端进程（支持单节点、`--seed` 集群模式、`--cp` CP 模式、默认关闭的 `--admin-http` 管理 HTTP 后端与 `--data-dir` epoch 水位持久化）、`weaver-server-admin` 管理 HTTP 薄适配层与 `server.wiring` 管理端口适配器、`server.probe` 主动健康探测（rendezvous hash 指派 / TCP/HTTP(S)/gRPC 健康协议探测 / CP 服务级策略覆盖 / 阈值防抖 / 退避 / 指标）、普通 Java SDK 基础版（`weaver-sdk`，含 `SdkDiskSnapshot` 本地磁盘缓存）以及 Spring / Spring Boot 2 / Spring Boot 3 客户端接入（`weaver-sdk-spring` 与两个 starter）。**独立控制台前端页面工程、DELTA 增量推送（默认关闭）与 MASS_CHURN 完整链路尚未实现。**

## 2. 不变量与硬约束（代码必须守住）

| 不变量 | 说明 | 代码落点 |
|---|---|---|
| 健康状态不进 Raft | 健康是 AP overlay，独立 `ChangeType.HEALTH_STATUS`，稳定状态重复探测不产生事件 | `ap-model/health`、`ServiceApState`、`ApEngine.probeHealth` |
| 四类快照严格分离 | `InternalApSnapshot`（集群内部）/ `ClientServiceSnapshot`（SDK 可见）/ `RaftStateMachineSnapshot`（CP 状态机，已实现）/ `SdkDiskSnapshot`（SDK 本地），结构不复用；SDK 磁盘缓存只保存客户端可见 `ServiceView`，不含 anchor、墓碑、健康 overlay 源信息、ACL 或凭据 | `ap-model/snapshot`、`ap-push/view`、`cp-model/state`、`sdk/disk` |
| 版本语义分离 | `apRev` per-service/per-node 本地单调；`cpRev` 为 Raft appliedIndex；二元组只在同节点同连接内有效 | `ViewVersion`、`ServiceApState` |
| 完整快照为唯一基线 | DELTA 仅作可选带宽优化，默认关闭（`disableDeltaPush=true`） | `RegistryConfig` |
| 墓碑随日志生命周期清理 | 接收端依据源端 `prunedThroughSeq` 清理；本地随日志截断水位清理 | `OriginChangeLog`、`ServiceApState`、`ApEngine.applyPrunedThroughSeq` |
| epoch 单调不可回退 | 重启 epoch 必须变大；回退拒绝并要求换 nodeId 重新加入 | `EpochRegistry`、`ErrorCode.EPOCH_ROLLBACK` |
| SWIM 同代次严重度优先 | `(upEpoch, incarnation)` 大者胜；同代次 `DEAD > SUSPECT > ALIVE`；恢复必须更高 incarnation；SUSPECT 不驱逐，DEAD 宽限期内收到更高代次 ALIVE 取消驱逐 | `MemberStateMerger`、`MemberRecord` |
| 时间可注入 | 业务代码不直接读系统时钟，统一走 `Clock` / `TickSource` | `foundation/time`、`HlcClock` |
| 条件删除 | 删除必须校验归属（session/source/epoch）与事件版本，避免旧墓碑误删新注册 | `SessionTable`、`ServiceApState`、`ApEngine` 宽限/TTL 清理 |
| 分片线程不阻塞 | 分片内禁止 RPC、磁盘 IO、sleep、同步等待；快照捕获为 O(1) 引用 | `ServiceApState`（`PersistentMap` 快照引用） |

## 3. 模块划分与依赖方向

### 3.1 当前工程清单（根 POM + 各子模块）

| 模块 | 聚合关系 | 职责 | 依赖（内部） |
|---|---|---|---|
| `weaver-proto` | 根 | `service_discovery.proto` 与生成代码；协议唯一来源 | 无 |
| `weaver-foundation` | 根 | 纯技术原语：时钟、HLC、视图版本、稳定序列化、持久化 Map；服务端与 SDK 均可依赖 | 无（仅 protobuf-java；proto 仅 test scope） |
| `weaver-common` | 根 | Weaver 领域契约：错误码体系与集中配置 `RegistryConfig`（由 `SessionConfig`/`LogConfig`/`SyncConfig`/`PushConfig`/`ProtocolConfig`/`MembershipConfig`/`CpConfig`/`ProbeConfig` 八个不可变分段组合，保留扁平 Builder/getter 兼容入口） | 无 |
| `weaver-runtime` | 根 | 服务端运行支撑：分片执行器、线程工厂、有界队列、令牌桶 | foundation |
| `weaver-observability` | 根 | 服务端可观测性：Counter 计数指标、Gauge 瞬时值指标、`MetricsRegistry`（counter/gauge 命名空间隔离）、`MetricNames` 域指标名常量、Trace 上下文 | 无（仅测试依赖） |
| `weaver-ap` | 聚合 | AP 域父模块 | — |
| `weaver-ap-model` | ap | AP 领域模型：实例、健康 overlay、变更事件、anchor、内部快照、会话 | foundation |
| `weaver-ap-core` | ap | AP 核心状态机：会话表、注册幂等、心跳、条件删除、显式 Close、origin 日志、远端应用、epoch reset、健康翻转、快照、服务变更监听器；公开结果枚举 `ApplyResult` 位于 `ap.core.api` | ap-model、foundation、common、observability |
| `weaver-ap-sync` | ap | 集群同步：`ApSyncCoordinator`（per-source 变更校验/缓冲/快照对齐/墓碑水位）、`GapBuffer`、`SyncState`、`ClusterSyncSender`、`ServiceDigestRepairer`、服务摘要计算 | ap-core、ap-model、common、foundation、observability |
| `weaver-ap-membership` | ap | 成员与纪元：`SwimRuntime`（探测、怀疑、死亡、驱逐排期、反驳取消、Gossip）、`MemberStateMerger`、`MemberRecord`、`SwimTimings`、`EpochRegistry` | common、foundation |
| `weaver-ap-push` | ap | 客户端推送：服务视图投影、AP+CP 合并快照组装、Dirty 合并、订阅注册表、合并分发引擎 | ap-core、ap-model、ap-bridge、cp-model、cp-view、common、foundation、observability |
| `weaver-ap-bridge` | ap | AP/CP 跨域只读桥接：服务键三元组类型映射与 CP 投影查找（`CpServiceKeyAdapter`），不承载状态/网络/推送逻辑 | ap-model、cp-model、cp-view |
| `weaver-cp` | 聚合 | CP 权威元数据父模块 | — |
| `weaver-cp-model` | cp | CP 领域模型：命令/载荷/结果、持久实例、策略、状态快照、幂等记录 | foundation、common |
| `weaver-cp-codec` | cp | CP 写载荷确定性二进制编解码轻量模块（含底层二进制读写工具；不依赖 JRaft/Netty，供服务端与 SDK 共用） | cp-model |
| `weaver-cp-view` | cp | CP 投影缓存：不可变 `CpViewState`、按服务投影 `CpServiceProjection`、读一致性策略、摘要 | cp-model、foundation |
| `weaver-cp-raft` | cp | CP Raft 节点：JRaft 适配、确定性状态机 `CpStateMachine`、幂等表与 GC、状态机快照、ReadIndex/LeaseRead、纯 Java 文件日志存储 | cp-model、cp-codec、cp-view、foundation、common、runtime、observability |
| `weaver-cp-service` | cp | CP 控制面应用服务：`CpWriteService`（解析/规范载荷/摘要/提案）、`CpReadService`（查询/读屏障/投影编码）、`ServiceCatalogService`（AP+CP 服务目录分页）、`DefaultCpControlService` 门面 | cp-model、cp-view、cp-raft、foundation、common |
| `weaver-server-probe` | 根 | 主动健康探测：策略解析（全局默认 + CP 服务级 `ServiceProbePolicy`）、rendezvous hash 指派、TCP/HTTP(S)/gRPC 健康协议探测（`GrpcHealthProbeTransport`）、阈值防抖、指数退避+抖动、接管保持状态、无 ALIVE 不误摘、删除竞态丢弃与探测指标 | ap-core、ap-model、ap-bridge、cp-model、cp-view、common、foundation、observability、runtime、gRPC |
| `weaver-server-grpc` | 根 | gRPC 接入：错误码映射、proto 映射、会话帧处理器、推送流会话、`DiscoveryServiceImpl`（OpenSession/Subscribe/FetchServiceSnapshot/CpWrite/CpRead/ListServices）、`ClusterServiceImpl`（AnnounceEpoch/Ping/Gossip/ClusterSync/PullChanges/FetchInternalSnapshot/ServiceDigest，含 `protocol_version` 校验）、`transport`（`GrpcSyncTransport`/`GrpcMembershipTransport`/`DefaultClusterPeerResolver`/`PingForwarder`） | ap-core、ap-model、ap-sync、ap-membership、ap-push、cp-service、cp-model、cp-view、proto、common |
| `weaver-console` | 根 | 独立管理控制台前端资源模块：单页 HTML/CSS/JS（无外部 CDN/npm 构建），由 `weaver-server-admin` 从 classpath 加载并在 `/`、`/index.html`、`/weaver/admin/console` 提供访问；页面自身不含凭据，所有操作调用管理 HTTP API | 无（纯静态资源模块） |
| `weaver-server-admin` | 根 | 管理 HTTP 薄适配层：JDK `HttpServer` 传输与交换（支持 JSON 信封与原始文本响应）、Bearer Token 静态认证与 VIEWER/OPERATOR/ADMIN 角色、独立线程池 + 令牌桶限流、内存/异步 JSON Lines 文件审计、统一错误码映射、分页与 JSON 视图、服务目录/实例/会话/推送/集群/同步/CP/指标/审计路由、免鉴权 `/healthz` `/readyz` 探针、Prometheus 文本 `/metrics/prometheus`、内置控制台页面路由；只依赖 common/foundation/runtime/Jackson/console，不持有 AP/CP 状态 | common、foundation、runtime、console、Jackson |
| `weaver-server-core` | 根 | Discovery Node 运行时核心（三种启动形态共用）：`DiscoveryNodeServer` 组合根（单节点、集群模式、CP 模式、可选管理 HTTP 模式、可选主动探测调度）、`ServerOptions`/`SeedNode` 启动选项（含 `--data-dir`/`--admin-*`）、`NodeEpochStore`/`NodeEpochBootstrap`（epoch/upEpoch 原子持久化与回退拒绝）、`MaintenanceScheduler`（宽限期/TTL 周期清理）、`ClusterRuntime`（SWIM/同步/摘要调度、epoch 通告、DEAD 驱逐、恢复重对齐）、`CpRuntime`（CP Raft 装配/启停、投影缓存注入推送）、`server.wiring` 管理端口适配器与 `AdminPortsFactory`；不绑定日志实现，供原生、普通 Spring、Boot 2/3 复用 | server-probe、server-grpc、server-admin、ap-core、ap-model、ap-sync、ap-membership、ap-push、ap-bridge、cp-service、cp-model、cp-view、cp-raft、observability、common、foundation、runtime、gRPC、slf4j-api |
| `weaver-server` | 根 | 原生启动器（薄层）：仅保留 `WeaverServerMain` 进程入口、`ServerArgs` 命令行解析与 `ServerConfigFile`（`--config` Properties 加载与 `weaver.registry.*` 覆盖），运行时全部委托 `weaver-server-core`；自带 `slf4j-simple` runtime | server-core、common、slf4j-api、slf4j-simple(runtime) |
| `weaver-server-spring` | 根 | 服务端 Spring 集成公共模块：普通 Spring 配置 `WeaverServerConfiguration`（`@Import` 接入）、`ServerPropertyBinder`（`weaver.server.*` 绑定）与 `ServerEnabledCondition`，以及 `WeaverServerProperties`（映射 `ServerOptions`/epoch 引导）、`WeaverServerLifecycle`（SmartLifecycle 启停绑定，phase 低于 SDK 客户端）与 Boot 版本兼容性校验；源码兼容 Spring 5.3/6.x 与 Java 8 | server-core、common、spring-context(provided) |
| `weaver-server-spring-boot-starter` | 根 | Spring Boot 2.x 服务端自动装配（Java 8）：读取 `weaver.server.*`，自动创建 `DiscoveryNodeServer` 并随容器启停（`spring.factories` 注册，支持 `weaver.server.enabled`/`auto-startup` 与 Bean 覆盖） | server-spring、server-core、spring-boot-autoconfigure 2.x |
| `weaver-server-spring-boot3-starter` | 根 | Spring Boot 3.x 服务端自动装配（独立 target 17/包名）：语义与 Boot 2 starter 等价，`AutoConfiguration.imports` 注册，启动校验 Boot 3 + JDK 17+ | server-spring、server-core、spring-boot-autoconfigure 3.x |
| `weaver-sdk` | 根 | 普通 Java（JDK 8+）客户端 SDK：`WeaverClient` 门面、`SdkOptions` 配置、会话管理（OpenSession/Hello/Resume/心跳/断线重连/显式 Close）、注册管理（批量拆批/自动补注册）、订阅管理（每服务单流多监听器/完整快照重组与校验/single-flight 补拉）、内存服务视图缓存、Netty 通道工厂；不依赖任何服务端模块与 Spring | proto、common、foundation（gRPC stub + grpc-netty-shaded + slf4j-api） |
| `weaver-sdk-spring` | 根 | Spring Framework（5.3.x / 6.x）适配：`DiscoveryProperties` / `RegistrationProperties` 统一配置模型、`DiscoveryPropertyBinder` 普通 Spring 绑定器、`WeaverClientConfiguration`、`WeaverClientLifecycle`（`SmartLifecycle`）、`WeaverClientFactoryBean`、`DiscoveryEnabledCondition`、`WeaverCompatibility`（JDK/Spring/Boot 启动期校验）；只做装配与生命周期绑定，不改 SDK 核心语义 | sdk（Spring 仅 provided，slf4j-api） |
| `weaver-sdk-spring-boot-starter` | 根 | Boot 2.x 自动装配（Java 8 target）：`spring.factories` 注册 `WeaverDiscoveryAutoConfiguration`，读取 `discovery.*`，创建 client 并绑定生命周期；可选 Actuator `WeaverDiscoveryHealthIndicator`；启动校验 Boot 主版本为 2 | sdk-spring（spring-boot-autoconfigure、可选 spring-boot-actuator、slf4j-api） |
| `weaver-sdk-spring-boot3-starter` | 根 | Boot 3.x 自动装配（独立 target 17，独立包名 `sdk.spring.boot3.autoconfigure`）：`AutoConfiguration.imports` 注册同名自动配置类，语义与 Boot 2 starter 等价；启动校验 Boot 主版本为 3 且 JDK ≥ 17 | sdk-spring（spring-boot-autoconfigure 3.x、可选 actuator、slf4j-api，模块级覆盖 slf4j 2.x） |
| `weaver-demo` | 根 | 可运行演示工程：服务提供方/消费方 SDK 示例（`DemoProviderMain`/`DemoConsumerMain`）、服务端启动脚本与单节点配置、管理 HTTP curl/`.http` 示例、可选 3 节点 Docker Compose 演示 | sdk（运行时 slf4j-simple；不依赖服务端内部实现） |
| `weaver-demo-spring-boot` | 根 | Spring Boot 2.x 演示应用（JDK 8+）：同一进程内嵌启动 Weaver Server（server starter，gRPC 19090 + 管理 HTTP 19091）并通过 SDK starter 自动注册 `demo-boot-service`（Web 18080，`/hello`、`/view`） | server-spring-boot-starter、sdk-spring-boot-starter、spring-boot-starter-web 2.7.x |
| `weaver-testing` | 根 | 测试支撑：手动时钟、实例夹具 | ap-model、foundation |

依赖方向：`foundation、common → runtime / observability；foundation + common → ap-model → ap-core → {ap-sync, ap-membership, ap-push}；cp-model → cp-view → cp-raft → cp-service；ap-push 仅依赖 cp-view 做投影读取，禁止反向依赖 → server-grpc / server-admin → server`；`proto、foundation、common → weaver-sdk`；`weaver-sdk → weaver-sdk-spring → {weaver-sdk-spring-boot-starter, weaver-sdk-spring-boot3-starter}`。
`weaver-proto` 被 `server-grpc` 与 `weaver-sdk`（以及 `foundation` / `common` 的测试）依赖；`foundation` 与 `common` 不依赖任何业务模块，可供 SDK 复用。SDK 禁止依赖 `runtime`、`observability`、`ap-*`、`server*`（`weaver-server-core` 仅在 `weaver-sdk` / `weaver-sdk-spring` / SDK starter 的 test scope 中用于 in-process 端到端测试）。服务端启动形态统一依赖 `weaver-server-core`：`weaver-server` 仅承载原生进程入口（`WeaverServerMain`），`weaver-server-spring` 提供普通 Spring 配置，Boot starter 只做自动装配；启动器与 `weaver-server-core` 均不绑定日志实现，只有原生 `weaver-server` 在 runtime 引入 `slf4j-simple`。
禁止反向依赖；上层不得越过门面直接改下层内部集合；`runtime`、`observability` 仅服务端使用，SDK 禁止依赖。

### 3.2 规划模块（尚未创建）

适配层（Nacos/Consul/xDS，M3 之后）。

## 4. 包结构规范

基础包名：`com.meepio.middleware.weaver`，**任何包名禁止包含 `jd`**。

按「模块 → 能力域 → 子域」三级划分，包内不允许堆放无关类；每个子域只放同一职责的类与必要的包里结果对象。

```
com.meepio.middleware.weaver
├── proto                                  # proto 生成代码（service_discovery.proto）
├── foundation.{time,hlc,version,serialize,collection}   # 纯技术原语，服务端 + SDK
├── common.{error,config}                                # Weaver 领域契约
├── runtime.{executor,queue,ratelimit}                   # 服务端运行支撑
├── observability.{metric,trace}                         # 服务端可观测性
├── ap
│   ├── model.{instance,health,change,anchor,snapshot,session}
│   ├── core.api / core.session / core.changelog / core.shard / core.instance / core.internal / core.listener
│   ├── bridge                                                                     # AP/CP 跨域只读桥接（weaver-ap-bridge）
│   ├── sync.{api,coordinator,digest,gap,repair,sender}
│   ├── membership.{member,swim,epoch}
│   └── push.{view,coalesce,subscription,dispatch}
├── cp
│   ├── model.{command,result,state,persistent,policy,idempotency}
│   ├── view.{api,projection,watch,read,digest}
│   ├── raft.{config,node,statemachine,idempotency,storage,internal.codec}
│   └── service（根包 DefaultCpControlService） / service.{api,write,read,catalog}
├── server.grpc.{error,mapping,session,stream,service,transport,policy}
├── server.admin.{auth,audit,config,http,service,instance,session,push,cluster,sync,cp,metrics,query,health}  # 管理 HTTP 薄适配层（路由、鉴权、审计、限流、健康探针、视图模型与领域端口）
├── server.wiring                                                                                         # 组合根适配器：把 AP/CP/推送/集群投影为 AdminPorts
├── server.probe                                                                                          # 主动健康探测（weaver-server-probe）：策略解析、rendezvous hash 指派、TCP/HTTP(S)/gRPC 探测、阈值防抖与指标
├── server.metrics                                                                                        # 节点级 Gauge 采样（服务/会话/订阅/成员/同步/Gap/待补拉）
├── server.bootstrap / server.cluster / server.cp / server.metrics / server.schedule / server.wiring      # weaver-server-core 运行时：组合根、epoch 持久化引导、集群/CP 装配、指标采样、维护调度、管理端口适配
├── server                                                                                                 # weaver-server 原生启动器：WeaverServerMain + ServerArgs + ServerConfigFile（命令行/配置文件解析）
├── server.spring.{config,lifecycle,support}                                                               # weaver-server-spring：普通 Spring 配置（WeaverServerConfiguration / ServerPropertyBinder / ServerEnabledCondition）、WeaverServerProperties、WeaverServerLifecycle、兼容性校验
├── server.spring.boot.autoconfigure / server.spring.boot3.autoconfigure                                   # Boot 2 / Boot 3 starter 自动装配（独立包名）
├── sdk.{config,transport,session,registration,subscription,view,cache,disk,support}  # 普通 Java SDK
├── sdk.spring.{config,lifecycle,support}                # 普通 Spring 适配
├── sdk.spring.boot.autoconfigure                        # Boot 2 starter 自动装配
├── sdk.spring.boot3.autoconfigure                       # Boot 3 starter 自动装配（独立包名）
└── testing.{clock,fixture}
```

已落地与规划包说明：

- `cp.model.*`（命令/载荷/结果/状态/持久实例/服务策略/服务级探测策略/命名空间/ACL/配额/幂等记录）、`cp.view.*`（`CpProjectionCache` / `CpServiceProjection` / `CpViewState` / 读一致性策略与摘要）、`cp.raft.*`（JRaft 适配、确定性状态机、幂等表、快照 v4、纯 Java 文件日志存储）、`cp.service.*`（写/读/服务目录与 `CpControlService` 门面）：CP 控制面已实现核心链路；`CpViewState.probePolicies()` 持服务级探测策略（服务端内部消费，不下发客户端视图、不推进服务 cpRev）；`cp.view.watch.*` 已提供 Watch 监听接口，后续按需接入更多订阅能力。
- `server.grpc.*`：`error`（错误映射）、`mapping`（proto 互转与推送/快照分片编码、`ClusterProtoMapper`）、`session`（会话帧处理）、`stream`（有界推送流会话）、`service`（`DiscoveryServiceImpl` 与 `ClusterServiceImpl`）、`transport`（节点间 gRPC 通道：`GrpcSyncTransport`、`GrpcMembershipTransport`、`ClusterPeerResolver`/`DefaultClusterPeerResolver`、`PingForwarder`、`SyncPushFailureListener`）、`policy`（数据面策略守卫 `DataPlanePolicyGuard`/`PolicyDecision`：命名空间启停与本地近似配额校验）。
- `server.bootstrap`（core 部分）：`DiscoveryNodeServer` 组合根、`ServerOptions` 启动选项、`NodeEpochStore`/`NodeEpochBootstrap`；`server.bootstrap`（原生启动器部分）：`ServerArgs` 命令行解析与 `ServerConfigFile` 配置文件加载，仅位于 `weaver-server`。
- `server.cluster`：`ClusterRuntime`（SWIM / 同步 / 摘要三类周期任务、epoch 通告与 ACK 跟踪、DEAD 驱逐与恢复重对齐）、`SeedNode`（`--seed` 种子解析结果）。
- `server.admin.*`：管理 HTTP 薄适配层已实现——`auth`（Bearer Token 与角色）、`audit`（审计记录与内存存储）、`config`（管理面独立配置与安全默认值）、`http`（JDK HttpServer、`AdminDispatcher` 路由/限流/统一异常映射，按职责拆分的 `AdminQueryHandlers`/`AdminCpHandlers`/`AdminSyncHandlers` 处理器组、`AdminHttpSupport` 公共参数解析与响应工具、`AdminJsonViews` JSON 视图）、`service`/`instance`/`session`/`push`/`cluster`/`sync`/`cp`/`metrics`/`query`（管理视图模型、分页与领域端口契约）。不持有 AP/CP 状态，范式为“端口 + 路由处理器 + 视图”。
- `server.wiring`：服务端组合根适配层——`AdminPortsFactory` 与 `AdminServiceCatalogAdapter`/`AdminInstanceQueryAdapter`/`AdminSessionQueryAdapter`/`AdminPushStatusAdapter`/`AdminClusterAdapter`/`AdminSyncStatusAdapter`/`AdminSyncActionAdapter`/`AdminMetricsAdapter`/`CpAdminPortAdapter`；所有查询只读无副作用（不创建 AP 服务状态、不触发推送 flush），合并视图与内部调试视图严格分离，会话视图永不输出 `resumeToken`，能力未启用时端口保持 null 由管理 HTTP 返回 `UNSUPPORTED`。
- 策略执行：`cp.model.policy.AclMatcher`（拒绝优先、白名单默认拒绝、通配匹配）在 `CpStateMachine` 写路径执行 ACL + 命名空间启停 + CP 配额校验（探测策略写要求 `ADMIN` 且受命名空间启停保护）；`server.grpc.policy.DataPlanePolicyGuard` 在 `Register`/`Subscribe`/`FetchServiceSnapshot` 入口执行命名空间启停与基于本节点 AP 账本的本地近似配额校验（批量注册逐实例部分成功）。
- `server.probe`（模块 `weaver-server-probe`）：主动健康探测——`GlobalProbePolicy`（节点级全局默认策略与总开关，默认关闭；与 CP 服务级 `ServiceProbePolicy` 明确区分）、`RendezvousHash`（HRW 探测节点指派）、`ProbeTarget`/`ProbeResult`/`ProbeTransport`（TCP、HTTP(S)、gRPC 健康协议探测；支持 `probe.type`/`probe.path`/`probe.port`/`probe.grpcService` 元数据与 CP 服务级策略覆盖）、`GrpcHealthProbeTransport`（标准 `grpc.health.v1.Health/Check`，无需额外 grpc-services 依赖）、`ProbeScheduler`（读取 CP `ServiceProbePolicy`：`enabled=false` 跳过、启用时覆盖间隔/超时/阈值/探测方式；阈值防抖、指数退避+抖动、接管保持状态、无 ALIVE 节点不误摘、删除竞态丢弃、探测指标）；探测结果只写 AP 健康 overlay，不写 CP、不进 Raft。
- `server.metrics`：`NodeMetricsCollector` 在管理面读取指标快照前按需刷新 Gauge（AP 服务/会话数、订阅/被订阅/待推送服务数、SWIM ALIVE/SUSPECT/DEAD 成员数、同步流数、Gap 缓冲深度、待补拉 peer 数），无额外后台线程、不阻塞数据面；Counter 由 AP（远端应用/收敛延迟/日志截断/墓碑 GC）、推送（快照投递/延迟/needSnapshot）、SWIM（SUSPECT/DEAD/恢复/反驳）、同步（摘要校验/不一致、Gap/快照对齐、重试、队列满丢弃）、CP、探测组件直接写入共享注册表。
- `server.spring.{config,lifecycle,support}`（`weaver-server-spring`）：普通 Spring 接入由 `WeaverServerConfiguration` 提供（`@Import` 接入，`ServerEnabledCondition` 控制 `weaver.server.enabled`，`ServerPropertyBinder` 绑定 `weaver.server.*`），并与 Boot 2/3 starter 共用 `WeaverServerProperties`、`WeaverServerLifecycle`、`WeaverServerCompatibility`；服务端 `SmartLifecycle` phase 低于 SDK 客户端，保证同进程先绑端口再建客户端会话。
- `sdk.{config,transport,session,registration,subscription,view,cache,disk,support}`：已实现的普通 Java SDK 包划分（`config` 选项、`transport` 通道工厂、`session` 会话生命周期、`registration` 注册跟踪、`subscription` 订阅流与监听器、`view` 完整快照组装与校验、`cache` 内存视图缓存、`disk` 本地磁盘快照 `SdkDiskSnapshot`、`support` 键/退避/错误/线程工厂）。
- `sdk.spring.{config,lifecycle,support}`：Spring 适配包（`config` 配置模型与 `DiscoveryPropertyBinder`、`lifecycle` `WeaverClientLifecycle` 与 `WeaverClientFactoryBean`、`support` Spring 条件与兼容校验）；`sdk.spring.boot.autoconfigure` 与 `sdk.spring.boot3.autoconfigure` 分别为 Boot 2 / Boot 3 starter 自动装配与可选健康指示，包名分离以避免同一类路径出现重复 FQCN。
- `adapter.*`：只读投影适配层。

包划分原则：一个包一个变化原因；公共类型放低层包，结果对象与门面放 `api` 包；禁止 util 大杂烩包。

## 5. 领域模型

### 5.1 实例与键

- `ServiceKey`：服务坐标 `(namespace, group, serviceName)`（字段以 proto 定义为准）；`namespace` 用于租户/环境隔离，`group` 为必填逻辑分组/别名（默认分组也需显式传 `default`），二者与 `serviceName` 共同构成 AP 分片、订阅与推送的作用域；`cluster` 是实例级属性（`InstanceRegistration.cluster`/`InstanceView.cluster`），支持同服务多集群实例与订阅可选过滤。
- `InstanceKey`：服务内实例唯一键（由 `ServiceKey` + 实例标识组成）。
- `InstanceRecord`：实例权威记录，含注册内容、归属（sourceNodeId、epoch、sessionId）、事件版本、HLC 时间戳、状态、墓碑标记与删除原因。
- `InstanceRegistration`：客户端注册请求体，含元数据、持久性（`Durability.EPHEMERAL / PERSISTENT`）等。
- `EventVersion` / `Hlc`：跨源冲突裁决的比较依据，HLC 相等时以节点维度做稳定 tie-break。
- `DeleteReason`：注销原因枚举，用于审计与排查（`CLIENT_DEREGISTER` / `CLIENT_CLOSE` / `SESSION_GRACE_EXPIRED` / TTL 等）。

### 5.2 健康 overlay

健康状态独立于实例元数据存储，按 `HealthKey`（实例键 + 探测来源节点）保存 `HealthRecord`：

- 每条记录带 HLC 时间戳与 `healthSourceNodeId`；
- 同一实例多条记录由 `HealthConvergence` 收敛：HLC 最新优先，同 HLC 按来源节点 ID 字典序 tie-break；
- 探测节点失效（SWIM DEAD / epoch 变更）后，其 overlay 失效，随源快照对齐清理；
- `ApEngine.probeHealth` 仅在本探测节点视角的 overlay 发生翻转时生成 `HEALTH_STATUS` 变更事件；持续相同结果不产生事件、不占日志、不推进 `apRev`。

### 5.3 变更流与 anchor

- `ChangeId = (epoch, seq)`：`seq` 仅在状态迁移（注册、删除、元数据更新、健康翻转）时分配；心跳续租不分配 seq、不产生事件。
- `ChangeEvent` / `ChangeBatch`：跨节点同步与增量拉取载体，携带来源节点、epoch、seq、类型、记录与墓碑信息。
- `SourceAnchor`：单个来源在单个服务上的 `(sourceNodeId, epoch, appliedChangeId)` 锚点，也是 `InternalApSnapshot` 的一部分。
- `InternalApSnapshot`：服务级内部快照，含实例集合（含墓碑）、健康 overlay、每个 source 的锚点与日志截断水位，用于 bootstrap、gap 超窗与摘要不一致对齐。**不直接下发 SDK。**

### 5.4 会话

- `SessionInfo`：`sessionId`、`resumeToken`、`sourceNodeId`、`epoch`、状态（`ACTIVE / GRACE / ...`）、时间信息。
- 会话是临时实例的生命周期载体：绑定关系隐含在会话中，实例注册请求不携带 sessionId。
- 断连进入宽限期（默认 3s），宽限期内 resume 成功撤销下线标记；超时条件删除实例并生成墓碑。
- `resumeToken` 每次 resume 轮换，旧 token 立即失效；resume 失败不返回 `SESSION_NOT_FOUND`，由上层新建会话并返回 `resumed=false`。

## 6. AP 状态机与写路径

`ApEngine` 是单节点 AP 状态机门面，内部按 `ServiceKey` 维护懒创建的 `ServiceApState`：

**注册（`register`）**：
1. 校验会话处于 ACTIVE，未绑定/未知会话返回对应错误码；
2. 内容与现有记录相同的重注册为幂等，**不分配新 seq、不推进 apRev**；
3. 新实例或内容变化：分配 `eventVersion`（本节点 HLC），写入记录，分配 `seq` 生成变更事件，推进服务 `apRev`；
4. 批量注册逐条返回 `RegisterOutcome`，允许部分失败，不因单条失败回滚整批。

**心跳（`heartbeat`）**：纯续租。批量心跳一帧携带多个实例键；只刷新会话/实例的最后心跳时间，不产生 seq、不广播、不推送、不推进 `apRev`。

**注销（`deregister`）**：校验归属与事件版本后写入墓碑并生成 `DEREGISTER` 事件；旧归属的注销不能覆盖新注册。

**断连（`disconnectSession`）**：标记会话进入宽限期；`expireDisconnectGrace` 到期执行条件删除并生成墓碑，返回实际删除数。

**TTL 兜底（`expireSessionTtl`）**：周期扫描。判定使用**扫描时刻的新 HLC**，而不是最后心跳时间，保证「最后心跳之后又发生元数据更新」的实例仍会被删除，避免实例泄漏；删除前仍校验归属与事件版本。

**远端应用（`applyRemoteChange`）**：按来源 `(epoch, seq)` 校验顺序，早于等于已应用锚点的丢弃，序号不连续返回需补齐（由 `GapBuffer` / 快照对齐处理）；应用后推进该来源 anchor 与该服务 `apRev`。返回 `ApplyResult`。

**epoch 重置（`resetSourceForNewEpoch`）**：收到某来源更高 epoch 时，清理该来源在本服务下的旧实例与旧 anchor，标记需要按新 epoch 做基线快照对齐。

**日志裁剪（`pullOrigin` / `pruneOriginLog` / `applyPrunedThroughSeq`）**：
- `OriginChangeLog` 按时间（5min）、字节（主，256MB/服务）、条数（50w/服务）三阈值先到先截断，另有节点级总预算 4GB；
- 截断时同步清理该水位之前的墓碑；
- `pullOrigin` 返回增量区间或「已超窗需全量快照」结果；
- 接收端依据 `prunedThroughSeq` 清理本地墓碑，形成墓碑 GC 闭环。

**健康翻转（`probeHealth`）**：见 5.2。

**快照（`captureInternalSnapshot`）**：O(1) 获取不可变视图引用（`PersistentMap`），连同 anchor 向量、墓碑、健康 overlay 一起捕获；生产实现需与服务变更推送做版本锁/暂停，保证视图与锚点原子一致。

## 7. 跨节点同步（已接线）

核心组件：

- `SyncState`：描述与单个 peer 的同步状态。
- `GapBuffer`：判定 `changeId > applied + 1` 时开启有界缓冲（默认 1000 条），实时变更先入缓冲；区间拉取返回后顺序应用并回放缓冲；缓冲溢出则放弃增量改为全量快照。
- `ApSyncCoordinator`：为每个 `(source, service)` 维护同步状态；未知 source/epoch 进入 `SNAPSHOT_SYNCING` 并缓冲实时事件，`syncStep` 拉取单源 `InternalApSnapshot` 安装后回放缓冲；透传 `prunedThroughSeq` 驱动接收端墓碑 GC。
- `ClusterSyncSender`：按 peer 批量推送变更；推送队列满时丢弃该 peer 当前批次并标记待补拉，不阻塞本地写。
- `ServiceDigestRepairer`：按服务粒度周期摘要比对；仅在本地不领先时向对端拉取快照对齐（`SKIPPED_LOCAL_AHEAD` 保护），单服务 single-flight。

已接线：

- `ClusterService` 服务端实现（`ClusterServiceImpl`）与客户端调度（`ClusterRuntime.runSwimCycle` / `runSyncCycle` / `runDigestCycle`）；
- 节点启动后通过 `AnnounceEpoch` 通告本节点 AP epoch，对端收到新 epoch 执行 `resetSourceForNewEpoch` 并重新快照对齐；epoch 回退被拒绝（`EPOCH_ROLLBACK`）；
- 内部 RPC 统一校验 `protocol_version`（0 视为旧节点兼容，高于本节点版本返回 `UNSUPPORTED_VERSION`）；
- 摘要按服务粒度 30s 校验，不一致触发快照对齐（单服务 single-flight，固定发起方向避免双向风暴）；
- 慢 peer 队列满丢弃当前批次并标记待补拉，绝不阻塞本地写。

## 8. 成员管理（已接线运行时）

- `MemberRecord`：`nodeId`、`upEpoch`、`incarnation`、`MemberStatus`。
- `MemberStateMerger`：合并规则 `(upEpoch, incarnation)` 优先，同代次严重度 `DEAD > SUSPECT > ALIVE`；恢复需更高 incarnation 的 ALIVE；提供 DEAD 待驱逐期间收到更高代次 ALIVE 时取消驱逐的判定。
- `SwimTimings`：状态时间参数（SUSPECT 持续 3s → DEAD，谣言传播窗口 6s 等，与基线一致）。
- `EpochRegistry`：记录各节点已见最大 epoch；新 epoch 必须更大，否则返回/抛出 `EPOCH_ROLLBACK`，运维需换新 `nodeId` 加入。
- `SwimRuntime`：在裁决逻辑之上实现探测（直接 Ping + 经 `PingForwarder` 间接探测）、SUSPECT → DEAD 升级、DEAD 宽限期驱逐排期、更高 `(upEpoch, incarnation)` ALIVE 反驳取消驱逐、Gossip 反熵与 DEAD 谣言窗口。
- `ClusterRuntime`：注册 `SwimListener`，DEAD 宽限到期二次确认成员仍为 DEAD 才调用 `engine.evictSource`；收到恢复 ALIVE 时清理 epoch ACK 状态并请求快照重新对齐。
- 规则：SUSPECT 只怀疑，**不触发实例下线、不清理 anchor**；只有 DEAD 才触发源下线宽限驱逐。

## 9. 推送链路（已接入 gRPC）

- `ClientSnapshotAssembler`：从 AP 状态投影出 `ClientServiceSnapshot`——过滤墓碑、剔除内部同步元数据、按健康 overlay 给出实例对外视图（`ClientInstanceView`）。接入 CP 投影缓存后执行 AP+CP 合并：按端点（`host:port`）匹配 AP 存活实例与 CP 持久实例，同端点只输出一条（`durability=PERSISTENT`、`ephemeralAlive=true`），CP 元数据优先、AP 独有元数据保留，健康始终由 AP overlay 收敛，仅 CP 存在的持久实例仍输出（`ephemeralAlive=false`），并填充服务策略 `policy`（`enabled`/`defaultWeight`/`labels`）；`viewDigest` 同时纳入策略与实例字段。
- `ClientServiceSnapshot`：业务可见快照，携带 `ViewVersion(apRev, cpRev)`；与 `InternalApSnapshot` 类型完全分离。
- `DirtyCoalescer`：按服务做 dirty 合并，默认 200ms 合并窗口，把窗口内多次变更折叠成一次快照推送（发版风暴基础能力）。
- `ServiceChangeListener`（`ap.core.listener`）→ `PushDispatcher`（`ap.push.dispatch`）：监听 `ApEngine` 的本地变更、远端应用与新 epoch 重置；仅在 `apRev` 实际推进时标脏，定时/手动 `flushDue()` 到窗口后逐服务装配完整快照并扇出给订阅者，单个订阅者异常不影响其他订阅者。
- `SubscriptionRegistry`（`ap.push.subscription`）：按服务维护订阅者集合（CopyOnWrite 读多写少）；记录每个订阅者的最后投递版本，用于过滤无变化推送。
- `PushStreamSession`（`server.grpc.stream`）：每条 `Subscribe` 流一个有界队列（`pushQueueMaxFrames`）；单流串行发送（`draining` CAS + 注入执行器），绝不阻塞 AP 写线程与分发线程；激活前暂存的更新在 `activate` 时按版本取新；队列溢出时清空积压并发送 `need_snapshot=true` 通知帧；取消/发送失败自动终止并从注册表移除。
- `DiscoveryServiceImpl.subscribe`：先注册订阅者再抓取基线快照，避免抓取期间的更新丢失；首帧始终是完整快照；`FetchServiceSnapshot` 按 `snapshotChunkBytes` 分片输出完整快照，供 `need_snapshot=true` 场景主动补齐。
- AP+CP 合并推送：`PushDispatcher` 可注入 `CpProjectionCache` 并注册 `CpViewListener`；CP 状态机 apply 后只对“有订阅者的受影响服务”标脏，在合并窗口内按快照重装，客户端无需单独订阅 CP 数据。
- 推送帧优先完整快照；MASS_CHURN 完整链路与 DELTA 为规划能力，`RegistryConfig` 已提供参数与默认开关（`disableDeltaPush=true`）。

## 9.1 CP 控制面链路（已接入）

- **运行时装配（`CpRuntime`）**：由 `ServerOptions` 的 CP 参数构造 `CpRaftOptions`（叠加 `RegistryConfig` 的 LeaseRead/ReadIndex 配置）、`JraftCpRaftNode`（`CpStateMachine` + `CpProjectionCache`）、`ApServiceCatalogSource` 与 `DefaultCpControlService`。构造不启动 Raft；`start()` 幂等启动、`stop()` 幂等关闭且关闭后禁止重启；`DiscoveryNodeServer` 在启动失败回滚与正常停机路径统一调用 `stop()`。
- **写路径（`CpWriteService`）**：解析操作名 → 解码载荷并重新规范编码校验（拒绝非规范字节，保证幂等哈希稳定）→ 计算 `CpRequestHash` 并校验客户端声明摘要 → 归一化主体 → 使用 Leader 注入时钟写入 `proposedAtMs` → `CpRaftNode.propose` 同步等待 apply → 转换为 `CpWriteOutcome`。副本 apply 只读日志中的 `proposedAtMs`，禁止使用本地墙钟。
- **确定性状态机（`CpStateMachine`）**：在 Raft apply 线程内完成幂等表校验/写入、业务校验与状态变更；相同 `idempotencyKey` 且请求摘要一致时返回首次完整结果（含 `cpRev`/资源版本），摘要不同返回 `IDEMPOTENCY_CONFLICT`；幂等响应体有大小上限；写入结果中的 `cpRev` 取该命令所在 Raft 日志索引（全局 `appliedIndex`），投影缓存按受影响服务推进。幂等表随状态机快照持久化，并按日志内 `proposedAtMs` 做确定性 GC。
- **投影缓存（`CpProjectionCache`）**：状态机 apply 后写入不可变 `CpViewState`，按服务通知 `CpViewListener`；读路径、服务目录与推送合并均无锁读取同一份不可变引用，保证一次查询/一次快照内部版本一致。
- **读路径（`CpReadService`）**：解析查询（`service/{namespace}/{serviceName}/{group}`、`namespace/{ns}`、`quota/{ns}/{svc}`、`acl`、`probe/{namespace}/{serviceName}/{group}`）→ 读一致性策略裁决（默认 `READ_INDEX`；`LOCAL_CACHE_READ` 显式使用；`LEASE_READ` 受开关控制，关闭或租约失效降级 `ReadIndex`）→ `readIndex` 屏障并等待本地 apply 追平 → 从不可变视图编码结果。
- **服务目录（`ServiceCatalogService`）**：合并 AP 服务引用（`ApServiceCatalogSource`）与 CP 投影服务，按 `ServiceRef` 全序稳定排序，游标分页（避免 offset 翻页重复/漏项），同一页内 `cpRev` 来自同一份 CP 视图。
- **gRPC 控制面（`DiscoveryServiceImpl`）**：`CpWrite` / `CpRead` / `ListServices` 在 CP 启用时路由到 `CpControlService`；未启用返回 `UNSUPPORTED`（映射 `UNIMPLEMENTED`）；业务失败通过响应体 `code` 表达，共识层/传输错误经 `GrpcErrorMapper` 映射为统一 gRPC 状态；`CpWrite`/`CpRead` 校验 `protocol_version`。
- **服务端启动配置**：`--cp true` 开启 CP，配合 `--cp-data-dir`、`--cp-group-id`、`--cp-peer-id` 与可重复 `--cp-peer`；`cp-peer-id` 是 JRaft 自身 RPC 地址，与 gRPC 监听端口相互独立。

## 10. 并发与线程模型

- **会话表**：`SessionTable` 使用自身的并发控制保护会话认领与状态迁移；认领会话后在锁外进入服务分片执行，避免外层锁与分片锁嵌套。
- **服务分片**：按 `ServiceKey` 划分，不同服务互不阻塞；单服务内状态变更串行，保证状态机简单、无并发撕裂。单服务热点吞吐等于单分片串行上限，M1 不做服务内子分片。
- **分片红线**：分片线程内不执行阻塞调用（RPC、磁盘 IO、sleep、同步等待 future）。需要等待的操作必须异步化或移到分片外。
- **快照**：`PersistentMap` 提供 O(1) 持久化不可变视图引用，快照捕获不复制全量实例表。
- **执行器与队列**：`KeyedShardExecutor` 按键路由串行执行，支持优雅关闭与 `shutdownNow()`；`BoundedQueue` 有界缓冲；`TokenBucket` 做本地限流（临时实例本地限流，不是全局精确配额）。

## 10.1 客户端 SDK 架构（`weaver-sdk` 基础版）

`weaver-sdk` 是纯 Java 8 的客户端实现，只依赖 `weaver-proto`、`weaver-common`、`weaver-foundation` 与 gRPC（stub + netty-shaded），不依赖任何服务端模块或 Spring，已被 `weaver-sdk-spring` 与 Boot starter 直接复用。

**包职责**：`config`（`SdkOptions` 不可变配置与校验）、`transport`（`ChannelFactory` / `NettyChannelFactory` 通道工厂）、`session`（`SessionManager` 会话生命周期、`SessionListener` 生命周期回调）、`registration`（`RegistrationManager` 批量注册/注销跟踪与心跳缺失补注册）、`subscription`（`ServiceSubscription` 单服务推送流、`SubscriptionManager` 多服务与多监听器编排、`ServiceViewListener` / `SubscriptionHandle`）、`view`（`ServiceViewSnapshot`、`ChunkAssembler` 分片重组与校验、`SnapshotIntegrityException`）、`cache`（`ServiceViewCache` 内存视图缓存）、`support`（`Backoff`、`SdkErrors`、`SdkKeys`、`SdkThreadFactory`）。

**运行时与线程模型**（`ClientRuntime`）：

- `weaver-sdk-timer`（3 线程定时池，`removeOnCancelPolicy=true`）：心跳、重连退避、订阅流重建、快照补拉重试；
- `weaver-sdk-worker`（2 线程固定池）：连接后的异步任务、心跳缺失补注册、异步完整快照拉取；
- `weaver-sdk-callback`（单线程）：串行投递业务监听器回调，保证同一服务视图通知有序且不占用 gRPC 回调线程；
- 所有线程为守护线程并带固定命名；关闭顺序固定为「会话显式 Close → 关闭订阅 → `shutdownNow` 执行器」。

**会话与重连**（`SessionManager`）：

- `start()` 同步轮询配置的 endpoints，发送 `Hello`（携带 `protocol_version` 与 `client_id`），任一节点成功即返回，全部失败抛出 `UNAVAILABLE`；构造阶段不发网络请求；
- openSession 为双向流会话载体，请求以 `requestId` 关联应答；会话代次 `generation` 用于隔离旧连接迟到的回调；
- 心跳周期取 `HelloAck.heartbeat_interval_ms`，只发本连接下实例键，纯续租；心跳失败触发重连；
- 断线后按 `Backoff` 重连并优先 `Resume`；服务端 `resumed=false`（resume 失败）按新建会话处理，重新注册跟踪实例；resume 成功则轮换 `resumeToken`；
- 重连建立新会话后立即触发一次心跳，让服务端返回缺失实例，从而驱动 `RegistrationManager` 自动补注册；
- `close()` 先发送显式 `Close` 帧再 `onCompleted`，随后终止所有后台任务，幂等。

**注册跟踪**（`RegistrationManager`）：

- 按服务端 `HelloAck.max_register_batch` 自动拆批，返回与入参顺序一致的逐实例回执，保留服务端部分成功语义；
- 只跟踪 `accepted=true` 的实例；注销被接受的实例从跟踪表移除；
- 收到心跳缺失列表后异步补注册（`reRegistering` 防止并发重复），失败保留跟踪记录，等待下一次心跳或重连再次触发。

**订阅、快照与版本语义**（`SubscriptionManager` / `ServiceSubscription`）：

- 同一服务多监听器共享一条 `Subscribe` 流；无监听器时取消流并移除订阅；
- 帧类型：`snapshot` 为完整服务视图分片；`delta` 在 M1 不启用，收到即回退完整快照；未知类型/缺失 body/分片或校验失败同样回退；`need_snapshot=true` 触发异步补拉；
- 完整快照按 `snapshotChunkBytes` 分片重组，校验同轮 `chunkCount` / `checksum` 一致性与整体 SHA-256 校验和，通过后才反序列化；
- 版本比较使用 `ViewVersion(apRev, cpRev)` 字典序，只接受严格更新的版本；旧版本与重复版本直接丢弃；
- 异步补拉采用 single-flight + 指数退避（退避等待期间仍视为在途），避免 `need_snapshot` 拉取风暴；
- 同步 `fetchServiceSnapshot` 使用独立分片组装器，在锁外等待，失败 fail-closed，成功后校验会话代次未变再写缓存并通知订阅者；
- 重连时清空内存缓存并重建全部订阅流；新监听器注册时若当前缓存已有基线则异步立即补发；
- 回调对每个监听器维护已投递版本状态，过滤重复与乱序；写入缓存会做会话代次前后校验，发现代次变化时用 CAS 语义回滚，避免旧连接快照覆盖新连接视图；
- 版本二元组只在当前节点当前连接内有效，重连后以新连接首帧快照为新基线。

**本地磁盘缓存（`SdkDiskSnapshot`，已实现，默认关闭）**（`sdk.disk`：`DiskSnapshotStore`、`DiskSnapshotWriter`、`DiskSnapshotMetrics`、`DiskSnapshotStats`）：

- **安全红线**：磁盘缓存只做控制面不可达 / 进程重启时的冷启动兜底，不是正常视图源；加载后视图固定 `source=DISK`、`stale=true`，**禁止参与服务端版本比较、禁止作为 DELTA 基线、禁止跨节点版本比较**；监听器与服务订阅流永不接收 stale 视图；
- **开启方式**：配置 `SdkOptions.localSnapshotDir` 后用专用单线程 `weaver-sdk-disk-cache` 异步落盘在线快照（按服务合并 pending 最新快照，不阻塞推送线程）；只有显式 `allowStaleOnStartup=true` 才在构造阶段把有效文件加载为 stale 基线，`true` 时未配置目录直接构造失败；
- **文件格式与安全**：`MAGIC("WEAVSDK1") | formatVersion | checksum(SHA-256) | bodyLength | body`；body 只含 `serviceKey`、`protocolVersion`、`apRev`、`cpRev`、`wroteAtMs`、`viewDigest` 与客户端可见 `ServiceView`，不保存 anchor、墓碑、健康 overlay 源信息、ACL 或凭据；临时文件 + fsync + 原子 rename，权限尽力 0600，文件名按服务内部键 SHA-256；魔数/格式/协议版本/校验和/文件名任一校验失败自动删除并忽略，不影响启动；
- **容量与淘汰**：`maxCacheBytes`（默认 64MB）、`maxServices`（默认 256）、`cacheTtlMs`（默认 24h）按 `wroteAtMs` 做字节 LRU 与服务 TTL 淘汰；
- **在线覆盖语义**：`ServiceViewCache.putIfNewer` 拒绝 stale 写入；在线快照到达时无条件覆盖 stale 条目（不比较版本），`clearOnline()` 在重连时只清理在线条目，保留冷启动 stale 直到首帧在线快照到达；
- **可观测**：`WeaverClient.diskCacheStats()` 暴露写入/加载/损坏/淘汰/拒绝写入与 stale 视图服务次数（口径对齐设计 §10.4）；
- **关闭**：`close()` 按 session → subscription → disk writer → 线程池 顺序关闭；writer 关闭后最多等待 1s 刷完 pending，超时 `shutdownNow()`，关闭后提交静默忽略。

**尚未实现**：DELTA 增量应用、MASS_CHURN 客户端批量注册抖动。

## 10.2 Spring / Spring Boot 接入（`weaver-sdk-spring` 与 Boot 2/3 starter，已实现）

三种接入形态共享同一套 `discovery.*` 配置键与默认值，差异只在装配入口：

| 形态 | 入口制品 | 装配方式 | 生效条件 |
|---|---|---|---|
| 普通 Java | `weaver-sdk` | 手工 `SdkOptions` + `new WeaverClient` | — |
| 普通 Spring | `weaver-sdk-spring` | `@Import(WeaverClientConfiguration.class)` 或 XML 声明 `WeaverClientFactoryBean` | `discovery.enabled` 未配置或为 `true`（`DiscoveryEnabledCondition`） |
| Spring Boot 2 | `weaver-sdk-spring-boot-starter` | `META-INF/spring.factories` → `WeaverDiscoveryAutoConfiguration` | `discovery.enabled` 未配置或为 `true`（`@ConditionalOnProperty`）+ Boot 主版本 = 2 |
| Spring Boot 3 | `weaver-sdk-spring-boot3-starter` | `META-INF/spring/org.springframework.boot.autoconfigure.AutoConfiguration.imports` → 独立包 `sdk.spring.boot3.autoconfigure` 的同名自动配置 | 同上 + Boot 主版本 = 3 且 JDK ≥ 17 |

**配置模型（`sdk.spring.config`）**：

- `DiscoveryProperties`：纯 Java Bean，不依赖 Spring，前缀 `discovery`，字段与 `SdkOptions` 对齐——`enabled`、`autoStartup`、`endpoints`、`clientId`、`protocolVersion`、`reconnectInitialDelay` / `reconnectMaxDelay`、`rpcTimeout`、`retryInitialDelay` / `retryMaxDelay`、`maxSnapshotChunks`、`localSnapshotDir`、`maxCacheBytes`、`maxServices`、`cacheTtl`、`allowStaleOnStartup`、`autoRegister`、`instances`；
- `RegistrationProperties`：自动注册实例声明（`namespace` / `group` / `serviceName` / `host` / `port` / `cluster` 实例属性 / `protocol` / `zone` / `region` / `version` / `metadata`），`toProto()` 做必填与端口范围校验；
- `DiscoveryProperties.toSdkOptions()` 集中做语义校验（endpoints 非空且无空白项、布尔拼写错误直接报错、`allowStaleOnStartup=true` 必须配置 `localSnapshotDir`、时长必须为正）；`toAutoRegistrations()` 在 `autoRegister=true` 但未声明实例时构造失败；
- 普通 Spring 由 `DiscoveryPropertyBinder` 手工绑定 `Environment`：支持 kebab-case 与 camelCase 键、逗号分隔或 `endpoints[0]` 地址、时长支持毫秒数字 / `ms|s|m|h|d` 后缀 / ISO-8601（如 `PT5S`）、`instances[i].metadata.<key>`；
- Boot 2/3 由 `@ConfigurationProperties(prefix = "discovery")` 直接绑定同一 `DiscoveryProperties`，因此三种形态配置项一致。

**装配与生命周期（`sdk.spring.lifecycle` / `sdk.spring.support`）**：

- `WeaverClientConfiguration`（`@Configuration(proxyBeanMethods=false)` + `@Conditional(DiscoveryEnabledCondition.class)`）只使用 Spring 5.3 与 6.x 共有的稳定 API；创建 `DiscoveryProperties`、`WeaverClient`（若容器存在自定义 `ChannelFactory` Bean 则优先使用）、`WeaverClientLifecycle`；
- `WeaverClientLifecycle` 实现 `SmartLifecycle`：`start()` 先 `client.start()`，再在 `autoRegister=true` 时注册 `instances` 并校验每条回执，任何失败都会关闭客户端并抛出异常，避免「容器已启动但注册未生效」的半可用状态；`stop()` 关闭客户端且幂等；`isAutoStartup()` 由 `discovery.autoStartup` 决定，为 `false` 时业务可手工调用 `start()/stop()`；
- `WeaverClientFactoryBean` 用于传统 XML/注解接入：只构造并暴露 `WeaverClient`，不主动启动，生命周期由业务自行控制；
- Boot starter 额外提供 `@ConditionalOnMissingBean`（业务可覆盖 `DiscoveryProperties` / `WeaverClient` / `WeaverClientLifecycle`）、可选 Actuator 健康指示（`@ConditionalOnClass(HealthIndicator.class)` 隔离，Bean 名 `weaverDiscoveryHealthIndicator`；`client.isReady()` 为 true 报 `UP` 并附带 `ready` / `sessionId` / `lifecycleRunning`，否则 `DOWN`）；
- `WeaverCompatibility` 在启动期做 fail-fast 校验：普通 Spring 要求 JDK ≥ 8 且 Spring Framework 主版本为 5 或 6；Boot 2 starter 要求 Boot 主版本 = 2；Boot 3 starter 要求 Boot 主版本 = 3 且 JDK ≥ 17；版本错配抛出带制品与建议替换信息的 `IllegalStateException`，而非难以定位的 `NoClassDefFoundError`。版本探测只用于校验与日志，不参与行为分支；
- 字节码约束：`weaver-sdk-spring` 与 Boot 2 starter 为 Java 8 字节码，Boot 3 starter 为独立的 Java 17 字节码制品；Boot 3 starter 使用独立包名 `sdk.spring.boot3.autoconfigure`，不与 Boot 2 starter 产生 FQCN 冲突；模块级依赖管理将 Boot 3 starter 的 slf4j 覆盖为 2.x。

### 10.2.1 服务端 Spring / Spring Boot 接入（`weaver-server-spring` 与 Boot 2/3 starter，已实现）

服务端按“运行时核心 + 三种启动形态”拆分，底层统一复用 `weaver-server-core`（包名保持 `server.*` 不变）：

| 形态 | 入口制品 | 装配方式 | 说明 |
|---|---|---|---|
| 原生进程 | `weaver-server` | `WeaverServerMain` + `ServerArgs` / `ServerConfigFile` | 仅保留命令行/配置文件解析与进程启停，运行时与端口装配全部在 `weaver-server-core`；runtime 自带 `slf4j-simple` |
| 普通 Spring | `weaver-server-spring` | `@Import(WeaverServerConfiguration.class)` | `ServerPropertyBinder` 绑定 `weaver.server.*`，`ServerEnabledCondition` 控制开关；容器提供 `RegistryConfig`/`Clock` Bean 时优先使用，否则用默认值 |
| Spring Boot 2 | `weaver-server-spring-boot-starter` | `spring.factories` → `WeaverServerAutoConfiguration` | 复用 `weaver-server-spring` 与 `weaver-server-core`，`@ConditionalOnMissingBean` 覆盖，Boot 2 主版本守卫 |
| Spring Boot 3 | `weaver-server-spring-boot3-starter` | `AutoConfiguration.imports` → 独立包 `server.spring.boot3.autoconfigure` | 与 Boot 2 starter 语义等价，独立 target 17，Boot 3 / JDK 17 守卫 |

**服务端配置与生命周期**：

- `WeaverServerProperties`（前缀 `weaver.server`）：`enabled`、`auto-startup`、`node-id`（必填）、`host`、`port`、`advertise-host`、`epoch`/`up-epoch`、`data-dir`、`seeds`、`cp.enabled`/`cp.data-dir`/`cp.group-id`/`cp.peer-id`/`cp.peers`、`admin.enabled`/`admin.host`/`admin.port`/`admin.tokens`/`admin.audit-file`；`toServerOptions(RegistryConfig, Clock)` 复用 `ServerOptions.Builder` 与 `NodeEpochBootstrap.resolve`，与原生启动保持一致的 fail-fast 与 epoch 水位语义；
- `ServerPropertyBinder`（普通 Spring）：支持 kebab-case/camelCase 标量键、逗号分隔与 `key[0]` 索引列表，保证不依赖 Spring Boot 绑定器也能使用同一套配置键；
- `WeaverServerLifecycle` 实现 `SmartLifecycle`：phase 为 `DEFAULT_PHASE - 1000`（低于 SDK 客户端），保证同进程先启动内嵌服务端再启动 SDK 客户端；`auto-startup=false` 时保持停止供业务手工启停；重复 start/stop 幂等，启动失败保持停止并抛出异常；
- `WeaverServerCompatibility` 在 Boot starter 启动期校验 Boot 主版本与 JDK 版本（Boot 2 要求 JDK 8+，Boot 3 要求 JDK 17+），共享模块本身不依赖 Spring Boot 编译期 API；
- 三种形态均不把健康状态写入 CP/Raft，运行时语义完全一致；`weaver-server-core` 不绑定日志实现，避免嵌入 Boot 应用时出现多 binding。

## 11. 可观测性

- `MetricsRegistry` + `Counter`：进程内计数指标，后续对接外部指标系统。
- `MetricNames` 冻结了基线 §12.1 指标名：
  - SLO 指标：`ap_convergence_latency_ms`（P99 ≤ 3s）、`push_delivery_latency_ms`（P99 ≤ 500ms）；
  - 降级/异常指标：`ap_digest_mismatch_total`、`push_delta_fallback_snapshot_total`、`cluster_sync_queue_full_drop_total`、`push_need_snapshot_total`、`swim_incarnation_refute_total`；
  - 容量指标：`ap_change_log_trim_total`、`ap_change_log_node_budget_trim_total`、`ap_shard_queue_depth`、`ap_shard_busy_ratio`。
- 正常 SLO 与降级路径（MASS_CHURN 合并窗口、快照拉取、needSnapshot）分口径统计，不混用。
- `TraceContext`：轻量追踪上下文，用于透传与日志关联。

## 12. 配置项与默认值（`RegistryConfig`）

全部参数集中在不可变 `RegistryConfig`；内部按职责拆分为 `SessionConfig`/`LogConfig`/`SyncConfig`/`PushConfig`/`ProtocolConfig`/`MembershipConfig`/`CpConfig`/`ProbeConfig` 八个不可变配置分段（各自带 Builder、默认值与参数校验），`RegistryConfig` 保留原扁平 `Builder`/getter 与 `toBuilder()` 兼容入口并委派到分段对象。跨字段校验保持：`sessionTtlMs >= disconnectGraceMs`（`SessionConfig.Builder`）与 `probeBackoffMaxMs >= probeIntervalMs`（`ProbeConfig.Builder`）。服务端启动支持 `--config <path>` 加载 UTF-8 Properties 配置文件（`ServerConfigFile`）：服务进程参数使用 `weaver.*` 键，集中配置覆盖使用 `weaver.registry.<字段名>`（字段名对齐 `RegistryConfig.Builder` setter），未知键/非法值/类型不支持在加载阶段 fail-fast；命令行显式参数优先于配置文件，可重复列表参数（seed / cpPeer / adminToken）一旦命令行提供即整体覆盖文件列表。

| 配置 | 默认值 | 口径 |
|---|---|---|
| `heartbeatIntervalMs` | 5000（TTL/3） | 客户端心跳周期，纯续租 |
| `sessionTtlMs` | 15000 | 会话 TTL，慢扫描兜底 |
| `disconnectGraceMs` | 3000 | 断连宽限期（fast path） |
| `graceSweepIntervalMs` | 1000 | 宽限期扫描周期（服务端定时驱动 fast path 清理） |
| `ttlScanIntervalMs` | 15000 | TTL 扫描周期（slow path） |
| `logRetentionMs` | 300000（5min） | 变更日志时间窗口 |
| `logMaxBytesPerService` | 256MB | 单服务日志字节上限（主阈值） |
| `logMaxEntriesPerService` | 500000 | 单服务日志条数上限（辅助） |
| `logNodeBudgetBytes` | 4GB | 节点级日志总预算 |
| `gapBufferMaxEvents` | 1000 | Gap 缓冲上限 |
| `digestIntervalMs` | 30000 | 摘要校验周期 |
| `pushCoalesceWindowMs` | 200 | 推送合并窗口 |
| `pushFlushIntervalMs` | 50 | 推送分发器定时刷新周期 |
| `pushQueueMaxFrames` | 1024 | 单连接推送队列帧数上限 |
| `churnMassThreshold` | 200 | MASS_CHURN 判定阈值 |
| `churnExitStableMs` | 5000 | MASS_CHURN 滞回退出稳定时长 |
| `disableDeltaPush` | true | 默认纯快照推送 |
| `protocolVersion` | 1 | 随请求/握手携带 |
| `maxRegisterBatch` | 1000 | 单帧 Register 最大实例数，超限整帧拒绝但保留连接 |
| `maxInstancesPerSession` | 10000 | 单会话最大实例数，本地限流（非全局配额） |
| `snapshotChunkBytes` | 256KB | 快照/推送分片字节上限 |
| `probeEnabled` | false | 主动健康探测开关（默认关闭；开启后由 `ProbeScheduler` 执行 TCP/HTTP(S) 探测） |
| `probeIntervalMs` | 5000 | 探测基础间隔 |
| `probeTimeoutMs` | 1000 | 单次探测超时 |
| `probeFailureThreshold` | 3 | 连续失败判定 UNHEALTHY 阈值 |
| `probeSuccessThreshold` | 2 | 连续成功判定 HEALTHY 阈值 |
| `probeConcurrency` | 8 | 单节点最大并发探测数 |
| `probeScanIntervalMs` | 1000 | 探测调度扫描周期 |
| `probeBackoffMaxMs` | 30000 | 失败指数退避上限（不得小于 `probeIntervalMs`） |
| `probeJitterPercent` | 10 | 探测间隔抖动百分比（0..100） |

## 13. 错误码体系

`ErrorCode` 定义稳定编码、`TransportStatus` 映射与是否可重试：`OK`、`INVALID_ARGUMENT`、`UNAUTHENTICATED`、`PERMISSION_DENIED`、`QUOTA_EXCEEDED`、`SESSION_NOT_FOUND`、`SESSION_EXPIRED`、`UNSUPPORTED_VERSION`、`NOT_LEADER`、`LEADER_UNKNOWN`、`TIMEOUT`、`IDEMPOTENCY_CONFLICT`、`OVERLOADED`、`RATE_LIMITED`、`UNSUPPORTED`、`UNAVAILABLE`、`INTERNAL`、`EPOCH_ROLLBACK`。proto `enum ErrorCode` 与之逐项一致；`GrpcErrorMapper` 负责双向映射，空描述不附加 trailer/描述文本。

## 14. 当前实现状态矩阵与缺口

| 能力 | 状态 | 备注 |
|---|---|---|
| proto 定义与生成 | 已冻结 | `weaver-proto`，包 `com.meepio.middleware.weaver.proto` |
| 纯技术原语（时钟/HLC/版本/序列化/持久 Map） | 已实现 | `weaver-foundation`，包 `weaver.foundation.*` |
| 领域契约（配置/错误码） | 已实现 | `weaver-common`，包 `weaver.common.*` |
| 运行时（分片执行器/队列/令牌桶） | 已实现 | `weaver-runtime`，包 `weaver.runtime.*` |
| 可观测性指标常量与计数 | 已实现 | `weaver-observability`，包 `weaver.observability.*` |
| AP 领域模型 | 已实现 | 四类快照中内部、客户端与 CP 状态机快照结构均已建（`SdkDiskSnapshot` 由 SDK 侧实现） |
| AP 核心（会话/注册/心跳/注销/宽限/TTL/日志/墓碑/远端应用/epoch reset/健康/快照） | 已实现 | `ApEngine` 单节点语义 |
| 集群同步（Gap 缓冲、同步状态、ApSyncCoordinator、ClusterSyncSender、ServiceDigestRepairer） | 已接线 | `ClusterRuntime` 周期调度 + `ClusterService` RPC；慢 peer 丢弃并标记补拉；摘要对齐含 `SKIPPED_LOCAL_AHEAD` 本地领先保护 |
| SWIM 运行时、epoch 注册表 | 已接线 | `SwimRuntime` + `GrpcMembershipTransport` + `ClusterRuntime`；DEAD 宽限期后驱逐、更高 incarnation ALIVE 取消驱逐；启动 `AnnounceEpoch` 与 epoch 回退拒绝 |
| 推送投影、快照组装、dirty 合并、订阅注册表、合并分发、AP+CP 合并视图 | 已实现 | `ap-push` 组件 + `PushDispatcher` 监听驱动；接入 CP 投影缓存后按端点合并 AP 存活实例与 CP 持久实例/策略，CP 变更只对受影响订阅服务标脏 |
| gRPC 错误码映射、proto 映射、会话帧、推送流、`DiscoveryService`、`ClusterService` | 已实现 | `OpenSession` / `Subscribe` / `FetchServiceSnapshot` 已接线；`ClusterService` 全部内部 RPC 已接线并校验 `protocol_version`；`CpWrite` / `CpRead` / `ListServices` 在启用 CP 时路由至 `CpControlService`，未启用返回 UNIMPLEMENTED |
| 服务端运行时核心、启动器与三种启动形态（原生 / 普通 Spring / Spring Boot 2/3）、gRPC Server 装配、周期维护调度、集群运行时、CP 运行时、管理 HTTP 后端、epoch 水位持久化、主动探测调度、配置文件加载 | 已实现（单节点 + 集群模式 + CP 模式 + 可选管理 HTTP 模式 + 可选探测模式 + 普通 Spring + Boot 2/3 starter） | `weaver-server-core`：`DiscoveryNodeServer` + `ServerOptions` + `NodeEpochStore`/`NodeEpochBootstrap` + `MaintenanceScheduler` + `ClusterRuntime` + `CpRuntime` + `AdminPortsFactory`（`server.wiring`），探测调度由独立模块 `weaver-server-probe` 提供 `ProbeScheduler`；`weaver-server` 仅保留 `WeaverServerMain` + `ServerArgs` + `ServerConfigFile` 原生启动器；`weaver-server-spring` 提供 `WeaverServerConfiguration`/`ServerPropertyBinder`/`ServerEnabledCondition` 与共享属性/生命周期；Boot 2/3 starter 按 `weaver.server.*` 自动装配；配置来源优先级为命令行 > `--config` 配置文件 > `RegistryConfig` 默认值 |
| CP / JRaft / 幂等表 / 投影缓存 / 读模式 / 控制面服务 | 已实现核心链路 | `weaver-cp-model` / `weaver-cp-view` / `weaver-cp-raft` / `weaver-cp-service`；`CpWrite`/`CpRead`/`ListServices` 已接入 gRPC；幂等表随快照持久化并按日志内时间 GC；默认 `READ_INDEX`、`LOCAL_CACHE_READ` 显式、`LEASE_READ` 可选降级 |
| SDK 核心（普通 Java，JDK 8+） | 已实现基础版 | `weaver-sdk`：会话/重连/批量注册与补注册/订阅/完整快照校验/内存缓存/本地磁盘缓存 `SdkDiskSnapshot`（默认关闭，`allowStaleOnStartup` 显式开启）；端到端测试覆盖重连重订阅、自动补注册与冷启动 stale 加载 |
| Spring 集成（`weaver-sdk-spring`） | 已实现 | `DiscoveryProperties` / `RegistrationProperties` 配置模型、`DiscoveryPropertyBinder`、`WeaverClientConfiguration`、`WeaverClientLifecycle`、`WeaverClientFactoryBean`、`DiscoveryEnabledCondition`、`WeaverCompatibility`；单测 46 项 |
| Boot 2 starter（`weaver-sdk-spring-boot-starter`） | 已实现 | `spring.factories` 自动装配、`discovery.enabled` / `auto-startup`、可选 Actuator 健康指示、Boot 主版本守卫；Java 8 字节码 |
| Boot 3 starter（`weaver-sdk-spring-boot3-starter`） | 已实现 | `AutoConfiguration.imports` 自动装配、独立包名与 target 17、Boot 3 / JDK 17 校验；单测 8 项 |
| 主动健康探测调度 | **已实现** | `weaver-server-probe` 的 `server.probe`：全局总开关（默认关闭）、rendezvous hash 指派、TCP/HTTP(S)/gRPC 健康协议探测、CP 服务级 `ServiceProbePolicy` 覆盖与禁用、阈值防抖、指数退避+抖动、接管保持状态、无 ALIVE 节点不误摘、删除竞态丢弃、`probe_*`/`health_flip_total` 指标；探测只写 AP 健康 overlay，不写 CP/Raft；探测策略通过 CP `PUT_PROBE_POLICY` 写入 Raft 并随快照 v4 持久化，通过 `probe/{ns}/{svc}/{group}` 查询 |
| MASS_CHURN 完整链路、DELTA、混沌压测、独立控制台前端 | **未实现** | M2/M3；健康 overlay 与 SWIM/探测基础已就绪；DELTA 默认关闭（`disableDeltaPush=true`）；真实多节点/发版风暴压测与故障注入待补 |
| 管理 HTTP 后端（管理 API） | **已实现** | `weaver-server-admin` 管理 HTTP 薄适配层 + `weaver-server-core` 的 `server.wiring` 适配器与 `AdminPortsFactory`；`DiscoveryNodeServer` 通过 `--admin-http true` 或 `weaver.server.admin.enabled=true` 可选启动独立管理监听（默认关闭、默认仅本机回环、令牌默认拒绝）；路由前缀 `/weaver/admin/v1`，支持服务目录/实例/会话/推送/集群/同步/CP/指标/审计；合并视图与内部调试视图分离，永不输出 `resumeToken` |
| 管理控制台页面 | **内置单页控制台已实现；独立大型前端可按需交付** | 内置单页 HTML（`GET /`、`/weaver/admin/console`）通过管理 HTTP API 与只读指标源接入；独立前端工程可按设计 §12.4 单独构建，不嵌入数据面进程、不直连 AP/CP 内部存储 |

## 15. 与 `registry-design.md` 的章节映射

| 设计基线章节 | 工程落点 | 状态 |
|---|---|---|
| 协议与消息（proto） | `weaver-proto/src/main/proto/service_discovery.proto` | 已冻结，`DiscoveryService` 会话/订阅/快照拉取已实现 |
| AP 写路径 / 会话 / 心跳 / 宽限 / TTL | `ApEngine`、`SessionTable`、`ServiceApState` | 已实现 |
| 变更日志 / 墓碑 / Gap / 快照 | `OriginChangeLog`、`ServiceApState`、`GapBuffer`、`ApSyncCoordinator`、`ClusterSyncSender`、`ServiceDigestRepairer`、`InternalApSnapshot` | 已实现并接线同步与摘要对齐 |
| SWIM / epoch / 驱逐 | `MemberStateMerger`、`MemberRecord`、`SwimTimings`、`SwimRuntime`、`EpochRegistry`、`ClusterRuntime` | 已接线运行（Gossip/探测/驱逐/取消/epoch 通告） |
| 推送 / 合并窗口 / MASS_CHURN | `ClientSnapshotAssembler`、`DirtyCoalescer`、`PushDispatcher`、`PushStreamSession` | 订阅推送链路与 AP+CP 合并视图已接线，MASS_CHURN 未实现 |
| 可执行服务端进程与维护调度 | `weaver-server-core`：`DiscoveryNodeServer`、`ServerOptions`、`SeedNode`、`NodeEpochStore`/`NodeEpochBootstrap`、`MaintenanceScheduler`、`ClusterRuntime`、`CpRuntime`、`server.wiring`；`weaver-server`：`WeaverServerMain`、`ServerArgs`、`ServerConfigFile` | 已实现单节点、集群模式与 CP 模式进程；原生 / 普通 Spring / Boot 2/3 三种启动形态共用 `weaver-server-core` |
| 客户端协议与会话/订阅 | `weaver-sdk`：`WeaverClient`、`SessionManager`、`RegistrationManager`、`SubscriptionManager`、`ServiceSubscription`、`ServiceViewCache`、`DiskSnapshotStore`/`DiskSnapshotWriter` | 已实现普通 Java 基础版（含 `SdkDiskSnapshot`） |
| Spring / Spring Boot 接入 | `weaver-sdk-spring`、`weaver-sdk-spring-boot-starter`、`weaver-sdk-spring-boot3-starter`：`WeaverClientConfiguration`、`WeaverClientLifecycle`、`WeaverClientFactoryBean`、`WeaverCompatibility`、两个 `WeaverDiscoveryAutoConfiguration` 与 `WeaverDiscoveryHealthIndicator` | 已实现普通 Spring、Boot 2、Boot 3 三种接入（共享 `discovery.*` 配置） |
| CP / 幂等表 / Watch / 读模式 | `weaver-cp-model`、`weaver-cp-view`、`weaver-cp-raft`、`weaver-cp-service`；`CpWriteService`、`CpReadService`、`ServiceCatalogService`、`DefaultCpControlService`、`CpRuntime` | 已实现核心链路（控制面写/读/服务目录、幂等表、投影缓存、`ReadIndex/LeaseRead/LocalCacheRead`、合并视图） |
| 指标与观测 | `MetricsRegistry`（Counter/Gauge）、`MetricNames`、`server.metrics`、管理 `/metrics` 与 `/metrics/prometheus` | CP、探测、AP（远端应用/收敛延迟/日志截断/墓碑 GC）、推送（快照/延迟/needSnapshot）、SWIM（状态迁移/反驳/恢复）、同步（摘要/Gap/快照/重试/慢 peer 丢弃）指标已接入；Gauge 在 scrape 前按需采样；延迟直方图/P99 统计、系统资源指标与告警规则待后续 |
| 探测调度 / 压测 / 适配层 | `weaver-server-probe`（`server.probe`） | 探测调度与探测指标已实现；混沌/容量压测、适配层待补 |
| 运维管理后台 | `weaver-server-admin` + `server.wiring` | 管理 API 后端与内置单页控制台已交付；独立大型前端页面工程可按需单独交付 |

## 16. 下一步工程计划（按里程碑）

1. **M1a 收尾**：`weaver-server` 单节点进程、`weaver-sdk` 普通 Java 基础版（含 `SdkDiskSnapshot` 本地磁盘缓存）以及 `weaver-sdk-spring` / Boot 2 starter / Boot 3 starter 均已交付；剩余单节点端到端压测与指标接入。
2. **M1b（主体已完成）**：`ClusterSync` / `AnnounceEpoch` / `PullChanges` / `FetchInternalSnapshot` / `ServiceDigest` 服务与调度、SWIM 运行、摘要对齐与 slow peer 策略均已接线；剩余多进程真实集群联调、压测与指标接入。
3. **M2（核心已完成）**：`weaver-cp-*` JRaft 状态机、幂等表与确定性 GC、投影缓存与合并视图、读模式、控制面 gRPC 与服务端 `--cp` 装配已完成；剩余 DELTA 增量推送灰度开关与故障注入。
4. **M3**：MASS_CHURN 完整链、独立控制台前端页面工程、延迟直方图/P99 与告警规则、混沌/发版风暴压测、适配层（只读投影）；CP 服务级探测策略与 gRPC 健康协议探测已提前落地。
5. **后续待办（详见 [backlog.md](backlog.md)）**：地址发现 / 去静态地址化——SDK `EndpointProvider` SPI、Server `SeedProvider` SPI、可选 `HelloAck` 节点提示；原则是不引入强依赖的权威 address-server，动态发现仅作 bootstrap，保留静态配置兜底，CP Raft 成员仍显式配置。
