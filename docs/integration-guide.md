# Weaver · 经纬 接入文档

> 权威设计基线：[registry-design.md](../registry-design.md)（v1.2 冻结版）。
> 当前仓库处于 **M1a 基础子集 + M1b 集群接线 + M2 CP 控制面核心链路 + 运维管理 HTTP 后端 + 节点 epoch 水位持久化 + 主动健康探测（CP 服务级策略 + TCP/HTTP(S)/gRPC 探测） + 普通 Java / Go / Spring / Spring Boot 2 / Spring Boot 3 客户端接入**：`weaver-proto`、AP/公共组件、`DiscoveryService` 的 `OpenSession` / `Subscribe` / `FetchServiceSnapshot` gRPC 服务实现、`ClusterService` 全部内部 RPC（`AnnounceEpoch` / `Ping` / `Gossip` / `ClusterSync` / `PullChanges` / `FetchInternalSnapshot` / `ServiceDigest`）与 `ClusterRuntime` 周期调度（SWIM 成员运行、`(epoch, seq)` 变更同步、摘要对齐、慢 peer 丢弃补拉）、CP 控制面（JRaft 状态机、幂等表、投影缓存、`ReadIndex/LeaseRead/LocalCacheRead`、`CpWrite`/`CpRead`/`ListServices` gRPC、AP+CP 合并视图推送）、服务端运行时核心 `weaver-server-core` 与三种启动形态（原生启动器 `weaver-server` 支持单节点、`--seed` 集群模式、`--cp` CP 模式、默认关闭的 `--admin-http` 管理 HTTP 模式与 `--data-dir` epoch 水位持久化；普通 Spring `weaver-server-spring`；Spring Boot 2/3 starter）、`weaver-server-admin` 管理 HTTP 薄适配层与 `weaver-server-core` 的 `server.wiring` 管理端口适配器（服务目录/实例/会话/推送/集群/同步/CP/指标/审计、鉴权与审计）、`server.probe` 主动健康探测（rendezvous hash 指派 / TCP 与 HTTP(S) 与 gRPC 健康协议探测 / CP 服务级策略管理下发 / 阈值防抖 / 指数退避 / 指标），以及 `weaver-sdk`（普通 Java，JDK 8+，含 `SdkDiskSnapshot` 本地磁盘缓存）、`weaver-sdk-spring`、`weaver-sdk-spring-boot-starter`（Boot 2，Java 8）、`weaver-sdk-spring-boot3-starter`（Boot 3，Java 17）、`weaver-sdk-go`（Go 1.23+）均已交付；**独立控制台前端页面工程**、DELTA 增量推送（默认关闭）与 MASS_CHURN 完整链路尚未交付。
> 因此本文档分两部分：**A. 当前可用的工程接入（服务端组件 / 内部 API / 已接线 gRPC 服务 / 管理 HTTP 管理 API / 普通 Java、Spring、Spring Boot 2/3 客户端接入）** 与 **B. 规划的业务接入扩展（独立控制台前端页面工程、DELTA 与探测调度）**。请勿把标注「规划」的能力当作已交付 API 使用。

## 1. 坐标与兼容基线

- Maven 坐标：`com.meepio.middleware:weaver:0.3.0`（聚合父 POM）
- 基础包名：`com.meepio.middleware.weaver`（**包名禁止包含 `jd`**）
- 编译基线：核心、`weaver-sdk`、`weaver-sdk-spring`、`weaver-sdk-spring-boot-starter` 均为 `maven.compiler.release=8`，运行支持 **JDK 1.8 及以上**；`weaver-sdk-spring-boot3-starter` 为独立制品、`maven.compiler.release=17`，要求 **JDK 17 及以上**
- 关键依赖：protobuf-java 3.24.4、gRPC 1.58.0（proto 生成、服务实现与错误映射）、JUnit 5.8.2 / AssertJ 3.22.0（测试）；Spring 适配编译基线 Spring Framework 5.3.31（普通 Spring 同时兼容 6.x 运行时），Boot 2 starter 基于 Boot 2.7.18，Boot 3 starter 基于 Boot 3.5.16（模块级将 slf4j 覆盖为 2.0.18），JRaft 尚未引入
- 依赖隔离：`weaver-sdk` 仅依赖 proto / common / foundation 与 gRPC（stub + netty-shaded）和 slf4j-api，不依赖任何服务端模块或 Spring；`weaver-sdk-spring` 对 `spring-context` 为 `provided`，不依赖 Spring Boot；两个 starter 各自只引入对应 Boot 主版本的自动装配依赖

## 2. 服务端部署形态（单节点与集群模式均已交付）

### 2.1 进程与角色

- **Discovery Node**：无状态接入节点 + 本地 AP 状态，可横向扩展；推荐 8 接入节点，单节点最大 2w 条 HTTP/2 连接，总实例 20w 量级（容量基线）。允许多实例复用同一个客户端连接。
- **服务端运行时核心与启动形态（`weaver-server-core`）**：Discovery Node 组合根位于 `weaver-server-core`，装配 AP 引擎、推送分发、维护调度、gRPC `DiscoveryService`/`ClusterService` 与 `ClusterRuntime`；支持单节点启动、`--seed` 集群启动（SWIM 成员发现、epoch 通告、`(epoch, seq)` 变更同步、Gap 补齐、内部快照对齐、摘要校验与慢 peer 补拉）与 `--cp true` CP 控制面启动（JRaft 组、投影缓存注入推送、`CpWrite`/`CpRead`/`ListServices` 接入）。原生启动器 `weaver-server` 仅保留 `WeaverServerMain`、`ServerArgs`、`ServerConfigFile`（命令行/配置文件解析）；普通 Spring（`weaver-server-spring`）与 Spring Boot 2/3 starter 通过 `DiscoveryNodeServer` 复用同一运行时核心，详见 §2.7。
- **节点 epoch 水位持久化（已实现，`--data-dir` 开启）**：启动阶段 `NodeEpochStore` 把 `nodeId/epoch/upEpoch` 原子写入 `<dataDir>/epoch.state`（临时文件 + fsync + 原子 rename）；重启自动严格递增（时钟回拨不回退），显式 `--epoch`/`--up-epoch` 不大于已持久化值时拒绝启动并提示换新 `nodeId`；数据目录与 `nodeId` 强绑定，禁止其它节点复用。
- **主动健康探测（已实现，默认关闭）**：`RegistryConfig.probeEnabled=true` 时装配 `ProbeScheduler`，全局默认参数由 `GlobalProbePolicy` 承载；按 ALIVE 节点 rendezvous hash 指派探测负责人，使用独立线程池执行 TCP、HTTP(S) 或 gRPC 健康协议探测（支持 `probe.type`/`probe.path`/`probe.port`/`probe.grpcService` 元数据与 CP 服务级 `ServiceProbePolicy` 覆盖，详见 §2.6），达到连续失败/成功阈值后写入 AP 健康 overlay，失败指数退避 + 抖动；探测结果只走 AP，不写 CP/Raft。
- **CP 组（已实现，可选启用）**：3/5 副本 JRaft Group，承载持久实例、策略、ACL、配额；健康状态永不进入 CP。单节点测试可用单成员组（`--cp-peer` 省略时默认仅本节点）。
- **管理 HTTP 后端（已实现，默认关闭）**：`weaver-server-admin` 是独立的管理 HTTP 薄适配层，由 `weaver-server-core` 通过原生 `--admin-http true` 或 Spring 配置 `weaver.server.admin.enabled=true` 可选装配并监听独立端口（默认仅本机回环 `127.0.0.1:9091`），使用独立线程池、限流、鉴权与审计；未开启时完全不创建管理线程或端口。后端同时内置一个免鉴权单页管理控制台（浏览器打开 `http://127.0.0.1:9091/` 或 `http://127.0.0.1:9091/weaver/admin/console`，页面内输入 Bearer Token 后调用管理 API）；独立大型控制台前端工程仍按 §12.4 可单独交付。
- **适配层（规划，M3 之后）**：Nacos / Consul / xDS 只读视图投影，独立部署，不维护第二份可写状态。

### 2.2 端口与流隔离（协议契约与当前接线状态）

| 服务 | RPC | 形态 | 说明 |
|---|---|---|---|
| `DiscoveryService` | `OpenSession` | bidi stream | **已实现**：会话载体 Hello/Resume、Register、Deregister、Heartbeat、Close；逻辑流隔离 |
| `DiscoveryService` | `Subscribe` | server stream | **已实现**：先发完整基线快照，后续合并窗口推送完整快照；与 `OpenSession` 互不阻塞 |
| `DiscoveryService` | `FetchServiceSnapshot` | server stream | **已实现**：客户端主动拉取完整服务快照，按 `snapshotChunkBytes` 分片返回 |
| `DiscoveryService` | `CpWrite` / `CpRead` / `ListServices` | unary | **已实现**：启用 CP（`--cp true`）时路由到 `CpControlService`；未启用返回 UNIMPLEMENTED |
| `ClusterService` | `AnnounceEpoch` / `Ping` / `Gossip` | unary | **已实现**：成员发现、epoch 通告（新 epoch 触发对端 `resetSourceForNewEpoch` 并重新对齐；回退拒绝 `EPOCH_ROLLBACK`）、SWIM 直接/间接探测与 Gossip |
| `ClusterService` | `ClusterSync` | bidi stream | **已实现**：节点间变更流（`SyncFrame` / `SyncAck`），未知 source/epoch 触发快照同步并缓冲实时事件，`needSnapshot` 触发补拉 |
| `ClusterService` | `PullChanges` / `FetchInternalSnapshot` / `ServiceDigest` | stream / unary | **已实现**：Gap 增量区间拉取、单源内部快照（`InternalApSnapshot`）、摘要校验与对齐修复 |

所有内部 RPC 请求头/帧携带 `protocol_version`（默认 1）。`ClusterServiceImpl` 对全部内部 RPC 统一校验：`0` 视为旧节点兼容，高于本节点支持版本返回 `UNSUPPORTED_VERSION`（`Gossip` 为 gRPC `UNSUPPORTED_VERSION`，`ClusterSync` 为单帧 `SyncAck` 错误码且不关闭整条流）。

### 2.3 原生启动方式（`weaver-server`）

进程入口：`com.meepio.middleware.weaver.server.WeaverServerMain`（模块 `weaver-server`，仅负责命令行/配置文件解析与进程启停，运行时装配来自 `weaver-server-core`）。普通 Spring 与 Spring Boot 嵌入启动方式见 §2.7。

| 参数 | 必填 | 默认 | 说明 |
|---|---|---|---|
| `--node-id` | 是 | — | 节点唯一标识；集群内不可复用 |
| `--host` | 否 | `0.0.0.0` | gRPC 监听地址 |
| `--port` | 否 | `9090` | gRPC 监听端口；`0` 表示临时端口（测试/联调） |
| `--epoch` | 否 | 启动时刻毫秒时间戳 | 本节点 AP epoch；重启必须严格大于历史值 |
| `--advertise-host` | 否 | 与 `--host` 相同 | 对外通告地址（供其他节点 Ping/Gossip/同步使用） |
| `--up-epoch` | 否 | 与 AP epoch 相同 | SWIM 成员代次，进程重启应递增 |
| `--seed` | 否（可重复） | — | 集群种子节点，格式 `nodeId=host:port`，用于冷启动成员发现 |
| `--cp` | 否 | `false` | 是否启用 CP 控制面（JRaft）；启用后开放 `CpWrite`/`CpRead`/`ListServices` 与 AP+CP 合并视图 |
| `--cp-data-dir` | 启用 CP 时必填 | — | CP Raft 日志/元数据/快照目录 |
| `--cp-group-id` | 否 | `weaver-cp` | CP Raft 组 ID |
| `--cp-peer-id` | 启用 CP 时必填 | — | 本节点 CP Raft 地址，格式 `host:port`；**与 gRPC 端口分离** |
| `--cp-peer` | 否（可重复） | 缺省为仅 `--cp-peer-id` 单节点组 | CP Raft 组成员地址，格式 `host:port` |
| `--admin-http` | 否 | `false` | 是否启用管理 HTTP 适配层（运维管理 API 后端）；开启后监听 `--admin-host:--admin-port` |
| `--admin-host` | 否 | `127.0.0.1` | 管理 HTTP 监听地址；生产接入内网/运维网时显式配置，禁止直接暴露公网 |
| `--admin-port` | 否 | `9091` | 管理 HTTP 监听端口；`0` 表示临时端口（测试/联调），启动后通过 `DiscoveryNodeServer.adminPort()` 读取真实端口 |
| `--admin-token` | 否（可重复） | 空（默认拒绝全部需鉴权请求） | 静态 Bearer Token 规格 `principalId:role:token`，`role` 为 `VIEWER` / `OPERATOR` / `ADMIN` |
| `--admin-audit-file` | 否 | — | 管理面审计 JSON Lines 文件路径（异步追加 + 每批 fsync）；未配置时仅使用有界内存审计（重启丢失） |
| `--data-dir` | 否（生产必须） | — | 节点数据目录；配置后启动阶段读取/推进 `<dataDir>/epoch.state`，持久化 `nodeId/epoch/upEpoch` 水位（自动单调递增、显式回退拒绝、nodeId 绑定）；未配置时无状态启动，仅适合测试/临时节点 |
| `--config` | 否 | — | UTF-8 Properties 配置文件路径；支持服务参数 `weaver.*` 与集中配置覆盖 `weaver.registry.<字段名>`；未知键/非法值 fail-fast；命令行显式参数优先级高于配置文件 |

> 说明：下方 `-cp` 示例仅示意主类与 `weaver-server` 制品位置；拆分后运行时装配位于 `weaver-server-core`，完整运行还需包含其全部传递依赖（gRPC、JRaft 等）。本地联调可直接执行 `bash weaver-demo/bin/run-server.sh`（脚本会通过 Maven 生成包含 `weaver-server-core` 与全部依赖的完整 classpath），或自行执行 `mvn -o -q -pl weaver-server -am -DskipTests compile dependency:build-classpath -Dmdep.outputFile=target/runtime-cp.txt` 后按 `weaver-server/target/classes:$(cat weaver-server/target/runtime-cp.txt)` 组装 classpath。

```bash
java -cp weaver-server/target/weaver-server-0.3.0.jar \
  com.meepio.middleware.weaver.server.WeaverServerMain \
  --node-id node-a --host 0.0.0.0 --port 9090 --epoch 1735000000000
```

集群启动示例（每个节点提供其他节点的种子，`--advertise-host` 使用集群内可达地址）：

```bash
java -cp weaver-server/target/weaver-server-0.3.0.jar \
  com.meepio.middleware.weaver.server.WeaverServerMain \
  --node-id node-a --host 0.0.0.0 --advertise-host 10.0.0.1 --port 9090 \
  --epoch 1735000000000 --up-epoch 1 \
  --seed node-b=10.0.0.2:9090 --seed node-c=10.0.0.3:9090
```

启用 CP 控制面的示例（单节点联调；生产为 3/5 成员组，每个成员配置全部 `--cp-peer`）：

```bash
java -cp weaver-server/target/weaver-server-0.3.0.jar \
  com.meepio.middleware.weaver.server.WeaverServerMain \
  --node-id node-a --host 0.0.0.0 --port 9090 --epoch 1735000000000 \
  --cp true --cp-data-dir /var/lib/weaver/cp-raft --cp-group-id weaver-cp \
  --cp-peer-id 10.0.0.1:9100 --cp-peer 10.0.0.1:9100
```

启用管理 HTTP 后端（管理 API）的示例（令牌规格 `principalId:role:token`，可配置多个）：

```bash
java -cp weaver-server/target/weaver-server-0.3.0.jar \
  com.meepio.middleware.weaver.server.WeaverServerMain \
  --node-id node-a --host 0.0.0.0 --port 9090 --epoch 1735000000000 \
  --admin-http true --admin-host 127.0.0.1 --admin-port 9091 \
  --admin-token viewer:VIEWER:viewer-token \
  --admin-token ops:OPERATOR:ops-token
```

生产启动示例（开启节点数据目录 epoch 持久化；可选 CP 与管理面）：

```bash
java -cp weaver-server/target/weaver-server-0.3.0.jar \
  com.meepio.middleware.weaver.server.WeaverServerMain \
  --node-id node-a --host 0.0.0.0 --port 9090 --epoch 1735000000000 \
  --data-dir /var/lib/weaver/node-a \
  --admin-http true --admin-host 127.0.0.1 --admin-port 9091 \
  --admin-token ops:OPERATOR:ops-token
```

使用 Properties 配置文件的示例（`weaver.properties`）：

```properties
# 服务进程参数
weaver.nodeId=node-a
weaver.host=0.0.0.0
weaver.port=9090
weaver.dataDir=/var/lib/weaver/node-a
weaver.seed=node-b=10.0.0.2:9090,node-c=10.0.0.3:9090
weaver.admin.enabled=true
weaver.admin.host=127.0.0.1
weaver.admin.port=9091
weaver.admin.tokens=viewer:VIEWER:viewer-token,ops:OPERATOR:ops-token
weaver.admin.auditFile=/var/log/weaver/admin-audit.jsonl

# 集中配置覆盖：字段名与 RegistryConfig.Builder setter 一致
weaver.registry.heartbeatIntervalMs=5000
weaver.registry.sessionTtlMs=15000
weaver.registry.probeEnabled=true
weaver.registry.probeIntervalMs=5000
weaver.registry.probeTimeoutMs=1000
```

```bash
java -cp weaver-server/target/weaver-server-0.3.0.jar \
  com.meepio.middleware.weaver.server.WeaverServerMain \
  --config /etc/weaver/weaver.properties --port 19090
```

合并规则：**命令行显式参数 > `--config` 配置文件 > `RegistryConfig` 默认值**。可重复列表参数（`--seed` / `--cp-peer` / `--admin-token`）一旦在命令行出现，即整体覆盖配置文件中的同名列表；配置文件中的未知键、未知 `weaver.registry.*` 字段、非法数值/布尔或跨字段校验失败均在启动时直接失败退出。

进程内置后台维护调度（`MaintenanceScheduler`）：默认每 1s 执行 `expireDisconnectGrace()`（`graceSweepIntervalMs=1000`）、每 15s 执行 `expireSessionTtl()`（`ttlScanIntervalMs=15000`），两者均可在 `RegistryConfig` 调整。集群模式下另由 `ClusterRuntime` 周期驱动 SWIM / 同步 / 摘要任务（同步周期上限 500ms），并通过 `AnnounceEpoch` 向对端通告本节点 epoch。启用主动探测时由 `ProbeScheduler` 独立线程按 `probeScanIntervalMs` 扫描目标并提交探测任务（并发上限 `probeConcurrency`）。管理 HTTP 与主动探测仅在数据面、gRPC 绑定与集群端口回填成功后启动；启动任一步失败会按相反顺序回滚已启动资源（管理 HTTP → 探测 → gRPC → 集群 → CP → 推送/维护线程池）。SIGTERM / JVM 退出时先关闭管理 HTTP 与主动探测，再优雅关闭 gRPC，随后停止集群运行时、推送分发与维护调度，最后关闭推送线程池。

### 2.4 快照术语（禁止混用）

| 类型 | 使用方 | 说明 |
|---|---|---|
| `InternalApSnapshot` | 节点间同步 | 实例（含墓碑）、健康 overlay、anchor 向量、`prunedThroughSeq` |
| `ClientServiceSnapshot` | 订阅客户端 | 业务可见视图：过滤墓碑、投影健康、带 `ViewVersion(apRev, cpRev)` |
| `RaftStateMachineSnapshot` | CP（已实现） | Raft 状态机快照，含幂等表 |
| `SdkDiskSnapshot` | SDK 本地（已实现，默认关闭） | 冷启动兜底：只存客户端可见 `ServiceView` 与版本元数据，加载后标记 `stale=true`，仅 `getServiceView` 可见，禁止进监听器、禁止作为 DELTA 基线、禁止跨节点版本比较 |

### 2.5 策略执行：ACL / 配额 / 命名空间启停

- **CP 写路径（Raft 状态机确定性校验）**：
  - **ACL**：`AclMatcher` 按 `principal + namespace + serviceName + action` 匹配，`*` 为通配符；未配置任何 ACL 条目时默认放行；配置后采用白名单语义，**显式拒绝优先于允许**，无命中默认拒绝（`PERMISSION_DENIED`）；
  - CP 写操作映射：持久实例写入/删除 → `WRITE`；命名空间、服务策略、ACL、配额变更 → `ADMIN`（命名空间级操作按 `serviceName=*` 校验）；管理 HTTP 的 CP 写会携带已认证主体 `principalId`，gRPC `CpWrite` 当前未携带主体时按 `anonymous` 处理；
  - **命名空间禁用**：`NamespaceConfig.enabled=false` 时拒绝新的持久实例/服务策略写入（`PERMISSION_DENIED`），管理员仍可通过 `PUT_NAMESPACE` 重新启用；删除类操作不拦截；
  - **CP 配额**：`QuotaPolicy.maxInstances` 限制单服务持久实例数（优先服务级精确配额，未命中回退 `*` 通配），`maxServices` 限制命名空间服务数；超限返回 `QUOTA_EXCEEDED`；更新既有实例不占用新增额度。
- **数据面入口（`DataPlanePolicyGuard`，本节点本地近似控制）**：
  - **命名空间启停**：CP 中禁用命名空间时，`Register`、`Subscribe` 与 `FetchServiceSnapshot` 被拒绝（`PERMISSION_DENIED`）；注销/心跳/关闭不拦截，保证禁用后仍可优雅下线；
  - **本地配额**：`maxInstances` 基于本节点 AP 账本存活实例 + 本批已允许新增实例计数，`maxServices` 基于 AP 在账服务与 CP 投影服务并集计数；批量 `Register` 逐实例决策（部分成功），超限条目返回 `QUOTA_EXCEEDED` 回执且不写入 AP；
  - 未启用 CP 或 CP 视图无对应策略时一律放行，保持纯 AP 行为；本地配额是接入节点近似限流，不承诺跨节点全局精确；
  - **ACL 边界**：当前 `Hello` 协议不携带认证凭据/主体，数据面不基于自报 `client_id` 伪造 ACL 判定；数据面 ACL 待后续接入 Token/mTLS 认证后在同一策略层扩展，当前 ACL 在 CP 写路径强制校验。

### 2.6 主动健康探测：CP 服务级策略与 gRPC 健康协议探测

- **策略归属**：服务级探测策略（`ServiceProbePolicy`）是 CP 配置，通过 `PUT_PROBE_POLICY` 写入 Raft 日志并随快照持久化（当前快照格式 v4，服务键为三元组 + 实例级 cluster，不做旧版兼容）；探测结果仍只写 AP 健康 overlay，**不写 CP、不进 Raft**；
- **CP 写字段（管理 HTTP `POST /cp/write` 的 `payload`）**：
  - 必填：`namespace`、`serviceName`、`group`（逻辑分组/别名，默认分组也需显式传 `default`）；可选：`enabled`（默认 `true`）；
  - 探测参数：`probeType`（`tcp`/`http`/`https`/`grpc`，默认 `tcp`）、`path`（HTTP(S) 路径，默认 `/`，缺少前导 `/` 自动补全）、`port`（覆盖探测端口，`0` 表示使用实例注册端口，默认 `0`）、`grpcService`（gRPC 健康检查服务名，默认空串表示检查整体健康）、`intervalMs`（默认 `5000`）、`timeoutMs`（默认 `1000`）、`failureThreshold`（默认 `3`）、`successThreshold`（默认 `2`）；
  - 权限与约束：`PUT_PROBE_POLICY` 在 CP 状态机按 `ADMIN` 动作执行 ACL 校验；命名空间禁用时拒绝写入（`PERMISSION_DENIED`）；属于普通运维操作，管理 HTTP 中 `OPERATOR` 无需二次确认即可执行；
  - 不进入客户端服务投影：探测策略写入不推进任何服务 `cpRev`、不触发客户端推送，仅 `CpViewState.probePolicies()` 对节点内部探测调度器可见；
- **CP 读查询**：管理 HTTP `GET /cp/read?query=probe/{namespace}/{serviceName}/{group}` 返回该服务探测策略的确定性二进制载荷；未配置时返回 `found=false`；
- **运行时生效规则（`ProbeScheduler`）**：
  - 全局 `probe.enabled` 仍是探测子系统总开关（默认关闭）；全局开启后按服务解析 CP 策略；
  - 服务配置了 `enabled=false`：该服务全部目标跳过探测，健康状态保持最后已知值；
  - 服务配置了 `enabled=true`：策略中的探测类型、路径、覆盖端口、gRPC 服务名、间隔、超时、成功/失败阈值覆盖实例元数据与全局默认值；
  - 未配置服务级策略：沿用全局探测参数与实例元数据 `probe.type`/`probe.path`/`probe.port`/`probe.grpcService`（保持与基础版兼容）；
  - 全局扫描周期 `probeScanIntervalMs`、单节点并发上限 `probeConcurrency`、指数退避上限 `probeBackoffMaxMs`、抖动 `probeJitterPercent` 仍由全局配置控制；
- **gRPC 健康协议探测**：`probeType=grpc`（或元数据 `probe.type=grpc`）调用标准 `grpc.health.v1.Health/Check`；仅响应状态 `SERVING(1)` 视为健康，`NOT_SERVING`/`SERVICE_UNKNOWN`/`UNKNOWN`/超时/连接异常均视为失败；明文 HTTP/2，拨号端口取覆盖端口（未覆盖取实例注册端口），请求内 `service` 字段取 `grpcService`（空串表示整体健康）；实现不依赖 `grpc-services` 额外制品，避免离线依赖与版本对齐风险。

### 2.7 Spring / Spring Boot 方式启动服务端 + Spring Boot Demo

除 `WeaverServerMain` 原生命令行方式外，服务端支持普通 Spring 与 Spring Boot 两种嵌入启动方式；三种形态共用 `weaver-server-core` 运行时与同一套 `weaver.server.*` 配置键：

- **普通 Spring**：引入 `com.meepio.middleware:weaver-server-spring`（Spring Framework 5.3.x / 6.x，`spring-context` 为 provided），在配置类上 `@Import(WeaverServerConfiguration.class)` 即可：

```java
@Configuration
@Import(WeaverServerConfiguration.class)
public class AppConfig { }
```

  - `ServerPropertyBinder` 从 Spring `Environment` 绑定 `weaver.server.*`（支持 kebab-case/camelCase 键、逗号分隔与 `seeds[0]` 索引列表）；
  - 容器中存在 `RegistryConfig` Bean 时优先使用，否则使用 `RegistryConfig.defaults()`；存在 `Clock` Bean 时优先使用，否则使用系统时钟；
  - `WeaverServerConfiguration` 创建 `WeaverServerProperties`、`DiscoveryNodeServer` 与 `WeaverServerLifecycle`，容器刷新时按 `weaver.server.auto-startup` 启停；

- **Boot 2**：引入 `com.meepio.middleware:weaver-server-spring-boot-starter`（Java 8+，Boot 2.x）；
- **Boot 3**：引入 `com.meepio.middleware:weaver-server-spring-boot3-starter`（Java 17+，Boot 3.x）；
- 两者通过 `weaver.server.*` 配置创建并随 Spring 容器启停 `DiscoveryNodeServer`，配置项与命令行/配置文件一一对应：
  - `weaver.server.enabled`（默认 true，false 完全退出自动装配）、`auto-startup`（默认 true）；
  - `node-id`（必填）、`host`、`port`、`advertise-host`、`epoch`、`up-epoch`、`data-dir`、`seeds`；
  - `cp.enabled` / `cp.data-dir` / `cp.group-id` / `cp.peer-id` / `cp.peers`；
  - `admin.enabled` / `admin.host` / `admin.port` / `admin.tokens` / `admin.audit-file`；
- Boot starter 中 `RegistryConfig` / `DiscoveryNodeServer` / `WeaverServerLifecycle` 均支持 `@ConditionalOnMissingBean` 覆盖；普通 Spring 中可通过容器自定义 `RegistryConfig` / `Clock` Bean 覆盖默认值；
- 服务端生命周期 phase 低于 SDK 客户端，因此同一 Boot 应用可同时内嵌服务端与自动注册的业务客户端（先绑端口再建会话）。

**Spring Boot 2 Demo**：`weaver-demo-spring-boot` 模块提供同一进程内嵌 Server（gRPC `127.0.0.1:19090` + 管理 HTTP `127.0.0.1:19091`）并通过 SDK starter 自动注册 `demo-boot-service`（Web `127.0.0.1:18080`，`GET /hello`、`GET /view`）的完整示例；IDEA 中可直接运行共享配置 `WeaverSpringBootDemo`，说明见 `weaver-demo-spring-boot/README.md`。

**管理控制台模块**：`weaver-console` 独立维护管理控制台单页前端资源，由 `weaver-server-admin` 从 classpath 加载并在 `http://<admin-host>:<admin-port>/` 与 `/weaver/admin/console` 提供；当前推荐管理 HTTP 随 Discovery Node 同进程（独立端口/线程池、默认回环）运行，不单独拆管理后台进程；管理 API 需读取本节点 AP/CP/推送/集群运行时内存态，独立进程会引入跨节点聚合复杂度。多节点统一入口可通过反向代理转发到任一节点，或后续按需新增管理聚合网关。

## 3. 客户端 SDK 接入（普通 Java / Go / Spring / Spring Boot 2 / Spring Boot 3 已交付）

> 想先跑通最小闭环：执行 `bash weaver-demo/bin/run-all-demo.sh`（详见 `weaver-demo/README.md`），脚本会自动启动单节点服务端（gRPC `127.0.0.1:9090` + 管理 HTTP `127.0.0.1:9091`）、注册演示服务并订阅打印视图。

### 3.1 接入制品与当前状态

| 制品 | 目标环境 | 状态 | 说明 |
|---|---|---|---|
| `weaver-sdk` | 普通 Java（JDK 8+） | **已交付** | 会话、心跳、批量注册/注销与自动补注册、订阅、完整快照校验、内存缓存、断线重连、本地磁盘缓存 `SdkDiskSnapshot`（默认关闭） |
| `weaver-sdk-spring` | Spring Framework 5.3.x / 6.x（JDK 8+） | **已交付** | `discovery.*` 配置绑定、`WeaverClientConfiguration`、`SmartLifecycle` 自动启停与可选自动注册、`WeaverClientFactoryBean`、启动期版本校验 |
| `weaver-sdk-spring-boot-starter` | Spring Boot 2.x（JDK 8+，Java 8 字节码） | **已交付** | `spring.factories` 自动装配、`@ConditionalOnMissingBean`、可选 Actuator 健康指示、Boot 2 主版本守卫 |
| `weaver-sdk-spring-boot3-starter` | Spring Boot 3.x（JDK 17+，独立 target 17） | **已交付** | `AutoConfiguration.imports` 自动装配、独立包名 `sdk.spring.boot3.autoconfigure`、Boot 3 / JDK 17 校验 |
| `weaver-sdk-go` | Go 1.23+（独立 Go module） | **已交付基础版** | 会话/心跳/Resume/断线重连、批量注册/自动补注册/注销、订阅、完整快照分片重组与 SHA-256 校验、`need_snapshot` 回退拉取；当前明文 gRPC（无 TLS/DELTA/磁盘缓存/持久实例写） |

### 3.2 版本自动兼容原则

- 核心 `weaver-sdk` 不依赖 Spring，只用 JDK 8 API；
- Spring 适配 `weaver-sdk-spring` 对 `spring-context` 使用 `provided` 依赖，只调用 Spring 5.3 与 6.x 共有的稳定 API，不依赖 Spring Boot；
- Boot 2 与 Boot 3 starter 分层独立打包、独立包名（`sdk.spring.boot.autoconfigure` 与 `sdk.spring.boot3.autoconfigure`），避免类路径 FQCN 冲突；**同一应用只引入与自身 Boot 主版本匹配的一个 starter**；
- 启动阶段由 `WeaverCompatibility` 主动校验运行环境（JDK、Spring Framework、Spring Boot 主版本），版本不匹配抛出带当前版本与建议替换制品的 `IllegalStateException`，而非 `NoClassDefFoundError`；版本探测只用于校验与日志，不参与行为分支；
- 三种接入形态共享同一套 `discovery.*` 配置键与默认值，所有可调参数外部化。

### 3.3 普通 Java SDK 实现行为（`weaver-sdk`）

- **构造与启动**：`new WeaverClient(SdkOptions)` 只校验参数与装配运行时，不发起网络连接；`start()` 同步轮询 `endpoints`，建立 `OpenSession` 并完成 `Hello`（携带 `protocol_version` 与 `client_id`），全部节点失败抛出 `UNAVAILABLE`；
- **会话与心跳**：`openSession` 双向流作为会话载体；心跳周期取 `HelloAck.heartbeat_interval_ms`（服务端默认 5s），只发送本连接下跟踪的实例键，纯续租；心跳失败触发重连；
- **注册与补注册**：`register` / `deregister` 按服务端 `max_register_batch` 自动拆批并返回与入参同序的逐实例回执；只跟踪 `accepted=true` 的实例；心跳返回的缺失实例由 SDK 异步补注册，失败保留跟踪记录等待下次心跳或重连；
- **订阅**：`subscribe` 允许在 `start()` 之前调用；同一服务多监听器共享一条 `Subscribe` 流，重复注册同一监听器实例抛 `IllegalArgumentException`；无监听器时取消流；
- **推送与快照**：首帧与后续推送均按完整快照分片重组，校验同轮 `chunkCount` / `checksum` 一致性与整体 SHA-256 校验和后解析；`need_snapshot=true`、DELTA 帧、未知帧或分片损坏均触发异步完整快照补拉（single-flight + 指数退避）；
- **版本语义**：只接受严格更新的 `(apRev, cpRev)`，旧版本与重复版本丢弃；重连清空缓存并以新连接首帧快照为新基线，业务不得跨连接比较保存的版本；
- **断线重连**：指数退避轮询 `endpoints`，优先 `Resume`；`resumed=false` 按新建会话处理（不视为错误），成功后更新 `sessionId` 并重建全部订阅流，随即补发一次心跳触发缺失实例补注册；
- **关闭**：`close()` 先发送显式 `Close` 帧（服务端立即删除临时实例并生成 `CLIENT_CLOSE` 墓碑），再关闭订阅流与后台线程，幂等；关闭后业务操作抛 `IllegalStateException`，`getServiceView` 返回 `null`；
- **CP 持久实例**：`putPersistentInstance(PersistentInstanceRegistration[, idempotencyKey])` / `deletePersistentInstance(ServiceKey, host, port[, idempotencyKey])` 走 gRPC `DiscoveryService.CpWrite`，复用当前 OpenSession 连接并返回 `CpWriteAck`（`cpRev` / `resourceVersion`）；持久实例不进入心跳跟踪、不随会话关闭自动删除，需显式删除或由服务端探测/运维清理；服务端未启用 CP 时返回 `UNSUPPORTED`；
- **线程与回调**：`weaver-sdk-timer`（3 线程定时池）、`weaver-sdk-worker`（2 线程）、`weaver-sdk-callback`（单线程，串行投递业务监听器回调）；业务监听器中禁止调用同步 `fetchServiceSnapshot`；
- **本地磁盘缓存（`SdkDiskSnapshot`，默认关闭）**：
  - 开启落盘：配置 `SdkOptions.localSnapshotDir("/var/lib/weaver-sdk-cache")`；每收到通过校验的在线完整快照后，由专用单线程 `weaver-sdk-disk-cache` 异步原子写盘（临时文件 + fsync + rename，权限尽力 0600，文件名按服务内部键 SHA-256），不阻塞推送与回调线程；
  - 冷启动兜底：仅当显式配置 `allowStaleOnStartup(true)` 时，构造阶段加载有效缓存文件为 `stale` 视图（`source=DISK`）；`allowStaleOnStartup=true` 但未配置 `localSnapshotDir` 会直接抛 `IllegalArgumentException`；
  - **安全红线（务必阅读）**：`stale` 视图只用于控制面不可达时的降级路由兜底，**禁止参与服务端版本比较、禁止作为 DELTA 基线、禁止跨节点版本比较**；业务监听器与订阅推送永不接收 `stale` 视图；在线首帧快照到达后无条件覆盖 `stale` 条目；重连时只清理在线条目，保留冷启动 `stale` 直到首帧在线快照到达；
  - 安全与完整性：缓存文件只保存 `serviceKey`、`protocolVersion`、`apRev`、`cpRev`、`wroteAtMs`、`viewDigest` 与客户端可见 `ServiceView`，不保存 anchor、墓碑、健康 overlay 源信息、ACL 或凭据；魔数/格式版本/协议版本/校验和/文件名任一校验失败自动删除并忽略，不影响启动；
  - 容量控制：`maxCacheBytes`（默认 64MB）、`maxServices`（默认 256）、`cacheTtlMs`（默认 24h），按 `wroteAtMs` 做字节 LRU 与服务 TTL 淘汰；
  - 指标：`weaverClient.diskCacheStats()` 返回 `DiskSnapshotStats`（写入/加载/损坏删除/过期淘汰/字节或服务数淘汰/拒绝 stale 写入/stale 视图服务次数）；
  - 关闭：`close()` 时 writer 最多等待 1s 刷完 pending 写盘，超时 `shutdownNow()`，关闭后的提交静默忽略。

### 3.4 普通 Java 接入示例

```java
SdkOptions options = SdkOptions.builder()
        .addEndpoint("127.0.0.1:9090")
        .addEndpoint("127.0.0.1:9091")
        .clientId("order-service")
        .protocolVersion(1)
        .rpcTimeoutMs(5_000L)
        .reconnectInitialDelayMs(500L)
        .reconnectMaxDelayMs(5_000L)
        // 可选：本地磁盘缓存冷启动兜底。默认关闭，不配置目录即不落盘；
        // allowStaleOnStartup 必须显式开启才会加载 stale 视图。
        // .localSnapshotDir("/var/lib/weaver-sdk-cache")
        // .allowStaleOnStartup(true)
        .build();

WeaverClient client = new WeaverClient(options);

ServiceKey orders = ServiceKey.newBuilder()
        .setNamespace("default").setGroup("default").setServiceName("orders").build();

// 允许在 start 之前订阅，会话建立并收到首帧基线后开始回调。
SubscriptionHandle handle = client.subscribe(orders, snapshot -> {
    // 回调在 weaver-sdk-callback 单线程串行执行；禁止在此调用 fetchServiceSnapshot。
    snapshot.instances().forEach(instance -> {
        // 基于实例视图做本地负载均衡/路由
    });
});

client.start();

InstanceRegistration self = InstanceRegistration.newBuilder()
        .setServiceKey(orders)
        .setHost("10.0.0.1").setPort(8080).setCluster("default").setProtocol("http")
        .build();
List<InstanceAck> acks = client.register(Collections.singletonList(self));

// 读取本地缓存视图（可能为 null：尚未收到基线或刚重连清空）。
ServiceViewSnapshot current = client.getServiceView(orders);

// 诊断/主动补齐：阻塞拉取完整快照（不要在监听器回调线程中调用）。
ServiceViewSnapshot fetched = client.fetchServiceSnapshot(orders);

// 关闭：发送显式 Close 帧并释放资源，幂等。
handle.unsubscribe();
client.close();
```

`SdkOptions` 默认值：`clientId=weaver-sdk`、`protocolVersion=1`、`reconnectInitialDelayMs=500`、`reconnectMaxDelayMs=5000`、`rpcTimeoutMs=5000`、`retryInitialDelayMs=200`、`retryMaxDelayMs=5000`、`maxSnapshotChunks=4096`、`localSnapshotDir=null`（不开启磁盘缓存）、`maxCacheBytes=64MB`、`maxServices=256`、`cacheTtlMs=86400000`（24h）、`allowStaleOnStartup=false`；所有时间参数必须为正数且 `max >= initial`；`allowStaleOnStartup=true` 时必须同时配置 `localSnapshotDir`。

> **⚠️ 安全红线（`stale` 视图）**：磁盘缓存加载出的服务视图 `source=DISK`、`stale=true`，只能作为控制面不可达时的冷启动兜底。`stale` 视图**禁止**参与版本比较、**禁止**作为 DELTA 基线、**禁止**跨节点比较保存的版本；监听器与推送链路永不接收 `stale` 视图；一旦连上节点收到在线首帧快照，`stale` 会被无条件覆盖。默认关闭，业务必须显式配置 `allowStaleOnStartup(true)` 才允许使用。

### 3.5 Spring Framework 接入（非 Boot）

引入 `weaver-sdk-spring`（业务应用自行提供 `spring-context` 5.3.x 或 6.x）：

```xml
<dependency>
    <groupId>com.meepio.middleware</groupId>
    <artifactId>weaver-sdk-spring</artifactId>
    <version>0.3.0</version>
</dependency>
```

方式一：注解导入配置类。

```java
@Configuration
@Import(WeaverClientConfiguration.class)
public class AppConfig {
}
```

```properties
# Spring Environment（properties / yaml / 系统属性等均可）
discovery.enabled=true
discovery.auto-startup=true
discovery.endpoints=127.0.0.1:9090,127.0.0.1:9091
discovery.client-id=order-service
discovery.rpc-timeout=5s
discovery.reconnect-initial-delay=500ms
discovery.reconnect-max-delay=5s
discovery.retry-initial-delay=200ms
discovery.retry-max-delay=5s
# 可选自动注册
discovery.auto-register=true
discovery.instances[0].namespace=default
discovery.instances[0].cluster=default
discovery.instances[0].service-name=order-service
discovery.instances[0].host=10.0.0.1
discovery.instances[0].port=8080
discovery.instances[0].protocol=http
discovery.instances[0].metadata.env=prod
```

方式二：传统 XML / 注解声明 `WeaverClientFactoryBean`。

```xml
<bean id="discoveryProperties" class="com.meepio.middleware.weaver.sdk.spring.config.DiscoveryProperties">
    <property name="endpoints">
        <list><value>127.0.0.1:9090</value></list>
    </property>
    <property name="clientId" value="order-service"/>
</bean>
<bean id="weaverClient" class="com.meepio.middleware.weaver.sdk.spring.lifecycle.WeaverClientFactoryBean">
    <property name="properties" ref="discoveryProperties"/>
</bean>
```

说明：

- `WeaverClientConfiguration` 由 `@Conditional(DiscoveryEnabledCondition.class)` 控制，`discovery.enabled=false` 时整个配置类不生效（不创建任何 Weaver Bean）；
- `DiscoveryPropertyBinder` 支持 kebab-case 与 camelCase 键、`discovery.endpoints=a,b` 或 `discovery.endpoints[0]=...`、时长支持毫秒数字 / `ms|s|m|h|d` 后缀 / ISO-8601（如 `PT5S`）、`discovery.instances[i].metadata.<key>=<value>`；
- `WeaverClientLifecycle` 随容器启动/关闭自动调用 `client.start()` / `client.close()`；`discovery.auto-startup=false` 时不自动启动，业务可注入 `WeaverClientLifecycle` 并手工调用 `start()/stop()`；
- `WeaverClientFactoryBean` 只构造客户端、不主动启动，生命周期由业务自行控制；
- 若容器中存在 `ChannelFactory` Bean（例如测试注入 in-process 通道或自定义 TLS/代理），装配时优先使用它；
- `discovery.auto-register=true` 但未声明 `discovery.instances`、实例缺少 `service-name`/`host` 或端口越界时，构造阶段 fail-fast 抛出 `IllegalArgumentException`；自动注册回执存在拒绝项时，`start()` 会关闭客户端并抛出 `IllegalStateException`，避免「容器已启动但注册未生效」；
- 启动时校验 JDK ≥ 8 且 Spring Framework 主版本为 5 或 6，版本不满足会给出明确启动异常。

### 3.6 Spring Boot 2 / Spring Boot 3 接入

按应用使用的 Boot 主版本二选一引入 starter：

```xml
<!-- Spring Boot 2.x（JDK 8+） -->
<dependency>
    <groupId>com.meepio.middleware</groupId>
    <artifactId>weaver-sdk-spring-boot-starter</artifactId>
    <version>0.3.0</version>
</dependency>
```

```xml
<!-- Spring Boot 3.x（JDK 17+） -->
<dependency>
    <groupId>com.meepio.middleware</groupId>
    <artifactId>weaver-sdk-spring-boot3-starter</artifactId>
    <version>0.3.0</version>
</dependency>
```

应用配置（Boot 2 / Boot 3 配置键完全一致）：

```yaml
discovery:
  enabled: true                    # false 时整个自动装配退出
  auto-startup: true               # false 时创建客户端但不随容器启动，由业务手工启停
  endpoints:
    - 127.0.0.1:9090
    - 127.0.0.1:9091
  client-id: order-service
  protocol-version: 1
  reconnect-initial-delay: 500ms
  reconnect-max-delay: 5s
  rpc-timeout: 5s
  retry-initial-delay: 200ms
  retry-max-delay: 5s
  max-snapshot-chunks: 4096
  # 本地磁盘缓存（可选，默认关闭）
  local-snapshot-dir: /var/lib/weaver-sdk-cache
  max-cache-bytes: 67108864
  max-services: 256
  cache-ttl: 24h
  allow-stale-on-startup: false
  # 自动注册（可选，默认关闭）
  auto-register: true
  instances:
    - namespace: default
      cluster: default
      service-name: order-service
      host: 10.0.0.1
      port: 8080
      protocol: http
      zone: az-a
      region: cn-north
      version: v1
      metadata:
        env: prod
```

配置项与默认值：

| 配置键（前缀 `discovery`） | 默认值 | 说明 |
|---|---|---|
| `enabled` | `true` | `false` 时整个自动装配退出 |
| `auto-startup` | `true` | 是否随容器自动启动客户端 |
| `endpoints` | 无（必须配置至少一个） | 接入节点地址列表，顺序即轮询顺序 |
| `client-id` | `weaver-sdk` | 客户端标识 |
| `protocol-version` | `1` | 协议版本，随握手携带 |
| `reconnect-initial-delay` / `reconnect-max-delay` | `500ms` / `5s` | 断线重连指数退避区间 |
| `rpc-timeout` | `5s` | RPC / 握手超时 |
| `retry-initial-delay` / `retry-max-delay` | `200ms` / `5s` | 订阅 / 快照重试退避区间 |
| `max-snapshot-chunks` | `4096` | 单次完整快照最大分片数 |
| `local-snapshot-dir` | `null` | 本地磁盘缓存目录，不配置则不落盘 |
| `max-cache-bytes` / `max-services` / `cache-ttl` | `64MB` / `256` / `24h` | 磁盘缓存容量与淘汰参数 |
| `allow-stale-on-startup` | `false` | 是否允许冷启动加载 stale 磁盘视图；为 `true` 时必须配置 `local-snapshot-dir` |
| `auto-register` | `false` | 启动后是否自动注册 `instances` |
| `instances[]` | 空 | 自动注册实例声明（`namespace`/`group`/`service-name`/`host`/`port`/`cluster`（实例属性）/`protocol`/`zone`/`region`/`version`/`metadata`） |

装配行为：

- Boot 2 starter 通过 `META-INF/spring.factories` 注册，Boot 3 starter 通过 `META-INF/spring/org.springframework.boot.autoconfigure.AutoConfiguration.imports` 注册；两者配置条件、Bean 名与行为一致；
- 自动配置提供 `DiscoveryProperties`、`WeaverClient`、`WeaverClientLifecycle`，均带 `@ConditionalOnMissingBean`，业务可自行声明同类型 Bean 覆盖；
- 引入 `spring-boot-actuator`（可选）后自动注册健康指示器，Bean 名 `weaverDiscoveryHealthIndicator`：`client.isReady()`（OpenSession 已建立且未关闭）为 `UP`，否则 `DOWN`，详情包含 `ready`、`sessionId`、`lifecycleRunning`；未引入 Actuator 时不会加载该类；
- 启动时校验 Boot 主版本：**Boot 2 starter 用于 Boot 3 应用（或反过来）会直接抛出带「检测到的版本 + 应替换的 starter 制品名」的 `IllegalStateException`**；Boot 3 starter 额外要求 JDK ≥ 17；
- `discovery.auto-startup=false` 时仍会创建 `WeaverClient` Bean，但需业务注入后手工 `start()/close()`（或通过 `WeaverClientLifecycle` 控制）；
- 自动注册失败的处理、配置校验与普通 Spring 一致（构造期 fail-fast；注册被拒绝时关闭客户端并抛出异常）。

### 3.7 Go SDK 接入（`weaver-sdk-go`）

模块路径：`github.com/meepio-labs/weaver/weaver-sdk-go`（独立 Go module，Go 1.23+；不参与 Maven 构建）。当前实现临时实例接入主链路：

```go
opts := weaver.DefaultOptions("127.0.0.1:9090")
opts.ClientID = "orders-go-provider"
client, _ := weaver.NewClient(opts)
_ = client.Start()
defer client.Close()

ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
defer cancel()
_ = client.WaitReady(ctx)

key := &weaverv1.ServiceKey{Namespace: "default", Group: "default", ServiceName: "orders"}
acks, _ := client.Register(ctx, []*weaverv1.InstanceRegistration{{
    ServiceKey: key, Host: "10.0.0.1", Port: 8080, Cluster: "default",
    Metadata: map[string]string{"language": "go"},
}})
sub, _ := client.Subscribe(context.Background(), key)
defer sub.Close()
for snapshot := range sub.Updates() {
    // snapshot.APRev / snapshot.CPRev / snapshot.ViewDigest / snapshot.Instances()
    _ = acks
}
```

- **能力**：会话/心跳（按 `HelloAck` 周期）、订阅首帧完整快照与分片校验、`need_snapshot` 回退 `FetchServiceSnapshot`、断线指数退避重连、Resume token 轮换与 `resumed=false` 新建会话降级、重连后自动补注册/重新订阅；
- **示例**：`weaver-sdk-go/examples/provider`（注册并注销）与 `weaver-sdk-go/examples/consumer`（订阅并打印 metadata）；
- **测试**：`go test ./...`（含内存 fake gRPC 服务端测试）；真实 Java Server 集成测试一键执行 `bash weaver-sdk-go/scripts/run-integration.sh`（临时端口/临时数据目录）；
- **限制**：当前服务端明文 gRPC（Go SDK 使用 `insecure.NewCredentials()`，无 TLS/mTLS/数据面认证）；未实现 DELTA、本地磁盘缓存、持久实例写入与动态地址发现；
- **详细文档**：[weaver-sdk-go/README.md](../weaver-sdk-go/README.md)。

## 4. 当前可用的内部组件 API（A 部分）

以下代码对应当前仓库真实可编译的类，示例为服务端组件集成方式，不是最终面向业务的 SDK。

### 4.1 配置构建

```java
RegistryConfig config = RegistryConfig.builder()
        .heartbeatIntervalMs(5_000L)
        .sessionTtlMs(15_000L)
        .disconnectGraceMs(3_000L)
        .pushCoalesceWindowMs(200L)
        // 生产默认禁用 DELTA，应急也保持纯快照模式
        .disableDeltaPush(true)
        // 主动健康探测默认关闭；开启后按阈值防抖与指数退避执行 TCP/HTTP(S)/gRPC 探测（CP 服务策略可覆盖）
        .probeEnabled(false)
        .probeIntervalMs(5_000L)
        .probeTimeoutMs(1_000L)
        .probeFailureThreshold(3)
        .probeSuccessThreshold(2)
        .probeConcurrency(8)
        .build();
```

约束：所有时间/阈值/并发参数为正数；`sessionTtlMs` 必须 ≥ `disconnectGraceMs`；`probeBackoffMaxMs` 必须 ≥ `probeIntervalMs`；`probeJitterPercent` 取值 0..100；非法组合构造抛出 `IllegalArgumentException`。

### 4.2 构造 AP 状态机并完成单节点写路径

```java
// 时钟必须注入，生产用 SystemClock，测试用 ManualClock
Clock clock = SystemClock.INSTANCE;
// localEpoch 重启时必须单调变大，由上层持久化保证
ApEngine engine = new ApEngine("node-a", epoch, RegistryConfig.defaults(), clock, null);

SessionInfo session = engine.openSession();
HelloResult hello = engine.hello(null, null); // 新建：resumed=false；resume 失败同样返回新建

// 注册（支持批量，逐条结果，允许部分失败）
List<RegisterOutcome> outcomes = engine.register(session.sessionId(), registrations);

// 心跳：纯续租，不产生 seq / 事件 / 推送
engine.heartbeat(session.sessionId(), instanceKeys);

// 主动注销：条件删除 + 墓碑
engine.deregister(session.sessionId(), instanceKey);

// 断连与清理
engine.disconnectSession(session.sessionId());
int graceDeleted = engine.expireDisconnectGrace();
int ttlDeleted = engine.expireSessionTtl();
```

### 4.3 跨节点同步与快照（组件层）

```java
// 应用远端变更：内部按 (epoch, seq) 校验顺序；重复/过期丢弃
ApplyResult result = engine.applyRemoteChange(changeEvent);

// 新 epoch 通告后重置该来源状态
engine.resetSourceForNewEpoch(serviceKey, "node-b", newEpoch);

// 捕获内部快照（集群同步 / bootstrap 用，不下发 SDK）
InternalApSnapshot snapshot = engine.captureInternalSnapshot(serviceKey);

// 接收端按源端水位清理本地墓碑
engine.applyPrunedThroughSeq(serviceKey, "node-b", epoch, prunedThroughSeq);

// Gap 补齐 / 日志增量
OriginChangeLog.PullResult pull = engine.pullOrigin(serviceKey, fromExclusiveSeq, maxCount);
OriginChangeLog.PruneResult prune = engine.pruneOriginLog(serviceKey, nowMs);
```

Gap 判定与缓冲使用 `weaver-ap-sync` 的 `GapBuffer` / `SyncState`，拉取与调度由 `ApSyncCoordinator` 经 `ClusterServiceImpl` 的 `PullChanges` / `FetchInternalSnapshot` 完成，并由 `ClusterRuntime` 周期驱动。

### 4.4 成员裁决与 epoch 校验（组件层）

```java
// 静态合并：先比 (upEpoch, incarnation)，同代次 DEAD > SUSPECT > ALIVE
MemberRecord merged = MemberStateMerger.merge(localRecord, incomingRecord);
// DEAD 待驱逐期间收到更高代次 ALIVE 时返回 true，调用方据此取消驱逐任务
boolean cancelEviction = MemberStateMerger.cancelsScheduledEviction(localRecord, incomingRecord);

EpochRegistry epochs = new EpochRegistry();
// epoch 回退时 accepted()=false 且 code()=EPOCH_ROLLBACK，运维需换新 nodeId 加入
EpochRegistry.AnnounceDecision decision = epochs.announce("node-b", newEpoch);
```

### 4.5 客户端快照投影与合并（组件层）

```java
// 从内部快照投影出业务可见快照：过滤墓碑、投影健康、带 (apRev, cpRev)
ClientServiceSnapshot view = ClientSnapshotAssembler.assemble(internalSnapshot, cpRev);
// DirtyCoalescer 负责 200ms 合并窗口内的 dirty 折叠
```

### 4.6 gRPC 错误映射（组件层）

```java
// 业务错误 → gRPC Status（空描述不附加）
Status status = GrpcErrorMapper.toStatus(ErrorInfo.of(ErrorCode.SESSION_EXPIRED, "session expired"));
// 传输状态 / 错误码的双向映射
Status.Code grpcCode = GrpcErrorMapper.toGrpcCode(TransportStatus.UNAVAILABLE);
com.meepio.middleware.weaver.proto.ErrorCode protoCode = GrpcErrorMapper.toProto(ErrorCode.EPOCH_ROLLBACK);
ErrorCode back = GrpcErrorMapper.fromProto(protoCode);
```

### 4.7 gRPC 服务与可执行进程装配

`DiscoveryServiceImpl` 已覆盖客户端会话、订阅推送与快照拉取三条链路。推荐直接用 `weaver-server-core` 的组合根 `DiscoveryNodeServer` 完成装配，避免手工漏掉维护调度与停机顺序：

```java
// 1) 解析启动参数（也可直接构造不可变 ServerOptions）
ServerOptions options = ServerArgs.parse(
        new String[]{"--node-id", "node-a", "--port", "9090"},
        RegistryConfig.defaults(), SystemClock.INSTANCE.currentTimeMillis());

// 2) 组合根装配：AP 引擎、推送分发、维护调度、gRPC Server（生产用 Netty）
DiscoveryNodeServer server = new DiscoveryNodeServer(options);
server.start();            // 幂等；启动失败自动回滚后台线程与资源
int boundPort = server.port();
server.awaitTermination(); // 阻塞直到进程终止信号
// 停机：shutdown hook 或显式调用 server.stop()，内部按 gRPC → 推送/维护 → 线程池顺序收敛
```

若宿主需要自定义 `ServerBuilder`（测试、TLS、拦截器），包内提供 `startOn(ServerBuilder<?>)`；`DiscoveryNodeServer(ServerOptions, Clock)` 可注入手动时钟驱动宽限期/TTL 测试。

启用 CP 时，组合根会额外创建 `CpRuntime`：`server.cpRuntime().raftNode()` 用于诊断选主/应用状态，`server.cpRuntime().controlService()` 可直接以 Java API 执行 CP 写/读/服务目录（与 gRPC 控制面等价）。`CpWrite` 要求 `payload` 为对应操作载荷的**规范字节**（服务端会解码后重编码逐字节校验，非规范字节返回 `INVALID_ARGUMENT`），`operation` 为 `CpOperation` 名称（如 `PUT_NAMESPACE`、`REGISTER_PERSISTENT`），相同 `idempotencyKey` + 相同摘要重放返回首次完整结果。当前 CP 载荷公共编解码 API 与管理后台仍在收敛中，`CpWrite`/`CpRead` 主要供管理面骨架与内部联调使用。

会话帧与流行为（与 `SessionFrameHandler` / `PushStreamSession` 一致）：

- 未 `Hello` 的业务帧返回 `ErrorFrame INVALID_ARGUMENT` 并结束流；重复 `Hello` 同样拒绝并结束流；
- `Hello` 协议版本高于 `RegistryConfig.protocolVersion()` 返回 `UNSUPPORTED_VERSION`；
- `resume` 失败按统一语义新建会话，`resumed=false`、整体 `code=OK`，不返回 `SESSION_NOT_FOUND`；
- `Register` 支持批量部分失败；单帧超过 `maxRegisterBatch` 整帧拒绝但保留连接；
- `Deregister` 未找到或不归属返回 `accepted=false + INVALID_ARGUMENT`；
- `Heartbeat` 仅返回服务端已缺失的实例键，纯续租，不产生事件/推送；
- 显式 `Close` 立即删除并生成 `CLIENT_CLOSE` 墓碑；普通断流只进入宽限期；
- `Subscribe` 首帧始终是完整快照；后续推送为合并窗口后的完整快照；队列溢出发送 `need_snapshot=true` 通知帧；
- 客户端收到 `need_snapshot=true` 后调用 `FetchServiceSnapshot` 分片重组完整快照。

## 5. 错误码与重试策略

| 错误码 | 映射 | 可重试 | 客户端/调用方建议 |
|---|---|---|---|
| `OK` | OK | 否 | — |
| `INVALID_ARGUMENT` | INVALID_ARGUMENT | 否 | 修正请求参数 |
| `UNAUTHENTICATED` / `PERMISSION_DENIED` | UNAUTHENTICATED / PERMISSION_DENIED | 否 | 检查凭据与 ACL |
| `QUOTA_EXCEEDED` | RESOURCE_EXHAUSTED | 否 | 本地实例配额超限；注意这是接入节点本地限流，非全局精确配额 |
| `SESSION_NOT_FOUND` / `SESSION_EXPIRED` | NOT_FOUND | 否 | 重新 `Hello` 建立会话并重新注册；resume 失败路径不返回该错误，而是新建会话 + `resumed=false` |
| `UNSUPPORTED_VERSION` | UNIMPLEMENTED | 否 | 协议版本不兼容，升级客户端或降级请求 |
| `NOT_LEADER` / `LEADER_UNKNOWN` | ABORTED / UNAVAILABLE | 是 | 刷新 Leader 并重试 |
| `TIMEOUT` / `OVERLOADED` / `RATE_LIMITED` / `UNAVAILABLE` | DEADLINE_EXCEEDED / RESOURCE_EXHAUSTED / UNAVAILABLE | 是 | 指数退避 + 抖动重试 |
| `IDEMPOTENCY_CONFLICT` | ALREADY_EXISTS | 否 | 相同 `idempotencyKey` 内容不一致；检查键生成逻辑 |
| `UNSUPPORTED` | UNIMPLEMENTED | 否 | 能力不支持 |
| `INTERNAL` | INTERNAL | 否 | 服务端异常，告警排查 |
| `EPOCH_ROLLBACK` | FAILED_PRECONDITION | 否 | `dataDir` 丢失导致 epoch 变小；**不能重试**，必须换新 `nodeId` 加入集群 |

重试总原则：只对标记可重试的错误做带抖动的指数退避；`EPOCH_ROLLBACK`、`IDEMPOTENCY_CONFLICT` 属于需要人工或逻辑修正的错误。

## 6. 指标与告警口径

指标名常量见 `MetricNames`（禁止更名）：

`MetricsRegistry` 同时支持 Counter（单调累计）与 Gauge（瞬时值，管理面读取快照前由 `NodeMetricsCollector` 按需采样）；JSON `/metrics` 每条包含 `name/value/type`，`/metrics/prometheus` 按 `type` 输出对应 `# TYPE`（`counter`/`gauge`）。延迟类指标当前以 Counter 累计毫秒值呈现，P99 直方图与外部告警规则由监控链路完善。

| 指标 | 口径 | 告警建议 |
|---|---|---|
| `ap_convergence_latency_ms` | 源变更提交 → 对端视图追平 | P99 > 3s 告警 |
| `push_delivery_latency_ms` | 本节点 apRev 推进 → 客户端应用 | P99 > 500ms 告警（不含 MASS_CHURN/降级路径） |
| `ap_digest_mismatch_total` | 摘要不一致累计 | 持续上涨 → 同步链路丢事件 |
| `push_delta_fallback_snapshot_total` | DELTA 回退快照累计 | 持续高 → 增量链不稳定（DELTA 灰度期） |
| `cluster_sync_queue_full_drop_total` | 慢 peer 丢批次累计 | 持续高 → 网络/节点故障，不能只靠自动补齐掩盖 |
| `ap_change_log_trim_total` | 日志三阈值截断累计 | 频繁截断 → 评估日志预算或 gap 拉取行为 |
| `ap_change_log_node_budget_trim_total` | 节点总预算触发截断 | 一次即告警，关注热点/冷服务日志预算分配 |
| `ap_shard_queue_depth` / `ap_shard_busy_ratio` | 分片积压/繁忙度 | 持续高 → 单服务热点瓶颈，考虑业务拆分 serviceKey |
| `swim_incarnation_refute_total` | incarnation 反驳累计 | 突增 → 网络抖动假死 |
| `push_need_snapshot_total` | 推送帧 `needSnapshot=true` 累计 | 突增 → 推送队列/缓冲溢出或客户端慢消费 |
| `probe_assigned` | 本节点分配到（或接管）探测目标累计次数 | 结合目标数观察探测负载分布 |
| `probe_success_total` / `probe_failure_total` | 探测成功/失败累计次数 | 失败率持续升高 → 实例异常或探测网络问题 |
| `probe_latency` | 探测累计耗时（毫秒，当前 Counter 累计值） | 结合成功/失败次数评估探测耗时变化 |
| `probe_takeover_total` | 探测负责节点切换为本节点累计次数 | 频繁接管 → 成员视图抖动或节点不稳定 |
| `probe_duplicate_ignored_total` | 到期但仍在途被跳过累计次数 | 持续升高 → 探测耗时接近/超过探测间隔 |
| `health_flip_total` / `probe_stable_dropped_total` | 健康真实翻转次数 / 稳定态未产生事件次数 | 异常翻转突增 → 排查实例/网络抖动；稳定态为主属正常 |
| `ap_remote_apply_total` / `ap_convergence_latency_ms` | 远端实时变更应用次数 / 累计收敛延迟（毫秒） | 结合变更量观察平均/趋势；持续升高结合延迟直方图排查网络或分片热点 |
| `ap_change_log_trim_total` / `ap_tombstone_gc_total` | 源变更日志截断次数 / 墓碑水位 GC 清理条数 | 频繁截断 → 评估日志预算或 Gap 拉取行为 |
| `ap_gap_repair_total` / `ap_snapshot_sync_total` / `ap_sync_retry_total` | Gap 补齐完成 / 快照对齐安装 / 同步重试累计 | 快照对齐或重试突增 → 检查慢 peer、日志截断与网络抖动 |
| `ap_source_eviction_total` / `ap_source_recovered_total` | DEAD 源驱逐实例数 / 源恢复重对齐次数 | 非预期上涨 → 成员故障或网络分区 |
| `push_snapshot_total` / `push_delivery_latency_ms` / `push_need_snapshot_total` | 快照投递次数（按订阅者）/ 累计合并投递延迟（毫秒）/ need_snapshot 降级触发次数 | 延迟/降级突增 → 发版风暴、慢消费者或推送队列溢出 |
| `swim_suspect_total` / `swim_dead_total` / `swim_recover_total` / `swim_incarnation_refute_total` | SWIM 状态迁移与反驳累计 | SUSPECT/DEAD 非预期上涨 → 成员故障/探测参数过紧；反驳突增 → 网络抖动假死 |
| `ap_digest_check_total` / `ap_digest_mismatch_total` | 摘要校验次数 / 摘要不一致次数 | 不一致持续上涨 → 同步链路丢事件或 LWW/墓碑差异 |
| `ap_services`、`ap_sessions`、`push_subscriptions`、`push_subscribed_services`、`push_pending_services`、`ap_gap_buffer_depth`、`sync_flows`、`peer_pending_resync`、`swim_alive_members`、`swim_suspect_members`、`swim_dead_members` | Gauge：当前服务/会话/订阅/推送队列/成员/同步缓冲与待补拉数量 | 用于容量与健康趋势看板；结合告警阈值观察突增/持续偏高 |

MASS_CHURN 合并窗口、快照降级拉取单独统计，不共用正常推送 SLO 口径。

## 7. 运维管理后台（管理 HTTP API 后端 + 内置管理页面已交付；独立控制台前端可另行交付）

### 7.1 边界与启用方式

- **后端已交付**：`weaver-server-admin`（管理 HTTP 薄适配层）+ `weaver-server-core` 的 `server.wiring` 适配器与 `AdminPortsFactory`；管理接口前缀 `/weaver/admin/v1`，与 gRPC 数据面端口分离；
- **默认关闭、安全默认值**：`--admin-http` 默认 `false`；开启后默认仅监听 `127.0.0.1:9091`；未配置 `--admin-token` 时拒绝所有需鉴权请求；
- **探针接口**：`/weaver/admin/v1/healthz`（liveness，进程存活即 200）与 `/weaver/admin/v1/readyz`（readiness，全部启用组件就绪才 200，否则 503 `UNAVAILABLE` 并带检查明细）免鉴权、不占读限流额度，适合 K8s/LB 探针；
- **Prometheus 文本指标**：`/weaver/admin/v1/metrics/prometheus`（需 `VIEWER` 令牌）输出 `text/plain; version=0.0.4` 指标文本（HELP/TYPE/value），与 JSON `/metrics` 读取同一节点指标快照；Prometheus 抓取请配置 `authorization` Bearer 令牌；
- **审计持久化**：未配置 `--admin-audit-file` 时为有界内存审计；配置后追加写入 JSON Lines 文件（每条含操作人/角色/动作/目标/原因/确认/结果/错误码/requestId/耗时，不含明文令牌或请求体），请求线程非阻塞入队 + 独立 `weaver-admin-audit` 线程批量 flush+fsync，停机时排空队列；队列满丢弃最旧待写记录并计数；
- **独立资源**：管理 HTTP 使用独立线程池、限流（通用与写/维护动作分档）与内存审计；管理面异常或限流不会反向影响注册、心跳、订阅推送、同步与 Raft；
- **不持有状态、不直连存储**：管理 API 只通过 `AdminPorts` 读取 AP/CP 只读投影或转发 CP 控制面服务；不直连 AP 内存集合、不读 Raft 日志/快照目录、不维护第二份注册表副本；
- **内置管理页面**：管理 HTTP 后端在 `GET /`、`GET /index.html`、`GET /weaver/admin/console` 提供免鉴权的单页 HTML 管理控制台（无外部 CDN/构建依赖），可查看健康探针、服务目录、实例、会话、集群/同步、推送状态、指标、CP 读写与审计；页面本身不含任何凭据或数据，所有操作仍携带浏览器输入的 Bearer Token 调用 `/weaver/admin/v1/*` 并受后端鉴权、限流与审计保护。
- **独立控制台前端**：大型独立页面工程仍可按需独立交付，通过本管理 API（权限校验在后端，前端隐藏按钮不是安全边界）与只读指标源接入；不进入任何 SDK 制品，不嵌入数据面进程。

### 7.2 鉴权、角色与审计

- 鉴权方式：`Authorization: Bearer <token>`；令牌规格 `principalId:role:token` 通过 `--admin-token` 可重复配置；
- 角色：`VIEWER`（只读查询与审计查看）、`OPERATOR`（受控同步动作与 CP 写）、`ADMIN`（可访问全部路由，满足高危配置管理预留）；
- 写请求/受控动作必须携带操作原因（`reason`）与确认标志（`confirm`），审计记录包含 `requestId`、操作人、动作、目标、原因、确认、结果与耗时；
- 高危 CP 写（删除命名空间、修改配额/ACL）在前端需二次确认，后端仍统一执行鉴权、CP 幂等与 Raft Leader 二次校验；管理 API 不提供绕过 CP 的“强制删除 AP 实例”“直接编辑墓碑/epoch”入口；
- 安全红线：任何管理响应都不输出会话 `resumeToken`；合并视图不输出 `sourceNodeId/epoch/seq/sessionId/healthSourceNodeId/healthProbeEpoch/healthProbeSeq/墓碑` 等内部字段；内部调试视图显式带 `debugView=true` 与 `viewMode=INTERNAL_DEBUG`，`includeTombstones=true` 仅在 `view=internal` 时允许。

### 7.3 路由清单

| 方法与路径（前缀 `/weaver/admin/v1`） | 最低角色 | 说明 |
|---|---|---|
| `GET /services` | VIEWER | 服务目录分页；查询参数 `namespace`、`group`（可选过滤）、`prefix`、`page`、`pageSize`；合并 AP 与 CP 服务（按三元组 `namespace/group/serviceName` 对齐），稳定按 `namespace → group → serviceName` 排序 |
| `GET /services/{namespace}/{serviceName}` | VIEWER | 服务摘要（必填 `?group=` 指定逻辑分组）：`apRev`、`cpRev`、合并实例数、健康/不健康/未知计数、AP 墓碑数、来源节点数 |
| `GET /services/{namespace}/{serviceName}/instances` | VIEWER | 实例分页（必填 `?group=`；可选 `?cluster=` 按实例集群过滤）；`view` 默认 `merged`（等价 `CLIENT_MERGED`），`view=internal`/`debug` 进入内部调试视图；`includeTombstones=true` 仅允许内部调试视图 |
| `GET /services/{namespace}/{serviceName}/instances/{host}/{port}` | VIEWER | 单实例视图（必填 `?group=`）；合并视图可见仅 CP 存在的持久实例，内部调试视图只查 AP 账本且可返回墓碑 |
| `GET /sessions`、`GET /sessions/{sessionId}` | VIEWER | 会话列表分页/单会话详情；按 `sessionId` 排序；永不返回 `resumeToken` |
| `GET /push/status` | VIEWER | 订阅连接数、被订阅服务数、待推送服务数、会话总数 |
| `GET /cluster/overview`、`GET /cluster/members` | VIEWER | 单节点/集群概览与成员列表（含本节点，按 `nodeId` 排序）；未启用 CP 时 `raft` 为 `null`；SWIM 成员含 `ALIVE/SUSPECT/DEAD`、`upEpoch`、`incarnation`、`apEpoch` |
| `GET /sync/status`、`GET /sync/status/{sourceNodeId}/{namespace}/{serviceName}` | VIEWER | per-source 同步状态分页/单条查询（单条必填 `?group=`）：anchor 水位（`epoch/appliedSeq/prunedThroughSeq`）+ 协调器状态机（`syncState/bufferedEvents/retries/lastError`）；包含每个 AP 服务的本地 anchor 流（默认 `LIVE`） |
| `GET /metrics` | VIEWER | 节点级共享 `MetricsRegistry` 只读快照（按名称排序，含 `name/value/type`）：覆盖 CP、探测、AP、推送、SWIM、同步指标；读取前按需刷新 Gauge；未注册指标不出现，不创建/伪造指标 |
| `GET /metrics/prometheus` | VIEWER | Prometheus 文本曝光格式（`text/plain; version=0.0.4`），输出 `# HELP/# TYPE/<name> <value>`；指标名按 Prometheus 规则清洗；未启用指标端口时返回 `501 UNSUPPORTED` |
| `GET /healthz`、`GET /readyz` | 免鉴权 | 运维探针：`healthz` 始终反映进程存活；`readyz` 聚合已启用的 gRPC/CP/集群/探测组件状态，全部就绪返回 200，否则 503 `UNAVAILABLE`（附 `checks` 明细）；不落审计、不占读限流额度 |
| `GET /audit` | VIEWER | 最近审计记录按时间倒序查询，`limit` 受单页上限约束 |
| `GET /cp/read` | VIEWER | 通过 CP 控制面执行查询（`query` 必填，支持 `service/{ns}/{svc}/{group}`、`namespace/...`、`quota/...`、`acl`、`probe/{ns}/{svc}/{group}`；`consistency` 可选）；未启用 CP 返回 `501 UNSUPPORTED` |
| `POST /cp/write` | OPERATOR | 通过 CP 写路径执行操作（支持命名空间、持久实例、服务策略、ACL、配额、探测策略 `PUT_PROBE_POLICY`；幂等键、声明摘要与已认证主体保留；ACL/配额/命名空间为 ADMIN + `confirm=true` 高危操作）；未启用 CP 返回 `501 UNSUPPORTED` |
| `POST /sync/digest-check` | OPERATOR | 异步投递摘要校验任务（仅 nodeId 字典序较小方发起，`affectedPeers` 为实际受影响对端数）；未启用集群返回 `501 UNSUPPORTED` |
| `POST /sync/snapshot-sync` | OPERATOR | 异步登记整源快照对齐请求（`affectedPeers` 为成功登记的对端数）；未启用集群返回 `501 UNSUPPORTED` |

### 7.4 能力未启用与错误语义

- 未启用能力对应的端口保持 `null`，路由返回错误码 `UNSUPPORTED`（HTTP `501`）：CP 未启用时 `/cp/*` 不可用；单节点（无 `--seed`）时 `/sync/status*` 与受控同步动作不可用；
- 单节点模式 `/cluster/overview` 与 `/cluster/members` 始终可用：成员列表仅含本节点一条 `ALIVE` 记录，`clusterMode=false`，`raft=null`；
- 统一错误信封：`code/message/requestId/retryable/data`；参数非法（如非法 `view`、合并视图携带 `includeTombstones=true`、非法分页）返回 `400 INVALID_ARGUMENT`；未命中服务/实例/会话/同步流返回 `404 NOT_FOUND`；未认证 `401`、角色不足 `403`、限流 `429`（带 `Retry-After`）；未受理受控动作按 `OVERLOADED` 可重试返回；
- 探针与文本指标例外：`/healthz`、`/readyz` 在未就绪时返回 `503` + `UNAVAILABLE` 并保留 JSON 检查数据；`/metrics/prometheus` 成功时返回 `200` 原始文本而非 JSON 信封；
- 列表强制分页（默认页大小 50、单页上限 200），禁止一次拉全量；实例合并视图与内部调试视图必须分开展示，控制台需在内部视图上明确标注“调试视图”。

## 8. 接入前检查清单

- [ ] 已确认模块依赖方向，未新增跨层反向依赖；包名不含 `jd`
- [ ] 新配置项加入 `RegistryConfig` 并有默认值与校验，不散落魔法数字
- [ ] 时间逻辑全部走注入 `Clock` / `TickSource`，业务代码无 `System.currentTimeMillis()`
- [ ] 分片线程内无阻塞调用；快照捕获为 O(1) 引用
- [ ] 四类快照类型未混用；`InternalApSnapshot` 不直接下发 SDK
- [ ] 删除路径为条件删除（校验归属与事件版本）
- [ ] 健康状态变化只在翻转时产生事件，健康不进 Raft
- [ ] SWIM 合并规则、epoch 回退拒绝、resume 失败语义与基线一致
- [ ] 新增指标命名与 `MetricNames` 对齐，SLO 与降级指标分开
- [ ] 涉及协议变更：先更新 `registry-design.md`，再改 proto / 代码 / 本组文档
- [ ] 已补充对应单测（条件删除、epoch 回退、SWIM 反驳、LWW 冲突、Gap 补齐、快照对齐）

## 9. 当前不可用能力提示

以下能力在方案中已定义，但当前仓库**尚未实现**，请勿对外承诺或接入：

- 多进程真实集群联调与压测（集群协议与节点间调度已接线）；环境变量/配置中心动态配置接入尚未实现（当前已支持 `--config` Properties 文件 + 命令行覆盖）；
- 独立大型控制台前端页面工程（内置单页管理控制台与完整管理 HTTP API 已交付，可直接使用或在独立前端工程中复用 API）；CP 载荷公共 Java 编解码 API（管理 HTTP 的 `/cp/read`、`/cp/write` 已可用）；CP 核心链路（`CpWrite`/`CpRead`/`ListServices`、幂等表、投影缓存、读模式、合并视图）已实现并接入 `weaver-server --cp`；
- 客户端 SDK 的扩展能力：DELTA 增量应用、发版风暴客户端批量注册抖动；`weaver-sdk` 普通 Java 基础版（含本地磁盘缓存 `SdkDiskSnapshot`）与 Spring / Boot 2 / Boot 3 starter 已交付（见第 3 节）；
- MASS_CHURN 完整链路、DELTA 增量推送（当前已交付 CP 服务级探测策略管理/下发、全局与 per-service 探测调度以及 TCP/HTTP(S)/gRPC 健康协议探测）；
- 独立控制台前端与协议适配层（Nacos/Consul/xDS 只读投影）。
