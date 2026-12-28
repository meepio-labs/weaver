# Weaver · 经纬 注册中心架构设计文档

> **文档定位**：面向研发、架构评审、运维与新成员的系统级架构设计文档，覆盖设计目标、总体架构、模块划分、核心数据流与关键流程图。
> **权威关系**：协议语义、SLA 与冻结裁决以 [registry-design.md](../registry-design.md)（v1.2）为唯一权威；模块/包级实现细节见 [architecture.md](architecture.md)；全部 26 张流程图见 [flowcharts.md](flowcharts.md)；逐模块介绍见 [modules.md](modules.md)。

## 1. 建设目标与设计原则

### 1.1 系统定位

Weaver・经纬（Meepio 自研注册中心）面向多租户、大规模微服务场景，提供临时实例、持久实例、服务订阅推送、健康探测、策略/ACL/配额与运维管理能力。核心架构选择是 **AP / CP 严格分离**：

| 链路 | 定位 | 存储/共识 | 承载数据 |
|---|---|---|---|
| **AP 数据面** | 可用性优先（Availability） | 内存状态机 + 节点间最终一致同步（SWIM / `(epoch, seq)` / Gap / 快照对齐） | 临时实例、会话、健康 overlay、变更日志、推送视图 |
| **CP 控制面** | 一致性优先（Consistency） | JRaft 强一致复制 | 持久实例、服务策略、命名空间、ACL、配额、服务级探测策略 |
| **运维层** | 只读观测 + 受控动作 | 管理 HTTP 薄适配层（不持有状态） | 查询视图、同步动作、CP 读写转发、健康探针、指标、审计 |

### 1.2 设计原则与红线

1. **健康永不进 Raft/CP**：健康 overlay 独立保存在 AP 侧，按「实例键 + 探测来源节点」记录，不进 CP 模型、Raft 日志或 CP 快照；
2. **AP/CP 单向依赖**：`ap-push` / `ap-bridge` / `server-probe` 只读 CP 投影，禁止 CP 反向依赖 AP；
3. **四类快照隔离**：`InternalApSnapshot`、客户端 `ServiceView`/`ServiceSnapshotChunk`、`RaftStateMachineSnapshot`（CP 二进制快照）、`SdkDiskSnapshot` 类型与序列化结构严格分离；
4. **epoch 不可回退**：节点 epoch/upEpoch 持久化单调递增，回退拒绝（`EPOCH_ROLLBACK`），恢复需换新 `nodeId` 人工介入；
5. **SUSPECT 不驱逐**：SWIM `SUSPECT` 只怀疑不清理实例/anchor；只有 `DEAD` 宽限后经二次确认才触发 source 下线；`incarnation` 反驳不改变 AP epoch；
6. **条件删除**：所有删除/超时清理必须校验归属（sessionId/sourceNodeId）与事件版本，防止旧墓碑覆盖新注册；
7. **心跳零事件**：心跳只续租，不分配 seq、不推进 `apRev`、不广播、不推送；
8. **快照 O(1) 捕获**：分片内使用 `PersistentMap` 不可变视图引用，禁止在分片线程全量复制实例表；分片线程禁止阻塞 RPC/sleep/同步等 Future；
9. **有界与降级**：队列/缓冲均有界，溢出走明确降级（丢弃并标记补拉、`need_snapshot=true`、`OVERLOADED`/`RATE_LIMITED`），不阻塞本地写路径；
10. **文档先行 + 故障注入**：协议语义变更先更新 `registry-design.md` 与本文档，再改 proto/代码；关键边界需单测/混沌/压测验证。

### 1.3 对外语义承诺

- AP 跨 source 的并发更新**不保证「先写先赢」**，只保证最终收敛一致；业务若需要同一实例并发更新的互斥语义，应使用 CP 持久实例 + 版本号（CAS/expectedVersion），不依赖 AP LWW；
- 客户端推送以**完整快照为强制基线**；DELTA 能力默认关闭（`disableDeltaPush=true`），任何校验失败/链缺失/基线失配必须回退完整快照；
- 探测结果只写 AP 健康 overlay，不写 CP、不进 Raft；
- 管理面能力未启用时返回 `UNSUPPORTED`；会话视图永不输出 `resumeToken`；
- 当前节点地址发现采用静态 `seeds` / `cp.peers` / `discovery.endpoints`，动态地址发现（`EndpointProvider` / `SeedProvider`）见 [backlog.md](backlog.md)，**不引入强依赖的权威 address-server**。

---

## 2. 总体架构

### 2.1 系统上下文

```mermaid
flowchart LR
    APP["业务应用 + Weaver SDK"]
    OPS["运维/浏览器/脚本"]
    PROM["监控系统 Prometheus"]
    PROBE["被探测业务实例<br/>TCP / HTTP(S) / gRPC Health"]

    subgraph CLUSTER["Weaver Discovery Node 集群"]
        N1["Discovery Node A<br/>gRPC 数据面 + 管理 HTTP + 可选 CP Raft"]
        N2["Discovery Node B<br/>gRPC 数据面 + 管理 HTTP + 可选 CP Raft"]
        N3["Discovery Node C<br/>gRPC 数据面 + 管理 HTTP + 可选 CP Raft"]
        N1 <-- "SWIM / ClusterSync / Raft" --> N2
        N2 <-- "SWIM / ClusterSync / Raft" --> N3
        N1 <-- "SWIM / ClusterSync / Raft" --> N3
    end

    APP -- "OpenSession / Register / Heartbeat / Subscribe / FetchServiceSnapshot / CpRead / CpWrite" --> N1
    APP -.->|"故障切换"| N2
    OPS -- "管理 HTTP API + 内置控制台" --> N1
    PROM -- "GET /metrics/prometheus<br/>(Bearer Token)" --> N1
    N2 -- "主动健康探测" --> PROBE
```

### 2.2 逻辑分层架构

```mermaid
flowchart TB
    subgraph CLIENT["客户端接入层"]
        SDK["weaver-sdk"]
        SDKS["weaver-sdk-spring"]
        SDB2["weaver-sdk-spring-boot-starter"]
        SDB3["weaver-sdk-spring-boot3-starter"]
        SDKGO["weaver-sdk-go"]
    end

    subgraph ACCESS["服务端接入层"]
        GRPC["weaver-server-grpc<br/>DiscoveryService / ClusterService"]
        ADMIN["weaver-server-admin + weaver-console<br/>管理 HTTP + 内置控制台"]
    end

    subgraph RUNTIME["服务端运行时核心（weaver-server-core）"]
        DNS["DiscoveryNodeServer 组合根"]
        CR["ClusterRuntime<br/>SWIM / 同步 / 摘要调度"]
        CPRT["CpRuntime<br/>JRaft / 投影注入"]
        MS["MaintenanceScheduler<br/>宽限 / TTL 清理"]
        WIR["server.wiring<br/>AdminPorts 适配"]
        MET["NodeMetricsCollector"]
    end

    subgraph AP["AP 数据面（可用性优先）"]
        APC["ap-core<br/>ApEngine 状态机"]
        APS["ap-sync<br/>Gap / 快照对齐 / 摘要"]
        APM["ap-membership<br/>SWIM / EpochRegistry"]
        APP["ap-push<br/>视图投影 / 合并 / 分发"]
        BR["ap-bridge<br/>只读 CP 投影桥接"]
        PRB["server-probe<br/>主动健康探测"]
    end

    subgraph CP["CP 控制面（一致性优先）"]
        CPS["cp-service<br/>写/读/服务目录"]
        CPR["cp-raft<br/>确定性状态机 / 幂等 / 快照"]
        CPV["cp-view<br/>不可变投影 / 读一致性"]
        CPM["cp-model<br/>命令/策略/持久实例"]
    end

    subgraph BASE["基础支撑层"]
        PROTO["weaver-proto"]
        CM["weaver-common<br/>配置 / 错误码"]
        FC["weaver-foundation<br/>时钟/HLC/版本/持久 Map"]
        RT["weaver-runtime<br/>分片/队列/限流"]
        OB["weaver-observability<br/>指标"]
    end

    SDB2 --> SDKS
    SDB3 --> SDKS
    SDKGO --> GRPC
    SDKS --> SDK
    SDK --> GRPC
    GRPC --> DNS
    ADMIN --> DNS
    DNS --> CR
    DNS --> CPRT
    DNS --> MS
    DNS --> WIR
    DNS --> MET
    CR --> APS
    CR --> APM
    APS --> APC
    APP --> APC
    APP --> BR
    BR --> CPV
    PRB --> APC
    PRB --> CPV
    CPRT --> CPS
    CPS --> CPR
    CPR --> CPV
    CPV --> CPM
    APS --> PROTO
    GRPC --> PROTO
    APC --> FC
    CPS --> CM
    APC --> OB
    CPS --> RT
```

### 2.3 部署拓扑

```mermaid
flowchart LR
    subgraph APPZONE["业务应用区"]
        A1["应用实例 A<br/>SDK"]
        A2["应用实例 B<br/>SDK"]
    end

    subgraph REGISTRY["注册中心集群"]
        direction LR
        subgraph NA["Node A"]
            GA["gRPC :9090"]
            AA["Admin HTTP :9091"]
            RA["CP Raft :19092"]
            DA["dataDir<br/>epoch.state + CP log/snapshot"]
        end
        subgraph NB["Node B"]
            GB["gRPC :9090"]
            AB["Admin HTTP :9091"]
            RB["CP Raft :19092"]
            DB["dataDir"]
        end
        subgraph NC["Node C"]
            GC["gRPC :9090"]
            AC["Admin HTTP :9091"]
            RC["CP Raft :19092"]
            DC["dataDir"]
        end
        RA <-- "Raft 复制" --> RB
        RB <-- "Raft 复制" --> RC
        GA <-- "SWIM / ClusterSync" --> GB
        GB <-- "SWIM / ClusterSync" --> GC
    end

    A1 -- "HTTP/2 gRPC" --> GA
    A2 -- "HTTP/2 gRPC" --> GB
    A1 -.->|"失败切换"| GB
    OPS["运维浏览器/脚本"] -- "管理 HTTP（默认回环/运维网）" --> AA
    PROM["Prometheus"] -- "抓取指标" --> AA
```

> 管理 HTTP 默认关闭且仅监听回环 `127.0.0.1:9091`；生产建议网络隔离/反向代理统一入口。CP Raft 端口必须与 gRPC 端口分离。

### 2.4 三种服务端启动形态

三种形态共用 `weaver-server-core` 运行时与同一套 `weaver.server.*` 配置语义，差异仅在装配入口：

| 形态 | 制品 | 入口 | 说明 |
|---|---|---|---|
| 原生进程 | `weaver-server` | `WeaverServerMain` + `ServerArgs` / `ServerConfigFile` | 仅保留参数/配置文件解析与进程启停；runtime 自带 `slf4j-simple` |
| 普通 Spring | `weaver-server-spring` | `@Import(WeaverServerConfiguration.class)` | `ServerPropertyBinder` 绑定 `weaver.server.*`，可选注入 `RegistryConfig` / `Clock` |
| Spring Boot 2/3 | `weaver-server-spring-boot-starter` / `weaver-server-spring-boot3-starter` | `WeaverServerAutoConfiguration`（`spring.factories` / `AutoConfiguration.imports`） | 复用 `weaver-server-spring`，`@ConditionalOnMissingBean` 覆盖，Boot 主版本守卫 |

```mermaid
flowchart LR
    NATIVE["weaver-server<br/>WeaverServerMain"] --> OPTS["ServerOptions<br/>+ NodeEpochBootstrap"]
    PLAIN["weaver-server-spring<br/>WeaverServerConfiguration"] --> OPTS
    BOOT2["weaver-server-spring-boot-starter"] --> PLAIN
    BOOT3["weaver-server-spring-boot3-starter"] --> PLAIN
    OPTS --> CORE["weaver-server-core<br/>DiscoveryNodeServer"]
    CORE --> GRPC["gRPC Netty Server"]
    CORE --> CP["可选 CpRuntime / JRaft"]
    CORE --> ADM["可选 AdminHttpServer"]
    CORE --> PRB["可选 ProbeScheduler"]
    CORE --> SCH["MaintenanceScheduler"]
    CORE --> CLU["ClusterRuntime"]
```

---

## 3. 模块架构

### 3.1 模块依赖图

```mermaid
flowchart TD
    PROTO["weaver-proto"]
    FC["weaver-foundation"]
    CM["weaver-common"]
    RT["weaver-runtime"]
    OB["weaver-observability"]
    APM["weaver-ap-model"]
    APC["weaver-ap-core"]
    APS["weaver-ap-sync"]
    APMEM["weaver-ap-membership"]
    APPUSH["weaver-ap-push"]
    APB["weaver-ap-bridge"]
    CPM["weaver-cp-model"]
    CPV["weaver-cp-view"]
    CPR["weaver-cp-raft"]
    CPS["weaver-cp-service"]
    SG["weaver-server-grpc"]
    SA["weaver-server-admin"]
    SP["weaver-server-probe"]
    SC["weaver-server-core"]
    SV["weaver-server"]
    SS["weaver-server-spring"]
    SB2["weaver-server-spring-boot-starter"]
    SB3["weaver-server-spring-boot3-starter"]
    SDK["weaver-sdk"]
    SDKS["weaver-sdk-spring"]
    K2["weaver-sdk-spring-boot-starter"]
    K3["weaver-sdk-spring-boot3-starter"]
    SDKGO["weaver-sdk-go"]

    FC --> APM
    APM --> APC
    CM --> APC
    FC --> APC
    APC --> APS
    APM --> APS
    APC --> APPUSH
    APM --> APPUSH
    APB --> APPUSH
    FC --> APMEM
    CM --> APMEM
    CPM --> CPV
    FC --> CPV
    CPV --> CPR
    CPR --> CPS
    PROTO --> SG
    APC --> SG
    APS --> SG
    APMEM --> SG
    APPUSH --> SG
    CPS --> SG
    SG --> SC
    SA --> SC
    SP --> SC
    APS --> SC
    APMEM --> SC
    APPUSH --> SC
    CPS --> SC
    CPR --> SC
    SC --> SV
    SC --> SS
    SS --> SB2
    SS --> SB3
    PROTO --> SDK
    PROTO --> SDKGO
    FC --> SDK
    CM --> SDK
    SDK --> SDKS
    SDKS --> K2
    SDKS --> K3
```

### 3.2 模块职责分组

| 分组 | 模块 | 说明 |
|---|---|---|
| 协议/基础 | `weaver-proto`、`weaver-foundation`、`weaver-common`、`weaver-runtime`、`weaver-observability`、`weaver-testing` | 协议唯一来源、时钟/HLC/持久 Map、配置与错误码、分片执行/队列/限流、指标原语、测试夹具 |
| AP 数据面 | `weaver-ap-model`、`weaver-ap-core`、`weaver-ap-sync`、`weaver-ap-membership`、`weaver-ap-push`、`weaver-ap-bridge` | 临时实例状态机、同步、SWIM、推送投影与 AP/CP 只读桥接 |
| CP 控制面 | `weaver-cp-model`、`weaver-cp-view`、`weaver-cp-raft`、`weaver-cp-service` | 权威元数据模型、投影缓存、Raft 状态机、写/读/服务目录 |
| 服务端运行时/接入 | `weaver-server-core`、`weaver-server-grpc`、`weaver-server-admin`、`weaver-server-probe`、`weaver-console` | 组合根、gRPC 接入、管理 HTTP 与页面、主动探测 |
| 服务端启动形态 | `weaver-server`、`weaver-server-spring`、`weaver-server-spring-boot-starter`、`weaver-server-spring-boot3-starter` | 原生 / 普通 Spring / Boot 2 / Boot 3 |
| 客户端 SDK | `weaver-sdk`、`weaver-sdk-spring`、`weaver-sdk-spring-boot-starter`、`weaver-sdk-spring-boot3-starter`、`weaver-sdk-go` | Java 8+ SDK、Spring 集成、Boot 2/3 starter、Go 1.23+ 独立 module SDK |
| 演示 | `weaver-demo`、`weaver-demo-spring-boot` | 可运行示例工程 |

逐模块详细介绍见 [modules.md](modules.md)。

### 3.3 服务端组合根与启停流程

```mermaid
flowchart TD
    A["启动入口<br/>WeaverServerMain / WeaverServerConfiguration / Boot 自动装配"] --> B["解析并校验 ServerOptions<br/>+ NodeEpochBootstrap.resolve（dataDir 时推进 epoch.state）"]
    B --> C["构造 DiscoveryNodeServer（尚未启动）"]
    C --> D["start()：幂等；失败自动回滚已启动资源"]
    D --> D1["创建 ApEngine / SubscriptionRegistry / PushDispatcher"]
    D1 --> D2["可选 CpRuntime：启动 JRaft + 投影缓存注入推送"]
    D2 --> D3["启动 MaintenanceScheduler / ClusterRuntime（SWIM/同步/摘要）"]
    D3 --> D4["绑定 Netty gRPC Server（DiscoveryService/ClusterService）"]
    D4 --> D5["可选启动 AdminHttpServer（独立端口/线程池）"]
    D5 --> D6["可选启动 ProbeScheduler（默认关闭）"]
    D6 --> E["awaitTermination() / 容器保持运行"]
    E --> F["停止：先停接入/调度，再停推送/CP/AP，逆序释放"]
```

---

## 4. 核心领域模型

### 4.1 键、实例与版本

| 模型 | 作用域/组成 | 说明 |
|---|---|---|
| `ServiceKey` | namespace / group / serviceName | 分片与 `apRev` 作用域；namespace 用于租户/环境隔离，group 为必填逻辑分组/别名（默认分组也需显式传 `default`，空值拒绝）；cluster 已下沉为实例属性，不再参与服务键 |
| `InstanceKey` | `ServiceKey` + host + port 等实例标识 | 服务内实例唯一键 |
| `InstanceRegistration` | 注册请求体 | 实例级 `cluster`（必填）、元数据、协议/可用区/地域/版本等 |
| `InstanceRecord` | 权威记录 | 注册内容（含实例级 `cluster`）、归属（sourceNodeId/epoch/sessionId）、`EventVersion`、HLC、状态、墓碑标记与删除原因 |
| `EventVersion` | HLC + 来源节点 | 事件排序与跨源 LWW 裁决依据；同 HLC 按节点维度稳定 tie-break |
| `ChangeId` | `(epoch, seq)` | 仅状态迁移分配 seq；心跳不分配 seq；用于节点间同步顺序校验 |
| `SourceAnchor` | `(sourceNodeId, epoch, appliedChangeId)` | 每个 source 在每个服务上的进度锚点，也是内部快照的一部分 |
| `SessionInfo` | sessionId、resumeToken、sourceNodeId、epoch、状态、时间 | 临时实例生命周期载体；resume token 轮换、旧 token 立即失效 |

### 4.2 健康 overlay

- 健康状态独立于实例记录：`HealthKey = (InstanceKey, healthSourceNodeId)`，`HealthRecord` 携带 HLC 与探测来源；
- `HealthConvergence` 收敛多探测节点结果：HLC 最新优先，同 HLC 按来源节点 ID 字典序 tie-break；
- 探测节点 DEAD 或 epoch 变更后其 overlay 失效，随源快照对齐清理；
- 只有状态翻转才生成 `HEALTH_STATUS` 变更事件并推进 `apRev`；持续相同结果不占日志、不推送；
- 健康状态永不进入 CP/Raft，客户端视图中的健康始终由 AP overlay 决定。

### 4.3 变更流、日志裁剪与墓碑

- 变更日志 `OriginChangeLog` 按时间（5min）、字节（256MB/服务，主阈值）、条数（50w/服务）**先到先截断**，另有节点级总预算 4GB；
- 截断时同步清理该水位之前的墓碑，并通过 `prunedThroughSeq` 通知接收端清理本地墓碑，形成墓碑 GC 闭环；
- 同步窗口内依据 `(epoch, seq)` 校验顺序；不连续则进入 `GapBuffer` 缓冲并区间拉取，溢出或超窗升级为单源 `InternalApSnapshot`；
- 墓碑优先：同实例的删除/新注册按事件版本与归属条件裁决，旧归属删除不能覆盖新注册。

### 4.4 四类快照隔离

| 快照类型 | 所属模块 | 用途 | 下发范围 |
|---|---|---|---|
| `InternalApSnapshot` | `weaver-ap-model` | 节点间 bootstrap / Gap 升级 / 摘要对齐（含 anchor、墓碑、健康 overlay、裁剪水位） | **仅内部 RPC**，永不下发 SDK |
| 客户端快照（`ClientServiceSnapshot` / `ServiceView` / `ServiceSnapshotChunk`） | `weaver-ap-push` + `weaver-server-grpc` | 客户端订阅首帧/补拉与推送（过滤墓碑与内部元数据，含 AP+CP 合并视图与策略） | SDK / 客户端 |
| CP 状态机快照（`CpStateSnapshot` / `CpStateSnapshotCodec`，设计基线称 `RaftStateMachineSnapshot`） | `weaver-cp-raft` | JRaft 状态机持久化（当前 v3，独立二进制格式，服务键含必填 group，含身份/策略/幂等表） | 仅 Raft 存储/复制 |
| `SdkDiskSnapshot` | `weaver-sdk` | SDK 本地磁盘缓存（默认关闭，`allowStaleOnStartup` 显式开启） | 仅本地磁盘 |

**代码评审规则**：看到跨类型复用序列化结构（例如把 `InternalApSnapshot` 直接下发、把健康记录写入 CP 模型）直接打回。

---

## 5. 核心流程

> 以下为关键流程概览图；更完整的 26 张流程/状态/时序图见 [flowcharts.md](flowcharts.md)。

### 5.1 AP 实例注册 / 心跳 / 注销

```mermaid
sequenceDiagram
    autonumber
    participant SDK as 客户端 SDK
    participant G as DiscoveryService<br/>(server-grpc)
    participant F as SessionFrameHandler
    participant E as ApEngine（分片串行）
    participant L as ServiceChangeListener<br/>(PushDispatcher)
    participant S as ClusterSyncSender

    SDK->>G: OpenSession / Hello
    G->>E: openSession / hello（resume 时轮换 token）
    E-->>SDK: sessionId + resumeToken + 能力/TTL/宽限

    SDK->>G: Register（批量实例）
    G->>G: 数据面策略守卫（命名空间/配额）
    G->>E: register(sessionId, registrations)
    E->>E: 校验 ACTIVE、幂等判断、分配 eventVersion/seq、推进 apRev
    E-->>L: 状态变化通知（仅 apRev 推进时标脏）
    E-->>S: 变更事件（(epoch, seq)）
    E-->>G: 逐条 RegisterOutcome（部分成功）
    G-->>SDK: RegisterAck（逐实例结果）

    loop 每 5s 批量心跳
        SDK->>G: Heartbeat(keys)
        G->>E: heartbeat(sessionId, keys)
        E-->>G: 仅刷新续租时间（不分配 seq / 不推送）
        G-->>SDK: HeartbeatAck
    end

    SDK->>G: Deregister / Close
    G->>E: deregister / closeSession（校验归属 + 事件版本）
    E->>E: 写墓碑 + 生成 DEREGISTER 事件
    E-->>G: 结果
    G-->>SDK: DeregisterAck
```

**写路径要点**：

- 批量注册逐条返回结果，允许部分失败，不回滚整批；
- 内容相同的重注册幂等，不分配新 seq、不推进 `apRev`；
- `disconnectSession` 标记宽限（默认 3s），`expireDisconnectGrace` 到期条件删除并生成墓碑；
- `expireSessionTtl` 兜底扫描使用扫描时刻的新 HLC 判定，避免心跳后元数据更新导致实例泄漏；
- 分片线程内不做阻塞 RPC/等待；推送与同步均为异步/有界队列。

### 5.2 跨节点同步与 Gap 补齐

```mermaid
sequenceDiagram
    autonumber
    participant A as Node A（source）
    participant B as Node B（receiver）
    participant G as GapBuffer

    A->>B: ClusterSync 推送变更 (epoch, seq=n)
    B->>B: ApSyncCoordinator 校验 (epoch, seq)
    alt seq == applied + 1
        B->>B: 应用变更，推进 anchor 与 apRev
        B-->>A: SyncAck
    else seq > applied + 1（出现缺口）
        B->>G: 打开有界缓冲（默认 1000），实时事件先入缓冲
        B->>A: PullChanges(fromExclusive=applied, maxCount)
        A-->>B: 缺失区间变更事件
        B->>B: 按序应用后回放 GapBuffer
        B-->>A: SyncAck
    else 区间已超窗/缓冲溢出
        B->>A: FetchInternalSnapshot(service, source, anchor)
        A-->>B: 分片 InternalApSnapshot
        B->>B: 安装快照对齐 anchor，回放缓冲，清理墓碑至 prunedThroughSeq
    end
```

- 未知 source/epoch（新节点或新 epoch）先进入 `SNAPSHOT_SYNCING` 并缓冲实时事件，安装快照后回放；
- `ServiceDigestRepairer` 每 30s 按服务摘要校验，不一致且本地不领先时拉取快照对齐（`SKIPPED_LOCAL_AHEAD` 保护、单服务 single-flight）；
- 慢 peer 队列满时丢弃当前批次并标记待补拉，**绝不阻塞本地写**。

### 5.3 SWIM 成员管理与 epoch

```mermaid
stateDiagram-v2
    [*] --> ALIVE: 启动加入（seed 引导）
    ALIVE --> SUSPECT: 直接探测 + 间接探测(K=2) 均失败<br/>并 Gossip 怀疑证据
    SUSPECT --> ALIVE: 收到更高 incarnation 的 ALIVE（反驳）
    SUSPECT --> DEAD: SUSPECT 持续满 3s 且未被反驳<br/>标记 DEAD 并 Gossip（谣言窗口 6s）
    DEAD --> ALIVE: 更高 (upEpoch, incarnation) ALIVE<br/>取消待执行驱逐 / 重新加入
    DEAD --> EVICTED: 宽限期后二次确认仍 DEAD<br/>触发 source 下线驱逐
    EVICTED --> ALIVE: 新进程递增 upEpoch 重新加入
```

- 合并规则：先 `upEpoch`、再 `incarnation`，大者胜出；同代次严重度 `DEAD > SUSPECT > ALIVE`；
- 反驳只递增 `incarnation`，不改变 AP epoch、不触发实例清理/快照对齐；
- 进程重启递增 `upEpoch`；新节点必须通过 `AnnounceEpoch` 通告更高 epoch，旧 epoch 回退被拒绝（`EPOCH_ROLLBACK`）；
- `SUSPECT` 不驱逐；DEAD 宽限到期由 `ClusterRuntime` 二次确认成员仍为 DEAD 后才调用 `engine.evictSource`。

### 5.4 CP 控制面写路径

```mermaid
flowchart TD
    A["gRPC CpWrite / 管理 HTTP POST /cp/write"] --> B["CpControlService（DefaultCpControlService）"]
    B --> C["CpWriteService：解析载荷 / 规范化 / 请求哈希"]
    C --> D["构造 CpCommand（幂等键 + proposedAtMs）"]
    D --> E["JraftCpRaftNode.propose：Raft 日志复制"]
    E --> F{"多数派提交？"}
    F -- "否" --> X["返回失败/超时（客户端可重试同一幂等键）"]
    F -- "是" --> G["CpRaftStateMachine.apply（确定性）"]
    G --> H["幂等表检查：重复键直接返回首次结果"]
    H --> I["策略校验：ACL（拒绝优先）/ 命名空间启停 / 配额"]
    I --> J["应用命令：持久实例 / 策略 / ACL / 配额 / 命名空间 / 探测策略"]
    J --> K["原子替换 CpProjectionCache：推进受影响服务 cpRev"]
    K --> L["通知 CpViewListener → PushDispatcher 仅对受影响订阅服务标脏"]
    K --> M["返回 CpWriteResult"]
```

**约束**：

- 状态机内不得读取本地时钟/随机数/环境；幂等 GC 使用日志内 `proposedAtMs`；
- 幂等响应体上限 64KB + 两级校验，防止快照/日志膨胀；
- 高危操作需 Leader 二次校验；健康状态不进入 CP/Raft；
- `PUT_PROBE_POLICY` 受 ACL `ADMIN` 与命名空间启停保护，但不推进服务 `cpRev`、不触发客户端推送。

### 5.5 CP 读路径与一致性

```mermaid
flowchart LR
    A["gRPC CpRead / 管理 HTTP GET /cp/read"] --> B["CpReadService：解析查询<br/>service/namespace/quota/acl/probe"]
    B --> C{"一致性等级"}
    C -- "READ_INDEX（默认）" --> D["获取 readIndex → 确认领导权 → 等待本地 apply 追平"]
    C -- "LEASE_READ（可选）" --> E{"租约有效且时钟漂移有界？"}
    E -- "是" --> F["本地读"]
    E -- "否/不确定" --> D
    C -- "LOCAL_CACHE_READ（显式 opt-in）" --> F
    D --> G["读取不可变 CpProjectionView"]
    F --> G
    G --> H["确定性载荷编码 → 返回结果"]
```

- 默认 `READ_INDEX` 强一致读；`LEASE_READ` 可选且租约失效自动降级 `ReadIndex`；`LOCAL_CACHE_READ` 必须显式开启；
- 管理 HTTP 的 CP 读走同一 `CpControlService`（或本地投影视图，按接口配置）；
- 未配置 CP 时，gRPC `CpWrite`/`CpRead`/`ListServices` 返回 `UNIMPLEMENTED`。

### 5.6 推送与订阅快照

```mermaid
flowchart TD
    A["ApEngine 状态变化<br/>（注册/注销/健康翻转/远端应用/epoch reset）"] --> B["PushDispatcher<br/>判断 apRev 是否实际推进"]
    C["CP 状态机 apply<br/>（仅受影响服务）"] --> B
    B --> D["DirtyCoalescer 合并窗口（默认 200ms）"]
    D --> E["ClientSnapshotAssembler<br/>过滤墓碑/内部元数据 + AP/CP 合并 + 策略"]
    E --> F["ClientServiceSnapshot<br/>(ViewVersion apRev/cpRev + viewDigest)"]
    F --> G["SubscriptionRegistry<br/>按服务取订阅者，过滤无变化版本"]
    G --> H["PushStreamSession<br/>每流有界队列 + 单流串行发送"]
    H --> I["SDK 接收 SnapshotFrame<br/>分片重组 + 校验"]
    H -- "队列溢出" --> J["清空积压，发送 need_snapshot=true"]
    J --> K["SDK 发起 FetchServiceSnapshot（single-flight）"]
    K --> L["服务端按 snapshotChunkBytes 分片返回"]
    L --> I
```

**AP+CP 合并规则**：

- 按端点 `host:port` 匹配 AP 存活实例与 CP 持久实例；同端点只输出一条（`durability=PERSISTENT`、`ephemeralAlive=true`），CP 元数据优先、AP 独有元数据保留；
- 仅 CP 存在的持久实例仍输出（`ephemeralAlive=false`）；健康状态始终由 AP overlay 收敛；
- 客户端无需单独订阅 CP 数据，CP 策略/持久实例通过合并快照下发；`viewDigest` 同时纳入策略与实例字段；
- 首帧始终完整快照：`Subscribe` 先注册订阅者再抓取基线，避免抓取窗口更新丢失。

### 5.7 健康 overlay 与主动探测

```mermaid
flowchart TD
    A["ProbeScheduler 周期扫描"] --> B["仅选择 ALIVE 实例目标"]
    B --> C["RendezvousHash 指派负责节点"]
    C --> D["解析策略：CP ServiceProbePolicy 覆盖<br/>或全局默认 + 实例元数据"]
    D --> E{"服务级 enabled?"}
    E -- "false" --> Z["跳过探测，保持最后状态"]
    E -- "true/未配置" --> F["独立线程池执行探测<br/>TCP / HTTP(S) / gRPC Health"]
    F --> G["成功/失败阈值防抖<br/>失败指数退避 + 抖动"]
    G --> H["调用 ApEngine.probeHealth<br/>写入本探测节点健康 overlay"]
    H --> I{"状态翻转？"}
    I -- "否" --> Z
    I -- "是" --> J["生成 HEALTH_STATUS 事件<br/>推进 apRev → 推送/同步"]
```

- 探测结果只写 AP overlay，**不写 CP、不进 Raft**；
- 接管保持最后已知状态；无 ALIVE 节点不误摘；删除竞态丢弃探测结果；
- 探测指标 `probe_*` / `health_flip_total` 单独暴露；服务级策略通过 CP `PUT_PROBE_POLICY` 管理，快照 v4 持久化。

### 5.8 SDK 生命周期与故障切换

```mermaid
stateDiagram-v2
    [*] --> DISCONNECTED
    DISCONNECTED --> CONNECTING: start() 选择 endpoint
    CONNECTING --> READY: TCP/HTTP2 连接 + OpenSession Hello<br/>获取 sessionId/resumeToken/能力
    CONNECTING --> RECONNECTING: 连接失败
    READY --> READY: 注册/心跳/订阅/视图更新
    READY --> RECONNECTING: 连接断开 / 心跳超时
    RECONNECTING --> READY: 短时同节点 Resume 成功<br/>（轮换 token，resumed=true）
    RECONNECTING --> NEW_SESSION: Resume 失败<br/>（resumed=false, OK）或切换节点
    NEW_SESSION --> READY: 新建会话 + 重新注册全部托管实例<br/>+ 重新订阅全部服务 + 丢弃旧版本二元组
    RECONNECTING --> RECONNECTING: 指数退避 + full jitter<br/>切换下一个 endpoint
    READY --> CLOSED: close() 优雅下线/断连清理
    CLOSED --> [*]
```

- 客户端只使用静态 `discovery.endpoints` 作为地址来源（动态发现待办见 [backlog.md](backlog.md)）；Go SDK（`weaver-sdk-go`）遵循同一套会话/心跳/重连/Resume/快照校验/版本过滤语义；
- 首帧/推送完整快照校验 `chunkCount`/`checksum`/SHA-256；`need_snapshot=true`、DELTA 帧（默认关闭）、未知帧或分片损坏均触发异步补拉（single-flight + 退避）；
- 本地磁盘缓存 `SdkDiskSnapshot` 默认关闭；`allowStaleOnStartup=true` 时 stale 视图仅 `getServiceView` 可见，不进监听器、不参与版本比较。

### 5.9 管理后台请求链路

```mermaid
flowchart LR
    A["浏览器（内置控制台）<br/>或 curl/脚本"] --> B["AdminHttpServer<br/>(JDK HttpServer, 独立线程池)"]
    B --> C["AdminDispatcher<br/>鉴权（Bearer Token/角色）<br/>限流（令牌桶）<br/>审计记录（内存/JSONL 文件）"]
    C --> D{"路由类型"}
    D -- "页面/探针" --> E["AdminConsolePage / healthz / readyz<br/>免鉴权"]
    D -- "只读查询" --> F["AdminQueryHandlers<br/>服务/实例/会话/推送/集群/同步/指标/审计"]
    D -- "受控动作" --> G["AdminSyncHandlers<br/>摘要校验/快照对齐"]
    D -- "CP 读写" --> H["AdminCpHandlers<br/>/cp/read /cp/write"]
    F --> I["AdminPorts 适配器<br/>(server.wiring 注入)"]
    G --> I
    H --> I
    I --> J["ApEngine / CpControlService / CpViewReader<br/>PushDispatcher / ClusterRuntime / NodeMetricsCollector"]
    J --> K["JSON 响应 / 统一错误码映射"]
```

- 管理面不持有 AP/CP 状态，只通过 `AdminPorts` 端口读取或转发；能力未启用时端口为 null，返回 `UNSUPPORTED`；
- 合并视图与内部调试视图分离，会话视图永不输出 `resumeToken`；
- 路由前缀 `/weaver/admin/v1`；`/metrics/prometheus` 输出 Prometheus 文本（需 `VIEWER` 令牌）；
- 管理 HTTP 与 gRPC 数据面端口/线程池隔离，管理面异常或限流不影响数据面。

---

## 6. 一致性与容错设计

### 6.1 一致性边界

| 场景 | 机制 | 一致性/收敛 |
|---|---|---|
| 单节点临时实例写 | `ServiceKey` 分片串行 + 条件写 | 单节点线性一致（分片内串行） |
| 跨节点 AP 复制 | `(epoch, seq)` 顺序校验 + Gap 补齐 + 摘要对齐 | 最终一致；按 per-source 顺序应用 |
| 跨 source 同实例冲突 | HLC LWW + 节点 tie-break + 墓碑优先 | 最终收敛，不保证先写先赢；冲突超阈值写审计日志 |
| 持久实例/策略/ACL/配额 | JRaft 多数派提交 + 确定性状态机 | 线性一致（写）；读按 `READ_INDEX`/`LEASE_READ`/`LOCAL_CACHE_READ` |
| 健康状态 | AP overlay + 阈值防抖 + 多探测节点收敛 | 最终收敛；不进 CP/Raft |
| 客户端视图 | 推送合并窗口 + 完整快照基线 + 版本过滤 | 单连接按版本单调应用；乱序丢弃；缺帧补拉 |

### 6.2 LWW 与冲突审计

- 时钟偏移采样：Gossip/心跳携带本地 HLC 物理时间，对多个对等样本取中位数作为 `hlc_clock_offset_ms`，仅用于告警与冲突审计；
- 跨 source 同 `instanceKey` 冲突且偏移超阈值时：主视图仍按 LWW 收敛，但额外记录双版本冲突审计日志（被覆盖与胜出事件的 `eventVersion`/`sourceNodeId`/`payload`）；
- 冲突审计只读、不进 Raft、按审计策略保留。

### 6.3 墓碑与日志 GC

- 墓碑参与同步与内部快照，保证新节点/长期离线节点 bootstrap 不复活旧数据；
- 日志截断水位 `prunedThroughSeq` 驱动接收端墓碑清理；
- 接收端必须依据条件删除（归属 + 事件版本）避免旧墓碑覆盖新注册。

### 6.4 epoch 与节点恢复

- 节点 `epoch`/`upEpoch` 持久化在 `<dataDir>/epoch.state`（原子写 + fsync + rename），与 `nodeId` 绑定；
- 重启自动严格递增（时钟回拨不回退）；显式回退拒绝（`EPOCH_ROLLBACK`）；
- `dataDir` 丢失导致 epoch 变小会被集群拒绝，恢复方式是**换新 `nodeId`** 重新加入（运维手册/监控需明确 `EPOCH_ROLLBACK` 不是简单重试可修复）；
- CP Raft 成员变更保持显式配置，不依赖地址服务自动发现。

### 6.5 故障场景矩阵

| 故障 | 检测/处理 | 数据影响 | 恢复 |
|---|---|---|---|
| 客户端断连 | 会话宽限（默认 3s），到期条件删除 + 墓碑 | 临时实例下线；持久实例保留在 CP | 宽限内 resume 成功撤销；否则新会话重注册 |
| 客户端进程崩溃 | 心跳停止 → TTL 兜底（默认 15s）扫描清理 | 临时实例被条件删除 | 重新启动注册 |
| 节点宕机/重启 | SWIM `DEAD` → 宽限后二次确认 → `evictSource`；新 epoch 通告 | 该 source 临时实例被驱逐；旧数据作废 | 新 epoch bootstrap 快照对齐；客户端 failover 重注册 |
| 网络分区 | AP 仍可本地写；SWIM SUSPECT/DEAD；CP 少数派不可写 | AP 最终收敛（LWW）；CP 保持安全不脑裂 | 分区恢复后 Gap/摘要对齐；CP 重新选主 |
| 同步队列满/慢 peer | 丢弃该 peer 当前批次并标记待补拉 | 不阻塞本地写；对端延迟收敛 | Gap/快照对齐自动追平 |
| 日志截断超窗 | `pullOrigin` 返回需全量快照 | 增量不可用 | 拉取 `InternalApSnapshot` 对齐 |
| 探测节点 DEAD | overlay 失效，随源快照清理 | 健康收敛到剩余探测节点 | 重新指派探测负责人，接管保持最后状态 |
| 管理面过载 | 独立线程池 + 令牌桶限流 | 数据面不受影响 | 降级/重试 |

---

## 7. 可观测性、安全与运维

### 7.1 指标

- Counter：AP（远端应用/收敛延迟/日志截断/墓碑 GC）、推送（快照投递/延迟/needSnapshot）、SWIM（SUSPECT/DEAD/恢复/反驳）、同步（摘要校验/不一致/Gap/快照对齐/重试/慢 peer 丢弃）、CP、探测（`probe_*`/`health_flip_total`）；
- Gauge（管理面读取前按需采样）：`ap_services`、`ap_sessions`、`push_subscriptions`、`push_subscribed_services`、`push_pending_services`、`ap_gap_buffer_depth`、`sync_flows`、`peer_pending_resync`、`swim_alive_members`、`swim_suspect_members`、`swim_dead_members`；
- 正常 SLO 与降级路径（`MASS_CHURN`、快照拉取）分开统计；
- 暴露：`GET /weaver/admin/v1/metrics`（JSON）与 `/metrics/prometheus`（Prometheus 文本，需 `VIEWER` 令牌）。

### 7.2 管理面安全

- 默认关闭管理 HTTP；开启后默认仅回环 `127.0.0.1:9091`，禁止直接暴露公网；
- 静态 Bearer Token（`principalId:role:token`），角色 `VIEWER` / `OPERATOR` / `ADMIN`；未配置令牌时拒绝所有需鉴权请求；
- 独立线程池 + 令牌桶限流（通用与写/维护分档）；
- 审计：有界内存或异步 JSON Lines 文件（flush+fsync，停机排空），不记录明文令牌或请求体；
- 控制台页面不含任何凭据；所有操作仍需 Token 调用 `/weaver/admin/v1/*`，权限校验在后端；
- `healthz`/`readyz` 免鉴权、不占读限流额度；Prometheus 抓取需 Bearer Token。

### 7.3 配置与运维

- 所有可调参数集中在 `weaver-common` 的 `RegistryConfig`（8 个分段）；配置优先级：命令行 > `--config` 文件 > 默认值；
- 启动形态配置键：原生 `--key` / `--config`，普通 Spring 与 Boot 共用 `weaver.server.*`，SDK 使用 `discovery.*`；
- 生产建议：配置 `--data-dir`（epoch 持久化与 CP 数据目录分离）、开启 CP 时 3/5 成员组并配置全部 `--cp-peer`、管理面仅回环/运维网、令牌最小权限、审计文件落持久盘；
- 监控告警：`EPOCH_ROLLBACK`、SWIM 成员异常、同步摘要不一致/慢 peer 丢弃、日志截断、推送队列溢出、探测翻转、管理面限流；
- 后续待办（详见 [backlog.md](backlog.md)）：地址发现去静态化（`EndpointProvider`/`SeedProvider`）；DELTA 增量推送灰度；MASS_CHURN 完整链路；混沌/压测。

---

## 8. 文档与模块导航

| 文档 | 内容 |
|---|---|
| [registry-design.md](../registry-design.md) | v1.2 冻结设计基线（协议、裁决、SLA、里程碑、风险） |
| [architecture.md](architecture.md) | 工程落地架构：模块/包细节、状态机与同步/推送链路、配置、实现状态矩阵 |
| [flowcharts.md](flowcharts.md) | 26 张详细流程图（会话、注册/心跳/注销、宽限/TTL、Gap、epoch、SWIM、发版风暴、订阅、快照对齐、CP 读、管理后台、启动、SDK 重连、磁盘缓存、Boot 装配等） |
| [modules.md](modules.md) | 所有模块的详细 README 索引（每模块：定位/边界/包结构/核心类/流程/依赖/测试） |
| [integration-guide.md](integration-guide.md) | 接入文档：部署形态、启动参数、SDK 接入、配置、错误码、管理 HTTP API、验收清单 |
| [README.md](README.md) | 文档总索引与实现状态总览 |
| [backlog.md](backlog.md) | 后续待办（地址发现、去静态地址化等） |
| [compatibility-guide.md](compatibility-guide.md) | 协议/状态/快照演进规范与 PR 检查清单（字段、CP 日志/快照、SDK 磁盘缓存、管理 API 兼容规则） |

### 8.1 模块快速链接

- 基础： [weaver-proto](../weaver-proto/README.md) · [weaver-foundation](../weaver-foundation/README.md) · [weaver-common](../weaver-common/README.md) · [weaver-runtime](../weaver-runtime/README.md) · [weaver-observability](../weaver-observability/README.md) · [weaver-testing](../weaver-testing/README.md)
- AP： [weaver-ap](../weaver-ap/README.md) · [ap-model](../weaver-ap/weaver-ap-model/README.md) · [ap-core](../weaver-ap/weaver-ap-core/README.md) · [ap-sync](../weaver-ap/weaver-ap-sync/README.md) · [ap-membership](../weaver-ap/weaver-ap-membership/README.md) · [ap-push](../weaver-ap/weaver-ap-push/README.md) · [ap-bridge](../weaver-ap/weaver-ap-bridge/README.md)
- CP： [weaver-cp](../weaver-cp/README.md) · [cp-model](../weaver-cp/weaver-cp-model/README.md) · [cp-view](../weaver-cp/weaver-cp-view/README.md) · [cp-raft](../weaver-cp/weaver-cp-raft/README.md) · [cp-service](../weaver-cp/weaver-cp-service/README.md)
- 服务端： [weaver-server-core](../weaver-server-core/README.md) · [weaver-server](../weaver-server/README.md) · [weaver-server-spring](../weaver-server-spring/README.md) · [server Boot 2 starter](../weaver-server-spring-boot-starter/README.md) · [server Boot 3 starter](../weaver-server-spring-boot3-starter/README.md) · [weaver-server-grpc](../weaver-server-grpc/README.md) · [weaver-server-admin](../weaver-server-admin/README.md) · [weaver-server-probe](../weaver-server-probe/README.md) · [weaver-console](../weaver-console/README.md)
- SDK： [weaver-sdk](../weaver-sdk/README.md) · [weaver-sdk-spring](../weaver-sdk-spring/README.md) · [SDK Boot 2 starter](../weaver-sdk-spring-boot-starter/README.md) · [SDK Boot 3 starter](../weaver-sdk-spring-boot3-starter/README.md) · [weaver-sdk-go](../weaver-sdk-go/README.md)
- 演示： [weaver-demo](../weaver-demo/README.md) · [weaver-demo-spring-boot](../weaver-demo-spring-boot/README.md)
