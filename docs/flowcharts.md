# Weaver · 经纬 流程图集

> 权威设计基线：[registry-design.md](../registry-design.md)（v1.2 冻结版）。
> 图中标注 **【已实现】** 的部分对应当前仓库已有代码；标注 **【规划】** 的部分尚未实现，用于说明目标链路，评审与接入时请以代码为准。
> 所有时间均来自注入的 `Clock`，图中默认参数取自 `RegistryConfig`。

## 1. 系统总览

```mermaid
flowchart LR
    subgraph Client["业务应用 / SDK（已实现基础版）"]
        APP["应用实例"]
        SDK["Weaver SDK"]
        APP --> SDK
    end

    subgraph Node["Discovery Node"]
        GRPC["gRPC 接入层（已实现）"]
        AP["AP 状态机 ApEngine（已实现）"]
        SYNC["集群同步 / GapBuffer（组件已实现）"]
        MEM["SWIM 运行时 / EpochRegistry（已接线）"]
        PUSH["推送投影 / DirtyCoalescer（组件已实现）"]
        CP["CP 状态机 JRaft + CpProjectionCache（已实现）"]
        ADMIN["管理 HTTP 后端（已实现，默认关闭）"]
        GRPC --> AP
        AP --> PUSH
        AP --> SYNC
        AP --> MEM
        GRPC --> CP
        CP --> PUSH
        ADMIN --> AP
        ADMIN --> CP
    end

    subgraph Peers["其他 Discovery 节点（ClusterService 已接线）"]
        P1["Peer A"]
        P2["Peer B"]
    end

    SDK -- "OpenSession / Subscribe / FetchServiceSnapshot" --> GRPC
    SYNC <-- "ClusterSync / AnnounceEpoch / PullChanges / ServiceDigest" --> P1
    SYNC <--> P2
    CP <-- "Raft" --> P1
```

## 2. 模块依赖方向

```mermaid
flowchart TD
    PROTO["weaver-proto"]
    FC["weaver-foundation"]
    CM["weaver-common"]
    RT["weaver-runtime"]
    OB["weaver-observability"]
    AM["weaver-ap-model"]
    AC["weaver-ap-core"]
    AS["weaver-ap-sync"]
    AME["weaver-ap-membership"]
    APU["weaver-ap-push"]
    SG["weaver-server-grpc"]
    SC["weaver-server-core"]
    SV["weaver-server"]
    SS["weaver-server-spring"]
    SV2["weaver-server-spring-boot-starter"]
    SV3["weaver-server-spring-boot3-starter"]
    SDK["weaver-sdk"]
    SDKS["weaver-sdk-spring"]
    SB2["weaver-sdk-spring-boot-starter"]
    SB3["weaver-sdk-spring-boot3-starter"]
    SDKGO["weaver-sdk-go"]

    FC --> RT
    FC --> AM
    AM --> AC
    FC --> AC
    CM --> AC
    AC --> AS
    AC --> AME
    AC --> APU
    AC --> SC
    CM --> AME
    CM --> APU
    FC --> APU
    CM --> SG
    APU --> SG
    PROTO --> SG
    SG --> SC
    APU --> SC
    FC --> SC
    CM --> SC
    RT --> SC
    SC --> SV
    SC --> SS
    SS --> SV2
    SS --> SV3
    PROTO --> SDK
    PROTO --> SDKGO
    FC --> SDK
    CM --> SDK
    SDK --> SDKS
    SDKS --> SB2
    SDKS --> SB3
```

规则：依赖只能自上而下；`ap-*` 之间不互相反向依赖；`server-grpc` 是接入装配层，不承载状态机逻辑；`weaver-server-core` 承载组合根与运行时装配（AP/CP/集群/推送/管理端口/调度），`weaver-server` 仅保留原生启动器（`WeaverServerMain`/`ServerArgs`/`ServerConfigFile`），`weaver-server-spring` 提供普通 Spring 配置与 Boot 2/3 starter 共用的属性/生命周期，三者均不承载协议与状态机逻辑；客户端适配链路只能 `weaver-sdk → weaver-sdk-spring → Boot 2/3 starter`；Go SDK `weaver-sdk-go` 仅依赖同一份 proto 生成代码，不依赖任何 Java 服务端模块，SDK 与 Spring 适配层不得依赖服务端模块。

## 3. 会话生命周期

```mermaid
stateDiagram-v2
    [*] --> ACTIVE: openSession / hello 新建（resumed=false）
    ACTIVE --> ACTIVE: 心跳续租（不产生 seq）
    ACTIVE --> ACTIVE: resume 成功（轮换 token，resumed=true）
    ACTIVE --> GRACE: OpenSession 流断开 disconnectSession
    GRACE --> ACTIVE: 宽限期内重连 resume 成功（撤销下线标记）
    GRACE --> CLOSED: 宽限期到期 expireDisconnectGrace（条件删除临时实例 + 墓碑）
    ACTIVE --> CLOSED: TTL 扫描超时 expireSessionTtl（条件删除 + 墓碑）
    ACTIVE --> CLOSED: 客户端 Close / 主动注销全部实例后关闭
    CLOSED --> [*]
```

要点【已实现】：

- `SessionTable.resume` 只对存在且允许恢复的会话生效；宽限期已过时不提前删会话，交给 `expireDisconnectGrace` 统一走条件删除，避免重复删除与墓碑错乱。
- `SessionTable.bind` 仅允许 ACTIVE 会话绑定实例。
- 断连宽限默认 3s（fast path），TTL 默认 15s、扫描周期 15s（slow path 兜底）。

## 4. 注册 / 心跳 / 注销时序（单节点）

```mermaid
sequenceDiagram
    autonumber
    participant C as 客户端 SDK（已实现基础版）
    participant G as gRPC 接入层（已接线）
    participant E as ApEngine（已实现）
    participant S as ServiceApState（已实现）
    participant L as OriginChangeLog（已实现）
    participant P as 推送（已接入 gRPC）

    C->>G: OpenSession（Hello）
    G->>E: hello(resumeSessionId, resumeToken)
    E-->>G: sessionId / resumeToken / resumed
    G-->>C: HelloAck

    C->>G: Register（批量实例）
    G->>E: register(sessionId, registrations)
    loop 每条注册
        E->>E: 校验会话 ACTIVE
        alt 内容与现存记录相同
            E->>E: 幂等，不分配 seq，不推进 apRev
        else 新实例或内容变化
            E->>S: 写入记录 + 事件版本（本节点 HLC）
            S->>L: append(epoch, seq, ChangeEvent)
            S->>S: apRev++
            S->>P: 标脏（进入合并窗口）
        end
    end
    E-->>G: List<RegisterOutcome>（逐条结果，允许部分失败）
    G-->>C: RegisterAck

    C->>G: Heartbeat（批量实例键）
    G->>E: heartbeat(sessionId, keys)
    E->>S: 仅刷新心跳时间戳（无 seq / 无事件 / 无推送）
    G-->>C: HeartbeatAck

    C->>G: Deregister
    G->>E: deregister(sessionId, key)
    E->>S: 校验归属 + 事件版本（条件删除）
    S->>L: append(DEREGISTER 墓碑)
    S->>P: 标脏
    G-->>C: DeregisterAck
```

## 5. 宽限期清理与 TTL 兜底清理

```mermaid
flowchart TD
    A["OpenSession 流断开"] --> B["disconnectSession(sessionId)：标记会话宽限期开始"]
    B --> C{"宽限期内 resume 成功？"}
    C -- "是" --> D["撤销下线标记，会话回到 ACTIVE"]
    C -- "否，expireDisconnectGrace 扫描到期" --> E["对归属该会话的实例做条件删除"]
    E --> F{"记录仍归属该 session/source/epoch 且版本未更新？"}
    F -- "是" --> G["写墓碑 + 产生删除变更事件 + 标脏"]
    F -- "否" --> H["跳过（新注册已覆盖，不覆盖新状态）"]

    I["TTL 周期扫描 expireSessionTtl（默认 15s）"] --> J["以扫描时刻的新 HLC 作为判定基准"]
    J --> K{"实例最后心跳超时？"}
    K -- "是" --> E
    K -- "否" --> L["保留"]
```

说明【已实现】：TTL 兜底使用扫描时刻 HLC，而不是最后心跳时间，确保「最后心跳之后又发生元数据更新」的实例仍会被清理，避免实例泄漏；两种清理路径共用同一套条件删除逻辑。

## 6. 跨节点同步：`(epoch, seq)` 校验与 Gap 补齐

```mermaid
sequenceDiagram
    autonumber
    participant SRC as 源 Discovery 节点
    participant DST as 接收节点 ApEngine（已实现）
    participant GAP as GapBuffer（已实现）

    SRC->>DST: ChangeEvent(source, epoch, seq)
    DST->>DST: 对比本地 anchor(source)
    alt seq == applied + 1
        DST->>DST: applyRemoteChange：应用 + 推进 anchor + apRev
    else seq <= applied
        DST->>DST: 重复或过期事件，直接丢弃
    else seq > applied + 1（Gap）
        DST->>GAP: 开启有界缓冲（默认 1000 条）
        DST->>DST: 后续实时事件先入缓冲，不直接应用
        DST->>SRC: PullChanges（区间拉取，ClusterServiceImpl 已接线）
        alt gap 在日志保留窗口内
            SRC-->>DST: 增量区间变更
            DST->>DST: 顺序应用区间，更新 appliedChangeId
            DST->>GAP: 按 seq 回放缓冲
            DST->>DST: 关闭缓冲，恢复正常实时流
        else gap 超出保留窗口 或 缓冲溢出
            SRC-->>DST: FetchInternalSnapshot（全量内部快照）
            DST->>DST: 替换该服务视图 + 重置 anchor 为快照锚点
        end
    end
```

## 7. 新 epoch 通告与源重置

```mermaid
sequenceDiagram
    autonumber
    participant N as 重启节点（更高 epoch）
    participant P as 对端节点
    participant ER as EpochRegistry（已实现）
    participant E as ApEngine（已实现）

    N->>P: AnnounceEpoch(nodeId, newEpoch)
    P->>ER: 校验 newEpoch 与已记录最大 epoch
    alt newEpoch 小于等于已记录值（dataDir 丢失导致回退）
        ER-->>N: 拒绝，ErrorCode.EPOCH_ROLLBACK
        Note over N,P: 运维处理：换新 nodeId 加入集群，禁止复用旧 nodeId
    else newEpoch 更大
        ER-->>N: 接受，记录新 epoch
        P->>E: resetSourceForNewEpoch(service, nodeId, newEpoch)
        E->>E: 清理该 source 旧实例与旧 anchor，丢弃旧 appliedChangeId
        P->>N: FetchInternalSnapshot（按 source 范围拉取内部快照）
        E->>E: 以快照锚点作为新基线，之后按 epoch + seq 正常校验
    end
```

## 8. SWIM 成员状态裁决

```mermaid
flowchart TD
    A["收到成员证据 (nodeId, upEpoch, incarnation, status)"] --> B{"比较 (upEpoch, incarnation)"}
    B -- "更高代次" --> C["覆盖本地记录"]
    B -- "相同代次" --> D{"比较严重度：DEAD > SUSPECT > ALIVE"}
    D --> E["保留更严重状态，不被普通 ALIVE 冲掉"]
    B -- "更低代次" --> F["忽略"]

    C --> G{"状态是否为 DEAD？"}
    E --> G
    G -- "否（SUSPECT）" --> H["仅标记怀疑：不驱逐实例、不清理 anchor"]
    G -- "是" --> I["进入驱逐宽限窗口，排期源下线驱逐"]
    I --> J{"宽限期内收到更高代次 ALIVE 反驳？"}
    J -- "是" --> K["取消待执行驱逐任务"]
    J -- "否，到时" --> L["执行源下线驱逐"]

    M["被怀疑/判死节点恢复"] --> N["自身递增 incarnation 并发布 ALIVE"]
    N --> A
```

要点【已接线】：`SwimRuntime` 由 `ClusterRuntime` 周期驱动，经 `GrpcMembershipTransport` 执行直接/间接 Ping 与 Gossip；`SwimListener` 在 DEAD 宽限期满后调用 `ApEngine.evictSource`，恢复 ALIVE 时重新请求快照对齐。

- 同 `(upEpoch, incarnation)` 内 `DEAD > SUSPECT > ALIVE`；恢复必须依赖更高 incarnation（重启则更高 upEpoch），不能靠同代次 ALIVE 抹平怀疑。
- 时间参数见 `SwimTimings`：SUSPECT 持续 3s 转 DEAD，DEAD 谣言保留传播 6s。
- SUSPECT 不触发任何实例下线；DEAD 宽限驱逐期间收到更高代次 ALIVE 时取消驱逐。

## 9. 发版风暴：批量注册/下线 + 合并推送

```mermaid
sequenceDiagram
    autonumber
    participant BIZ as 业务大批实例（发版）
    participant N AS Discovery Node（AP）
    participant LOG AS OriginChangeLog（已实现）
    participant COAL AS DirtyCoalescer（已实现）
    participant ASM AS ClientSnapshotAssembler（已实现）
    participant SUB AS 订阅推送（PushDispatcher / PushStreamSession 已接线）

    BIZ->>N: 批量注册 / 断连（抖动、分批）
    N->>LOG: 批量写变更事件（每实例一次 seq）
    N->>COAL: 同服务标脏
    loop 合并窗口（默认 200ms，可配）
        COAL->>COAL: 折叠同服务多次标脏，只保留一次待推送
    end
    alt 窗口内变更量超过 MASS_CHURN 阈值（默认 200，完整链路规划）
        N->>N: 进入 MASS_CHURN：延长合并窗口、合并推送，滞回稳定 5s 后退出
        Note over N,SUB: 降级路径单独统计 SLO，不混入正常 500ms 推送延迟
    end
    COAL->>ASM: 到达推送时机，组装 ClientServiceSnapshot
    ASM->>ASM: 过滤墓碑、投影健康、生成 ViewVersion(apRev, cpRev)
    ASM->>SUB: 服务快照推送（完整视图 + 二元组）
    SUB->>SUB: 按 (apRev, cpRev) 丢弃旧版本，覆盖本地该服务视图

    Note over N,SUB: 推送队列溢出时帧上带 needSnapshot=true，SDK 退避 + single-flight 拉取快照
```

## 10. 客户端订阅与快照应用

```mermaid
sequenceDiagram
    autonumber
    participant SDK as SDK（已实现基础版）
    participant NODE as Discovery Node

    SDK->>NODE: OpenSession（Hello，携带 protocol_version）
    NODE-->>SDK: HelloAck（恢复或新建会话）
    SDK->>NODE: Subscribe(serviceKey)
    NODE-->>SDK: 首帧 ClientServiceSnapshot（基线视图 + (apRev, cpRev)）
    loop 变更推送
        NODE-->>SDK: ServicePush（完整快照优先；DELTA 默认关闭）
        alt 版本比本地新
            SDK->>SDK: 覆盖本地该服务视图并更新二元组
        else 旧版本或重复
            SDK->>SDK: 丢弃
        end
    end
    alt 收到 needSnapshot=true 或版本无法衔接（stale 视图不参与版本比较，在线快照无条件覆盖 stale）
        SDK->>SDK: 退避 + 合并请求（single-flight）
        SDK->>NODE: FetchServiceSnapshot(serviceKey)
        NODE-->>SDK: SnapshotFrame 分片
        SDK->>SDK: 校验完整性后整体替换视图，刷新基线二元组
    end
    alt 切换节点或重连
        SDK->>SDK: 丢弃本地保存的旧二元组，以新连接首帧快照为基线
    end
```

## 11. 新节点 Bootstrap 与摘要对齐

```mermaid
flowchart TD
    A["新节点上线 / 本地状态不可信 / 摘要不一致"] --> B["挑选健康对等节点"]
    B --> C["FetchInternalSnapshot(serviceKey)（已接线）"]
    C --> D["返回 InternalApSnapshot：实例视图 + 墓碑 + 健康 overlay + 锚点向量 (sourceNodeId, epoch, appliedChangeId) + prunedThroughSeq"]
    D --> E["服务端在版本锁/暂停推送下原子切割，保证视图与锚点一致"]
    E --> F["本地替换该服务视图，anchor 设为快照锚点"]
    F --> G["放行实时同步流：按 epoch + seq 校验，早于锚点的丢弃"]
    G --> H["依据 prunedThroughSeq 清理本地墓碑"]

    I["周期摘要校验（默认 30s，按服务粒度 hash）"] --> J{"摘要一致？"}
    J -- "是" --> K["无动作"]
    J -- "否" --> L["按固定方向发起对齐（避免双向风暴，单服务 single-flight）"]
    L --> C
```

## 12. CP 读模式路径（已实现）

```mermaid
flowchart LR
    R["读请求"] --> M{"一致性模式"}
    M -- "ReadIndex（默认强一致）" --> RI["向 Leader 取 ReadIndex，等待本地 applyIndex 追平后读状态机"]
    M -- "LocalCacheRead（低延迟）" --> LC["读接入节点本地 Watch 合并视图（最终一致窗口，ACL 拦截器使用）"]
    M -- "LeaseRead（可选开关）" --> LR{"Leader 租约有效？"}
    LR -- "是" --> LRD["本地读"]
    LR -- "否" --> RI
    RI --> OUT["返回结果"]
    LRD --> OUT
    LC --> OUT
```

`CpRead`/`CpWrite` 支持 `protocol_version` 校验；默认读模式为 `ReadIndex`，`LocalCacheRead` 显式开启，`LeaseRead` 为可选开关且失效自动降级。

### 12.1 CP 写路径与投影联动（已实现）

```mermaid
flowchart TD
    W["gRPC CpWriteRequest / CpControlService.write"] --> P["CpWriteService：解析 operation"]
    P --> C{"解码载荷 + 重新规范编码一致？"}
    C -- "否" --> BAD["INVALID_ARGUMENT"]
    C -- "是" --> H{"客户端声明的 request_hash 匹配？"}
    H -- "否" --> BAD
    H -- "是" --> L["Leader 注入时钟写入 proposedAtMs，构造 CpCommand"]
    L --> R["JRaft propose：复制并 apply"]
    R --> S["CpStateMachine：幂等表校验 / 业务校验 / 状态变更"]
    S --> D{"幂等命中？"}
    D -- "同摘要" --> REPLAY["返回首次完整结果（含原始 cpRev/资源版本）"]
    D -- "异摘要" --> CONF["IDEMPOTENCY_CONFLICT"]
    D -- "未命中" --> OK["返回 CpWriteResult（cpRev = 当前日志索引）"]
    S --> PC["CpProjectionCache.apply(appliedIndex, 受影响服务, 新视图)"]
    PC --> LISTEN["通知 CpViewListener（仅受影响服务）"]
    LISTEN --> DIRTY["PushDispatcher 仅对已订阅服务标脏"]
    DIRTY --> SNAP["合并窗口内重装 AP+CP 合并快照并推送"]
```

高危操作（删除命名空间、修改配额等）的 Leader 二次校验在管理面/ACL 接入阶段补齐；当前已落地的确定性约束包括：幂等表随状态机快照持久化、按日志内 `proposedAtMs` GC、响应体大小上限、重复命中返回首次一致结果。

## 13. 运维管理后台（管理 API 后端与内置单页控制台已实现；独立前端可另行交付）

```mermaid
flowchart LR
    OP["运维 / 研发"] --> UI["内置单页控制台 / 独立控制台前端（可选）"]
    UI --> API["管理 HTTP API /weaver/admin/v1/*（已实现，默认关闭）"]
    API --> AUTH["Bearer Token 鉴权 + 角色校验（VIEWER/OPERATOR/ADMIN）"]
    AUTH --> LIMIT["独立线程池 + 读写分档限流 + 审计"]
    LIMIT --> Q["只读端口：服务目录 / 实例视图 / 会话 / 推送 / 集群 / 同步 / 指标"]
    LIMIT --> W["受控动作与 CP 读写：同步动作 / /cp/read / /cp/write"]
    Q --> AP["AP 只读快照（不创建状态、不 flush 推送）"]
    Q --> CPV["CP 投影缓存不可变视图"]
    W --> CP["CP 控制面服务（幂等 / Leader 二次校验）"]
    W --> CL["ClusterRuntime 异步调度（不阻塞请求线程）"]
    UI --> PROM["Prometheus / 只读指标源（独立链路）"]
```

说明：DELTA 灰度/开关仍属 M3 规划；当前管理 API 提供只读查询、摘要校验/快照对齐两个受控同步动作以及 CP 读写转发（含命名空间/持久实例/服务策略/ACL/配额/服务级探测策略），不提供直接修改 AP 状态或强制覆盖墓碑的入口。

## 14. 服务端进程启动与周期维护（已实现，`weaver-server` 原生启动器 + `weaver-server-core` 运行时）

```mermaid
flowchart TD
    A["WeaverServerMain.main(args)"] --> B["ServerArgs.parse：--config 配置文件（可选）→ 命令行覆盖；--node-id 必填，其余可选"]
    B --> B1["NodeEpochBootstrap.resolve：配置 dataDir 时读取/推进 epoch.state（自动单调递增、回退拒绝）"]
    B1 --> C["构造 DiscoveryNodeServer（装配 ApEngine / SubscriptionRegistry / PushDispatcher / 可选 CpRuntime / 可选 ProbeScheduler / 可选 AdminHttpServer / gRPC / MaintenanceScheduler）"]
    C --> C1{"启用 CP？"}
    C1 -- "是" --> C2["创建 CpRuntime：JRaft 节点 + CpProjectionCache（注入 PushDispatcher）+ CpControlService"]
    C1 -- "否" --> C3["保持纯 AP 模式（CP RPC 返回 UNIMPLEMENTED）"]
    C2 --> D["launch()：幂等；启动推送/维护/CP Raft，绑定 Netty gRPC，启动 ClusterRuntime，最后启动管理 HTTP"]
    C3 --> D
    D --> E["awaitTermination() 阻塞"]
    E --> F["SIGTERM / JVM shutdown hook"]
    F --> G["stop()：先关闭管理 HTTP，再优雅关闭 gRPC（等待在途 RPC）"]
    G --> G1["停止 ClusterRuntime 与 CpRuntime（关闭 Raft 节点）"]
    G1 --> H["停止 PushDispatcher 与 MaintenanceScheduler"]
    H --> I["关闭推送发送线程池"]

    M["MaintenanceScheduler 单线程"] --> N["每 graceSweepIntervalMs(1s)：expireDisconnectGrace()"]
    M --> O["每 ttlScanIntervalMs(15s)：expireSessionTtl()"]
    N --> P["条件删除临时实例并生成墓碑"]
    O --> P
```

## 15. SDK 客户端生命周期与断线重连（已实现，`weaver-sdk`）

```mermaid
sequenceDiagram
    autonumber
    participant APP as 业务应用
    participant WC as WeaverClient
    participant SM as SessionManager
    participant RM as RegistrationManager
    participant SUB as SubscriptionManager
    participant N as Discovery Node

    APP->>WC: new WeaverClient(SdkOptions)（仅校验装配，不建连）
    APP->>WC: subscribe(serviceKey, listener)（可选，start 前允许）
    APP->>WC: start()
    WC->>SM: start() 轮询 endpoints 建立 OpenSession + Hello
    SM->>N: OpenSession(Hello, protocol_version, client_id)
    N-->>SM: HelloAck(sessionId, resumeToken, heartbeat interval, maxRegisterBatch)
    SM-->>SUB: onSessionEstablished(generation)
    SUB->>N: Subscribe(serviceKey)
    N-->>SUB: 首帧 ClientServiceSnapshot（分片）
    SUB->>SUB: ChunkAssembler 校验 checksum 后写缓存并回调监听器

    APP->>WC: register(instances)
    WC->>RM: register（按 maxRegisterBatch 拆批）
    RM->>N: OpenSession(Register)（requestId 关联）
    N-->>RM: RegisterAck（逐实例回执）
    RM->>RM: 仅跟踪 accepted=true 的实例

    loop 心跳周期 = HelloAck.heartbeat interval（默认 5s）
        SM->>N: OpenSession(Heartbeat, 本连接实例键)
        N-->>SM: HeartbeatAck(missingInstances)
        SM-->>RM: onMissingInstances(missing)
        RM->>RM: 异步补注册缺失实例（single-flight）
    end

    N--xSM: 连接断开 / 服务端重启
    SM->>SM: 标记未就绪，按 Backoff 重连（优先 Resume）
    SM->>N: OpenSession(Hello, resume=true, previous session)
    N-->>SM: HelloAck(resumed=false 或 true)
    Note over SM: resumed=false 按新建会话处理；无论哪种结果都更新 sessionId 并递增 generation
    SM-->>SUB: onSessionEstablished（清空内存缓存、重建全部订阅流）
    SM->>N: 立即补发一次 Heartbeat
    N-->>SM: HeartbeatAck(missingInstances)
    SM-->>RM: 触发缺失实例自动补注册
    Note over SUB: 旧 generation 的回调与快照被丢弃；缓存仅接受严格更新的 (apRev, cpRev)
    N-->>SUB: 新连接首帧快照作为新基线

    APP->>WC: close()
    WC->>SM: 发送显式 Close 帧后 onCompleted
    WC->>SUB: 关闭订阅流并清理监听器
    WC->>WC: 关闭磁盘缓存 writer（最多等 1s 刷 pending）→ shutdownNow 全部后台线程；幂等
```

## 16. SDK 本地磁盘缓存 `SdkDiskSnapshot`（已实现，默认关闭）

### 16.1 在线快照异步落盘

```mermaid
sequenceDiagram
    autonumber
    participant N as Discovery Node
    participant SUB as SubscriptionManager / ServiceSubscription
    participant C as ServiceViewCache
    participant W as DiskSnapshotWriter（weaver-sdk-disk-cache 单线程）
    participant S as DiskSnapshotStore
    participant F as 本地文件 .wsnap

    N-->>SUB: 在线完整快照 / 推送帧（已通过 checksum 校验）
    SUB->>C: putIfNewer 写入内存视图（stale 写入被拒绝）
    SUB->>W: submit(serviceKey, 在线 ServiceView)
    Note over W: 非阻塞提交；按服务合并 pending，只保留最新快照
    W->>S: write(serviceKey, view, protocolVersion, nowMs)
    S->>F: 写临时文件 + fsync + 原子 rename（0600）
    S->>S: 按 volume 做字节 / 服务数 / TTL 淘汰
    Note over S: 只保存客户端可见 ServiceView 与版本元数据，不保存 anchor / 墓碑 / ACL / 凭据
```

### 16.2 冷启动 stale 加载与在线覆盖

```mermaid
flowchart TD
    A["new WeaverClient(SdkOptions)"] --> B{"allowStaleOnStartup=true？"}
    B -- "否（默认）" --> C["不加载磁盘视图，内存缓存为空"]
    B -- "是（必须配置 localSnapshotDir）" --> D["DiskSnapshotStore.loadInto(cache, protocolVersion)"]
    D --> E{"文件校验：魔数 / 格式 / 协议版本 / 校验和 / 文件名"}
    E -- "失败" --> F["删除损坏文件并告警，忽略"]
    E -- "通过" --> G["注入为 stale 视图（source=DISK, stale=true）"]
    G --> H["业务 getServiceView 可拿到 stale 兜底；监听器/推送永不接收 stale；禁止版本比较与 DELTA 基线"]
    C --> I["连接节点并订阅"]
    H --> I
    I --> J["收到在线首帧 ClientServiceSnapshot（分片校验通过）"]
    J --> K["ServiceViewCache：在线快照无条件覆盖 stale 条目（不比较版本）"]
    K --> L["后续仅保留在线视图，落盘 writer 只提交在线快照"]
    M["重连 onSessionEstablished"] --> N["clearOnline()：只清在线条目，保留冷启动 stale 直到首帧在线快照到达"]
```

## 17. Spring / Spring Boot 自动装配与生命周期（已实现）

### 17.1 普通 Spring 装配与启停

```mermaid
flowchart TD
    A["@Import(WeaverClientConfiguration) 或 XML 声明 WeaverClientFactoryBean"] --> B{"discovery.enabled？"}
    B -- "false" --> X["DiscoveryEnabledCondition 不匹配：不创建任何 Weaver Bean"]
    B -- "true 或未配置" --> C["DiscoveryPropertyBinder.bind(Environment, discovery)"]
    C --> D["DiscoveryProperties（含 RegistrationProperties.instances）"]
    D --> E["toSdkOptions() 统一语义校验"]
    E --> F["WeaverClient（仅构造，不启动）"]
    D --> G["WeaverClientLifecycle(SmartLifecycle)"]
    F --> G
    G --> H{"auto-startup？"}
    H -- "true（默认）" --> I["容器刷新末尾 start()：client.start() 建立会话"]
    H -- "false" --> J["不随容器启动：由业务手工调用 start()/stop()"]
    I --> K{"auto-register？"}
    K -- "true" --> L["register(instances) 并逐条校验回执"]
    L --> L2{"全部 accepted？"}
    L2 -- "否 / 异常" --> L3["client.close() 清理连接与线程，抛出异常（fail-fast）"]
    L2 -- "是" --> M["运行态"]
    K -- "false" --> M
    M --> N["容器关闭 stop()：client.close()，幂等"]
```

要点：`WeaverClientFactoryBean` 只构造客户端，不启动、不做自动注册；`WeaverClientLifecycle` 是唯一把客户端绑定到容器生命周期的组件，且只做装配与启停绑定，不修改 SDK 核心语义。

### 17.2 Spring Boot 2 / 3 自动装配时序

```mermaid
sequenceDiagram
    autonumber
    participant APP as Spring Boot 应用
    participant BOOT as Boot 自动装配入口
    participant CFG as WeaverDiscoveryAutoConfiguration
    participant LC as WeaverClientLifecycle
    participant WC as WeaverClient
    participant N as Discovery Node

    APP->>BOOT: 启动
    alt Boot 2.x
        BOOT->>CFG: 读取 META-INF/spring.factories
    else Boot 3.x
        BOOT->>CFG: 读取 META-INF/spring/.../AutoConfiguration.imports（独立 boot3 包名）
    end
    CFG->>CFG: @ConditionalOnProperty(discovery.enabled, matchIfMissing=true)
    CFG->>CFG: 绑定 DiscoveryProperties（prefix=discovery，@ConditionalOnMissingBean）
    CFG->>CFG: 创建 weaverClient 前 validateSpringBootMajor(2 或 3)
    CFG->>WC: new WeaverClient(properties.toSdkOptions(), 可选 ChannelFactory Bean)
    CFG->>LC: new WeaverClientLifecycle(client, properties)
    Note over CFG: 可选 HealthIndicator 仅在 classpath 存在 Actuator 时注册，Bean 名 weaverDiscoveryHealthIndicator
    APP->>LC: 容器刷新完成，SmartLifecycle.start()
    LC->>WC: start()
    WC->>N: OpenSession + Hello
    N-->>WC: HelloAck(sessionId, heartbeat interval, maxRegisterBatch)
    opt discovery.auto-register=true
        LC->>WC: register(instances)
        WC->>N: OpenSession(Register)
        N-->>WC: RegisterAck（被拒绝则关闭客户端并抛异常）
    end
    Note over LC: 运行期健康：client.isReady() ? UP : DOWN（附带 ready / sessionId / lifecycleRunning）
    APP->>LC: 容器关闭，stop()
    LC->>WC: close()（显式 Close 帧 + 释放资源，幂等）
```

### 17.3 版本兼容与错配 fail-fast

```mermaid
flowchart TD
    A["Boot starter 创建 weaverClient"] --> B["WeaverCompatibility.validateSpringBootMajor(expectedMajor)"]
    B --> C["validateSpringRuntime：JDK ≥ 8；Spring Framework 主版本 ∈ {5, 6}"]
    C --> D["反射探测 SpringBootVersion（无编译期 Boot 依赖）"]
    D --> E{"Boot 主版本匹配？"}
    E -- "否 / 未检测到" --> F["IllegalStateException：给出当前版本与应替换的 starter 制品名"]
    E -- "是" --> G{"expectedMajor == 3？"}
    G -- "是" --> H["校验 JDK ≥ 17；否则抛出明确异常"]
    G -- "否" --> I["校验通过，继续装配"]
    H --> I

    J["字节码守卫单测"] --> K["weaver-sdk-spring / Boot 2 starter：class major ≤ 52（Java 8）"]
    J --> L["Boot 3 starter：class major = 61（Java 17）"]
```

版本探测只用于启动校验与日志，不参与行为分支；实际行为由条件注解与类路径决定。普通 Spring、Boot 2、Boot 3 共享 `discovery.*` 配置键与默认值，差异仅在装配入口与制品。

## 18. 管理 HTTP 装配与请求流程（已实现）

### 18.1 启动装配与生命周期

```mermaid
flowchart TD
    A["ServerArgs 解析 --admin-http/--admin-host/--admin-port/--admin-token"] --> B{"adminEnabled？"}
    B -- "false（默认）" --> X["不创建 AdminHttpServer，不占用管理端口"]
    B -- "true" --> C["AdminServerConfig（独立线程池/限流/审计容量/分页/请求体上限）"]
    C --> D["AdminPortsFactory.create(engine, subscriptions, dispatcher, clusterRuntime?, cpRuntime?, clock, options, portSupplier)"]
    D --> E["服务目录/实例/会话/推送/集群/指标适配器始终装配"]
    D --> F{"CP 启用？"}
    F -- "是" --> G["装配 CP 管理端口 CpAdminPortAdapter"]
    F -- "否" --> H["cp 端口保持 null → /cp/* 返回 501"]
    D --> I{"集群已启用（有种子）？"}
    I -- "是" --> J["装配同步状态与受控同步动作适配器"]
    I -- "否" --> K["同步端口保持 null → /sync/* 返回 501"]
    D --> L["AdminHttpServer（仅构造，不监听）"]
    L --> M["DiscoveryNodeServer.launch：启动推送/维护/CP/gRPC/集群并回填真实端口"]
    M --> N{"数据面启动成功？"}
    N -- "否" --> O["rollbackStart：关闭已启动管理 HTTP/gRPC/集群/CP/推送与线程池"]
    N -- "是" --> P["adminHttpServer.start() 绑定管理端口（支持 port=0 回填）"]
    P -- "绑定失败" --> O
    P -- "成功" --> Q["运行态：管理 HTTP 独立线程池处理请求"]
    Q --> R["stop()：先关闭管理 HTTP，再优雅关闭 gRPC 与数据面组件"]
```

### 18.2 管理请求处理与只读投影边界

```mermaid
flowchart TD
    A["HTTP 请求 /weaver/admin/v1/*"] --> B["解析请求行/头/查询参数/请求体，生成或校验 requestId"]
    B --> C{"URL 解码/Content-Length/请求体上限合法？"}
    C -- "否" --> E1["INVALID_ARGUMENT → 400"]
    C -- "是" --> D["Bearer Token 鉴权"]
    D -- "失败" --> E2["UNAUTHENTICATED → 401"]
    D -- "成功" --> F["路由匹配 + 角色校验（VIEWER/OPERATOR/ADMIN）"]
    F -- "未命中" --> E3["NOT_FOUND → 404"]
    F -- "角色不足" --> E4["FORBIDDEN → 403"]
    F -- "通过" --> G["分档令牌桶限流（读/写分离）"]
    G -- "超限" --> E5["RATE_LIMITED → 429 + Retry-After"]
    G -- "通过" --> H{"对应 AdminPort 是否装配？"}
    H -- "否（能力未启用）" --> E6["UNSUPPORTED → 501"]
    H -- "是" --> I["调用只读/受控端口"]
    I --> J["只读适配器：确认 AP 服务已存在再 captureInternalSnapshot；CP 投影读取不可变 CpViewState；不创建 AP 状态、不 flush 推送"]
    I --> K["合并视图：ClientSnapshotAssembler（过滤墓碑、合并 CP 持久实例），仅输出业务字段"]
    I --> L["内部调试视图：AP 账本 + 墓碑 + 健康 overlay 证据，强制标注 debugView=true"]
    I --> M["会话视图：字段白名单投影，永不复制 resumeToken"]
    I --> N["受控动作：只异步投递/登记到 ClusterRuntime 调度器，不在请求线程发起对端 RPC"]
    I --> O["CP 写：CpAdminPortAdapter → CpControlService（鉴权主体/幂等键/Leader 二次校验）"]
    J --> P["统一 JSON 信封响应（no-store，按需写审计记录与 requestId 头）"]
    K --> P
    L --> P
    M --> P
    N --> P
    O --> P
```

要点：管理 HTTP 与数据面完全隔离（独立端口、线程池、限流、审计），管理查询不得成为 AP/CP 状态写入口；任何视图字段安全约束在 `server.wiring` 适配器与 `AdminJsonViews` 两层同时兜底；能力未启用时返回 `501 UNSUPPORTED` 而不是伪造空数据。

## 19. 节点 epoch 水位持久化与主动健康探测（已实现）

### 19.1 启动期 epoch 水位解析

```mermaid
flowchart TD
    A["WeaverServerMain：ServerArgs.parse（--node-id / --epoch / --up-epoch / --data-dir）"] --> B{"配置 dataDir？"}
    B -- "否（测试/临时节点）" --> X["保持无状态：epoch 使用默认值，不落盘"]
    B -- "是" --> C["NodeEpochStore.open(dataDir)"]
    C --> D{"epoch.state 存在？"}
    D -- "否" --> E["首次启动：epoch = max(now, 0)；upEpoch = 显式值或 epoch"]
    D -- "是" --> F["读取并校验 formatVersion/nodeId/epoch/upEpoch/updatedAtMs"]
    F -- "损坏/版本不支持" --> R["IllegalStateException → 进程退出（禁止覆盖水位）"]
    F --> G{"持久化 nodeId == 当前 nodeId？"}
    G -- "否" --> R2["拒绝启动：dataDir 属于其它 nodeId"]
    G -- "是" --> H{"显式 epoch/upEpoch？"}
    H -- "显式且 <= 持久化值" --> R3["EPOCH_ROLLBACK 拒绝：提示换新 nodeId / 新 dataDir"]
    H -- "显式且更大 / 未显式" --> I["自动：epoch = max(now, persisted.epoch+1)；upEpoch = max(epoch, persisted.upEpoch+1)"]
    E --> J["临时文件写入 + fsync → 原子 rename epoch.state → 尽力 fsync 目录"]
    I --> J
    J --> K["NodeEpochBootstrap 回填 ServerOptions.epoch/upEpoch 后启动节点"]
```

### 19.2 主动健康探测调度与阈值防抖

```mermaid
flowchart TD
    A["ProbeScheduler 扫描周期 / scanOnce(now)"] --> B["采集目标：AP 存活实例 + CP 持久实例投影（按实例键排序）"]
    B --> B1["解析 CP 服务级探测策略 ServiceProbePolicy（enabled=false 过滤目标；启用时覆盖类型/路径/端口/gRPC 服务名/间隔/超时/阈值）"]
    B1 --> C["读取当前 ALIVE 节点集合"]
    C --> D{"ALIVE 集合为空？"}
    D -- "是" --> X["跳过本轮：保留最后已知健康状态，不批量置 UNHEALTHY"]
    D -- "否" --> E["RendezvousHash.select(instanceKey, aliveNodes) 计算负责探测节点"]
    E --> F{"本节点负责？"}
    F -- "否" --> G["记录 assignedNode，跳过"]
    F -- "是" --> H{"首次指派 / 接管？"}
    H -- "接管" --> I["probe_takeover_total++；重置连续计数；接管本身不改健康状态"]
    H -- "首次 / 正常" --> J["检查 nextProbeAtMs <= now 且不在途"]
    I --> J
    J -- "未到期" --> K["等待下轮"]
    J -- "在途" --> L["probe_duplicate_ignored_total++，跳过"]
    J -- "到期且并发未满" --> M["加入在途集合并提交独立探测线程池"]
    M --> N["ProbeTransport：默认 TCP；probe.type=http/https 走 HTTP GET（probe.path）；probe.type=grpc 调 grpc.health.v1.Health/Check（probe.grpcService）"]
    N --> O["累计 probe_success_total / probe_failure_total / probe_latency"]
    O --> P{"成功且连续成功 >= successThreshold？"}
    P -- "是" --> Q["目标 HEALTHY"]
    P -- "否" --> R{"失败且连续失败 >= failureThreshold？"}
    R -- "是" --> S["目标 UNHEALTHY"]
    R -- "否" --> T["不写健康状态"]
    Q --> U["实例仍存在（AP 非墓碑或 CP 投影存在）？"]
    S --> U
    U -- "否" --> V["丢弃结果（删除竞态保护）"]
    U -- "是" --> W["ApEngine.probeHealth → 仅翻转时写 CHANGE_TYPE_HEALTH_STATUS 事件"]
    W --> Y["翻转 → health_flip_total++；无翻转 → probe_stable_dropped_total++"]
    T --> Z["计算下次探测时间：按生效策略 interval 计算；成功 + 抖动；失败指数退避 + 抖动（上限不低于 interval）"]
    Y --> Z
```

要点：探测结果只写 AP 健康 overlay，不入 CP/Raft；探测失败只改变健康状态，不删除实例；多探测节点重叠由健康 overlay HLC + `healthSourceNodeId` tie-break 收敛；探测策略是 CP 静态配置（`PUT_PROBE_POLICY` 写 Raft、随状态机快照 v2 持久化，不进入客户端投影、不推进服务 cpRev），未配置策略的服务沿用节点全局默认参数；CP 策略 `enabled=false` 明确关闭对应服务探测。

## 20. 节点指标采集与曝光（已实现）

```mermaid
flowchart LR
    subgraph Producers["数据面组件埋点（Counter）"]
        AP["ApEngine / ServiceApState：远端应用、收敛延迟、日志截断、墓碑 GC"]
        PUSH["PushDispatcher / PushStreamSession：快照投递、合并延迟、needSnapshot"]
        SWIM["ClusterRuntime / SwimRuntime：SUSPECT/DEAD/恢复/refute、驱逐、恢复对齐"]
        SYNC["ServiceDigestRepairer / Coordinator：摘要校验/不一致、Gap/快照对齐、重试、慢 peer 丢弃"]
        CP["CpRuntime：状态机/幂等表/Raft 指标"]
        PROBE["ProbeScheduler：probe_* / health_flip_total"]
    end
    Producers --> REG["节点级共享 MetricsRegistry（Counter + Gauge）"]
    SAMPLE["NodeMetricsCollector（管理面读快照前按需采样 Gauge）"] --> REG
    SAMPLE -. "采样" .-> ENG["ApEngine / SubscriptionRegistry / PushDispatcher / ClusterRuntime"]
    REG --> ADAPTER["AdminMetricsAdapter（Counter/Gauge 合并排序，输出 type）"]
    ADAPTER --> JSON["GET /weaver/admin/v1/metrics（JSON name/value/type）"]
    ADAPTER --> PROM["GET /weaver/admin/v1/metrics/prometheus（text/plain 0.0.4，按 type 输出 # TYPE）"]
```

要点：Counter 由组件在事件发生时非阻塞递增；Gauge（服务/会话/订阅/待推送/成员数/Gap 缓冲/待补拉）在管理面读取指标快照前按需采样，不引入额外后台线程；延迟类指标当前以毫秒累计 Counter 呈现，P99 直方图与外部告警规则由监控链路后续补齐。
