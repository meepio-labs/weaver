# Weaver · 经纬 —— 自研注册中心完整设计方案

> 产品命名：**Weaver · 经纬**（Meepio 米欧工坊 · 服务注册与发现）；命名由来与制品映射见 §20.6。  
> 文档状态：设计基线 v1.2（v1.1 合并《自研服务发现集群｜一体化 AP + CP 完整方案》与《最终冻结版｜协议附录》；v1.2 为评审定稿收口版：固化 P0/P1/P2 决议——epoch 启动通告与不可回退、健康 overlay 收敛、接收端墓碑水位 GC、摘要 anchor 修复、SWIM 时间参数与状态裁决、Hello/Resume 语义、延迟 SLO 拆分、慢 peer 与拉取风暴策略、文档/proto 漂移清理、变更日志字节预算、幂等表 propose 时间戳 GC、M1 拆分 M1a/M1b、四类快照术语统一；并补齐第 20 节《编码实施前基线》：工程与依赖选型、模块划分、并发模型与锁层级、错误码→传输层映射、JDK/Spring Boot 自动兼容约束；产品定名 Weaver · 经纬；评审收口补充：HLC 偏移告警与冲突双版本审计、日志节点总预算热度优先级、DELTA 默认关闭灰度与全快照兜底不可降级、热点分片预案、幂等超限两级校验、适配层只投影、慢 peer 比例告警；评审结论入档第 21 节；配套第 22 节《落地检查清单与维护规则》：权衡共识、分阶段实现重点风险、PR 检查清单、文档先行与故障注入自动跑两条硬规则；补充 §12.4 运维管理后台（控制台）管理平面边界、页面能力、权限与交付阶段；补充 §20.1.1/§20.1.2 编码规范：精细化模块划分与模块内包结构）  
> 适用范围：Service Discovery / 注册中心，临时实例（AP）+ 持久实例与策略（CP）统一接入  
> 约束：本文档是后续 proto 与代码实现的唯一设计基线；涉及冲突的条目以第 2 节裁决表为准。

---

## 1. 目标、范围与核心结论

### 1.1 目标

1. 一个产品同时支持：
   - **AP 临时实例**：高可用、最终一致，靠会话/心跳保活；
   - **CP 持久实例与策略**：强一致，包括持久实例、权重、灰度、命名空间、ACL、配额、熔断策略；
   - **统一接入**：客户端只连接 Discovery Node，不需要感知 AP/CP 和 Raft 拓扑。
2. AP 与 CP 分层隔离：
   - AP 流量（会话、心跳、临时实例注册、变更同步、订阅推送）不进入 Raft；
   - CP 权威数据进入独立 Raft 集群（3/5 节点）；
   - 接入节点通过 CP 缓存/Watch 把 CP 权威数据投影到本地，再与 AP 临时实例合成统一服务视图。
3. 优先安全：
   - 健康状态永不进入 Raft，全部是运行时 AP 状态；
   - CP 强一致读默认使用 `ReadIndex`，`LeaseRead` 仅作为显式可选开关，异常时自动降级；
   - `LocalCacheRead` 是显式低延迟读模式，不作为安全默认值。

### 1.2 非目标（一期不做）

- 不手写 Raft 共识，直接使用成熟实现（JRaft / etcd-raft）；
- 不把海量临时实例或心跳写入 Raft；
- 不做跨地域多活 CP；
- 订阅推送以“完整服务快照”为强制基线与兜底，`DELTA` 增量推送作为正式可选优化（M2 实现），任何异常回退完整快照；
- 不做配置中心/KV；Nacos/Consul 兼容只作为独立适配层（按需，M3 之后），不改变核心协议；
- 不承诺 AP 全局精确配额，不承诺跨节点/跨连接的版本直接比较。

### 1.3 关键规模与 SLA 基线

| 项 | 基线 |
|---|---|
| Discovery 接入节点 | 默认 8 个，可水平扩展 |
| 单接入节点最大 HTTP/2 连接 | 2 万 |
| 集群总临时实例 | 20 万 |
| 多实例复用连接 | 允许，一个客户端连接可承载多个实例和多个订阅流 |
| AP 收敛 P99 | ≤ 3s：源变更提交 → 对端 `appliedChangeId`/视图追平（正常网络与节点存活） |
| 推送延迟 P99 | ≤ 500ms：本节点 `apRev` 推进 → 帧编码发出 → 客户端应用（正常负载） |
| 降级路径 SLO | 不共用 500ms：`MASS_CHURN` 合并窗口（500ms~1s）、`needSnapshot`/快照降级拉取路径单独统计、单独压测定基线（见 13.3） |
| Raft Group | 3 或 5 节点，固定规模，不随接入节点扩容 |
| 会话心跳 | 5s（TTL/3） |
| 会话 TTL | 15s |
| 会话断连宽限期 | 3s |
| 全局 TTL 慢扫描 | 15s |
| 变更日志保留 | 5min 或 50w 条或字节上限（默认 256MB/节点/服务，**主阈值**），先到先截断 |
| Gap 补齐缓冲上限 | 1000 条/每 `(source, service)` |
| 摘要校验周期 | 30s |
| 推送模式 | 完整快照为强制基线；`DELTA`（M2）按能力协商启用，异常回退快照 |
| 幂等表保留 | 8min 或条目上限，先到先 GC |

### 1.4 四类“快照”术语统一（代码类型必须分离）

| 术语 | 用途 | 边界 / proto 对照 |
|---|---|---|
| `InternalApSnapshot` | 集群内部 AP 成员视图快照：节点间同步、bootstrap、gap 补齐升级 | 含 anchor 向量、墓碑、健康 overlay、`prunedThroughSeq` 等内部元数据；**永不下发 SDK**；对应 proto `InternalApSnapshot` / `FetchInternalSnapshot` |
| `ClientServiceSnapshot` | 对外给订阅客户端的合并服务快照 | 过滤墓碑、折叠健康 overlay、投影 CP 策略，不带内部 anchor/幂等表/ACL；对应 proto `ServiceView` / `ServiceSnapshotChunk` |
| `RaftStateMachineSnapshot` | CP 状态机快照（含幂等表） | 仅 Raft 内部使用，对应 JRaft `SnapshotReader` 产出 |
| `SdkDiskSnapshot` | SDK 本地磁盘缓存（可选，默认关闭） | 仅缓存 `ClientServiceSnapshot` + 校验元数据；加载后 `stale`，不参与版本比较与 DELTA 基线（见 10.4） |

代码评审硬约束：四类结构各自独立类型、独立序列化路径；禁止把 `InternalApSnapshot` 对象字段直接透传给 SDK 或复用到推送帧。

---

## 2. 相对原方案的关键裁决

原主设计与冻结协议附录存在若干冲突或口径差异，统一裁决如下：

| # | 原主设计口径 | 冻结附录/前提决议 | 最终裁决 |
|---|---|---|---|
| 1 | 持久实例的主动探测结果作为状态写入 CP 元数据，走 Raft 提交 | 健康状态永不进 Raft，全部为运行时 AP 状态；独立 `CHANGE_TYPE_HEALTH_STATUS` | **健康永不进 Raft**。CP 只保存静态配置和“是否开启探测”的策略；探测结果通过 AP 变更流扩散 |
| 2 | CP 读默认读本地缓存 | 优先安全：默认读模式是 `ReadIndex`；`LeaseRead` 可选；`LocalCacheRead` 低延迟 | **服务端默认 `ReadIndex`**；`LocalCacheRead` 是显式 opt-in 的低延迟模式，可用于 ACL 拦截器缓存等场景；`LeaseRead` 默认关闭 |
| 3 | AP 同步使用 `version + changeId` | `changeId = (epoch, seq)`，按 source 维护 | 采用 `(epoch, seq)` 作为源变更流序号；另设 per-service per-node `apRev` 表示接入节点本地视图版本，二者职责分离 |
| 4 | 订阅推送“推送增量” | 首版推送完整服务快照，带 `(apRev, cpRev)`；增量作为后续优化 | **完整快照推送是强制基线与兜底**；`DELTA` 增量推送是正式可选优化（M2 实现），仅在能力协商、基线匹配、增量链完整且更省流量时启用，任何异常一律回退完整快照 |
| 5 | 心跳超时先标记不健康，延迟删除 | 会话关闭进入 3s 宽限期，宽限期后删除；TTL 慢扫描 15s 兜底删除 | 采用附录的 **fast path（断连宽限 3s）+ slow path（TTL 15s 扫描）**；健康翻转由独立健康状态更新/探测触发，不把心跳超时与健康状态混为一谈 |
| 6 | 墓碑固定保留时长（原实现/讨论中出现过 60s） | 墓碑跟随变更日志保留，日志截断时同步清理 | **墓碑与 origin 变更日志同生命周期**（5min 或 50w 条），不设固定 60s |
| 7 | CP 支持 Linearizable 读 | 默认 `ReadIndex`；`LeaseRead` 可选 | 将原“强一致读”统一落到 **`ReadIndex`**；`LeaseRead` 仅在开关打开且租约有效时使用 |
| 8 | 客户端一条长连接复用注册、心跳、订阅、拉取 | 新增 `OpenSession` bidi 流承载注册/心跳/会话绑定；`Subscribe` 为独立 server-stream，逻辑隔离 | 一条 HTTP/2 连接上：**`OpenSession` bidi + 独立 `Subscribe` server-stream + 快照/拉取 RPC**，逻辑流隔离，互不阻塞 |
| 9 | 推送带版本号，客户端比较版本丢弃旧消息 | `apRev` per-service per-node；`cpRev` 为 Raft `appliedIndex`；二元组仅在同节点同连接内有去重意义；SDK 切换节点/重连后丢弃旧二元组 | 按 **(apRev, cpRev) 二元组、仅同节点同连接去重**；重连/切换节点直接以首帧快照为基线 |
| 10 | 合并视图“健康标记、权重以 CP 策略为准” | 健康状态属于 AP | **健康以 AP overlay 为准；权重/灰度/熔断等策略以 CP 为准**；实例归属由 AP/CP 各自维护，合并时按明确优先级投影 |
| 11 | 配额未明确 | 单服务实例上限是接入节点本地限流，不是全局精确配额；全局配额需 CP 策略层预校验 | 按附录执行：**本地硬限流 + CP 策略预校验**；文档明确不保证 AP 全局精确配额 |
| 12 | 节点间同步失败加有限重试 | Gap 在保留窗口内拉增量，超出窗口拉快照；缓冲溢出升级快照 | **有限重试 + 无进度/截断/溢出升级快照**；禁止无限重试导致风暴 |
| 13 | 成员管理“轻量 Gossip” | SWIM/Serf 实践 | **升级为 SWIM 风格**：`incarnation` 反驳、直接探测 + 间接探测、SUSPECT 不驱逐、仅 DEAD 触发源不可达处理 |
| 14 | 健康探测仅列 M3 待细化 | 指派探测节点执行，结果只走 AP | **rendezvous hash 指派 + 阈值防抖 + 接管保持最后状态 + CAS/HLC 收敛 + 无节点不误摘**，见 8.6 |
| 15 | SDK 仅内存缓存 | — | **可选本地磁盘快照缓存**，仅用于控制面不可达/进程重启兜底，加载后标记 stale，不参与版本比较与 DELTA 基线 |
| 16 | 无生态兼容 | — | **独立适配层**（HTTP OpenAPI / blocking query / DNS SRV / Nacos、Consul 只读优先 / xDS 可选），不改核心协议、不绕过所有权；配置中心/KV 不在一期范围 |
| 17 | 节点重启仅靠心跳/变更事件被动感知新 epoch | 评审 P0-1：需显式 epoch 通告 + 不可回退 | **启动 epoch announce 控制帧**（`AnnounceEpoch` / `ClusterSync` 握手帧携带 AP epoch）；对端收到即 `resetSourceForNewEpoch` + 按 source 拉 `InternalApSnapshot`；epoch 禁止回退：`dataDir` 丢失导致新 epoch 小于集群已记录值时**拒绝加入**，运维以新 `nodeId` 加入（见 7.7） |
| 18 | 健康 overlay 仅按 `(instanceKey, healthSourceNodeId)` 记录 | 评审 P0-2：需明确多记录收敛与失效规则 | **同一 `instanceKey` 多条健康记录：HLC 最新优先，HLC 相等按 `healthSourceNodeId` 字典序 tie-break**；翻转事件归属探测节点 `(epoch, seq)`；探测节点 DEAD / epoch 变更 → 其 UNHEALTHY overlay 失效，随下一次 source 快照对齐清理（4.4 / 8.6 一致） |
| 19 | 只约定源端墓碑随日志截断 | 评审 P0-3：接收端墓碑无水位会永久多墓碑 | **接收端墓碑 GC 闭环（方案 A）**：`ChangeBatch` / `ServiceDigestResponse` 携带源端 `prunedThroughSeq`；接收端 prune 本地 `seq <= prunedThroughSeq` 的墓碑与已截断区间元数据 |
| 20 | 摘要不一致后“先增量再快照”但缺 anchor | 评审 P0-4：需固化修复输入 | **方式一**：`ServiceDigestResponse` 返回 anchor 向量与 `prunedThroughSeq`；按 anchor 差值拉增量（窗口内），窗口外/gap 拉 `InternalApSnapshot`；由 `nodeId` 字典序较小者发起，单服务 single-flight |
| 21 | SWIM 时间参数分散描述 | 评审 P0-5：需固化状态裁决 | **直接+间接失败 → SUSPECT；SUSPECT 持续 3s → DEAD；DEAD 谣言传播保留窗口 6s**；同一 `(upEpoch, incarnation)` 下状态按严重度合并（DEAD > SUSPECT > ALIVE）；更高 `incarnation`/`upEpoch` 的 ALIVE 反驳 SUSPECT/DEAD，并**取消待执行驱逐任务**（见 5.1） |
| 22 | Resume 失败返回 `SESSION_NOT_FOUND` | 评审 P0-6：握手语义固定 | **resume 失败：服务端直接新建会话，`HelloAck.resumed=false`、`code=OK`**；`resumeToken` 每次 resume 轮换、旧 token 立即失效；并发 resume 以服务端最新 token 为准 |
| 23 | 单一“延迟”指标 500ms | 评审 P0-7：需拆分两条 SLO | **拆为 AP 收敛 P99（≤3s）与推送延迟 P99（≤500ms）**；`MASS_CHURN`/快照降级路径单独降级 SLO（见 1.3 / 12.1 / 13.3） |
| 24 | 推送表述存在“始终完整快照”歧义 | 评审整体结论 | 统一表述为“**完整快照是强制基线与兜底**”；存在 `needSnapshot` 轻量通知 + 客户端主动拉取、`MASS_CHURN` 降级路径，**不得表述为“始终推送完整快照”** |
| 25 | M1 单里程碑过重 | 评审 P2-1 | **拆为 M1a（单节点：会话/心跳/AP 状态/推送链路/SDK 基础）与 M1b（多节点：同步/SWIM/摘要对齐/发版风暴基础）**，见第 15 节 |
| 26 | 快照术语多义 | 评审 P2-2 | 统一为 `InternalApSnapshot` / `ClientServiceSnapshot` / `RaftStateMachineSnapshot` / `SdkDiskSnapshot`，见 1.4；代码类型分离 |

---

## 3. 总体架构

### 3.1 分层架构

```
客户端 SDK（Java 8+；普通 Java / Spring / Spring Boot）
    │  gRPC over HTTP/2（一条连接复用）
    ▼
Discovery Node 接入层（8 节点水平扩展）
    ├─ Session / Heartbeat 模块：OpenSession bidi、会话绑定、宽限期、TTL
    ├─ AP 模块：临时实例状态、origin change log、per-source anchor、Gap 补齐、快照对齐、墓碑、摘要
    ├─ CP Proxy / Watch 模块：CP 写转发、Watch 缓存、ReadIndex/LocalCacheRead/LeaseRead
    ├─ 合并视图模块：CP 持久实例 + AP 临时实例 + 健康 overlay + 策略投影，生成 (apRev, cpRev) 快照
    ├─ Push Engine：订阅管理、完整快照推送（强制基线）、DELTA 增量推送（M2，可选优化）、needSnapshot、背压与合并
    ├─ Cluster Member：Discovery 成员 Gossip、Raft 成员视图
    └─ 公共能力：限流、ACL、指标、日志、管理 HTTP
    │
    ├────────────── AP 对等网络（异步、最终一致）──────────────┐
    │  AnnounceEpoch 启动通告 / ClusterSync 实时流 / PullChanges 区间补齐 / InternalApSnapshot 对齐 / ServiceDigest 摘要 / Gossip 成员
    │
    └────────────── CP 权威通路（强一致）──────────────────────┘
       CP 写转发 → Raft Leader → 日志复制/提交/apply → Watch 下发到所有 Discovery Node 缓存

Raft 权威集群（独立 3/5 节点，只存 CP 元数据，不承接客户端长连接）
```

### 3.2 两种部署形态

1. **物理分离（生产推荐）**：
   - Discovery Node 与 Raft 节点独立进程/独立资源池；
   - Raft 使用独立 CPU、内存、磁盘与网络；
   - Discovery 节点扩容不影响 Raft 规模。
2. **混合部署（中小集群）**：
   - 同一进程同时具备 Discovery 能力和 Raft Peer 能力；
   - 必须做线程池、队列、磁盘、指标隔离；
   - AP 推送/心跳/同步不能阻塞 Raft apply 和 Raft RPC。

### 3.3 数据流原则

- 写临时实例：客户端 → `OpenSession` → 源 Discovery 节点分配 `(epoch, seq)` → 本地应用并异步广播 AP 变更；
- 写 CP：客户端 → 任意 Discovery 节点 → 转发 Raft Leader → 提交 apply → Watch 回传播 → 本地 CP 缓存更新；
- 读/订阅：客户端 → 任意 Discovery 节点 → 合并视图（本地 CP 缓存 + AP 视图）→ 快照/推送；
- 健康状态：服务端探测节点（M3）与实例生命周期 → AP 健康 overlay → 产生独立健康翻转事件（`CHANGE_TYPE_HEALTH_STATUS`）→ AP 同步扩散；永不进 Raft；**阶段 0/M1 不做客户端健康上报帧**。

---

## 4. 数据模型与版本体系

### 4.1 标识与键

| 概念 | 定义 |
|---|---|
| `namespace` | 租户/环境隔离单元 |
| `group` | 逻辑分组 / 别名（如 default、gray、tenant-a），必填非空；空值/缺失直接拒绝，不同 group 完全隔离 |
| `serviceKey` | `(namespace, group, serviceName)`；cluster 为实例级属性，不参与服务键与分片 |
| `instanceKey` | `(serviceKey, host, port)`，自然唯一键 |
| `instanceId` | 源节点分配的可追踪 ID（非业务唯一键，重注册可变化） |
| `sourceNodeId` | 接收并拥有临时实例会话的 Discovery 节点 ID |
| `epoch` | 源节点启动代次（AP 变更流）；节点重启一定变大；持久化 `dataDir/epoch`，取 `max(nowMs, prev+1)` 或本地持久自增序列 |
| `upEpoch` | 成员/进程代次：节点重启或重新加入成员视图时递增，用于 Gossip 成员新旧比较；与 AP 变更流 `epoch` 分离维护 |
| `incarnation` | SWIM 存活反驳计数：节点被标记 SUSPECT/DEAD 时递增以反驳；不改变 `upEpoch`，更不改变 AP `epoch` |
| `seq` | 某个 `(sourceNodeId, epoch, serviceKey)` 内单调递增，只在状态迁移事件时分配 |
| `changeId` | `(epoch, seq)` |
| `apRev` | 每个 `(serviceKey, DiscoveryNode)` 本地单调递增，AP 投影变化时递增 |
| `cpRev` | Raft 全局 `appliedIndex`，单调递增；Discovery 本地值等于其 CP 缓存已应用的 `appliedIndex` |

### 4.2 实例记录（AP）

逻辑字段：

- 身份：`instanceKey`、`instanceId`、`serviceKey`；
- 归属：`durability = EPHEMERAL`、`sourceNodeId`、`epoch`、`seq`、`sessionId`；
- 业务元数据：`version`、`labels`、`zone/region`、`protocol` 等自定义 map；
- 事件版本：`eventTime = (physicalMs, logical)`（源节点 HLC 生成），用于跨 source 的 LWW 冲突裁决；
- 生命周期：`lastHeartbeatMs`（**只在源节点本地保存**，不随心跳复制）、注册时间、会话绑定；
- 墓碑：`deleted`、`deleteReason`、删除事件版本、删除源信息。

说明：

- AP 侧**不承载 `weight`**：注册消息不携带权重（proto `InstanceRegistration` 无 weight 字段），实例权重只来自 CP 策略（持久实例实例级权重 / 服务默认权重），由合并视图投影；
- 重复注册幂等与批量语义（实现硬约束）：
  - 相同会话 + 相同 `instanceKey` + 标准化后内容完全一致 → 视为幂等续租/确认，**不分配 `seq`、不产生变更事件**，返回既有 `instanceId` 与接受结果；
  - 相同 `instanceKey` 但内容变化（元数据、protocol、zone、region、version 等）→ 分配 `seq` 并写入 `CHANGE_TYPE_METADATA_UPDATE` 事件；
  - 批量注册逐实例裁决：允许部分成功，`RegisterAck.results[]` 必须逐条返回 `accepted/code/message/instanceId`，客户端不得把整帧失败重试当作唯一语义；
- `sessionId` 不出现在 `InstanceRegistration` 中：实例与会话的绑定由承载该 `OpenSession` 流隐式决定，注册/注销/心跳均作用于当前流所属会话（重连/换流即自然解绑）；
- 健康状态不是实例记录的静态字段，而是独立 overlay，见 4.4；
- 临时实例不持久化到本地磁盘；节点重启后 AP 内存表为空，客户端重连重注册，旧 epoch 由新 epoch 快照对齐清理。

### 4.3 CP 权威元数据

Raft 状态机维护（集中在 CP）：

1. Namespace 配置；
2. Service 配置与策略：默认权重、灰度规则、路由标签、熔断开关、配额上限、是否开启主动健康探测；
3. 持久实例（`durability = PERSISTENT`）：实例端点、启用状态、版本、元数据、实例级权重/配置覆盖；
4. ACL：主体、角色、命名空间/服务级权限；
5. 配额策略；
6. 幂等记录表 `idempotencyKey → 原始业务结果`（随状态机快照持久化）；
7. Raft 元数据：`appliedIndex`、快照、日志。

**不入 CP**：临时实例、会话、心跳、任何健康状态、运行时探测结果、AP 变更日志。

### 4.4 健康状态（独立 AP overlay）

- 独立变更类型：`CHANGE_TYPE_HEALTH_STATUS`；
- 数据：`instanceKey`、`status = HEALTHY | UNHEALTHY`、`probeTimeMs`、`healthSourceNodeId`、`epoch`、`seq`；
- 只在健康状态发生翻转（HEALTHY ↔ UNHEALTHY）时分配 `seq` 并写入 origin 变更日志；
- 稳定状态重复探测、重复心跳不分配 `seq`、不产生变更事件、不推送；
- 健康 overlay 与实例归属元数据分离：健康更新不能覆盖实例的归属、元数据、权重等字段；
- 健康状态通过 AP 同步扩散；可在内部快照中携带并在客户端快照中折叠到实例视图；永不做 CP 写，永不进 Raft；
- 初始状态：新注册实例默认 `HEALTHY`；后续仅由服务端探测节点翻转（M3）；阶段 0/M1 不接受客户端健康上报；
- 健康 overlay 按 `(instanceKey, healthSourceNodeId)` 记录；实例被删除后 orphan overlay 按 TTL/GC 清理，不误删另一来源对同一端点的健康状态。
- **阶段 0 / M1a / M1b 不做客户端健康主动上报帧**：健康翻转只由服务端探测节点驱动（M3 完整闭环）；M1 仅实现 overlay 数据结构、独立变更类型与内部同步语义，验收不包含“客户端上报健康”。

**健康 overlay 收敛模型（P0-2，4.4 与 8.6 共用同一规则）**：

1. 每条健康记录字段：`(instanceKey, healthSourceNodeId, status, eventTime=HLC, probeNodeEpoch, probeNodeSeq)`；`healthSourceNodeId` 即产出该记录的探测节点，`(epoch, seq)` 为该翻转事件在探测节点 origin 日志中的位置（健康翻转归属探测节点的流）；
2. 同一 `instanceKey` 存在多条健康记录时的合并/裁决：
   - 先比较 HLC `eventTime`，**最新（最大）者胜出**；
   - HLC 完全相等时，按 `healthSourceNodeId` 固定字典序（较大者胜出）做 tie-break，保证所有节点结果确定一致；
   - 合并结果只在客户端合并视图投影时折叠（9.1），内部快照保留多来源记录；
3. 健康翻转事件写入**探测节点自己**的 `(epoch, seq)` origin 变更日志并随 AP 流同步；不写入被探测实例所属 source 的日志；
4. 探测节点失效：当 `healthSourceNodeId` 被 SWIM 判 DEAD 或该节点换了新 `epoch`（重启/源下线）：
   - 该探测节点产出的 `UNHEALTHY` overlay 全部失效（合并视图不再采用其不健康结论，回落到其它来源或默认 `HEALTHY`）；
   - 失效记录随下一次该探测节点的 source 快照对齐 / 旧 epoch 清理统一清除，不单独依赖 TTL；
   - 若该节点实际仍存活（假死恢复，同一 `epoch`），按 5.2 走 source 恢复 + 基线快照对齐取回其 overlay；
5. `healthSourceNodeId` 是内部字段：不在 `ClientServiceSnapshot` 中暴露（9.1 第 7 条），仅用于内部快照/内部同步与排查。

### 4.5 版本与冲突裁决

1. **流内顺序**：同一个 `(sourceNodeId, serviceKey)` 内使用 `(epoch, seq)` 严格定序；`seq` 连续、仅在状态迁移事件递增。
2. **新 epoch**：收到新 epoch 视为全新流，丢弃旧 `appliedChangeId`，清理该 source 的旧 epoch 记录/健康/墓碑，触发该 `(source, service)` 的基线快照对齐。
3. **跨 source 冲突（同一 `instanceKey`）**：使用 HLC 事件版本 LWW：
   - 比较 `(physicalMs, logical, sourceNodeId, tombstoneFlag)`；`tombstoneFlag=1` 在完全相同时优先；
   - 新注册/元数据更新/删除/健康翻转都携带事件版本；
   - 墓碑会覆盖更旧的注册/更新，防止分区恢复后旧数据复活；
   - 更新的事件版本比当前墓碑新时，允许覆盖墓碑（防止墓碑误删新注册）。
4. **时钟假设与边界（评审收口）**：
   - 集群节点要求 NTP 对时，最大漂移应远小于墓碑保留窗口（5min）；
   - HLC 保证单节点内单调；检测到时钟回拨/漂移超阈值时上报指标 `hlc_clock_offset_ms` 并分级告警（阈值见 §18）；
   - **偏移采样口径**：本节点通过 Gossip/心跳携带本地 HLC 当前物理时间戳，对端回执携带其物理时间，双方计算 `localPhysical - peerPhysical`，对多个对等样本取**中位数**作为 `hlc_clock_offset_ms`（避免单一对等节点误差放大）；不依赖容器/宿主机是否安装 NTP 客户端（NTP 可用时作辅助校验）；HLC 自身保证本地单调，偏移值只用于告警与触发冲突审计；
   - **偏移超阈值冲突审计（不静默覆盖）**：跨 source 同 `instanceKey` 冲突且本地 HLC 偏移超过告警阈值时，主视图仍按 LWW 收敛，但必须额外写一条**双版本冲突审计日志**（保存被覆盖版本与胜出版本的 `eventVersion / sourceNodeId / payload`），只读、不进 Raft、按审计策略保留，用于排查与追溯；
   - **语义声明**：AP 跨 source 冲突裁决是「最终一致的取舍」，不是强一致事务；业务**不得**依赖跨 source 的 LWW 结果做强一致业务判断（例如并发更新同一实例元数据的互斥语义）。
   - **对外承诺口径**：AP 跨 source 的并发更新**不保证「先写先赢」**，只保证最终收敛一致；业务若需要「同一实例并发更新元数据」的互斥语义，应改用 **CP 持久实例 + 版本号（CAS / expectedVersion）** 控制，而不是依赖 AP 的 LWW。

---

## 5. 集群成员与拓扑

### 5.1 Discovery 对等成员（AP 集群，SWIM 风格）

- 启动：静态种子列表引导加入；节点重启/重新加入时递增 `upEpoch`；
- 运行：采用 **SWIM 风格（Serf 实践）** 的成员管理与故障检测，不使用“固定 3 次失败直接判死”的简单心跳计数；
- 成员字段：`nodeId`、`address`、`upEpoch`、`incarnation`、`status = ALIVE | SUSPECT | DEAD`、最后探测时间；
- 状态机（时间参数固化，均可在第 18 节配置）：
  - **直接探测**：每周期（`gossip_interval=1s`）选 1 个成员发 ping，等待 `probe_timeout=500ms`；
  - **间接探测**：直接探测超时后，随机选 `K=2` 个其它成员请求代为 ping 目标，任一成功即视为存活；
  - 直接 + 间接均失败 → 标记 **SUSPECT**，并 gossip 该 SUSPECT 证据（记录进入 SUSPECT 的时间）；
  - SUSPECT 持续满 **3s** 且未被反驳 → 标记 **DEAD** 并 gossip 该死亡证据；
  - **DEAD 谣言传播保留窗口 6s**：从标记 DEAD 的时刻起，6s 内继续在 Gossip 中传播该死亡证据；到期后不再主动传播该证据（本地成员状态仍保留 DEAD，直到该节点以更高代次重新加入或运维清除）；用窗口而非单一超时阈值，避免“DEAD 判定”和“谣言传播”共用一个计时器产生抖动；
- 状态裁决（合并规则，所有节点必须实现一致）：
  - 比较顺序：先 `upEpoch`，再 `incarnation`，大者胜出；代次更高者的状态覆盖低代次状态（例如更高 `upEpoch` 的新进程 ALIVE 覆盖旧 DEAD）；
  - 同一 `(upEpoch, incarnation)` 下按严重度合并：**DEAD > SUSPECT > ALIVE**（标准 SWIM 语义）。这样任一节点判出的 SUSPECT/DEAD 证据不会被另一节点的同代次 ALIVE 直接抹掉，必须先由被怀疑节点自己递增 `incarnation` 来反驳；
  - 反驳：被标记 SUSPECT/DEAD 的成员收到相关证据后**递增 `incarnation`** 并广播 ALIVE；其他节点收到更高 `incarnation`（或更高 `upEpoch`）的 ALIVE 即撤销 SUSPECT/DEAD 并回到 ALIVE；低代次消息一律丢弃；
  - 过期证据：Gossip 消息携带发送时间戳，超出 DEAD 谣言保留窗口（6s）后到达的 DEAD 证据丢弃，避免陈旧证据复活；
  - DEAD 成员在死亡信息传播窗口内可用更高 `incarnation` 反驳并重新加入；进程重启则递增 `upEpoch`；
  - **`incarnation` 反驳与 AP `epoch` 严格分离**：SUSPECT 反驳只递增 `incarnation`，不改变 `epoch`，不会触发 AP 新 epoch 清理、快照对齐或实例作废；
- 反熵与去重：
  - 每个 Gossip 周期交换成员向量（`nodeId/upEpoch/incarnation/status`），逐成员按上述“状态裁决”规则合并，消息携带发送时间戳，过期证据丢弃；
  - Gossip 消息有界，带 fanout/批大小限制，积压不影响心跳与 AP 同步；
- 默认参数：gossip 周期 1s、直接探测超时 500ms、间接探测 K=2、SUSPECT 持续 3s 转 DEAD、DEAD 谣言传播保留窗口 6s，均可配置（见第 18 节）；
- 每个节点本地知道：哪些是 AP 对等节点、哪些是 Raft Peer；两套成员列表分开维护，不混用；
- 监控：探测 RTT、SUSPECT/DEAD 次数、incarnation 反驳次数（假死信号）、Gossip 队列深度与合并耗时。

### 5.2 节点宕机与源不可达处理

1. **仅 DEAD 触发源不可达处理**：SWIM 判定节点 DEAD 后，存活节点标记该 `sourceNodeId` 不可达；**SUSPECT 阶段不驱逐、不隐藏实例、不改变 AP anchor、不触发源下线宽限**；代码必须在该分支加显式注释，并在单测中重点覆盖“SUSPECT 不产生任何实例下线/清理”；
   - 若 DEAD 成员随后用更高 `incarnation` 成功反驳并重新加入：**必须取消已排期的待执行驱逐任务（取消/失效该 source 的驱逐定时任务，而不只是撤销 DEAD 标记）**；若驱逐已实际执行，则按第 4 步“source 恢复”走基线快照对齐，恢复该 source 记录；
   - 实现要求：驱逐任务真正执行前校验“该 source 仍为 DEAD 且未被更高 `incarnation` 反驳”，不满足则直接放弃；单测覆盖“宽限期倒计时中收到反驳 → 驱逐不执行”。
2. **源下线宽限期**（默认 3s，可配置）后，若仍不可达：
   - 各存活节点独立驱逐该 source 拥有的 AP 临时实例（仅物理上属于该 source 的记录），生成 `SOURCE_DOWN` 本地墓碑；
   - 该墓碑不写入 source 的 origin 日志，属于本地清理动作；
   - 其他 source 已注册的同一 `instanceKey` 若事件版本更新，不受影响；
3. 旧 epoch 的事件在 source 被标记 DEAD 期间一律拒绝/丢弃；
4. source 恢复：
   - **同一 epoch（分区恢复，节点未重启）**：触发 `(source, service)` 基线快照对齐；source 快照中仍存活的记录恢复本地视图，清除该 source 的 `SOURCE_DOWN` 本地墓碑；其他 source 更新的事件按 LWW 保留；
   - **新 epoch（节点重启）**：旧 epoch 数据/墓碑全部丢弃；接受新 epoch 基线快照（通常为空，表示旧临时实例作废）；客户端重连并重新注册；
5. 节点之间的网络分区期间，AP 仍允许各自接收注册和心跳（可用性优先），分区恢复后通过 Gap 补齐/快照/摘要收敛。

### 5.3 Raft Group（CP 权威组）

- 成员固定 3 或 5 节点；
- 成员变更走 Raft Joint Consensus；
- Leader 负责 CP 写、ReadIndex 协调、Watch 流下发；
- Discovery 节点通过 CP Proxy 感知 Leader 地址变化，Watch 自动重连到新 Leader；
- Raft 只管 CP 元数据，AP 业务完全不受 Raft 选主影响。

---

## 6. 通信协议设计

### 6.1 协议通用约定

- 传输：gRPC / HTTP/2；内部节点间可启用 mTLS；
- 协议版本：每个请求/流首帧携带 `protocolVersion`；**所有内部 RPC（ClusterSync / PullChanges / FetchInternalSnapshot / ServiceDigest / Gossip / Ping / AnnounceEpoch）同样携带 `protocol_version`**；服务端同时兼容当前版本与上一版本；proto3 未知字段忽略；滚动升级期间新旧节点混跑以请求/握手帧携带的版本协商；
- 请求关联：`requestId`（客户端生成 UUID）+ `traceId`；
- 超时与重试：
  - 读/快照请求：指数退避 + 超时；
  - CP 写：客户端必须使用稳定 `idempotencyKey` 重试；
  - AP 拉取：有限次数，无进度/截断/超时升级快照；
- 消息上限：单帧默认 1MB（可配置），超限必须分片；
- 优先级：心跳/会话控制 > CP 强一致读写 > 快照/普通查询 > 增量同步/摘要；
- 流隔离：`OpenSession`、`Subscribe`、快照拉取、内部同步分别位于独立 HTTP/2 stream，任何一条流阻塞不能影响其他逻辑流。

### 6.2 客户端侧 RPC 契约

| RPC / 流 | 类型 | 用途 | 主要字段 |
|---|---|---|---|
| `OpenSession` | bidi stream | 会话载体：注册、注销、心跳、会话恢复 | `Hello{protocolVersion, clientId, capabilities}/HelloAck{..., capabilities, pushMode}`、`Register/RegisterAck`、`Deregister/Ack`、`Heartbeat/Ack`、`Error` |
| `Subscribe` | server stream | 订阅服务视图 | 请求：`serviceKey`、`protocolVersion`、可选 `pushMode`（SNAPSHOT_ONLY / SNAPSHOT_AND_DELTA）、可选 `knownApRev/knownCpRev`；响应：首帧完整快照，后续 `SNAPSHOT` 或 `DELTA` 推送帧（受能力协商约束） |
| `FetchServiceSnapshot` | server stream（分片） | 主动拉取客户端合并视图快照 | `serviceKey`、分片 `snapshotId/chunkIndex/chunkCount/checksum`、元数据 `(apRev, cpRev)` |
| `CpWrite` | unary/stream | CP 写请求代理 | `operation`、`payload`、`idempotencyKey`、`requestHash`、`requestedConsistency` |
| `CpRead` | unary | CP 强一致/缓存读 | `query`、`consistency = READ_INDEX / LOCAL_CACHE / LEASE` |
| `ListServices` | unary | 服务列表/发现 | 分页、过滤条件 |
| `Admin*` | HTTP + RPC | 运维管控 | 服务、实例、权重、策略、配额、ACL、成员、Raft 状态 |

### 6.3 `OpenSession` 帧设计

**客户端 → 服务端**：

- `Hello{protocolVersion, clientId, capabilities[], resumeSessionId?, resumeToken?}`：`capabilities` 声明客户端支持的推送能力（如 `PUSH_DELTA`、`CHUNKED_DELTA`）、批量心跳能力等；服务端按“客户端能力 ∩ 服务端能力”协商；
- `Register{requestId, instances[]}`：每个实例包含 `serviceKey`、`host/port`、元数据等；**不携带 `sessionId`，实例由当前 `OpenSession` 流隐式绑定会话**；仅临时实例走会话注册；单帧建议最多 1000 个实例（可配置），大清单分帧流水线发送；批量注册逐实例裁决（部分成功合法），`RegisterAck.results[]` 逐条返回明细；相同内容重复注册幂等（不分配 `seq`），内容变化产生 `METADATA_UPDATE`；
- `Deregister{requestId, instanceKeys[]}`
- `Heartbeat{instanceKeys[]}`：支持一帧批量上报多个实例；纯续租；
- `Close{}`

**服务端 → 客户端**：

- `HelloAck{sessionId, resumeToken, resumed, heartbeatIntervalMs=5000, ttlMs=15000, graceMs=3000, maxInstancesPerSession, capabilities[], pushMode}`：`pushMode = SNAPSHOT_ONLY | SNAPSHOT_AND_DELTA`；默认为 `SNAPSHOT_ONLY`（即使双方支持，DELTA 实现未启用或服务端降级时也返回 SNAPSHOT_ONLY）；`capabilities` 返回服务端接受的最终能力集合，客户端以该结果为准；
- **Hello / Resume 握手语义（P0-6，固定）**：
  - resume 成功：返回原 `sessionId`、**轮换后的新 `resumeToken``、`resumed=true`、`code=OK`；旧 token 立即失效，客户端必须用新 token 保存**；
  - resume 失败（会话不存在/已过期/节点已重启/epoch 变化/token 不匹配）：**服务端直接新建会话，返回新的 `sessionId` + 新 `resumeToken`、`resumed=false`、整体 `code=OK`**；不在此路径返回独立的 `SESSION_NOT_FOUND` 错误；客户端看到 `resumed=false` 即按“新会话”处理：重新注册全部托管实例并重新订阅；
  - 并发 resume：服务端按 `sessionId` 串行裁决；首个携带当前有效 token 的请求成功并轮换 token，其余并发请求（携带已被替换的旧 token）按 resume 失败处理（新建会话 `resumed=false`、`code=OK`），客户端以各自收到的 `HelloAck` 为准；服务端保证同一时刻仅一个“有效 token”；
  - `SESSION_NOT_FOUND` / `SESSION_EXPIRED` 保留用于流建立后其它帧（如 `Register`/`Heartbeat`）引用已失效会话的场景，不再用于 resume 失败路径；
- `RegisterAck{requestId, results[]}`：逐实例返回接受/拒绝及原因、分配的临时标识；
- `DeregisterAck{requestId, results[]}`：
- `HeartbeatAck{missingInstanceKeys[]}`：若本地已无该实例，提示 SDK 重新注册；
- `Error{code, message, retryable, retryAfterMs}`；错误码包括 `INVALID_ARGUMENT`、`UNAUTHENTICATED`、`PERMISSION_DENIED`、`QUOTA_EXCEEDED`、`RATE_LIMITED`、`OVERLOADED`、`SESSION_NOT_FOUND`、`SESSION_EXPIRED`、`UNSUPPORTED_VERSION`、`NOT_LEADER`、`LEADER_UNKNOWN`、`TIMEOUT`、`IDEMPOTENCY_CONFLICT`、`EPOCH_ROLLBACK`（内部通告）；其中 `SESSION_NOT_FOUND/EXPIRED` 不再用于 resume 失败路径（见下文 Hello/Resume 语义）。

### 6.4 推送帧与快照帧

**推送帧 `ServicePush`**：

- 公共头：`serviceKey`、`protocolVersion`、`pushType = SNAPSHOT | DELTA`、`apRev`、`cpRev`、`needSnapshot`、`viewDigest`；
- `needSnapshot`：true 表示服务端队列/内部缓冲异常或无法构造可信增量，客户端必须主动拉取完整快照；
- `viewDigest`：客户端可见服务视图的规范化摘要（字段排序、map 稳定序列化），用于客户端校验应用结果与目标版本一致；
- **SNAPSHOT 帧**：`snapshotId`、`chunkIndex`、`chunkCount`、`checksum`、分片 payload（客户端原子拼接、校验后整体替换本地服务视图）；
- **DELTA 帧**：`deltaId`、`baseApRev`、`baseCpRev`、`chunkIndex`、`chunkCount`、`deltaChecksum`、`added[]`（新增实例完整记录）、`updated[]`（更新实例完整记录）、`removed[]`（`instanceKey`）、`policyChanged` + 变更后的 CP 策略/服务级元数据投影；大增量支持分片；
- 单服务视图内容：实例列表（端点、健康、权重、元数据、durability、启用状态等客户端可见字段），不包含墓碑、内部 anchor、幂等表、ACL 细节。

**推送语义**：

- **完整快照是强制基线与兜底**：首帧订阅、重连、切换节点、能力未协商、增量链缺失、校验失败、`needSnapshot` 时一律发送/拉取完整快照；
- **表述口径**：不得表述为“始终推送完整快照”——正常增量可用时发 DELTA（M2）、过载/异常时发轻量 `needSnapshot` 由客户端主动拉取快照、`MASS_CHURN` 合并窗口按大小择优；完整快照是唯一可信基线与兜底，而不是每帧唯一形态；
- 仅在 `pushMode = SNAPSHOT_AND_DELTA`、客户端基线版本匹配、服务端增量链完整且 DELTA 不大于快照阈值时发送 DELTA（详细规则见 9.5）；
- 客户端收到完整快照后直接覆盖本地该服务视图；收到 DELTA 后按 9.5 的原子应用规则执行，任何失败保留旧视图并立即拉取完整快照；
- 同连接同服务帧由单写者串行发送，允许合并（coalescing）为最新版本；
- 推送队列溢出时不阻塞心跳/CP；标记 `needSnapshot=true` 并丢弃中间积压，客户端立即拉取快照补齐；
- 客户端收到 `needSnapshot=true` 后调用 `FetchServiceSnapshot`，以返回的 `(apRev, cpRev)` 和视图作为新基线（主动拉取一律返回完整快照，不返回 DELTA）。

### 6.5 集群内部协议

| RPC / 流 | 类型 | 用途 | 关键字段 |
|---|---|---|---|
| `Gossip` | unary/bidi | SWIM 成员存活、反驳与反熵 | `protocolVersion`、`nodeId`、`upEpoch`、`incarnation`、`status`、成员向量、消息时间戳；支持 ping/间接探测请求与 ack |
| `Ping` | unary | 直接/间接存活探测 | `protocolVersion`、目标节点、`proxy`、`requesterNodeId` |
| `AnnounceEpoch` | unary | **启动 epoch 通告（P0-1）** | `protocolVersion`、`nodeId`、`apEpoch`、`upEpoch`、`startedAtMs`；响应 `accepted`、`recordedEpoch`、`code`（epoch 回退返回 `EPOCH_ROLLBACK`） |
| `ListServices` | unary | 新节点发现服务、摘要比对目标 | 服务列表、版本 |
| `ClusterSync` | bidi stream | 源节点向对端实时推送 AP 变更（按连接复用，多服务复用）；握手阶段可携带 `EpochAnnounce` 控制帧 | `protocolVersion`、`EpochAnnounce`、`ChangeBatch{sourceNodeId, epoch, changes[], prunedThroughSeq}`；可选 `Ack` |
| `PullChanges` | server stream/unary | Gap 时按区间拉取 | `protocolVersion`、`sourceNodeId`、`serviceKey`、`epoch`、`fromExclusive`、`toInclusive`、`maxCount`；返回 `events[]`、`truncated`、`oldestSeq`、`latestSeq`、`prunedThroughSeq` |
| `FetchInternalSnapshot` | server stream（分片） | 内部基线/bootstrap/gap 升级快照 | `protocolVersion`、`serviceKey`、可选 `sourceNodeId` 过滤、anchor 向量（含各 source `prunedThroughSeq`）、内部完整记录/墓碑/健康 overlay、校验和；与客户端 `FetchServiceSnapshot` 分开命名与结构 |
| `ServiceDigest` | unary | 30s 摘要比对 + 修复输入 | `protocolVersion`、`serviceKey`、`digest`、`apRev`、`cpRev`、anchor 向量、`prunedThroughSeq` |
| CP Watch | Raft client / 内部流 | Discovery 节点同步 CP 状态 | `lastAppliedIndex`、committed entries、snapshot |

**内部快照与客户端快照的差异（代码必须使用两套独立结构，禁止复用同一个对象）**：

- **内部 AP 快照**（`InternalApSnapshot` / `FetchInternalSnapshot`）：包含该服务下所有（或指定 source 的）记录、墓碑、完整归属元数据、健康 overlay、各 source 的 `(epoch, appliedChangeId, prunedThroughSeq)` 锚点向量；
- **客户端合并快照**（`ServiceView` / `FetchServiceSnapshot`）：过滤墓碑、折叠健康 overlay、应用 CP 策略投影、不传 anchor 和内部状态；代码中两者类型分离、序列化路径分离，禁止把内部结构直接透传给 SDK；
- 服务端生成客户端快照时，在服务级版本锁内捕获 `(apRev, cpRev)` 与内容，保证版本二元组与快照内容一致。

### 6.6 生态兼容适配层（按需，不改变核心协议）

**定位与边界**：

- 核心协议仍是 gRPC SDK + 管理 HTTP；兼容适配层是**独立部署的薄适配服务**，只消费 Discovery 的只读/受控内部接口（与 SDK、管理接口同一套权限与审计语义），不直接读写 AP 存储、不直接改 Raft 状态机；
- 适配层有自己的进程、连接池、限流、鉴权、审计与降级开关；过载或故障不得影响核心注册/心跳/订阅/CP；
- 适配层不是 M1/M2 关键路径，按业务需要分期交付（建议 M3 之后）；所有兼容协议必须遵守“临时实例有会话/心跳语义、持久实例走 CP、健康永不进 Raft”的核心约束。
- **只做视图投影，不做二次状态（评审收口）**：适配层不维护自己的注册表副本、不做二次缓存写、不把外部协议数据回写为核心状态；读请求实时投影自核心视图（至多允许请求级/极短期读缓存且严禁反写），写请求只做协议转换后调用核心接口，临时实例会话由核心会话语义承接。

**规划能力**：

| 适配能力 | 方向 | 映射与约束 |
|---|---|---|
| HTTP OpenAPI | 读写 | 服务/实例注册、注销、查询；临时实例必须带 TTL/心跳/会话语义，超时按 AP 会话/TTL 规则清理；持久实例与策略写必须映射为 CP 写（带 `idempotencyKey`）；写接口不得绕过 ACL 与 Leader 二次校验 |
| HTTP blocking query（Consul 风格 `index`） | 读 | `index` 是节点本地不透明视图令牌（编码 `nodeId + (apRev, cpRev)` 或节点单调视图序号），不可跨节点比较；请求携带 `index` 与 `wait`（默认上限 30s）；`index` 与当前不一致、来自其他节点或无法解析时，立即返回当前完整快照与新 `index`；等待期间挂起监听器，数量/时长有界，变化时唤醒并返回完整视图；语义与 SDK“重连/换节点以首帧快照为基线”等价 |
| DNS SRV | 只读 | 独立只读适配服务，输出健康端点集合；DNS TTL 小于 AP 收敛窗口（建议 1~3s）；不承担强一致和实时性保证 |
| Nacos / Consul 协议兼容 | 只读优先 | 覆盖注册查询、实例列表、健康查询等高频只读 API；写入必须映射到 CP 写或标准会话/心跳注册语义，不能直接改 AP 状态；协议差异（如 Nacos 临时实例心跳、Consul agent 注册/check）由适配层状态机承接并落到核心语义 |
| xDS / Service Mesh（可选） | 只读 | 将合并视图投影为 CDS/EDS 等只读资源，延后评估 |
| 配置中心 / KV | 不做 | 明确不属于一期注册中心范围；若未来扩展，应作为 CP 独立模块，不复用 AP 链路 |

**借鉴 Nacos / Consul 的优点**：

- 来自 Consul：SWIM/Gossip 成员管理（Serf 思路）、agent/blocking query 长轮询与 `index` 语义、健康检查与 TTL 模型、DNS/HTTP 多协议接入；
- 来自 Nacos：临时/持久实例双模型、心跳续租与批量上报、命名空间/分组隔离、多协议/多语言适配层思路；
- 不照搬的部分：Nacos 的 CP/AP 混部与配置中心耦合、Consul 的中心化 catalog 假设、以及“全量广播/固定周期健康写”等成本高、语义模糊的做法；核心坚持 AP/CP 分层、健康永不进 Raft、完整快照基线 + DELTA 优化。

**验收要求**：

- 适配层任何接口故障、限流或关闭都不影响核心 AP/CP 与 SDK 路径；
- blocking query 的 `index` 跨节点/非法值返回当前快照而非错误等待；
- 适配层写入的鉴权、审计、幂等与核心接口一致。

---

## 7. AP 链路详细设计

### 7.1 本地写路径

1. 客户端在某 Discovery 节点（source）通过 `OpenSession` 注册临时实例；
2. source 校验会话、配额（本地限流）、参数；
3. source 在服务级锁内原子完成：
   - 分配 `seq = ++lastSeq(epoch, serviceKey)`；
   - 生成 `ChangeEvent{changeId=(epoch,seq), type=REGISTER, instanceKey, payload, eventTime}`；
   - 更新本地 AP 状态；
   - 追加到该 `(sourceNodeId, epoch, serviceKey)` 的 origin 变更日志；
4. source 异步向其他 Discovery 对等节点广播变更；失败进入有限重试/由摘要和快照兜底；
5. 本地 `apRev(serviceKey)` 递增，触发合并视图更新与 Push Engine 推送；
6. 返回 `RegisterAck`。

**只产生状态迁移事件的操作**：

- `REGISTER`（临时实例注册）；
- `DEREGISTER`（显式注销、宽限期超时删除、TTL 删除）；
- `METADATA_UPDATE`（实例元数据变化）；
- `HEALTH_STATUS`（健康翻转）；
- 事务性快照安装/源下线驱逐导致的本地投影变化不分配 origin seq，但递增本地 `apRev`（见 4.1/9.2）。

**不产生事件的操作**：

- 心跳续租；重复上报相同健康状态；重复注册相同内容（幂等处理可直接返回，或按规则忽略旧版本）。

### 7.2 origin 变更日志、保留与墓碑

- 日志粒度：`(sourceNodeId, epoch, serviceKey)`；
- 每条日志记录：`(changeId, type, instanceKey, payload, eventTime, isTombstone)`；
- 保留策略：三阈值，先到先触发截断：
  1. 时间窗口：5 min；
  2. **字节上限（主阈值，P1-5）**：单节点单服务变更日志默认 256MB（可配置），按序列化后的日志条目字节累计；
  3. 条数上限（辅助阈值）：单节点单服务最多 50w 条；
  - 超过任一阈值即截断最旧日志；截断时同步更新并透出 `prunedThroughSeq`（该 seq 及以前的事件与墓碑不再可增量拉取）；单服务字节阈值有硬上限，防止“字节未超但数据结构膨胀”；
  - 超限截断触发告警；**仅对 `appliedChangeId < prunedThroughSeq` 的落后 peer 触发快照同步**，已追平的 peer 不受影响；快照同步仍受 16.6 并发限制（单服务 single-flight + 随机错峰），不产生对端拉取风暴；
  - **节点级总预算与热度优先级（评审收口）**：除单服务三阈值外，单节点所有服务日志总字节设**节点总预算**（默认 4GB 或不超过节点 AP 内存预算的 30%，可配置）；触达节点总预算时按服务热度做优先级：**热点服务优先保留日志，冷服务提前截断**并透出 `prunedThroughSeq`，**禁止一刀切截断全部服务**；热度第一版用**廉价代理**（最近事件活跃度 + 活跃订阅数，O(1) 判定冷热），不做复杂加权评分（内存吃紧时无时间算分）；节点级截断同样触发告警、指标 `ap_change_log_node_budget_trim_total`，并**仅对落后 peer** 触发快照同步；
- 墓碑规则：
  - 删除事件生成 tombstone，跟随变更日志一起保留；
  - 日志截断时墓碑同步清理，不单独设固定 60s；
  - 墓碑包含在内部快照中，保证新节点/长期离线节点 bootstrap 后不会复活旧数据；
  - 客户端视图永远过滤墓碑。
- **接收端墓碑 GC 闭环（方案 A，P0-3）**：
  - 源端在 `ChangeBatch`、`PullChanges` 响应、`ServiceDigestResponse`、`InternalApSnapshot` 的 `SourceAnchor` 中携带 `prunedThroughSeq`；
  - 接收端对每个 `(sourceNodeId, serviceKey)` 记录 `remotePrunedThroughSeq = max(已见值, 本次值)`，并 prune 本地该 source 下 `seq <= remotePrunedThroughSeq` 的墓碑及已截断区间的中间状态；
  - `remotePrunedThroughSeq` 单调不回退；源端换新 epoch 时随旧 epoch 清理一并重置；
  - 目的：避免接收端永久残留多余墓碑、摘要反复不一致触发快照对齐；摘要按 prune 后的内部状态计算，保证双方口径一致。
- 截断影响：
  - 对端 `appliedChangeId` 若早于保留窗口，Pull 返回 `truncated=true`；
  - 对端放弃增量，直接拉取该 `(source, service)` 快照；
  - 监控记录截断次数与最老可用 seq，作为容量/健康告警输入。

### 7.3 实时同步、Gap 判定与补齐

对每个接收节点、每个 `(sourceNodeId, serviceKey)` 维护：

- `appliedChangeId = (appliedEpoch, appliedSeq)`；
- 当前处理状态：`LIVE | GAP_BUFFERING | SNAPSHOT_SYNCING`；
- `GapBuffer`：有界 `TreeMap<seq, ChangeEvent>`（上限 1000 条）。

**接收一条实时变更的判定顺序**：

1. `incoming.epoch > localEpoch`：判定全新流；
   - 清空该 source 的旧 epoch 状态/anchor/缓冲；
   - 本地旧 epoch 记录、健康、墓碑按新 epoch 规则失效；
   - 进入 `SNAPSHOT_SYNCING`，发起该 `(source, service)` 基线快照对齐；期间实时事件进缓冲（有界）；
   - 快照安装后设置 anchor，回放 `epoch` 相同且 `seq > anchor` 的缓冲事件；
2. `incoming.epoch < localEpoch`：旧 epoch 事件，丢弃；
3. `incoming.epoch == localEpoch`：
   - `incoming.seq <= appliedSeq`：重复/旧事件，丢弃；
   - `incoming.seq == appliedSeq + 1`：直接按序应用，更新 anchor，重新计算 `apRev`，触发推送；
   - `incoming.seq > appliedSeq + 1`：进入 Gap 补齐流程；
4. 若当前处于 `GAP_BUFFERING` 或 `SNAPSHOT_SYNCING`，实时事件先进入缓冲；缓冲溢出直接升级快照。

**Gap 补齐流程（`changeId > applied + 1`）**：

1. 对该 `(source, service)` 开启临时缓冲队列（上限 1000 条）；
2. 后续实时变更入缓冲，不直接应用；
3. 调用 `PullChanges(fromExclusive=applied, toInclusive=latest-1 或按需最大值)`；
4. 拉取结果处理：
   - `truncated=true` 或区间已不在保留窗口：放弃增量，升级快照；
   - 返回事件按 seq 严格顺序应用，更新 `appliedChangeId`；
   - 拉取失败/超时/空返回且无进度：有限重试（默认最多 3 次或总时长 5s），仍无进度则升级快照，避免无限重试；
5. 区间应用完成后，按 `seq` 顺序回放缓冲队列；
   - 回放中再次出现 gap：回到步骤 1 重新拉取（需限制累计轮次，超过升级快照）；
   - 回放结束且缓冲无缺口：关闭缓冲，恢复 LIVE；
6. 缓冲溢出，或预估 gap 过大（如 >2000 条 / 超过服务当前记录数一定比例），或补齐追不上实时速率（缓冲使用 >80%）：放弃增量流程，直接拉取快照，重置 anchor 为快照锚点；事件批量应用、统一更新 `apRev` 与触发推送；
7. 任何快照升级期间，实时事件进入缓冲；快照安装后丢弃 `seq <= anchor` 的事件，回放 `seq > anchor` 的事件；
8. 所有状态迁移、快照安装、驱逐事件都按服务级原子更新，并递增本地 `apRev`；
9. Gap 拉取响应或实时批次携带的 `prunedThroughSeq` 大于本地已 prune 水位时，按 7.2 触发接收端墓碑 prune（单调推进，不回退）。

### 7.4 Bootstrap 与快照对齐

**触发场景**：

- 节点首次上线；
- 节点长期离线后重新加入；
- 收到新 epoch；
- 摘要校验不一致且无法通过增量修复；
- Gap 日志截断、缓冲溢出、拉取无进度。

**流程**：

1. 选择一个健康对等节点（或指定 source 的拥有节点），请求内部 `FetchInternalSnapshot`；
2. 快照包必须包含：
   - 该服务下所有（或指定 source 的）`(sourceNodeId, epoch, appliedChangeId)` 锚点向量；
   - 快照生成时刻对应的实例视图（内部快照包含墓碑、完整元数据、健康 overlay）；
   - `snapshotId`、校验和、生成时间；
3. 服务端在读取快照时，对该服务加版本锁或使用不可变版本快照，保证“实例视图”与“锚点向量”是同一原子切割；
4. 接收端在服务级锁内原子替换对应 scope 的状态：
   - 全量 bootstrap：替换该服务 AP 视图，anchor 全部设为快照锚点；
   - 单 source gap 升级：仅替换该 source 在服务内的贡献，其他 source 状态不动；
5. 设置 anchor 后，放行实时流：
   - 早于/等于锚点的变更丢弃；
   - 锚点之后的变更正常按 `(epoch, seq)` 校验/补齐；
6. 快照失败可选择另一个健康对等节点重试（拉取侧 **jitter + 指数退避**，默认 base 200ms / max 30s）；仍失败则保持旧视图并持续告警，不部分应用损坏快照（校验失败直接丢弃）；
7. 服务端快照生成 **single-flight**：同一 `(serviceKey, 目标 scope)` 并发到达的多个 `FetchInternalSnapshot` 请求合并为一次生成（其余等待复用结果/分片重放）；服务端限制每节点快照并发与每客户端拉取并发（超限返回可重试 `RATE_LIMITED/OVERLOADED + retryAfterMs`），防止 `needSnapshot`/MASS_CHURN 引发拉取风暴。

**客户端快照**：从本地合并视图服务端获取，使用 `(apRev, cpRev)` 和内容版本锁原子生成，客户端整视图替换。

### 7.5 摘要校验与 Anti-Entropy

- **定位（团队共识）**：摘要校验是**兜底发现机制**，不是主同步链路——正常收敛依赖实时流 + Gap 补齐/快照对齐；摘要只负责发现静默丢失、事件错误应用、状态漂移，只有不一致时才触发修复，禁止把摘要当作主同步手段；
- 周期：每 30s 对每个服务做一次摘要；
- 摘要计算对象：内部 AP 视图（记录、墓碑、健康 overlay、source anchor 向量）；
- 序列化规则：字段按固定顺序排序，map 按 key 稳定排序，数值/时间格式固定，禁止使用不稳定哈希；
- 比对策略（发起规则固定，P1-6）：
  - 节点按服务选择对等节点比对（随机/按分片轮转），**仅由 `nodeId` 字典序较小的一方在比对不一致时发起对齐**，另一方不发起，避免双向同时修复互相踩踏；`nodeId` 较大一方只记录指标/告警（或向对方发送修复提示信号），等待对方发起；
  - 同一服务同一时刻最多 1 个对齐任务（**single-flight**）；对齐任务带随机 jitter 与指数退避，失败重试上限后等待下一摘要周期；
  - 摘要不一致的修复输入（P0-4，方式一）：`ServiceDigestResponse` 返回该节点该服务的 **anchor 向量**（各 source 的 `epoch / appliedSeq / prunedThroughSeq`）与 `apRev/cpRev`：
    1. 逐 source 比较 anchor：本地落后、落后区间仍可拉取（对端 `oldestSeq <= local.appliedSeq + 1`）且未跨 `prunedThroughSeq` → 调用 `PullChanges` 按 anchor 差值拉增量并应用；
    2. 跨 epoch、落后超出保留窗口、或 anchor 相同但摘要不同（本地状态损坏/错误应用）→ 对该 source（或整服务）拉取 `FetchInternalSnapshot` 做快照对齐；
    3. 增量/快照修复后重算摘要；仍不一致则升级为整服务快照对齐并持续告警；
  - 对齐目标优先选择摘要版本（`apRev`/anchor`）更新的对等节点；对齐过程中不阻塞本地读写，不阻塞心跳；
- 摘要校验用于发现“静默丢同步、错误应用、长期分区恢复”的不一致；正常同步链路不依赖摘要。

### 7.6 会话、心跳与临时实例生命周期

**心跳策略**：

- 周期：客户端固定 5s（TTL/3）；
- TTL：15s；
- 一帧可携带多个实例（批量心跳）；
- 心跳是纯续租：只更新源节点本地 `lastHeartbeatMs`，不分配 `seq`、不写变更日志、不广播、不推送；
- 心跳流与订阅推送流逻辑隔离，心跳不能被推送队列、快照、同步阻塞。

**Fast path（会话关闭/异常断开）**：

1. `OpenSession` 流正常关闭或异常断开 → 服务端记录 `disconnectedAtMs`，标记该会话下所有临时实例进入宽限期（默认 3s）；
2. 宽限期内客户端在**同一节点**重连 `OpenSession`，携带 `resumeSessionId + resumeToken` 并上报心跳：
   - 服务端校验 token，撤销下线标记，恢复会话；
   - 会话实例保留，不产生删除事件；
3. 宽限期超时仍未恢复 → 对该会话下所有临时实例执行**条件删除**：仅当实例当前仍属于该 `(sessionId, sourceNodeId, epoch)` 且事件版本未被更新时才删除，严禁误删同端点的新注册：
   - 为每个实例生成 `DEREGISTER`/tombstone 事件，`eventTime` 取 `disconnectedAtMs` 对应的 HLC（不是当前扫描时间），避免误删客户端重连到其他节点后产生的新注册；
   - 写入 origin 日志并同步扩散；
4. 如果客户端切换到其他 Discovery 节点重连：新节点没有旧会话，客户端必须创建新会话并重新注册；
   - 新注册事件版本晚于旧节点的断连时间，LWW 使新注册生效；
   - 旧节点宽限期到期后产生的旧墓碑不会覆盖更新的新注册。

**Slow path（静默失联/TTL 扫描）**：

1. 全局每 15s 扫描会话/临时实例；
2. 若 `now - lastHeartbeatMs > TTL` 且实例仍存活：
   - 执行**条件删除**：仅当实例当前仍属于该旧会话/旧事件版本时才删除；
   - 生成删除/tombstone，`eventTime` 取最后一次心跳时间的 HLC，保证新节点上的重注册（时间更晚）能胜过旧墓碑；
   - 写入 origin 日志并同步扩散；
3. 慢扫描只作为兜底，覆盖客户端完全失联、TCP 半开、节点未感知断流等场景。

**显式注销**：

- 客户端 `Deregister` 立即删除对应临时实例并生成 tombstone；不经过宽限期。

**会话恢复约束**：

- 会话绑定具体节点；节点重启后旧会话不存在（新 epoch）：客户端携带旧 `resumeSessionId + resumeToken` 发起 `Hello`，服务端按 6.3 的 P0-6 语义**直接新建会话并返回 `resumed=false`、`code=OK`**（不返回 `SESSION_NOT_FOUND`）；客户端据 `resumed=false` 重新注册全部托管实例并重新订阅；
- `resumeToken` 为一次性/短期随机凭证，仅在宽限期内、同一节点有效；每次 resume 成功都**轮换** token，旧 token 立即失效；并发 resume 以服务端最新 token 为准（同一 sessionId 仅一个请求能成功续期，其余按 resume 失败处理为新建会话 `resumed=false`）；
- 节点关闭期间取消的宽限定时任务必须安全处理拒绝执行异常，避免关闭噪声。

### 7.7 节点重启与 epoch 持久化

- 每个节点本地持久化 `epoch`（如 `dataDir/epoch`）：启动时递增（`max(nowMs, prev+1)` 或持久自增）；保证重启后 epoch 严格变大；
- AP 临时状态、origin 日志、会话均为内存态，重启后清空；
- **启动 epoch 通告（P0-1，必须实现，不能只靠心跳/变更事件被动感知）**：
  1. 节点启动完成本地 `epoch` 恢复后，立即向所有已知对等节点发送 `AnnounceEpoch{nodeId, apEpoch, upEpoch, startedAtMs}`（unary；同时可在 `ClusterSync` 握手帧与 `Gossip` 发送者成员信息中携带 `apEpoch` 作为兜底）；通告带有限重试，直到获得对端确认或 SWIM 成员视图稳定；
  2. 对端收到新 `apEpoch`（大于本地记录的该 `nodeId` 已见 epoch）时，立即执行 `resetSourceForNewEpoch`：丢弃旧 epoch 的 anchor/变更状态/该 source 产出的健康 overlay/中转缓冲，标记 `appliedChangeId = (newEpoch, 0)`，并**按 source scope 主动拉取 `InternalApSnapshot`** 建立新基线（通常为空，表示旧临时实例作废）；
  3. 无需等待新注册事件：即使重启节点短时间内没有任何新注册，对端也会通过通告完成旧 epoch 清理；客户端重连重注册由 SDK failover 路径处理；
- **epoch 禁止回退（P0-1）**：
  - 每个节点在集群成员视图（Gossip 成员向量 / 持久化的成员 epoch 记录）中记录每个 `nodeId` 的已知最大 `apEpoch`；
  - 节点上报的 `apEpoch` 若**小于**对端记录的该 `nodeId` 最大 epoch（通常因 `dataDir` 丢失/误删导致），对端**拒绝接受该节点以原 `nodeId` 重新加入**：`AnnounceEpoch` 返回 `accepted=false, code=EPOCH_ROLLBACK`，并持续拒绝该节点身份的 ClusterSync/成员合并；
  - 固化恢复策略：运维将该节点以**全新 `nodeId` 重新加入集群**（新 `nodeId` 无历史 epoch 记录，初始 epoch 合法）；不提供“强制回退复用旧 nodeId”的路径，避免旧 epoch 数据复活与摘要长期不一致；
  - 本地检测：节点启动时若本地 `epoch` 文件损坏/丢失，视同 epoch 回退处理（生成新值后仍会在通告阶段被对端拒绝），进程应以显式告警日志提示运维更换 `nodeId`；
  - **运维路径（写入运维手册与告警文案）**：`EPOCH_ROLLBACK` **不是重试/重启能恢复的故障**，属于必须人工介入的故障——处置步骤固定为「确认该 nodeId 的 dataDir 丢失 → 以全新 nodeId 启动并加入集群 → 清理旧 nodeId 的成员记录/告警」；监控面板对该错误码单独展示并提供处置链接，禁止简单标为自动重试；
- 原连接客户端自动 failover 到其他节点并重注册；目标恢复节点的新连接重新注册；
- 旧 epoch 的离线事件/缓冲不得在新 epoch 下生效。

---

## 8. CP 链路详细设计

### 8.1 Raft 状态机与持久化

- 使用成熟 Raft 库（JRaft 或 etcd-raft）；不手写共识；
- 状态机只维护 CP 权威元数据（见 4.3），保持确定性 apply：命令中携带所有非确定性结果（如 leader 生成的时间戳），或由 apply 统一生成可复现字段；
- 持久化：Raft 日志与状态机快照落独立 dataDir；当前参考实现使用纯 Java 文件日志存储（`FileLogStorage`）与本地快照存储，不引入 RocksDB 本地库（`rocksdbjni` 已从 JRaft 排除，作为后续可选演进）；快照含状态机数据和幂等表；
- 快照与 `appliedIndex` 严格对应：使用 JRaft apply 锁内读取或官方 `SnapshotReader` 获取，保证 Watch/快照恢复时索引一致；
- 成员变更使用 Joint Consensus；集群规模固定 3/5。

### 8.2 CP 写路径

1. 客户端向任意 Discovery Node 发起 CP 写（持久实例注册、权重/策略更新、ACL、命名空间、配额等）；
2. Discovery Node 完成认证、基础参数校验、本地 ACL 缓存初筛；
3. 若本节点非 Leader：转发给当前 Raft Leader（或返回 `NOT_LEADER + leaderHint`，由客户端重试）；
4. Leader 校验（高风险操作强制基于权威状态二次校验，见第 11 节）；
5. Leader 将命令封装为日志条目，包含：
   - `operation`、`payload`、`principal`、`idempotencyKey`、`requestHash`、`proposedAtMs`、请求元数据；
6. 通过 Raft Replicator 复制到其他 Raft Peer；Follower 落盘返回 ACK；过半 ACK → commit；
7. 按序 apply 到状态机：
   - 先查幂等表（见 8.3）；
   - 执行或返回既有结果；
   - 生成变更事件/affected service keys；
8. apply 成功后触发 CP Watch 下发；
9. 所有 Discovery Node 的 CP Cache 更新到新的 `cpRev`；
10. 合并视图更新并推送受影响服务；
11. 返回客户端成功（或幂等重复结果）。

**失败与重试**：

- Leader 切换/超时：客户端使用同一 `idempotencyKey` 重试任意节点；若已提交，状态机返回首次结果；若未提交，重新 propose；
- 过半不可用：CP 写不可用（返回可重试错误），但 AP 注册、心跳、订阅不受影响；
- 只能读取 CP 缓存/持久实例场景仍可服务（取决于读取一致性模式）。

### 8.3 幂等表约束

- `idempotencyKey` 去重表属于 **CP 状态机状态**：
  - 随状态机快照一起持久化；
  - 快照恢复后仍有效；
- Key 设计：`(principalId, idempotencyKey)`，防止跨主体碰撞；同时保存 `requestHash`（操作类型 + 规范化 payload）；
- 重复命中：
  - `requestHash` 相同：**返回和第一次完全一致的业务结果**（包括原始返回码、响应体、资源版本等），而不是简单返回“已处理”；
  - `requestHash` 不同：返回 `IDEMPOTENCY_CONFLICT`，不执行；
- 校验只针对 **CP 写**；读请求不需要幂等表；
- 自动 GC（确定性）：
  - 时间保留窗口：默认 8 min；
  - 数量上限：可配置条目上限；
  - **GC 时间判定必须使用 Raft 日志条目内携带的 `proposedAtMs`**（由 Leader propose 时写入日志、随条目复制），禁止各副本使用本地 wall clock 判断过期，保证所有副本 GC 结果确定一致；apply 时以“当前已 apply 条目的 `proposedAtMs` - 记录写入的 `proposedAtMs` > 8min`”或数量上限为准清理最旧条目；
  - GC 必须通过确定性 apply 规则执行（禁止各副本按本地时间自行清理）；GC 记录随状态机快照持久化；
  - **响应体大小上限（两级校验，评审收口修正）**：幂等记录需要完整重放首次业务结果，故单条幂等响应体上限默认 64KB（可配置）；超过上限的 CP 写返回 `INVALID_ARGUMENT`（业务需拆分写或改为异步任务 + 查询），禁止大响应写入幂等表放大状态机与 Raft 快照体积；**响应体真实大小只有 apply 时才能确定**，因此校验分两级：① **propose 前确定性上界预估拦截**——接入层/状态机按操作类型 + 请求规模计算确定性上界（如 批量条数 × 单条响应上限），超限直接拒绝、不进入 Raft；② **apply 阶段确定性终检**——超限时按全副本一致的规则返回错误，禁止 apply 中途单副本拒绝导致状态分叉；严禁把“apply 后拒绝”当作常规拦截路径；监控 `cp_idempotency_oversized_rejected_total`，持续非零推动业务拆分写；
  - 客户端最大重试窗口必须显著小于 8 min，运维需监控幂等表大小与 GC 速率；条目被 GC 后重放同一 key 会被视为新写，需在文档明确；
  - 指标：`cp_idempotency_table_entries`、`cp_idempotency_gc_total`、`cp_idempotency_table_bytes`、`cp_idempotency_oversized_rejected_total`。

### 8.4 CP Watch 与本地缓存

- 每个 Discovery Node 维护 CP Proxy 和本地 CP 缓存：
  - 记录 `cpAppliedIndex`；
  - 按服务维护持久实例、服务策略投影；
  - 保留可查询的只读快照供合并视图使用；
- Watch 流程：
  1. 向 Raft Leader 建立 Watch 流，携带 `lastAppliedIndex + 1` 或本地快照索引；
  2. Leader 顺序推送已提交日志条目；本地按 `appliedIndex` 顺序应用到 CP 缓存；
  3. 若所需日志已被压缩/落后过多，Leader 返回快照流；本地原子安装状态机快照和幂等表/索引，再续接 Watch；
  4. Leader 切换：Discovery Node 感知新 Leader，自动重连并从 `cpAppliedIndex + 1` 续接；必要时安装快照；
- CP 缓存更新：
  - 记录影响的 `serviceKey` 集合（或全部），按服务维护 CP 投影缓存；
  - **`cpRev` 作用域与伪更新控制（M2 取舍）**：`cpRev` 的值域仍是 Raft 全局 `appliedIndex`（全局单调、同节点同连接可比），但按服务语义定义为“该服务 CP 投影最近一次发生变更时的 `appliedIndex`”：仅当条目影响该服务时才推进该服务的 `cpRev` 并触发合并视图重算与推送；无关服务的 CP 写不推进该服务 `cpRev`，不触发该服务重算/推送/缓存失效；
  - 所有缓存、编码复用、DELTA 基线、版本去重键一律按 **`(serviceKey, apRev, cpRev)` 三元组** 隔离，不得使用全局 `appliedIndex` 作为跨服务共享键；
  - 压测后若发现仍需独立 per-service CP 版本号（例如跨服务比较/审计需要），再引入 per-service CP version（仅影响 CP 侧，不改动 AP 侧与二元组语义）；当前 M2 不实现；
- 缓存兜底：
  - Watch 断流自动重连；
  - 周期性检查 `cpAppliedIndex` 与 Leader commitIndex 差距，超阈值告警；
  - 长期不可恢复时通过 Raft 快照全量重建缓存。

### 8.5 CP 读模式

| 模式 | 语义 | 默认 | 使用场景 | 说明 |
|---|---|---|---|---|
| `ReadIndex` | 线性一致读 | **是** | CP 强一致查询、高危操作前校验 | 代理/Leader 记录 readIndex，确认领导权（quorum），等待本地 `appliedIndex >= readIndex` 后读取；失败返回错误，不静默降级 |
| `LocalCacheRead` | 本地缓存读，最终一致 | 否，显式 opt-in | 高频低延迟查询、ACL 拦截器缓存 | 返回 `cpRev` 与缓存一致性标记；存在传播窗口；高危写必须在 Leader 侧二次校验 |
| `LeaseRead` | 基于 Leader 租约的本地线性一致读 | 否，开关控制 | 对延迟敏感且接受时钟假设的读 | 仅当租约有效且节点时钟漂移有界时可用；租约过期/不确定/时钟异常自动降级到 `ReadIndex`；文档明确时钟假设 |

- 合并视图查询/推送是“本地视图读取”，不属于 CP 强一致读，语义上等价于最终一致视图；
- CP 强一致读若需要由 Follower 代理，使用 ReadIndex 协议获取 readIndex 后等待本地 apply；实现可选，默认可代理到 Leader 简化；
- **ACL 策略变更**：写走 CP；读侧 ACL 拦截器允许使用 `LocalCacheRead` 缓存，但必须接受传播窗口；高危操作（删除命名空间、修改配额、删除服务等）在 Leader 侧做权威二次校验，不能仅信本地缓存。

### 8.6 持久实例与健康探测（M3 完整闭环）

> 工程落地状态：`weaver-server` 的 `server.probe` 已实现主动健康探测——全局探测策略（`RegistryConfig.probe*`，默认关闭）、ALIVE 节点 rendezvous hash 指派、TCP/HTTP(S)/gRPC 健康协议探测、成功/失败阈值防抖、指数退避+抖动、接管保持最后状态、无 ALIVE 节点不误摘、删除竞态丢弃与 `probe_*`/`health_flip_total` 指标；CP 服务级探测策略 `ServiceProbePolicy` 已接入 Raft 状态机（`PUT_PROBE_POLICY`，ACL ADMIN + 命名空间启停保护、随状态机快照 v4 持久化、CP 读查询 `probe/{namespace}/{serviceName}/{group}`），运行时由 `ProbeScheduler` 按服务解析并覆盖探测参数/显式关闭探测；管理 HTTP 后端（`POST /cp/write` + `GET /cp/read`）已可管理探测策略。探测结果仍只写 AP 健康 overlay，不写 CP/Raft；探测策略不属于客户端服务视图，不推进服务 `cpRev`。

**职责边界**：

- 持久实例本身（存在性、元数据、权重）由 CP 管理；
- 探测策略（协议、路径/端口、interval、timeout、failureThreshold、successThreshold、是否开启等）是 CP 配置，写走 Raft；
- 探测结果只写 AP 健康 overlay，通过 AP 变更流同步，**不产生 CP 写、不进 Raft**；
- 持久实例默认不依赖心跳；健康 overlay 缺失时合并视图按 `HEALTHY` 投影；探测失败只改变健康状态，不删除持久实例（删除持久实例必须走 CP 写）；临时实例的删除只由会话/注销/TTL 流程决定。

**探测节点指派**：

1. 候选集为当前 SWIM 状态为 `ALIVE` 的 Discovery 节点；
2. 每个节点独立用 **rendezvous hashing（HRW）** 计算 `hash(serviceKey + instanceKey, nodeId)` 最高分的节点作为负责探测节点；无需中心调度，也无需为每个实例产生一次 CP 写入；
3. 成员列表变化、节点加入/退出或探测策略变化时，各节点各自重算指派；
4. 接管：负责节点 DEAD 或策略变更后，新负责节点接管探测；接管节点从内部 AP 快照恢复该实例/服务的健康 overlay，**在拿到新探测结果之前保持最后一次已知状态**，接管本身不产生健康翻转、不分配 `seq`。

**探测执行**：

- 负责节点按策略执行 TCP / HTTP(S) / gRPC 探测（任意脚本探测需沙箱，不建议一期支持）；
- 受并发上限、单次 timeout、失败退避（指数退避 + jitter）与探测间隔抖动约束，避免探测请求本身形成风暴；
- 连续失败达到 `failureThreshold` 才判定 `UNHEALTHY`；连续成功达到 `successThreshold` 才判定 `HEALTHY`；
- **只有健康状态发生翻转（HEALTHY ↔ UNHEALTHY）时才调用 AP 健康更新**：分配 `seq`、写 `CHANGE_TYPE_HEALTH_STATUS` 日志、写入健康 overlay、递增 `apRev` 并进入同步与推送；稳定状态持续探测不产生任何变更事件。

**竞态与异常处理**：

- 两个负责节点短暂重叠（成员视图不一致）时，在服务级锁内对 `instanceKey` 的健康记录做 CAS：结果与当前状态相同直接忽略；不同结果按 **4.4 的健康 overlay 收敛模型** 裁决（HLC 最新优先，HLC 相等按 `healthSourceNodeId` 字典序 tie-break），每条记录的 `(epoch, seq)` 归属各自探测节点的 origin 日志；
- 探测节点失效：负责节点判 DEAD 或换新 `epoch` 时，其作为 `healthSourceNodeId` 产出的 `UNHEALTHY` overlay 失效，随该 source 的旧 epoch 清理 / 下一次快照对齐移除；其它存活探测节点接管后按策略重新探测，产生新的健康翻转事件；
- 若集群没有任何 `ALIVE` 探测节点可用：**保留最后已知健康状态并告警**，不得批量置为 `UNHEALTHY`、不得删除实例；
- 探测结果与实例删除并发：实例已不存在/已下线的探测结果丢弃；
- 客户端健康查询始终读取合并视图中的 AP 健康 overlay。

**指标**：`probe_assigned`、`probe_success_total`、`probe_failure_total`、`probe_latency`、`probe_takeover_total`、`probe_duplicate_ignored_total`、`health_flip_total`、`probe_stable_dropped_total`。

---

## 9. 合并视图与订阅推送

### 9.1 合并规则

对同一 `serviceKey`，输入：

- CP 投影（以 `cpRev` 为版本）：持久实例、实例级配置、服务权重/灰度/路由/熔断策略、启用状态；
- AP 投影（以 `apRev` 为版本）：临时实例（含元数据、归属、墓碑过滤后）、健康 overlay。

**合并输出**：客户端可见实例列表（按 `instanceKey` 去重）：

1. **存在性**：持久实例存在或临时实例存活即输出；同一端点同时存在时只输出一条，`durability` 标记为 `PERSISTENT`（同时可附带 `ephemeralAlive` 信息）；持久实例删除后，如果临时实例仍存活，端点继续存在；
2. **元数据**：CP 实例级显式配置 > AP 实例元数据 > CP 服务默认值（按字段合并，不让 CP 覆盖未设置的 AP 自定义标签）；
3. **权重/路由/灰度/熔断**：CP 策略为准（AP 不承载权重，见 4.2）；
4. **健康**：AP 健康 overlay 为准；无 overlay 时默认 `HEALTHY`；客户端可按配置过滤 UNHEALTHY 或降权；
5. **启用/维护状态**：CP 启用状态/维护开关为准，维护中的实例可输出标记或过滤（按 SDK 策略）；
6. **墓碑**：AP 墓碑永远不输出；CP 删除通过 CP 状态体现；
7. **敏感信息**：不输出内部 anchor、幂等表、ACL 细节、内部 source 信息（必要调试字段仅管理接口可见）。

### 9.2 版本 `(apRev, cpRev)` 语义

- `apRev`：
  - 粒度：`(serviceKey, DiscoveryNode)`；
  - 该服务 AP 投影发生任何可能变化时递增：本地/远端注册、注销、元数据更新、健康翻转、源下线驱逐、快照安装、epoch 重置、墓碑 GC 若影响可见视图；
  - 其他服务变化不影响该服务的 `apRev`；
  - 节点重启后从 0 重新开始（节点本地版本，不跨重启比较）。
- `cpRev`：
  - 值域：整个 Raft 集群的全局 `appliedIndex`（单调递增）；
  - 粒度与服务作用域（见 8.4）：取该服务 CP 投影**最近一次发生变更时**对应的 `appliedIndex`；无关服务的 CP 写不推进该服务的 `cpRev`、不触发重算/推送；若压测后评估引入 per-service CP 版本，仅影响 CP 侧；
  - 缓存、编码复用、DELTA 基线、去重键按 `(serviceKey, apRev, cpRev)` 服务维度隔离；
- 合并视图版本：`(apRev, cpRev)`；
- **去重边界**：
  - 仅在“同一个接入节点、同一条客户端连接、同一个服务”内具备比较/去重意义；
  - SDK 切换节点或重连后，直接丢弃本地保存的旧二元组；
  - 以新连接 `Subscribe` 首帧快照或 `FetchServiceSnapshot` 返回的二元组作为基线；
  - 同连接内比较：与当前本地二元组相等 → 重复丢弃；分量都更旧 → 旧帧丢弃；任一分量更新 → 应用并覆盖；
  - 不同节点的 `apRev` 不可比较，禁止跨节点比较。

### 9.3 推送机制

1. 客户端调用 `Subscribe(serviceKey)`；
2. 服务端注册订阅关系，生成首帧完整服务快照（在服务级版本锁下捕获内容与 `(apRev, cpRev)`）；
3. 后续 AP 变更应用、CP 缓存变更、源驱逐、快照安装等触发受影响服务的合并视图重算；
4. Push Engine 对每个连接/服务做合并（发版风暴专项见第 16 节）：
   - 推送队列**只保存轻量 dirty 标记** `(connection, serviceKey, latestApRev, latestCpRev)`，不保存每个版本的完整快照对象；
   - 合并窗口（默认 200ms，可配置）内只保留最新版本，窗口结束或发送空闲时按需读取/生成最新快照（coalescing）；
   - 同一连接同一服务**最多 1 个快照在途（in-flight）**；发送期间新变更只更新 dirty 版本，完成后发送最新版本；
   - 序列化后的快照字节按 `(serviceKey, apRev, cpRev)` 缓存复用，同一服务所有订阅者共享同一份编码结果；
   - 大规模服务/高变更速率自动进入 `MASS_CHURN` 模式：增大合并窗口；在能力协商通过且增量链完整时，同时估算合并后快照与合并 DELTA 的编码大小，选较小者发送（见 9.5）；资源保护超阈值时降级为轻量 `needSnapshot` 通知，由客户端拉取快照；
   - 出队发送完整快照帧或 DELTA 帧（可分片）；
5. 限流与背压：
   - 每连接推送队列有界（例如按帧/字节双上限，可配置）；
   - 队列溢出：不阻塞控制流/心跳/CP，标记 `needSnapshot=true` 并清空/丢弃中间积压；客户端主动拉取快照；
   - **服务端发送队列满 / 慢 peer（P1-1）**：对本节点内部 peer 同步发送队列（ClusterSync 出向队列）满时，**丢弃该 peer 当前批次并标记该 peer 待补拉**（记录 peer 落后锚点），后续由摘要对齐/快照补齐；绝不阻塞本地写、心跳、推送；丢弃计数与待补拉 peer 数进入指标；
   - 慢消费者：持续不读导致发送缓冲超限可关闭订阅流并记录指标，SDK 重连后重新订阅；
   - 批量推送加 jitter，避免大规模同时变更导致推送风暴；
6. 兜底：
   - 客户端 SDK 周期性（默认 60s，可配置）主动调用 `FetchServiceSnapshot` 校验/覆盖本地视图（主动拉取始终返回完整快照，不返回 DELTA）；
   - **`needSnapshot` 拉取风暴防护（P1-2）**：服务端 `FetchServiceSnapshot` 对同一 `(serviceKey, apRev, cpRev)` 做 **single-flight 生成 + 编码缓存复用**，并限制单连接/单节点拉取并发（超限返回可重试错误 + `retryAfterMs`）；客户端收到 `needSnapshot` 后带 **jitter + 指数退避**（base 200ms / max 30s）拉取，同一服务同时只保留一个拉取请求（请求合并）；`MASS_CHURN` 退出需满足滞回条件（见 16.7）；
   - **Subscribe 推送流与 Fetch 快照流乱序（P1-3）**：两条流在同一连接上无全局顺序保证；客户端统一按 `(apRev, cpRev)` 比较丢弃旧版本分片/快照（分片按 `snapshotId` 重组，版本低于当前本地版本则整份丢弃，不混拼）；服务端快照缓存 single-flight + 请求合并，避免多个相同请求重复编码；
   - 服务端 30s 摘要校验用于内部节点一致性，不直接发给客户端；
   - 推送丢失、乱序、重复均通过完整快照（或校验失败的 DELTA 回退快照）和一致覆盖自然消解。

### 9.4 快照原子性

- **客户端合并快照**：在服务级锁内捕获 `(apRev, cpRev)` 与合并视图内容；允许先获取不可变 AP/CP 投影再校验版本；捕获期间阻塞该服务版本推进（或使用 copy-on-write 版本快照），保证帧内版本与内容匹配；**视图捕获必须是 O(1) 不可变引用（COW/持久化结构），严禁在分片线程内整表复制实例 Map**——复制 20w 实例的 Map 会直接把热点服务分片线程拖死；实现推荐**版本化快照指针**（写时只原子发布新指针）或持久化/不可变数据结构，禁止普通 `HashMap` 在快照时全量复制（O(N)）；
- **内部 AP 快照**：在服务级锁内捕获实例视图 + anchor 向量 + 墓碑 + 健康 overlay；
- **CP 快照**：JRaft apply 锁内或官方 SnapshotReader 获取，保证快照对应传入 `appliedIndex`；
- AP 与 CP 是独立一致性域，节点本地合并视图的快照原子性保证的是“本节点在该版本点上的视图一致”，不承诺跨 AP/CP 的全局事务快照。

### 9.5 增量推送（DELTA）与快照回退

**不变量**：

1. 完整快照是唯一可信基线：首帧订阅、重连、切换节点、能力未协商、本地基线缺失/不匹配、增量链缺失、DELTA 校验失败、`needSnapshot` 时一律回退完整快照；
2. DELTA 只是带宽优化，不改变最终一致与版本语义；客户端永远不允许部分应用 DELTA；
3. 主动拉取（`FetchServiceSnapshot`、`needSnapshot` 补拉、60s 兜底）一律返回完整快照，不返回 DELTA。

**服务端增量环**：

- 每个服务维护一个有界的**视图变更环**：按视图版本序列记录相邻版本之间的变化集合（`added/updated/removed` 与策略变化），每个条目包含目标 `(apRev, cpRev)` 与规范化变化集；
- 保留策略为双阈值先到先淘汰：时间窗口默认 5min，或版本数上限默认 100；另受节点级增量缓存总字节预算约束；被淘汰的起点之后无法再为更旧基线构造 DELTA；
- 合并：同一连接同一服务记录 `lastSentVersion`（上次成功入队/发送的版本）。当客户端当前基线到最新版本之间的所有增量条目完整存在时，将这些变化合并为一个 DELTA；合并结果受 `maxDeltaBytes` 与分片约束；
- 代价判断：DELTA 编码大小不超过快照编码大小（或估算值）且不超过 `maxDeltaBytes`（默认 256KB 或快照大小的 50%，先到）时才选择 DELTA；否则发送完整快照；
- 编码缓存：按 `(serviceKey, baseVersion, targetVersion)` 缓存 DELTA 编码结果，受字节上限 LRU 约束；快照编码仍按 `(serviceKey, apRev, cpRev)` 复用；
- 无法给出可信增量时（环被淘汰、基线未知、连接切换、编码失败、资源保护）：直接发送完整快照或 `needSnapshot`。

**选择规则**：

| 条件 | 发送内容 |
|---|---|
| 首帧 / 重连 / 切换节点 / 未协商 `SNAPSHOT_AND_DELTA` / 客户端缺失有效基线 | SNAPSHOT |
| 客户端基线匹配、增量链完整、DELTA 尺寸更优且未超阈值 | DELTA |
| 增量链缺失/被淘汰、DELTA 编码失败、尺寸不占优 | SNAPSHOT |
| 服务端资源保护、队列溢出、无法构造可信快照 | `needSnapshot=true` 轻量通知 |

- `MASS_CHURN` 模式下同样在“合并后的最新快照”和“合并后的 DELTA”之间按大小择优；资源仍不足时退回 `needSnapshot`。

**客户端原子应用**：

1. 检查 `pushType`：只有客户端协商了 `SNAPSHOT_AND_DELTA`、本地该服务视图非 `stale` 且本地二元组等于 `(baseApRev, baseCpRev)` 时才接受 DELTA；否则不应用任何内容，立即调用 `FetchServiceSnapshot` 并重置基线；
2. 原子拼接分片并校验 `deltaChecksum`；
3. 在副本上按顺序应用：`removed[]` → 对 `added[]` 新增完整记录 → 对 `updated[]` 覆盖完整记录 → 应用 `policyChanged` 时的服务级策略投影；服务端保证同一 `instanceKey` 不会同时出现在 `removed` 与 `added/updated` 中，发现冲突即判定 DELTA 无效；
4. 校验应用后的版本等于 `(apRev, cpRev)`，并用本地规范化序列化计算 `viewDigest` 与帧内值比对；
5. 全部成功后在服务锁内原子替换本地视图引用与版本；任何一步失败：**保留旧视图**、丢弃本次 DELTA、立即拉取完整快照，禁止部分应用；
6. 应用成功后忽略比当前版本更旧的帧；同服务同连接推送由单写者串行，DELTA 与 SNAPSHOT 都不允许在新版本之后覆盖旧版本；
7. 客户端可选开启本地磁盘快照缓存（见 10.4），但 `stale` 视图不能作为 DELTA 基线；
8. **乱序防护（P1-3）**：`Subscribe` 推送流与 `FetchServiceSnapshot` 拉取流可能交错返回；客户端对所有来源的帧/分片统一按 `(apRev, cpRev)` 与 `snapshotId` 规则判定：低于当前本地版本的整体丢弃；快照分片按 `snapshotId` 独立重组、禁止跨不同 `snapshotId` 混拼；同一服务并发拉取通过 single-flight 合并为一个请求。

**与冻结附录的关系**：

- 冻结附录要求“首版完整快照推送”，本设计保持**完整快照为强制基线**不变（不等于“始终推送完整快照”）；`DELTA` 是经能力协商启用的正式可选优化，M1a/M1b 完成协议预留（`PushType`、`baseVersion`、`capabilities`、`viewDigest`）且默认 `SNAPSHOT_ONLY`，M2 实现 DELTA 推送与回滚验证，M3 做发版风暴下的带宽/回退专项压测。
- **全局降级开关**：M2 实现必须提供 `disableDeltaPush`（全局/按服务），**交付时默认 `true`（即 DELTA 能力默认关闭）**，仅按服务/客户端灰度放量；一旦出现增量校验异常可一键切回纯快照模式（`pushMode=SNAPSHOT_ONLY`），无需回滚代码；`baseApRev/baseCpRev`、`viewDigest` 校验路径必须有独立故障注入用例；
- **全快照兜底不可降级**：完整快照路径是安全基线，任何开关/灰度/降级都不能关闭「校验失败 / 链缺失 / 基线失配 → 回退完整快照」这条路径；M2 的 DELTA 故障注入必须覆盖：增量环淘汰、基线失配、校验和错误、分片乱序、客户端离线超窗。

---

## 10. 客户端 SDK 设计

### 10.1 连接与会话

- 配置种子节点列表；初始化时随机/轮询选择 Discovery Node；
- 建立一条 HTTP/2 连接，复用：
  - 一条 `OpenSession` bidi 流；
  - 多个 `Subscribe` server-stream；
  - 按需的 `FetchServiceSnapshot` / CP RPC；
- 启动会话：发送 `Hello`（携带 `capabilities`，如 `PUSH_DELTA`），获取 `sessionId`、`resumeToken`、心跳/TTL/宽限参数、服务端能力与 `pushMode`；
- 订阅：按服务建立 `Subscribe`；首帧始终为完整快照，后续按协商的 `pushMode` 接收 `SNAPSHOT` 或 `DELTA` 帧；
- 注册实例：通过 `Register` 提交（一帧可批量），等待 `RegisterAck`；
- 心跳：每 5s 批量上报会话下所有实例；
- 关闭：
  - 优雅关闭：发送 `Deregister`/`Close`，关闭连接；
  - 异常关闭（模拟崩溃/网络断开）：直接断开；依赖服务端宽限期/TTL 清理。

### 10.2 故障切换与重连

- 连接失败/心跳超时/服务端关闭：按退避策略切换下一个种子/发现节点；
- 切换节点后：
  - 旧会话丢弃（旧节点按宽限期/TTL 清理）；
  - 在新节点新建会话；
  - 重新注册所有本地托管临时实例（事件版本更晚，覆盖旧墓碑）；
  - 重新订阅所有服务，接收首帧快照作为新基线；
  - **丢弃旧连接所有服务的版本二元组**；
- 同节点短时重连：
  - 在宽限期内携带 `resumeSessionId + resumeToken` 尝试恢复；
  - 恢复成功：撤销下线标记，继续心跳；
  - **resume 服务端语义（P0-6）**：恢复成功返回 `resumed=true` + 轮换后的新 token（SDK 必须立即持久化新 token，旧 token 失效）；恢复失败服务端不是报错，而是返回新 `sessionId` + `resumed=false`、`code=OK`；SDK 见 `resumed=false` 即走“新建会话 + 重新注册全部托管实例 + 重新订阅”流程；并发 resume 返回 `resumed=false` 的一方同样按新建会话处理；
- 订阅恢复失败或收到 `needSnapshot=true`：立即拉取快照。

### 10.3 本地缓存与负载均衡

- 每个订阅服务维护本地 `ServiceView` 和 `(apRev, cpRev)`；
- 收到完整快照直接整体替换；收到 DELTA 按 9.5 原子应用（校验基线、checksum、`viewDigest`），失败保留旧视图并立即拉取完整快照；收到 `needSnapshot` 立即拉取；定时 60s 兜底拉取；
- 负载均衡基于合并视图：
  - 默认过滤 `UNHEALTHY`（可配置允许降权使用）；
  - 支持随机、轮询、加权（CP 权重）、最小连接数；
  - 实例列表为空时返回“无可用实例”错误，不阻塞业务线程；
  - 本地视图更新无锁切换（不可变快照引用，原子替换）；
- 业务 API：`getInstances(service)` / `getView(service)` 读取本地 watch 缓存；
  - 设计约定：未订阅/未 watch 的服务不保证有数据；SDK 可自动懒订阅或要求业务显式 `subscribe`；
  - 文档必须明确该行为，避免“读取空视图”的误用；
  - 若启用磁盘快照缓存（10.4），冷启动未连上控制面时可能返回 `stale=true` 的视图：`getInstances/getView` 必须暴露 `isStale()/source`，LB 默认 `failClosed`（不路由陈旧端点），仅当显式配置 `allowStaleOnStartup=true` 时才允许降级使用；在线收到首帧快照覆盖即清除 stale。

### 10.4 本地磁盘快照缓存（可选，默认关闭）

**目标**：仅作为“控制面完全不可达 / 进程重启”时避免业务拿到完全空视图的最后兜底；在线场景的故障切换仍以新连接首帧完整快照为唯一基线。

**配置项**：

| 配置 | 默认 | 说明 |
|---|---|---|
| `localSnapshotDir` | 未设置（关闭） | 开启时指定磁盘目录；生产可按需开启 |
| `maxCacheBytes` | 64MB | 所有服务缓存文件总字节上限 |
| `maxServices` | 256 | 最多缓存服务数 |
| `cacheTtl` | 24h | 超过 TTL 的缓存视为不可用并删除 |
| `allowStaleOnStartup` | false | 是否允许冷启动时加载陈旧视图供业务使用 |

**缓存内容与安全**：

- 仅缓存客户端可见的 `ServiceView` 与少量元数据：`serviceKey`、`protocolVersion`、`apRev`、`cpRev`、`viewDigest`、`wroteAtMs`、`checksum`；
- **不缓存**内部 anchor、墓碑、健康 overlay 源信息、ACL 策略、Token/凭据、CP 内部状态；
- 文件权限 `0600`；文件包含版本头与校验和；写入使用“临时文件 + fsync + rename”原子替换，避免半写文件；
- 加载时校验版本头与 checksum，校验失败自动删除并忽略；目录损坏/文件缺失不影响启动。

**加载与版本语义**：

- 加载后视图标记 `stale=true`、`source=DISK`；
- `stale` 视图**不参与服务端版本比较**、**不能作为 DELTA 基线**，收到任何在线帧前不得与服务端 `(apRev, cpRev)` 做新旧判断；
- 在线建立订阅并收到首帧完整快照后，原子覆盖本地视图并清除 `stale`；重连/切换节点时同样直接丢弃旧二元组，以新连接首帧快照为基线；
- 清理：按 `maxCacheBytes` 做字节 LRU，按 `maxServices` 与 `cacheTtl` 淘汰过期服务；
- 指标（SDK 侧）：`sdk_snapshot_cache_read/write_total`、`sdk_snapshot_cache_corrupt_total`、`sdk_snapshot_cache_evict_total`、`sdk_stale_view_served_total`、`sdk_stale_view_age_ms`；
- 业务语义：`getInstances(service)` / `getView(service)` 暴露 `isStale()`；未启用 `allowStaleOnStartup` 时冷启动未连接控制面返回“无可用实例/未就绪”错误，避免把陈旧端点静默路由。
- **安全红线（SDK 对外 Javadoc 必须加粗警告）**：磁盘缓存只做冷启动兜底；`stale` 视图禁止参与 DELTA 基线、禁止跨节点版本比较；`allowStaleOnStartup` 默认 `false`，业务必须显式开启并自行承担陈旧路由风险；缓存文件禁止存放任何凭据/内部元数据。

### 10.5 接入形态与 SDK 制品（一期：普通 Java / Spring / Spring Boot，JDK 8+）

一期官方客户端提供三种接入形态，**共用同一份 `weaver-sdk` 核心逻辑**，差异只在装配与生命周期绑定；核心 SDK 不依赖 Spring。

| 形态 | 制品 | 依赖 | JDK 基线 | 接入方式 |
|---|---|---|---|---|
| 普通 Java | `weaver-sdk` | gRPC/protobuf + slf4j-api（无 Spring） | JDK 8+ | 手动构造 `DiscoveryClient`（`builder()`），显式 `start()`/`close()`；投递 JVM shutdown hook 或由业务容器管理生命周期 |
| Spring（Spring Framework） | `weaver-sdk-spring` | `weaver-sdk` + `spring-context 5.3.x`（optional） | JDK 8+ | 以 `@Bean` / `FactoryBean` 声明客户端；实现 `Lifecycle`/`SmartLifecycle` 随容器启停；`@ConfigurationProperties` 风格绑定 `discovery.*` 配置 |
| Spring Boot 2.x | `weaver-sdk-spring-boot-starter` | `weaver-sdk-spring` + `spring-boot-autoconfigure 2.7.x` | JDK 8+ | 引入 starter 即自动装配：读取 `discovery.*`、创建并启停 `DiscoveryClient`、暴露 `DiscoveryClient`/`DiscoveryTemplate` Bean、可选 Actuator 健康指示；可用 `discovery.enabled=false` 关闭 |
| Spring Boot 3.x | `weaver-sdk-spring-boot3-starter` | `weaver-sdk-spring` + `spring-boot-autoconfigure 3.x` | **JDK 17+**（Boot 3 硬约束） | 与 Boot 2 starter 语义等价，独立制品；Boot 3 应用只能依赖本制品 |

**统一规则**

- 三种形态共享同一套配置项与默认值（`discovery.*` 前缀，数值默认值对齐 §18），只有装配方式不同；
- **行为等价**：会话、心跳、订阅、重连、failover、版本去重等语义三形态完全一致；用同一套契约测试（contract tests）覆盖 `weaver-sdk` / Spring / Boot 2 / Boot 3 四条装配路径；
- 集成层只做装配，不得修改核心语义，不得偷偷替换线程池/定时器（心跳与合并窗口仍走 SDK 自身的可注入 `TickSource` 调度）；
- 不自动注册业务自身实例：实例注册由业务显式调用 `Register` 或显式配置 `discovery.auto-register`（默认关闭），避免隐式行为；
- 自动配置必须可关闭（`discovery.enabled=false`）且失败可观测（启动失败给出明确异常，不静默降级为「无实例」）；
- `weaver-sdk-spring` 只允许使用 Spring Framework 5.3 与 6.x 共有的稳定 API（`Lifecycle`/`SmartLifecycle`/`FactoryBean`/`Environment`/`InitializingBean`/`DisposableBean`），不得使用 Spring 6 已移除的 API；Boot 3 链路的契约测试在 Spring 6 运行时验证二进制兼容；
- Boot 3 starter 的 JDK 17 字节码制品禁止被 JDK 8 应用依赖；JDK 8 应用使用 `weaver-sdk` / `weaver-sdk-spring` / Boot 2 starter。
- JDK 与 Spring Boot 的**自动兼容**由 §20.5 的构建守卫（`--release 8` + animal-sniffer + class 版本断言）与 CI 矩阵（JDK 8/11/17/21 × 四种形态）保证，不依赖人工约定。

---

## 11. 安全、管控与配额

### 11.1 认证与 ACL

- 客户端认证：Token / mTLS（按环境配置）；内部节点间通信启用 mTLS 和双向认证；
- 授权：主体 → 角色 → 命名空间/服务级操作权限；
- ACL 数据属于 CP：写走 Raft；读侧拦截器可使用 `LocalCacheRead` 缓存；
- 高危操作在 Raft Leader 侧使用权威状态二次校验（不信任本地缓存），包括：
  - 删除命名空间；
  - 修改配额；
  - 删除服务/强制驱逐实例；
  - ACL/角色变更；
- 管控写全部走 CP；审计日志记录主体、请求、幂等键、结果、时间；
- 管理 HTTP 接口必须鉴权、限流、仅内网/运维网暴露；
- 推送/快照不包含 ACL 策略、内部 anchor、幂等表等敏感内部字段。

### 11.2 配额与限流

- **接入节点本地限流**（非全局精确配额）：
  - 单服务/单连接可承载实例数上限；
  - 单会话实例数上限；
  - 注册/心跳/查询 QPS 限流；
  - 请求体大小、快照并发数、Gap 补齐并发数限制；
  - 超限返回 `QUOTA_EXCEEDED` 或拒绝/降级；
- **全局配额**：
  - 持久实例/策略类配额由 CP 策略层预校验（在 Leader apply 时校验权威状态）；
  - 临时实例不承诺全局精确配额；文档明确“单服务实例上限”是接入节点本地限流，不是全局精确配额；
  - 如产品需要临时实例全局配额，只能做近似统计/告警或额外 CP 预扣，不能假设 AP 强一致。

> 工程落地状态（基础版）：CP 写路径已实现 `AclMatcher`（未配置 ACL 默认放行；配置后白名单默认拒绝、显式拒绝优先、`*` 通配）、命名空间禁用拒绝与持久实例/服务数配额校验（`PERMISSION_DENIED` / `QUOTA_EXCEEDED`）；数据面 `DataPlanePolicyGuard` 已在 `Register`/`Subscribe`/`FetchServiceSnapshot` 执行命名空间启停与本地近似配额校验（批量注册逐实例部分成功）。数据面当前协议 `Hello` 不携带认证凭据/主体，不基于自报 `client_id` 做 ACL 判定，数据面 ACL 待 Token/mTLS 认证接入后在同一策略层补齐。

---

## 12. 可观测性与运维

### 12.1 指标

**AP 指标**：
- `ap_epoch`、节点存活/成员状态；
- `ap_change_log_size`、`ap_change_log_oldest_seq`、截断次数；
- `ap_gap_buffer_depth`、溢出次数、Gap 补齐耗时；
- `ap_snapshot_pull_total/failed/duration`、快照安装耗时；
- `ap_sync_lag`（各 source 的 applied anchor 落后）；
- **`ap_convergence_latency`（SLO 指标 1）**：源变更提交（origin 日志写入）→ 对端 `appliedChangeId` 追平并完成视图应用；告警口径 P99 ≤ 3s；仅统计正常路径，不含快照降级/缺口补齐耗时（单独记录 `ap_snapshot_sync_latency`）；
- `ap_pruned_through_seq`、接收端墓碑 prune 次数与剩余墓碑数；
- `ap_digest_mismatch_total`、摘要校验周期/耗时；
- `ap_tombstone_count`、墓碑 GC 数量；
- `ap_source_down_evictions`、source 恢复次数；
- SWIM：`swim_probe_rtt`、`swim_suspect_total`、`swim_dead_total`、`swim_incarnation_refute_total`、`swim_gossip_queue_depth`；
- 时钟与冲突：`hlc_clock_offset_ms`（本地时钟偏移/漂移，跨 source LWW 风险信号）、`ap_lww_conflict_audit_total`（双版本冲突审计条数）；
- 日志预算与分片：`ap_change_log_node_budget_trim_total`（节点总预算触发截断次数）、`ap_shard_busy_ratio` / `ap_shard_queue_depth`（单分片热点监测）。

**会话指标**：
- 活跃会话数、活跃临时实例数；
- 心跳周期/延迟、心跳丢失率；
- fast path 宽限期到期删除数；
- slow path TTL 扫描删除数；
- 会话恢复成功/失败数。

**推送指标**：
- 订阅连接/服务数；
- 推送队列深度、字节占用；
- 推送合并率、coalescing 丢弃数；
- **`push_delivery_latency`（SLO 指标 2）**：本节点 `apRev` 推进完成 → 帧编码发出 → 客户端应用；告警口径 P99 ≤ 500ms；
- **降级 SLO 指标（不共用 500ms）**：`push_delivery_latency{mode=MASS_CHURN}`（合并窗口放大后的实际投递延迟）、`push_delivery_latency{mode=SNAPSHOT_DEGRADED}` / `need_snapshot_pull_duration`（快照降级与 `needSnapshot` 拉取路径）；阈值由发版风暴压测单独确定并在告警规则中独立配置；
- 推送模式分布：`push_snapshot_total`、`push_delta_total`、`push_delta_bytes`、`push_delta_fallback_snapshot_total`、`push_delta_encode_duration`、`push_delta_apply_failed_total`（客户端回报）；
- DELTA 增量环大小/字节、淘汰次数、合并步数；
- `needSnapshot` 触发次数、慢消费者断连数、`need_snapshot_pull_total`、被限流/合并的拉取次数；
- **同步发送侧（P1-1）**：`cluster_sync_queue_full_drop_total`（对 peer 丢弃批次次数）、`peer_pending_resync`（待补拉 peer 数）。

**CP 指标**：
- Raft Leader 切换次数、Term、commit 延迟、apply 延迟；
- Watch 连接状态、`cp_watch_lag`、快照安装次数；
- 幂等表条目数、命中率、GC 数量、冲突数；
- 幂等表字节数、大响应拒绝次数、GC 判定基准（`proposedAtMs`）延迟；
- ReadIndex 请求量/失败率/延迟；
- LeaseRead 降级次数、时钟漂移告警；
- 状态机快照大小/耗时。

**探测指标**：
- `probe_assigned`、`probe_success_total`、`probe_failure_total`、`probe_latency`；
- `probe_takeover_total`、`probe_duplicate_ignored_total`、`health_flip_total`、`probe_stable_dropped_total`。

**SDK 本地缓存指标**（SDK 侧暴露/按需上报）：
- `sdk_snapshot_cache_read_total`、`sdk_snapshot_cache_write_total`、`sdk_snapshot_cache_corrupt_total`、`sdk_snapshot_cache_evict_total`、`sdk_stale_view_served_total`、`sdk_stale_view_age_ms`。

**合并视图指标**：
- 各服务 `apRev/cpRev`；合并计算耗时；快照序列化大小；
- 服务视图错误（空列表、异常大视图）。

**系统指标**：CPU、内存、GC 停顿、文件描述符、网络带宽、磁盘 IO、Raft 磁盘使用率。

### 12.2 日志与告警

- 结构化日志（JSON），包含 `traceId/requestId/serviceKey/sourceNodeId/epoch/seq/cpRev/consistentMode`；
- 限流日志避免刷屏；审计日志独立输出；
- 核心告警：
  - AP 收敛 P99 > 3s（`ap_convergence_latency`）；快照降级/补齐耗时超各自基线；
  - 推送延迟 P99 > 500ms（`push_delivery_latency`，正常模式）；`MASS_CHURN` / 快照降级模式按独立降级 SLO 阈值告警，不共用 500ms；
  - DELTA 回退快照比例持续偏高、DELTA 应用失败率上升、增量环频繁淘汰；
  - SDK 磁盘缓存损坏率上升或 stale 视图被长期使用；
  - SWIM SUSPECT/DEAD 次数异常、incarnation 反驳频繁（疑似网络抖动/假死）、Gossip 队列积压；
  - 探测接管频繁、探测失败率异常、无可用探测节点；
  - Gap 缓冲溢出、快照失败、摘要持续不一致、摘要对齐任务堆积；
  - 变更日志高频截断、字节阈值/50w 上限逼近、接收端墓碑残留异常增长；
  - peer 同步发送队列满丢弃、待补拉 peer 数上升；
  - 快照/needSnapshot 拉取被限流次数上升（拉取风暴信号）；
  - epoch 回退被拒绝（`EPOCH_ROLLBACK`，需运维介入更换 nodeId）；
  - 会话删除风暴、心跳异常；
  - CP Watch lag 超阈值、Raft 频繁选主、过半不可用；
  - 幂等表快速增长/GC 异常；
  - 时钟漂移超阈值；
  - 磁盘/连接/内存容量逼近。

**指标—告警口径（代码与告警规则共用同一口径）**：

| 指标 | 告警口径 | 指向问题 |
|---|---|---|
| `ap_digest_mismatch_total` | 5min 内持续上涨或 > 阈值（按服务规模配置） | 同步链路丢事件/截断，触发快照对齐 |
| `push_delta_fallback_snapshot_total` / `push_delta_total` | 持续偏高（如 5min > 20%） | 增量环不稳定/客户端基线频繁失配 |
| `push_delta_apply_failed_total` | 出现即告警（非零） | 客户端 DELTA 校验/应用异常，考虑切 `disableDeltaPush` |
| `swim_incarnation_refute_total` | 短时突增 | 网络抖动/假死，检查探测参数与网络 |
| `swim_suspect_total` / `swim_dead_total` | 非预期上涨 | 成员故障或探测超时配置过紧 |
| `probe_takeover_total` | 频繁接管 | 探测节点不稳定或成员视图抖动 |
| `sdk_snapshot_cache_corrupt_total` | 非零上升 | 磁盘缓存损坏/并发写冲突 |
| `ap_convergence_latency{p99}` | 持续 > 3s | AP 同步链路落后/日志截断/快照补齐积压 |
| `push_delivery_latency{p99}` | 持续 > 500ms（正常模式） | 推送队列积压/编码耗时/连接拥塞；降级模式单独阈值 |
| `need_snapshot_pull_total` / `need_snapshot_pull_limited_total` | 突增或被限流比例高 | 推送降级引发拉取风暴，检查 single-flight 与合并窗口 |
| `cluster_sync_queue_full_drop_total` **占比（该 peer 的 drops / 总批次数）** / `peer_pending_resync` | 按 **peer 维度比例**持续偏高（如 5min > 20%）且 `peer_pending_resync` 不回落 | 慢 peer/网络拥塞；用比例而非绝对次数（发版风暴天然会尖刺）；**不能只靠自动补齐掩盖**：升级为网络/节点故障告警，人工排查 |
| `hlc_clock_offset_ms` | 超过 warn/critical 阈值（默认 50ms / 500ms） | 时钟漂移/跳变，跨 source LWW 可能误判；触发双版本冲突审计并排查 NTP |
| `ap_lww_conflict_audit_total` | 持续上升 | AP 跨 source 冲突频繁，检查热点实例并发写与时钟偏移 |
| `ap_shard_busy_ratio` | 单分片持续 > 80% | 热点单服务卡在单分片，按 20.2 热点预案评估拆 `serviceKey` |
| `ap_tombstone_count` | 单调不收敛或异常高 | 接收端墓碑 GC 水位未生效/源端 `prunedThroughSeq` 未透传 |
| `cp_idempotency_oversized_rejected_total` | 非零 | 业务 CP 写响应体超 64KB 上限，需拆分 |

### 12.3 管理接口

- 查询：服务列表、实例列表（AP+CP 合并视图、内部视图）、成员列表、Raft 状态、Watch 状态、配置、GC 状态；
- 操作：CP 写入（命名空间、服务、持久实例、权重/策略、ACL、配额）、触发摘要校验、触发快照对齐（受控）、限流/配额调整；
- 管理接口写操作全部走 CP，并做鉴权、审计、Leader 二次校验；AP 只允许受控只读查询，避免绕过所有权直接改 AP 状态。
- 运维管理后台（控制台）统一通过本节接口访问，不自建旁路状态或直连数据面内部存储（见 12.4）。

### 12.4 运维管理后台（控制台）

> 结论：方案包含**运维管理后台（控制台）**，但它是独立于数据面的管理平面；本节的「管理接口能力」在 §12.3 已冻结，控制台的页面、权限、交互与交付阶段由本节约束。

> 实现状态（工程落地）：管理 HTTP API 后端已在 `weaver-server-admin`（薄适配层）+ `weaver-server`（`server.wiring` 端口适配器与 `DiscoveryNodeServer` 生命周期装配）落地，默认关闭，通过 `--admin-http true` 开启，默认仅本机回环并采用令牌默认拒绝；后端内置免鉴权的单页 HTML 管理控制台（`GET /` 或 `/weaver/admin/console`，页面调用 API 仍需输入 Bearer Token），独立大型前端控制台页面工程仍可按本节约束单独交付，不嵌入数据面进程。详见 `docs/integration-guide.md` 第 7 节与 `docs/architecture.md`。

**定位与边界**

- 独立前端控制台 + 后端复用 `weaver-server` 管理 API（`/weaver/admin/v1/*`）与只读指标源（Prometheus）；**不直连 AP 内存状态、CP Raft 日志/快照目录、Gossip 端口**，不维护第二份服务注册表副本；
- 控制台只能通过管理 API 查询与操作；AP 查询只读，CP 写入全部走 CP 写路径（鉴权、幂等、审计、Leader 二次校验）；
- 控制台独立部署、独立鉴权与限流，不可用或异常时不影响注册、心跳、订阅推送、Raft 数据面；
- 前端技术栈与页面工程由团队选型，**不进入任何 SDK 制品**；首版以服务端渲染/静态资源 + REST 查询为主，实时刷新可选（见下），不引入管理侧长连接订阅数据面推送。

**页面与能力清单（按功能域，不按菜单名绑定）**

| 功能域 | 页面/查询内容 | 操作能力与约束 | 阶段 |
|---|---|---|---|
| 集群总览 | Discovery 节点列表与状态（ALIVE/SUSPECT/DEAD、`upEpoch`、`incarnation`、AP `epoch`）、Raft Leader/Term/`appliedIndex`、节点容量（连接/内存/日志预算/磁盘）、关键 SLO 与告警摘要 | 只读 | M1b 起成员视图；M1a 单节点视图 |
| 服务目录与实例 | 服务列表（实例数、订阅数、AP/CP 实例数、`apRev`/`cpRev`、摘要状态）；实例列表支持分页/搜索/按端点、元数据、`sourceNodeId`、`epoch`、临时/持久、健康状态过滤；AP+CP 合并视图与内部视图分开展示，内部视图明确标注「调试视图」 | 只读；敏感字段脱敏；大服务必须分页，禁止一次拉全量 | M1a（单节点）→ M1b（多节点 source/anchor 字段） |
| 实例详情 | 实例端点、临时/持久、`sourceNodeId`、`epoch`、`seq`、HLC、归属会话（脱敏/仅展示标识）、健康 overlay 及 `healthSourceNodeId`、墓碑状态、合并视图与内部视图差异说明 | 只读；不提供绕过 CP 的“强制删除 AP 实例”或“编辑墓碑”入口 | M1a 基础；M3 完整健康 overlay 字段 |
| 同步与一致性 | per-source `appliedChangeId` / anchor 向量、同步延迟与落后量、Gap 缓冲、变更日志预算与截断（5min/256MB/50w）、墓碑与 `prunedThroughSeq`、摘要不一致与对齐任务、快照拉取任务、慢 peer 丢弃比例与 `peer_pending_resync` | 只读；提供「触发摘要校验」「受控触发快照对齐」两个受控操作（管理 API 侧限流/单飞、审计，不直接改状态） | M1b |
| 会话与推送 | 活跃会话数/临时实例数、心跳延迟、宽限到期删除、TTL 扫描、订阅连接/服务数、推送队列深度、合并率、`needSnapshot`、`MASS_CHURN` 状态、DELTA 回退与降级 SLO | 只读 | M1a 基础；M2 DELTA 字段 |
| CP 管控 | 命名空间、服务、持久实例、权重/策略、ACL、配额、幂等表状态、Raft 快照/压缩状态、Watch lag；探测策略（M3） | CP 写入：表单校验 + 高危二次确认 + 操作原因；由管理 API 走 CP 写路径并做 Leader 二次校验、幂等与审计；高危操作（删除命名空间、修改配额/ACL）必须二次确认并留存审计；**不提供直接修改 Raft/CP 存储的通道** | M2（探测策略 M3） |
| 审计与告警 | 审计日志检索（操作人、时间、目标、变更前后摘要、`requestId`/`traceId`、结果）；指标—告警口径（§12.2）展示；`EPOCH_ROLLBACK`、摘要持续不一致、慢 peer、拉取风暴等告警项及处置文档链接 | 只读查询；处置动作跳转运维手册，不提供自动重试/自动清理旧 epoch 的按钮 | M2 基础审计；M3 告警与 runbook 完善 |
| 运维动作 | 限流/配额临时调整（走 CP）、触发摘要校验/快照对齐（受控）、按新 `nodeId` 重新加入的运维指引（只展示步骤，不代操作）；查询导出（分页/异步，限流） | 任何会改变状态的动作都映射到 §12.3 管理 API 并审计；**无直接 AP 写、无强制 LWW 覆盖、无强制删除墓碑** | M2/M3 |

**权限与安全**

- 角色至少区分：**只读观察者**（所有查询/审计查看）、**运维操作员**（CP 受控写、触发维护动作）、**管理员**（ACL/配额/高危配置）；角色到 API 的权限在后端统一校验，前端隐藏按钮不作为安全边界；
- 鉴权沿用内部 SSO / 管理面认证，接口仅内网/运维网暴露；写请求记录操作人、原因、前后摘要、`requestId`；读请求访问敏感信息需脱敏并记录审计（按安全要求）；
- 高危操作（删除命名空间、修改全局配额、修改 ACL）在前端二次确认（输入目标 `serviceKey`/确认文案），后端仍执行 §12.3 的鉴权 + Leader 二次校验 + 审计；**可选双人审批**仅在后续安全需求提出时增加，不作为首版前置条件。

**刷新与规模约束**

- 管理查询使用独立线程池/限流（§13.2），不能抢占 Session/同步/推送/CP 线程；列表强制分页，聚合/导出走预计算或异步任务；
- 首版用**短轮询**（总览/列表 5~10s，详情按需 2~5s 或手动刷新），页面隐藏时停止刷新；如需实时刷新可选 SSE/WebSocket，但只推管理视图摘要，**不复用数据面 Subscribe 推送链路**；
- 控制台查询的服务实例规模以 20w 实例基线为上限做压测，验收「控制台查询不导致数据面 SLO 劣化」；
- 控制台自身无状态，不落业务数据；审计日志以后端存储/日志系统为准。

**分阶段交付**

- **M1a**：管理只读接口 + 控制台只读骨架（单节点：服务/实例/会话/推送指标与管理只读视图）、基础鉴权；无 CP 写；
- **M1b**：集群/成员/SWIM/epoch、per-source anchor、Gap/摘要/快照任务、日志预算、慢 peer 等同步运维视图；
- **M2**：CP 管控写页面（命名空间/服务/持久实例/权重策略/ACL/配额）、审计检索、幂等表/Raft/Watch 状态；
- **M3**：探测策略管理、完整告警/runbook 联动、容量与升级演练视图；可选审批流按安全需求评估。

**验收边界**

- 控制台只读页面不产生任何 AP/CP 状态变更；全部写操作可通过审计定位到 CP 写路径与 `requestId`；
- 不提供任何直接修改 AP 状态、直接改 Raft/CP 存储、绕过 Leader 二次校验的入口；
- 控制台服务停止或管理 API 被限流时，数据面注册/心跳/推送/同步/Raft 不受影响。

---

## 13. 容量、性能与资源隔离

### 13.1 规模估算与瓶颈

- 8 个 Discovery 节点 × 2w HTTP/2 连接 = 16w 连接；
- 200k 实例分布在 8 节点，单节点可能持有全量 AP 视图和多个服务的变更日志；
- 心跳：单节点约 2w/5s = 4000 帧/s（批量后更低），需避免每连接独立线程；使用 Netty/事件循环 + 批量处理；
- 推送：大量订阅 + 完整快照推送存在带宽放大风险（单服务大实例发版场景见第 16 节）：
  - 必须按 `(serviceKey, apRev, cpRev)` 缓存序列化快照并复用；
  - 队列只存 dirty 标记，不存完整快照对象；按连接/服务合并窗口只发最新版本；同连接同服务最多一个在途快照；
  - 单服务实例极多、变更速率极高时进入 `MASS_CHURN` 模式，发送轻量 `needSnapshot` 由客户端拉取，并限制快照并发与缓存大小；
  - 增量推送（DELTA，M2 正式实现）：在能力协商、基线匹配、增量链完整时，将推送字节从 O(实例数) 降为 O(变化量)；超出阈值或链缺失时回退完整快照；增量环与编码缓存纳入节点内存预算；
- 变更日志：单节点单服务 50w 条是硬上限，按服务多时总内存可能不可接受；必须额外设置**节点级日志总内存/总条数预算**，逼近时**按服务热度优先级提前截断**（热点保留、冷服务提前截断，见 7.2），**仅对落后 peer 触发快照**，同时告警；
- Raft：日志/快照与 AP 内存/网络隔离；CP 元数据量小，瓶颈主要在写延迟与 Watch 扇出。

### 13.2 资源隔离

- 线程池/队列隔离：
  - Session/心跳；
  - AP 同步/补齐/快照；
  - Push Engine；
  - CP Proxy/Watch；
  - Raft apply/RPC（混合部署时独立）；
  - 管理接口；
- 磁盘隔离：CP Raft 日志与快照使用独立目录/磁盘；AP 不写磁盘（除 epoch 文件）；
- 网络优先级：心跳/会话控制优先；快照拉取设置并发上限，防止快照风暴打满网络；
- 背压：推送队列、同步队列、快照任务、RPC 线程池均有界；满时降级/丢弃并标记 `needSnapshot`，不反压到心跳；
- JVM：推荐 G1（或更高版本可用时 ZGC）；控制单连接/单记录内存分配，避免大对象频繁分配。

### 13.3 性能验收

- **SLO 1 — AP 收敛 P99 ≤ 3s**：源变更提交 → 对端 `appliedChangeId` 追平并完成视图应用（跨节点同步完成；以集群内各对端 apRev 达成计算）；
- **SLO 2 — 推送延迟 P99 ≤ 500ms**：本节点 `apRev` 推进完成 → 帧编码发出 → 订阅客户端本地应用（正常负载、正常模式）；
- **降级 SLO（单独统计、单独基线，不共用 500ms）**：`MASS_CHURN` 合并窗口模式（500ms~1s 合并窗口叠加投递）与 `needSnapshot`/快照降级拉取路径；由发版风暴压测给出基线；
- 快照 bootstrap 时间按服务规模设定基线（单独记录）；
- CP 写 P99、ReadIndex P99、Watch 传播滞留在压测报告中给出；
- 在 8 节点、2w 连接/节点、20w 实例基线下的 CPU/内存/GC/网络指标满足容量规划。

---

## 14. 故障场景处理矩阵

| 场景 | 检测 | 处理 | 一致性/数据影响 |
|---|---|---|---|
| 客户端进程崩溃 | 连接断开 / 心跳停止 | fast path 3s 宽限 → 删除+tombstone；slow path 15s 兜底 | 实例在宽限后下线；新节点重注册凭事件时间胜出 |
| 客户端静默失联（TCP 半开） | TTL 慢扫描 | `now - lastHeartbeat > 15s` 删除+tombstone（事件时间为最后心跳） | 不误删之后发生的新注册 |
| 客户端主动注销 | Deregister | 立即删除+tombstone | 立即广播/最终一致 |
| Discovery 节点宕机/重启 | Gossip DEAD；新 epoch | 存活节点宽限后驱逐该 source 临时实例；节点重启新 epoch，旧数据作废；客户端 failover 重注册 | AP 可用性优先；重启节点从对端 bootstrap；新 epoch 清理旧数据 |
| 网络分区（节点仍存活） | Gossip 异常/摘要不一致 | 各自继续接收注册心跳；分区恢复后按 anchor 拉取增量/快照；LWW 处理冲突 | 分区期间可能看到旧实例；恢复后收敛；不进入 Raft |
| SWIM 探测超时/抖动（假死） | 直接探测超时 500ms | 间接探测 K=2；仍失败标 SUSPECT（不驱逐、不隐藏、不触发宽限）；收到反驳则递增 incarnation 恢复 ALIVE；SUSPECT 持续 3s 才 DEAD；DEAD 谣言传播窗口 6s；DEAD 成员可用更高 incarnation 反驳重新加入，已排期驱逐任务必须取消，已驱逐则按 source 恢复走基线快照 | 不因短暂抖动驱逐实例；incarnation 反驳不改变 AP epoch，不触发新 epoch 清理 |
| 探测节点故障/双探测竞态 | SWIM DEAD 或策略变化触发重算；服务锁内 CAS | 其他 ALIVE 节点按 rendezvous hash 接管；接管节点从 AP 快照恢复 overlay，拿到新结果前保持最后状态、不产生翻转；重叠探测同结果忽略、异结果按 HLC/LWW 收敛；无 ALIVE 节点时保留最后状态并告警，不批量置 UNHEALTHY | 不误摘、不虚假翻转、不删除实例 |
| Gap（seq 跳变） | `seq > applied + 1` | 缓冲 1000 条，PullChanges 区间补齐，按序应用再回放 | 缓冲溢出/截断 → 快照对齐 |
| 变更日志截断 | Pull 返回 truncated | 放弃增量，拉取快照 | 快照替换 anchor，避免数据缺口 |
| Pull 持续失败/空返回无进度 | 重试计数/超时 | 有限重试后升级快照 | 防止无限重试风暴 |
| 新 epoch 到达 | 启动 `AnnounceEpoch` 通告（或 ClusterSync/Gossip 携带）；epoch 变大 | 对端立即 `resetSourceForNewEpoch`：丢弃旧流 anchor/旧 epoch 状态/该 source 健康 overlay，触发按 source 的内部快照对齐，缓冲实时事件 | 防止旧 epoch 旧数据复活；无新注册也能即时感知 |
| epoch 回退（dataDir 丢失） | 通告 epoch 小于集群已知该 nodeId 最大 epoch | 拒绝加入，返回 `EPOCH_ROLLBACK`；运维以新 nodeId 重新加入 | 禁止旧 epoch 复用；不冒旧数据复活风险 |
| 摘要不一致修复 | 30s 摘要 hash 不等 | 仅 nodeId 较小方发起；按 anchor 向量逐 source 拉增量（窗口内），跨 epoch/窗口外/同 anchor 不同摘要则拉内部快照；单服务 single-flight + jitter；修复后复算摘要 | 修复输入明确（anchor + prunedThroughSeq），双向不踩踏 |
| 源端日志截断（墓碑清理） | 超 5min / 字节阈值 / 50w 条 | 源端截断续传 `prunedThroughSeq`；接收端 prune 本地 `seq <= prunedThroughSeq` 的墓碑；落后过多则升级快照 | 接收端墓碑闭环清理，不永久残留、不反复摘要不一致 |
| Resume 失败 / 并发 Resume | Hello 携带旧或过期 token | 服务端直接新建会话 `resumed=false`、`code=OK`；每次成功 resume 轮换 token；并发以服务端最新 token 为准 | 无双 token 并存；客户端按首帧/新会话重建 |
| 慢 peer / 发送队列满 | ClusterSync 出向队列有界满 | 丢弃该 peer 当前批次并标记待补拉，绝不阻塞本地写/心跳/推送；摘要/快照补齐 | 慢 peer 不影响其他节点；最终一致 |
| needSnapshot / MASS_CHURN 拉取风暴 | 客户端集中拉快照 | 服务端 single-flight + 并发限流 + 可重试错误 + `retryAfterMs`；客户端 jitter + 指数退避 + 请求合并；`MASS_CHURN` 滞回退出 | 不产生快照风暴，不拖垮源节点 |
| 推送流与拉取流乱序 | Subscribe 帧与 Fetch 分片交错 | 客户端统一按 `(apRev, cpRev)`/`snapshotId` 判定丢弃旧帧、禁止跨快照混拼；拉取 single-flight | 视图不被旧数据覆盖 |
| 快照传输失败/校验失败 | 校验和/超时 | 丢弃不完整快照，切换健康对等节点重试，持续告警 | 不部分应用损坏快照 |
| 推送队列溢出 | 队列满 | 标记 `needSnapshot=true`，丢弃中间积压；客户端主动拉快照 | 不阻塞心跳/CP，最终一致 |
| DELTA 基线失配/增量环淘汰/校验失败 | 客户端校验 base 版本、deltaChecksum、viewDigest；服务端检查增量链 | 客户端保留旧视图并立即 FetchServiceSnapshot；服务端链缺失直接发 SNAPSHOT；禁止部分应用 DELTA | 最终以完整快照为准，视图一致 |
| SDK 磁盘缓存损坏/过期 | 启动加载校验版本头/checksum；TTL/LRU | 校验失败删除并忽略；过期淘汰；加载视图标记 stale，不参与版本比较、不作 DELTA 基线；在线首帧快照覆盖清除 stale | 不影响在线语义；未开启 allowStaleOnStartup 时不使用旧视图 |
| 适配层过载/故障 | 适配层自身限流与健康检查 | 独立进程、独立限流/熔断，可整体降级关闭；blocking query index 不匹配/跨节点直接返回当前快照；核心路径不受影响 | 核心注册/订阅/CP 不受影响 |
| 客户端消费慢 | 发送缓冲超限 | 断开订阅流/连接，SDK 重连重订阅 | 客户端需要重连恢复 |
| 单服务大规模发版（实例同时上下线） | 连接重建、注册/注销速率、事件日志增长、推送队列深度、快照任务 | 批次注册/批量同步、条件删除、推送合并窗口+dirty 标记+编码复用、`needSnapshot`、快照限流与错峰；发版侧分批/抖动 | 详见第 16 节；不误删新注册、不复活旧实例，其他服务不被热点拖垮 |
| 推送丢失/乱序/重复 | 客户端版本比较/周期拉取 | 完整快照覆盖；DELTA 校验失败回退完整快照；`needSnapshot` 立即补拉；60s 兜底 | 最终一致 |
| Raft Leader 故障 | Raft 选举超时 | 新 Leader 选出，补齐日志；Discovery CP Proxy 重连新 Leader；Watch 续接 | CP 短暂不可写，AP 不受影响 |
| Raft 过半不可用 | Raft 状态 | CP 写失败返回可重试错误；ReadIndex/LeaseRead 失败/降级；LocalCacheRead 仍可读缓存 | AP 注册心跳订阅正常 |
| CP Watch 断流/落后 | Watch 错误/索引差 | 自动重连；日志压缩则安装 Raft 快照并重建缓存 | CP 缓存最终追平 |
| CP 幂等重试 | 相同 key 重复到达 | 返回首次完全一致的业务结果；不同 payload 返回冲突 | 不重复执行副作用 |
| 时钟漂移 | 节点时钟监控/HLC | 告警；LWW 边界文档化；极端漂移人工介入 | 可能导致冲突裁决异常，需 NTP 保障 |
| 滚动升级 | 协议版本不一致 | 请求头携带 protocolVersion；服务端兼容旧格式；灰度发布 | 不中断订阅/会话；必要时提示重启/重连 |
| 磁盘满（Raft） | 磁盘监控 | 停止 CP 写入/触发告警，保护 AP；清理/扩容恢复 | 不影响 AP 注册心跳 |
| 同端点 AP/CP 并存 | 合并逻辑 | 按合并优先级输出一条；持久删除可回退到存活临时实例 | 视图一致 |

---

## 15. 里程碑与落地顺序

### 阶段 0：协议冻结（进入编码前）

交付：
- 本设计文档定稿（v1.2）；
- `proto` 定义：Session（含 P0-6 Resume 语义）、Subscribe、Snapshot/DELTA 推送帧（`PushType`、`baseVersion`、`viewDigest`）、`capabilities`、`PullChanges`、`ClusterSync`（含 `EpochAnnounce` 控制帧）、`AnnounceEpoch`、`FetchInternalSnapshot`（`InternalApSnapshot`）、`ServiceDigest`（anchor 向量 + `prunedThroughSeq`）、`ChangeBatch.prunedThroughSeq`、SWIM Gossip/Ping（含 `incarnation`）、CP 预留 RPC；
- **探测策略字段不在阶段 0 proto 范围**（M3 实现时再新增，避免提前冻结未验证结构）；
- **所有内部 RPC 字段携带 `protocol_version`**；
- 错误码（含 `EPOCH_ROLLBACK`）与协议版本兼容规则；
- 基础测试框架（单节点 + 多节点本地集成测试、故障注入开关）。
- **编码实施前基线（第 20 节）**：工程与依赖选型、模块划分与依赖方向、并发模型与锁层级、错误码 → 传输层映射表；

验收：
- 所有消息字段/语义与本设计文档 + 冻结附录逐条对齐；
- **文档/proto 漂移检查清单逐项通过**：`InstanceRegistration` 无 weight（AP 不承载权重）、无 `sessionId`（流隐式绑定）、无客户端健康上报帧、`SyncChanges` 已统一为 `ClusterSync`、无探测策略字段、四类快照命名与类型分离（1.4）；
- proto 兼容性检查（未知字段忽略、旧版本快照/推送可解析）。

### M1a：AP 单节点完整链路（P2-1 拆分）

范围：
- `OpenSession` 会话、**Hello/Resume 语义（P0-6：resume 失败新建会话 `resumed=false`+`code=OK`、token 轮换、并发 resume）**、批量心跳、断连宽限 3s、慢扫描 15s、时间轮/批量宽限到期；
- 临时实例注册/注销/元数据更新：**重复注册幂等（内容相同不分配 seq）、内容变更产生 `METADATA_UPDATE`、批量逐实例结果**、条件删除（防误删同端点新注册）；
- AP 状态模型与 `(epoch, seq)` origin 日志结构、墓碑随日志、per-service `apRev`；
- 健康 overlay 数据结构、独立 `CHANGE_TYPE_HEALTH_STATUS`、翻转才产生事件、多来源 HLC 收敛模型（4.4）；不含自动探测与客户端上报；
- 完整服务快照推送（`ClientServiceSnapshot`）、`needSnapshot`、推送 dirty 标记 + 合并窗口 + 编码复用 + 单在途 + 背压；协议预留 `PushType`/DELTA 帧字段、`capabilities` 与 `viewDigest` 协商，服务端默认 `pushMode=SNAPSHOT_ONLY`；
- SDK：会话、心跳、订阅、首帧基线、版本去重、基础负载均衡、批量注册、优雅下线、乱序帧版本丢弃（P1-3）、可选本地磁盘快照缓存（默认关闭，见 10.4）；
- 基础指标与日志（含 SLO 指标定义：`ap_convergence_latency` / `push_delivery_latency` / 降级指标）；管理只读接口与控制台只读骨架（12.4）。

验收（M1a）：
- 单测覆盖会话/宽限/恢复、Resume 失败与并发 token 轮换、重复注册幂等与批量部分失败、条件删除、墓碑 LWW、健康 overlay HLC 收敛与 tie-break、推送首帧/`needSnapshot`/乱序丢弃、SDK 磁盘缓存原子写/校验失败丢弃/stale 语义（若启用）；
- SDK 三种接入形态契约测试通过（普通 Java / Spring Framework 5 / Spring Boot 2 与 Boot 3 两套 starter）；CI 按 §20.5 四档矩阵全部通过（JDK 8 / 11 / 17 / 21 × 四种形态，Boot 3 starter 仅 JDK 17+），class 文件版本断言通过；
- 单节点集成测试覆盖注册/注销/心跳/订阅/推送、崩溃宽限恢复、单节点发版风暴基础（大量实例批量上下线、慢消费者 `needSnapshot` 恢复、热点服务不阻塞推送）。

### M1b：AP 多节点同步与成员管理

范围：
- **启动 epoch 通告（P0-1）**：`AnnounceEpoch` + ClusterSync/Gossip 携带，`resetSourceForNewEpoch` + 按 source 拉内部快照；**epoch 回退拒绝（`EPOCH_ROLLBACK`，运维以新 nodeId 加入）**；
- SWIM 风格 Gossip：`incarnation` 反驳、直接探测 + 间接探测（K=2）、SUSPECT 3s 不驱逐、DEAD 判定与 6s 谣言传播保留窗口、状态裁决（`upEpoch` → `incarnation` → 严重度 DEAD > SUSPECT > ALIVE）、仅 DEAD 触发源不可达、**反驳取消待执行驱逐任务**、成员向量反熵；
- per-source anchor；Gap 缓冲 1000、`PullChanges` 补齐、截断/溢出/无进度升级快照；**`prunedThroughSeq` 透传与接收端墓碑 prune（P0-3）**；
- 内部快照（`InternalApSnapshot`）Bootstrap 与原子切割、按 source scope 对齐、服务端 single-flight + 并发限流；
- 内部摘要 30s（含 `prunedThroughSeq` 与 anchor 向量）：**发起规则（nodeId 较小方）+ 单服务 single-flight + anchor 差值增量修复 → 快照升级（P0-4 / P1-6）**；
- 修改日志字节预算（主阈值）+ 条数/时间阈值截断与告警（P1-5）；慢 peer 丢弃批次 + 待补拉标记（P1-1）；
- 发版风暴基础能力：AP 同步批量编码/批应用、大 Gap 直接升级快照、`MASS_CHURN` 降级与滞回退出、`needSnapshot` 拉取 single-flight/限流/客户端 jitter 退避、公平性隔离；
- SDK：failover、重连、恢复注册/订阅、重连退避抖动、可选连接分片。
- 管理后台多节点只读视图（12.4）：成员/SWIM/epoch、per-source anchor、Gap/摘要/快照任务、日志预算、慢 peer。

明确不含（M1a/M1b 共同）：JRaft/CP 真实写（CP 写返回 `UNSUPPORTED` 或明确未启用）、幂等表、持久实例/策略、ACL/配额完整运营能力、自动健康探测（M3）、DELTA 增量推送实现（M2）、生态兼容适配层（按需，M3 之后）。

验收（M1b）：
- 单测覆盖顺序/重复/旧 epoch、Gap 缓冲与回放、截断/溢出/无进度、bootstrap anchor、新 epoch 清理、epoch 通告与回退拒绝、接收端墓碑 prune 水位、服务摘要 anchor 修复与发起规则；SWIM 间接探测、DEAD 谣言 6s 窗口、状态裁决、SUSPECT 反驳只递增 incarnation 不触发新 AP epoch、仅 DEAD 驱逐与恢复、反驳取消待执行驱逐；慢 peer 丢弃与补拉；
- 集成测试覆盖三节点同步、Bootstrap、崩溃宽限恢复、Failover、订阅推送与 `needSnapshot`、epoch 通告/回退、管理 HTTP；
- 发版风暴测试：单服务大规模实例批量下线/上线、同端点重启不误删、慢消费者 `needSnapshot` 恢复、热点服务不阻塞其他服务、拉取风暴限流生效；
- 多节点测试满足 AP 收敛（P99 ≤3s）与推送延迟（P99 ≤500ms）基线（小规模压测），降级路径单独记录。

### M2：CP 链路与合并视图

范围：
- 引入 JRaft，CP 状态机、文件日志存储/快照（纯 Java `FileLogStorage`，不依赖 RocksDB 本地库）；
- CP 类型：命名空间、服务策略、持久实例、权重/灰度/熔断、基础 ACL/配额策略；
- CP 写路由/Leader 转发/重试；
- 幂等表：随快照持久化、**按 Raft 日志 `proposedAtMs` 判定 8min / 数量上限 GC（禁止本地墙钟）**、重复返回原始结果、payload hash 冲突、**单条响应体上限 64KB（超限拒绝）**；
- CP Watch 与本地缓存、Leader 切换续接、快照重建；
- 读模式：默认 `ReadIndex`、`LocalCacheRead` opt-in、`LeaseRead` 可选开关与自动降级；
- `cpRev` 接入、合并视图、`(apRev, cpRev)` 二元组、完整快照推送、Watch 快照原子性；
- DELTA 增量推送：服务端有界增量环（5min/100 版本/节点字节预算）、连接级 `lastSentVersion` 合并、快照/增量大小择优、编码缓存、客户端原子应用与 `viewDigest` 校验、基线失配/链缺失/校验失败回退完整快照、`capabilities` 协商与 `SNAPSHOT_ONLY` 回滚开关；
- 高危操作 Leader 二次校验、ACL 缓存与 CP 写审计基础；
- 管理接口 CP 写与查询；管理后台 CP 管控写页面与审计检索（12.4）。

验收：
- CP 写/幂等重复返回完全一致结果；幂等表随快照恢复；**幂等 GC 在不同副本上结果一致（按 `proposedAtMs`）**；响应体超限被拒绝；
- Leader 故障切换期间 CP 写重试成功、AP 不中断；
- ReadIndex 线性一致测试、LocalCacheRead 传播窗口测试、LeaseRead 降级测试；
- Watch 断流/日志压缩快照安装、合并视图版本与内容一致性测试；
- 持久实例 + 临时实例合并、同端点优先级、健康 overlay 隔离测试；
- DELTA 等价性测试：快照与 DELTA 应用结果及 `viewDigest` 一致；基线失配、增量环淘汰、分片校验失败、`needSnapshot` 一律回退完整快照；`MASS_CHURN` 下 DELTA 与快照带宽对比；**故障注入覆盖：增量环淘汰、基线失配、校验和错误、分片乱序、客户端离线超窗；且「全快照兜底」在 `disableDeltaPush` 任意取值下均可用（不可降级的安全基线）；交付默认为 `disableDeltaPush=true` 仅灰度放量**。

### M3：探测、配额、监控与混沌压测

范围：
- 健康主动探测闭环：CP 探测策略（M3 引入 proto 探测策略字段）、rendezvous hash 指派、TCP/HTTP(S)/gRPC 探测、并发/超时/退避/抖动限制、失败/成功阈值防抖、接管保持最后状态、双探测 CAS + 4.4 健康 overlay 收敛模型（HLC + `healthSourceNodeId` tie-break）、**探测节点 DEAD/换 epoch 时其 `UNHEALTHY` overlay 失效并随 source 快照清理**、无 ALIVE 探测节点不误摘只告警、探测指标；探测结果只走 AP；
- 配额：接入节点本地限流完善、CP 全局策略预校验、限流指标；
- 运维：Prometheus + Grafana 仪表盘与告警、管理后台全量视图与运维动作（探测策略、告警 runbook、审计完善，见 12.4）、滚动升级演练；
- 性能与稳定性：8 节点/2w 连接/20w 实例基线压测；**单服务大规模发版专项压测（大量实例同时下线/上线、大订阅扇出、连接重连风暴、Gap/快照风暴、DELTA 带宽与回退）**；混沌测试（分区、杀节点、杀客户端、慢消费者、快照风暴、Raft 磁盘满/Leader 连续切换、时钟漂移）；SWIM/Gossip 压测与假死率/参数调优；
- 可选优化：快照压缩/分片优化、缓存热点优化；
- 生态兼容适配层（按需）：HTTP OpenAPI、blocking query、DNS SRV、Nacos/Consul 只读优先、xDS 可选；独立部署、独立限流/鉴权/审计、可降级关闭；
- 兼容性：协议版本灰度和回滚验证。

验收：
- 容量基线压测满足 **AP 收敛 P99 ≤3s** 与 **推送延迟 P99 ≤500ms（正常模式）** 两条独立 SLO；`MASS_CHURN`/快照降级路径按单独降级 SLO 基线验收（不与 500ms 共用）；发版风暴场景下无错误删除/复活、无 OOM/队列无界增长、其他服务 P99 不显著劣化；
- 混沌测试后自动收敛、无数据复活/无错误删除；
- 发版风暴下 DELTA 生效且异常回退完整快照后视图一致；探测接管/无探测节点/双探测竞态收敛测试通过；适配层故障不影响核心路径；
- 监控告警覆盖关键指标；探测、配额、审计闭环。

---

## 16. 专项场景：单服务大规模实例同时上下线（发版）

### 16.1 场景定义与主要挑战

某个服务拥有大量实例（单服务可达数千到数万，集群总实例 20w 基线），业务发版时可能在一个时间窗口内大量实例同时下线、同时上线。该场景会同时放大五个链路：

1. **会话与连接**：大量连接断开/重连，宽限期定时器、注册请求、认证与节点接入出现尖峰；
2. **AP 变更**：短时间产生大量 `DEREGISTER` + `REGISTER` 事件，`seq` 快速增长，origin 日志、复制带宽、对端 Gap 缓冲与快照任务承压；
3. **订阅推送**：大量订阅者同时看到服务变化，完整快照推送存在 `O(实例数 × 订阅者数)` 的序列化与网络放大；
4. **一致性与竞态**：旧会话宽限到期删除与新会话同端点注册并发，必须避免误删新注册、避免旧墓碑覆盖新注册、避免快照期间漏事件；
5. **容量与配额**：滚动更新期间新旧实例并存，配额可能临时超限；连接数可能瞬时逼近容量基线。

> 重要边界：如果发版策略是一次性把所有实例全部下线，注册中心无法凭空提供可用实例；业务无中断依赖发版侧分批/波浪发布与优雅下线。注册中心的职责是：**吸收风暴、不雪崩、不误删、不阻塞其他服务、尽快收敛**。

### 16.2 设计原则

1. **批量化**：注册、注销、心跳、同步、状态应用、推送全部支持批量；
2. **轻队列 + 最新快照**：推送队列只存 dirty 标记和最新版本，不存每个版本的完整快照对象；
3. **合并窗口**：同一连接/服务在窗口内合并为一次最新视图推送（完整快照或 DELTA，见 9.5），异常时退回 `needSnapshot`；
4. **热点隔离与公平**：单服务发版风暴不得饿死心跳、CP、其他服务推送；
5. **正确性优先**：条件删除、LWW、快照 anchor 与缓冲回放不能被性能优化破坏；
6. **发版侧协同**：SDK 提供优雅下线、批量注册、重连抖动、可选连接分片；运维侧建议分批发布；
7. **专项压测验收**：把“单服务大规模发版”作为独立验收场景，而不是只测稳态。

### 16.3 客户端 / SDK 发版侧支持

1. **优雅下线**：
   - SDK 提供 `deregisterOnShutdown`（默认可开）：进程收到关闭信号后，对托管临时实例发送批量 `Deregister`，等待 Ack 或短超时（默认 1s），再关闭会话；
   - 可选先调用管理摘流接口，等待短暂传播窗口让调用方停止路由，再注销（阶段 0/M1 无客户端健康上报帧，不依赖客户端上报 `UNHEALTHY`）；
   - 无论优雅下线是否成功，服务端 fast path 3s 宽限 + slow path 15s TTL 都能兜底，不依赖客户端配合保证正确性；
2. **批量注册**：
   - 单 `Register` 帧建议最多 1000 个实例，超过时分帧流水线发送，服务端逐帧 Ack；
   - SDK 支持配置注册并发上限、帧间间隔、失败重试（指数退避 + jitter）；
3. **重连抖动与节点均衡**：
   - 重连退避：指数退避 + full jitter（base 200ms，max 30s），禁止所有客户端固定节奏同时重连；
   - 种子节点随机化：不总是选择第一个种子；收到 `OVERLOADED` / `RATE_LIMITED` 时带 `retryAfterMs`，SDK 切换节点并退避；
   - 服务端可在 Hello/HelloAck 中返回建议负载信息或重定向节点，SDK 据此分散连接；
4. **可选连接分片（超大客户端服务）**：
   - SDK 配置 `connectionShards > 1` 时，将托管实例按确定性 hash 分片到多条连接/多个 Discovery 节点，每个分片独立会话与心跳；
   - 避免“超大客户端服务所有实例都挂在同一个 source 节点”形成单点热点；实例生命周期绑定所在分片连接；
   - 默认 1 条连接，按需开启；
5. **同端点重启**：
   - 新进程注册事件时间晚于旧连接断连时间，LWW 保证新注册胜出；
   - 旧会话宽限到期/慢扫描必须做条件删除，不能删除新会话的新注册。

### 16.4 服务端接入层：会话风暴与注册尖峰

1. **接入过载保护**：
   - 每节点连接数上限、accept 速率限制、每主体/每 IP 连接与注册速率限制；
   - 过载返回可重试的 `OVERLOADED` / `RATE_LIMITED`（带 `retryAfterMs`），不要直接断开已有健康连接；
   - 心跳/会话控制优先级高于注册/注销，注册/注销高于查询与推送；
2. **批量注册处理**：
   - 服务端在服务级锁内批量校验、批量分配 `seq`、批量写 origin 日志、批量更新状态，减少锁竞争和逐条处理开销；
   - 按服务/主体/节点使用令牌桶平滑突发；有界排队，超时返回可重试错误；
   - 配额与限流错误区分：`QUOTA_EXCEEDED` 表示超出实例上限（不重试/需调额），`RATE_LIMITED` 表示瞬时过载（可重试）；
3. **宽限期调度**：
   - 不使用每会话独立 Timer 线程；采用分层时间轮或桶化扫描（tick 100ms~1s），批量处理到期会话；
   - 到期删除按服务批量生成 tombstone 事件、批量同步、批量更新 `apRev` 与触发推送；
   - 宽限期内 Resume 成功直接取消到期项；
4. **条件删除（防误删关键规则）**：
   - 所有删除（显式注销、宽限到期、TTL 慢扫描、源下线驱逐）必须带条件：仅当当前记录仍属于该 `(sessionId/sourceNodeId/epoch)` 且事件版本未被更新时才删除；
   - 若同端点已被新会话或其他 source 以更新事件版本注册，旧删除动作直接跳过，不生成会覆盖新记录的墓碑；
   - 墓碑事件版本取旧会话的 `disconnectedAtMs` 或最后心跳时间，确保之后的新注册事件版本更大；
5. **节点负载保护**：
   - 注册风暴时 AP 同步/推送队列有界；超过阈值进入背压/降级，但不把压力传导到心跳与 CP；
   - 监控指标：连接接受速率、注册/注销 QPS、限流拒绝数、宽限到期批次大小、条件删除跳过次数。

### 16.5 AP 同步链路：批量复制、Gap 与快照优化

1. **批量编码与批量应用**：
   - `ChangeBatch` 在一个 source/服务内打包连续 `seq` 的事件，支持压缩（重复元数据 delta/字典压缩），单批有字节/条数上限（可配置）；
   - 接收端在服务级锁内批量按序应用，批内更新 anchor，统一递增 `apRev` 并只触发一次后续推送计算；
   - 批内缺口/乱序仍按 7.3 的 Gap 规则处理；
2. **大 Gap 直接升快照**：
   - 若一次补齐的区间超过阈值（例如 >2000 条，或超过该服务当前记录数一定比例），或补齐期间实时事件速率过高导致缓冲使用 >80%，直接放弃增量，拉取该 `(source, service)` 快照；
   - Pull 支持流式分页、最大在途批次数和字节数限制；应用一批、回放一批，避免一次性加载全部事件；
3. **发送端流控与公平**：
   - 源节点对每个 peer 使用有界在途批次/字节窗口；批次按服务打包并压缩；
   - 多服务在同一节点间复用 `ClusterSync` 时，按服务公平调度/独立队列，单热点服务不能阻塞其他服务；
   - 对端内存保护：接收队列有界，按服务限速，过载时优先保留心跳/控制，必要时触发 `needSnapshot`/快照对齐；
4. **摘要与对齐节流**：
   - 发版期间摘要可能频繁不一致；每个服务同一时刻最多一个对齐任务，避免对齐风暴；
   - 对齐失败/快照失败按退避重试，禁止紧循环重复拉取；
5. **变更日志与预算**：
   - 事件量增加仍受 5min / 字节上限（主）/ 50w 条 三阈值与节点总内存/总条数预算约束；高频发版优先由时间窗口截断；
   - 监控单位时间事件数、日志占用、截断次数、最老可用 seq；接近预算时告警并提前触发对端快照收敛。

### 16.6 快照生成与安装优化

1. **快速捕获、锁外序列化**：
   - 服务状态使用 copy-on-write/不可变结构或版本化快照；在服务级锁内只做轻量引用捕获（视图引用 + anchor 向量 + 版本），序列化、压缩、checksum 在锁外执行；
   - 保证快照内容与 `(apRev, cpRev)` / anchor 向量是同一原子切割，同时不长时间阻塞服务写；
2. **并发与缓存限制**：
   - 同一服务同一时刻最多 1 个序列化任务；每节点限制并发快照任务总数（如 4，可配置）；
   - 缓存最近若干 `(serviceKey, apRev, cpRev)` 的编码快照供推送和拉取复用；按字节上限 LRU 淘汰，避免缓存多个超大快照导致 OOM；
   - 快照分片（如 256KB/512KB）+ checksum，流式发送；大快照优先引用计数/零拷贝复用；
3. **安装与回放**：
   - 接收端原子替换 scope 状态并设置 anchor；安装期间实时事件进入有界缓冲；
   - 安装完成后批量回放 anchor 之后的事件；若安装期间缓冲溢出，放弃本次并退避后重新拉取最新快照，避免死循环；
   - 多节点同时需要同一服务快照时，摘要/拉取加随机错峰与并发上限，防止源节点被打爆；
4. **源下线与恢复**：
   - 发版期间节点重启/宕机可能导致大量实例迁移到其他 source；客户端重注册产生的新事件版本应覆盖旧 source 的旧记录；
   - 新 epoch 基线快照为空时旧临时实例作废，客户端 failover 重注册后恢复；恢复过程中的快照与缓冲规则不变。

### 16.7 推送引擎：合并窗口、dirty 标记与大规模服务模式

**核心数据结构**：

- 每连接/服务维护 `SubscriptionState`：`dirty` 标记、最新 `(apRev, cpRev)`、是否 in-flight、上次发送完成时间；
- 不把快照对象放入每个连接的待发队列；发送线程/分片 worker 按需从服务快照缓存获取最新不可变编码帧；
- 每连接有界发送预算（帧数/字节/内存），每服务有合并窗口与令牌桶。

**发送流程**：

1. 服务视图变化 → 将对应服务的所有订阅标记 `dirty=true`，更新最新版本（不立即入队大对象）；
2. 若该连接/服务当前没有 in-flight 快照且合并窗口已过 → worker 按 9.5 取最新视图编码（完整快照或合并 DELTA，择优），发送分片帧；
3. 发送期间又发生变化 → 只更新 dirty 与最新版本，不排队第二个快照；当前发送完成后检查 dirty，窗口满足后再发最新版本；
4. 同一服务所有订阅者复用同一份编码快照，降低序列化 CPU；不同连接独立流控；
5. 队列溢出/慢消费：发送轻量 `needSnapshot=true` 帧并丢弃未发完整快照任务；客户端收到后主动拉取；
6. 慢消费者连续超预算：断开该订阅流/连接，保护节点内存与公平性。

**合并窗口与 MASS_CHURN 模式**：

- 默认合并窗口：200ms（可配置 100ms~1s）；
- 自动进入 `MASS_CHURN` 模式的条件（可配置，示例）：服务实例数 > 5000，或该服务变更速率 > 100 事件/s，或短时间上线/下线事件比例突增；
- **`MASS_CHURN` 退出条件（滞回，P1-2）**：需同时满足才退出，避免在阈值附近来回抖动——① 最近连续 N 个合并窗口（默认 N=3）变更速率低于进入阈值的 50%；② 最近 30s 内该服务无超过进入阈值 10% 的突发；③ 无 in-flight 快照发送；退出后合并窗口恢复默认 200ms；模式进入/退出均记录指标与日志；
- `MASS_CHURN` 模式下：
  - 合并窗口放大到 500ms~1s；
  - 合并窗口后同时估算“合并后的最新完整快照”与“合并后的 DELTA”编码大小，选择较小者发送；完整快照和 DELTA 都必须使用编码复用与单在途，且受连接预算约束；
  - 当订阅扇出、队列或内存超过保护阈值时，降级为发送轻量 `needSnapshot` 通知（携带最新 `(apRev, cpRev)`），由 SDK 调用 `FetchServiceSnapshot` 拉取；拉取接口做并发限制与客户端 jitter/退避；
  - 不改变冻结附录的“完整快照为强制基线”语义：`needSnapshot` 仍是异常/过载时的标准补拉信号，DELTA 不可构造时直接发完整快照；
  - 发射侧过载时对拉取风暴的防护：`FetchServiceSnapshot` 对同一 `(serviceKey, apRev, cpRev)` single-flight + 编码缓存复用 + 单连接/节点并发上限（超限返回可重试错误 + `retryAfterMs`）；客户端收到 `needSnapshot` 后 jitter + 指数退避（base 200ms / max 30s）且单服务同时仅一个拉取请求；
  - **降级 SLO 标注**：`MASS_CHURN` 合并窗口与 `needSnapshot`/快照降级路径的投递时延不纳入 500ms 推送 SLO，使用独立指标（`push_delivery_latency{mode=MASS_CHURN|SNAPSHOT_DEGRADED}`）与独立阈值；
- **增量推送（DELTA，M2 正式实现）**：发版批次内只推送变化端点集合（`added/updated/removed` + 策略变化），把大量订阅的带宽从 O(N) 降到 O(K)；发版期间连续上下线由服务端增量环与连接级 `lastSentVersion` 合并为一条增量链；仍必须保留完整快照基线、增量链完整性校验、大小阈值与 `needSnapshot` 兜底；客户端原子应用失败或链缺失一律回退完整快照。

**公平性与隔离**：

- 按连接/服务轮转调度，热点服务不能饿死其他服务；
- 推送 worker 按连接分片隔离，限制单连接/单服务占用；
- 心跳控制流独立 HTTP/2 stream + 独立队列，优先级最高；CP 强一致读写、快照小包优先于大快照推送；
- 大快照分片发送时允许交错控制帧，避免单大帧阻塞心跳。

### 16.8 配额与容量：发版重叠期

1. **实例配额预留**：
   - 滚动更新期间新旧实例并存；本地限流需支持 `maxSurge`/突发配额或运维临时调额；
   - 配置单服务/单会话上限时计入发版 surge，避免误拒合法新实例；
   - 明确区分 `QUOTA_EXCEEDED`（需调额）与 `RATE_LIMITED`（可重试）；
2. **连接容量**：
   - 8 节点 × 2w 连接是基线；发版重连峰值通过客户端抖动、节点均衡、多实例复用连接/连接分片控制；
   - 监控节点连接数/accept 速率；接近上限时自动扩容/引导重连到其他节点；
3. **内存预算**：
   - 变更日志、Gap 缓冲、快照编码缓存、推送发送缓冲统一纳入节点内存预算；
   - 发版模式限制缓存快照数量与总字节，优先服务热点但不允许无限增长；
4. **对别服务的影响**：
   - 热点服务发版期间，非热点服务的心跳、订阅推送、CP 写延迟不得显著劣化；通过队列隔离、公平调度和压测验证。

### 16.9 推荐发版协作流程（端到端）

1. 发版平台按波次发布（建议每批 ≤10% 或 ≤500 实例，批间隔 ≥ AP 收敛窗口；可按业务容量调整）；
2. 下线批次的 SDK 优雅下线：批量 `Deregister`（或先 UNHEALTHY 摘流）→ 等待 Ack/短超时 → 关闭连接；异常崩溃由宽限/TTL 兜底；
3. 新实例启动：SDK 抖动重连/均衡节点 → 新建会话 → 批量注册；
4. 服务端批量分配 seq、写日志、批量同步；对端批量应用、合并推送；
5. 订阅者收到最新完整快照或 DELTA（校验失败、链缺失或 `needSnapshot` 时拉取完整快照）；慢消费者被限流/断开并重连恢复；
6. 发版结束 30s 内摘要校验确认全集群收敛；检查指标：无错误删除、无旧实例复活、无热点拖垮其他服务。

### 16.10 专项验收与压测场景

| 场景 | 构造 | 验收标准 |
|---|---|---|
| A. 单服务大波次发版 | 单服务 2w 实例、大量订阅者，30s 内全部下线并重新上线 | 无错误删除/复活；对端最终一致；推送合并生效（推送帧数远小于事件数）；无 OOM/队列无界增长；其他服务 P99 不显著劣化 |
| B. 连接/会话风暴 | 单节点瞬时 1w 连接重连 + 批量注册 | accept/注册限流返回可重试错误；SDK 退避后全部成功；节点稳定 |
| C. 发版期间 Gap/快照风暴 | 发版期间断链、恢复、节点重启 | 大 Gap 直接升快照/分页补齐；快照任务有并发限制与缓存复用；不发生快照风暴 |
| D. 同端点新旧会话竞态 | 旧会话宽限到期与新会话注册并发，同 IP:port | 新注册存活；旧删除条件不命中；无墓碑覆盖新记录 |
| E. 慢消费者与 `needSnapshot` | 订阅连接不读/低读，服务发版变更 | 推送队列不堆积完整快照；发送 `needSnapshot`；客户端拉取后恢复 |
| F. 多服务隔离 | 热点服务发版同时其他服务正常变更/心跳/CP 写 | 非热点服务推送延迟、心跳、CP 延迟在阈值内 |
| G. DELTA 增量推送与回退 | 发版期间订阅者保持连接；分别构造增量链完整、客户端落后超环、基线失配、分片校验失败 | 链完整时稳定收到 DELTA，推送总字节相对完整快照显著下降（O(变化量)）；落后/失配/校验失败时回退完整快照，最终视图与摘要一致；无部分应用 |

### 16.11 本节新增/调整参数

| 参数 | 默认值 | 说明 |
|---|---|---|
| 单帧最大注册实例数 | 1000 | 大清单分帧 |
| 优雅下线等待 | 1s | 批量 Deregister Ack 等待上限 |
| 重连退避 | base 200ms / max 30s / full jitter | 防重连惊群 |
| `connectionShards` | 1 | 超大客户端服务可选 >1 |
| 推送合并窗口 | 200ms | 可配置 100ms~1s |
| `MASS_CHURN` 合并窗口 | 500ms~1s | 大服务/高变更速率自动进入 |
| 同连接同服务 in-flight 快照 | 1 | 禁止历史快照堆积 |
| 推送队列内容 | 仅 dirty 标记 | 不存完整快照对象 |
| 每服务快照序列化并发 | 1 | 同一服务串行序列化 |
| 每节点快照并发上限 | 4 | 可配置 |
| 快照分片大小 | 256KB~512KB | 配合 checksum 流式传输 |
| 大 Gap 直接升快照阈值 | >2000 条或 >服务记录 20% 或缓冲使用 >80% | 满足任一即升快照 |
| 会话到期调度 | 时间轮/桶化扫描，tick 100ms~1s | 替代每会话 Timer |
| 发版建议批次 | 10% 或 500 实例/批，间隔 ≥3s | 发版平台/SDK 协作，可按业务调整 |
| 订阅推送模式 | 完整快照 / DELTA 择优 | 见 9.5；能力协商且链完整才用 DELTA |
| DELTA 增量环保留 | 5min 或 100 版本（先到先淘汰） | 另受节点字节预算约束，淘汰即回退快照 |
| DELTA 最大字节 | 256KB 或快照大小 50%（先到） | 超出即发完整快照 |
| DELTA 分片大小 | 256KB~512KB | 与快照一致，带 `deltaChecksum` |
| DELTA 合并起点 | 连接级 `lastSentVersion` | 链不完整回退 SNAPSHOT |

---

## 17. 风险与待确认项

| # | 风险/待确认 | 影响 | 建议/决策 |
|---|---|---|---|
| 1 | 跨 source LWW 依赖时钟（HLC + NTP） | 时钟漂移可能误判新老注册/墓碑 | 强制 NTP、监控偏移；HLC 保证单节点单调；墓碑保留 5min 远大于漂移阈值；文档声明边界 |
| 2 | 50w/服务日志硬上限可能造成内存压力 | 多服务节点内存不可控、频繁截断导致快照风暴 | 增加节点级总内存/总条数预算，先于 50w 触发全局截断并告警；压测验证 |
| 3 | 源下线驱逐 vs 短暂分区 | 分区可能过早隐藏健康实例；恢复需快照重建 | 源下线宽限与 Gossip 判定可配；恢复走基线快照；文档说明 AP 可用性优先的取舍 |
| 4 | 完整快照推送带宽放大 | 大服务 + 多订阅时推送流量高、延迟超标 | 快照序列化复用、dirty 标记合并、限流；M2 交付 DELTA 增量推送（O(变化量)）并保留快照回退；M3 做发版风暴带宽压测 |
| 5 | 默认读模式 | 产品对低延迟 vs 强一致的期望不同 | 已按“优先安全”默认 `ReadIndex`；`LocalCacheRead` 需显式指定并接受传播窗口；`LeaseRead` 默认关闭 |
| 6 | 幂等表 GC 与客户端重试 | 8min 后重放可能重复执行 | 客户端最大重试/超时显著小于 8min；上限/GC 可调；监控幂等表规模 |
| 7 | `cpRev` 全局 appliedIndex 粒度较粗 | 其他服务 CP 变化会推进 `cpRev`，可能造成版本比较上的“伪更新” | M2 保留全局 `appliedIndex` 作为值域，但按服务语义取“该服务最近一次受影响条目的 `appliedIndex`”，无关写不推进该服务 `cpRev`/不触发推送；缓存/编码复用/DELTA 基线/去重键按 `(serviceKey, apRev, cpRev)` 隔离；压测后如仍发现放大再评估 per-service CP 版本（不影响 AP 侧） |
| 8 | ACL 缓存传播窗口 | `LocalCacheRead` 下权限变更短时未生效 | 高危操作 Leader 权威校验；窗口指标与文档；敏感场景强制 ReadIndex |
| 9 | 全局配额不精确 | 多节点并发注册可能超过目标总量 | 明确本地限流语义；全局硬配额仅在 CP 侧做预校验；加监控告警 |
| 10 | Raft 部署形态与节点数 | 混合部署资源竞争；3/5 节点容错差异 | 生产推荐物理分离；按容错等级选择 3 或 5；资源隔离压测 |
| 11 | 协议版本兼容 | 滚动升级期间新旧节点混跑 | 请求头/首帧携带版本；服务端兼容 N 与 N-1；快照/推送格式版本化并演练 |
| 12 | SDK 本地视图为空语义 | 业务未订阅即读缓存得到空列表 | SDK 自动懒订阅或文档强制要求显式 watch；明确 `getInstances` 行为 |
| 13 | 单服务大规模发版/实例同时上下线 | 连接/注册风暴、日志与推送放大、误删新注册风险 | 见第 16 节：批量注册/同步、条件删除、dirty 标记+合并窗口+编码复用、MASS_CHURN、DELTA 择优、快照限流、SDK 抖动与连接分片；发版侧分批发布 |
| 14 | DELTA 复杂度与基线失配 | 实现复杂、边界条件多，错误合并导致视图不一致 | 完整快照始终为基线与兜底；客户端原子应用 + `baseVersion` 校验 + `deltaChecksum` + `viewDigest`；链缺失/校验失败/超阈值直接回退快照；M2 等价性与故障注入测试；可用 `SNAPSHOT_ONLY` 开关整体回滚 |
| 15 | DELTA 增量环内存占用 | 大服务多版本增量占用节点内存 | 双阈值 5min/100 版本先到先淘汰 + 节点级字节预算 + 淘汰即回退快照；纳入内存预算与监控 |
| 16 | SDK 磁盘缓存陈旧/损坏 | 控制面不可达时路由到已下线端点 | 默认关闭；`allowStaleOnStartup=false`；加载标记 stale、不参与版本比较/不作 DELTA 基线；原子写 + checksum + 0600 + TTL/LRU；在线首帧快照覆盖清除 stale |
| 17 | SWIM 误判（假死）/参数敏感 | 错误 SUSPECT/DEAD 导致实例隐藏或驱逐 | 间接探测 K=2；SUSPECT 不驱逐；incarnation 反驳重新加入；仅 DEAD 触发宽限；参数可调并压测；监控假死与反驳次数 |
| 18 | 探测接管竞态 / 无可用探测节点 | 双探测结果冲突或全部误判 UNHEALTHY | rendezvous hash + 服务锁 CAS/HLC LWW；接管保持最后状态不翻转；无 ALIVE 节点保留状态并告警，不批量置 UNHEALTHY、不删实例 |
| 19 | 兼容适配层范围蔓延/放大攻击面 | 适配层成为额外入口或误用其改 AP | 独立部署/限流/鉴权/审计/可关闭；只读优先；写必须映射 CP 或标准会话心跳；不改核心协议；配置中心/KV 明确不做；不进入 M1/M2 关键路径 |
| 20 | 节点重启无法被对端及时感知 / epoch 回退 | 旧 epoch 数据残留、dataDir 丢失后复用旧 nodeId | 启动 `AnnounceEpoch` 通告（含 ClusterSync/Gossip 兜底）；对端 `resetSourceForNewEpoch` + 按 source 拉内部快照；epoch 小于已知值直接拒绝（`EPOCH_ROLLBACK`），固化“新 nodeId 重新加入”恢复路径 |
| 21 | 接收端墓碑无水位 GC | 永久残留墓碑、摘要反复不一致、反复快照对齐 | 源端在 ChangeBatch/PullChanges/Digest/InternalApSnapshot 透出 `prunedThroughSeq`；接收端单调推进并 prune；摘要按 prune 后状态计算 |
| 22 | 摘要修复风暴/双端同时修复 | 双向拉取互相踩踏、快照风暴 | 固定 `nodeId` 较小方发起；单服务 single-flight + jitter/退避；修复输入用 anchor 向量（窗口内增量否则快照） |
| 23 | 幂等表 GC 依赖本地时钟 / 大响应占用状态机 | 副本 GC 不一致、Raft 快照膨胀 | GC 依据日志内 `proposedAtMs`；单条响应体上限 64KB，超限拒绝；GC 规则确定性 apply |
| 24 | Resume 双 token / 并发续期冲突 | 新旧 token 同时有效导致会话串用 | 每次成功 resume 轮换 token、旧 token 立即失效；服务端按 sessionId 串行裁决；失败/并发失败一律新建会话 `resumed=false`+`code=OK` |
| 25 | 慢 peer / needSnapshot 拉取风暴拖垮源节点 | 局部拥塞扩散为集群级快照风暴 | 慢 peer 丢弃当前批次 + 待补拉标记，绝不反压本地写/心跳/推送；快照生成 single-flight + 并发限流 + 可重试错误 `retryAfterMs`；客户端 jitter 退避 + 请求合并；`MASS_CHURN` 滞回退出 |
| 26 | SWIM 状态合并规则理解偏差 | 若把 ALIVE 当作同代次最强状态，会导致 SUSPECT/DEAD 证据被同代次 ALIVE 抹掉、故障检测失效 | 固化规则：先 `upEpoch`、再 `incarnation`，同代次按严重度 DEAD > SUSPECT > ALIVE 合并；恢复只通过被怀疑节点递增 `incarnation`（或重启递增 `upEpoch`）实现；DEAD 谣言传播窗口 6s 后停止传播过期证据 |
| 27 | HLC 跨机房漂移/跳变导致跨 source LWW 误判 | 并发更新同一实例元数据时旧事件可能覆盖新事件 | 监控 `hlc_clock_offset_ms` 分级告警（50ms/500ms），偏移值取**对等节点样本中位差**（Gossip/心跳携带物理时间，不依赖 NTP 客户端）；超阈值冲突时额外写**双版本冲突审计日志**，不静默覆盖；文档明确 AP 跨 source 裁决是最终一致取舍，业务不得依赖其做强一致判断（4.5） |
| 28 | 多服务日志同时逼近阈值引发快照对齐风暴 | 一刀切截断导致对端快照请求峰值 | 节点级日志总预算（4GB / ≤AP 内存 30%）+ **按服务热度优先级截断**（热点保留、冷服务提前截断）；截断触发快照同步受 16.6 single-flight 与并发限流约束，并提前告警（7.2/13.1） |
| 29 | DELTA 增量推送边界多（增量环/基线/校验/分片乱序） | 灰度期间视图错误或无法收敛 | 交付默认 `disableDeltaPush=true` 仅灰度放量；**全快照兜底为不可降级安全基线**；故障注入覆盖增量环淘汰、基线失配、校验和错误、分片乱序、离线超窗（9.5/15 M2） |
| 30 | 热点单服务卡在单个分片 | 单服务吞吐受限、延迟上升 | 显式接受该取舍；业务可拆 `serviceKey` 分流；M1 不做服务内子分片；M1a 压测产出单分片吞吐基线；`ap_shard_busy_ratio` 告警（20.2） |
| 31 | 幂等响应体超 64KB 被写入 Raft | 状态机与快照膨胀 | **两级校验**：① propose 前按操作类型 + 请求规模做确定性上界预估拦截（不进入 Raft）；② apply 阶段确定性终检，全副本一致返回错误，禁止 apply 中途单副本拒绝；`cp_idempotency_oversized_rejected_total` 持续非零推动业务拆分写（8.3） |
| 32 | 适配层引入二次状态/缓存写 | 与核心状态不一致、绕过所有权 | 适配层只做视图投影与协议转换：不维护注册表副本、不做二次缓存写、不回写核心状态；写请求统一走核心接口/CP 写（6.6） |
| 33 | 慢 peer 自动补齐掩盖底层网络/节点故障 | 长期降级未被发现 | 按 **peer 维度比例**（`drops / 总批次数`）持续偏高 + `peer_pending_resync` 不回落，升级为故障告警，人工排查网络/节点，不能只靠摘要与快照补齐掩盖（12.2） |

---

## 18. 附录：默认参数汇总

| 参数 | 默认值 | 可配置 | 说明 |
|---|---|---|---|
| 心跳周期 | 5s | 是 | TTL/3 |
| 会话 TTL | 15s | 是 | 超时由慢扫描兜底删除 |
| 断连宽限期 | 3s | 是 | fast path |
| TTL 扫描周期 | 15s | 是 | slow path |
| 变更日志时间窗口 | 5min | 是 | 先到先截断 |
| 单节点单服务日志字节上限 | 256MB | 是 | **主阈值**；超限截断 + 透出 `prunedThroughSeq` + 触发对端快照同步与告警 |
| 单节点单服务日志条数上限 | 50w | 是 | 辅助阈值；另设节点总预算 |
| 单节点日志总字节预算 | 4GB（≤ 节点 AP 内存预算 30%） | 是 | 触达时按服务热度优先级截断：热点保留、冷服务提前截断（7.2） |
| HLC 时钟偏移告警阈值 | warn 50ms / critical 500ms | 是 | 超阈值告警；冲突时写双版本冲突审计日志（4.5） |
| 双版本冲突审计日志保留 | 7d | 是 | 冲突审计用，只读、不进 Raft、不参与视图与摘要 |
| `ap_lww_conflict_audit_total` 监控 | 持续上升告警 | — | 冲突频繁信号（12.2） |
| 墓碑接收端 prune | 跟随 `prunedThroughSeq` | — | 接收端按源端水位 prune 墓碑（7.2） |
| Gap 缓冲上限 | 1000 条 | 是 | 溢出升级快照 |
| Gap Pull 最大重试 | 3 次 / 5s | 是 | 无进度升级快照 |
| 摘要校验周期 | 30s | 是 | 按服务粒度 |
| 幂等表保留窗口 | 8min | 是 | 按 Raft 日志条目 `proposedAtMs` 判定（禁止本地墙钟） |
| 幂等表条目上限 | 可配置（建议压测确定） | 是 | 确定性清理最旧 |
| 幂等响应体上限 | 64KB | 是 | 超限 CP 写返回 `INVALID_ARGUMENT` |
| DELTA 增量环保留 | 5min 或 100 版本（先到先淘汰） | 是 | 另受节点字节预算约束 |
| DELTA 最大字节阈值 | 256KB 或快照大小 50%（先到） | 是 | 超出即发完整快照 |
| DELTA 分片大小 | 256KB~512KB | 是 | 带 `deltaChecksum` |
| DELTA 默认启用 | 否（M2 起可协商开启） | 是 | 默认 `SNAPSHOT_ONLY`，可按服务/客户端灰度 |
| `disableDeltaPush` | true（M2 起 DELTA 默认不可用） | 是 | 全局/按服务一键切回纯快照模式，线上应急开关，无需回滚代码 |
| 探测 interval | 5s | 是（每策略） | 健康探测周期 |
| 探测 timeout | 1s | 是（每策略） | 单次探测超时 |
| 探测 failureThreshold | 3 | 是（每策略） | 连续失败达阈值才判 UNHEALTHY |
| 探测 successThreshold | 2 | 是（每策略） | 连续成功达阈值才判 HEALTHY |
| SDK 磁盘快照缓存 | 默认关闭 | 是 | `localSnapshotDir` 未设置即关闭 |
| SDK 缓存总字节上限 | 64MB | 是 | `maxCacheBytes`，字节 LRU |
| SDK 缓存服务数上限 | 256 | 是 | `maxServices` |
| SDK 缓存 TTL | 24h | 是 | 过期删除 |
| `allowStaleOnStartup` | false | 是 | 默认不使用陈旧视图 |
| blocking query 最大 wait | 30s | 是 | 适配层参数 |
| DNS SRV TTL | 1~3s | 是 | 适配层参数，小于 AP 收敛窗口 |
| SDK 兜底快照周期 | 60s | 是 | 推送丢失补偿 |
| Gossip 周期 | 1s | 是 | SWIM 探测/反熵周期 |
| Gossip 直接探测超时 | 500ms | 是 | 超时后发起间接探测 |
| Gossip 间接探测 K | 2 | 是 | 随机选 K 个成员代为 ping |
| Gossip SUSPECT 阈值 | 3s | 是 | 直接+间接均失败后 SUSPECT 持续 3s 转 DEAD；SUSPECT 不驱逐 |
| Gossip DEAD 谣言传播保留窗口 | 6s | 是 | 标记 DEAD 后 6s 内继续传播死亡证据，到期不再传播；仅 DEAD 触发源不可达处理 |
| Gossip 状态裁决 | `upEpoch` → `incarnation` → DEAD > SUSPECT > ALIVE | 否 | 同代次按严重度合并；更高代次 ALIVE 反驳并取消待执行驱逐 |
| Gossip 消息 fanout | 3 | 是 | 每周期向若干成员扩散成员向量 |
| 源下线宽限期 | 3s | 是 | 驱逐 source 临时实例前等待 |
| 摘要对齐发起方 | `nodeId` 字典序较小者 | 否 | 单服务 single-flight + jitter/退避 |
| 快照/拉取服务端 single-flight | 开启 | 否 | 同 `(serviceKey, scope)` 并发请求合并生成 |
| 每节点快照并发上限 | 4 | 是 | 与 16.11 一致 |
| `needSnapshot` 拉取客户端退避 | base 200ms / max 30s / jitter | 是 | 单服务并发拉取 1（请求合并） |
| `MASS_CHURN` 退出滞回 | 连续 3 个窗口 < 阈值 50% 且 30s 无突发 | 是 | 避免阈值抖动 |
| 单连接推送队列上限 | 按帧/字节双阈值 | 是 | 溢出标记 needSnapshot |
| 单条消息大小 | 1MB | 是 | 超限分片 |
| AP 收敛目标 | P99 ≤3s | 验收指标 | 源变更提交 → 对端 `appliedChangeId`/视图追平；正常网络 |
| 推送延迟目标 | P99 ≤500ms | 验收指标 | 本节点 `apRev` 推进 → 帧发出 → 客户端应用；正常负载/正常模式 |
| 降级路径 SLO | 单独基线 | 验收指标 | `MASS_CHURN` 合并窗口与快照降级/拉取路径，不与 500ms 共用 |
| epoch 回退策略 | 拒绝加入（`EPOCH_ROLLBACK`） | 否 | 运维以新 `nodeId` 重新加入；禁止复用旧 nodeId 回退 |
| Discovery 节点数 | 8 | 是 | 水平扩展 |
| 单节点 HTTP/2 连接 | 2w | 是 | 容量基线 |
| 总临时实例 | 20w | 是 | 容量基线 |
| Raft 节点数 | 3 或 5 | 部署选择 | 固定规模 |

---

## 19. 结论

本方案以“AP/CP 分层隔离”为核心：

- **AP 负责可用性与规模**：会话、心跳、临时实例、健康 overlay、变更日志、Gap 补齐、快照对齐、摘要修复；SWIM 风格 Gossip 管理成员（`incarnation` 反驳与 AP `epoch` 分离，SUSPECT 不驱逐，仅 DEAD 触发源不可达处理）；
- **CP 负责权威与强一致**：Raft 状态机、持久实例、策略/ACL/配额、幂等表、ReadIndex 强一致读、Watch 缓存；
- **合并视图负责统一输出**：按明确优先级合并 AP/CP，版本使用 `(apRev, cpRev)`，快照原子切割；**完整快照为强制基线与兜底**（不得表述为“始终推送完整快照”：存在 `needSnapshot` 轻量通知与客户端主动拉取、`MASS_CHURN` 降级路径），DELTA 增量推送作为正式可选优化（M2），异常标记 `needSnapshot` 并回退完整快照；
- **协议级收口**：四类“快照”术语与类型分离（1.4）；启动 epoch 通告与不可回退（7.7）；健康 overlay 收敛模型（4.4/8.6）；接收端墓碑水位 GC（7.2）；摘要 anchor 修复与单发起方（7.5）；Resume 固定语义（6.3）；AP 收敛与推送延迟两条独立 SLO + 降级 SLO（1.3/12.1/13.3）；
- **探测、缓存与生态边界**：分布式健康探测闭环（rendezvous hash 指派、阈值防抖、接管保持最后状态、无节点不误摘）；SDK 可选磁盘快照缓存仅作控制面不可达兜底（stale 不参与版本语义）；Nacos/Consul 兼容以独立适配层按需提供（blocking query、DNS SRV、只读优先），不改变核心协议；
- **安全优先**：健康永不进 Raft，默认 `ReadIndex`，高危操作 Leader 二次校验，时钟和传播窗口风险显式文档化。

后续任何实现（proto、服务端、SDK、运维工具）必须以本文档为基线；变更协议语义需同步更新本文档并经过评审。

---

## 20. 编码实施前基线（M1a 开工前置）

> 本节把「架构/协议已冻结」与「可以写第一行代码」之间最后一层实现级约束写死。20.1~20.3 为 M1a 开工必须满足；20.4 在对应模块开工前补齐即可。

### 20.1 工程与依赖基线

**语言与构建**

- **JDK 基线：Java 8（1.8）及以上**；服务端与 SDK 核心模块的 `source/target` 固定为 1.8（`maven.compiler.release=8`），禁止使用 Java 9+ 的语法与 API（`var`、`List.of`、`Map.of`、`String.isBlank`、`java.net.http.HttpClient`、`ProcessHandle` 等）；CI 必须覆盖 **JDK 8 与 JDK 17** 两档编译 + 单测（建议补 JDK 21）；
- **字节码分级**：`weaver-sdk`（核心）、`weaver-sdk-spring`、`weaver-sdk-spring-boot-starter` 一律 target 1.8；**`weaver-sdk-spring-boot3-starter` 因 Spring Boot 3 本身要求 JDK 17，单独模块 target 17**；禁止 JDK 17 字节码回流到核心或 Boot 2 / Spring 5 制品；
- **第三方依赖必须兼容 Java 8**：gRPC-Java、protobuf-java、Netty、Jackson、SLF4J、Spring Framework 5.3.x 选仍支持 Java 8 的版本线并在根 pom 锁定；任何依赖升级前必须通过 JDK 8 编译与单测；
- **protobuf 生成工具与 Java 8 的取舍**：若 `protoc 36.2` 生成的代码所要求的 `protobuf-java` 版本线不再支持 Java 8，则以「能在 JDK 8 编译运行」为最高优先级回退生成工具版本（并同步更新本节版本锁定与 proto 校验命令），不得为工具新版本放弃 JDK 8 兼容；
- 单一代码仓库 + Maven 多模块（根 `pom.xml` 为 `pom` 聚合），版本一律在根 `<properties>` + `<dependencyManagement>` 锁定，子模块禁止自行声明版本号；
- 服务端不引入 Spring Boot 作为运行时容器（gRPC/Netty 自建生命周期，避免隐式线程池与配置魔法）；Jackson 仅用于管理 HTTP 的 JSON 编解码，协议面只用 protobuf。

**模块划分（依赖方向即代码边界，禁止反向依赖）**

> 下表定义顶层发布/部署边界；`weaver-ap`、`weaver-cp` 为聚合父模块；`weaver-foundation` / `weaver-common` / `weaver-runtime` / `weaver-observability` 为平级基础模块（由原 `weaver-common-*` 规划拆分落地为四个顶层模块）；`weaver-server` 为服务端可执行入口模块（`weaver-server-grpc` / `weaver-server-admin` 为其同层适配模块）；编码时的精细化子模块拆分、依赖方向与包结构见 §20.1.1 / §20.1.2。

| 模块 | 职责 | 允许依赖 |
|---|---|---|
| `weaver-proto` | 仅 `src/main/proto/service_discovery.proto` 与生成代码（`com.meepio.middleware.weaver.proto` 包，proto `package weaver.v1`）；不写业务逻辑 | 无（仅 protobuf/gRPC 生成依赖） |
| `weaver-foundation` | 纯技术原语：可注入 `Clock/TickSource`、`Hlc`、版本二元组 `(apRev, cpRev)`（`ViewVersion`）、`StableSerializer` 稳定序列化与摘要 hash、持久化不可变集合 `PersistentMap`；无业务语义 | protobuf-java；测试可用 `weaver-proto` |
| `weaver-common` | Weaver 领域契约：错误码/异常/传输状态模型、集中配置 `RegistryConfig` | 无（仅测试依赖） |
| `weaver-runtime` | 服务端运行支撑：分片/命名 executor、线程工厂、有界队列、令牌桶限流 | `weaver-foundation` |
| `weaver-observability` | 可观测性：计数指标、指标注册表、指标名常量、Trace 字段上下文 | 无（仅测试依赖） |
| `weaver-ap`（聚合父模块） | AP 链路：会话表、实例表、健康 overlay、origin 日志、anchor、Gap、内部快照、摘要、SWIM、推送引擎、`ClientServiceSnapshot` 合并视图；含 `weaver-ap-model`/`weaver-ap-core` 子模块，同层模块 `weaver-ap-sync`/`weaver-ap-membership`/`weaver-ap-push`（§20.1.1） | 由子模块按 §20.1.1 声明 |
| `weaver-cp`（聚合父模块） | CP 链路：JRaft 状态机、幂等表、CP 投影缓存、Watch 缓存、`ReadIndex/LeaseRead` 读路径、控制面写/读/服务目录；编码拆为 4 个子模块（§20.1.1） | 由子模块按 §20.1.1 声明 |
| `weaver-server`（入口模块） | 服务端进程入口（可执行模块）：配置加载、模块装配、优雅启停；gRPC 服务适配在 `weaver-server-grpc`，管理 HTTP 在 `weaver-server-admin`（§20.1.1） | `weaver-server-grpc`、`weaver-server-admin` 及 AP/CP 子模块 |
| `weaver-sdk` | 客户端 SDK 核心（普通 Java 接入形态，target 1.8）：会话、心跳、订阅、LB、重连、批量注册、磁盘缓存（默认关闭）；**不依赖 Spring** | `weaver-proto` + `weaver-foundation`/`weaver-common` 最小子集（禁止依赖 `weaver-ap`/`weaver-cp`/`weaver-server`） |
| `weaver-sdk-spring` | Spring Framework 集成（target 1.8）：`Lifecycle/SmartLifecycle` 绑定容器启停、`FactoryBean`/`@Bean` 装配、配置绑定；只做装配不改核心语义 | `weaver-sdk` + `spring-context 5.3.x`（provided/optional） |
| `weaver-sdk-spring-boot-starter` | Spring Boot 2.x 自动装配（target 1.8）：`spring-boot-autoconfigure 2.7.x`、`discovery.*` 配置、`@EnableDiscovery`/自动启停、Actuator 健康指示（可选） | `weaver-sdk-spring` + `spring-boot-autoconfigure 2.7.x` |
| `weaver-sdk-spring-boot3-starter` | Spring Boot 3.x 自动装配（**target 17**，Boot 3 要求 JDK 17）：与 Boot 2 starter 语义等价，独立制品 | `weaver-sdk-spring` + `spring-boot-autoconfigure 3.x` |
| `weaver-testing` | 集成测试夹具、故障注入（丢包/延迟/分区/时钟偏移）、多节点本地集群、压测驱动 | 以上全部 |

#### 20.1.1 精细化模块划分（Maven 子模块口径）

**拆分原则**

- 一个子模块 = 一个清晰的变化原因 + 一组明确依赖 + 一个可独立单测/替换的边界；**编译期模块边界优先于约定**，不靠“大家自觉不要 import”维持边界；
- 满足以下任一条件应拆子模块：拥有独立领域状态/状态机（会话、实例、健康 overlay、变更日志、成员、推送、CP 投影等）；引入独立重依赖（JRaft 仅限 `cp-raft`，当前纯 Java 文件日志不引入 RocksDB，Jackson 仅限管理 HTTP，gRPC/JRaft 生成类型仅限适配/编解码包）；拥有独立线程/队列/生命周期（分片、同步、推送、成员）；拥有独立开关或演进节奏（SWIM、Gap/摘要、DELTA、SDK 磁盘缓存）；
- **禁止**：`common`/`util` 沦为业务垃圾桶；按类机械拆模块；模块间循环依赖；子模块直接修改其他模块内部状态（跨模块只能经 `api`/port 调用）；为拆分而拆分导致每个类一个模块。

**精细化模块清单（M1a 即按此建 Maven 子模块，后续不得合并为大模块）**

| 父模块 | 子模块 | 职责（单一） | 允许依赖 |
|---|---|---|---|
| `weaver-proto` | —（单模块） | proto 与生成代码，仅协议定义 | protobuf/gRPC 生成依赖 |
| `weaver-foundation` | —（单模块） | `Clock/TickSource`、`Hlc`、版本类型 `ViewVersion`、`StableSerializer`、`PersistentMap` | protobuf-java；测试可用 `weaver-proto` |
| `weaver-common` | —（单模块） | 配置契约 `RegistryConfig`、错误码/异常/传输状态模型 | 无（仅测试依赖） |
| `weaver-runtime` | —（单模块） | 分片/命名 executor、线程工厂、有界队列、令牌桶限流 | `weaver-foundation` |
| `weaver-observability` | —（单模块） | 计数指标、指标注册表、指标名常量、Trace 字段上下文 | 无（仅测试依赖） |
| `weaver-ap`（聚合 POM） | `weaver-ap-model` | AP 不可变领域模型：实例、健康、变更事件、anchor、内部快照、会话；无 IO/线程/网络 | `weaver-foundation` |
| 同上 | `weaver-ap-core` | 分片状态、会话表、实例表、健康 overlay、origin 日志、anchor、墓碑、条件删除；AP 应用门面 | `weaver-ap-model`、`weaver-foundation`、`weaver-common` |
| 同层独立模块 | `weaver-ap-sync` | 节点间 `ClusterSync`、Gap 缓冲/补齐、`PullChanges`、摘要、`InternalApSnapshot` 同步逻辑 | `weaver-ap-core` |
| 同层独立模块 | `weaver-ap-membership` | SWIM 探测/状态裁决/Gossip、`incarnation` 反驳、`epoch` 通告与 source 下线协调 | `weaver-ap-core`、`weaver-common` |
| 同层独立模块 | `weaver-ap-push` | AP+CP 合并视图（`ClientServiceSnapshot`）、dirty/coalesce 合并窗口、订阅注册表、推送引擎 | `weaver-ap-core`、`weaver-cp-view`、`weaver-foundation`、`weaver-common` |
| `weaver-cp`（聚合 POM） | `weaver-cp-model` | CP 命令/结果/状态/持久实例/策略/幂等记录领域模型 | `weaver-common` |
| 同上 | `weaver-cp-view` | CP 投影缓存、Watch 缓存、按服务的 `cpRev` 投影、CP 只读视图 | `weaver-cp-model`、`weaver-foundation`、`weaver-common` |
| 同上 | `weaver-cp-raft` | JRaft 节点、状态机 apply、幂等表、快照、`ReadIndex/LeaseRead`、纯 Java 文件日志存储 `FileLogStorage`（排除 `rocksdbjni`） | `weaver-cp-model`、`weaver-cp-view`、`weaver-foundation`、`weaver-common`、`weaver-runtime`、`weaver-observability`、JRaft |
| 同上 | `weaver-cp-service` | CP 控制面应用服务：写命令解析/规范载荷校验/请求摘要/提案编排、读查询与一致性读编排、AP+CP 服务目录分页；不依赖 AP 与传输层 | `weaver-cp-model`、`weaver-cp-view`、`weaver-cp-raft`、`weaver-foundation`、`weaver-common` |
| 服务端层（不设聚合 POM） | `weaver-server-grpc` | gRPC 服务适配、流绑定、proto 映射、错误码映射；只做协议边界，不写业务规则 | `weaver-ap-core`/`weaver-ap-sync`/`weaver-ap-membership`/`weaver-ap-push` 公开 API、`weaver-cp-service`、`weaver-common`、`weaver-foundation`、`weaver-runtime`、`weaver-proto` |
| 同上 | `weaver-server-admin`（已实现） | 管理 HTTP API（只读查询、受控动作、CP 写转发）、鉴权/审计/限流接入；Jackson 仅在此模块 | `weaver-common`、`weaver-foundation`、`weaver-runtime`、Jackson（领域适配在 `weaver-server` 组合根完成） |
| 同上 | `weaver-server` | 可执行进程入口：配置加载、模块装配/wiring、生命周期与优雅启停 | `weaver-server-grpc`、`weaver-server-admin` 及 AP/CP 子模块 |
| SDK | `weaver-sdk`（单制品，内部严格分包） | 普通 Java 客户端公开 API 与实现；**不拆子模块以避免用户依赖负担**，按能力域分包（§20.1.2） | `weaver-proto`、`weaver-foundation`、`weaver-common`；禁止依赖任何 `weaver-ap-*`/`weaver-cp-*`/`weaver-server*` |
| Spring 集成 | `weaver-sdk-spring` | Spring 5/6 公共子集的容器集成，只做装配 | `weaver-sdk`、Spring optional/provided |
| 自行装配 | `weaver-sdk-spring-boot-starter` | Boot 2.x 自动装配 | `weaver-sdk-spring`、Boot 2.7.x |
| 自行装配 | `weaver-sdk-spring-boot3-starter` | Boot 3.x 自动装配（target 17） | `weaver-sdk-spring`、Boot 3.x |
| 测试 | `weaver-testing` | 测试夹具、故障注入、多节点本地集群、压测驱动 | 生产模块（仅 test scope） |

**模块依赖硬规则**

- 依赖方向固定为自上而下（具体允许依赖以本节表格为准）：`weaver-server` → `server-grpc/server-admin` → {`ap-sync`/`ap-membership`/`ap-push`, `cp-service`}；AP 链路 `weaver-foundation` + `weaver-common` → `weaver-ap-model` → `weaver-ap-core` → `weaver-ap-sync`/`weaver-ap-membership`/`weaver-ap-push`；CP 链路 `weaver-common` + `weaver-foundation` → `weaver-cp-model` → `weaver-cp-view` → `weaver-cp-raft` → `weaver-cp-service`；`weaver-ap-push` 仅只读依赖 `weaver-cp-view` 获取投影，禁止反向让 CP 依赖 AP；`weaver-runtime` 依赖 `weaver-foundation`；`weaver-proto` 独立，由 `server-grpc`/`sdk` 按需依赖；允许向下跨层（如 `*.codec` 直接使用 `weaver-proto`），**禁止向上、反向或同层循环依赖**；
- `weaver-ap-sync`、`weaver-ap-membership`、`weaver-ap-push` 的线协议编解码由 `server-grpc` 的 `mapping` 包承担，生成类型不得带入 `api`/`model`；`weaver-ap-push` 仅通过 `weaver-cp-view` 读取 CP 投影，禁止反向让 CP 依赖 AP；
- `weaver-foundation`/`weaver-common`/`weaver-runtime`/`weaver-observability` 只允许放**跨模块、无业务语义**的基础设施或领域契约；出现 `ServiceInstance`、`Session`、`HealthStatus`、`Anchor` 等注册中心业务概念时，必须落到对应领域模块；
- `weaver-server-grpc`/`weaver-server-admin` 是薄适配层：只做协议/鉴权/审计/错误映射与调用编排，不得把 AP/CP 状态机逻辑写进适配层；
- `weaver-testing` 只允许被测试 scope 依赖；生产模块（含 SDK 发布制品）禁止依赖测试夹具；
- 新增/调整子模块必须同步更新：本节模块清单 + 根 `pom.xml` `<modules>`/`<dependencyManagement>` + 架构守护测试规则，三者缺一不允许合入。

#### 20.1.2 模块内包结构规范

**核心原则：按领域垂直分包，先领域后实现细节；禁止按技术层把模块摊平成大而全的 `controller/service/dao/util`。**

包根固定为 `com.meepio.middleware.weaver` + 模块/领域路径，例如 `com.meepio.middleware.weaver.ap.core.session`、`com.meepio.middleware.weaver.cp.raft.statemachine`、`com.meepio.middleware.weaver.sdk.transport`。从 `com.meepio.middleware.weaver` 起最多下沉 4 级，超过 4 级说明职责未收敛，应拆子模块或合并包。

**标准包角色（按需使用，不强制每个模块都堆全部角色）**

| 包角色 | 用途 | 可见性/约束 |
|---|---|---|
| 根包 / `api` | 对外稳定 API：跨模块调用的接口、门面、值对象、事件、端口（port） | 跨模块唯一允许直接引用的包；公开签名不得暴露 `internal`/proto/Netty/JRaft/Jackson 类型 |
| `spi` | 可替换扩展点、回调接口、工厂 | 仅在确有扩展/解耦需求时建立；接口签名保持稳定、可测试 |
| `model` | 不可变领域值对象、枚举、变更事件、快照模型 | 无 IO、无线程、无网络、无 Spring/Netty/JRaft 依赖；禁止可变共享状态 |
| `<domain>`（如 `session`/`instance`/`health`/`changelog`/`anchor`/`tombstone`/`gap`/`digest`/`swim`/`gossip`/`epoch`/`delta`/`coalesce`） | 该领域的核心状态机与业务规则 | 包内默认 package-private；需要暴露给本模块其他包时优先经同模块 `api` 或明确接口，不直接互引内部实现 |
| `codec` / `transport` / `adapter` | proto 映射、线协议编解码、gRPC/HTTP/存储适配 | 仅适配层可用；`weaver-proto` 生成类型只允许出现在此类包中 |
| `internal` | 模块私有实现、辅助类型、内部数据结构 | **禁止跨模块 import**；不进入任何公开方法签名；不承诺兼容性 |
| `config` / `metrics` | 模块配置模型与默认值、指标常量/记录器 | 配置集中可注入；指标名与 §12.1 一致 |

**各子模块包落点**

| 子模块 | 根包与领域子包 |
|---|---|
| `weaver-foundation` | `com.meepio.middleware.weaver.foundation.{time,hlc,version,serialize,collection}` |
| `weaver-common` | `com.meepio.middleware.weaver.common.{config,error}` |
| `weaver-runtime` | `com.meepio.middleware.weaver.runtime.{executor,queue,ratelimit}` |
| `weaver-observability` | `com.meepio.middleware.weaver.observability.{metric,trace}` |
| `weaver-ap-model` | `com.meepio.middleware.weaver.ap.model.{instance,health,change,anchor,snapshot,session}` |
| `weaver-ap-core` | `com.meepio.middleware.weaver.ap.core.{api,shard,session,instance,changelog,listener,internal}` |
| `weaver-ap-sync` | `com.meepio.middleware.weaver.ap.sync.{api,coordinator,digest,gap,repair,sender}` |
| `weaver-ap-membership` | `com.meepio.middleware.weaver.ap.membership.{epoch,member,swim}` |
| `weaver-ap-push` | `com.meepio.middleware.weaver.ap.push.{view,coalesce,subscription,dispatch}` |
| `weaver-cp-model` | `com.meepio.middleware.weaver.cp.model.{command,result,state,persistent,policy,idempotency}` |
| `weaver-cp-view` | `com.meepio.middleware.weaver.cp.view.{api,projection,watch,read,digest}` |
| `weaver-cp-raft` | `com.meepio.middleware.weaver.cp.raft.{config,node,statemachine,idempotency,storage,internal.codec}` |
| `weaver-cp-service` | `com.meepio.middleware.weaver.cp.service`（`DefaultCpControlService` 根包）及子包 `{api,write,read,catalog}` |
| `weaver-server-grpc` | `com.meepio.middleware.weaver.server.grpc.{error,mapping,session,stream,service,transport}` |
| `weaver-server-admin` | `com.meepio.middleware.weaver.server.admin.{auth,audit,config,http,service,instance,session,push,cluster,sync,cp,metrics,query}` |
| `weaver-server` | `com.meepio.middleware.weaver.server`（入口 `WeaverServerMain`）及子包 `{bootstrap,cluster,cp,schedule,wiring}` |
| `weaver-sdk`（单制品） | 公开 API 固定根包 `com.meepio.middleware.weaver.sdk`；按能力域分包 `com.meepio.middleware.weaver.sdk.{config,transport,session,registration,subscription,view,cache,disk,support}`；公开模型不得引用 proto 生成类型 |
| `weaver-sdk-spring` | `com.meepio.middleware.weaver.sdk.spring.{lifecycle,config,support}` |
| `weaver-sdk-spring-boot-starter` | `com.meepio.middleware.weaver.sdk.spring.boot.autoconfigure`（条件类用 `.condition`） |
| `weaver-sdk-spring-boot3-starter` | `com.meepio.middleware.weaver.sdk.spring.boot3.autoconfigure`（**与 Boot2 包名隔离，禁止同 FQCN 两份制品冲突**） |
| `weaver-testing` | `com.meepio.middleware.weaver.testing.{clock,fixture}` |

**包划分硬规则（PR 与架构测试共同校验）**

1. **跨模块只允许依赖 `api`/根包公开类型与 `model`**；`internal`、`*.impl`、`*.internal.*` 跨模块 import 一律视为违规；
2. **包按领域组织，不按技术层设全局包**：禁止在业务模块建 `util`、`common`、`misc`、`helper`、`manager` 这类无领域语义的垃圾桶包；领域内真需要辅助类放该领域包内或 `internal`，跨领域基础设施才下沉到 `weaver-foundation`/`weaver-runtime`/`weaver-observability`；
3. **proto 生成类型隔离**：`weaver.v1.*`、gRPC stub、`com.google.protobuf.*` 只能出现在 `mapping`/`transport`/`internal.codec` 包（`weaver-foundation.serialize` 的确定性序列化工具除外），不得出现在 `model`/`api`/领域规则包或公开签名中；
4. **包依赖无环**：禁止包级循环依赖（`ArchUnit noCycles` 或等价检查），发现环时先判断是否缺一个 `api`/port 边界；
5. **默认最小可见性**：类/方法默认 `package-private`，仅跨模块契约、框架反射入口、序列化需要时 `public`；字段私有，优先构造注入，禁止可变静态全局状态与服务定位器；
6. **无副作用边界**：`model` 包只含不可变数据；领域包只做计算与状态迁移，不直接 `new Thread`/`Executors`/`System.currentTimeMillis()`/`System.nanoTime()`，时间与并发执行器统一走注入的 `Clock/TickSource` 与 `weaver-runtime`；
7. **包规模与单一职责**：一个包围绕一个领域概念；顶层 public 类型超过约 30 个且存在多个变化原因时拆分（如 `health/overlay`、`health/probe`），不允许把不相关概念堆在一个包；
8. **对外稳定包需有 `package-info.java`** 描述职责、边界与 `@since` 级别（SDK 公开包与管理 API 包必须提供）；
9. **类文件名与包名一致**：`src/main/java/com/meepio/middleware/weaver/...` 目录与 `package` 声明严格一致；生成代码目录独立，禁止手改生成文件。

**架构守护（M1a 起每个 PR 必跑）**

- 模块依赖检查：无反向依赖、无循环、子模块只依赖 §20.1.1 允许列表；
- 包依赖检查：跨模块无 `internal` 引用、无包级循环；`ap-model`/`cp-model` 无 proto/Netty/JRaft/Jackson/Spring import；
- SDK 隔离检查：`weaver-sdk` 的公开包不得 import 任何服务端模块或 `internal` 类型；Spring/Boot starter 不得反向把服务端模块带进普通 Java SDK；
- 上述检查作为独立架构测试在 CI 执行，失败与编译失败同级，禁止绕过。

**依赖选型基线**

| 能力 | 选型 | 约束 |
|---|---|---|
| RPC / 传输 | gRPC-Java（Netty 传输）+ protobuf-java | `protobuf-java` 版本必须与 `protoc 36.2` 生成代码匹配；服务端显式配置 event loop 与业务 executor，不依赖默认值 |
| Proto 生成 | `protobuf-maven-plugin` + `protoc-gen-grpc-java` | `protoc` 版本默认 36.2（与本地校验一致）；生成产物禁止手改；若其生成代码不兼容 Java 8，按上文取舍规则回退工具版本并同步锁定 |
| CP 共识 | JRaft（SOFAJRaft `jraft-core`） | 独立 RaftGroup 线程与磁盘目录；快照读取必须走 apply 锁或官方 SnapshotReader（§9.4） |
| CP 存储 | 纯 Java 文件日志存储（`FileLogStorage`）+ 本地快照存储；JRaft 排除 `rocksdbjni` | 独立目录/磁盘并设配额告警；AP 不写磁盘（仅 `dataDir/epoch`）；后续可按需替换为 RocksDB，接口不变 |
| 指标 | Prometheus 文本格式暴露（或 Micrometer + Prometheus Registry） | 指标名与 §12.1 表逐字一致 |
| 日志 | SLF4J + Logback | 关键路径必须带 `nodeId/traceId/serviceKey` |
| JSON（管理面） | Jackson | 仅管理 HTTP 使用，协议面只用 protobuf |
| 测试 | JUnit 5 + AssertJ + `weaver-testing` | 时间相关用例用虚拟时钟推进，禁止用 `Thread.sleep` 断言时间行为 |
| 稳定序列化 | protobuf 确定性序列化（`deterministic=true`）+ 字段排序约定 | 摘要 / `viewDigest` / 幂等 `requestHash` 必须统一走 `StableSerializer`，禁止各处自行 `toByteArray()` |
| Spring 集成 | Spring Framework 5.3.x（JDK 8+） | 仅 `weaver-sdk-spring` 依赖且 `optional`/`provided`；Spring 6 仅由 Boot 3 starter 链路引入 |
| Spring Boot 集成 | Boot 2.7.x starter（JDK 8+）/ Boot 3.x starter（JDK 17+） | 两套 starter 制品独立、语义等价、共享同一契约测试；均必须支持 `discovery.enabled=false` 关闭自动装配 |

**工程约束**

- 禁止吞异常；所有业务/网络错误必须落到 §20.3 映射表；
- 所有线程池与队列必须有名字并注册到指标（线程数、队列深度、拒绝计数）；
- 所有可调参数集中在 `RegistryConfig`，默认值以 §18 为准，代码内禁止写死魔数；
- 每个 PR 必须带单测；协议/状态机相关改动必须带 §15 对应验收用例。

### 20.2 并发模型与锁层级

**核心原则：状态按 `serviceKey` 归属单线程串行访问，用分片替代细粒度锁。**

- `serviceKey` → `hash(key) % shardCount` 得到分片（默认 `shardCount = min(64, 2*CPU)`，可配置）；同一分片的操作在同一个串行 executor 内执行；
- 同一 `serviceKey` 的 AP 状态（实例表、健康 overlay、origin 日志、anchor、`apRev`）**只允许**在该分片线程内读写，这些状态因此不需要额外锁；
- 跨服务操作（如一次批量注册 1000 个实例）：先按 `serviceKey` 分组，逐组投递到对应分片串行执行；不跨分片加锁，也不在一个分片内等待另一个分片；
- 分片线程内禁止任何阻塞操作：禁止 RPC 等待、磁盘 IO、`sleep`、等待 `Future` 完成；需要跨片区的工作一律「先在分片内取不可变结果/变更 → 出分片后异步派发」。

**线程/执行器清单**

| 执行器 | 职责 | 有界策略 / 满时语义 |
|---|---|---|
| `grpc-eventloop` | 网络读写、帧编解码 | 网络层反压；不做业务逻辑 |
| `session-handler`（per-connection 串行） | 单连接帧顺序处理、会话状态迁移 | 帧队列有界；满则标记 `needSnapshot` 或关闭慢连接 |
| `service-shard-N` | AP 状态写与应用、快照视图捕获 | 有界；满则拒绝并返回 `OVERLOADED` |
| `push-engine` | dirty 合并（200ms）、编码复用、出队发送 | 单连接队列有界；溢出标记 `needSnapshot=true` |
| `cluster-sync-out`（per-peer 有界队列） | 向 peer 推送变更/快照 | 满则丢弃当前批次并标记该 peer 待补拉（P1-1） |
| `digest-sweeper` / `ttl-wheel` / `swim` | 定时摘要、TTL/宽限、Gossip | 只向目标分片投递，自身不执行业务 |
| `cp-raft` | JRaft 选举/复制/apply（apply 单线程） | JRaft 自有队列；磁盘满停止 CP 写 |

**锁层级（必须遵守的获取顺序，禁止逆行）**

1. `sessionLock`（仅连接/会话自身状态）；
2. 服务分片（非锁，单线程串行）→ 其内需保护运行期读写的少量字段时使用 `serviceStateLock`；
3. `pushDirty` 元数据（极短临界区，复制后立即释放）。

规则：

- 禁止在持有 `sessionLock` 时阻塞等待（可投递到分片后立即返回，必要时由分片线程回调会话状态机）；
- 禁止持锁执行：序列化编码、磁盘 IO、Raft propose、peer RPC、`sleep`；
- 禁止同时持有两个服务分片；禁止一个分片同步调用另一个分片；
- 快照/推送编码在 `push-engine` 内对不可变对象完成，不持任何服务锁；
- 所有显式锁必须声明层级常量；单测开启 `-Ddiscovery.lockorder.check=true` 做锁序检测；
- 时间相关逻辑一律通过注入的 `Clock/TickSource` 驱动（TTL 15s、宽限 3s、合并窗口 200ms、摘要 30s、SWIM 3s/6s）。

**并发验收用例（M1a 必带）**

- 单服务 1w 实例批量注册/注销：单分片串行吞吐与延迟；
- 多服务并发写：无跨分片阻塞、无死锁；
- 推送编码期间并发变更：`apRev` 与帧内容一致，无撕裂；
- 慢连接 / 队列溢出：标记 `needSnapshot` 且不阻塞其他连接与其他分片。

**已知边界：热点单服务与分片吞吐上限（评审收口）**

- **第一杠杆不是“再分片”，而是快照视图捕获**：视图捕获必须 O(1) 取不可变引用（COW/持久化结构），代码评审禁止出现“在分片线程里复制整张实例表”；20w 实例热点服务被拖死的主因通常是快照复制而非写吞吐；实现推荐**版本化快照指针**（写时只原子发布新指针）或持久化/不可变数据结构，禁止普通 `HashMap` 在快照时全量复制（O(N)）（9.4 / 20.2）；
- 同一 `serviceKey` 的状态写与快照捕获在单个分片串行执行，**热点大服务的吞吐上限 = 单分片串行上限**；这是为简化锁与保证状态一致性做的显式取舍，M1 不做改变；
- 预案：① 业务/治理层面把大服务拆分为多个 `serviceKey`（如带业务分组后缀）分散到不同分片；② 后续可选：`serviceKey` 内部按实例再做子分片 + 合并视图扇入（复杂度显著上升，**M1 不做**）；
- M1a 压测必须产出「单分片单服务吞吐基线（实例变更/秒、快照捕获耗时）」作为容量规划与热点判定阈值的来源；监控 `ap_shard_busy_ratio` / `ap_shard_queue_depth`，持续热点告警并建议拆分 `serviceKey`。

### 20.3 错误码 → 传输层映射（唯一权威表）

**总则**

- 业务响应体中的 `ErrorCode` 为唯一权威业务码；gRPC status 只做传输层分类；**同一个 `ErrorCode` 固定映射一个 gRPC status**，调用点不得自行发明；
- `OpenSession` 流内业务错误通过 `ErrorFrame{code, message, retryable, retryAfterMs}` 返回，流保持打开；仅致命码（`UNAUTHENTICATED`、`UNSUPPORTED_VERSION`）才关闭流；
- 未定义/未知码统一按 `INTERNAL` 处理，对上层暴露为 `UNAVAILABLE`；
- `retryable` 与退避策略只由本表决定，不在业务分支各写一套；退避基线：base 200ms、max 30s、jitter 20%；
- CP 写重试必须携带**同一个** `idempotencyKey`（§8.3）；读请求不参与幂等。

| ErrorCode | gRPC status | retryable | 典型场景 | 调用方处理 |
|---|---|---|---|---|
| `OK` | `OK` | — | 正常 | — |
| `INVALID_ARGUMENT` | `INVALID_ARGUMENT` | 否 | 参数非法、幂等响应体超 64KB | 不重试，记录并报错 |
| `UNAUTHENTICATED` | `UNAUTHENTICATED` | 否 | Token/证书失效 | 关闭会话，重新认证 |
| `PERMISSION_DENIED` | `PERMISSION_DENIED` | 否 | ACL 拒绝 | 不重试 |
| `QUOTA_EXCEEDED` | `RESOURCE_EXHAUSTED` | 否（可按 `retryAfterMs` 降级重试） | 本地限流/配额超限 | 退避或降级 |
| `NOT_FOUND` | `NOT_FOUND` | 否 | 管理面按服务/实例/会话标识查询未命中 | 不重试 |
| `SESSION_NOT_FOUND` | `NOT_FOUND` | 否 | 非 Resume 路径的会话查询 | 新建会话 |
| `SESSION_EXPIRED` | `NOT_FOUND` | 否 | 会话 TTL 过期 | 新建会话并重新注册/订阅 |
| `UNSUPPORTED_VERSION` | `UNIMPLEMENTED` | 否 | 协议版本过旧 | 终止，提示升级 SDK |
| `NOT_LEADER` | `ABORTED` | 是（仅 CP 写，使用同幂等键） | CP 写打到非 Leader | 重试或切换连接 |
| `LEADER_UNKNOWN` | `UNAVAILABLE` | 是 | 选举中 | 退避重试 |
| `TIMEOUT` | `DEADLINE_EXCEEDED` | 是（CP 写幂等重试；AP 拉取有限次） | 请求超时 | 按 §6.1 重试策略 |
| `IDEMPOTENCY_CONFLICT` | `ALREADY_EXISTS` | 否 | 同 key 不同请求内容 | 不重试，需业务确认 |
| `OVERLOADED` | `RESOURCE_EXHAUSTED` | 是（退避） | 业务队列满/资源保护 | 退避或切换节点 |
| `RATE_LIMITED` | `RESOURCE_EXHAUSTED` | 是（按 `retryAfterMs`） | 限流 | 按提示退避 |
| `UNSUPPORTED` | `UNIMPLEMENTED` | 否 | 能力未启用（如未开启 CP 时的 CP RPC） | 不重试，走降级 |
| `UNAVAILABLE` | `UNAVAILABLE` | 是 | 节点不可达/正在关闭 | 退避，切换节点 |
| `INTERNAL` | `INTERNAL` | 否（幂等写可重试） | 未预期异常 | 记录并报错 |
| `EPOCH_ROLLBACK` | `FAILED_PRECONDITION`（仅 `ClusterService`） | 否 | 对端 epoch 小于已记录值 | 仅内部节点：拒绝加入，运维以新 `nodeId` 加入；不暴露给 SDK |

**Resume 路径的例外（与 §6.3 一致，防止实现写错）**

- `Hello{resumeSessionId, resumeToken}` 恢复失败：返回 `HelloAck{resumed=false, code=OK}`，**不返回** `SESSION_NOT_FOUND` / `SESSION_EXPIRED`；
- 恢复成功：`resumed=true` + 轮换后的新 `resumeToken`（旧 token 立即失效）；
- 并发 Resume：服务端按会话串行裁决，后到者得到 `resumed=false` 并按新建会话处理。

### 20.4 对应模块开工前补齐（不阻塞 M1a 启动）

| 项 | 补齐时机 | 说明 |
|---|---|---|
| `dataDir/epoch` 文件格式（字节布局、原子写、权限） | M1a 实现 epoch 持久化之前 | §7.7 已定行为：`max(nowMs, prev+1)` 严格递增 |
| `SdkDiskSnapshot` 文件结构（魔数/version/checksum/TTL 头） | SDK 磁盘缓存启用前（默认关闭，可不排入 M1a） | §10.4 |
| 管理只读接口 HTTP 契约（路径/参数/返回结构） | M1a 管理只读接口实现前 | §12.3 已有功能范围 |
| 管理后台控制台页面/接口契约（只读视图、写操作确认与审计字段、权限角色） | M1a 管理只读接口与控制台开工前 | §12.4 已有功能与约束范围 |
| 故障注入开关清单与用例编号 | M1a 第一周内 | 支撑 §15 验收与 §16.10 压测 |

### 20.5 JDK 与 Spring Boot 版本「自动兼容」的实现约束

目标：**同一个 SDK 制品在 JDK 8 / 11 / 17 / 21 上零配置可用，在 Spring Boot 2.x / 3.x 上自动装配，不靠用户手工改配置或选版本**；兼容性由构建门禁和自动化矩阵保证，不交给编码记忆。

**1. 编译与字节码守卫（构建期强制）**

- 构建机用 JDK 17 toolchain 执行 `--release 8` 产出 1.8 字节码（JDK 8 本身不支持 `--release 8`）；运行时测试在 JDK 8 / 11 / 17 / 21 四档各自执行同一份产物；
- `animal-sniffer-maven-plugin` 绑定 Java 8 签名（`java18:1.0`），一旦误用 Java 9+ API 直接**编译失败**；`maven-enforcer-plugin` 约束第三方依赖不得使用 class file major version > 52（`weaver-sdk-spring-boot3-starter` 模块除外）；
- 发布前校验：`weaver-sdk` / `weaver-sdk-spring` / `weaver-sdk-spring-boot-starter` 内**所有 class 的 major version ≤ 52**（配置一个单测或构建步骤断言，不靠人工抽查）；
- 禁止：`sun.*` / `jdk.internal.*` / 依赖 `--add-opens` 的反射；`javax.xml.bind`、`javax.annotation`、`javax.activation`（JDK 11 起已移除）；任何对 JDK 内部结构的反射。

**2. 运行时自动适配（不靠解析版本号硬编码行为）**

- 核心只使用 JDK 8 与 21 行为一致的 API；若确需高版本能力，必须通过 `Class.forName` / 反射**探测能力存在性**后降级，禁止写死“JDK 11 走 A、JDK 8 走 B”的分支；
- 默认不使用 multi-release JAR；如确需 `META-INF/versions/17` 做性能优化，必须有等价 fallback 路径并在 JDK 8 与 JDK 17 双档测试；
- 调度/定时一律走 SDK 自有可注入 `TickSource`，**禁止**使用 JDK 9+ 才有的 `CompletableFuture.delayedExecutor`、`Thread.onSpinWait`、`CompletableFuture.orTimeout/failedFuture`、`ThreadLocalRandom` 的新方法等；
- 反射只能访问 public API；JDK 17+ 强封装已移除 `--illegal-access`，私有成员反射在 JDK 8 能跑、JDK 17 会失败；
- 面板/日志里允许打印 JDK 版本，但**行为分支只能由能力探测和类路径条件决定**。

**3. Spring / Spring Boot 自动装配兼容**

- 两套 starter 各自只注册本版本支持的自动装配入口：`weaver-sdk-spring-boot-starter` 用 `META-INF/spring.factories`（Boot 2.x），`weaver-sdk-spring-boot3-starter` 用 `META-INF/spring/org.springframework.boot.autoconfigure.AutoConfiguration.imports`（Boot 3.x）；Boot 2 线最低支持 2.7.x；
- 自动配置类只用两版共有的注解与写法：`@Configuration(proxyBeanMethods = false)`、`@ConditionalOnClass`、`@ConditionalOnMissingBean`、`@ConditionalOnProperty`、`@EnableConfigurationProperties`；**禁止**使用只在 3.x 才有的属性/类（如 `@AutoConfiguration` 上的新属性、Boot 3 新的 `BootstrapRegistry` 扩展点）；
- 所有可选依赖的引用都必须被 `@ConditionalOnClass` / `@ConditionalOnBean` 保护；条件引用的类用内部 static 配置类隔离，避免类缺失导致 `NoClassDefFoundError`；
- **禁止在核心与自动配置里引用 `javax.*` 或 `jakarta.*`**；生命周期绑定用 `SmartLifecycle` / `Lifecycle` / `DisposableBean`（两版共有），不使用 `@PreDestroy`（`javax`/`jakarta` 分裂）；
- 配置属性只用 JDK 基础类型 + `java.time.Duration` + `List<String>`，避免 Boot 2/3 绑定器差异；`discovery.*` 前缀与默认值两版一致；
- 版本号（`SpringBootVersion.getVersion()` 等）仅允许用于日志/指标，**禁止用于行为分支**；行为一律由条件注解与类路径决定；
- 同一份 `weaver-sdk-spring` 源码同时被 Boot 2 与 Boot 3 链路使用：只允许其依赖 Spring Framework 5.3 与 6.x 共有的稳定 API；
- 自动装配失败必须显式抛出清晰异常（不静默降级），且 `discovery.enabled=false` 必须完全退出装配。

**4. CI 门禁矩阵（每个 PR 必跑）**

| 运行环境 | 服务端 | SDK 普通 Java | SDK + Spring 5.3 | Boot 2.7 starter | Boot 3.x starter |
|---|---|---|---|---|---|
| JDK 8 | 编译 + 单测 | 编译 + 单测 + 集成 | 编译 + 单测 | 编译 + 单测 + 集成 | 不适用 |
| JDK 11 | 编译 + 单测 | 单测 | 单测 | 单测 | 不适用（Boot 3 要求 17+） |
| JDK 17 | 编译 + 单测 + 集成 | 单测 | 单测 | 单测 | 编译 + 单测 + 集成 |
| JDK 21 | 编译 + 单测 | 单测 | 单测 | 单测 | 单测 |

补充门禁：① class 文件版本断言测试；② 普通 Java 形态与两套 starter 跑同一套契约测试；③ 依赖升级 PR 必须先过 JDK 8 档才允许合并；④ 发布产物附 `jdeps` 报告（确认无 JDK 内部 API 依赖）。

**5. 编码禁用清单（写代码时最容易踩的兼容坑）**

- 语法/API：`var`、`List.of`/`Map.of`/`Set.of`、`String.isBlank`/`repeat`、`Optional.isEmpty`、`Stream.toList`、`Files.readString`/`Path.of`、`java.net.http.*`、`ProcessHandle`、switch 表达式、文本块、record、sealed；
- Spring：`@PreDestroy`/`@PostConstruct`/`@Resource`（javax/jakarta 分裂）、Spring 6 新增或移除的 API、Boot 3 专属扩展点；
- 其他：`Thread.stop`、`finalize`、依赖默认字符集的 `new String(bytes)` / `getBytes()`（一律显式 UTF-8）、依赖默认时区/地区格式化的代码。

---

### 20.6 产品命名与制品映射（Weaver · 经纬）

**命名决议**

- 产品名：**Weaver · 经纬**（Meepio 米欧工坊 · 服务注册与发现）；
- 命名来源：Dota 2 英雄「编织者（Weaver）」——`The Swarm 虫群` 对应发版风暴时大批实例的批量同步与探测，`Shukuchi 缩地` 对应故障快速切换节点，`Time Lapse 时光倒流` 对应回退到快照锚点，英雄本体「织网」对应把服务实例织成一张拓扑网；中文名「经纬」兼指织物的经纬线与网格/坐标；
- 对外描述建议：**Weaver · 经纬｜服务注册与发现**（或简称「Weaver 注册中心」）；
- 说明：Meepio 工坊已有 Kaer（配置中心）、RaceRPC（飞驿）、Aegis ID（发号器）、实时对账平台，**`aegis` 已被发号器占用，本产品不重复使用**；`meepo` 是工坊名不建议复用。

**命名约定**

| 项 | 约定 | 示例 |
|---|---|---|
| Maven 制品前缀 | `weaver-` | `weaver-proto`、`weaver-server`、`weaver-sdk` |
| Java 包前缀 | `com.meepio.middleware.weaver` | `com.meepio.middleware.weaver.proto`（proto 生成）、`com.meepio.middleware.weaver.ap`、`com.meepio.middleware.weaver.cp`、`com.meepio.middleware.weaver.sdk` |
| proto package | `weaver.v1` | `package weaver.v1;` |
| 配置前缀 | `discovery.*`（**不随产品名变化**，属于协议/接入语义） | `discovery.enabled`、`discovery.localSnapshotDir` |
| 管理 HTTP 前缀 | `/weaver/admin/v1/*`（内部路径，M1a 管理接口开工前定稿） | — |
| 指标前缀 | `weaver_`（协议层面的指标名沿用 §12.1 定义，落地时统一加前缀） | `weaver_ap_digest_mismatch_total` |

**模块映射（§20.1 的 `weaver-*` 模块）**

| 模块 | 说明 |
|---|---|
| `weaver-proto` | proto 与生成代码（`package weaver.v1`、`com.meepio.middleware.weaver.proto`） |
| `weaver-foundation` | 纯技术原语：时钟、HLC、版本、稳定序列化、持久化集合 |
| `weaver-common` | Weaver 领域契约：错误模型与集中配置 |
| `weaver-runtime` | 服务端运行支撑：执行器、队列、限流 |
| `weaver-observability` | 可观测性：指标与 Trace |
| `weaver-ap`（聚合） | AP 链路父模块 → 子模块 `weaver-ap-model` / `weaver-ap-core`；同层独立模块 `weaver-ap-sync` / `weaver-ap-membership` / `weaver-ap-push`（§20.1.1） |
| `weaver-cp`（聚合） | CP 链路父模块 → 子模块 `weaver-cp-model` / `weaver-cp-view` / `weaver-cp-raft` / `weaver-cp-service`（§20.1.1） |
| `weaver-server`（入口） | 服务端可执行入口；适配层子模块 `weaver-server-grpc`（已实现）、`weaver-server-admin`（已实现，管理 HTTP 后端）（§20.1.1） |
| `weaver-sdk` | 客户端 SDK 核心（普通 Java 形态，JDK 8+；单制品，内部按 §20.1.2 分包） |
| `weaver-sdk-spring` | Spring Framework 集成 |
| `weaver-sdk-spring-boot-starter` | Spring Boot 2.x 自动装配（JDK 8+） |
| `weaver-sdk-spring-boot3-starter` | Spring Boot 3.x 自动装配（JDK 17+） |
| `weaver-testing` | 集成测试夹具、故障注入、本地多节点集群、压测驱动 |

**可选内部代号（不占用产品名，可作子模块/组件名）**

| 代号 | 来源 | 用途 |
|---|---|---|
| TrueSight（真视） | 真视宝石 | 摘要校验 / Anti-Entropy 一致性组件 |
| Ward（岗哨） | 侦察守卫 / 岗哨守卫 | 健康探测与探测指派 |
| Rubick（拉比克） | 拉比克 · 技能窃取 | Nacos / Consul 协议兼容适配层（按需，M3 之后） |
| Lotus（回音） | 莲花 · 回音外壳 | 推送扇出（fanout）组件 |

---

## 21. 评审结论（v1.2 定稿）

Weaver · 经纬 v1.2 基线完成评审收口：

- AP/CP 分层架构、成员故障检测、会话生命周期、变更同步、合并视图、推送模型、健康 overlay、epoch 与墓碑 GC 等核心语义已经固化；
- 并发模型、依赖约束、错误码映射、JDK/Spring 兼容策略、里程碑交付边界明确；
- 方案以「**完整快照为强制基线，DELTA 为可选带宽优化**」为安全底座，优先保证正确性、可观测性、故障可收敛；
- 风险集中在 HLC 时钟依赖、增量推送复杂度、热点分片吞吐、日志截断风暴，由对应监控指标、灰度开关、压测用例覆盖（§17 风险 27~33、§4.5、§7.2、§9.5、§12.2、§20.2）；
- 后续开发以本文档为唯一基线，协议语义变更必须走评审并同步更新文档与 proto。

**评审收口补充落地清单（本轮已写入正文）**

| # | 收敛项 | 落点 | 里程碑归属 |
|---|---|---|---|
| 1 | HLC 偏移指标分级告警（偏移取对等样本中位差）；超阈值冲突写双版本审计日志，不静默 LWW 覆盖；明确 AP 跨 source 为最终一致取舍 | §4.5、§12.1、§12.2、§18、风险 27 | 本地时钟回拨检测 M1a；跨节点偏移采样与冲突审计 M1b（M1a 单节点无跨 source 冲突） |
| 2 | 节点级日志总预算 + 按服务热度优先级截断（热点保留、冷服务提前截断，热度用 O(1) 廉价代理），禁止一刀切；截断仅对落后 peer 触发快照 | §7.2、§13.1、§18、风险 28 | M1b |
| 3 | DELTA 交付默认 `disableDeltaPush=true` 仅灰度；全快照兜底不可降级；故障注入覆盖增量环淘汰、基线失配、校验和错误、分片乱序、离线超窗 | §9.5、§15 M2、风险 29 | M2 |
| 4 | 热点单服务：快照捕获必须 O(1) COW 不可变引用（第一杠杆）；分片吞吐上限显式化；预案：业务拆 `serviceKey`、M1 不做服务内子分片；压测产出单分片吞吐基线 | §9.4、§20.2、§12.1、风险 30 | COW 捕获与吞吐基线 M1a；分片热点告警 M1b |
| 5 | 幂等 64KB 两级校验：propose 前确定性上界预估拦截 + apply 确定性终检；监控 `cp_idempotency_oversized_rejected_total` | §8.3、§12.2、风险 31 | M2 |
| 6 | 适配层只做视图投影与协议转换，不维护副本、不做二次缓存写、不回写核心状态 | §6.6、风险 32 | M3（适配层实施时） |
| 7 | 慢 peer 按 peer 维度**比例**告警（drops / 总批次数）+ `peer_pending_resync` 不回落升级为网络/节点故障告警 | §12.2、§17 风险 25/33 | M1b | 

---

## 22. 落地检查清单与维护规则（团队共识，v1.2 配套）

> 本节把「需要团队统一认知的取舍、分阶段重点风险、PR 检查清单、文档与测试维护规则」固化，作为开发/测试/运维共同约定；与正文（§1~§21）冲突时以正文为准。

### 22.1 明确的权衡共识（不是 bug，是主动取舍）

| 取舍 | 团队共识 |
|---|---|
| AP 是最终一致 | 跨 source 冲突靠 HLC LWW，**不保证「先写先赢」**；不得依赖它做强一致业务判断；「同一实例并发更新的互斥语义」不由注册中心提供，业务有此需求应改用 CP 持久实例 + 版本号（CAS/expectedVersion）（§4.5） |
| 单服务热点上限 = 单分片串行上限 | M1 不做服务内子分片；优先业务拆 `serviceKey`；快照捕获必须 O(1) COW 引用；压测给出单分片吞吐基线（§20.2） |
| DELTA 是带宽优化，不是正确性依赖 | 交付默认 `disableDeltaPush=true` 灰度；全快照兜底不可关闭；任何异常一律回退完整快照（§9.5） |
| AP 不提供全局精确配额 | 临时实例配额是接入节点本地限流；全局配额只走 CP 策略层预校验/近似控制（§11.2） |
| SUSPECT 不驱逐 | 只有 DEAD 才触发源下线驱逐；SUSPECT 留网络抖动窗口，代价是故障感知延迟由参数控制（§5.1/§5.2） |
| SDK 磁盘缓存是兜底，不是正常视图源 | 加载即 `stale`，禁作 DELTA 基线、禁跨节点比较；默认关闭，`allowStaleOnStartup` 显式开启才允许路由陈旧端点（§10.4） |

### 22.2 分阶段实现重点风险（自查用）

**M1a（单节点 AP + SDK）**

- **会话宽限期 / TTL 扫描 / 条件删除**：最容易写出「看到旧会话就直接删」的 bug——必须严格校验「记录仍归属该 `sessionId/sourceNodeId/epoch`，且事件版本未被更新」才生成删除墓碑；同端点新注册必须靠更大 HLC 胜出（§7.6）；
- 配套重点：COW 视图快照捕获、推送 dirty 标记合并、SDK 基础 failover、磁盘缓存原子写与 stale 语义。

**M1b（多节点 AP + SWIM + 同步）**

1. `AnnounceEpoch` 与 `resetSourceForNewEpoch`：新 epoch 到来清理旧 source 全部状态并拉基线快照；
2. SWIM 状态合并：`upEpoch` → `incarnation` → 严重度 `DEAD > SUSPECT > ALIVE`；**禁止把 ALIVE 当作同代次最高优先级**；更高代次反驳必须取消待执行驱逐任务；
3. 慢 peer 队列满丢弃 + 标记待补拉，绝不阻塞本地写；摘要对齐只由 `nodeId` 较小方发起。

**M2（CP + 合并视图 + DELTA）**

1. 幂等表 GC 严格使用日志内 `proposedAtMs`，禁止本地墙钟；64KB 两级校验（propose 前确定性上界预估 + apply 确定性终检）；
2. `cpRev` 仅在该服务 CP 投影受影响时推进，避免无关 CP 写产生伪更新；
3. DELTA 全链路校验（base 版本、checksum、`viewDigest`），任一失败立即回退完整快照；故障注入覆盖增量环淘汰、分片乱序、校验损坏、离线超窗。

**M3（探测、压测、适配层）**

1. 探测接管保持最后一次健康状态、双探测竞态收敛、无 ALIVE 探测节点不批量置 UNHEALTHY；
2. 适配层只投影视图、不维护注册表副本、写请求全部回落核心路径；
3. 大规模发版专项压测：`MASS_CHURN` 滞回退出、`needSnapshot` 拉取风暴防护、不同服务之间的公平隔离。

### 22.3 PR 合并前检查清单

- [ ] 协议语义与 v1.2 基线一致，未擅自修改 epoch、Resume、墓碑、健康 overlay 收敛规则
- [ ] 四类快照严格分离（`InternalApSnapshot` / `ClientServiceSnapshot` / `RaftStateMachineSnapshot` / `SdkDiskSnapshot`），不跨类型复用对象与序列化路径
- [ ] 快照捕获 O(1) 不可变引用（版本化快照指针/持久化结构），未在分片线程复制实例表
- [ ] 分片线程无阻塞调用（RPC、磁盘 IO、sleep、同步等待 Future）
- [ ] 错误码严格按 §20.3 映射表；Resume 失败路径不返回 `SESSION_NOT_FOUND`
- [ ] 删除走条件删除：校验记录归属（`sessionId/sourceNodeId/epoch`）+ 事件版本未被更新，防「旧会话删除」误删同端点新注册
- [ ] SWIM 合并规则为 `upEpoch` → `incarnation` → 严重度 `DEAD > SUSPECT > ALIVE`，未把 ALIVE 当同代次最高优先级
- [ ] Epoch：启动通告、回退拒绝（`EPOCH_ROLLBACK`，换新 `nodeId` 恢复），无强制复用旧 `nodeId` 路径
- [ ] DELTA 相关：默认关闭（`disableDeltaPush=true`），任何校验失败回退完整快照
- [ ] 幂等表 GC 基于日志内 `proposedAtMs`，未使用本地墙钟；响应体超限两级校验
- [ ] 时间逻辑走注入的 `Clock/TickSource`，不用 `Thread.sleep` 断言时间行为
- [ ] 指标命名与 §12.1 一致；SLO 指标与降级指标分开上报
- [ ] 可选优化能力（DELTA、磁盘缓存）默认关闭，且有应急开关
- [ ] 单测覆盖对应收敛规则：条件删除、epoch 回退、SWIM 反驳、LWW 冲突、DELTA 校验失败回退快照
- [ ] 涉及 JDK/Spring 兼容的改动通过 §20.5 构建守卫与 CI 矩阵
- [ ] 模块与包符合 §20.1.1 / §20.1.2：子模块职责单一、无反向/循环依赖、无跨模块 `internal` 引用、领域模型不依赖 proto/网络/存储适配类型、无 `util`/`misc` 垃圾桶包

### 22.4 文档与测试维护规则（两条硬规则）

1. **文档先行**：任何协议变更、语义变更必须先更新本文档，再改 proto 与代码；提交评审必须附「变更影响说明」——对哪一条验收用例、指标、告警产生影响（未附影响说明的 PR 不予评审）。
2. **故障注入清单独立维护并自动跑**：保留一份独立《故障注入测试清单》，与 §14 故障场景处理矩阵**逐条编号映射**，每次发版自动执行一遍；注册中心的隐性一致性 bug 很难靠普通功能测试发现。

### 22.5 简化共识（可选，不改动基线）

| 项 | 共识 |
|---|---|
| 摘要校验 | 30s 周期是**兜底发现**，不是主同步链路；正常收敛靠实时流 + Gap 补齐/快照对齐，摘要仅在静默丢失/错误应用时触发修复（§7.5） |
| 健康探测 | M3 再做；M1/M2 只保留健康 overlay 数据结构与收敛规则，不提前堆探测逻辑（避免拉长 M1 交付周期）（§15、§8.6） |
| 适配层（Rubick） | M3 之后按需；独立部署、只读优先、不侵入核心（§6.6） |
| SDK 磁盘缓存 | 默认关闭；M1 可先实现骨架/可选能力，不强制开启；仅作为控制面不可达冷启动兜底（§10.4） |
| DELTA | 交付默认关闭灰度；M2 前只做协议预留（`PushType`/`capabilities`/`viewDigest`）（§9.5） |
| 服务内实例子分片 | M1 不做；热点服务优先业务拆 `serviceKey`；先做好 COW 快照捕获（§20.2） |
