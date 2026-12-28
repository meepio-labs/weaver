# Weaver · 经纬 协议 / 状态 / 快照演进规范与 PR 检查清单

> **文档目的**：把“跨进程协议、服务端状态模型、CP Raft 持久化、SDK 本地缓存、管理 HTTP 与控制台”的兼容性规则固化为可执行规范，降低后续迭代成本，避免在灰度/滚动升级中出现节点间摘要不一致、快照无法解码、客户端不兼容等问题。
>
> **权威关系**：协议语义与冻结裁决以 [registry-design.md](../registry-design.md) 为唯一权威；架构与流程见 [architecture-design.md](architecture-design.md)、[architecture.md](architecture.md)、[flowcharts.md](flowcharts.md)；本文档只规定**演进方式与评审门槛**。

## 1. 适用范围与兼容性基线

### 1.1 适用范围

本文档适用于以下所有变更：

- gRPC 协议（`service_discovery.proto`）与 `protocol_version`；
- AP / CP 领域模型与状态机语义；
- CP Raft 日志编码与状态机快照；
- AP 内部快照（`InternalApSnapshot`）与跨节点同步；
- SDK 本地磁盘快照（`SdkDiskSnapshot`）；
- 管理 HTTP API、管理控制台页面；
- `RegistryConfig` 集中配置与 `--config` 配置文件绑定；
- 错误码与传输状态映射。

### 1.2 当前兼容性基线

| 维度 | 当前基线 | 约束说明 |
|---|---|---|
| proto 语法 | proto3 | 未知字段忽略；字段只能做兼容演进（见 §3.2） |
| gRPC 内部协议版本 | `protocol_version` 默认 1；`0` 视为旧节点兼容 | 高于本节点支持版本返回 `UNSUPPORTED_VERSION`（`ClusterSync` 用单帧 `SyncAck` 错误码，不关闭整条流） |
| 核心字节码 | Java 8（`maven.compiler.release=8`） | 核心、原生服务端、SDK、Spring 集成、Boot 2 starter |
| Boot 3 独立制品 | Java 17（`release=17`），独立包名 | `weaver-server-spring-boot3-starter`、`weaver-sdk-spring-boot3-starter` |
| Spring 集成 | Spring Framework 5.3.x / 6.x | 仅使用两版共有稳定 API；`spring-context` 为 `provided` |
| AP 内部快照 | `InternalApSnapshot`（内存不可变模型 + proto 传输） | 仅内部 RPC；永不下发 SDK；O(1) 不可变引用捕获 |
| CP 日志编码 | `CpCommandCodec` magic `WVPC`，version `1` | 固定大端布局，确定性编码 |
| CP 状态机快照 | `CpStateSnapshotCodec`：当前 v3（服务键含必填 group，不做旧版兼容） | 独立二进制格式，与 AP/客户端/SDK 快照严格隔离 |
| SDK 磁盘快照 | `DiskSnapshotStore`：magic `WEAVSDK1`，`FORMAT_VERSION=1` | 文件头含 checksum、bodyLength；payload 为 `StableSerializer.serialize(ServiceView)` |
| 配置模型 | `RegistryConfig` 8 个不可变分段 | `ServerConfigFile` 目前仅反射支持 `long/int/boolean` setter（新增其它类型需同步改绑定器） |
| 管理 HTTP | JSON 协议，前缀 `/weaver/admin/v1` | 新增字段/路由采用加法；会话视图永不输出 `resumeToken` |

## 2. 变更决策树

```mermaid
flowchart TD
    A["准备新增或修改能力"] --> B{"只是业务附加信息？<br/>（灰度/标签/机房/泳道/扩展属性）"}
    B -- "是" --> M["优先使用字符串 Map：<br/>实例 metadata / ServicePolicy.attributes / labels<br/>不改 proto/二进制布局"]
    B -- "否" --> C{"影响哪一层？"}
    C -- "客户端可见协议字段" --> P["proto 兼容加法 + 领域模型 + mapper<br/>+ 摘要走 StableSerializer + round-trip 测试"]
    C -- "仅服务端内部状态/AP 快照" --> S["AP 模型/内部快照隔离演进<br/>+ 不泄漏给 SDK + 快照/同步兼容测试"]
    C -- "CP 命令 / 载荷 / 状态机快照" --> R["自定义二进制 codec 版本管理<br/>+ 旧版本解码 + golden bytes + 滚动升级评估"]
    C -- "SDK 本地缓存格式" --> D["升级 DiskSnapshotStore FORMAT_VERSION<br/>+ 旧格式按损坏/不兼容安全处理"]
    C -- "管理后台 / 配置 / 错误码" --> O["JSON 加法 / 配置校验 / 错误码映射同步"]
```

## 3. 分类演进规范

### 3.1 业务元数据与策略扩展（优先使用，成本最低）

**适用**：灰度、熔断、泳道、机房、版本标签、服务扩展属性等**业务侧自定义信息**。

- 实例侧直接使用 `metadata`（`map<string, string>`）：`InstanceRegistration.metadata` → `InstanceView.metadata` → 内部 `InstanceRecord.metadata`；
- 服务策略侧使用 `ServicePolicy.attributes` / proto `ServicePolicy.labels`（`map<string, string>`）；
- **不需要**新增 proto 字段、不需要改 CP 二进制布局、不需要改快照结构；
- 约束与建议：
  1. 业务 key 统一前缀/命名规范，避免与内部 key 冲突；当前内部已使用 `probe.type`、`probe.path`、`probe.port`、`probe.grpcService` 等探测相关 key，业务侧禁止占用 `probe.*`、`weaver.*` 等保留前缀；
  2. 控制 key/value 长度与条目数（协议层与配额/限流层校验，避免超大 metadata 击穿推送/日志/快照）；
  3. 涉及配置读取时，调用方按缺省值处理未配置 key，保证老实例/老服务兼容；
  4. 若某类扩展属性需要状态机特殊语义或排序/索引，则升级为结构化字段并走 §3.2/§3.5。

### 3.2 gRPC proto 协议（`weaver-proto`）

**唯一来源**：`weaver-proto/src/main/proto/service_discovery.proto`。其中 `option go_package` 指向 `github.com/meepio-labs/weaver/weaver-sdk-go/gen/weaver/v1;weaverv1`，与 Go SDK module 路径保持一致；修改 proto 后需在 `weaver-sdk-go` 目录执行 `bash gen.sh` 同步 Go 生成代码并运行 `go test ./...`。

**允许（兼容变更）**：

- 新增 message / 新增 RPC / 新增可选字段（使用新 tag，proto3 默认值语义安全）；
- 新增枚举值（必须放末尾，并在旧代码路径显式处理未知值/默认走安全分支）；
- 新增 `ClusterService` 内部 RPC 并携带 `protocol_version`；新字段由旧节点忽略。

**禁止（不兼容变更，除非新版本协议/新字段迁移）**：

- 修改已有字段编号（tag）、类型、语义或复用已废弃 tag（废弃字段必须 `reserved`）；
- 删除字段后复用其 tag；重命名不影响 wire，但必须同步所有 mapper 与文档；
- 依赖旧客户端会忽略的字段做安全边界（客户端隐藏按钮不是安全边界，权限必须在服务端校验）；
- 直接把内部字段（anchor、epoch/seq、墓碑、健康 overlay 明细）加入客户端可见 message。

**必改与必测**：

- proto 变更后同步 `weaver-server-grpc` 的 `mapping`（`ProtoConverter`、`ClientViewProtoMapper`、`ClusterProtoMapper`、`CpProtoMapper`）与 `weaver-sdk` 的解析/组装逻辑；
- 增加 protobuf ↔ 领域模型 round-trip 映射测试；同步 `weaver-sdk-go` 生成代码并运行 `go test ./...`；
- 若涉及摘要/哈希（服务摘要、`viewDigest`、幂等哈希），必须使用 `weaver-foundation` 的 `StableSerializer`，禁止直接 `toByteArray()` 后哈希；
- 若涉及 `protocol_version` 行为变化，同步 `ClusterServiceImpl` 校验与滚动升级测试（见 §5）。

### 3.3 AP 领域模型与内部快照（`weaver-ap-model` / `weaver-ap-core`）

**AP 模型**：`InstanceRecord`、`HealthRecord`、`ChangeEvent`、`SourceAnchor`、`SessionInfo`、`InternalApSnapshot` 均为不可变 Java 对象（非 proto 生成类）。

**演进规则**：

1. 模型字段变更必须同步：`ap-core` 状态机读写逻辑、`ap-sync` 校验/快照对齐、`ap-push` 视图投影、`weaver-server-grpc` 集群映射、必要时的 `probe`/`bridge` 只读逻辑；
2. `InternalApSnapshot` 仅用于节点间 bootstrap/Gap 升级/摘要对齐：**禁止**下发 SDK，**禁止**与 `ClientServiceSnapshot` 复用类型或字段结构；
3. 新增字段必须考虑旧节点/旧快照兼容：新节点的快照发送给旧节点或旧快照被新节点安装时的行为需明确（忽略/默认值/拒绝并触发重对齐），补充安装与回放测试；
4. 快照捕获必须保持 O(1)：使用 `PersistentMap` 不可变引用，禁止分片线程全量复制实例表（评审红线）；
5. 健康 overlay 独立于实例记录：健康字段不得进入 `InstanceRecord` 的权威元数据语义，也不得进入 CP；
6. 变更日志/墓碑语义（`EventVersion`、条件删除、`prunedThroughSeq` 墓碑 GC、`ChangeId=(epoch, seq)`）属于协议级语义，修改前必须先更新 `registry-design.md` 与文档，并补故障注入/回归测试。

### 3.4 状态机语义与故障注入

涉及以下语义的改动，即使不改 wire 格式，也视为**高风险变更**，必须走设计文档先行：

- 心跳零事件、宽限期/TTL 清理条件、条件删除防旧墓碑覆盖新注册；
- 跨 source 的 HLC LWW 裁决、冲突审计、墓碑优先；
- `epoch` / `upEpoch` 回退拒绝（`EPOCH_ROLLBACK`）、`resetSourceForNewEpoch`、SWIM 裁决（`DEAD > SUSPECT > ALIVE`、SUSPECT 不驱逐）；
- 推送合并窗口、`need_snapshot=true` 降级、首帧完整快照基线；
- 健康探测阈值防抖、接管保持最后状态、删除竞态丢弃。

要求：更新 `registry-design.md`（若涉及协议/裁决）、`docs/flowcharts.md` 对应流程图、核心单测与故障注入测试；禁止为性能优化破坏正确性边界。

### 3.5 CP 命令 / 载荷 / Raft 状态机快照（最高风险区）

CP 侧使用**自定义确定性二进制**，不直接使用 protobuf 默认序列化：

- 命令：`cp.raft.internal.codec.CpCommandCodec`（magic `WVPC`，version `1`，固定大端布局：`magic/version/operation/principal/idempotencyKey/requestHash/proposedAtMs/payload`）；
- 载荷：`CpPayloadCodec` / `CpWritePayloadCodec`；
- 快照：`CpStateSnapshotCodec`（当前 v3；服务键含必填 group，不做旧版兼容）；
- 状态机：`CpStateMachine` / `CpRaftStateMachine`，要求**确定性**（禁止本地时钟、随机数、非确定集合顺序）。

**强制规则**：

1. **`CpOperation` 只追加不重排**：枚举序号参与确定性日志编解码与状态机分支；禁止删除/重排/修改已有枚举语义；新增操作放末尾并在状态机显式处理；
2. **日志/载荷布局变更必须升版本**：递增对应 codec 的 `VERSION`，保留旧版本解码能力；禁止修改已有字段布局/顺序/含义；
3. **状态机快照变更必须版本化**：当前为 v3（服务键含必填 group），后续字段/结构变更继续递增版本号；
4. **确定性校验**：幂等表 GC 只能使用日志内 `proposedAtMs`，不得读本地时钟；集合遍历/字段顺序必须确定；
5. **幂等保护**：幂等键、请求哈希、首次响应语义不能破坏；响应体仍受 64KB 上限 + 两级校验约束（`IdempotencyResponseGuard`）；
6. **快照隔离**：CP 状态机快照独立二进制格式，禁止复用 `InternalApSnapshot` / 客户端 proto / SDK 磁盘快照结构；
7. **滚动升级**：新增/变更 CP 命令、快照格式必须评估“混合版本集群”行为（Leader/Follower 不同版本时的日志复制、快照安装、读请求），必要时先升级读兼容再启用写路径（两阶段发布）；
8. **golden bytes 固件**：日志编码/载荷编码/快照编码需保留固定字节样例测试，任何布局改动都应显式让旧固件测试失败并走版本迁移。

### 3.6 CP 查询与写载荷解析（`weaver-cp-service`）

- 操作解析：`CpOperationParser`、`CpWritePayload` 各类载荷；新增操作字段需同步状态机校验、管理面 JSON 映射、客户端文档；
- 读查询：`CpQueryParser` 当前语法：`service/{ns}/{svc}/{group}`、`namespace/{ns}`、`quota/{ns}/{svc}`、`acl`、`probe/{ns}/{svc}/{group}`；新增查询前缀时保留旧语法，不改变已有返回结构语义；
- 载荷编码：`CpReadPayloadCodec`，变更读载荷需保持确定性并补 round-trip 测试；
- 服务目录：`ServiceCatalogService`（AP 源 `ApServiceCatalogSource` + CP 投影合并），分页/过滤字段变更需兼容旧管理客户端。

### 3.7 管理 HTTP API 与控制台（`weaver-server-admin` / `weaver-console`）

- 协议：JSON（非 protobuf）；新增字段/路由采用加法，不删除/改义已有字段；
- 错误信封与错误码：统一走 `HttpErrorMapper` 与 `weaver-common` 的 `ErrorCode` 映射，与 §20.3 对齐；
- 鉴权/角色：`AdminAuthenticator` + `AdminRole`（`VIEWER` / `OPERATOR` / `ADMIN`）；新增写/维护路由必须明确最小角色并纳入审计；
- 限流/审计：`AdminDispatcher` 的令牌桶分档与 `AdminAuditRecorder` 记录语义不因新路由退化；
- 不变量：能力未启用返回 `UNSUPPORTED`；合并视图与内部调试视图分离；**会话视图永不输出 `resumeToken`**；内部调试视图只在受控角色下可见；
- 控制台页面（`weaver-console/src/main/resources/console/index.html`）：页面不含凭据；新增页面能力不改变后端鉴权边界，旧页面应对新后端字段保持向后兼容（或同步更新）；
- 文档：路由/字段变化同步 `docs/integration-guide.md` §7。

### 3.8 SDK 本地磁盘快照（`SdkDiskSnapshot`）

- 文件格式（`DiskSnapshotStore`）：`MAGIC("WEAVSDK1") + FORMAT_VERSION(4) + SHA-256(64 ASCII hex) + bodyLength(4) + body`；body 内含 `serviceKey`、`protocolVersion`、`apRev`、`cpRev`、`wroteAtMs`、`viewDigest`、`payload`（`StableSerializer.serialize(ServiceView)`）；
- **不兼容变更**（字段布局/编码变化）：必须递增 `FORMAT_VERSION`；旧版本文件按“不兼容/损坏”安全处理（忽略/删除并记录指标），不得崩溃、不得把损坏数据当在线视图；
- 字段语义变更需评估 `protocolVersion` 校验（文件中的协议版本与当前不一致时拒绝加载）；
- stale 语义不可破坏：磁盘加载视图标记 `Source.DISK`/stale，仅 `getServiceView` 可见，不进监听器、不参与版本比较、不作为 DELTA 基线；
- 写入：异步单线程 writer + 有界 pending；关闭时最多等待 1s 刷盘；新增字段必须更新校验和与解码测试。

### 3.9 配置模型与配置文件绑定（`weaver-common` / `weaver-server`）

- 所有新参数进入 `RegistryConfig` 的对应分段（`SessionConfig`/`LogConfig`/`SyncConfig`/`PushConfig`/`ProtocolConfig`/`MembershipConfig`/`CpConfig`/`ProbeConfig`），提供安全默认值并在 `ConfigValidation` 做值域/互斥校验；
- 兼容规则：新配置项必须有默认值（未配置时行为与旧版本一致）；删除/改名配置项需保留兼容读取或明确升级说明；
- 配置文件 `--config`：`ServerConfigFile.applyRegistryConfig` 目前通过反射仅支持 `long/int/boolean` 参数类型；新增其它类型（String/枚举/列表）必须同时扩展该绑定器并补测试；
- 优先级固定：命令行显式参数 > `--config` 配置文件 > `RegistryConfig` 默认值；Spring 形态使用同一套语义（`weaver.server.*` / `discovery.*`）；
- 配置变化同步 `docs/architecture.md` §12 与 `docs/integration-guide.md`。

### 3.10 错误码与传输状态

- 错误码来源：`weaver-common` 的 `ErrorCode`、`TransportStatus`、`ErrorInfo`、`RegistryException`；
- `proto ErrorCode`、gRPC 状态映射（`GrpcErrorMapper`）、管理 HTTP 错误映射（`HttpErrorMapper`）必须保持一一对应；
- 新增错误码：枚举追加（proto 保持新值，不复用旧值），同步 `registry-design.md` §20.3、`docs/integration-guide.md` 错误码表与测试；
- 可重试语义（`retryAfterMs`、`OVERLOADED` / `RATE_LIMITED` / `UNAVAILABLE`）不要在未评估客户端退避行为前改变。

### 3.11 服务端启动形态与运行时兼容

- 核心与 Boot 2 / 普通 Spring 保持 Java 8 字节码；Boot 3 starter 独立 target 17 + 独立包名（`server.spring.boot3.autoconfigure` / `sdk.spring.boot3.autoconfigure`）；
- 同一应用只能引入与自身 Boot 主版本匹配的一个 starter；
- 服务端三种启动形态（原生 / 普通 Spring / Boot 2/3）共用 `weaver-server-core` 与 `weaver.server.*` 语义，新增配置项/启停逻辑必须在三种形态保持一致并补对应测试；
- 共享模块（`weaver-server-spring` / `weaver-sdk-spring`）不得引入 Spring Boot 编译期依赖，只用 Spring 5.3 与 6.x 共有稳定 API；
- 服务端生命周期 phase 必须保持低于 SDK 客户端（同进程先启动 Server 再启动客户端）。

## 4. 变更影响文件速查表

| 变更类型 | 必改文件/模块 | 必测项 |
|---|---|---|
| 业务元数据 key | 业务侧接入代码/文档；如涉及探测则校验 `probe.*` 保留前缀 | 元数据透传、长度/配额保护、视图合并 |
| proto 新增字段 | `service_discovery.proto`、`server-grpc/mapping/*`、`sdk` 解析/视图（若客户端可见）、`docs` | proto↔模型 round-trip、确定性摘要、旧客户端忽略新字段 |
| AP 领域模型/内部快照 | `ap-model`、`ap-core`、`ap-sync`、`ap-push`、`server-grpc/mapping`、`server-core` 装配 | 快照捕获/安装/回放、Gap/摘要对齐、旧快照兼容、O(1) 捕获评审 |
| AP 状态机语义 | `ap-core`、`ap-sync`、`ap-membership`、`server-core`、`docs/registry-design.md`、`flowcharts.md` | 条件删除、心跳零事件、epoch reset、SWIM 裁决、故障注入 |
| CP 新增操作/字段/快照 | `cp-model`、`cp-raft` codecs/state machine/idempotency、`cp-service`、`cp-view`、`server-grpc`、`server-admin`（若暴露） | 确定性 apply、幂等重放/GC、golden bytes、当前快照版本编解码与损坏拒绝 |
| CP 查询语法 | `cp-service/read`、`server-admin`、`docs/integration-guide.md` | 查询解析、确定性编码、旧查询兼容 |
| SDK 磁盘快照格式 | `sdk.disk`、`docs` | 魔数/版本/校验和、损坏/旧版本安全处理、stale 语义、关闭刷盘 |
| 管理 HTTP 路由/字段 | `server-admin/http`、`server.wiring` 适配器、`weaver-console`（页面）、`docs` | 鉴权/角色/限流/审计、错误码映射、旧字段兼容、不泄漏 `resumeToken` |
| `RegistryConfig` 配置项 | `weaver-common/config`、`ServerConfigFile`（若新类型）、Spring 属性/绑定器、`docs` | 默认值兼容、校验失败、三种启动形态一致 |
| 错误码 | `common.error.ErrorCode`、proto `ErrorCode`、`GrpcErrorMapper`、`HttpErrorMapper`、`docs` | 双向映射、旧错误码兼容 |

## 5. 测试与验证要求

### 5.1 按变更类型

1. **协议/映射类**
   - proto ↔ 领域模型 round-trip 单测（新增字段不丢、默认值语义正确）；
   - 确定性序列化测试：不同 Map 插入顺序/不同构造路径生成相同字节与摘要（统一走 `StableSerializer`）；
   - 旧版本字段缺失/未知字段/未知枚举值的容错测试。

2. **AP 状态机/同步类**
   - 单测覆盖顺序/重复/旧 epoch、Gap 缓冲与回放、截断/溢出、bootstrap anchor、墓碑 prune 水位；
   - 快照捕获/安装与回放；旧快照安装行为明确；
   - 故障注入：节点宕机、网络分区、慢 peer、队列满、epoch reset、SWIM 反驳/驱逐取消。

3. **CP Raft/快照类**
   - 确定性 apply 测试（同日志在不同副本/重复应用结果一致）；
   - 幂等重放返回首次结果、按日志内 `proposedAtMs` GC、响应 64KB 上限；
   - 旧版本日志/载荷/快照兼容解码（golden bytes 固件）；损坏/不支持版本快照拒绝；
   - 混合版本滚动升级场景评估/测试（旧节点解码新日志或新节点安装旧快照）。

4. **SDK/磁盘缓存类**
   - 旧格式文件安全处理（忽略/删除 + 指标）、checksum 校验失败处理；
   - stale 视图不进入监听器、不参与版本比较、不作为 DELTA 基线；
   - 重连后丢弃旧版本二元组、首帧重建基线。

5. **管理面/控制台类**
   - 旧管理客户端对新字段的兼容、错误信封/错误码映射、鉴权/角色/限流/审计、无 `resumeToken` 泄漏；
   - 页面与后端字段兼容（旧页面在新后端下可正常工作，或同步升级页面）。

6. **配置/启动形态类**
   - 默认值兼容测试、非法配置 fail-fast、`--config` 绑定类型覆盖、普通 Spring / Boot 2 / Boot 3 / 原生四种形态一致的配置语义。

### 5.2 全量验证

- 提交前至少执行 `mvn -o clean test`（离线模式全量编译 + 全模块测试）；
- 涉及协议/CP/快照的改动建议额外执行相关模块定向测试并附带变更说明（兼容性影响、是否需要两阶段发布、是否需要重建 CP 快照）；
- 涉及运维手册/监控的变更同步 `docs/integration-guide.md` 与 `docs/architecture-design.md`。

## 6. PR 评审检查清单（可直接复制使用）

### 6.1 协议与模型

- [ ] proto 只做加法：新字段使用新 tag、未复用已废弃 tag、枚举新增放末尾；
- [ ] 客户端可见 message 未泄漏内部字段（anchor、epoch/seq、墓碑、健康 overlay 明细、`resumeToken`）；
- [ ] 领域模型保持不可变；`metadata`/`attributes` 等 Map 排序且不可变；
- [ ] 映射层已同步（proto ↔ 模型 round-trip 测试）；Go SDK 生成代码已用 `weaver-sdk-go/gen.sh` 同步且 `go test ./...` 通过；
- [ ] 所有 protobuf 摘要/哈希走 `StableSerializer`（未直接 `toByteArray()` 后做 hash）；
- [ ] `protocol_version` 行为/兼容处理已评估并测试。

### 6.2 状态机与同步

- [ ] 健康状态未进入 CP/Raft；健康仍只写 AP overlay；
- [ ] 心跳仍为零事件（不分配 seq、不推进 `apRev`、不推送）；
- [ ] 删除/清理仍为条件删除（校验归属 + 事件版本，防止旧墓碑覆盖新注册）；
- [ ] 快照捕获仍为 O(1) 不可变引用（分片线程无全量拷贝/阻塞 RPC/sleep/等待 Future）；
- [ ] `InternalApSnapshot` 未复用为客户端快照；四类快照隔离约束未被破坏；
- [ ] epoch 单调/回退拒绝、SWIM `SUSPECT` 不驱逐、DEAD 二次确认等语义未被破坏；
- [ ] 新风险已补故障注入/边界单测并更新对应流程图。

### 6.3 CP / Raft

- [ ] `CpOperation` 仅追加、未改变旧枚举序号/语义；
- [ ] `CpCommandCodec` / `CpPayloadCodec` / `CpStateSnapshotCodec` 若布局变更已升版本并保留旧版本解码；
- [ ] 状态机未读取本地时钟/随机数/环境；幂等 GC 基于日志内 `proposedAtMs`；
- [ ] 幂等键/请求哈希/首次响应语义未破坏；响应体仍受 64KB 上限与两级校验；
- [ ] 旧快照/旧日志 golden bytes 兼容测试通过；损坏快照仍 fail-fast；
- [ ] 已评估滚动升级/混合版本集群影响（必要时采用两阶段发布）。

### 6.4 SDK / 管理面 / 配置

- [ ] SDK 磁盘快照若格式变更已递增 `FORMAT_VERSION`；旧格式/损坏文件安全处理；stale 语义未破坏；
- [ ] 管理 HTTP 变更采用 JSON 加法；鉴权/角色/限流/审计已接入；错误码映射已同步；
- [ ] 管理视图未输出 `resumeToken`；能力未启用仍返回 `UNSUPPORTED`；
- [ ] 控制台页面与后端兼容，且未把前端隐藏按钮当作安全边界；
- [ ] `RegistryConfig` 新配置有安全默认值与校验；配置文件反射支持的类型已同步；
- [ ] 普通 Spring / Boot 2 / Boot 3 / 原生启动形态的配置/生命周期语义一致。

### 6.5 测试与文档

- [ ] 已补/更新对应单测、映射 round-trip 测试、确定性测试或兼容性固件；
- [ ] 已执行 `mvn -o clean test` 并通过；
- [ ] 已同步更新受影响文档：`registry-design.md`（若涉及协议/裁决）、`docs/architecture-design.md`、`docs/architecture.md`、`docs/flowcharts.md`、`docs/integration-guide.md`、相关模块 `README.md`；
- [ ] 变更说明中明确写清：兼容性影响、升级顺序、是否需要重建快照/配置变更、回滚方式。

## 7. 常见反模式（评审直接打回）

1. 直接修改 proto 已有字段的类型/tag/语义，或复用 `reserved` 的 tag；
2. 新增枚举值插在中间导致既有枚举序号变化（`CpOperation` 尤其严格）；
3. 直接改 CP 日志/快照二进制布局而不升版本、不做旧格式解码；
4. 在状态机内使用 `System.currentTimeMillis()`、随机数、`HashMap` 遍历顺序参与确定性结果；
5. 业务代码直接 `proto.toByteArray()` 后算摘要/幂等 hash，绕过 `StableSerializer`；
6. 把 `InternalApSnapshot` 直接序列化下发 SDK，或与客户端快照共用类型；
7. 把健康状态写入 CP 模型/Raft 日志/CP 快照；
8. 分片线程内全量复制实例表、阻塞 RPC、sleep、同步等待 Future；
9. 修改 SDK 磁盘快照布局不升 `FORMAT_VERSION`，或将损坏/stale 数据当作在线视图；
10. 管理 API 新字段/新路由未做鉴权/角色/审计，或输出 `resumeToken`；
11. 只在页面上隐藏按钮作为权限控制（权限必须在服务端校验）；
12. 新增配置项无默认值/无校验，或扩展了 `RegistryConfig.Builder` 参数类型却未同步 `ServerConfigFile` 绑定器。

## 8. 相关文档与代码定位

| 主题 | 文档 | 关键代码 |
|---|---|---|
| 冻结协议与裁决 | [registry-design.md](../registry-design.md) | `weaver-proto/src/main/proto/service_discovery.proto` |
| 总体架构与红线 | [architecture-design.md](architecture-design.md) | `weaver-server-core`、`weaver-ap-*`、`weaver-cp-*` |
| 流程图集 | [flowcharts.md](flowcharts.md) | — |
| 模块文档 | [modules.md](modules.md) | 各模块 `README.md` |
| 接入与错误码 | [integration-guide.md](integration-guide.md) | `weaver-common/.../ErrorCode.java`、`GrpcErrorMapper`、`HttpErrorMapper` |
| 确定性序列化 | — | `weaver-foundation/.../StableSerializer.java` |
| CP 编解码 | — | `weaver-cp/weaver-cp-raft/.../internal/codec/*` |
| 配置文件绑定 | [architecture.md §12](architecture.md#12-配置项与默认值registryconfig) | `weaver-server/.../ServerConfigFile.java` |
| SDK 磁盘快照 | — | `weaver-sdk/.../sdk/disk/DiskSnapshotStore.java` |
| 管理 HTTP | [integration-guide.md §7](integration-guide.md) | `weaver-server-admin/.../http/*` |

## ServiceKey.group 规范

- proto `ServiceKey` 字段 4 `group` 为必填非空字段；服务端、SDK、CP、管理面入口统一拒绝空 group，不做隐式 `default` 回退（默认分组需显式传 `default`）；
- 当前项目尚未投入生产，不保留旧三字段协议、旧 CP 编解码、旧管理查询格式或旧分页令牌的兼容分支；升级 Weaver 服务端、SDK、RaceRPC、Kaer 时需同步使用携带 group 的新版本；
- CP 写载荷与 CP 快照直接采用包含 group 的新布局（快照版本 v3 仅支持当前布局）；CP 读载荷 v2 在服务键中携带 group；
- 管理 HTTP 服务标识接口要求显式 `?group=`；服务目录支持可选 `group` 过滤；CP 查询语法为 `service/{ns}/{svc}/{group}` 与 `probe/{ns}/{svc}/{group}`；cluster 已下沉为实例属性（管理实例列表支持可选 `?cluster=` 过滤）；
- RaceRPC Weaver 适配要求 serviceKey 为 `group/interface:version` 且 group 非空，group 写入 Weaver `ServiceKey.group`，`serviceName` 只保留 `interface:version`；
- Kaer 的 Weaver 注册器/发现客户端通过 `kaer.weaver.group` / `kaer.discovery.weaver.group` 显式携带 group（默认 `default`）。
