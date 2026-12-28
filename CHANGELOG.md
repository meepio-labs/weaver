# 更新日志

## 0.3.0（2026-12-28）

服务键分组与实例集群模型升级版本（pre-1.0，不保留旧格式兼容）；Go SDK 同步发布 `weaver-sdk-go/v0.2.0`。


- **Weaver 服务键升级为三元组 + cluster 下沉为实例属性**：`ServiceKey = (namespace, group, serviceName)`；
  `group` 必须显式携带（默认分组也需显式传 `default`），空值/缺失直接拒绝，不做默认分组回退。
- `cluster` 不再是服务隔离维度：迁移到 `InstanceRegistration` / `InstanceRecord` / `InstanceView` 与 CP
  `PersistentInstanceSpec` 上作为必填实例属性（默认集群显式传 `default`）；同一服务可同时包含多个 cluster 实例。
- proto `ServiceKey` 字段为 `namespace=1 / service_name=2 / group=3`（移除 cluster）；`InstanceRegistration` 新增
  `cluster=9`、`InstanceView` 新增 `cluster=13`、`InstanceRecord` 新增 `cluster=17`；`SubscribeRequest` /
  `FetchServiceSnapshotRequest` 新增可选 `cluster` 过滤字段（空串表示全部集群）。
- `ListServicesRequest` 保留 `string group = 5` 过滤。
- AP/CP/服务目录/管理面/探针/推送/摘要与 SDK 全链路透传 `group`，不同 group 在发现、订阅、CP 策略与查询上完全隔离。
- 当前项目尚未投入生产，不保留旧格式兼容：CP 快照版本 v4、CP 读载荷 v3、CP 写载荷采用三元组服务键 + 实例级 cluster；
  CP 查询语法为
  `service/{namespace}/{serviceName}/{group}` 与 `probe/{namespace}/{serviceName}/{group}`。
- 管理 HTTP API 服务详情/实例/单实例/同步状态要求显式 `?group=` 查询参数，服务目录支持可选 `group` 过滤；输出 `service.group`；
  路径移除 cluster 段（`/services/{namespace}/{serviceName}[/instances]`），实例列表支持可选 `?cluster=` 过滤；
  内置控制台同步调整；CP 写载荷服务键相关操作要求必填 `group` 字段，PUT_PERSISTENT_INSTANCE 必填 `cluster`。
- Java SDK / Spring 自动注册要求显式 `group`（`RegistrationProperties.group` 默认 `default`、`discovery.instances[i].group`），
  `SdkKeys` 校验三元组均非空；`PersistentInstanceRegistration` 要求显式 `cluster`；Go SDK 重新生成 proto 并要求 `group` 非空。
- RaceRPC `racerpc-registry-weaver` 要求 serviceKey 为 `group/interface:version` 且 group 非空，映射到 Weaver `ServiceKey.group`，`serviceName` 只保留 `interface:version`。
  `InstanceInfo` 新增 `cluster` 实例属性（未显式指定时回落到 registry 配置默认 cluster）。
- Kaer 的 Weaver 注册器/发现客户端新增 `kaer.weaver.group` / `kaer.discovery.weaver.group`（默认 `default`），依赖升级到 `weaver-sdk:0.3.0`；
  `kaer.weaver.cluster` 为实例属性，`kaer.discovery.weaver.cluster` 为可选发现过滤（默认空=全部集群）。

## 0.2.0（2026-12-28）

Java SDK 与 CP 编解码增强版本（pre-1.0）。Go SDK 无变更，仍为 `weaver-sdk-go/v0.1.0`。

### Java SDK

- 新增 CP 持久实例写入/删除 API：
  - `WeaverClient.putPersistentInstance(PersistentInstanceRegistration[, idempotencyKey])`
  - `WeaverClient.deletePersistentInstance(ServiceKey, host, port[, idempotencyKey])`
  - 返回 `CpWriteAck`（`cpRev`、`resourceVersion`、`payload`），业务失败抛出携带权威错误码的 `RegistryException`。
- 新增 `com.meepio.middleware.weaver.sdk.cp` 包：`PersistentInstanceRegistration`（不可变 DTO + Builder）、`CpWriteAck`、`CpControlManager`。
- CP 写操作复用当前 OpenSession 连接对应的 gRPC 通道发送 `DiscoveryService.CpWrite`，客户端需先 `start()` 建立连接；CP 持久实例不进入 AP 心跳跟踪，不随会话关闭自动删除。

### 新增模块

- `weaver-cp-codec`：从 `weaver-cp-raft` 拆出的轻量 CP 写载荷/命令确定性二进制编解码模块，仅依赖 `weaver-cp-model`，供服务端与 SDK 共用，避免 SDK 引入 JRaft/Netty 依赖。

### 服务端修复

- CP 投影删除最后一个持久实例后保留空投影墓碑并推进 `cpRev`（不再回落为 0），确保客户端按 `(apRev, cpRev)` 版本比较能接受删除后的快照。
- 安装 CP 快照时对旧视图中已消失的服务生成空投影墓碑并推进 `cpRev`；服务目录与管理目录通过 `CpServiceProjection.hasVisibleData()` 过滤空投影，不暴露已删除服务。

### 下游适配

- RaceRPC `racerpc-registry-weaver` 支持通过 `rpc.registry.consistencyLevel=AP|CP` 选择 AP 临时实例或 CP 持久实例（CP 需 Weaver Server 启用 CP 控制面）。

## 0.1.0（2026-12-28）

首个正式发布版本（pre-1.0）。

### Java SDK

- `weaver-sdk`（JDK 8+）：`OpenSession` 会话/心跳/Resume/断线重连、批量注册/注销与自动补注册、订阅与完整快照校验、`need_snapshot` 回退拉取、`SdkDiskSnapshot` 本地磁盘缓存（默认关闭）。
- `weaver-sdk-spring`（Spring Framework 5.3.x / 6.x）与 `weaver-sdk-spring-boot-starter`（Boot 2）/ `weaver-sdk-spring-boot3-starter`（Boot 3）：`discovery.*` 配置绑定、自动装配、`SmartLifecycle` 启停、可选 Actuator 健康指示、版本守卫。
- 依赖的协议与基础模块：`weaver-proto`、`weaver-foundation`、`weaver-common`。

### Go SDK

- 模块 `github.com/meepio-labs/weaver/weaver-sdk-go`（Go 1.23+）：会话/心跳/Resume/断线重连、批量注册/自动补注册、订阅、完整快照分片重组与 SHA-256 校验、`need_snapshot` 回退 `FetchServiceSnapshot`。
- Provider/Consumer 示例与真实 Java Server 集成测试（`scripts/run-integration.sh`）。
- Go 子模块版本标签：`weaver-sdk-go/v0.1.0`。

### 服务端与运维能力

- AP/CP 分离注册中心：AP 临时实例（SWIM 成员、`(epoch, seq)` 同步、Gap/快照对齐、健康 overlay、订阅推送）、CP 控制面（JRaft 状态机、幂等表、投影缓存、ReadIndex/LeaseRead、持久实例/策略/ACL/配额/探测策略）。
- 服务端运行时核心 `weaver-server-core` 与三种启动形态：原生 `weaver-server`、普通 Spring `weaver-server-spring`、Spring Boot 2/3 starter。
- 管理 HTTP API + 内置单页控制台 `weaver-console`（鉴权/角色/限流/审计/健康探针/Prometheus 指标）。
- 主动健康探测 `weaver-server-probe`（TCP / HTTP(S) / gRPC 健康协议；默认关闭）。

### 已知限制

- gRPC 数据面当前为明文（无 TLS/mTLS、无数据面认证），生产跨网部署前需配合网络隔离或等待后续安全能力。
- DELTA 增量推送默认关闭且当前未实现；推送以完整快照为基线。
- Go SDK 当前不支持本地磁盘快照、DELTA、CP 持久实例写入与动态地址发现。
- CP 持久实例写入/管理请使用管理 HTTP `/weaver/admin/v1/cp/write` 或 CP 控制面；SDK 主要面向临时实例接入。
- 发布仓库：GitHub Packages `https://maven.pkg.github.com/meepio-labs/weaver`（需要 GitHub 认证）；Maven Central 发布待命名空间验证与 GPG 签名配置。
