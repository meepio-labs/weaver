# 更新日志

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
