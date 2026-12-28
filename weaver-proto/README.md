# weaver-proto · 协议与生成代码

> 制品：`com.meepio.middleware:weaver-proto` ｜ 层：基础协议层 ｜ 相关文档：[整体架构设计](../docs/architecture-design.md) · [架构说明](../docs/architecture.md) · [流程图集](../docs/flowcharts.md)

## 1. 模块定位

Weaver 注册中心**唯一的协议来源**：维护 `src/main/proto/service_discovery.proto`，通过 `protobuf-maven-plugin` / `protoc` 生成 Java 消息类与 gRPC 服务桩。服务端（`weaver-server-grpc`）与客户端（`weaver-sdk`）共享同一份 proto 定义，不各自复制协议结构。

## 2. 职责边界

- **负责**：客户端数据面协议（会话、注册、心跳、订阅、快照）、节点间集群协议（epoch、SWIM、同步、内部快照、摘要）、CP 控制面协议（`CpWrite` / `CpRead` / `ListServices`）、能力协商与错误码枚举。
- **不负责**：协议之外的状态机、持久化、业务策略；管理后台 HTTP JSON 协议不在本模块（位于 `weaver-server-admin`）。

## 3. 包与生成物

- 生成包：`com.meepio.middleware.weaver.proto`（构建期生成到 `target/generated-sources`，不提交手写代码）。
- 源文件：`src/main/proto/service_discovery.proto`。

### 3.1 gRPC 服务

| 服务 | 方法 | 用途 |
|---|---|---|
| `DiscoveryService` | `OpenSession`（bidi stream） | 会话建立、Hello/Resume、注册/注销、批量心跳、Close |
| `DiscoveryService` | `Subscribe`（server stream） | 按服务订阅，首帧完整快照，后续推送 |
| `DiscoveryService` | `FetchServiceSnapshot`（server stream） | 分片拉取完整服务快照（补拉/校验失败恢复） |
| `DiscoveryService` | `CpWrite` / `CpRead` / `ListServices` | CP 控制面写、读与统一服务目录（启用 CP 时可用，否则 `UNIMPLEMENTED`） |
| `ClusterService` | `AnnounceEpoch` / `Ping` / `Gossip` | 节点 epoch 通告、SWIM 探测与成员 Gossip |
| `ClusterService` | `ClusterSync`（bidi stream） | 节点间变更流（`SyncFrame` / `SyncAck`） |
| `ClusterService` | `PullChanges` / `FetchInternalSnapshot` / `ServiceDigest` | Gap 补齐、单源内部快照、服务摘要对齐 |

### 3.2 消息域

- **基础键与枚举**：`ServiceKey`（`namespace/group/serviceName`，group 必填非空，默认分组也需显式传 `default`）、`InstanceKey`、`Durability`、`HealthStatus`、`PushMode`、`PushType`、`Capability`、`ErrorCode`、`ConsistencyMode`、`MemberStatus`、`ChangeType`、`DeleteReason`；实例级 `cluster` 位于 `InstanceRegistration.cluster` / `InstanceView.cluster` / `InstanceRecord.cluster`，`SubscribeRequest.cluster` / `FetchServiceSnapshotRequest.cluster` 为可选集群过滤（空串=全部集群）。
- **实例与会话**：`InstanceRegistration`、`InstanceView`、`ServicePolicy`、`ServiceView`、`Hello`/`HelloAck`、`Register`/`RegisterAck`、`Deregister`/`DeregisterAck`、`Heartbeat`/`HeartbeatAck`、`Close`。
- **订阅与推送**：`SubscribeRequest`、`SnapshotFrame`、`DeltaFrame`、`DeltaPayload`、`ServicePush`、`FetchServiceSnapshotRequest`、`ServiceSnapshotChunk`。
- **CP**：`CpWriteRequest`/`CpWriteResponse`、`CpReadRequest`/`CpReadResponse`、`ListServicesRequest`/`ListServicesResponse`、`ServiceSummary`。
- **集群内部**：`EventVersion`、`InstanceRecord`、`RecordEntry`、`HealthEntry`、`ChangeEvent`、`ChangeBatch`、`SyncFrame`、`EpochAnnounce`、`SyncAck`、`SourceAnchor`、`InternalApSnapshot`、`InternalSnapshotChunk`、`ServiceDigestRequest`。

## 4. 协议不变量

1. **四类快照隔离**：内部 `InternalApSnapshot`、客户端 `ServiceView`/`ServiceSnapshotChunk`、CP 状态机快照（`weaver-cp-raft` 二进制编解码）、SDK 本地磁盘快照（`weaver-sdk`）类型与字段严格分离，禁止跨类型复用结构，避免内部元数据（anchor、墓碑、健康 overlay）泄漏给 SDK。
2. **内部 RPC 版本校验**：`ClusterService` 请求/帧携带 `protocol_version`；服务端将 `0` 视为旧节点兼容，高于本节点支持版本返回 `UNSUPPORTED_VERSION`。
3. **健康状态永不进入 CP/Raft**：健康枚举与健康记录只走 AP 通道。
4. **向后兼容**：新增字段使用新 tag、不得复用已删除 tag；旧客户端忽略未知字段；协议语义变更必须先更新 `registry-design.md` 与文档，再修改 proto / 映射器。

## 5. 依赖关系

- 无内部依赖；仅依赖 `protobuf-java`、`grpc-stub`/`grpc-protobuf` 等生成期与运行期库（以根 POM 管理版本为准）。
- 被 `weaver-server-grpc`、`weaver-sdk` 直接依赖；被 `weaver-foundation` / `weaver-common` 的测试少量引用。
- Go 生成：proto 配置 `option go_package = "github.com/meepio-labs/weaver/weaver-sdk-go/gen/weaver/v1;weaverv1"`，Go SDK 生成代码位于 `weaver-sdk-go/gen/weaver/v1/`（详见 [weaver-sdk-go/README.md](../weaver-sdk-go/README.md)）。

## 6. 修改与验证

- 修改 `service_discovery.proto` 后必须同步检查 `server-grpc` 的 `mapping.*` 与 SDK 的 proto 映射/测试；
- 全量构建 `mvn -o test` 会重新生成代码并编译所有依赖模块；
- 涉及协议语义的改动需在 PR 中列出兼容性影响与 `protocol_version` 处理方式。
