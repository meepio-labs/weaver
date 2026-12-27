# weaver-server-grpc · gRPC 接入层

> 制品：`com.meepio.middleware:weaver-server-grpc` ｜ 层：服务端接入层 ｜ 相关文档：[整体架构设计](../docs/architecture-design.md) · [架构说明](../docs/architecture.md) · [接入文档](../docs/integration-guide.md)

## 1. 模块定位

服务端 gRPC 协议边界：实现 proto 中的 `DiscoveryService`（客户端数据面）与 `ClusterService`（节点间集群协议），完成错误码映射、proto 模型映射、会话帧处理、推送流会话、节点间传输与数据面策略守卫。**只做协议适配与调用编排，不承载状态机逻辑**。

## 2. 包结构与核心类

| 包 | 核心类 | 职责 |
|---|---|---|
| `server.grpc.service` | `DiscoveryServiceImpl` | `OpenSession`（会话帧全链路）、`Subscribe`（先注册再抓基线，首帧完整快照）、`FetchServiceSnapshot`（分片快照）、`CpWrite`/`CpRead`/`ListServices`（启用 CP 时路由 `CpControlService`，未启用返回 `UNIMPLEMENTED`） |
| `server.grpc.service` | `ClusterServiceImpl` | `AnnounceEpoch`、`Ping`、`Gossip`、`ClusterSync`、`PullChanges`、`FetchInternalSnapshot`、`ServiceDigest`；统一校验 `protocol_version`（0 兼容旧节点，过高返回 `UNSUPPORTED_VERSION`） |
| `server.grpc.session` | `SessionFrameHandler` | 解码 `ClientFrame` 并分发 Hello/Register/Deregister/Heartbeat/Close；组装 `ServerFrame`（含批量逐条结果、错误帧） |
| `server.grpc.stream` | `PushStreamSession` | 每条 `Subscribe` 流一个**有界队列**；单流串行发送（draining CAS + 注入执行器），不阻塞 AP 写线程/分发线程；队列溢出清空积压并发送 `need_snapshot=true`；取消/失败自动终止并移除订阅 |
| `server.grpc.mapping` | `ProtoConverter`、`ClientViewProtoMapper`、`ClusterProtoMapper`、`CpProtoMapper` | 领域模型与 proto 互转：客户端视图/快照分片编码、集群同步帧与内部快照分片、CP 请求/响应载荷互转 |
| `server.grpc.error` | `GrpcErrorMapper` | 领域 `ErrorCode` / `TransportStatus` 与 gRPC `Status.Code` / proto `ErrorCode` 的双向映射 |
| `server.grpc.policy` | `DataPlanePolicyGuard`、`PolicyDecision` | 数据面策略守卫：在 `Register`/`Subscribe`/`FetchServiceSnapshot` 入口执行命名空间启停与基于本节点 AP 账本的本地近似配额校验；批量注册逐实例部分成功 |
| `server.grpc.transport` | `GrpcSyncTransport`、`GrpcMembershipTransport`、`ClusterPeerResolver`、`DefaultClusterPeerResolver`、`PeerEndpoint`、`PingForwarder`、`SyncPushFailureListener` | 节点间 gRPC 通道：实现 `SyncTransport` 与 `MembershipTransport`；`PingForwarder` 支撑 SWIM 间接探测；解析成员地址与同步推送失败回调 |

## 3. 关键约定

- **不持有业务状态**：所有状态读写都委托 `ApEngine`、`CpControlService`、`CpViewReader`、`SubscriptionRegistry` 等；
- **首帧基线**：`Subscribe` 先注册订阅者再抓快照，避免抓取窗口更新丢失；`FetchServiceSnapshot` 按 `snapshotChunkBytes` 分片并带 `snapshotId`/`chunkCount`/`checksum`；
- **不阻塞**：请求线程/流发送不能阻塞 AP 分片线程；推送队列有界，溢出走 `need_snapshot=true` 降级；
- **内部协议版本**：`ClusterService` 所有内部 RPC 校验 `protocol_version`；不兼容返回 `UNSUPPORTED_VERSION`（`ClusterSync` 以单帧 `SyncAck` 错误码表达，不关闭整条流）；
- **错误码对齐**：错误映射严格对齐 `registry-design.md` §20.3 与 `weaver-common` 的 `ErrorCode`；
- **四类快照隔离**：`InternalApSnapshot` 仅用于节点间；客户端视图只输出 `ServiceView`/`SnapshotFrame` 等业务可见字段。

## 4. 依赖关系

- 依赖 `weaver-ap-core`、`weaver-ap-model`、`weaver-ap-sync`、`weaver-ap-membership`、`weaver-ap-push`、`weaver-cp-service`、`weaver-cp-model`、`weaver-cp-view`、`weaver-proto`、`weaver-common`。
- 由 `weaver-server-core` 的 `DiscoveryNodeServer` 装配到 gRPC Server（Netty，`grpc-netty-shaded`）。

## 5. 测试

- 单测覆盖服务实现、错误映射、proto 映射、会话帧处理、推送流队列/溢出/取消、策略守卫、传输层与 `protocol_version` 校验；集成测试使用 in-process transport 覆盖会话/注册/订阅/快照全链路。
