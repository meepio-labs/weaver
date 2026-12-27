# weaver-sdk · 普通 Java 客户端 SDK

> 制品：`com.meepio.middleware:weaver-sdk` ｜ 层：客户端接入（Java 8+）｜ 相关文档：[整体架构设计](../docs/architecture-design.md) · [接入文档 §3](../docs/integration-guide.md) · [流程图集 §15-16](../docs/flowcharts.md)

## 1. 模块定位

普通 Java（JDK 8+）客户端 SDK：封装会话生命周期、注册/心跳/注销、订阅与快照校验、断线重连/自动补注册、服务视图缓存、本地磁盘快照（默认关闭）。**不依赖任何服务端模块与 Spring**，只依赖 `weaver-proto`、`weaver-common`、`weaver-foundation` 与 gRPC 客户端库（stub + netty-shaded + slf4j-api）。

## 2. 包结构与核心类

| 包 | 核心类 | 职责 |
|---|---|---|
| `sdk` | `WeaverClient`、`ClientRuntime` | 对外门面与内部运行时协调：`start()`、`register()`、`deregister()`、`subscribe()`、`getServiceView()`、`fetchServiceSnapshot()`、`sessionId()`、`isReady()`、`diskCacheStats()`、`close()`；`ClientRuntime` 协调会话/注册/订阅/重连 |
| `sdk.config` | `SdkOptions` | 不可变 SDK 配置：`endpoints`（必填，非空）、`clientId`、`protocolVersion`、重连初始/最大延迟、RPC 超时、重试延迟、`maxSnapshotChunks`、`localSnapshotDir`、`maxCacheBytes`、`maxServices`、缓存 TTL、`allowStaleOnStartup` 等；Builder 做基础校验 |
| `sdk.session` | `SessionManager`、`SessionListener` | 建立复用的 HTTP/2 连接与 `OpenSession` bidi 流；发送 Hello/Resume；心跳续租；断线重连；resume 失败走新建会话；事件回调 |
| `sdk.registration` | `RegistrationManager` | 托管实例登记与批量注册（单帧建议最多 1000 条，超出分帧流水线）；跟踪注册成功实例；断线重连后自动重新注册；优雅下线/重连补注册 |
| `sdk.subscription` | `SubscriptionManager`、`ServiceSubscription`、`ServiceViewListener`、`SubscriptionHandle` | 每个服务一条订阅流、多个本地监听器；首帧/推送完整快照重组与校验；`need_snapshot=true` 触发 single-flight 完整快照补拉；监听器异常隔离 |
| `sdk.view` | `ServiceViewSnapshot`、`ChunkAssembler`、`SnapshotIntegrityException` | 客户端视图模型、快照分片重组与整体校验（`chunkCount` / `checksum` / SHA-256），损坏/未知帧触发补拉 |
| `sdk.cache` | `ServiceViewCache` | 内存服务视图缓存：按 `(apRev, cpRev)` 过滤旧版本；区分在线条目与冷启动 stale 条目 |
| `sdk.disk` | `DiskSnapshotStore`、`DiskSnapshotWriter`、`DiskSnapshotStats`、`DiskSnapshotMetrics` | 本地磁盘快照（`SdkDiskSnapshot`）：默认关闭；`allowStaleOnStartup=true` 时冷启动可加载 stale 视图作为兜底（仅 `getServiceView` 可见，不进监听器、不参与版本比较）；异步 writer 有界 pending，关闭时最多等待 1s 刷盘 |
| `sdk.support` | `Backoff`、`SdkErrors`、`SdkKeys`、`SdkThreadFactory` | 指数退避 + jitter、客户端错误映射、服务键/实例键构造、命名线程工厂 |
| `sdk.transport` | `ChannelFactory`、`NettyChannelFactory` | 通道抽象与默认 Netty 实现（测试可注入 in-process 通道） |

## 3. 核心生命周期与故障处理

1. **连接与会话**：随机/轮询选择 endpoint 建立一条 HTTP/2 连接并复用（OpenSession、Subscribe、FetchServiceSnapshot、CP RPC）；发送 Hello 获取 `sessionId`、`resumeToken`、心跳/TTL/宽限参数与能力；
2. **注册与心跳**：批量注册逐条处理 Ack；后台心跳续租（默认 5s，批量上报会话下全部实例）；
3. **断线重连**：指数退避 + full jitter 切换 endpoint；旧会话丢弃（服务端宽限期/TTL 清理）；在新节点新建会话、重新注册所有本地托管实例、重新订阅所有服务并丢弃旧版本二元组；同节点短时重连可带 `resumeSessionId + resumeToken`，resume 成功立即替换持久化的新 token；resume 返回 `resumed=false` + `OK` 时按新建会话处理（不当作错误）；
4. **订阅恢复**：`need_snapshot=true`、DELTA 帧（当前默认关闭）、未知帧或分片损坏均触发异步完整快照补拉（single-flight + 退避）；
5. **关闭**：`close()` 按 session → subscription → disk writer → 线程池顺序关闭；本地 writer 关闭后最多等待 1s 刷完 pending，超时 `shutdownNow()`。

## 4. 约束

- 客户端不做 AP/CP 状态机逻辑，不直连 Raft；一切以服务端推送/快照为准；
- 静态 `endpoints` 当前为唯一地址来源（后续待办 `EndpointProvider` SPI 见 [backlog](../docs/backlog.md)）；
- 本地磁盘缓存默认关闭；stale 视图不得作为 DELTA 基线，也不得进入订阅监听器；
- DELTA 增量应用、发版风暴批量注册抖动尚未实现（默认 `SNAPSHOT_ONLY`）。

## 5. 测试

- 端到端测试使用真实服务端（in-process transport）覆盖会话/重连/重订阅/自动补注册/冷启动 stale 加载；单测覆盖配置校验、快照分片校验、缓存过滤、退避、磁盘缓存读写与关闭刷盘。
