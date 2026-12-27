# weaver-server-probe · 主动健康探测

> 制品：`com.meepio.middleware:weaver-server-probe` ｜ 层：服务端运行时（探测）｜ 相关文档：[整体架构设计](../docs/architecture-design.md) · [架构说明](../docs/architecture.md) · [接入文档 §2.6](../docs/integration-guide.md)

## 1. 模块定位

对注册实例执行主动健康探测，并按阈值防抖把结果写入 AP 健康 overlay。探测结果**只走 AP**（`ApEngine.probeHealth`），不写 CP、不进 Raft；探测策略（全局默认 + CP 服务级 `ServiceProbePolicy`）只控制探测行为，不改变实例元数据。

## 2. 包结构与核心类

所有类位于 `com.meepio.middleware.weaver.server.probe`：

| 类 | 职责 |
|---|---|
| `GlobalProbePolicy` | 节点级全局探测默认策略与总开关（默认关闭）；与 CP 服务级策略明确区分 |
| `ProbeScheduler` | 探测调度器：周期扫描 ALIVE 节点的探测目标，按 rendezvous hash 指派负责人，独立线程池并发探测；读取 CP `ServiceProbePolicy`（`enabled=false` 跳过；启用时覆盖类型/路径/端口/gRPC 服务名/间隔/超时/阈值）；成功/失败阈值防抖；指数退避 + 抖动；接管保持最后状态；无 ALIVE 节点不误摘；删除竞态丢弃；写探测指标 |
| `RendezvousHash` | HRW 一致哈希指派，保证同一目标在同一时期由稳定节点负责探测，成员变化时平滑迁移 |
| `ProbeTarget`、`ProbeResult` | 探测目标（实例键/地址/端口/探测方式/服务名等）与结果（成功/失败/耗时等） |
| `ProbeTransport`、`DefaultProbeTransport` | 探测传输 SPI 与默认分发实现（按探测类型路由到 TCP/HTTP(S)/gRPC） |
| `TcpProbeTransport`、`HttpProbeTransport` | TCP 建连探测与 HTTP(S) 请求探测（支持 `probe.type`/`probe.path`/`probe.port` 覆盖） |
| `GrpcHealthProbeTransport` | 标准 `grpc.health.v1.Health/Check` 探测：仅 `SERVING(1)` 视为健康；支持 `probe.grpcService`；不依赖额外 grpc-services 制品 |

## 3. 运行时语义

1. **策略来源**：全局 `probe.enabled` 是总开关（默认关闭）；全局开启后按服务解析 CP `ServiceProbePolicy`；未配置服务级策略时沿用实例元数据 `probe.type`/`probe.path`/`probe.port`/`probe.grpcService` 与全局默认参数；
2. **调度与指派**：仅对 ALIVE 实例探测；`RendezvousHash` 指派负责节点；单节点并发上限与扫描周期由配置控制；
3. **防抖与退避**：连续失败达到 `failureThreshold` 才置 `UNHEALTHY`，连续成功达到 `successThreshold` 才恢复 `HEALTHY`；失败后指数退避 + 抖动；
4. **接管保守**：探测负责人切换/接管时保持最后已知状态，不在未完成判定前误摘实例；
5. **删除竞态**：探测返回时若实例/会话已删除或归属变化，丢弃结果，避免旧探测复活实例状态；
6. **结果落点**：只调用 AP `probeHealth` 写健康 overlay（按 `HealthKey(实例键, healthSourceNodeId)`）；持续相同结果不产生事件、不占日志、不推进 `apRev`；探测节点 DEAD/epoch 变更时 overlay 随快照对齐清理。

## 4. 指标与配置

- 指标：`probe_*`（探测次数、成功/失败、延迟等）与 `health_flip_total`；
- 配置分段：`weaver-common` 的 `ProbeConfig`（`RegistryConfig.probe*`）；
- 策略管理：通过 CP `PUT_PROBE_POLICY` 写入 Raft（快照 v2 持久化），通过 `GET /weaver/admin/v1/cp/read?query=probe/{namespace}/{serviceName}[/{cluster}]` 查询。

## 5. 依赖关系

- 依赖 `weaver-ap-core`、`weaver-ap-model`、`weaver-ap-bridge`、`weaver-cp-model`、`weaver-cp-view`、`weaver-common`、`weaver-foundation`、`weaver-observability`、`weaver-runtime`、gRPC（仅用于 gRPC 健康检查通道）。
- 由 `weaver-server-core` 的 `DiscoveryNodeServer` 在开启探测且启用 CP 策略视图时装配。

## 6. 测试

- 单测覆盖 TCP/HTTP(S)/gRPC 健康传输、阈值防抖、指数退避、接管保持、无 ALIVE 不误摘、删除竞态丢弃与探测指标。
