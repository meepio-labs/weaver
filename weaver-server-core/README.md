# weaver-server-core · Discovery Node 运行时核心

> 制品：`com.meepio.middleware:weaver-server-core` ｜ 层：服务端运行时组合根 ｜ 相关文档：[整体架构设计](../docs/architecture-design.md) · [架构说明](../docs/architecture.md) · [流程图集](../docs/flowcharts.md)

## 1. 模块定位

服务端**唯一运行时核心**，被三种启动形态复用：原生启动器 `weaver-server`、普通 Spring `weaver-server-spring`、Spring Boot 2/3 starter。负责把 AP 引擎、推送、gRPC、集群同步/SWIM、CP 运行时、管理 HTTP 适配、健康探测与周期维护装配为一个可启停的 `DiscoveryNodeServer`。

## 2. 包结构与核心类

| 包 | 核心类 | 职责 |
|---|---|---|
| `server.bootstrap` | `DiscoveryNodeServer` | 组合根：创建 AP 引擎、会话/维护调度、推送分发、可选 `CpRuntime`、可选 `ProbeScheduler`、可选 `AdminHttpServer`、gRPC Server 与 `ClusterRuntime`；`start()` 幂等、`stop()` 逆序释放、`awaitTermination()` 阻塞；启动失败自动回滚 |
| `server.bootstrap` | `ServerOptions`、`NodeEpochStore`、`NodeEpochBootstrap` | 不可变启动选项（nodeId/host/port/epoch/upEpoch/dataDir/seeds/cp.*/admin.*）；`<dataDir>/epoch.state` 原子持久化（临时文件+fsync+rename）、nodeId 绑定、回退拒绝；启动期解析 epoch 水位并回填 |
| `server.cluster` | `ClusterRuntime`、`SeedNode` | 集群周期调度：SWIM 运行与成员事件监听（DEAD 宽限后二次确认再驱逐 source，恢复 ALIVE 触发重对齐）、变更同步、摘要校验周期；`SeedNode` 启动种子解析 |
| `server.cp` | `CpRuntime`、`ApServiceCatalogSource` | CP 运行时：创建/启停 `JraftCpRaftNode`、把投影缓存注入推送与管理端口、把 CP 控制服务注入 gRPC、共享节点指标注册表；`ApServiceCatalogSource` 为统一服务目录提供 AP 侧服务源 |
| `server.metrics` | `NodeMetricsCollector` | 节点级 Gauge 按需采样（AP 服务/会话数、订阅/待推送服务数、SWIM 成员状态数、同步流/Gap/待补拉等），在管理面读取指标前刷新，无额外后台线程 |
| `server.schedule` | `MaintenanceScheduler` | 周期维护：宽限期清理（1s 周期）与 TTL 兜底扫描（15s 周期），调用 `ApEngine.expireDisconnectGrace` / `expireSessionTtl` |
| `server.wiring` | `AdminPortsFactory`、各 `Admin*Adapter`、`AdminSnapshotSupport`、`CpAdminPortAdapter`、`CpAdminPayloadMapper` | 管理端口适配层：把 AP/CP/推送/集群运行时/健康/指标投影为 `AdminPorts`；查询只读无副作用；合并视图与内部调试视图分离；会话视图不输出 `resumeToken` |

## 3. 生命周期与模式

- **单节点**：默认纯 AP 模式；配置 `seeds` 进入多节点 AP 同步/SWIM 模式；
- **CP 模式**：`cpEnabled=true` 时装配 JRaft 组（`cpDataDir`/`cpGroupId`/`cpPeerId`/`cpPeers`），开放 `CpWrite`/`CpRead`/`ListServices` 与 AP+CP 合并视图；
- **管理 HTTP**：`adminEnabled=true` 时启动独立监听（默认仅回环），未开启不创建线程/端口；
- **主动探测**：`RegistryConfig.probeEnabled=true` 且具备 CP 投影视图时装配 `ProbeScheduler`（默认关闭）；
- **停机顺序**：先停接入（gRPC/管理 HTTP）与调度，再停推送/CP/AP 资源，保证在途请求与状态清理有序；
- **日志解耦**：本模块不引入日志实现，仅使用 `slf4j-api`，日志落地由启动形态决定（原生 `slf4j-simple` / Boot logging）。

## 4. 依赖关系

- 依赖 `weaver-server-probe`、`weaver-server-grpc`、`weaver-server-admin`、`weaver-ap-core/model/sync/membership/push/bridge`、`weaver-cp-service/model/view/raft`、`weaver-common`、`weaver-foundation`、`weaver-runtime`、`weaver-observability`、`grpc-netty-shaded`、`grpc-stub`、`slf4j-api`。
- 被 `weaver-server`、`weaver-server-spring`、`weaver-server-spring-boot-starter`、`weaver-server-spring-boot3-starter` 依赖；SDK 运行时禁止依赖，仅测试 scope 引用。

## 5. 测试

- 单测/集成测试覆盖 `DiscoveryNodeServer` 单节点、CP、探测、管理 HTTP、集群运行时、epoch 持久化、维护调度、管理端口适配器与指标采集；测试使用 in-process transport 真实跑通装配与启停。
