# Weaver · 经纬 模块详细文档索引

> 本文档索引仓库中每个 Maven 模块（以及独立 Go module `weaver-sdk-go`）的独立介绍文档（各模块目录下的 `README.md`）。
> 全局架构请看 [整体架构设计](architecture-design.md) 与 [架构说明](architecture.md)；核心流程请看 [流程图集](flowcharts.md)。

## 1. 阅读方式

- 每个模块 README 统一包含：模块定位、职责边界、包结构、核心类、关键流程/约束、依赖关系、测试；
- 模块 README 与代码同目录存放，修改模块职责或公共 API 时请同步更新对应 README；
- 模块间依赖方向红线见 [架构说明 §3](architecture.md#3-模块划分与依赖方向)；
- 基础包名统一为 `com.meepio.middleware.weaver`，**任何包名禁止包含 `jd`**。

## 2. 基础与公共模块

| 模块 | 目录 | 职责摘要 | 详细文档 |
|---|---|---|---|
| `weaver-proto` | `weaver-proto/` | 协议唯一来源：`service_discovery.proto` 与生成代码（`DiscoveryService` / `ClusterService`） | [README](../weaver-proto/README.md) |
| `weaver-foundation` | `weaver-foundation/` | 纯技术原语：时钟、HLC、`ViewVersion`、稳定序列化、持久化 Map | [README](../weaver-foundation/README.md) |
| `weaver-common` | `weaver-common/` | 领域契约：集中配置 `RegistryConfig`（8 个分段）与错误码体系 | [README](../weaver-common/README.md) |
| `weaver-runtime` | `weaver-runtime/` | 服务端运行支撑：分片执行器、线程工厂、有界队列、令牌桶 | [README](../weaver-runtime/README.md) |
| `weaver-observability` | `weaver-observability/` | 可观测性原语：Counter/Gauge/`MetricsRegistry`/`MetricNames`/Trace 上下文 | [README](../weaver-observability/README.md) |
| `weaver-testing` | `weaver-testing/` | 测试支撑（仅 test scope）：`ManualClock`、`InstanceFixtures` | [README](../weaver-testing/README.md) |

## 3. AP 数据面模块（`weaver-ap/`）

| 模块 | 目录 | 职责摘要 | 详细文档 |
|---|---|---|---|
| `weaver-ap` | `weaver-ap/` | AP 链路聚合模块（pom）与总体说明 | [README](../weaver-ap/README.md) |
| `weaver-ap-model` | `weaver-ap/weaver-ap-model/` | AP 领域模型：实例、健康 overlay、变更事件、anchor、会话、内部快照 | [README](../weaver-ap/weaver-ap-model/README.md) |
| `weaver-ap-core` | `weaver-ap/weaver-ap-core/` | AP 核心状态机：会话/注册/心跳/条件删除/日志/远端应用/epoch reset/健康翻转/快照 | [README](../weaver-ap/weaver-ap-core/README.md) |
| `weaver-ap-sync` | `weaver-ap/weaver-ap-sync/` | 跨节点同步：顺序校验、Gap 缓冲、快照对齐、摘要修复、慢 peer 丢弃 | [README](../weaver-ap/weaver-ap-sync/README.md) |
| `weaver-ap-membership` | `weaver-ap/weaver-ap-membership/` | 成员与纪元：SWIM 探测/怀疑/死亡/驱逐、成员合并、`EpochRegistry` | [README](../weaver-ap/weaver-ap-membership/README.md) |
| `weaver-ap-push` | `weaver-ap/weaver-ap-push/` | 客户端推送：视图投影、AP+CP 合并、Dirty 合并、订阅注册表、分发 | [README](../weaver-ap/weaver-ap-push/README.md) |
| `weaver-ap-bridge` | `weaver-ap/weaver-ap-bridge/` | AP/CP 只读桥接：服务键归一化与 CP 投影查找 | [README](../weaver-ap/weaver-ap-bridge/README.md) |

## 4. CP 控制面模块（`weaver-cp/`）

| 模块 | 目录 | 职责摘要 | 详细文档 |
|---|---|---|---|
| `weaver-cp` | `weaver-cp/` | CP 链路聚合模块（pom）与总体说明 | [README](../weaver-cp/README.md) |
| `weaver-cp-model` | `weaver-cp/weaver-cp-model/` | CP 领域模型：命令/载荷/持久实例/策略/ACL/配额/幂等记录/状态快照 | [README](../weaver-cp/weaver-cp-model/README.md) |
| `weaver-cp-view` | `weaver-cp/weaver-cp-view/` | CP 投影缓存：不可变视图、读一致性策略、摘要与 Watch | [README](../weaver-cp/weaver-cp-view/README.md) |
| `weaver-cp-raft` | `weaver-cp/weaver-cp-raft/` | CP Raft 节点：确定性状态机、幂等表与 GC、快照 v1/v2、文件日志存储 | [README](../weaver-cp/weaver-cp-raft/README.md) |
| `weaver-cp-service` | `weaver-cp/weaver-cp-service/` | CP 控制面应用服务：写/读/统一服务目录与 `CpControlService` 门面 | [README](../weaver-cp/weaver-cp-service/README.md) |

## 5. 服务端模块

| 模块 | 目录 | 职责摘要 | 详细文档 |
|---|---|---|---|
| `weaver-server-core` | `weaver-server-core/` | 运行时核心：`DiscoveryNodeServer` 组合根、集群/CP/调度/指标/管理端口适配 | [README](../weaver-server-core/README.md) |
| `weaver-server` | `weaver-server/` | 原生启动器：`WeaverServerMain`、`ServerArgs`、`ServerConfigFile` | [README](../weaver-server/README.md) |
| `weaver-server-spring` | `weaver-server-spring/` | Spring 集成公共模块：普通 Spring 配置、属性绑定、生命周期、兼容性校验 | [README](../weaver-server-spring/README.md) |
| `weaver-server-spring-boot-starter` | `weaver-server-spring-boot-starter/` | Boot 2 服务端自动装配（Java 8，`spring.factories`） | [README](../weaver-server-spring-boot-starter/README.md) |
| `weaver-server-spring-boot3-starter` | `weaver-server-spring-boot3-starter/` | Boot 3 服务端自动装配（Java 17，`AutoConfiguration.imports`） | [README](../weaver-server-spring-boot3-starter/README.md) |
| `weaver-server-grpc` | `weaver-server-grpc/` | gRPC 接入：`DiscoveryService`/`ClusterService` 实现、映射、会话帧、推送流、传输、策略守卫 | [README](../weaver-server-grpc/README.md) |
| `weaver-server-admin` | `weaver-server-admin/` | 管理 HTTP 薄适配层：鉴权/限流/审计/路由/健康探针/Prometheus/控制台页面 | [README](../weaver-server-admin/README.md) |
| `weaver-server-probe` | `weaver-server-probe/` | 主动健康探测：全局/服务级策略、rendezvous 指派、TCP/HTTP(S)/gRPC 探测、防抖退避 | [README](../weaver-server-probe/README.md) |
| `weaver-console` | `weaver-console/` | 管理控制台单页静态资源模块（由 `weaver-server-admin` 加载） | [README](../weaver-console/README.md) |

## 6. 客户端 SDK 模块

| 模块 | 目录 | 职责摘要 | 详细文档 |
|---|---|---|---|
| `weaver-sdk` | `weaver-sdk/` | 普通 Java（JDK 8+）SDK：会话/注册/订阅/快照校验/重连/磁盘快照 | [README](../weaver-sdk/README.md) |
| `weaver-sdk-spring` | `weaver-sdk-spring/` | 客户端 Spring 集成：`discovery.*` 绑定、`WeaverClientConfiguration`、生命周期 | [README](../weaver-sdk-spring/README.md) |
| `weaver-sdk-spring-boot-starter` | `weaver-sdk-spring-boot-starter/` | Boot 2 客户端自动装配 + 可选健康指示（Java 8） | [README](../weaver-sdk-spring-boot-starter/README.md) |
| `weaver-sdk-spring-boot3-starter` | `weaver-sdk-spring-boot3-starter/` | Boot 3 客户端自动装配 + 可选健康指示（Java 17，独立包名） | [README](../weaver-sdk-spring-boot3-starter/README.md) |
| `weaver-sdk-go` | `weaver-sdk-go/` | Go 1.23+ 客户端 SDK（独立 Go module）：会话/注册/心跳/订阅/快照校验/重连/Resume、Provider/Consumer 示例与真实服务端集成测试 | [README](../weaver-sdk-go/README.md) |

## 7. 演示工程

| 模块 | 目录 | 职责摘要 | 详细文档 |
|---|---|---|---|
| `weaver-demo` | `weaver-demo/` | Provider/Consumer 普通 Java SDK 示例、启动脚本、管理 HTTP 示例、3 节点 Docker Compose | [README](../weaver-demo/README.md) |
| `weaver-demo-spring-boot` | `weaver-demo-spring-boot/` | Spring Boot 2 同进程内嵌 Server + SDK 自动注册示例（Web 18080 / gRPC 19090 / Admin 19091） | [README](../weaver-demo-spring-boot/README.md) |

## 8. 模块依赖总览

```mermaid
flowchart TD
    PROTO["weaver-proto"]
    FC["weaver-foundation"]
    CM["weaver-common"]
    RT["weaver-runtime"]
    OB["weaver-observability"]
    APM["weaver-ap-model"]
    APC["weaver-ap-core"]
    APS["weaver-ap-sync"]
    APMEM["weaver-ap-membership"]
    APPUSH["weaver-ap-push"]
    APB["weaver-ap-bridge"]
    CPM["weaver-cp-model"]
    CPV["weaver-cp-view"]
    CPR["weaver-cp-raft"]
    CPS["weaver-cp-service"]
    GRPC["weaver-server-grpc"]
    ADMIN["weaver-server-admin"]
    PROBE["weaver-server-probe"]
    CORE["weaver-server-core"]
    SRV["weaver-server"]
    SSPRING["weaver-server-spring"]
    SB2["weaver-server-spring-boot-starter"]
    SB3["weaver-server-spring-boot3-starter"]
    SDK["weaver-sdk"]
    SDKS["weaver-sdk-spring"]
    SDB2["weaver-sdk-spring-boot-starter"]
    SDB3["weaver-sdk-spring-boot3-starter"]
    SDKGO["weaver-sdk-go"]

    FC --> APC
    FC --> APM
    CM --> APC
    APM --> APC
    APC --> APS
    APM --> APS
    APC --> APPUSH
    APM --> APPUSH
    APB --> APPUSH
    CM --> APMEM
    FC --> APMEM
    CPM --> CPV
    FC --> CPV
    CPV --> CPR
    CPR --> CPS
    PROTO --> GRPC
    APC --> GRPC
    APS --> GRPC
    APMEM --> GRPC
    APPUSH --> GRPC
    CPS --> GRPC
    GRPC --> PROBE
    GRPC --> CORE
    ADMIN --> CORE
    PROBE --> CORE
    APS --> CORE
    APMEM --> CORE
    APPUSH --> CORE
    CPS --> CORE
    CPR --> CORE
    CORE --> SRV
    CORE --> SSPRING
    SSPRING --> SB2
    SSPRING --> SB3
    PROTO --> SDK
    PROTO --> SDKGO
    FC --> SDK
    CM --> SDK
    SDK --> SDKS
    SDKS --> SDB2
    SDKS --> SDB3
```
