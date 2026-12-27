# Weaver · 经纬（Meepio 自研注册中心）

Weaver 是一个 **AP / CP 分离** 的服务注册与发现中心：

- **AP 数据面（可用性优先）**：临时实例、会话/心跳、健康 overlay、SWIM 成员管理、`(epoch, seq)` 跨节点同步、Gap/快照对齐、客户端订阅推送；
- **CP 控制面（一致性优先）**：基于 JRaft 的持久实例、服务策略、命名空间、ACL、配额、服务级探测策略；健康状态**永不进入 CP/Raft**；
- **运维管理后台**：`weaver-server-admin` 管理 HTTP 薄适配层（鉴权/角色/限流/审计/健康探针/Prometheus）+ 内置单页控制台 `weaver-console`；
- **客户端 SDK**：`weaver-sdk`（JDK 8+）、`weaver-sdk-spring`、Boot 2 / Boot 3 starter、`weaver-sdk-go`（Go 1.23+）；
- **服务端启动形态**：原生 `weaver-server`、普通 Spring `weaver-server-spring`、Boot 2 / Boot 3 starter，统一复用 `weaver-server-core`。

## 文档导航

| 文档 | 内容 |
|---|---|
| [docs/README.md](docs/README.md) | 文档总索引与当前实现状态 |
| [docs/architecture-design.md](docs/architecture-design.md) | **整体架构设计文档（含 15 张 Mermaid 架构/流程图）** |
| [docs/architecture.md](docs/architecture.md) | 工程架构与包结构、状态机/同步/推送细节、配置、实现状态矩阵 |
| [docs/flowcharts.md](docs/flowcharts.md) | 26 张详细流程/时序/状态图 |
| [docs/modules.md](docs/modules.md) | 全部模块详细文档索引（每模块独立 README） |
| [docs/integration-guide.md](docs/integration-guide.md) | 接入文档：部署、启动参数、SDK、管理 HTTP API、错误码、验收清单 |
| [docs/compatibility-guide.md](docs/compatibility-guide.md) | 协议/状态/快照演进规范与 PR 检查清单 |
| [docs/backlog.md](docs/backlog.md) | 后续待办（地址发现等） |
| [registry-design.md](registry-design.md) | v1.2 冻结设计基线（协议语义、裁决、SLA 权威来源） |

## 模块速览

- 基础：`weaver-proto`、`weaver-foundation`、`weaver-common`、`weaver-runtime`、`weaver-observability`、`weaver-testing`
- AP：`weaver-ap-model`、`weaver-ap-core`、`weaver-ap-sync`、`weaver-ap-membership`、`weaver-ap-push`、`weaver-ap-bridge`
- CP：`weaver-cp-model`、`weaver-cp-view`、`weaver-cp-raft`、`weaver-cp-service`
- 服务端：`weaver-server-core`、`weaver-server`、`weaver-server-spring`、`weaver-server-spring-boot-starter`、`weaver-server-spring-boot3-starter`、`weaver-server-grpc`、`weaver-server-admin`、`weaver-server-probe`、`weaver-console`
- SDK：`weaver-sdk`、`weaver-sdk-spring`、`weaver-sdk-spring-boot-starter`、`weaver-sdk-spring-boot3-starter`、`weaver-sdk-go`
- 演示：`weaver-demo`、`weaver-demo-spring-boot`

详细模块说明与依赖图见 [docs/modules.md](docs/modules.md)。

## 快速开始

```bash
# 全量构建与测试（离线模式）
mvn -o clean test

# 一键演示：启动单节点 Server + Provider 注册 + Consumer 订阅
bash weaver-demo/bin/run-all-demo.sh
```

IDEA 共享运行配置位于 `.run/`：

- `WeaverServerDemo`：原生启动 `WeaverServerMain`（读取 `weaver-demo/config/weaver-server-demo.properties`）；
- `DemoProvider` / `DemoConsumer`：普通 Java SDK 示例；
- `WeaverSpringBootDemo`：Spring Boot 2 同进程内嵌 Server + SDK 自动注册（Web 18080 / gRPC 19090 / Admin 19091）。

Go SDK 示例（需 Go 1.23+，先启动本地 Weaver Server）：

```bash
cd weaver-sdk-go
go run ./examples/provider --endpoint 127.0.0.1:9090 --service demo-go-orders --duration 30s
go run ./examples/consumer --endpoint 127.0.0.1:9090 --service demo-go-orders --duration 30s
```

## 构建约束

- 核心模块、原生服务端、SDK、Spring 集成与 Boot 2 starter 为 Java 8 字节码；`weaver-server-spring-boot3-starter` 与 `weaver-sdk-spring-boot3-starter` 为独立 target 17 制品；
- `weaver-sdk-go` 为独立 Go module（`github.com/meepio-labs/weaver/weaver-sdk-go`，Go 1.23+），不参与 Maven 构建；
- 基础包名统一为 `com.meepio.middleware.weaver`，**任何包名禁止包含 `jd`**；
- 编码规范：精细化模块划分、包按职责划分；类/字段/方法/核心局部逻辑与流程必须有详细中文注释；
- 架构红线：健康不进 Raft/CP、四类快照隔离、epoch 不可回退、SWIM `SUSPECT` 不驱逐、条件删除防旧墓碑覆盖、DELTA 默认关闭且失败回退完整快照。详见 [docs/architecture-design.md](docs/architecture-design.md)。
