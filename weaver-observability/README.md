# weaver-observability · 服务端可观测性

> 制品：`com.meepio.middleware:weaver-observability` ｜ 层：服务端可观测性 ｜ 相关文档：[整体架构设计](../docs/architecture-design.md) · [可观测性](../docs/architecture.md#11-可观测性)

## 1. 模块定位

提供服务端进程内指标与 Trace 上下文原语：Counter（累计计数）、Gauge（瞬时值）、`MetricsRegistry`（命名空间隔离）、`MetricNames`（域指标名常量）与 `TraceContext`。不绑定任何外部监控系统，由管理 HTTP 的 `/metrics` 与 `/metrics/prometheus` 暴露。

## 2. 包结构与核心类

| 包 | 核心类 | 职责 |
|---|---|---|
| `observability.metric` | `Counter` | 单调递增计数（无锁/低开销），用于事件发生次数、错误、丢弃、重试等 |
| `observability.metric` | `Gauge` | 瞬时值读取/采样，用于队列深度、成员数、服务数等 |
| `observability.metric` | `MetricsRegistry` | 指标注册与命名空间隔离（counter/gauge 分开）；提供按名称读取快照 |
| `observability.metric` | `MetricNames` | 全量指标名常量与口径约定（AP/同步/推送/SWIM/CP/探测/节点指标） |
| `observability.trace` | `TraceContext` | 轻量 Trace 标识上下文（requestId/traceId 透传），不引入 OpenTelemetry 依赖 |

## 3. 指标口径与约束

- **计数由组件直接递增**：AP 远端应用/收敛延迟/日志截断/墓碑 GC、推送（快照投递/延迟/needSnapshot）、SWIM（SUSPECT/DEAD/恢复/反驳）、同步（摘要校验/不一致/Gap/快照对齐/重试/慢 peer 丢弃）、CP、探测组件直接写入共享 `MetricsRegistry`；
- **Gauge 按需采样**：节点级 Gauge（服务数、会话数、订阅数、成员数、Gap/待补拉深度等）由 `weaver-server-core` 的 `NodeMetricsCollector` 在管理面读取指标快照前刷新，不额外起后台线程，不阻塞数据面；
- **正常 SLO 与降级路径分开**：`MASS_CHURN` 合并、快照降级拉取单独统计，不共用正常推送 SLO 口径；
- **指标命名稳定**：全部指标名集中定义在 `MetricNames`，禁止散落字符串；延迟类指标当前以毫秒累计 Counter 呈现，P99 直方图由后续监控链路补齐；
- **不依赖外部 SDK**：本模块只提供进程内原语，外部 Prometheus 抓取在管理 HTTP 层完成。

## 4. 依赖关系

- 无内部依赖（仅测试依赖）。
- 被 `weaver-ap-core`、`weaver-ap-sync`、`weaver-ap-push`、`weaver-cp-raft`、`weaver-server-probe`、`weaver-server-core`、`weaver-server-grpc` 等服务端模块使用；SDK 不依赖。

## 5. 测试

- 单测覆盖 Counter/Gauge 并发递增、命名空间隔离、指标名唯一性与快照读取。
