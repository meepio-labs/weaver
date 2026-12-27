# weaver-ap-push · 客户端视图投影与推送分发

> 制品：`com.meepio.middleware:weaver-ap-push` ｜ 父模块：`weaver-ap` ｜ 相关文档：[AP 总览](../README.md) · [整体架构设计](../../docs/architecture-design.md) · [流程图集](../../docs/flowcharts.md)

## 1. 模块定位

把 AP 状态（以及可选 CP 投影）投影为客户端可读视图，并按服务做变更合并、订阅管理与扇出分发。模块负责**视图与状态机之间的边界**：内部元数据（anchor、墓碑、健康 overlay 原始记录、同步信息）在此被过滤，只输出业务可见实例与策略。

## 2. 包结构与核心类

| 包 | 核心类 | 职责 |
|---|---|---|
| `ap.push.view` | `ClientSnapshotAssembler`、`ClientServiceSnapshot`、`ClientInstanceView`、`ClientServicePolicy` | 客户端快照组装：过滤墓碑与内部同步元数据；按健康 overlay 给出实例对外视图；接入 CP 投影后执行 AP+CP 合并（按 `host:port` 合并，同端点 CP 元数据优先且 `durability=PERSISTENT`/`ephemeralAlive=true`，仅 CP 实例 `ephemeralAlive=false`，填充服务策略）；计算 `viewDigest` |
| `ap.push.coalesce` | `DirtyCoalescer`、`DirtyEntry` | 按服务标脏并合并：默认 200ms 合并窗口，把窗口内多次变更折叠为一次快照推送（发版风暴基础能力） |
| `ap.push.subscription` | `SubscriptionRegistry`、`PushSubscriber` | 按服务维护订阅者集合（读多写少）；记录每个订阅者最后投递版本，过滤无变化推送 |
| `ap.push.dispatch` | `PushDispatcher` | 监听 AP 本地/远端变更与 CP 投影变更；仅当 `apRev`/`cpRev` 实际变化才标脏；窗口到期后逐服务装配完整快照并扇出；单个订阅者异常不影响其他订阅者 |

## 3. 推送流程

1. `ApEngine` 状态变化（注册/注销/健康翻转/远端应用/epoch reset）触发 `ServiceChangeListener`；
2. `PushDispatcher` 判断版本是否推进，标脏到 `DirtyCoalescer`（合并窗口）；
3. 周期/手动 `flushDue()`：对到期服务调用 `ClientSnapshotAssembler` 组装 `ClientServiceSnapshot`（含 AP+CP 合并视图与策略）；
4. `SubscriptionRegistry` 取出该服务订阅者，跳过已是最新版本的订阅者，逐个投递（由 gRPC 层的 `PushStreamSession` 负责有界队列与单流串行发送）；
5. 订阅者队列溢出不阻塞分发线程：由流层清空积压并发送 `need_snapshot=true` 通知帧，客户端再通过 `FetchServiceSnapshot` 拉取完整快照；
6. 首帧始终为完整快照：`DiscoveryServiceImpl.subscribe` 先注册订阅者再抓取基线，避免抓取期间更新丢失。

## 4. 关键约束

- **快照类型隔离**：`ClientServiceSnapshot` 与 `InternalApSnapshot` 类型完全分离，禁止跨类型复用；
- **不阻塞 AP 写线程**：分发与装配不能阻塞状态机分片线程，队列均有界；
- **AP+CP 合并口径**：健康始终由 AP overlay 收敛；CP 策略/持久实例元数据优先；CP 变更仅对受影响且有订阅者的服务标脏，不单独推送 CP 数据流；
- **DELTA 默认关闭**：`RegistryConfig.disableDeltaPush` 默认 `true`；当前推送以完整快照为强制基线，DELTA 为后续灰度能力；
- **有界与降级**：快照分片、推送队列大小均由配置控制；异常路径不丢正确性（用 `need_snapshot` 兜底）。

## 5. 依赖关系

- 依赖 `weaver-ap-core`、`weaver-ap-model`、`weaver-ap-bridge`、`weaver-cp-model`、`weaver-cp-view`、`weaver-common`、`weaver-foundation`、`weaver-observability`（仅只读 CP 投影，不反向依赖）。
- 由 `weaver-server-grpc` 与 `weaver-server-core` 装配。

## 6. 测试

- 单测覆盖视图组装/过滤、AP+CP 合并、dirty 合并窗口、订阅过滤、异常隔离与 no-change 推送抑制。
