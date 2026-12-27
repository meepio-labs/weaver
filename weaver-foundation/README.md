# weaver-foundation · 纯技术原语

> 制品：`com.meepio.middleware:weaver-foundation` ｜ 层：基础能力层（服务端与 SDK 共用）｜ 相关文档：[整体架构设计](../docs/architecture-design.md) · [架构说明](../docs/architecture.md)

## 1. 模块定位

提供与 Weaver 业务域无关、可被服务端与 SDK 同时依赖的底层原语：可注入时钟、HLC（混合逻辑时钟）、视图版本、确定性序列化、不可变持久化 Map。该模块**不依赖任何 Weaver 业务模块**，以保证 SDK 可以安全复用。

## 2. 包结构与核心类

| 包 | 核心类 | 职责 |
|---|---|---|
| `foundation.time` | `Clock`、`SystemClock`、`TickSource` | 可注入时钟抽象；业务代码不直接调用系统时间，测试可用 `ManualClock` 驱动；`TickSource` 用于周期任务计时 |
| `foundation.hlc` | `Hlc`、`HlcClock` | HLC 生成与比较：物理时间 + 逻辑计数，保证本节点单调；用于实例事件版本、健康 overlay 冲突裁决与跨源 LWW 比较 |
| `foundation.version` | `ViewVersion` | 客户端服务视图版本二元组 `(apRev, cpRev)` 的不可变值与比较逻辑，用于过滤旧推送/旧快照与判断视图新鲜度 |
| `foundation.serialize` | `StableSerializer` | 稳定字节序列化/摘要辅助：字段顺序确定、跨节点一致，服务于幂等请求哈希与确定性状态机编码 |
| `foundation.collection` | `PersistentMap` | 不可变持久化 Map（结构共享）：写路径生成新版本、读路径 O(1) 获取不可变快照引用，支撑 AP 分片 COW 快照语义 |

## 3. 关键语义与约束

- **可注入时间**：所有与时间相关的逻辑通过 `Clock` 读取，避免真实墙钟导致单测抖动，并支持 HLC 时钟回拨保护；
- **HLC 单调性**：`HlcClock` 在物理时间回拨时保持逻辑计数递增，满足 LWW 与事件版本比较要求；时钟偏移只用于告警/审计，不改变裁决规则；
- **视图版本**：`ViewVersion` 为不可变值对象，支持相等比较与新旧判断，禁止在推送链路中用可变对象替代；
- **持久化 Map**：AP 服务状态使用 `PersistentMap` 实现快照 O(1) 捕获，分片线程内**禁止**全量复制实例表；
- **零业务依赖**：不得引入 `weaver-ap-*`、`weaver-cp-*`、`weaver-common` 等业务模块，避免 SDK 依赖膨胀与循环依赖。

## 4. 依赖关系

- 编译期仅依赖 `protobuf-java`（用于确定性字节编码辅助）；`weaver-proto` 仅作为 test scope 依赖。
- 被 `weaver-common` 之外的所有服务端/客户端模块间接或直接使用；SDK 依赖本模块不引入服务端运行时负担。

## 5. 测试

- 单测覆盖 HLC 物理回拨/逻辑递增/比较、`ViewVersion` 比较、`PersistentMap` 结构共享与快照隔离、时钟注入行为。
- 测试时钟实现位于 `weaver-testing`（`ManualClock`），生产代码不得依赖测试模块。
