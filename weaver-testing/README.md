# weaver-testing · 测试支撑

> 制品：`com.meepio.middleware:weaver-testing` ｜ 层：测试基础设施（仅 test scope）｜ 相关文档：[整体架构设计](../docs/architecture-design.md) · [架构说明](../docs/architecture.md)

## 1. 模块定位

为各模块单测/集成测试提供共享夹具与可控时钟，避免复制粘贴测试辅助代码。**仅用于 test scope**，不进入任何生产运行时制品。

## 2. 包结构与核心类

| 包 | 核心类 | 职责 |
|---|---|---|
| `testing.clock` | `ManualClock` | 手动推进的 `Clock` 实现：测试中精确控制时间，验证宽限期/TTL/HLC/epoch 等时间相关逻辑 |
| `testing.fixture` | `InstanceFixtures` | 实例注册/键/记录的构造辅助，简化 AP/CP 测试数据准备 |

## 3. 使用方式

- 测试模块在 `pom.xml` 中以 `<scope>test</scope>` 引入本模块；
- 用 `ManualClock` 注入 `ApEngine` / `NodeEpochBootstrap` / 调度逻辑，避免 `sleep` 等待；
- 本模块只依赖 `weaver-ap-model` 与 `weaver-foundation`，不依赖 Spring/gRPC 运行时，保持轻量。

## 4. 依赖关系

- 依赖 `weaver-ap-model`、`weaver-foundation`。
- 被 `weaver-server-core`、`weaver-ap-*`、`weaver-cp-*`、`weaver-sdk`、`weaver-sdk-spring` 等模块的测试使用。

## 5. 约束

- 不得将本模块作为 compile/runtime 依赖引入；
- 测试夹具不得包含生产逻辑或对生产类的反向依赖。
