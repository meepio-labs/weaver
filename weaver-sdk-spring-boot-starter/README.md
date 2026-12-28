# weaver-sdk-spring-boot-starter · Boot 2 SDK 自动装配

> 制品：`com.meepio.middleware:weaver-sdk-spring-boot-starter` ｜ 层：客户端 Spring Boot 2 接入（Java 8）｜ 相关文档：[整体架构设计](../docs/architecture-design.md) · [接入文档 §3](../docs/integration-guide.md)

## 1. 模块定位

Spring Boot 2.x 应用的 SDK 自动装配：读取 `discovery.*`，创建并绑定 `WeaverClient` 生命周期，可选提供 Actuator 健康指示。Java 8 字节码；与 Boot 3 starter 独立包名、独立制品，同一应用只能引入匹配自身 Boot 主版本的一个 starter。

## 2. 自动装配内容

- 注册文件：`src/main/resources/META-INF/spring.factories` 注册 `WeaverDiscoveryAutoConfiguration`；
- 包名：`com.meepio.middleware.weaver.sdk.spring.boot.autoconfigure`；
- Bean：
  - `DiscoveryProperties`（`@ConfigurationProperties(prefix="discovery")`，`@ConditionalOnMissingBean` 可覆盖）；
  - `WeaverClient`（可注入自定义 `ChannelFactory`；`@ConditionalOnMissingBean`）；
  - `WeaverClientLifecycle`（`SmartLifecycle` 自动启停与自动注册；`@ConditionalOnMissingBean`）；
  - 可选 `WeaverDiscoveryHealthIndicator`（`@ConditionalOnClass(HealthIndicator.class)` 隔离，业务未引入 Actuator 自动跳过）：`client.isReady()` 为 true 报 `UP` 并携带 `ready`/`sessionId`/`lifecycleRunning`，否则 `DOWN`；
- 开关：`discovery.enabled` 未配置或 true 时装配，显式 false 完全退出；
- 版本守卫：启动时校验 Boot 主版本 = 2，误用 Boot 3 运行时提示替换 `weaver-sdk-spring-boot3-starter`。

## 3. 配置项（`discovery.*`）

- 通用：`enabled`、`auto-startup`、`endpoints`（必填）、`client-id`、`protocol-version`、`rpc-timeout`、重连/重试延迟、`max-snapshot-chunks`、`local-snapshot-dir`、`max-cache-bytes`、`max-services`、`cache-ttl`、`allow-stale-on-startup`；
- 自动注册：`auto-register`、`instances[i].namespace/group/service-name/host/port/cluster（实例属性）/protocol/zone/region/version/metadata.*`。

## 4. 依赖关系

- 依赖 `weaver-sdk-spring`、`spring-boot-autoconfigure` 2.7.x、`slf4j-api`；`spring-boot-actuator` 为 optional（仅健康指示使用）；
- 测试 scope 使用 `weaver-server-core`、`weaver-testing`、`grpc-inprocess` 与 `spring-boot-test`。

## 5. 测试

- `WeaverDiscoveryAutoConfigurationTest`：自动装配创建/启动/关闭客户端、`enabled=false` 退出、`auto-startup=false` 手工启停、缺失 endpoints fail-fast、健康指示、`spring.factories` 注册；`Boot2BytecodeCompatibilityTest` 校验字节码与包名隔离。
