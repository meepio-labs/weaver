# weaver-server-spring-boot-starter · Boot 2 服务端自动装配

> 制品：`com.meepio.middleware:weaver-server-spring-boot-starter` ｜ 层：服务端启动形态（Spring Boot 2）｜ 相关文档：[整体架构设计](../docs/architecture-design.md) · [接入文档 §2.7](../docs/integration-guide.md) · [Boot 2 Demo](../weaver-demo-spring-boot/README.md)

## 1. 模块定位

让 Spring Boot 2.x 应用通过依赖引入即可内嵌 Discovery Node：读取 `weaver.server.*`，自动创建并随容器启停 `DiscoveryNodeServer`。基于 `weaver-server-spring` 的配置模型与生命周期实现，自动装配本身保持极薄；Java 8 字节码，不与 Boot 3 starter 混用。

## 2. 自动装配内容

- 注册文件：`src/main/resources/META-INF/spring.factories` 注册 `WeaverServerAutoConfiguration`；
- 包名：`com.meepio.middleware.weaver.server.spring.boot.autoconfigure`（与 Boot 3 独立包名，避免 FQCN 冲突）；
- Bean：
  - `WeaverServerProperties`：`@ConfigurationProperties(prefix="weaver.server")`，`@ConditionalOnMissingBean` 可覆盖；
  - `RegistryConfig`：默认 `RegistryConfig.defaults()`，`@ConditionalOnMissingBean` 可被业务 Bean 覆盖；
  - `DiscoveryNodeServer`：调用 `properties.toServerOptions(registryConfig, clock)`，未提供 `Clock` 时使用系统时钟；
  - `WeaverServerLifecycle`：绑定容器生命周期启停；
- 条件：`@ConditionalOnClass({DiscoveryNodeServer.class, ServerOptions.class})`、`@ConditionalOnProperty(prefix="weaver.server", name="enabled", havingValue="true", matchIfMissing=true)`；
- 版本守卫：创建 `DiscoveryNodeServer` 前调用 `WeaverServerCompatibility.validateSpringBootMajor(2)`，误用 Boot 3 运行时给出可读异常并提示替换 starter；
- 日志：不绑定日志实现；嵌入 Boot 应用时由 Boot logging 接管（不再依赖/排除原生 `weaver-server` 的 `slf4j-simple`）。

## 3. 配置项（`weaver.server.*`）

- `enabled`（默认 true）、`auto-startup`（默认 true）；
- `node-id`（必填）、`host`、`port`、`advertise-host`、`epoch`、`up-epoch`、`data-dir`、`seeds`；
- `cp.enabled` / `cp.data-dir` / `cp.group-id` / `cp.peer-id` / `cp.peers`；
- `admin.enabled` / `admin.host` / `admin.port` / `admin.tokens` / `admin.audit-file`。

## 4. 依赖关系

- 依赖 `weaver-server-spring`、`weaver-server-core`、`spring-boot-autoconfigure`（2.7.x）、`slf4j-api`；
- 测试依赖 `spring-boot-test`、JUnit、AssertJ、`slf4j-simple`（仅 test scope）。

## 5. 测试

- `WeaverServerAutoConfigurationTest`：自动装配启动/停止、`enabled=false` 退出、`auto-startup=false` 手工启停、缺失 `node-id` fail-fast、Boot 2 版本守卫、`spring.factories` 注册。
