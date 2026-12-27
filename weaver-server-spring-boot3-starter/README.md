# weaver-server-spring-boot3-starter · Boot 3 服务端自动装配

> 制品：`com.meepio.middleware:weaver-server-spring-boot3-starter` ｜ 层：服务端启动形态（Spring Boot 3）｜ 相关文档：[整体架构设计](../docs/architecture-design.md) · [接入文档 §2.7](../docs/integration-guide.md)

## 1. 模块定位

Spring Boot 3.x（JDK 17+）服务端自动装配，语义与 Boot 2 starter 等价：读取 `weaver.server.*`，创建并随容器启停 `DiscoveryNodeServer`。作为独立制品输出 Java 17 字节码，并使用独立包名避免与 Boot 2 starter 在同一 classpath 冲突；同一应用只能引入与自身 Boot 主版本匹配的一个 starter。

## 2. 与 Boot 2 starter 的差异

| 维度 | Boot 2 starter | Boot 3 starter（本模块） |
|---|---|---|
| 字节码目标 | Java 8 | Java 17（模块级 `maven.compiler.release=17`） |
| 自动配置注册 | `META-INF/spring.factories` | `META-INF/spring/org.springframework.boot.autoconfigure.AutoConfiguration.imports` |
| 包名 | `server.spring.boot.autoconfigure` | `server.spring.boot3.autoconfigure`（独立 FQCN） |
| Boot 依赖 | 2.7.x | 3.5.16 |
| SLF4J 版本 | 1.7.36（父 POM 管理） | 2.0.18（模块级 dependencyManagement 覆盖） |
| 启动守卫 | 校验 Boot 2 + JDK 8+ | 校验 Boot 3 + JDK 17+ |

## 3. 自动装配内容

- 注册 `WeaverServerAutoConfiguration`（独立包）：`@Configuration(proxyBeanMethods=false)`、`@ConditionalOnClass`、`@ConditionalOnProperty(prefix="weaver.server", name="enabled", matchIfMissing=true)`；
- Bean 与 Boot 2 一致：`WeaverServerProperties`、`RegistryConfig`（可覆盖）、`DiscoveryNodeServer`、`WeaverServerLifecycle`（`@ConditionalOnMissingBean`）；
- 启动前调用 `WeaverServerCompatibility.validateSpringBootMajor(3)`（含 JDK 17+ 检查）；
- 复用 `weaver-server-spring` 的配置绑定/lifecycle/兼容性校验与 `weaver-server-core` 运行时核心，不绑定日志实现。

## 4. 配置项

与 Boot 2 starter 完全一致：`weaver.server.enabled`、`auto-startup`、`node-id`、`host`、`port`、`advertise-host`、`epoch`、`up-epoch`、`data-dir`、`seeds`、`cp.*`、`admin.*`。

## 5. 依赖关系

- 依赖 `weaver-server-spring`、`weaver-server-core`、`spring-boot-autoconfigure` 3.x、`slf4j-api`（2.0.18）；
- 模块级 dependencyManagement 将 `slf4j-api`/`slf4j-simple` 覆盖为 2.0.18；
- 测试依赖 `spring-boot-test` 3.x、JUnit、AssertJ、`slf4j-simple`（仅 test scope）。

## 6. 测试

- `WeaverServerAutoConfigurationTest`：自动装配启停、禁用、`auto-startup=false`、缺失 `node-id` fail-fast、Boot 3 版本守卫、`AutoConfiguration.imports` 注册内容；另有字节码兼容性测试确认 target 17 与独立包名。
