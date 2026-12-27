# weaver-sdk-spring-boot3-starter · Boot 3 SDK 自动装配

> 制品：`com.meepio.middleware:weaver-sdk-spring-boot3-starter` ｜ 层：客户端 Spring Boot 3 接入（Java 17+）｜ 相关文档：[整体架构设计](../docs/architecture-design.md) · [接入文档 §3](../docs/integration-guide.md)

## 1. 模块定位

Spring Boot 3.x（JDK 17+）应用的 SDK 自动装配，语义与 Boot 2 starter 等价。独立制品输出 Java 17 字节码，使用独立包名 `com.meepio.middleware.weaver.sdk.spring.boot3.autoconfigure`，避免与 Boot 2 starter 产生 FQCN 冲突。

## 2. 与 Boot 2 starter 的差异

| 维度 | Boot 2 starter | Boot 3 starter（本模块） |
|---|---|---|
| 字节码目标 | Java 8 | Java 17（模块级 `maven.compiler.release=17`） |
| 自动配置注册 | `META-INF/spring.factories` | `META-INF/spring/org.springframework.boot.autoconfigure.AutoConfiguration.imports` |
| 包名 | `sdk.spring.boot.autoconfigure` | `sdk.spring.boot3.autoconfigure` |
| Boot 依赖 | 2.7.x | 3.5.16 |
| SLF4J | 1.7.36 | 2.0.18（模块级覆盖） |
| 启动守卫 | 校验 Boot 2 | 校验 Boot 3 且 JDK 17+ |

## 3. 自动装配内容

- 注册 `WeaverDiscoveryAutoConfiguration`：读取 `discovery.*`，创建 `DiscoveryProperties`、`WeaverClient`、`WeaverClientLifecycle`（均支持 `@ConditionalOnMissingBean` 覆盖）；
- 可选 `WeaverDiscoveryHealthIndicator`（仅在 Actuator `HealthIndicator` 存在时装配）；
- 支持 `discovery.enabled=false` 退出与 `discovery.auto-startup=false` 手工启停；
- 复用 `weaver-sdk-spring` 的配置模型/绑定/生命周期/兼容性校验。

## 4. 依赖关系

- 依赖 `weaver-sdk-spring`、`weaver-sdk`、`spring-boot-autoconfigure` 3.x、`slf4j-api` 2.0.18；`spring-boot-actuator` 为 optional；
- 测试 scope 使用 `weaver-server-core`、`weaver-testing`、`grpc-inprocess` 与 `spring-boot-test` 3.x。

## 5. 测试

- `WeaverDiscoveryAutoConfigurationTest`：自动装配、禁用、手工启停、缺失 endpoints fail-fast、健康指示、`AutoConfiguration.imports` 注册；`Boot3BytecodeCompatibilityTest` 校验 target 17 与独立包名。
