# weaver-sdk-spring · 客户端 Spring 集成

> 制品：`com.meepio.middleware:weaver-sdk-spring` ｜ 层：客户端 Spring 适配（5.3.x / 6.x）｜ 相关文档：[整体架构设计](../docs/architecture-design.md) · [接入文档 §3](../docs/integration-guide.md)

## 1. 模块定位

SDK 的 Spring Framework 适配层：只做配置绑定、Bean 装配与生命周期绑定，不改变 SDK 核心语义。对 `spring-context` 仅使用 `provided` 依赖，不依赖 Spring Boot；仅使用 Spring 5.3 与 6.x 共有的稳定 API，同一份字节码可运行在 Spring 5 与 Spring 6 环境。

## 2. 包结构与核心类

| 包 | 核心类 | 职责 |
|---|---|---|
| `sdk.spring.config` | `DiscoveryProperties`、`RegistrationProperties` | 统一配置模型（前缀 `discovery`）：`enabled`、`autoStartup`、`endpoints`、`clientId`、`protocolVersion`、重连/重试延迟、`rpcTimeout`、`maxSnapshotChunks`、`localSnapshotDir`、`maxCacheBytes`、`maxServices`、`cacheTtl`、`allowStaleOnStartup`、`autoRegister`、`instances`；`toSdkOptions()` / `toAutoRegistrations()` 集中做语义校验 |
| `sdk.spring.config` | `WeaverClientConfiguration` | 普通 Spring 配置类：`@Configuration(proxyBeanMethods=false)` + `@Conditional(DiscoveryEnabledCondition.class)`；创建 `DiscoveryProperties`、`WeaverClient`（可注入自定义 `ChannelFactory`）、`WeaverClientLifecycle` |
| `sdk.spring.lifecycle` | `WeaverClientLifecycle` | `SmartLifecycle`：`start()` 先启动客户端，`autoRegister=true` 时注册 `instances` 并校验每条回执，失败则关闭客户端并抛异常；`stop()` 幂等关闭；`isAutoStartup()` 由 `discovery.autoStartup` 控制 |
| `sdk.spring.lifecycle` | `WeaverClientFactoryBean` | 传统 XML/注解接入：只构造并暴露 `WeaverClient`，不主动启动，生命周期由业务控制 |
| `sdk.spring.support` | `DiscoveryPropertyBinder` | 普通 Spring 绑定器：支持 kebab/camel 键、逗号分隔或 `endpoints[0]`、时长（毫秒/单位后缀/ISO-8601）、`instances[i].metadata.<key>` |
| `sdk.spring.support` | `DiscoveryEnabledCondition` | `discovery.enabled` 开关条件（未配置按启用，显式 false 退出装配） |
| `sdk.spring.support` | `WeaverCompatibility` | 启动期校验 JDK ≥ 8、Spring Framework 主版本 5/6、Boot 主版本（供 starter 使用）；版本不匹配抛 `IllegalStateException` 而非 `NoClassDefFoundError` |

## 3. 使用方式

```java
@Configuration
@Import(WeaverClientConfiguration.class)
public class AppConfig { }
```

```properties
discovery.endpoints=127.0.0.1:9090,127.0.0.1:9091
discovery.client-id=orders-service
discovery.auto-register=true
discovery.instances[0].namespace=default
discovery.instances[0].group=default
discovery.instances[0].cluster=default
discovery.instances[0].service-name=orders
discovery.instances[0].host=10.0.0.1
discovery.instances[0].port=8080
```

- 生命周期 phase 为 SDK 客户端默认 phase（服务端嵌入时 phase 更低，保证先启 Server 再启 Client）；
- 容器中存在 `ChannelFactory` Bean 时优先使用（测试/自定义 TLS 代理）。

## 4. 依赖关系

- 依赖 `weaver-sdk`、`spring-context`（provided）、`slf4j-api`；不依赖 Spring Boot。
- 被 `weaver-sdk-spring-boot-starter` 与 `weaver-sdk-spring-boot3-starter` 依赖；测试 scope 使用 `weaver-server-core` 提供 in-process 服务端。

## 5. 测试

- 覆盖配置模型校验、配置绑定器、普通 Spring 容器装配与启停/自动注册、FactoryBean、版本兼容校验与字节码兼容性。
