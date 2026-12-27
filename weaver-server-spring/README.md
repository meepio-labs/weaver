# weaver-server-spring · 服务端 Spring 集成

> 制品：`com.meepio.middleware:weaver-server-spring` ｜ 层：服务端启动形态（普通 Spring / Boot 共用）｜ 相关文档：[整体架构设计](../docs/architecture-design.md) · [接入文档 §2.7](../docs/integration-guide.md)

## 1. 模块定位

Discovery Node 的 Spring 集成公共模块：提供普通 Spring 的 `@Import` 配置类与配置绑定器，以及 Boot 2/3 starter 共用的属性模型、生命周期绑定和版本兼容性校验。源码兼容 Spring Framework 5.3 / 6.x 与 Java 8；对 `spring-context` 仅使用 `provided` 依赖。

## 2. 包结构与核心类

| 包 | 核心类 | 职责 |
|---|---|---|
| `server.spring.config` | `WeaverServerConfiguration` | 普通 Spring 配置类：`@Configuration(proxyBeanMethods=false)` + `@Conditional(ServerEnabledCondition.class)`；创建 `WeaverServerProperties`、`DiscoveryNodeServer`（可注入 `RegistryConfig`/`Clock`，缺省用默认值/系统时钟）、`WeaverServerLifecycle` |
| `server.spring.config` | `WeaverServerProperties` | `weaver.server.*` 配置模型：`enabled`、`auto-startup`、`node-id`（必填）、`host`、`port`、`advertise-host`、`epoch`、`up-epoch`、`data-dir`、`seeds`、`cp.*`、`admin.*`；`toServerOptions(RegistryConfig, Clock)` 复用 `ServerOptions.Builder` 与 `NodeEpochBootstrap.resolve` |
| `server.spring.lifecycle` | `WeaverServerLifecycle` | `SmartLifecycle` 启停绑定：phase 为 `DEFAULT_PHASE - 1000`（低于 SDK 客户端，保证先绑端口再建客户端会话）；`auto-startup=false` 保持停止供手工启停；start/stop 幂等；启动失败保持停止并抛出 |
| `server.spring.support` | `ServerPropertyBinder` | 普通 Spring 配置绑定器：从 `Environment` 绑定 `weaver.server.*`，支持 kebab-case/camelCase、逗号分隔与 `seeds[0]` 索引列表，不依赖 Spring Boot 绑定器 |
| `server.spring.support` | `ServerEnabledCondition` | `weaver.server.enabled` 开关条件（未配置按启用，显式 false 退出装配） |
| `server.spring.support` | `WeaverServerCompatibility` | 运行环境探测与启动期校验：JDK 主版本、通过反射探测 Boot 版本、Boot 2/3 starter 主版本守卫；不依赖 Boot 编译期 API |

## 3. 普通 Spring 使用方式

```java
@Configuration
@Import(WeaverServerConfiguration.class)
public class AppConfig { }
```

配置键示例（`Environment` / properties）：

```properties
weaver.server.node-id=spring-node-1
weaver.server.host=127.0.0.1
weaver.server.port=9090
weaver.server.cp.enabled=false
weaver.server.admin.enabled=false
```

- 容器中存在自定义 `RegistryConfig` Bean 时优先使用，否则 `RegistryConfig.defaults()`；
- 存在 `Clock` Bean 时优先使用，否则 `SystemClock.INSTANCE`；
- 服务端生命周期 phase 低于 SDK 客户端，同一 Spring 容器可同时内嵌 Server 与 SDK 自动注册业务客户端。

## 4. 依赖关系

- 依赖 `weaver-server-core`、`weaver-common`、`spring-context`（provided）、`slf4j-api`。
- 被 `weaver-server-spring-boot-starter` 与 `weaver-server-spring-boot3-starter` 复用；Boot starter 只负责自动装配，不重复实现配置/生命周期。

## 5. 测试

- `WeaverServerPropertiesTest`：默认/全字段映射与缺失必填项 fail-fast；
- `ServerPropertyBinderTest`：空环境、全字段、索引列表/驼峰别名、非法值、自定义前缀；
- `WeaverServerConfigurationTest`：真实 `AnnotationConfigApplicationContext` 启停、enabled 开关、auto-startup=false、缺失 node-id fail-fast。
