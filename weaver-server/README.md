# weaver-server · 原生启动器

> 制品：`com.meepio.middleware:weaver-server` ｜ 层：启动入口（原生进程）｜ 相关文档：[整体架构设计](../docs/architecture-design.md) · [接入文档 §2.3](../docs/integration-guide.md)

## 1. 模块定位

`WeaverServerMain` 原生进程入口的薄启动器：只负责命令行/配置文件解析、epoch 初始化、创建 `DiscoveryNodeServer`（来自 `weaver-server-core`）、注册 JVM shutdown hook 并阻塞到进程退出。运行时装配逻辑全部在 `weaver-server-core`，与普通 Spring / Spring Boot 形态完全共享。

## 2. 包结构与核心类

| 类 | 职责 |
|---|---|
| `server.WeaverServerMain` | 进程主入口：`ServerArgs.parse` → `NodeEpochBootstrap.resolve` → `new DiscoveryNodeServer(options)` → shutdown hook → `start()` → `awaitTermination()`；参数非法/epoch 初始化失败以退出码 2 结束并打印用法/原因；启动失败退出码 1 |
| `server.bootstrap.ServerArgs` | 命令行 `--key value` 解析：`--config`（先加载配置文件）→ 命令行覆盖；支持 `--node-id`（必填）、`--host`、`--port`、`--epoch`、`--data-dir`、`--advertise-host`、`--up-epoch`、可重复 `--seed`、`--cp*`、`--admin-*` |
| `server.bootstrap.ServerConfigFile` | `--config` UTF-8 Properties 加载：校验未知键/非法值；支持服务参数 `weaver.*` 与集中配置覆盖 `weaver.registry.<字段名>`（反射调用 `RegistryConfig.Builder` 并做类型/值域校验） |

## 3. 启动与退出

```bash
java -cp <完整 classpath> com.meepio.middleware.weaver.server.WeaverServerMain \
  --config weaver-demo/config/weaver-server-demo.properties \
  --node-id node-a --host 0.0.0.0 --port 9090
```

- 配置优先级：命令行显式参数 > `--config` 配置文件 > `RegistryConfig` 默认值；
- 配置 `--data-dir` 时启动阶段解析/推进 `<dataDir>/epoch.state`：自动单调递增、显式回退拒绝（`EPOCH_ROLLBACK`）、数据目录与 `nodeId` 强绑定；
- 退出流程：SIGTERM / JVM shutdown hook 调用 `DiscoveryNodeServer.stop()`，先优雅关闭接入再停止后台调度与 CP；
- 本模块 runtime 引入 `slf4j-simple`；嵌入 Spring/Boot 应用时使用 `weaver-server-core`，不会带入该日志绑定。

## 4. 依赖关系

- 依赖 `weaver-server-core`、`weaver-common`、`slf4j-api`；runtime 依赖 `slf4j-simple`；测试依赖 JUnit/AssertJ。
- 可执行/脚本：`weaver-demo/bin/run-server.sh` 通过 Maven 生成包含 `weaver-server-core` 与全部传递依赖的 classpath 后调用本入口。

## 5. 测试

- `ServerArgsTest` 覆盖全部命令行参数、默认值、重复 `--seed`/`--cp-peer`/`--admin-token` 与非法参数；
- `ServerConfigFileTest` 覆盖 Properties 加载、未知键/类型错误、`weaver.registry.*` 覆盖与优先级。
