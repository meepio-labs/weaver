# Weaver · Demo 演示工程

本模块提供一套**可直接运行**的 Weaver 演示：服务端启动、服务提供方注册、服务消费方订阅、管理 HTTP API 操作，以及可选 3 节点 Docker Compose。

> 演示目的为展示核心链路与接入方式，不是生产部署模板；管理面 token 与明文监听仅用于本地演示，生产部署请参考 `docs/integration-guide.md` 的安全建议（网络隔离、TLS/认证、持久盘与备份、真实故障演练）。

## 1. 目录说明

| 路径 | 说明 |
|---|---|
| `src/main/java/.../demo/DemoProviderMain.java` | 服务提供方示例：OpenSession → 批量注册 → SDK 心跳续租 → Ctrl+C/定时注销并关闭 |
| `src/main/java/.../demo/DemoConsumerMain.java` | 服务消费方示例：订阅服务视图、实时打印变更、主动拉取一次完整快照、可选磁盘缓存 |
| `src/main/java/.../demo/DemoSupport.java` | 参数解析、SDK 选项构造、proto 键构造与打印工具 |
| `config/weaver-server-demo.properties` | 单节点 Demo 服务端配置（epoch 持久化 + 单节点 CP + 管理 HTTP） |
| `bin/run-server.sh` | 启动 Demo 服务端 |
| `bin/run-provider.sh` | 启动 Provider 示例 |
| `bin/run-consumer.sh` | 启动 Consumer 示例 |
| `bin/run-all-demo.sh` | 一键演示：启动服务端 → 等待就绪 → Provider 注册 → Consumer 订阅 → 清理进程 |
| `bin/admin-demo.sh` | 管理 HTTP API 的 curl 演示（需先启动服务端） |
| `http/admin-demo.http` | 管理 HTTP API 请求示例（IntelliJ HTTP Client / VS Code REST Client） |
| `docker-compose.yml` + `Dockerfile` | 可选：3 节点 AP+CP Demo Cluster（需要 Docker 与可访问基础镜像/Maven 依赖） |

## 2. 前置条件

- JDK 8+（Boot 3 starter 构建 target 为 17，但 Demo 只使用 JDK 8 兼容模块）；
- Maven 3.6+，且本机 `~/.m2` 已有依赖（脚本使用 `mvn -o` 离线模式）；
- `curl`（`run-all-demo.sh` 与 `admin-demo.sh` 使用）。

## 3. 一键运行

在仓库根目录执行：

```bash
bash weaver-demo/bin/run-all-demo.sh
```

脚本会：顺序预构建 → 后台启动单节点服务端（gRPC `127.0.0.1:9090`、管理 HTTP `127.0.0.1:9091`）→ 等待 `/readyz` 就绪 → 后台启动 Provider 注册 `default/demo-orders/default`（2 秒后启动 Consumer）→ Consumer 订阅并打印实时视图 8 秒 → 退出时清理后台进程。日志位于 `weaver-demo/work/logs/`。

请确保 `9090`、`9091`、`19092` 端口未被占用。Demo 运行数据位于 `weaver-demo/work/`（含 `epoch.state`、CP Raft 数据、审计 JSONL）；需要重置时先停止服务端再删除该目录。

## 4. 分步运行

### 4.1 启动服务端

```bash
bash weaver-demo/bin/run-server.sh
```

默认读取 `config/weaver-server-demo.properties`：

- gRPC：`0.0.0.0:9090`（对外通告 `127.0.0.1`）；
- 节点数据目录：`weaver-demo/work/node-1`（epoch 水位）；
- CP：单节点模式，数据目录 `weaver-demo/work/node-1-cp`，Raft 地址 `127.0.0.1:19092`；
- 管理 HTTP：`127.0.0.1:9091`，演示 token：`demo-viewer-token` / `demo-ops-token` / `demo-admin-token`；
- 主动健康探测：默认关闭（Demo 不启动真实 HTTP 服务，避免假端口被置为 `UNHEALTHY`）。

额外参数会覆盖配置文件，例如指定其它 gRPC 端口：

```bash
bash weaver-demo/bin/run-server.sh --port 19090
```

### 4.2 启动服务提供方

```bash
bash weaver-demo/bin/run-provider.sh --instances 2 --duration-seconds 30
```

可用参数：`--endpoint`、`--namespace`、`--service`、`--cluster`、`--host`、`--port`（起始端口）、`--instances`、`--duration-seconds`、`--client-id`，`--help` 查看完整说明。注册成功后 SDK 后台自动心跳续租；Ctrl+C 或到期后自动注销并关闭客户端。

### 4.3 启动服务消费方

```bash
bash weaver-demo/bin/run-consumer.sh --duration-seconds 15
```

可用参数：`--endpoint`、`--namespace`、`--group`、`--service`、`--duration-seconds`、`--client-id`、`--cache-dir`（可选开启 SDK 本地磁盘缓存），`--help` 查看完整说明；订阅视图包含服务全部 cluster 的实例（可在打印结果中查看实例 cluster）。

Consumer 会先输出一次主动拉取快照与本地缓存视图，然后持续打印推送变更。

### 4.4 管理 HTTP API 演示

服务端运行期间另开终端执行：

浏览器直接打开管理控制台页面：

```text
http://127.0.0.1:9091/
```

或 `http://127.0.0.1:9091/weaver/admin/console`。页面默认填入 Demo 的 `demo-viewer-token`，可切换 `VIEWER / OPERATOR / ADMIN` 令牌查看服务、实例、会话、集群、指标、CP 读写与审计。

也可以执行 curl 演示脚本：

```bash
bash weaver-demo/bin/admin-demo.sh
```

或使用 `http/admin-demo.http` 在 IDE 中逐条发送请求。

## 5. 3 节点 Docker Compose（可选）

`docker-compose.yml` 提供 3 节点 AP + CP 演示拓扑：

```bash
# 在仓库根目录执行（首次构建需要网络拉取 Maven 依赖与镜像）
docker compose -f weaver-demo/docker-compose.yml up --build
```

宿主机映射：

| 节点 | gRPC 端口 | 管理 HTTP 端口 |
|---|---|---|
| weaver-node1 | `127.0.0.1:9090` | `127.0.0.1:9091` |
| weaver-node2 | `127.0.0.1:19090` | `127.0.0.1:19091` |
| weaver-node3 | `127.0.0.1:29090` | `127.0.0.1:29091` |

启动后可在宿主机运行 Provider/Consumer 连接任意节点，例如：

```bash
bash weaver-demo/bin/run-provider.sh --endpoint 127.0.0.1:9090 --duration-seconds 60
bash weaver-demo/bin/run-consumer.sh --endpoint 127.0.0.1:19090 --duration-seconds 20
```

停止并清理：

```bash
docker compose -f weaver-demo/docker-compose.yml down -v
```

> 如果当前环境无法联网或没有 Docker，可直接使用第 3/4 节的本地脚本运行单节点演示。
