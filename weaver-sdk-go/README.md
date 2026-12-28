# weaver-sdk-go · Weaver Go 客户端 SDK

> 制品：`github.com/meepio-labs/weaver/weaver-sdk-go` ｜ 层：客户端接入（Go 1.23+）｜ 相关文档：[整体架构设计](../docs/architecture-design.md) · [接入文档](../docs/integration-guide.md) · [协议定义](../weaver-proto/src/main/proto/service_discovery.proto)

## 1. 模块定位

Weaver 注册中心的 Go 客户端 SDK：通过 gRPC + protobuf 与 Weaver Java Server 通信，实现临时实例接入主链路：

- 会话建立与续约（`OpenSession` + `Hello`/`HelloAck`，支持 `Resume` 与 token 轮换）；
- 批量注册/注销临时实例、逐实例回执、断线重连后自动补注册；
- 服务订阅（`Subscribe`）、完整快照分片重组与 SHA-256 校验、`need_snapshot` 回退主动拉取；
- 主动拉取完整服务快照（`FetchServiceSnapshot`）；
- 心跳按 `HelloAck.heartbeat_interval_ms` 批量上报，`missing_instance_keys` 自动补注册；
- 断线指数退避重连、endpoint 轮询切换、`Resume` 失败降级新建会话并重新注册/重新订阅。

服务端协议唯一来源仍是 `weaver-proto/src/main/proto/service_discovery.proto`。

## 2. 当前支持范围与限制

| 能力 | 状态 | 说明 |
|---|---|---|
| 会话 / 心跳 / Resume / 自动重连 | ✅ 已实现 | 对齐 Java SDK 的会话与重连语义 |
| 临时实例批量注册/注销 | ✅ 已实现 | 按 `HelloAck.max_register_batch` 自动拆批；逐实例部分成功 |
| 订阅 + 完整快照分片重组校验 | ✅ 已实现 | `SNAPSHOT_ONLY`；`need_snapshot` 回退 `FetchServiceSnapshot` |
| 主动拉取快照 | ✅ 已实现 | 完整重组 + SHA-256 校验 |
| TLS / mTLS | ❌ 未实现 | 当前服务端为明文 gRPC，仅适合内网/受控环境 |
| 数据面认证 / ACL | ❌ 未实现 | 与当前服务端能力一致，等待服务端认证方案 |
| DELTA 增量推送 | ❌ 未实现 | 当前服务端默认 `SNAPSHOT_ONLY`、`disableDeltaPush=true` |
| SDK 本地磁盘快照 | ❌ 未实现 | 后续可按 `SdkDiskSnapshot` 语义补充 |
| 持久实例写入（CP） | ❌ 未实现 | 持久实例当前通过管理 HTTP `/weaver/admin/v1/cp/write` 管理；本 SDK 面向临时实例 |
| 动态地址发现（`EndpointProvider`） | ❌ 未实现 | 当前使用静态 `Endpoints` 列表轮询（见 [backlog](../docs/backlog.md)） |

## 3. 快速开始

要求 Go 1.23+（依赖 `google.golang.org/grpc v1.71.3`）。

```bash
go get github.com/meepio-labs/weaver/weaver-sdk-go@latest
```

### 3.1 Provider（注册临时实例）

```go
package main

import (
	"context"
	"fmt"
	"time"

	weaver "github.com/meepio-labs/weaver/weaver-sdk-go"
	weaverv1 "github.com/meepio-labs/weaver/weaver-sdk-go/gen/weaver/v1"
)

func main() {
	opts := weaver.DefaultOptions("127.0.0.1:9090")
	opts.ClientID = "orders-go-provider"
	client, err := weaver.NewClient(opts)
	if err != nil {
		panic(err)
	}
	if err := client.Start(); err != nil {
		panic(err)
	}
	defer client.Close()

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := client.WaitReady(ctx); err != nil {
		panic(err)
	}

	key := &weaverv1.ServiceKey{Namespace: "default", Group: "default", ServiceName: "orders"}
	acks, err := client.Register(ctx, []*weaverv1.InstanceRegistration{{
		ServiceKey: key,
		Host:       "10.0.0.1",
		Port:       8080,
		Cluster:    "default",
		Metadata:   map[string]string{"language": "go", "tier": "core"},
		Version:    "v1",
	}})
	if err != nil {
		panic(err)
	}
	fmt.Println("register accepted:", acks[0].GetAccepted(), "session:", client.SessionID())
}
```

### 3.2 Consumer（订阅并读取 metadata）

```go
key := &weaverv1.ServiceKey{Namespace: "default", Group: "default", ServiceName: "orders"}
sub, err := client.Subscribe(context.Background(), key)
if err != nil {
	panic(err)
}
defer sub.Close()

for snapshot := range sub.Updates() {
	for _, inst := range snapshot.Instances() {
		fmt.Printf("%s:%d metadata=%v\n", inst.GetKey().GetHost(), inst.GetKey().GetPort(), inst.GetMetadata())
	}
}
```

## 4. API 概览

| 方法/类型 | 说明 |
|---|---|
| `DefaultOptions(endpoints ...string) Options` | 带默认值的配置（默认 `ClientID=weaver-go-client`、`ProtocolVersion=1`、`Capabilities=[BATCH_HEARTBEAT]`） |
| `NewClient(opts Options) (*Client, error)` | 校验并创建客户端（不连接） |
| `(*Client).Start() error` | 启动后台连接/重连循环（非阻塞、幂等） |
| `(*Client).WaitReady(ctx) error` | 等待会话就绪；未启动返回 `ErrNotStarted`，关闭返回 `ErrClosed` |
| `(*Client).Register(ctx, regs)` | 批量注册临时实例（自动按 `max_register_batch` 拆批），返回逐实例 `InstanceAck` |
| `(*Client).Deregister(ctx, keys)` | 批量注销实例（服务端条件删除） |
| `(*Client).Subscribe(ctx, key)` | 订阅服务；返回 `*Subscription`，`ctx` 取消会自动关闭订阅 |
| `(*Client).FetchServiceSnapshot(ctx, key)` | 主动拉取完整快照并重组校验 |
| `(*Subscription).Updates()` | `<-chan *Snapshot`，最新值覆盖语义（容量 1） |
| `(*Subscription).Latest()` | 当前最新快照 |
| `(*Subscription).Close()` | 关闭订阅（幂等） |
| `(*Client).Close()` | 尽力发送 Close 帧（立即删除临时实例）、取消重连并释放资源 |
| `(*Client).Ready()` / `SessionID()` / `HelloAck()` | 当前会话状态与握手参数 |
| `Snapshot` | 完整视图 `View *weaverv1.ServiceView` + `APRev` + `CPRev` + `ViewDigest` |

### 4.1 Options

| 字段 | 默认值 | 说明 |
|---|---|---|
| `Endpoints` | 必填 | gRPC 地址列表（`host:port`）；重连时轮询切换 |
| `ClientID` | `weaver-go-client` | 写入 `Hello.client_id` / `SubscribeRequest.client_id` |
| `ProtocolVersion` | `1` | 客户端协议版本 |
| `Capabilities` | `[BATCH_HEARTBEAT]` | 客户端能力；DELTA 默认关闭，不声明 `PUSH_DELTA` |
| `RPCTimeout` | `5s` | 握手/注册/注销/心跳/快照拉取单次超时 |
| `ReconnectInitialDelay` | `200ms` | 断线重连初始退避 |
| `ReconnectMaxDelay` | `30s` | 断线重连最大退避（指数增长封顶） |
| `HeartbeatInterval` | `5s` | 兜底心跳周期；`HelloAck.heartbeat_interval_ms` 优先 |
| `MaxSnapshotChunks` | `1024` | 单次快照最大分片数（防异常响应内存膨胀） |
| `Logger` | 静默 | 可选 `*slog.Logger`，用于排查重连/拉取失败 |

## 5. 协议语义与注意事项

1. **首帧完整快照**：`Subscribe` 首帧始终为完整快照；`SnapshotFrame` 按 `snapshot_id` 聚合、校验 `chunk_count`/`checksum`（整体 payload SHA-256 十六进制），集齐后反序列化为 `ServiceView`；
2. **`need_snapshot=true`**：轻量通知帧没有快照 body，SDK 自动触发 `FetchServiceSnapshot`（single-flight + 指数退避），不会当成业务错误；
3. **版本二元组 `(apRev, cpRev)`**：只在单连接/单接入节点内有效；重连/换节点后丢弃旧基线并按新连接首帧重建；旧/重复版本整帧丢弃；
4. **Resume 语义**：resume 成功时服务端轮换 token，SDK 立即更新；`resumed=false` + `code=OK` 表示新建会话（不是错误），SDK 走完整补注册/重新订阅流程；
5. **心跳**：按服务端 `heartbeat_interval_ms` 批量心跳；`missing_instance_keys` 会触发对应托管实例补注册；
6. **显式 Close**：发送 `Close` 帧后服务端立即删除会话名下临时实例（不进入宽限期）；
7. **传输**：当前服务端固定明文 gRPC，SDK 使用 `insecure.NewCredentials()`；生产跨网部署前需等待服务端 TLS/mTLS 方案；
8. **无本地缓存/DELTA**：SDK 当前总是消费完整快照；`Updates()` 通道为最新值覆盖语义，若消费很慢只会看到最新快照。

## 6. 示例运行

先启动一个本地 Weaver Server（参见 `weaver-demo/README.md`），然后运行：

```bash
# Provider：注册 2 个实例，运行 30 秒后注销
go run ./examples/provider --endpoint 127.0.0.1:9090 --service demo-go-orders --instances 2 --duration 30s

# Consumer：订阅并打印视图
go run ./examples/consumer --endpoint 127.0.0.1:9090 --service demo-go-orders --duration 30s
```

常用参数：`--namespace`、`--service`、`--client-id`（`ServiceKey.Group` 必填非空，示例与客户端显式携带 `default`）；Provider 另支持 `--host`、`--port`（起始端口）、`--instances`、`--cluster`（实例 cluster 属性）；均支持 `--duration`（0 表示直到 Ctrl+C）。

## 7. 测试

```bash
cd weaver-sdk-go
go test ./...
```

单元测试覆盖：分片重组/校验/元数据防护、配置校验、会话/批量注册/心跳/订阅/快照拉取、`need_snapshot` 回退、断线重连 + Resume token 轮换 + 自动补注册（内存 fake gRPC 服务端）。

真实 Java Server 集成测试（默认跳过，需设置 `WEAVER_IT_ENDPOINT`）：

```bash
# 一键启动临时 Java Server（临时端口/临时数据目录）并运行集成测试
bash scripts/run-integration.sh
```

或手动：

```bash
WEAVER_IT_ENDPOINT=127.0.0.1:9090 go test -run TestIntegrationAgainstRealServer -v ./...
```

## 8. 重新生成 Go 协议代码

`weaver-proto/src/main/proto/service_discovery.proto` 已配置：

```proto
option go_package = "github.com/meepio-labs/weaver/weaver-sdk-go/gen/weaver/v1;weaverv1";
```

修改 proto 后，在 `weaver-sdk-go` 目录执行：

```bash
bash gen.sh
```

依赖 `protoc`、`protoc-gen-go`、`protoc-gen-go-grpc` 在 `PATH` 中（`$(go env GOPATH)/bin` 会自动加入）。`gen/weaver/v1/service_discovery.pb.go` 由 `protoc-gen-go` 生成；`service_discovery_grpc.pb.go` 为与 `protoc-gen-go-grpc` 兼容的生成模板，安装插件后由 `gen.sh` 统一覆盖。

## 9. 目录结构

```text
weaver-sdk-go/
├── gen/weaver/v1/         # protobuf / gRPC 生成代码（package weaverv1）
├── options.go             # Options 默认值/校验
├── client.go              # Client 门面、连接/重连、注册/心跳、快照拉取
├── session.go             # OpenSession 流、requestId 关联、ErrorFrame/断开处理
├── subscription.go        # 订阅流、分片重组、need_snapshot 回退、版本过滤
├── snapshot.go            # Snapshot 模型与版本比较/服务键校验
├── chunk_assembler.go     # 快照分片重组与 SHA-256 校验
├── errors.go              # RPCError / 可重试判断 / 哨兵错误
├── examples/{provider,consumer}/
├── scripts/run-integration.sh
└── gen.sh                 # 重新生成 Go 协议代码
```
