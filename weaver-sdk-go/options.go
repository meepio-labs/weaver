// Package weaver 提供 Weaver · 经纬注册中心的 Go 客户端 SDK。
//
// 当前实现聚焦临时实例接入主链路：会话建立与续约、批量注册/注销、订阅推送、
// 完整快照分片重组与校验、断线重连与 Resume 语义。服务端协议以
// weaver-proto/src/main/proto/service_discovery.proto 为唯一来源。
package weaver

import (
	"fmt"
	"io"
	"log/slog"
	"strings"
	"time"

	weaverv1 "github.com/meepio-labs/weaver/weaver-sdk-go/gen/weaver/v1"
)

const (
	// DefaultProtocolVersion 默认协议版本；与 Java SDK 对齐为 1。
	DefaultProtocolVersion uint32 = 1
	// DefaultRPCTimeout 单次注册/心跳/快照拉取与握手超时的默认值。
	DefaultRPCTimeout = 5 * time.Second
	// DefaultReconnectInitialDelay 断线重连初始退避。
	DefaultReconnectInitialDelay = 200 * time.Millisecond
	// DefaultReconnectMaxDelay 断线重连最大退避。
	DefaultReconnectMaxDelay = 30 * time.Second
	// DefaultHeartbeatInterval 服务端 HelloAck 未给出合法心跳间隔时的兜底值。
	DefaultHeartbeatInterval = 5 * time.Second
	// DefaultMaxSnapshotChunks 单次快照允许的最大分片数，防止异常响应导致内存膨胀。
	DefaultMaxSnapshotChunks = 1024
)

// Options 是 Go SDK 客户端配置。零值不可直接使用，请通过 DefaultOptions 构造后按需覆盖。
type Options struct {
	// Endpoints 服务端 gRPC 地址列表（host:port），必填且不能为空项；重连时轮询切换。
	Endpoints []string
	// ClientID 客户端标识（写入 Hello.client_id/SubscribeRequest.client_id），默认 weaver-go-client。
	ClientID string
	// ProtocolVersion 客户端协议版本，默认 1；服务端高于本节点支持版本时拒绝。
	ProtocolVersion uint32
	// Capabilities 客户端声明的能力列表，默认仅 BATCH_HEARTBEAT；DELTA 当前默认关闭，不要声明 PUSH_DELTA。
	Capabilities []weaverv1.Capability
	// RPCTimeout 握手/注册/注销/心跳/快照拉取的单次超时，默认 5s。
	RPCTimeout time.Duration
	// ReconnectInitialDelay 断线重连初始退避，默认 200ms。
	ReconnectInitialDelay time.Duration
	// ReconnectMaxDelay 断线重连最大退避，默认 30s。
	ReconnectMaxDelay time.Duration
	// HeartbeatInterval 兜底心跳周期；HelloAck 给出 heartbeat_interval_ms 时优先使用服务端值。
	HeartbeatInterval time.Duration
	// MaxSnapshotChunks 单次快照最大分片数，默认 1024。
	MaxSnapshotChunks int
	// Logger 可选日志器；为 nil 时静默丢弃（库默认不向标准输出打日志）。
	Logger *slog.Logger
}

// DefaultOptions 构造带默认值的客户端配置。
func DefaultOptions(endpoints ...string) Options {
	return Options{
		Endpoints:             endpoints,
		ClientID:              "weaver-go-client",
		ProtocolVersion:       DefaultProtocolVersion,
		Capabilities:          []weaverv1.Capability{weaverv1.Capability_BATCH_HEARTBEAT},
		RPCTimeout:            DefaultRPCTimeout,
		ReconnectInitialDelay: DefaultReconnectInitialDelay,
		ReconnectMaxDelay:     DefaultReconnectMaxDelay,
		HeartbeatInterval:     DefaultHeartbeatInterval,
		MaxSnapshotChunks:     DefaultMaxSnapshotChunks,
	}
}

// normalize 校验并补全默认值，返回不可变副本（调用方后续修改原 Options 不影响客户端）。
func (o Options) normalize() (Options, error) {
	out := o
	// 1. 端点为必填：去空白、去空项；保留出现顺序用于轮询切换。
	endpoints := make([]string, 0, len(o.Endpoints))
	for _, raw := range o.Endpoints {
		ep := strings.TrimSpace(raw)
		if ep != "" {
			endpoints = append(endpoints, ep)
		}
	}
	if len(endpoints) == 0 {
		return Options{}, fmt.Errorf("weaver: endpoints must not be empty")
	}
	out.Endpoints = endpoints

	// 2. 基础标量默认值与校验。
	if strings.TrimSpace(out.ClientID) == "" {
		out.ClientID = "weaver-go-client"
	}
	if out.ProtocolVersion == 0 {
		out.ProtocolVersion = DefaultProtocolVersion
	}
	if len(out.Capabilities) == 0 {
		out.Capabilities = []weaverv1.Capability{weaverv1.Capability_BATCH_HEARTBEAT}
	} else {
		caps := make([]weaverv1.Capability, len(out.Capabilities))
		copy(caps, out.Capabilities)
		out.Capabilities = caps
	}

	// 3. 超时与退避校验，避免 0/负值导致忙等或立即失败。
	if out.RPCTimeout <= 0 {
		out.RPCTimeout = DefaultRPCTimeout
	}
	if out.ReconnectInitialDelay <= 0 {
		out.ReconnectInitialDelay = DefaultReconnectInitialDelay
	}
	if out.ReconnectMaxDelay <= 0 {
		out.ReconnectMaxDelay = DefaultReconnectMaxDelay
	}
	if out.ReconnectMaxDelay < out.ReconnectInitialDelay {
		return Options{}, fmt.Errorf("weaver: reconnect max delay %s must be >= initial delay %s",
			out.ReconnectMaxDelay, out.ReconnectInitialDelay)
	}
	if out.HeartbeatInterval <= 0 {
		out.HeartbeatInterval = DefaultHeartbeatInterval
	}
	if out.MaxSnapshotChunks <= 0 {
		out.MaxSnapshotChunks = DefaultMaxSnapshotChunks
	}
	if out.Logger == nil {
		out.Logger = slog.New(slog.NewTextHandler(io.Discard, nil))
	}
	return out, nil
}
