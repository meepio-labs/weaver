package weaver

import (
	"context"
	"fmt"
	"os"
	"testing"
	"time"

	weaverv1 "github.com/meepio-labs/weaver/weaver-sdk-go/gen/weaver/v1"
)

// TestIntegrationAgainstRealServer 对真实 Weaver Java Server 做端到端验证。
//
// 通过环境变量 WEAVER_IT_ENDPOINT 指定服务端 gRPC 地址（如 127.0.0.1:19090）；
// 未设置时自动跳过，保证普通 go test ./... 不依赖外部进程。
// 启动方式见 weaver-sdk-go/scripts/run-integration.sh。
func TestIntegrationAgainstRealServer(t *testing.T) {
	endpoint := os.Getenv("WEAVER_IT_ENDPOINT")
	if endpoint == "" {
		t.Skip("WEAVER_IT_ENDPOINT is not set; skip Go SDK integration test")
	}
	serviceName := fmt.Sprintf("weaver-go-it-%d", time.Now().UnixNano())
	key := &weaverv1.ServiceKey{Namespace: "default", Group: "default", ServiceName: serviceName}

	opts := DefaultOptions(endpoint)
	opts.ClientID = "weaver-go-integration-test"
	opts.ReconnectInitialDelay = 50 * time.Millisecond
	opts.ReconnectMaxDelay = 300 * time.Millisecond
	opts.RPCTimeout = 5 * time.Second
	client, err := NewClient(opts)
	if err != nil {
		t.Fatalf("NewClient failed: %v", err)
	}
	if err := client.Start(); err != nil {
		t.Fatalf("Start failed: %v", err)
	}
	defer func() { _ = client.Close() }()
	ctx, cancel := context.WithTimeout(context.Background(), 8*time.Second)
	defer cancel()
	if err := client.WaitReady(ctx); err != nil {
		t.Fatalf("WaitReady failed: %v", err)
	}

	// 1. 注册两个临时实例（带 metadata）并验证逐实例回执。
	regs := []*weaverv1.InstanceRegistration{
		{
			ServiceKey: key,
			Host:       "10.10.0.1",
			Port:       18080,
			Cluster:    "default",
			Metadata:   map[string]string{"language": "go", "tier": "core"},
			Protocol:   "http",
			Zone:       "az-a",
			Region:     "cn-north",
			Version:    "v1",
		},
		{
			ServiceKey: key,
			Host:       "10.10.0.2",
			Port:       18081,
			Cluster:    "default",
			Metadata:   map[string]string{"language": "go", "tier": "edge"},
		},
	}
	acks, err := client.Register(ctx, regs)
	if err != nil {
		t.Fatalf("Register failed: %v", err)
	}
	if len(acks) != len(regs) {
		t.Fatalf("unexpected register ack size: %d", len(acks))
	}
	for i, ack := range acks {
		if !ack.GetAccepted() {
			t.Fatalf("register ack %d rejected: code=%s message=%s", i, ack.GetCode(), ack.GetMessage())
		}
	}

	// 2. 订阅服务，等待首帧完整快照（服务端等待订阅建立后下发基线）。
	sub, err := client.Subscribe(context.Background(), key)
	if err != nil {
		t.Fatalf("Subscribe failed: %v", err)
	}
	defer func() { _ = sub.Close() }()
	first := waitSnapshot(t, sub, 8*time.Second, func(snap *Snapshot) bool {
		return snap != nil && len(snap.Instances()) == 2
	})
	if !containsInstanceWithMetadata(first, "10.10.0.1", 18080, "language", "go") ||
		!containsInstanceWithMetadata(first, "10.10.0.1", 18080, "tier", "core") {
		t.Fatalf("snapshot metadata mismatch: %#v", first.Instances())
	}

	// 3. 主动拉取完整快照（走 FetchServiceSnapshot 分片重组 + 校验路径）。
	fetched, err := client.FetchServiceSnapshot(ctx, key)
	if err != nil {
		t.Fatalf("FetchServiceSnapshot failed: %v", err)
	}
	if len(fetched.Instances()) != 2 {
		t.Fatalf("fetched snapshot instances mismatch: %d", len(fetched.Instances()))
	}

	// 4. 注销一个实例，等待推送将视图更新为 1 个实例。
	deregAcks, err := client.Deregister(ctx, []*weaverv1.InstanceKey{registrationInstanceKey(regs[0])})
	if err != nil {
		t.Fatalf("Deregister failed: %v", err)
	}
	if len(deregAcks) != 1 || !deregAcks[0].GetAccepted() {
		t.Fatalf("unexpected deregister ack: %#v", deregAcks)
	}
	waitSnapshot(t, sub, 8*time.Second, func(snap *Snapshot) bool {
		return snap != nil && len(snap.Instances()) == 1
	})
}

// waitSnapshot 从订阅通道中持续读取快照直到谓词成立或超时。
func waitSnapshot(t *testing.T, sub *Subscription, timeout time.Duration, predicate func(*Snapshot) bool) *Snapshot {
	t.Helper()
	timer := time.NewTimer(timeout)
	defer timer.Stop()
	for {
		select {
		case snap, ok := <-sub.Updates():
			if !ok {
				t.Fatalf("subscription updates channel closed")
			}
			if predicate(snap) {
				return snap
			}
		case <-timer.C:
			t.Fatalf("timeout waiting expected snapshot (latest=%#v)", sub.Latest())
		}
	}
}

// containsInstanceWithMetadata 检查快照中指定端点实例是否包含指定 metadata 键值。
func containsInstanceWithMetadata(snapshot *Snapshot, host string, port int32, key, value string) bool {
	if snapshot == nil {
		return false
	}
	for _, inst := range snapshot.Instances() {
		if inst.GetKey().GetHost() == host && inst.GetKey().GetPort() == port &&
			inst.GetMetadata()[key] == value {
			return true
		}
	}
	return false
}
