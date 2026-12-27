// Weaver Go SDK Consumer 示例：订阅服务视图并实时打印实例与 metadata 变化。
package main

import (
	"context"
	"flag"
	"fmt"
	"log"
	"os"
	"os/signal"
	"sort"
	"strings"
	"syscall"
	"time"

	weaver "github.com/meepio-labs/weaver/weaver-sdk-go"
	weaverv1 "github.com/meepio-labs/weaver/weaver-sdk-go/gen/weaver/v1"
)

func main() {
	endpoint := flag.String("endpoint", "127.0.0.1:9090", "Weaver Server gRPC 地址")
	namespace := flag.String("namespace", "default", "命名空间")
	serviceName := flag.String("service", "demo-go-orders", "服务名")
	cluster := flag.String("cluster", "default", "集群")
	duration := flag.Duration("duration", 0, "运行时长；0 表示直到 Ctrl+C")
	clientID := flag.String("client-id", "weaver-go-consumer", "客户端标识")
	flag.Parse()

	opts := weaver.DefaultOptions(*endpoint)
	opts.ClientID = *clientID
	client, err := weaver.NewClient(opts)
	if err != nil {
		log.Fatalf("create client failed: %v", err)
	}
	if err := client.Start(); err != nil {
		log.Fatalf("start client failed: %v", err)
	}
	defer func() { _ = client.Close() }()

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	if err := client.WaitReady(ctx); err != nil {
		log.Fatalf("wait ready failed: %v", err)
	}
	fmt.Printf("connected: endpoint=%s session=%s\n", *endpoint, client.SessionID())

	key := &weaverv1.ServiceKey{Namespace: *namespace, ServiceName: *serviceName, Cluster: *cluster}
	snapshot, err := client.FetchServiceSnapshot(ctx, key)
	if err != nil {
		log.Fatalf("fetch initial snapshot failed: %v", err)
	}
	printSnapshot(snapshot)

	sub, err := client.Subscribe(context.Background(), key)
	if err != nil {
		log.Fatalf("subscribe failed: %v", err)
	}
	defer func() { _ = sub.Close() }()

	waitCtx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	if *duration > 0 {
		var durationCancel context.CancelFunc
		waitCtx, durationCancel = context.WithTimeout(waitCtx, *duration)
		defer durationCancel()
	}
	for {
		select {
		case snapshot, ok := <-sub.Updates():
			if !ok {
				return
			}
			printSnapshot(snapshot)
		case <-waitCtx.Done():
			fmt.Println("consumer stopped")
			return
		}
	}
}

// printSnapshot 打印完整快照版本、摘要与实例 metadata。
func printSnapshot(snapshot *weaver.Snapshot) {
	if snapshot == nil {
		fmt.Println("snapshot: <nil>")
		return
	}
	fmt.Printf("snapshot: apRev=%d cpRev=%d viewDigest=%s instances=%d\n",
		snapshot.APRev, snapshot.CPRev, snapshot.ViewDigest, len(snapshot.Instances()))
	for _, inst := range snapshot.Instances() {
		fmt.Printf("  - %s:%d id=%s durability=%s health=%s metadata=%s\n",
			inst.GetKey().GetHost(), inst.GetKey().GetPort(), inst.GetInstanceId(),
			inst.GetDurability(), inst.GetHealth(), formatMetadata(inst.GetMetadata()))
	}
}

// formatMetadata 以稳定顺序输出 metadata，便于人工比对。
func formatMetadata(metadata map[string]string) string {
	keys := make([]string, 0, len(metadata))
	for k := range metadata {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	parts := make([]string, 0, len(keys))
	for _, k := range keys {
		parts = append(parts, k+"="+metadata[k])
	}
	return "{" + strings.Join(parts, ", ") + "}"
}
