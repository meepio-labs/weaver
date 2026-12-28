// Weaver Go SDK Provider 示例：启动会话、批量注册临时实例、等待并优雅注销。
package main

import (
	"context"
	"flag"
	"fmt"
	"log"
	"os"
	"os/signal"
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
	host := flag.String("host", "127.0.0.1", "注册实例主机")
	basePort := flag.Int("port", 18081, "注册实例起始端口")
	instances := flag.Int("instances", 2, "注册实例数量")
	duration := flag.Duration("duration", 0, "运行时长；0 表示直到 Ctrl+C")
	clientID := flag.String("client-id", "weaver-go-provider", "客户端标识")
	flag.Parse()

	if *instances <= 0 {
		log.Fatalf("--instances must be positive")
	}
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

	readyCtx, readyCancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer readyCancel()
	if err := client.WaitReady(readyCtx); err != nil {
		log.Fatalf("wait ready failed: %v", err)
	}
	fmt.Printf("connected: endpoint=%s session=%s\n", *endpoint, client.SessionID())

	key := &weaverv1.ServiceKey{Namespace: *namespace, Group: "default", ServiceName: *serviceName}
	regs := make([]*weaverv1.InstanceRegistration, 0, *instances)
	for i := 0; i < *instances; i++ {
		regs = append(regs, &weaverv1.InstanceRegistration{
			ServiceKey: key,
			Host:       *host,
			Port:       int32(*basePort + i),
			Cluster:    *cluster,
			Metadata: map[string]string{
				"language": "go",
				"demo":     "weaver-sdk-go",
			},
			Protocol: "http",
			Version:  "v1",
		})
	}
	regCtx, regCancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer regCancel()
	acks, err := client.Register(regCtx, regs)
	if err != nil {
		log.Fatalf("register failed: %v", err)
	}
	accepted := 0
	for i, ack := range acks {
		if ack.GetAccepted() {
			accepted++
			fmt.Printf("registered instance host=%s port=%d id=%s\n", regs[i].GetHost(), regs[i].GetPort(), ack.GetInstanceId())
		} else {
			fmt.Printf("register rejected host=%s port=%d code=%s message=%s\n",
				regs[i].GetHost(), regs[i].GetPort(), ack.GetCode(), ack.GetMessage())
		}
	}
	fmt.Printf("registered %d/%d instances for %s/%s/%s (cluster=%s)\n", accepted, len(regs), *namespace, "default", *serviceName, *cluster)

	waitCtx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	if *duration > 0 {
		var durationCancel context.CancelFunc
		waitCtx, durationCancel = context.WithTimeout(waitCtx, *duration)
		defer durationCancel()
	}
	<-waitCtx.Done()

	fmt.Println("deregistering instances...")
	deregCtx, deregCancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer deregCancel()
	keys := make([]*weaverv1.InstanceKey, 0, len(regs))
	for i, reg := range regs {
		if i < len(acks) && !acks[i].GetAccepted() {
			continue
		}
		keys = append(keys, &weaverv1.InstanceKey{ServiceKey: reg.GetServiceKey(), Host: reg.GetHost(), Port: reg.GetPort()})
	}
	if _, err := client.Deregister(deregCtx, keys); err != nil {
		fmt.Printf("deregister failed: %v\n", err)
	}
	fmt.Println("provider stopped")
}
