package weaver

import (
	"context"
	"fmt"
	"net"
	"sync"
	"testing"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"

	weaverv1 "github.com/meepio-labs/weaver/weaver-sdk-go/gen/weaver/v1"
)

// fakeDiscoveryServer 是内存 gRPC 服务端实现，用于验证 Go SDK 的会话/注册/心跳/订阅/拉取/重连逻辑。
type fakeDiscoveryServer struct {
	weaverv1.UnimplementedDiscoveryServiceServer

	mu sync.Mutex
	// 会话与握手记录
	sessions       int
	lastSession    string
	lastToken      string
	hellos         []*weaverv1.Hello
	resumeCount    int
	closeCount     int
	heartbeats     int
	registerCall   int
	deregisterCall int
	fetchCalls     int
	registrations  map[string]*weaverv1.InstanceRegistration
	// 推送/快照配置
	snapshotView      *weaverv1.ServiceView
	viewAPRev         uint64
	viewCPRev         uint64
	viewDigest        string
	sendNeedSnapshot  bool
	dropAfterFirstReg bool
	firstRegDropped   bool
}

func newFakeDiscoveryServer(view *weaverv1.ServiceView) *fakeDiscoveryServer {
	return &fakeDiscoveryServer{
		registrations: make(map[string]*weaverv1.InstanceRegistration),
		snapshotView:  view,
		viewAPRev:     10,
		viewCPRev:     3,
		viewDigest:    "digest-1",
	}
}

// OpenSession 模拟会话握手与注册/注销/心跳/关闭帧处理。
func (f *fakeDiscoveryServer) OpenSession(stream grpc.BidiStreamingServer[weaverv1.ClientFrame, weaverv1.ServerFrame]) error {
	first, err := stream.Recv()
	if err != nil {
		return err
	}
	hello := first.GetHello()
	if hello == nil {
		return status.Error(codes.InvalidArgument, "hello required")
	}

	f.mu.Lock()
	f.sessions++
	f.hellos = append(f.hellos, hello)
	resumed := false
	sessionID := ""
	token := ""
	if hello.GetResumeSessionId() != "" && hello.GetResumeSessionId() == f.lastSession && hello.GetResumeToken() == f.lastToken {
		resumed = true
		sessionID = f.lastSession
		// resume 成功必须轮换 token，旧 token 立即失效（对齐协议语义）。
		token = fmt.Sprintf("token-%s-r%d", sessionID, f.resumeCount+1)
		f.resumeCount++
	} else {
		sessionID = fmt.Sprintf("session-%d", f.sessions)
		token = fmt.Sprintf("token-%s", sessionID)
	}
	f.lastSession = sessionID
	f.lastToken = token
	f.mu.Unlock()

	ack := &weaverv1.HelloAck{
		SessionId:              sessionID,
		ResumeToken:            token,
		Resumed:                resumed,
		HeartbeatIntervalMs:    30,
		TtlMs:                  15000,
		GraceMs:                3000,
		MaxInstancesPerSession: 100,
		Capabilities:           []weaverv1.Capability{weaverv1.Capability_BATCH_HEARTBEAT},
		PushMode:               weaverv1.PushMode_SNAPSHOT_ONLY,
		MaxRegisterBatch:       2,
		Code:                   weaverv1.ErrorCode_OK,
	}
	if err := stream.Send(&weaverv1.ServerFrame{
		Payload: &weaverv1.ServerFrame_HelloAck{HelloAck: ack},
	}); err != nil {
		return err
	}

	for {
		frame, err := stream.Recv()
		if err != nil {
			return err
		}
		switch p := frame.GetPayload().(type) {
		case *weaverv1.ClientFrame_RegisterReq:
			req := p.RegisterReq
			results := make([]*weaverv1.InstanceAck, 0, len(req.GetInstances()))
			f.mu.Lock()
			f.registerCall++
			for _, reg := range req.GetInstances() {
				key := registrationInstanceKey(reg)
				f.registrations[instanceKeyID(key)] = reg
				results = append(results, &weaverv1.InstanceAck{
					Key:        key,
					Accepted:   true,
					Code:       weaverv1.ErrorCode_OK,
					Message:    "registered",
					InstanceId: "inst-" + reg.GetHost(),
				})
			}
			drop := f.dropAfterFirstReg && !f.firstRegDropped
			if drop {
				f.firstRegDropped = true
			}
			f.mu.Unlock()
			if err := stream.Send(&weaverv1.ServerFrame{
				Payload: &weaverv1.ServerFrame_RegisterAck{
					RegisterAck: &weaverv1.RegisterAck{RequestId: req.GetRequestId(), Results: results},
				},
			}); err != nil {
				return err
			}
			if drop {
				// 模拟连接在返回 RegisterAck 后断开，触发客户端重连 + Resume + 自动补注册。
				return status.Error(codes.Unavailable, "simulated session drop")
			}
		case *weaverv1.ClientFrame_DeregisterReq:
			req := p.DeregisterReq
			results := make([]*weaverv1.InstanceAck, 0, len(req.GetInstanceKeys()))
			f.mu.Lock()
			f.deregisterCall++
			for _, key := range req.GetInstanceKeys() {
				delete(f.registrations, instanceKeyID(key))
				results = append(results, &weaverv1.InstanceAck{
					Key: key, Accepted: true, Code: weaverv1.ErrorCode_OK, Message: "deregistered",
				})
			}
			f.mu.Unlock()
			if err := stream.Send(&weaverv1.ServerFrame{
				Payload: &weaverv1.ServerFrame_DeregisterAck{
					DeregisterAck: &weaverv1.DeregisterAck{RequestId: req.GetRequestId(), Results: results},
				},
			}); err != nil {
				return err
			}
		case *weaverv1.ClientFrame_HeartbeatReq:
			req := p.HeartbeatReq
			f.mu.Lock()
			f.heartbeats++
			f.mu.Unlock()
			if err := stream.Send(&weaverv1.ServerFrame{
				Payload: &weaverv1.ServerFrame_HeartbeatAck{
					HeartbeatAck: &weaverv1.HeartbeatAck{RequestId: req.GetRequestId()},
				},
			}); err != nil {
				return err
			}
		case *weaverv1.ClientFrame_Close:
			f.mu.Lock()
			f.closeCount++
			f.mu.Unlock()
			return nil
		}
	}
}

// Subscribe 发送首帧完整快照或 need_snapshot 通知帧，并保持流直到客户端取消。
func (f *fakeDiscoveryServer) Subscribe(req *weaverv1.SubscribeRequest, stream grpc.ServerStreamingServer[weaverv1.ServicePush]) error {
	if err := validateServiceKey(req.GetServiceKey()); err != nil {
		return status.Error(codes.InvalidArgument, err.Error())
	}
	f.mu.Lock()
	needSnapshot := f.sendNeedSnapshot
	view := f.snapshotView
	apRev, cpRev, digest := f.viewAPRev, f.viewCPRev, f.viewDigest
	f.mu.Unlock()
	if needSnapshot {
		if err := stream.Send(&weaverv1.ServicePush{
			ServiceKey:      req.GetServiceKey(),
			ProtocolVersion: 1,
			PushType:        weaverv1.PushType_SNAPSHOT,
			NeedSnapshot:    true,
		}); err != nil {
			return err
		}
		<-stream.Context().Done()
		return nil
	}
	payload, err := proto.Marshal(view)
	if err != nil {
		return err
	}
	checksum := sha256Hex(payload)
	for i, push := range buildSnapshotPushes(req.GetServiceKey(), payload, checksum, 7, apRev, cpRev, digest) {
		push.ServiceKey = req.GetServiceKey()
		_ = i
		if err := stream.Send(push); err != nil {
			return err
		}
	}
	<-stream.Context().Done()
	return nil
}

// FetchServiceSnapshot 分片返回完整 ServiceView 供客户端重组校验。
func (f *fakeDiscoveryServer) FetchServiceSnapshot(req *weaverv1.FetchServiceSnapshotRequest, stream grpc.ServerStreamingServer[weaverv1.ServiceSnapshotChunk]) error {
	if err := validateServiceKey(req.GetServiceKey()); err != nil {
		return status.Error(codes.InvalidArgument, err.Error())
	}
	f.mu.Lock()
	f.fetchCalls++
	view := f.snapshotView
	apRev, cpRev, digest := f.viewAPRev, f.viewCPRev, f.viewDigest
	f.mu.Unlock()
	payload, err := proto.Marshal(view)
	if err != nil {
		return err
	}
	checksum := sha256Hex(payload)
	chunks := splitBytes(payload, 7)
	for i, chunk := range chunks {
		if err := stream.Send(&weaverv1.ServiceSnapshotChunk{
			ServiceKey: req.GetServiceKey(),
			SnapshotId: "fetch-snapshot-1",
			ChunkIndex: uint32(i),
			ChunkCount: uint32(len(chunks)),
			Checksum:   checksum,
			Payload:    chunk,
			ApRev:      apRev,
			CpRev:      cpRev,
			ViewDigest: digest,
		}); err != nil {
			return err
		}
	}
	return nil
}

// buildSnapshotPushes 按固定字节数切分 payload 生成推送帧。
func buildSnapshotPushes(key *weaverv1.ServiceKey, payload []byte, checksum string, chunkBytes int,
	apRev, cpRev uint64, digest string) []*weaverv1.ServicePush {
	chunks := splitBytes(payload, chunkBytes)
	result := make([]*weaverv1.ServicePush, 0, len(chunks))
	for i, chunk := range chunks {
		frame := &weaverv1.SnapshotFrame{
			SnapshotId: fmt.Sprintf("snap-%d-%d", apRev, cpRev),
			ChunkIndex: uint32(i),
			ChunkCount: uint32(len(chunks)),
			Checksum:   checksum,
			Payload:    chunk,
		}
		result = append(result, &weaverv1.ServicePush{
			ServiceKey:      key,
			ProtocolVersion: 1,
			PushType:        weaverv1.PushType_SNAPSHOT,
			ApRev:           apRev,
			CpRev:           cpRev,
			ViewDigest:      digest,
			Body:            &weaverv1.ServicePush_Snapshot{Snapshot: frame},
		})
	}
	return result
}

// splitBytes 把字节切片按大小切分；空 payload 也返回 1 个空分片（与服务端规则一致）。
func splitBytes(data []byte, size int) [][]byte {
	if len(data) == 0 {
		return [][]byte{{}}
	}
	chunks := make([][]byte, 0, (len(data)+size-1)/size)
	for start := 0; start < len(data); start += size {
		end := start + size
		if end > len(data) {
			end = len(data)
		}
		chunk := make([]byte, end-start)
		copy(chunk, data[start:end])
		chunks = append(chunks, chunk)
	}
	return chunks
}

// startFakeServer 启动监听 loopback 临时端口的 fake gRPC 服务。
func startFakeServer(t *testing.T, fake *fakeDiscoveryServer) string {
	t.Helper()
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen failed: %v", err)
	}
	server := grpc.NewServer()
	weaverv1.RegisterDiscoveryServiceServer(server, fake)
	go func() {
		_ = server.Serve(lis)
	}()
	t.Cleanup(func() {
		server.Stop()
		_ = lis.Close()
	})
	return lis.Addr().String()
}

func testServiceKey() *weaverv1.ServiceKey {
	return &weaverv1.ServiceKey{Namespace: "default", ServiceName: "orders", Cluster: "default"}
}

func testSnapshotView(key *weaverv1.ServiceKey) *weaverv1.ServiceView {
	return &weaverv1.ServiceView{
		ServiceKey: key,
		Instances: []*weaverv1.InstanceView{
			{
				Key:            &weaverv1.InstanceKey{ServiceKey: key, Host: "10.0.0.1", Port: 8080},
				InstanceId:     "inst-10.0.0.1",
				Durability:     weaverv1.Durability_EPHEMERAL,
				Health:         weaverv1.HealthStatus_HEALTHY,
				Weight:         1,
				Enabled:        true,
				Metadata:       map[string]string{"tier": "core", "zone": "az1"},
				Protocol:       "http",
				Version:        "1.0.0",
				EphemeralAlive: true,
			},
		},
	}
}

// TestClientRegisterHeartbeatSubscribeAndFetch 覆盖完整主链路：会话、批量注册、心跳、订阅首帧快照、主动拉取与注销。
func TestClientRegisterHeartbeatSubscribeAndFetch(t *testing.T) {
	key := testServiceKey()
	fake := newFakeDiscoveryServer(testSnapshotView(key))
	addr := startFakeServer(t, fake)

	opts := DefaultOptions(addr)
	opts.ClientID = "go-test-client"
	opts.ReconnectInitialDelay = 10 * time.Millisecond
	opts.ReconnectMaxDelay = 50 * time.Millisecond
	client, err := NewClient(opts)
	if err != nil {
		t.Fatalf("NewClient failed: %v", err)
	}
	if err := client.Start(); err != nil {
		t.Fatalf("Start failed: %v", err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	if err := client.WaitReady(ctx); err != nil {
		t.Fatalf("WaitReady failed: %v", err)
	}
	if client.SessionID() == "" || !client.Ready() {
		t.Fatalf("session not ready: id=%q ready=%v", client.SessionID(), client.Ready())
	}

	regs := []*weaverv1.InstanceRegistration{
		{ServiceKey: key, Host: "10.0.0.1", Port: 8080, Metadata: map[string]string{"tier": "core"}},
		{ServiceKey: key, Host: "10.0.0.2", Port: 8081, Metadata: map[string]string{"tier": "edge"}},
		{ServiceKey: key, Host: "10.0.0.3", Port: 8082},
	}
	acks, err := client.Register(ctx, regs)
	if err != nil {
		t.Fatalf("Register failed: %v", err)
	}
	if len(acks) != 3 {
		t.Fatalf("unexpected ack length: %d", len(acks))
	}
	for i, ack := range acks {
		if !ack.GetAccepted() {
			t.Fatalf("ack %d not accepted: %v", i, ack)
		}
	}
	fake.mu.Lock()
	if fake.registerCall != 2 {
		t.Fatalf("expected 2 register batches for max_register_batch=2, got %d", fake.registerCall)
	}
	if len(fake.registrations) != 3 {
		t.Fatalf("expected 3 tracked registrations on server, got %d", len(fake.registrations))
	}
	fake.mu.Unlock()

	// 等待至少一次心跳（服务端下发 30ms 心跳周期）。
	deadline := time.Now().Add(2 * time.Second)
	for {
		fake.mu.Lock()
		hb := fake.heartbeats
		fake.mu.Unlock()
		if hb > 0 {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("heartbeat not observed")
		}
		time.Sleep(20 * time.Millisecond)
	}

	sub, err := client.Subscribe(context.Background(), key)
	if err != nil {
		t.Fatalf("Subscribe failed: %v", err)
	}
	defer func() { _ = sub.Close() }()
	select {
	case snapshot := <-sub.Updates():
		if snapshot == nil || snapshot.APRev != 10 || snapshot.CPRev != 3 || snapshot.ViewDigest != "digest-1" {
			t.Fatalf("unexpected snapshot header: %#v", snapshot)
		}
		if len(snapshot.Instances()) != 1 || snapshot.Instances()[0].GetMetadata()["tier"] != "core" {
			t.Fatalf("unexpected snapshot instances: %#v", snapshot.Instances())
		}
	case <-time.After(3 * time.Second):
		t.Fatalf("timeout waiting first snapshot")
	}

	fetched, err := client.FetchServiceSnapshot(ctx, key)
	if err != nil {
		t.Fatalf("FetchServiceSnapshot failed: %v", err)
	}
	if fetched.APRev != 10 || fetched.CPRev != 3 || len(fetched.Instances()) != 1 ||
		fetched.Instances()[0].GetMetadata()["zone"] != "az1" {
		t.Fatalf("unexpected fetched snapshot: %#v", fetched)
	}

	deregAcks, err := client.Deregister(ctx, []*weaverv1.InstanceKey{registrationInstanceKey(regs[0])})
	if err != nil {
		t.Fatalf("Deregister failed: %v", err)
	}
	if len(deregAcks) != 1 || !deregAcks[0].GetAccepted() {
		t.Fatalf("unexpected deregister acks: %#v", deregAcks)
	}
	fake.mu.Lock()
	remaining := len(fake.registrations)
	fake.mu.Unlock()
	if remaining != 2 {
		t.Fatalf("expected 2 registrations after deregister, got %d", remaining)
	}

	_ = sub.Close()
	_ = client.Close()
	if !client.isClosed() {
		t.Fatalf("client should be closed")
	}
}

// TestSubscriptionNeedSnapshotFallback 验证收到 need_snapshot 通知帧后回退 FetchServiceSnapshot 拉取完整快照。
func TestSubscriptionNeedSnapshotFallback(t *testing.T) {
	key := testServiceKey()
	fake := newFakeDiscoveryServer(testSnapshotView(key))
	fake.sendNeedSnapshot = true
	addr := startFakeServer(t, fake)

	opts := DefaultOptions(addr)
	opts.ReconnectInitialDelay = 10 * time.Millisecond
	opts.ReconnectMaxDelay = 50 * time.Millisecond
	client, err := NewClient(opts)
	if err != nil {
		t.Fatalf("NewClient failed: %v", err)
	}
	defer func() { _ = client.Close() }()
	if err := client.Start(); err != nil {
		t.Fatalf("Start failed: %v", err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	if err := client.WaitReady(ctx); err != nil {
		t.Fatalf("WaitReady failed: %v", err)
	}
	sub, err := client.Subscribe(context.Background(), key)
	if err != nil {
		t.Fatalf("Subscribe failed: %v", err)
	}
	defer func() { _ = sub.Close() }()
	select {
	case snapshot := <-sub.Updates():
		if snapshot == nil || len(snapshot.Instances()) != 1 {
			t.Fatalf("unexpected fallback snapshot: %#v", snapshot)
		}
	case <-time.After(3 * time.Second):
		t.Fatalf("timeout waiting fallback snapshot")
	}
	fake.mu.Lock()
	fetchCalls := fake.fetchCalls
	fake.mu.Unlock()
	if fetchCalls == 0 {
		t.Fatalf("expected FetchServiceSnapshot fallback to be invoked")
	}
}

// TestClientReconnectResumeAndReRegister 验证连接断开后自动重连、Resume token 轮换与托管实例自动补注册。
func TestClientReconnectResumeAndReRegister(t *testing.T) {
	key := testServiceKey()
	fake := newFakeDiscoveryServer(testSnapshotView(key))
	fake.dropAfterFirstReg = true
	addr := startFakeServer(t, fake)

	opts := DefaultOptions(addr)
	opts.ReconnectInitialDelay = 10 * time.Millisecond
	opts.ReconnectMaxDelay = 30 * time.Millisecond
	client, err := NewClient(opts)
	if err != nil {
		t.Fatalf("NewClient failed: %v", err)
	}
	defer func() { _ = client.Close() }()
	if err := client.Start(); err != nil {
		t.Fatalf("Start failed: %v", err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	if err := client.WaitReady(ctx); err != nil {
		t.Fatalf("WaitReady failed: %v", err)
	}
	firstSession := client.SessionID()
	firstAck := client.HelloAck()
	reg := &weaverv1.InstanceRegistration{ServiceKey: key, Host: "10.0.0.9", Port: 9090,
		Metadata: map[string]string{"role": "go"}}
	if _, err := client.Register(ctx, []*weaverv1.InstanceRegistration{reg}); err != nil {
		// 连接在返回 ack 后断开，Register 可能返回成功或传输错误；两种情况都允许，重点看重连后补注册。
		t.Logf("register returned error during simulated drop (acceptable): %v", err)
	}

	deadline := time.Now().Add(3 * time.Second)
	for {
		fake.mu.Lock()
		sessions := fake.sessions
		resumes := fake.resumeCount
		regCalls := fake.registerCall
		registered := len(fake.registrations)
		fake.mu.Unlock()
		hello := client.HelloAck()
		if sessions >= 2 && resumes >= 1 && regCalls >= 2 && registered == 1 &&
			hello != nil && hello.GetResumed() && hello.GetResumeToken() != firstAck.GetResumeToken() {
			if hello.GetSessionId() != firstSession {
				t.Fatalf("resume success should keep session id: want=%q got=%q", firstSession, hello.GetSessionId())
			}
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("reconnect/resume not converged: sessions=%d resumes=%d regCalls=%d registered=%d hello=%v",
				sessions, resumes, regCalls, registered, hello)
		}
		time.Sleep(20 * time.Millisecond)
	}
	fake.mu.Lock()
	if len(fake.hellos) < 2 || fake.hellos[1].GetResumeSessionId() != firstSession || fake.hellos[1].GetResumeToken() == "" {
		t.Fatalf("second hello did not carry resume credentials: %#v", fake.hellos)
	}
	fake.mu.Unlock()
}
