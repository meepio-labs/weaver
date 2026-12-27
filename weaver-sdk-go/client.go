package weaver

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/protobuf/proto"

	weaverv1 "github.com/meepio-labs/weaver/weaver-sdk-go/gen/weaver/v1"
)

// Client 是 Weaver Go SDK 门面，管理连接、会话、心跳、自动重连、注册跟踪与订阅。
//
// 典型用法：
//
//	opts := weaver.DefaultOptions("127.0.0.1:9090")
//	client, _ := weaver.NewClient(opts)
//	_ = client.Start()
//	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
//	defer cancel()
//	_ = client.WaitReady(ctx)
//	acks, _ := client.Register(ctx, []*weaverv1.InstanceRegistration{...})
//	sub, _ := client.Subscribe(context.Background(), serviceKey)
//	defer sub.Close()
//	defer client.Close()
type Client struct {
	// opts 规范化后的不可变配置。
	opts Options
	// rootCtx 客户端生命周期上下文，Close 时取消。
	rootCtx context.Context
	// cancel 取消 rootCtx。
	cancel context.CancelFunc
	// wg 跟踪后台 goroutine（连接循环、读循环、心跳、订阅流等）。
	wg sync.WaitGroup

	// mu 保护会话状态、生命周期标记、重连游标与 resume 凭据。
	mu sync.Mutex
	// started 是否已调用 Start。
	started bool
	// closed 是否已关闭。
	closed bool
	// session 当前可用会话；nil 表示未就绪或重连中。
	session *sessionConn
	// generation 当前会话代次（每次成功握手递增）。
	generation uint64
	// changeCh 状态变化广播通道：每次会话建立/断开/关闭时关闭并重新创建。
	changeCh chan struct{}
	// endpointIdx 下一次连接尝试使用的 endpoint 下标（轮询）。
	endpointIdx int
	// resumeSessionID 最近一次握手返回的会话 ID，用于重连 Resume。
	resumeSessionID string
	// resumeToken 最近一次握手返回的 resume token；resume 成功时服务端会轮换，必须立即更新。
	resumeToken string

	// regMu 保护 desired registrations（用于断线重连后自动重新注册）。
	regMu sync.Mutex
	// registrations 当前托管的临时实例表：keyID -> 注册载荷。
	registrations map[string]*weaverv1.InstanceRegistration

	// subMu 保护订阅集合。
	subMu sync.Mutex
	// subs 当前活跃订阅，用于客户端关闭时统一释放。
	subs map[*Subscription]struct{}
}

// NewClient 校验配置并创建客户端（尚未连接，需调用 Start 启动后台连接循环）。
func NewClient(opts Options) (*Client, error) {
	normalized, err := opts.normalize()
	if err != nil {
		return nil, err
	}
	ctx, cancel := context.WithCancel(context.Background())
	return &Client{
		opts:          normalized,
		rootCtx:       ctx,
		cancel:        cancel,
		changeCh:      make(chan struct{}),
		registrations: make(map[string]*weaverv1.InstanceRegistration),
		subs:          make(map[*Subscription]struct{}),
	}, nil
}

// Start 启动后台连接/重连循环（非阻塞、幂等）。
// 连接失败不会同步报错，而是后台指数退避重试；需要等待首次就绪请调用 WaitReady。
func (c *Client) Start() error {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.closed {
		return ErrClosed
	}
	if c.started {
		return nil
	}
	c.started = true
	c.wg.Add(1)
	go c.runLoop()
	return nil
}

// WaitReady 等待当前至少有一个可用会话，或上下文结束/客户端关闭。
func (c *Client) WaitReady(ctx context.Context) error {
	if ctx == nil {
		ctx = context.Background()
	}
	for {
		c.mu.Lock()
		if c.closed {
			c.mu.Unlock()
			return ErrClosed
		}
		if !c.started {
			c.mu.Unlock()
			return ErrNotStarted
		}
		if c.session != nil {
			c.mu.Unlock()
			return nil
		}
		ch := c.changeCh
		c.mu.Unlock()
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-c.rootCtx.Done():
			return ErrClosed
		case <-ch:
		}
	}
}

// Ready 返回当前会话是否就绪。
func (c *Client) Ready() bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	return !c.closed && c.session != nil
}

// SessionID 返回当前会话 ID；未就绪时返回空串。
func (c *Client) SessionID() string {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.session == nil {
		return ""
	}
	return c.session.helloAck.GetSessionId()
}

// HelloAck 返回最近一次握手成功的服务端应答（只读）；未就绪时返回 nil。
func (c *Client) HelloAck() *weaverv1.HelloAck {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.session == nil {
		return nil
	}
	return c.session.helloAck
}

// Close 关闭客户端：尽力发送 Close 帧（服务端立即删除临时实例）、取消重连并释放全部资源；幂等。
func (c *Client) Close() error {
	c.mu.Lock()
	if c.closed {
		c.mu.Unlock()
		return nil
	}
	c.closed = true
	sess := c.session
	c.session = nil
	c.signalLocked()
	c.mu.Unlock()

	// 先关闭全部订阅，阻止新的推送/拉取任务，再处理会话与后台循环。
	c.subMu.Lock()
	subs := make([]*Subscription, 0, len(c.subs))
	for sub := range c.subs {
		subs = append(subs, sub)
	}
	c.subMu.Unlock()
	for _, sub := range subs {
		_ = sub.Close()
	}

	if sess != nil {
		_ = sess.sendClose(c.opts.RPCTimeout)
		sess.close()
	}
	c.cancel()
	c.wg.Wait()
	return nil
}

// Register 批量注册临时实例并返回逐实例回执。
//
// 流程：等待会话就绪 -> 按服务端 max_register_batch 拆批 -> 逐批发送 Register 并聚合结果 ->
// 把 accepted 的实例登记到本地托管表，用于断线重连后的自动补注册。
func (c *Client) Register(ctx context.Context, registrations []*weaverv1.InstanceRegistration) ([]*weaverv1.InstanceAck, error) {
	if len(registrations) == 0 {
		return nil, nil
	}
	for i, reg := range registrations {
		if reg == nil {
			return nil, fmt.Errorf("weaver: registration[%d] is nil", i)
		}
	}
	sess, err := c.waitSession(ctx)
	if err != nil {
		return nil, err
	}
	batchSize := sess.maxRegisterBatch()
	results := make([]*weaverv1.InstanceAck, 0, len(registrations))
	for start := 0; start < len(registrations); start += batchSize {
		end := start + batchSize
		if end > len(registrations) {
			end = len(registrations)
		}
		batch := registrations[start:end]
		acks, err := c.registerBatch(ctx, sess, batch)
		if err != nil {
			return results, err
		}
		results = append(results, acks...)
		c.trackRegistrations(batch, acks)
	}
	return results, nil
}

// Deregister 批量注销实例（条件删除由服务端校验会话归属与事件版本）。
func (c *Client) Deregister(ctx context.Context, keys []*weaverv1.InstanceKey) ([]*weaverv1.InstanceAck, error) {
	if len(keys) == 0 {
		return nil, nil
	}
	sess, err := c.waitSession(ctx)
	if err != nil {
		return nil, err
	}
	callCtx, cancel := withDefaultTimeout(ctx, c.opts.RPCTimeout)
	defer cancel()
	resp, err := sess.exchange(callCtx, func(requestID string) *weaverv1.ClientFrame {
		return &weaverv1.ClientFrame{
			Payload: &weaverv1.ClientFrame_DeregisterReq{
				DeregisterReq: &weaverv1.Deregister{
					RequestId:    requestID,
					InstanceKeys: keys,
				},
			},
		}
	})
	if err != nil {
		return nil, err
	}
	ack := resp.GetDeregisterAck()
	if ack == nil {
		return nil, fmt.Errorf("weaver: unexpected response to deregister (expected DeregisterAck)")
	}
	results := ack.GetResults()
	c.untrackDeregistered(keys, results)
	return results, nil
}

// Subscribe 订阅一个服务的完整快照推送，返回订阅句柄。
//
// 参数 ctx 仅控制订阅生命周期：ctx 取消时订阅自动关闭；若只想手动关闭请传 context.Background() 并调用 sub.Close()。
// 首个完整快照到达后会写入 sub.Updates() 通道，随后每次版本更新的完整快照都会投递（最新值覆盖语义）。
func (c *Client) Subscribe(ctx context.Context, serviceKey *weaverv1.ServiceKey) (*Subscription, error) {
	if err := validateServiceKey(serviceKey); err != nil {
		return nil, err
	}
	if ctx == nil {
		ctx = context.Background()
	}
	select {
	case <-ctx.Done():
		return nil, ctx.Err()
	default:
	}
	subCtx, cancel := context.WithCancel(c.rootCtx)
	sub := &Subscription{
		client:     c,
		serviceKey: serviceKey,
		keyID:      serviceKeyID(serviceKey),
		ctx:        subCtx,
		cancel:     cancel,
		updates:    make(chan *Snapshot, 1),
		assembler:  newChunkAssembler(c.opts.MaxSnapshotChunks),
		done:       make(chan struct{}),
	}
	c.mu.Lock()
	if c.closed {
		c.mu.Unlock()
		cancel()
		return nil, ErrClosed
	}
	if !c.started {
		c.mu.Unlock()
		cancel()
		return nil, ErrNotStarted
	}
	c.wg.Add(1)
	c.mu.Unlock()
	c.subMu.Lock()
	c.subs[sub] = struct{}{}
	c.subMu.Unlock()
	go func() {
		defer c.wg.Done()
		sub.run()
	}()
	// 外部 ctx 取消时自动关闭订阅；sub 自己关闭后该 goroutine 随之退出。
	go func() {
		select {
		case <-ctx.Done():
			_ = sub.Close()
		case <-sub.ctx.Done():
		}
	}()
	return sub, nil
}

// FetchServiceSnapshot 主动拉取一次完整服务快照（返回完整重组并校验后的视图）。
func (c *Client) FetchServiceSnapshot(ctx context.Context, serviceKey *weaverv1.ServiceKey) (*Snapshot, error) {
	if err := validateServiceKey(serviceKey); err != nil {
		return nil, err
	}
	sess, err := c.waitSession(ctx)
	if err != nil {
		return nil, err
	}
	return c.fetchSnapshotWithSession(ctx, sess, serviceKey)
}

// waitSession 等待客户端启动且当前会话就绪。
func (c *Client) waitSession(ctx context.Context) (*sessionConn, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	for {
		c.mu.Lock()
		if c.closed {
			c.mu.Unlock()
			return nil, ErrClosed
		}
		if !c.started {
			c.mu.Unlock()
			return nil, ErrNotStarted
		}
		if c.session != nil {
			sess := c.session
			c.mu.Unlock()
			return sess, nil
		}
		ch := c.changeCh
		c.mu.Unlock()
		select {
		case <-ctx.Done():
			return nil, ctx.Err()
		case <-c.rootCtx.Done():
			return nil, ErrClosed
		case <-ch:
		}
	}
}

// sessionForGeneration 返回指定代次的当前会话；代次不匹配或客户端关闭时返回 nil。
func (c *Client) sessionForGeneration(generation uint64) *sessionConn {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.closed || c.session == nil || c.session.generation != generation {
		return nil
	}
	return c.session
}

// signalLocked 广播会话状态变化（调用方必须持有 c.mu）。
func (c *Client) signalLocked() {
	close(c.changeCh)
	c.changeCh = make(chan struct{})
}

// runLoop 后台连接/重连主循环：连接成功则等待会话断开，失败/断开按指数退避重试。
func (c *Client) runLoop() {
	defer c.wg.Done()
	delay := c.opts.ReconnectInitialDelay
	for {
		if c.isClosed() {
			return
		}
		sess, err := c.connectOnce()
		if err != nil {
			if c.isClosed() {
				return
			}
			c.opts.Logger.Debug("weaver go sdk connect failed", "error", err, "retry_in", delay)
			if !sleepCtx(c.rootCtx, delay) {
				return
			}
			delay = nextBackoff(delay, c.opts.ReconnectMaxDelay)
			continue
		}
		delay = c.opts.ReconnectInitialDelay
		c.opts.Logger.Debug("weaver go sdk session established",
			"session_id", sess.helloAck.GetSessionId(),
			"resumed", sess.helloAck.GetResumed(),
			"generation", sess.generation)
		// 重连后自动补注册先前托管的实例；随后启动心跳。
		c.replayRegistrations(sess)
		c.startHeartbeat(sess)

		select {
		case <-sess.down:
		case <-c.rootCtx.Done():
		}
		c.onSessionDown(sess)
		if c.isClosed() {
			return
		}
		c.opts.Logger.Debug("weaver go sdk session closed; reconnecting", "error", sess.err())
		if !sleepCtx(c.rootCtx, c.opts.ReconnectInitialDelay) {
			return
		}
	}
}

// connectOnce 选择下一个 endpoint 建立 gRPC 连接并完成 Hello 握手。
func (c *Client) connectOnce() (*sessionConn, error) {
	c.mu.Lock()
	if c.closed {
		c.mu.Unlock()
		return nil, ErrClosed
	}
	endpoint := c.opts.Endpoints[c.endpointIdx%len(c.opts.Endpoints)]
	c.endpointIdx++
	resumeID := c.resumeSessionID
	resumeToken := c.resumeToken
	c.mu.Unlock()

	conn, err := grpc.NewClient(endpoint, grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		return nil, fmt.Errorf("weaver: create grpc client for %s failed: %w", endpoint, err)
	}
	stub := weaverv1.NewDiscoveryServiceClient(conn)
	sessionCtx, cancel := context.WithCancel(c.rootCtx)
	stream, err := stub.OpenSession(sessionCtx)
	if err != nil {
		cancel()
		_ = conn.Close()
		return nil, err
	}

	hello := &weaverv1.Hello{
		ProtocolVersion: c.opts.ProtocolVersion,
		ClientId:        c.opts.ClientID,
		Capabilities:    append([]weaverv1.Capability(nil), c.opts.Capabilities...),
		ResumeSessionId: resumeID,
		ResumeToken:     resumeToken,
	}
	// 握手超时：取消 sessionCtx 让阻塞的 Send/Recv 返回，避免无限等待。
	timer := time.AfterFunc(c.opts.RPCTimeout, cancel)
	if err := stream.Send(&weaverv1.ClientFrame{
		Payload: &weaverv1.ClientFrame_Hello{Hello: hello},
	}); err != nil {
		timer.Stop()
		cancel()
		_ = conn.Close()
		return nil, err
	}
	frame, err := stream.Recv()
	timer.Stop()
	if err != nil {
		cancel()
		_ = conn.Close()
		return nil, err
	}
	if ef := frame.GetError(); ef != nil {
		cancel()
		_ = conn.Close()
		return nil, errorFromFrame(ef)
	}
	ack := frame.GetHelloAck()
	if ack == nil {
		cancel()
		_ = conn.Close()
		return nil, fmt.Errorf("weaver: expected HelloAck, got %T", frame.GetPayload())
	}
	if code := ack.GetCode(); code != weaverv1.ErrorCode_OK && code != weaverv1.ErrorCode_ERROR_CODE_UNSPECIFIED {
		cancel()
		_ = conn.Close()
		return nil, &RPCError{Code: code, Message: ack.GetMessage()}
	}

	sess := newSessionConn(conn, stub, stream, ack, sessionCtx, cancel)
	c.mu.Lock()
	if c.closed {
		c.mu.Unlock()
		cancel()
		_ = conn.Close()
		return nil, ErrClosed
	}
	// 握手成功后记录最新 resume 凭据：resume 成功时服务端会轮换 token，旧 token 立即失效。
	c.generation++
	sess.generation = c.generation
	c.resumeSessionID = ack.GetSessionId()
	c.resumeToken = ack.GetResumeToken()
	c.session = sess
	c.signalLocked()
	c.mu.Unlock()

	c.wg.Add(1)
	go func() {
		defer c.wg.Done()
		sess.readLoop()
	}()
	return sess, nil
}

// onSessionDown 清理断开的会话并从客户端状态移除，唤醒等待新会话的调用方。
func (c *Client) onSessionDown(sess *sessionConn) {
	c.mu.Lock()
	if c.session == sess {
		c.session = nil
		c.signalLocked()
	}
	c.mu.Unlock()
	sess.close()
}

// isClosed 返回客户端是否已关闭。
func (c *Client) isClosed() bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.closed
}

// registerBatch 在指定会话上发送一批注册请求（调用方保证批量不超过 max_register_batch）。
func (c *Client) registerBatch(ctx context.Context, sess *sessionConn, batch []*weaverv1.InstanceRegistration) ([]*weaverv1.InstanceAck, error) {
	callCtx, cancel := withDefaultTimeout(ctx, c.opts.RPCTimeout)
	defer cancel()
	resp, err := sess.exchange(callCtx, func(requestID string) *weaverv1.ClientFrame {
		return &weaverv1.ClientFrame{
			Payload: &weaverv1.ClientFrame_RegisterReq{
				RegisterReq: &weaverv1.Register{
					RequestId: requestID,
					Instances: batch,
				},
			},
		}
	})
	if err != nil {
		return nil, err
	}
	ack := resp.GetRegisterAck()
	if ack == nil {
		return nil, fmt.Errorf("weaver: unexpected response to register (expected RegisterAck)")
	}
	return ack.GetResults(), nil
}

// trackRegistrations 把 accepted 的注册载荷加入托管表（用于重连补注册）。
func (c *Client) trackRegistrations(batch []*weaverv1.InstanceRegistration, acks []*weaverv1.InstanceAck) {
	if len(acks) != len(batch) {
		return
	}
	c.regMu.Lock()
	defer c.regMu.Unlock()
	for i, ack := range acks {
		if ack != nil && ack.GetAccepted() {
			c.registrations[registrationKeyID(batch[i])] = batch[i]
		}
	}
}

// untrackDeregistered 把成功注销的实例从托管表移除。
func (c *Client) untrackDeregistered(keys []*weaverv1.InstanceKey, acks []*weaverv1.InstanceAck) {
	c.regMu.Lock()
	defer c.regMu.Unlock()
	if len(acks) == len(keys) {
		for i, ack := range acks {
			if ack != nil && ack.GetAccepted() {
				delete(c.registrations, instanceKeyID(keys[i]))
			}
		}
		return
	}
	// 防御性兜底：回执数量异常时移除所有被接受回执携带的键。
	for _, ack := range acks {
		if ack != nil && ack.GetAccepted() && ack.GetKey() != nil {
			delete(c.registrations, instanceKeyID(ack.GetKey()))
		}
	}
}

// replayRegistrations 在会话重连后重新注册所有托管实例；失败仅记录日志，不阻塞重连主流程。
func (c *Client) replayRegistrations(sess *sessionConn) {
	c.regMu.Lock()
	regs := make([]*weaverv1.InstanceRegistration, 0, len(c.registrations))
	for _, reg := range c.registrations {
		regs = append(regs, reg)
	}
	c.regMu.Unlock()
	if len(regs) == 0 {
		return
	}
	batchSize := sess.maxRegisterBatch()
	for start := 0; start < len(regs); start += batchSize {
		if sess.err() != nil || c.isClosed() {
			return
		}
		end := start + batchSize
		if end > len(regs) {
			end = len(regs)
		}
		if _, err := c.registerBatch(c.rootCtx, sess, regs[start:end]); err != nil {
			c.opts.Logger.Debug("weaver go sdk auto re-register failed", "error", err)
			return
		}
	}
}

// startHeartbeat 启动当前会话的心跳循环（按 HelloAck 心跳周期批量上报全部托管实例）。
func (c *Client) startHeartbeat(sess *sessionConn) {
	interval := sess.heartbeatInterval()
	if interval <= 0 {
		interval = c.opts.HeartbeatInterval
	}
	c.wg.Add(1)
	go func() {
		defer c.wg.Done()
		ticker := time.NewTicker(interval)
		defer ticker.Stop()
		for {
			select {
			case <-sess.down:
				return
			case <-c.rootCtx.Done():
				return
			case <-ticker.C:
				c.sendHeartbeat(sess)
			}
		}
	}()
}

// sendHeartbeat 发送一次批量心跳；ack 中返回的 missing_instance_keys 会触发对应实例补注册。
func (c *Client) sendHeartbeat(sess *sessionConn) {
	c.regMu.Lock()
	keys := make([]*weaverv1.InstanceKey, 0, len(c.registrations))
	regs := make(map[string]*weaverv1.InstanceRegistration, len(c.registrations))
	for id, reg := range c.registrations {
		keys = append(keys, registrationInstanceKey(reg))
		regs[id] = reg
	}
	c.regMu.Unlock()

	callCtx, cancel := withDefaultTimeout(c.rootCtx, c.opts.RPCTimeout)
	resp, err := sess.exchange(callCtx, func(requestID string) *weaverv1.ClientFrame {
		return &weaverv1.ClientFrame{
			Payload: &weaverv1.ClientFrame_HeartbeatReq{
				HeartbeatReq: &weaverv1.Heartbeat{
					RequestId:    requestID,
					InstanceKeys: keys,
				},
			},
		}
	})
	cancel()
	if err != nil {
		if sess.err() == nil {
			c.opts.Logger.Debug("weaver go sdk heartbeat failed", "error", err)
		}
		return
	}
	ack := resp.GetHeartbeatAck()
	if ack == nil {
		return
	}
	for _, missing := range ack.GetMissingInstanceKeys() {
		reg := regs[instanceKeyID(missing)]
		if reg == nil {
			continue
		}
		if _, err := c.registerBatch(c.rootCtx, sess, []*weaverv1.InstanceRegistration{reg}); err != nil {
			c.opts.Logger.Debug("weaver go sdk re-register missing instance failed", "error", err)
		}
	}
}

// fetchSnapshotWithSession 在指定会话上执行 FetchServiceSnapshot 并重组校验完整视图。
func (c *Client) fetchSnapshotWithSession(ctx context.Context, sess *sessionConn, serviceKey *weaverv1.ServiceKey) (*Snapshot, error) {
	callCtx, cancel := withDefaultTimeout(ctx, c.opts.RPCTimeout)
	defer cancel()
	stream, err := sess.stub.FetchServiceSnapshot(callCtx, &weaverv1.FetchServiceSnapshotRequest{
		ServiceKey:      serviceKey,
		ProtocolVersion: c.opts.ProtocolVersion,
	})
	if err != nil {
		return nil, err
	}
	assembler := newChunkAssembler(c.opts.MaxSnapshotChunks)
	metaSet := false
	var apRev, cpRev uint64
	var viewDigest string
	for {
		chunk, err := stream.Recv()
		if err == context.Canceled || err == context.DeadlineExceeded {
			return nil, err
		}
		if err != nil {
			if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
				return nil, err
			}
			// io.EOF 或传输错误：若此前未完成重组，统一按快照不完整处理（保留底层错误信息）。
			if !metaSet || assembler.inProgress() {
				return nil, fmt.Errorf("%w: snapshot stream ended before completion: %v", ErrSnapshotIntegrity, err)
			}
			return nil, err
		}
		if !sameServiceKey(serviceKey, chunk.GetServiceKey()) {
			return nil, fmt.Errorf("%w: snapshot chunk service key mismatch", ErrSnapshotIntegrity)
		}
		if !metaSet {
			metaSet = true
			apRev = chunk.GetApRev()
			cpRev = chunk.GetCpRev()
			viewDigest = chunk.GetViewDigest()
		} else if apRev != chunk.GetApRev() || cpRev != chunk.GetCpRev() || viewDigest != chunk.GetViewDigest() {
			return nil, fmt.Errorf("%w: inconsistent snapshot version/digest across chunks", ErrSnapshotIntegrity)
		}
		payload, err := assembler.addChunk(chunk.GetSnapshotId(), chunk.GetChunkIndex(), chunk.GetChunkCount(),
			chunk.GetChecksum(), chunk.GetPayload())
		if err != nil {
			return nil, err
		}
		if payload == nil {
			continue
		}
		var view weaverv1.ServiceView
		if err := proto.Unmarshal(payload, &view); err != nil {
			return nil, fmt.Errorf("%w: decode ServiceView failed: %v", ErrSnapshotIntegrity, err)
		}
		if !sameServiceKey(serviceKey, view.GetServiceKey()) {
			return nil, fmt.Errorf("%w: snapshot payload service key mismatch", ErrSnapshotIntegrity)
		}
		return &Snapshot{View: &view, APRev: apRev, CPRev: cpRev, ViewDigest: viewDigest}, nil
	}
}

// registrationInstanceKey 从注册载荷构造实例键（用于心跳与本地托管表键）。
func registrationInstanceKey(reg *weaverv1.InstanceRegistration) *weaverv1.InstanceKey {
	return &weaverv1.InstanceKey{
		ServiceKey: reg.GetServiceKey(),
		Host:       reg.GetHost(),
		Port:       reg.GetPort(),
	}
}

// registrationKeyID 返回托管注册表的内部键（服务键 + 端点）。
func registrationKeyID(reg *weaverv1.InstanceRegistration) string {
	return instanceKeyID(registrationInstanceKey(reg))
}

// instanceKeyID 返回实例键的内部字符串形式。
func instanceKeyID(key *weaverv1.InstanceKey) string {
	if key == nil {
		return ""
	}
	return fmt.Sprintf("%s@%s:%d", serviceKeyID(key.GetServiceKey()), key.GetHost(), key.GetPort())
}

// withDefaultTimeout 在调用方未设置截止时间时附加默认 RPC 超时；已有 deadline 则原样使用。
func withDefaultTimeout(ctx context.Context, timeout time.Duration) (context.Context, context.CancelFunc) {
	if ctx == nil {
		ctx = context.Background()
	}
	if _, ok := ctx.Deadline(); ok {
		return ctx, func() {}
	}
	return context.WithTimeout(ctx, timeout)
}

// nextBackoff 计算下一次退避（指数增长并封顶）。
func nextBackoff(current, max time.Duration) time.Duration {
	if current <= 0 {
		current = DefaultReconnectInitialDelay
	}
	next := current * 2
	if next > max {
		next = max
	}
	return next
}

// sleepCtx 睡眠指定时长；上下文取消时提前返回 false。
func sleepCtx(ctx context.Context, delay time.Duration) bool {
	if delay <= 0 {
		return ctx.Err() == nil
	}
	timer := time.NewTimer(delay)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return false
	case <-timer.C:
		return true
	}
}
