package weaver

import (
	"context"
	"fmt"
	"sync"

	"google.golang.org/protobuf/proto"

	weaverv1 "github.com/meepio-labs/weaver/weaver-sdk-go/gen/weaver/v1"
)

// Subscription 表示一个服务的推送订阅句柄。
//
// 语义对齐 Java SDK：
//   - 首帧始终是完整快照（可能由多个 SnapshotFrame 分片组成，按 snapshot_id 重组并校验 SHA-256）；
//   - 版本二元组 (apRev, cpRev) 只在当前连接代次内有效；重连/换代会清空基线并重新建立；
//   - 版本不新于当前基线的分片整帧丢弃；
//   - 收到 need_snapshot=true、DELTA 帧、未知帧或分片损坏时，回退调用 FetchServiceSnapshot 拉取完整快照；
//   - 通道 Updates() 为最新值覆盖语义（容量 1），消费方读取到的始终是当时最新快照，不阻塞服务端推送处理。
type Subscription struct {
	// client 所属客户端。
	client *Client
	// serviceKey 订阅的服务键（不可变副本）。
	serviceKey *weaverv1.ServiceKey
	// keyID 服务键内部标识（日志/指标用）。
	keyID string
	// ctx 订阅上下文（Close 或客户端关闭时取消，用于中止流与异步拉取）。
	ctx context.Context
	// cancel 取消订阅上下文。
	cancel context.CancelFunc
	// done 订阅主循环退出信号。
	done chan struct{}

	// mu 保护以下字段与 updates 通道的发送/关闭。
	mu sync.Mutex
	// closed 订阅是否已关闭。
	closed bool
	// updates 最新快照通知通道（容量 1）。
	updates chan *Snapshot
	// latest 当前最新已应用快照（连接代次内）。
	latest *Snapshot
	// latestGeneration 当前基线所属连接代次。
	latestGeneration uint64
	// assembler 当前推送流使用的快照分片重组器（仅流处理 goroutine 访问）。
	assembler *chunkAssembler
	// fetchRunning 是否已有在途完整快照拉取（single-flight）。
	fetchRunning bool
	// receivedFrame 当前流是否已收到有效推送帧（用于重置流重试退避，避免长连接偶发断开后长时间退避）。
	receivedFrame bool
}

// Updates 返回快照更新通道；调用方应持续读取或使用 select 消费。
// 通道在订阅关闭时关闭；若消费较慢，中间版本会被最新版本覆盖（快照语义本就只需最新值）。
func (s *Subscription) Updates() <-chan *Snapshot {
	return s.updates
}

// Latest 返回当前最新快照；尚无快照时返回 nil。
func (s *Subscription) Latest() *Snapshot {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.latest
}

// Close 关闭订阅并释放推送流与后台拉取；幂等。
func (s *Subscription) Close() error {
	s.mu.Lock()
	if s.closed {
		s.mu.Unlock()
		return nil
	}
	s.closed = true
	close(s.updates)
	s.mu.Unlock()
	s.cancel()
	s.client.removeSubscription(s)
	return nil
}

// isClosed 返回订阅是否已关闭。
func (s *Subscription) isClosed() bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.closed
}

// removeSubscription 从客户端活跃订阅集合移除。
func (c *Client) removeSubscription(sub *Subscription) {
	c.subMu.Lock()
	delete(c.subs, sub)
	c.subMu.Unlock()
}

// run 订阅主循环：等待会话就绪 -> 建立 Subscribe 流 -> 处理推送直至流结束/取消 -> 退避重试。
func (s *Subscription) run() {
	defer close(s.done)
	backoff := s.client.opts.ReconnectInitialDelay
	for {
		if s.isClosed() {
			return
		}
		sess, err := s.client.waitSession(s.ctx)
		if err != nil {
			return
		}
		s.prepareStream(sess.generation)
		err = s.streamOnce(sess)
		if s.isClosed() || s.client.isClosed() || s.ctx.Err() != nil {
			return
		}
		// 连接代次已切换：无需等待退避，立刻在新连接上重建订阅并以新基线开始。
		if s.client.sessionForGeneration(sess.generation) == nil {
			backoff = s.client.opts.ReconnectInitialDelay
			continue
		}
		s.client.opts.Logger.Debug("weaver go sdk subscribe stream ended",
			"service", s.keyID, "generation", sess.generation, "error", err)
		// 收到过有效帧说明连接曾正常工作，退避从初始值重新开始。
		gotFrame := s.takeReceivedFrame()
		if gotFrame {
			backoff = s.client.opts.ReconnectInitialDelay
		}
		if !sleepCtx(s.ctx, backoff) {
			return
		}
		if !gotFrame {
			backoff = nextBackoff(backoff, s.client.opts.ReconnectMaxDelay)
		}
	}
}

// prepareStream 在开启新流前重置分片重组器；若连接代次变化则同时丢弃旧版本基线。
func (s *Subscription) prepareStream(generation uint64) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return
	}
	s.assembler.reset()
	s.receivedFrame = false
	if s.latestGeneration != generation {
		// 连接切换后旧版本二元组失效，必须以新连接首帧快照重建基线。
		s.latest = nil
		s.latestGeneration = generation
	}
}

// takeReceivedFrame 读取并清空当前流的有效帧标记。
func (s *Subscription) takeReceivedFrame() bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	got := s.receivedFrame
	s.receivedFrame = false
	return got
}

// streamOnce 在当前会话上打开一条 Subscribe 流并持续处理推送帧，直到流结束或出错。
func (s *Subscription) streamOnce(sess *sessionConn) error {
	s.mu.Lock()
	if s.closed {
		s.mu.Unlock()
		return ErrClosed
	}
	request := &weaverv1.SubscribeRequest{
		ServiceKey:      s.serviceKey,
		ProtocolVersion: s.client.opts.ProtocolVersion,
		// 当前服务端固定 SNAPSHOT_ONLY；DELTA 默认关闭，不请求增量模式。
		PushMode: weaverv1.PushMode_SNAPSHOT_ONLY,
		ClientId: s.client.opts.ClientID,
	}
	// 同一连接代次内重建流时上报已知版本，便于服务端裁剪；基线为空时保持 0。
	if s.latest != nil && s.latestGeneration == sess.generation {
		request.KnownApRev = s.latest.APRev
		request.KnownCpRev = s.latest.CPRev
	}
	s.mu.Unlock()

	stream, err := sess.stub.Subscribe(s.ctx, request)
	if err != nil {
		return err
	}
	for {
		push, err := stream.Recv()
		if err != nil {
			return err
		}
		s.handlePush(sess.generation, push)
	}
}

// handlePush 处理单个 ServicePush 帧（流回调 goroutine 内执行）。
func (s *Subscription) handlePush(generation uint64, push *weaverv1.ServicePush) {
	s.mu.Lock()
	s.receivedFrame = true
	s.mu.Unlock()
	if push == nil {
		s.triggerFetch(generation)
		return
	}
	if !sameServiceKey(s.serviceKey, push.GetServiceKey()) {
		s.client.opts.Logger.Debug("weaver go sdk ignore push for mismatched service key",
			"expected", s.keyID, "actual", serviceKeyID(push.GetServiceKey()))
		return
	}
	// need_snapshot 通知、DELTA（当前未实现）或非完整快照类型：回退完整快照拉取。
	if push.GetNeedSnapshot() || push.GetPushType() == weaverv1.PushType_DELTA ||
		push.GetPushType() != weaverv1.PushType_SNAPSHOT {
		s.triggerFetch(generation)
		return
	}
	snapshotFrame := push.GetSnapshot()
	if snapshotFrame == nil {
		s.triggerFetch(generation)
		return
	}

	// 版本过滤：旧版本或重复版本的整帧直接丢弃，避免重置正在进行的更新快照重组。
	s.mu.Lock()
	if s.closed || s.latestGeneration != generation {
		s.mu.Unlock()
		return
	}
	if s.latest != nil && compareVersion(push.GetApRev(), push.GetCpRev(), s.latest.APRev, s.latest.CPRev) <= 0 {
		s.mu.Unlock()
		return
	}
	payload, err := s.assembler.addChunk(snapshotFrame.GetSnapshotId(), snapshotFrame.GetChunkIndex(),
		snapshotFrame.GetChunkCount(), snapshotFrame.GetChecksum(), snapshotFrame.GetPayload())
	if err != nil {
		s.assembler.reset()
		s.mu.Unlock()
		s.client.opts.Logger.Debug("weaver go sdk snapshot chunk invalid; fallback to full fetch",
			"service", s.keyID, "error", err)
		s.triggerFetch(generation)
		return
	}
	s.mu.Unlock()
	if payload == nil {
		return
	}

	var view weaverv1.ServiceView
	if err := proto.Unmarshal(payload, &view); err != nil {
		s.client.opts.Logger.Debug("weaver go sdk snapshot decode failed; fallback to full fetch",
			"service", s.keyID, "error", err)
		s.triggerFetch(generation)
		return
	}
	if !sameServiceKey(s.serviceKey, view.GetServiceKey()) {
		s.client.opts.Logger.Debug("weaver go sdk snapshot payload service key mismatch; fallback to full fetch",
			"service", s.keyID)
		s.triggerFetch(generation)
		return
	}
	s.applySnapshot(generation, &Snapshot{
		View:       &view,
		APRev:      push.GetApRev(),
		CPRev:      push.GetCpRev(),
		ViewDigest: push.GetViewDigest(),
	})
}

// applySnapshot 按版本单调性应用完整快照并向消费通道投递最新值。
func (s *Subscription) applySnapshot(generation uint64, snapshot *Snapshot) bool {
	if snapshot == nil {
		return false
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed || s.latestGeneration != generation {
		return false
	}
	if s.latest != nil && compareVersion(snapshot.APRev, snapshot.CPRev, s.latest.APRev, s.latest.CPRev) <= 0 {
		return false
	}
	s.latest = snapshot
	// 最新值覆盖语义：通道满时丢弃旧未消费值再写入，绝不阻塞推送处理。
	select {
	case s.updates <- snapshot:
	default:
		select {
		case <-s.updates:
		default:
		}
		select {
		case s.updates <- snapshot:
		default:
		}
	}
	return true
}

// triggerFetch 异步触发一次完整快照拉取（single-flight + 指数退避重试），防止重复拉取风暴。
func (s *Subscription) triggerFetch(generation uint64) {
	s.mu.Lock()
	if s.closed || s.latestGeneration != generation || s.fetchRunning {
		s.mu.Unlock()
		return
	}
	s.fetchRunning = true
	s.mu.Unlock()

	go func() {
		defer func() {
			s.mu.Lock()
			s.fetchRunning = false
			s.mu.Unlock()
		}()
		backoff := s.client.opts.ReconnectInitialDelay
		for {
			if s.isClosed() {
				return
			}
			sess := s.client.sessionForGeneration(generation)
			if sess == nil {
				// 连接已切换：新连接的首帧快照会重建基线，无需继续旧代次拉取。
				return
			}
			ctx, cancel := withDefaultTimeout(s.ctx, s.client.opts.RPCTimeout)
			snapshot, err := s.client.fetchSnapshotWithSession(ctx, sess, s.serviceKey)
			cancel()
			if err == nil {
				s.applySnapshot(generation, snapshot)
				return
			}
			if s.ctx.Err() != nil {
				return
			}
			s.client.opts.Logger.Debug("weaver go sdk snapshot fetch failed",
				"service", s.keyID, "error", fmt.Sprint(err))
			if !sleepCtx(s.ctx, backoff) {
				return
			}
			backoff = nextBackoff(backoff, s.client.opts.ReconnectMaxDelay)
		}
	}()
}
