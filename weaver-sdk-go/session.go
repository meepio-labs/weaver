package weaver

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"time"

	"google.golang.org/grpc"

	weaverv1 "github.com/meepio-labs/weaver/weaver-sdk-go/gen/weaver/v1"
)

// pendingResult 是在途请求的应答结果；err 非空表示连接断开或服务端 ErrorFrame。
type pendingResult struct {
	frame *weaverv1.ServerFrame
	err   error
}

// sessionConn 表示一条已握手成功的 OpenSession 双向流及其连接资源。
//
// 并发模型：
//   - Send 通过 sendMu 串行化（gRPC stream 不支持并发 Send）；
//   - 读侧由 readLoop 独占调用 Recv，按 requestId 分发 RegisterAck/DeregisterAck/HeartbeatAck；
//   - pending 表通过 pendingMu 保护；连接断开或收到无 requestId 的 ErrorFrame 时失败全部在途请求；
//   - down 通道只关闭一次，用于通知等待者（主循环、心跳、订阅、在途请求）。
type sessionConn struct {
	// generation 连接代次（客户端每次成功握手递增）；用于丢弃旧连接的迟到回调与版本基线。
	generation uint64
	// conn 底层 gRPC 连接。
	conn *grpc.ClientConn
	// stub 绑定该连接的 DiscoveryService 客户端桩。
	stub weaverv1.DiscoveryServiceClient
	// stream 当前 OpenSession 双向流。
	stream grpc.BidiStreamingClient[weaverv1.ClientFrame, weaverv1.ServerFrame]
	// helloAck 握手成功返回的服务端参数（会话 ID、心跳周期、批大小等）。
	helloAck *weaverv1.HelloAck
	// ctx 会话上下文（客户端关闭或会话失败时取消）。
	ctx context.Context
	// cancel 取消会话上下文。
	cancel context.CancelFunc
	// sendMu 串行化 stream.Send。
	sendMu sync.Mutex
	// pendingMu 保护 pending 表。
	pendingMu sync.Mutex
	// pending 在途请求表：requestId -> 应答通道。
	pending map[string]chan pendingResult
	// seq 请求编号序列（单调递增）。
	seq atomic.Uint64
	// downOnce 保证 down 通道与错误只设置一次。
	downOnce sync.Once
	// down 连接不可用信号。
	down chan struct{}
	// errMu 保护 downErr。
	errMu sync.Mutex
	// downErr 记录导致会话失败的原因。
	downErr error
	// closeOnce 保证底层连接资源只释放一次。
	closeOnce sync.Once
}

// newSessionConn 构造会话连接对象（握手已在调用方完成）。
func newSessionConn(conn *grpc.ClientConn, stub weaverv1.DiscoveryServiceClient,
	stream grpc.BidiStreamingClient[weaverv1.ClientFrame, weaverv1.ServerFrame],
	helloAck *weaverv1.HelloAck, ctx context.Context, cancel context.CancelFunc) *sessionConn {
	return &sessionConn{
		conn:     conn,
		stub:     stub,
		stream:   stream,
		helloAck: helloAck,
		ctx:      ctx,
		cancel:   cancel,
		pending:  make(map[string]chan pendingResult),
		down:     make(chan struct{}),
	}
}

// maxRegisterBatch 返回服务端允许的单帧最大注册条数；非法时回落 1000。
func (s *sessionConn) maxRegisterBatch() int {
	if s.helloAck.GetMaxRegisterBatch() > 0 {
		return int(s.helloAck.GetMaxRegisterBatch())
	}
	return 1000
}

// heartbeatInterval 返回服务端建议的心跳周期；非法时交给调用方使用兜底值。
func (s *sessionConn) heartbeatInterval() time.Duration {
	if s.helloAck.GetHeartbeatIntervalMs() > 0 {
		return time.Duration(s.helloAck.GetHeartbeatIntervalMs()) * time.Millisecond
	}
	return 0
}

// send 串行发送一个客户端帧；会话已断开或发送失败时返回错误并标记失败。
func (s *sessionConn) send(frame *weaverv1.ClientFrame) error {
	select {
	case <-s.down:
		return s.err()
	default:
	}
	s.sendMu.Lock()
	defer s.sendMu.Unlock()
	select {
	case <-s.down:
		return s.err()
	default:
	}
	if err := s.stream.Send(frame); err != nil {
		s.fail(err)
		return err
	}
	return nil
}

// sendClose 尽力发送 Close 帧（显式关闭会立即删除会话名下临时实例）；带超时避免阻塞关闭流程。
func (s *sessionConn) sendClose(timeout time.Duration) error {
	done := make(chan error, 1)
	go func() {
		done <- s.send(&weaverv1.ClientFrame{
			Payload: &weaverv1.ClientFrame_Close{Close: &weaverv1.Close{}},
		})
	}()
	select {
	case err := <-done:
		return err
	case <-time.After(timeout):
		return context.DeadlineExceeded
	}
}

// exchange 发送带 requestId 的请求帧并等待对应应答。
//
// 局部流程：生成 requestId -> 登记 pending -> 发送 -> 等待应答/上下文取消/会话断开 -> 清理 pending。
func (s *sessionConn) exchange(ctx context.Context, build func(requestID string) *weaverv1.ClientFrame) (*weaverv1.ServerFrame, error) {
	requestID := fmt.Sprintf("go-%d", s.seq.Add(1))
	frame := build(requestID)
	if frame == nil {
		return nil, errors.New("weaver: nil client frame")
	}
	ch := make(chan pendingResult, 1)
	s.pendingMu.Lock()
	select {
	case <-s.down:
		s.pendingMu.Unlock()
		return nil, s.err()
	default:
	}
	s.pending[requestID] = ch
	s.pendingMu.Unlock()
	defer s.removePending(requestID)

	if err := s.send(frame); err != nil {
		return nil, err
	}
	select {
	case res := <-ch:
		if res.err != nil {
			return nil, res.err
		}
		return res.frame, nil
	case <-ctx.Done():
		return nil, fmt.Errorf("weaver: request %s failed: %w", requestID, ctx.Err())
	case <-s.down:
		return nil, s.err()
	}
}

// removePending 从在途表移除指定 requestId（幂等）。
func (s *sessionConn) removePending(requestID string) {
	s.pendingMu.Lock()
	delete(s.pending, requestID)
	s.pendingMu.Unlock()
}

// completePending 按 requestId 完成等待中的请求；找不到说明已超时或连接已清理，直接忽略。
func (s *sessionConn) completePending(requestID string, frame *weaverv1.ServerFrame) {
	if requestID == "" {
		return
	}
	s.pendingMu.Lock()
	ch := s.pending[requestID]
	if ch != nil {
		delete(s.pending, requestID)
	}
	s.pendingMu.Unlock()
	if ch != nil {
		select {
		case ch <- pendingResult{frame: frame}:
		default:
		}
	}
}

// failAllPending 以给定错误失败全部在途请求并清空表。
func (s *sessionConn) failAllPending(err error) {
	s.pendingMu.Lock()
	pending := s.pending
	s.pending = make(map[string]chan pendingResult)
	s.pendingMu.Unlock()
	for _, ch := range pending {
		select {
		case ch <- pendingResult{err: err}:
		default:
		}
	}
}

// fail 标记会话失败（幂等）：记录原因、关闭 down、失败在途请求并取消会话上下文。
func (s *sessionConn) fail(err error) {
	if err == nil {
		err = errors.New("weaver: session stream closed")
	}
	s.downOnce.Do(func() {
		s.errMu.Lock()
		s.downErr = err
		s.errMu.Unlock()
		close(s.down)
		s.failAllPending(err)
		s.cancel()
	})
}

// err 返回会话失败原因；未失败时返回 nil。
func (s *sessionConn) err() error {
	s.errMu.Lock()
	defer s.errMu.Unlock()
	return s.downErr
}

// close 释放底层连接资源（幂等）。
func (s *sessionConn) close() {
	s.closeOnce.Do(func() {
		s.cancel()
		_ = s.conn.Close()
	})
}

// readLoop 独占读取 OpenSession 流上的 ServerFrame 并分发。
// 遇到流错误/EOF 时标记会话失败；ErrorFrame 无 requestId，失败当前全部在途请求但保持流存活。
func (s *sessionConn) readLoop() {
	for {
		frame, err := s.stream.Recv()
		if err != nil {
			s.fail(err)
			return
		}
		if frame == nil {
			continue
		}
		if ack := frame.GetRegisterAck(); ack != nil {
			s.completePending(ack.GetRequestId(), frame)
			continue
		}
		if ack := frame.GetDeregisterAck(); ack != nil {
			s.completePending(ack.GetRequestId(), frame)
			continue
		}
		if ack := frame.GetHeartbeatAck(); ack != nil {
			s.completePending(ack.GetRequestId(), frame)
			continue
		}
		if ef := frame.GetError(); ef != nil {
			// ErrorFrame 不携带 requestId：与 Java SDK 一致，失败全部在途请求；
			// 非致命 ErrorFrame 不会关闭流，后续请求仍可继续。
			s.failAllPending(errorFromFrame(ef))
			continue
		}
		// 握手完成后不应再出现 HelloAck；忽略未知/意外帧，避免影响连接。
	}
}
