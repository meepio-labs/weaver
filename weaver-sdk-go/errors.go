package weaver

import (
	"errors"
	"fmt"

	weaverv1 "github.com/meepio-labs/weaver/weaver-sdk-go/gen/weaver/v1"
)

var (
	// ErrClosed 客户端或订阅已关闭。
	ErrClosed = errors.New("weaver: client is closed")
	// ErrNotReady 当前没有可用会话（尚未首次连接成功或正在重连）。
	ErrNotReady = errors.New("weaver: session is not ready")
	// ErrNotStarted 客户端尚未调用 Start。
	ErrNotStarted = errors.New("weaver: client is not started")
	// ErrSnapshotIntegrity 快照分片/校验和/负载不完整或损坏。
	ErrSnapshotIntegrity = errors.New("weaver: snapshot integrity error")
)

// RPCError 表示服务端 ErrorFrame 或业务级错误码返回的错误。
// Code 与 proto ErrorCode 对齐，调用方可据此判断 NOT_LEADER/EPOCH_ROLLBACK/OVERLOADED 等语义。
type RPCError struct {
	// Code 业务错误码。
	Code weaverv1.ErrorCode
	// Message 服务端错误描述。
	Message string
	// Retryable 服务端建议是否可重试。
	Retryable bool
	// RetryAfterMs 建议重试等待毫秒数（0 表示未给出）。
	RetryAfterMs uint32
	// LeaderHint 可选 leader 提示（CP 相关错误可能携带）。
	LeaderHint string
}

// Error 实现 error 接口。
func (e *RPCError) Error() string {
	if e == nil {
		return "<nil>"
	}
	return fmt.Sprintf("weaver rpc error: code=%s message=%s", e.Code.String(), e.Message)
}

// errorFromFrame 把服务端 ErrorFrame 转为 RPCError。
func errorFromFrame(frame *weaverv1.ErrorFrame) *RPCError {
	if frame == nil {
		return &RPCError{Code: weaverv1.ErrorCode_INTERNAL, Message: "empty error frame"}
	}
	return &RPCError{
		Code:         frame.GetCode(),
		Message:      frame.GetMessage(),
		Retryable:    frame.GetRetryable(),
		RetryAfterMs: frame.GetRetryAfterMs(),
		LeaderHint:   frame.GetLeaderHint(),
	}
}

// IsRetryable 判断错误是否属于可重试类别（错误帧显式 retryable 或传输不可用/过载/限流）。
func IsRetryable(err error) bool {
	if err == nil {
		return false
	}
	var rpcErr *RPCError
	if errors.As(err, &rpcErr) {
		if rpcErr.Retryable {
			return true
		}
		switch rpcErr.Code {
		case weaverv1.ErrorCode_OVERLOADED, weaverv1.ErrorCode_RATE_LIMITED,
			weaverv1.ErrorCode_UNAVAILABLE, weaverv1.ErrorCode_TIMEOUT,
			weaverv1.ErrorCode_NOT_LEADER, weaverv1.ErrorCode_LEADER_UNKNOWN:
			return true
		}
	}
	return false
}
