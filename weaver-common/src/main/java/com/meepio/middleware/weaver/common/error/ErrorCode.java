package com.meepio.middleware.weaver.common.error;

/**
 * 权威业务错误码及其唯一的传输层映射与重试策略（设计 §20.3）。
 *
 * <p>约束：业务分支不得自行发明状态码或重试策略；所有错误必须落到本枚举，
 * 由 {@code GrpcErrorMapper} 统一映射为 gRPC Status，管理 HTTP 适配层也基于本枚举映射。</p>
 */
public enum ErrorCode {
    /** 成功 */
    OK(TransportStatus.OK, false),
    /** 参数非法/格式错误，不重试 */
    INVALID_ARGUMENT(TransportStatus.INVALID_ARGUMENT, false),
    /** 未通过认证，不重试 */
    UNAUTHENTICATED(TransportStatus.UNAUTHENTICATED, false),
    /** 无操作权限，不重试 */
    PERMISSION_DENIED(TransportStatus.PERMISSION_DENIED, false),
    /** 超出配额，不自动重试（需业务侧处理） */
    QUOTA_EXCEEDED(TransportStatus.RESOURCE_EXHAUSTED, false),
    /** 目标资源不存在（管理面按服务/实例/会话标识查询未命中），不重试 */
    NOT_FOUND(TransportStatus.NOT_FOUND, false),
    /** 会话不存在；保留给流建立后的帧引用失效会话，不用于 resume 失败路径 */
    SESSION_NOT_FOUND(TransportStatus.NOT_FOUND, false),
    /** 会话已过期/未激活，不重试（SDK 应重新 hello 建会话） */
    SESSION_EXPIRED(TransportStatus.NOT_FOUND, false),
    /** 协议版本不支持，不重试 */
    UNSUPPORTED_VERSION(TransportStatus.UNIMPLEMENTED, false),
    /** 当前节点不是 Raft Leader，可重试（由客户端/代理转发到 Leader） */
    NOT_LEADER(TransportStatus.ABORTED, true),
    /** 暂时无法确定 Leader，可重试 */
    LEADER_UNKNOWN(TransportStatus.UNAVAILABLE, true),
    /** 请求超时，可重试 */
    TIMEOUT(TransportStatus.DEADLINE_EXCEEDED, true),
    /** 相同幂等键但请求内容不一致，不重试 */
    IDEMPOTENCY_CONFLICT(TransportStatus.ALREADY_EXISTS, false),
    /** 服务过载，可重试（建议退避） */
    OVERLOADED(TransportStatus.RESOURCE_EXHAUSTED, true),
    /** 被限流，可重试（按 retryAfterMs 退避） */
    RATE_LIMITED(TransportStatus.RESOURCE_EXHAUSTED, true),
    /** 功能未实现，不重试 */
    UNSUPPORTED(TransportStatus.UNIMPLEMENTED, false),
    /** 依赖不可用，可重试 */
    UNAVAILABLE(TransportStatus.UNAVAILABLE, true),
    /** 内部错误，不自动重试 */
    INTERNAL(TransportStatus.INTERNAL, false),
    /** 节点 epoch 回退（dataDir 丢失等），不重试；运维需换新 nodeId 重新加入 */
    EPOCH_ROLLBACK(TransportStatus.FAILED_PRECONDITION, false);

    /** 传输层无关状态，由 gRPC/HTTP 适配层统一映射。 */
    private final TransportStatus transportStatus;
    /** 是否允许客户端按错误码语义重试（具体退避由调用方策略决定）。 */
    private final boolean retryable;

    ErrorCode(TransportStatus transportStatus, boolean retryable) {
        this.transportStatus = transportStatus;
        this.retryable = retryable;
    }

    /** @return 传输层无关状态 */
    public TransportStatus transportStatus() {
        return transportStatus;
    }

    /** @return 是否可重试 */
    public boolean retryable() {
        return retryable;
    }
}
