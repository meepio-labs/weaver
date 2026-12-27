package com.meepio.middleware.weaver.common.error;

/**
 * 与传输层无关的状态名集合，由 {@code GrpcErrorMapper} 1:1 映射为 gRPC {@code Status.Code}。
 *
 * <p>业务错误码 {@code ErrorCode} 引用本枚举而非直接依赖 gRPC 类型，保证 common-core 不引入传输依赖。</p>
 */
public enum TransportStatus {
    /** 成功 */
    OK,
    /** 参数非法（不重试） */
    INVALID_ARGUMENT,
    /** 未认证（不重试） */
    UNAUTHENTICATED,
    /** 无权限（不重试） */
    PERMISSION_DENIED,
    /** 资源耗尽，含配额/限流/过载 */
    RESOURCE_EXHAUSTED,
    /** 目标不存在 */
    NOT_FOUND,
    /** 能力未实现或协议版本不支持 */
    UNIMPLEMENTED,
    /** 并发冲突/非 Leader，可重试 */
    ABORTED,
    /** 服务暂不可用，可重试 */
    UNAVAILABLE,
    /** 超时，可重试 */
    DEADLINE_EXCEEDED,
    /** 已存在（幂等冲突） */
    ALREADY_EXISTS,
    /** 内部错误 */
    INTERNAL,
    /** 前置条件失败（如 EPOCH_ROLLBACK，不重试） */
    FAILED_PRECONDITION
}
