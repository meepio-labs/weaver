package com.meepio.middleware.weaver.common.error;

import java.util.Objects;

/**
 * 不可变的业务错误信息，携带权威错误码、人类可读描述与建议重试等待时间。
 *
 * <p>通常由 {@link ErrorCode} 构造，再经 {@code GrpcErrorMapper} 映射为传输层状态；
 * 也可直接放入 {@link RegistryException} 抛出。</p>
 */
public final class ErrorInfo {
    /** 权威业务错误码，决定传输层映射与是否可重试。 */
    private final ErrorCode code;
    /** 错误描述，null 归一化为空串，避免下游判空。 */
    private final String message;
    /** 建议重试等待毫秒数，0 表示未指定；负数钳制为 0。 */
    private final long retryAfterMs;

    private ErrorInfo(ErrorCode code, String message, long retryAfterMs) {
        this.code = Objects.requireNonNull(code, "code");
        // 统一空描述为 ""，GrpcErrorMapper 可据此决定是否附加 description。
        this.message = message == null ? "" : message;
        // 重试等待时间不允许为负。
        this.retryAfterMs = Math.max(0L, retryAfterMs);
    }

    /**
     * 创建不指定重试等待时间的错误。
     *
     * @param code    权威错误码
     * @param message 错误描述，可为 null
     * @return 错误信息
     */
    public static ErrorInfo of(ErrorCode code, String message) {
        return new ErrorInfo(code, message, 0L);
    }

    /**
     * 创建带重试等待建议的错误。
     *
     * @param code         权威错误码
     * @param message      错误描述，可为 null
     * @param retryAfterMs 建议等待毫秒数，负数按 0 处理
     * @return 错误信息
     */
    public static ErrorInfo of(ErrorCode code, String message, long retryAfterMs) {
        return new ErrorInfo(code, message, retryAfterMs);
    }

    /** @return 权威业务错误码 */
    public ErrorCode code() {
        return code;
    }

    /** @return 错误描述（可能为空串，不为 null） */
    public String message() {
        return message;
    }

    /** @return 建议重试等待毫秒数 */
    public long retryAfterMs() {
        return retryAfterMs;
    }

    /** @return 是否允许重试，完全由 {@link ErrorCode#retryable()} 决定 */
    public boolean retryable() {
        return code.retryable();
    }
}
