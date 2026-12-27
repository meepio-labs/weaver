package com.meepio.middleware.weaver.server.grpc.policy;

import com.meepio.middleware.weaver.common.error.ErrorCode;

import java.util.Objects;

/**
 * 数据面策略校验结论（不可变值对象）。
 *
 * @since 0.1.0
 */
public final class PolicyDecision {
    /** 是否允许。 */
    private final boolean allowed;
    /** 拒绝时的权威错误码；允许时为 {@link ErrorCode#OK}。 */
    private final ErrorCode code;
    /** 拒绝说明；允许时为空串。 */
    private final String message;

    private PolicyDecision(boolean allowed, ErrorCode code, String message) {
        this.allowed = allowed;
        this.code = Objects.requireNonNull(code, "code");
        this.message = message == null ? "" : message;
    }

    /** @return 允许结论 */
    public static PolicyDecision allow() {
        return new PolicyDecision(true, ErrorCode.OK, "");
    }

    /**
     * 构造拒绝结论。
     *
     * @param code    权威错误码，不能为空且不能为 OK
     * @param message 可读拒绝原因
     * @return 拒绝结论
     */
    public static PolicyDecision deny(ErrorCode code, String message) {
        if (code == null || code == ErrorCode.OK) {
            throw new IllegalArgumentException("deny code must be a non-OK ErrorCode");
        }
        return new PolicyDecision(false, code, message);
    }

    /** @return 是否允许 */
    public boolean allowed() {
        return allowed;
    }

    /** @return 错误码（允许时为 OK） */
    public ErrorCode code() {
        return code;
    }

    /** @return 说明（允许时为空串） */
    public String message() {
        return message;
    }
}
