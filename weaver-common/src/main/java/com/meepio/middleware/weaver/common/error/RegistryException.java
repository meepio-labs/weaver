package com.meepio.middleware.weaver.common.error;

/**
 * 携带权威 {@link ErrorInfo} 的运行期异常，用于在 AP 核心内部快速中断并向上抛出业务错误。
 *
 * <p>协议适配层（gRPC/HTTP）捕获后通过 {@code code()} 映射为统一状态码，
 * 业务分支不得自定义状态码或重试策略。</p>
 */
public final class RegistryException extends RuntimeException {
    /** 权威错误信息，非空。 */
    private final ErrorInfo error;

    /**
     * 以错误信息构造异常。
     *
     * @param error 权威错误信息，不能为空
     */
    public RegistryException(ErrorInfo error) {
        super(error.code() + ": " + error.message());
        this.error = error;
    }

    /**
     * 以错误码与描述构造异常。
     *
     * @param code    权威错误码
     * @param message 错误描述
     */
    public RegistryException(ErrorCode code, String message) {
        this(ErrorInfo.of(code, message));
    }

    /** @return 权威错误信息 */
    public ErrorInfo error() {
        return error;
    }

    /** @return 权威错误码（快捷方法） */
    public ErrorCode code() {
        return error.code();
    }
}
