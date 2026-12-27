package com.meepio.middleware.weaver.sdk.support;

import com.meepio.middleware.weaver.common.error.ErrorCode;
import com.meepio.middleware.weaver.common.error.RegistryException;
import io.grpc.Status;
import io.grpc.StatusException;
import io.grpc.StatusRuntimeException;

/**
 * SDK 错误归一化工具：把 gRPC 传输异常与协议 {@code proto.ErrorCode} 统一转换为权威 {@link RegistryException}。
 *
 * <p>SDK 对外只抛出 {@link RegistryException}（携带 {@link ErrorCode}），业务侧可依据错误码决定是否重试：
 * <ul>
 *   <li>gRPC {@code UNAVAILABLE} / {@code DEADLINE_EXCEEDED} 等映射为可重试的 {@code UNAVAILABLE} / {@code TIMEOUT}；</li>
 *   <li>协议 ErrorFrame 中的错误码按名称映射到 {@code common.ErrorCode}，映射失败兜底 {@code INTERNAL}；</li>
 *   <li>已存在的 {@link RegistryException} 直接透传，避免重复包装丢失权威错误码。</li>
 * </ul>
 */
public final class SdkErrors {
    private SdkErrors() {
    }

    /**
     * 把协议 proto 错误码映射为权威异常。
     *
     * @param protoCode 协议错误码，可为 null/UNSPECIFIED
     * @param message   错误描述，可为 null
     * @return 携带权威错误码的异常
     */
    public static RegistryException fromProto(com.meepio.middleware.weaver.proto.ErrorCode protoCode, String message) {
        String safeMessage = message == null || message.isEmpty() ? "server returned error" : message;
        if (protoCode == null || protoCode == com.meepio.middleware.weaver.proto.ErrorCode.ERROR_CODE_UNSPECIFIED
                || protoCode == com.meepio.middleware.weaver.proto.ErrorCode.UNRECOGNIZED) {
            return new RegistryException(ErrorCode.INTERNAL, safeMessage);
        }
        try {
            // 协议枚举与领域错误码名称保持一致，按名称映射即可；新增/未知枚举兜底 INTERNAL。
            return new RegistryException(ErrorCode.valueOf(protoCode.name()), safeMessage);
        } catch (IllegalArgumentException unknown) {
            return new RegistryException(ErrorCode.INTERNAL, safeMessage);
        }
    }

    /**
     * 把任意异常归一化为 {@link RegistryException}。
     *
     * @param throwable 原始异常，不能为空
     * @return 权威异常；若原本已是 RegistryException 则原样返回
     */
    public static RegistryException fromThrowable(Throwable throwable) {
        if (throwable instanceof RegistryException) {
            return (RegistryException) throwable;
        }
        if (throwable instanceof StatusRuntimeException) {
            Status status = ((StatusRuntimeException) throwable).getStatus();
            return new RegistryException(mapStatus(status.getCode()), statusDescription(status, throwable));
        }
        if (throwable instanceof StatusException) {
            Status status = ((StatusException) throwable).getStatus();
            return new RegistryException(mapStatus(status.getCode()), statusDescription(status, throwable));
        }
        String message = throwable == null ? "unknown SDK error" : throwable.getMessage();
        if (message == null || message.isEmpty()) {
            message = throwable == null ? "unknown SDK error" : throwable.getClass().getSimpleName();
        }
        return new RegistryException(ErrorCode.INTERNAL, message);
    }

    /** 提取异常可读描述：优先 Status 描述，空则退回异常 message / 类名。 */
    private static String statusDescription(Status status, Throwable fallback) {
        String description = status.getDescription();
        if (description != null && !description.isEmpty()) {
            return description;
        }
        String message = fallback == null ? null : fallback.getMessage();
        return message == null || message.isEmpty() ? status.getCode().name() : message;
    }

    /**
     * gRPC 状态码 → 领域错误码映射表。
     *
     * @param grpcCode gRPC 状态码
     * @return 领域错误码
     */
    private static ErrorCode mapStatus(Status.Code grpcCode) {
        switch (grpcCode) {
            case DEADLINE_EXCEEDED:
                return ErrorCode.TIMEOUT;
            case UNAVAILABLE:
            case CANCELLED:
            case ABORTED:
                return ErrorCode.UNAVAILABLE;
            case INVALID_ARGUMENT:
                return ErrorCode.INVALID_ARGUMENT;
            case UNAUTHENTICATED:
                return ErrorCode.UNAUTHENTICATED;
            case PERMISSION_DENIED:
                return ErrorCode.PERMISSION_DENIED;
            case RESOURCE_EXHAUSTED:
                return ErrorCode.OVERLOADED;
            case UNIMPLEMENTED:
                return ErrorCode.UNSUPPORTED;
            default:
                return ErrorCode.INTERNAL;
        }
    }
}
