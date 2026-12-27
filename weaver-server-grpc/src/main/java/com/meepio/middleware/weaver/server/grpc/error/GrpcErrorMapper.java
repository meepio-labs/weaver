package com.meepio.middleware.weaver.server.grpc.error;

import com.meepio.middleware.weaver.common.error.ErrorCode;
import com.meepio.middleware.weaver.common.error.ErrorInfo;
import com.meepio.middleware.weaver.common.error.TransportStatus;
import io.grpc.Status;

/**
 * 业务错误码体系与 gRPC 状态码 / proto 枚举之间唯一的权威映射表（设计文档 §20.3）。
 * <p>
 * 约束：
 * <ul>
 *   <li>所有 gRPC 服务实现必须通过本类转换错误，不得在业务代码里手写 Status 映射；</li>
 *   <li>传输状态由 {@link ErrorCode#transportStatus()} 决定，消息为空时不附加 description，
 *       以免 {@code Status.OK} 携带描述导致对象不相等；</li>
 *   <li>proto 未知/未指定枚举统一兜底为 INTERNAL，保证前后端版本不一致时不会崩溃。</li>
 * </ul>
 */
public final class GrpcErrorMapper {
    /** 工具类，不允许实例化。 */
    private GrpcErrorMapper() {
    }

    /** 将业务错误信息转换为 gRPC Status：先映射码，仅有非空 message 时才附加描述。 */
    public static Status toStatus(ErrorInfo error) {
        Status status = Status.fromCode(toGrpcCode(error.code().transportStatus()));
        return error.message().isEmpty() ? status : status.withDescription(error.message());
    }

    /**
     * 将内部传输状态枚举映射为 gRPC Status.Code。
     * 默认分支与 INTERNAL 合并，任何未知状态都兜底为 INTERNAL，绝不返回 null。
     */
    public static Status.Code toGrpcCode(TransportStatus status) {
        switch (status) {
            case OK:
                return Status.Code.OK;
            case INVALID_ARGUMENT:
                return Status.Code.INVALID_ARGUMENT;
            case UNAUTHENTICATED:
                return Status.Code.UNAUTHENTICATED;
            case PERMISSION_DENIED:
                return Status.Code.PERMISSION_DENIED;
            case RESOURCE_EXHAUSTED:
                return Status.Code.RESOURCE_EXHAUSTED;
            case NOT_FOUND:
                return Status.Code.NOT_FOUND;
            case UNIMPLEMENTED:
                return Status.Code.UNIMPLEMENTED;
            case ABORTED:
                return Status.Code.ABORTED;
            case UNAVAILABLE:
                return Status.Code.UNAVAILABLE;
            case DEADLINE_EXCEEDED:
                return Status.Code.DEADLINE_EXCEEDED;
            case ALREADY_EXISTS:
                return Status.Code.ALREADY_EXISTS;
            case FAILED_PRECONDITION:
                return Status.Code.FAILED_PRECONDITION;
            case INTERNAL:
            default:
                return Status.Code.INTERNAL;
        }
    }

    /** 将业务 ErrorCode 按同名转换为 proto 枚举；两侧枚举名称必须严格一致（编译期由测试守卫）。 */
    public static com.meepio.middleware.weaver.proto.ErrorCode toProto(ErrorCode code) {
        return com.meepio.middleware.weaver.proto.ErrorCode.valueOf(code.name());
    }

    /**
     * 将 proto 枚举转换回业务 ErrorCode：
     * null、UNSPECIFIED 或 UNRECOGNIZED 统一返回 INTERNAL；name 不存在时也兜底为 INTERNAL，
     * 避免旧客户端识别新错误码时抛出异常。
     */
    public static ErrorCode fromProto(com.meepio.middleware.weaver.proto.ErrorCode protoCode) {
        if (protoCode == null
                || protoCode == com.meepio.middleware.weaver.proto.ErrorCode.ERROR_CODE_UNSPECIFIED
                || protoCode == com.meepio.middleware.weaver.proto.ErrorCode.UNRECOGNIZED) {
            return ErrorCode.INTERNAL;
        }
        try {
            return ErrorCode.valueOf(protoCode.name());
        } catch (IllegalArgumentException e) {
            return ErrorCode.INTERNAL;
        }
    }
}
