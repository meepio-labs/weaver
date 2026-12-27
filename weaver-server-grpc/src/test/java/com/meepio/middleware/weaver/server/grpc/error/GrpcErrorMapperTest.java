package com.meepio.middleware.weaver.server.grpc.error;

import com.meepio.middleware.weaver.common.error.ErrorCode;
import com.meepio.middleware.weaver.common.error.ErrorInfo;
import io.grpc.Status;
import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * {@link GrpcErrorMapper} 单测：验证业务错误码到 gRPC 状态码的单一路由、
 * 与 proto 枚举的全量往返，以及 retryable 策略与冻结基线一致。
 */
class GrpcErrorMapperTest {
    /** 代表性业务错误映射到预期 gRPC 状态码与描述；INTERNAL 附带原始描述。 */
    @Test
    void mapsRepresentativeBusinessErrorsToSingleGrpcStatus() {
        assertThat(GrpcErrorMapper.toStatus(ErrorInfo.of(ErrorCode.OK, ""))).isEqualTo(Status.OK);
        assertThat(GrpcErrorMapper.toStatus(ErrorInfo.of(ErrorCode.SESSION_NOT_FOUND, "missing")).getCode())
                .isEqualTo(Status.Code.NOT_FOUND);
        assertThat(GrpcErrorMapper.toStatus(ErrorInfo.of(ErrorCode.SESSION_EXPIRED, "expired")).getCode())
                .isEqualTo(Status.Code.NOT_FOUND);
        assertThat(GrpcErrorMapper.toStatus(ErrorInfo.of(ErrorCode.EPOCH_ROLLBACK, "rollback")).getCode())
                .isEqualTo(Status.Code.FAILED_PRECONDITION);
        assertThat(GrpcErrorMapper.toStatus(ErrorInfo.of(ErrorCode.NOT_LEADER, "not leader")).getCode())
                .isEqualTo(Status.Code.ABORTED);
        assertThat(GrpcErrorMapper.toStatus(ErrorInfo.of(ErrorCode.QUOTA_EXCEEDED, "quota")).getCode())
                .isEqualTo(Status.Code.RESOURCE_EXHAUSTED);
        assertThat(GrpcErrorMapper.toStatus(ErrorInfo.of(ErrorCode.UNSUPPORTED_VERSION, "old")).getCode())
                .isEqualTo(Status.Code.UNIMPLEMENTED);
        assertThat(GrpcErrorMapper.toStatus(ErrorInfo.of(ErrorCode.INTERNAL, "boom")).getDescription())
                .isEqualTo("boom");
    }

    /** 每个业务 ErrorCode 都能与同名 proto 枚举往返转换；UNSPECIFIED 兜底为 INTERNAL。 */
    @Test
    void protoErrorCodeRoundTripsEveryBusinessCode() {
        for (ErrorCode code : ErrorCode.values()) {
            com.meepio.middleware.weaver.proto.ErrorCode protoCode = GrpcErrorMapper.toProto(code);
            assertThat(protoCode.name()).isEqualTo(code.name());
            assertThat(GrpcErrorMapper.fromProto(protoCode)).isEqualTo(code);
        }
        assertThat(GrpcErrorMapper.fromProto(
                com.meepio.middleware.weaver.proto.ErrorCode.ERROR_CODE_UNSPECIFIED))
                .isEqualTo(ErrorCode.INTERNAL);
    }

    /** 校验可重试错误集合与不可重试错误集合符合基线定义。 */
    @Test
    void retryablePolicyMatchesBaseline() {
        assertThat(ErrorCode.NOT_LEADER.retryable()).isTrue();
        assertThat(ErrorCode.LEADER_UNKNOWN.retryable()).isTrue();
        assertThat(ErrorCode.TIMEOUT.retryable()).isTrue();
        assertThat(ErrorCode.OVERLOADED.retryable()).isTrue();
        assertThat(ErrorCode.RATE_LIMITED.retryable()).isTrue();
        assertThat(ErrorCode.UNAVAILABLE.retryable()).isTrue();
        assertThat(ErrorCode.SESSION_NOT_FOUND.retryable()).isFalse();
        assertThat(ErrorCode.QUOTA_EXCEEDED.retryable()).isFalse();
    }
}
