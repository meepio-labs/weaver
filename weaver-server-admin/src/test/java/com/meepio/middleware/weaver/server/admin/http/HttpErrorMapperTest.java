package com.meepio.middleware.weaver.server.admin.http;

import com.fasterxml.jackson.databind.node.ObjectNode;
import com.meepio.middleware.weaver.common.error.ErrorCode;
import org.junit.jupiter.api.Test;

import java.util.EnumMap;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * {@link HttpErrorMapper} 与 {@link AdminHttpResponse} 单测。
 *
 * <p>覆盖：全部错误码到 HTTP 状态码的唯一映射、空码兜底、响应模型的状态码/可重试派生，
 * 以及消息、requestId、retryAfterMs 的归一化规则。</p>
 */
class HttpErrorMapperTest {

    @Test
    void mapsEveryErrorCodeToExpectedHttpStatus() {
        Map<ErrorCode, Integer> expected = new EnumMap<ErrorCode, Integer>(ErrorCode.class);
        expected.put(ErrorCode.OK, 200);
        expected.put(ErrorCode.INVALID_ARGUMENT, 400);
        expected.put(ErrorCode.UNAUTHENTICATED, 401);
        expected.put(ErrorCode.PERMISSION_DENIED, 403);
        expected.put(ErrorCode.QUOTA_EXCEEDED, 429);
        expected.put(ErrorCode.NOT_FOUND, 404);
        expected.put(ErrorCode.SESSION_NOT_FOUND, 404);
        expected.put(ErrorCode.SESSION_EXPIRED, 404);
        expected.put(ErrorCode.UNSUPPORTED_VERSION, 501);
        expected.put(ErrorCode.NOT_LEADER, 409);
        expected.put(ErrorCode.LEADER_UNKNOWN, 503);
        expected.put(ErrorCode.TIMEOUT, 504);
        expected.put(ErrorCode.IDEMPOTENCY_CONFLICT, 409);
        expected.put(ErrorCode.OVERLOADED, 429);
        expected.put(ErrorCode.RATE_LIMITED, 429);
        expected.put(ErrorCode.UNSUPPORTED, 501);
        expected.put(ErrorCode.UNAVAILABLE, 503);
        expected.put(ErrorCode.INTERNAL, 500);
        expected.put(ErrorCode.EPOCH_ROLLBACK, 412);

        // 若后续新增错误码未补测试映射，这里会立即失败，提醒同步更新映射与文档。
        assertThat(expected.keySet()).containsExactlyInAnyOrder(ErrorCode.values());
        for (ErrorCode code : ErrorCode.values()) {
            assertThat(HttpErrorMapper.httpStatus(code))
                    .as("http status of %s", code)
                    .isEqualTo(expected.get(code));
        }
    }

    @Test
    void nullCodeFallsBackToInternalServerError() {
        assertThat(HttpErrorMapper.httpStatus(null)).isEqualTo(500);
    }

    @Test
    void responseDerivesStatusAndRetryabilityFromCode() {
        AdminHttpResponse ok = AdminHttpResponse.success("r1", "done", null);
        assertThat(ok.status()).isEqualTo(200);
        assertThat(ok.retryable()).isFalse();

        AdminHttpResponse limited = AdminHttpResponse.error("r2", ErrorCode.RATE_LIMITED, "slow down", 1500L);
        assertThat(limited.status()).isEqualTo(429);
        assertThat(limited.retryable()).isTrue();

        AdminHttpResponse conflict = AdminHttpResponse.error("r3", ErrorCode.IDEMPOTENCY_CONFLICT, "dup");
        assertThat(conflict.status()).isEqualTo(409);
        assertThat(conflict.retryable()).isFalse();
    }

    @Test
    void responseNormalizesMessageRequestIdAndRetryAfter() {
        ObjectNode data = new ObjectNode(com.fasterxml.jackson.databind.node.JsonNodeFactory.instance);
        data.put("k", "v");

        AdminHttpResponse success = AdminHttpResponse.success(null, "   ", data);
        assertThat(success.message()).isEqualTo("OK");
        assertThat(success.requestId()).isEqualTo("-");
        assertThat(success.retryAfterMs()).isZero();
        assertThat(success.data()).isSameAs(data);

        AdminHttpResponse error = AdminHttpResponse.error("  req-1  ", ErrorCode.NOT_FOUND, null, -5L);
        assertThat(error.message()).isEqualTo("NOT_FOUND");
        assertThat(error.requestId()).isEqualTo("req-1");
        assertThat(error.retryAfterMs()).isZero();
    }

    @Test
    void errorFactoryRetainsDataAndRetryHint() {
        ObjectNode data = new ObjectNode(com.fasterxml.jackson.databind.node.JsonNodeFactory.instance);
        AdminHttpResponse response = AdminHttpResponse.error("r4", ErrorCode.OVERLOADED, "busy", 250L, data);
        assertThat(response.data()).isSameAs(data);
        assertThat(response.retryAfterMs()).isEqualTo(250L);
        assertThat(response.status()).isEqualTo(429);
    }
}
