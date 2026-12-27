package com.meepio.middleware.weaver.server.admin.http;

import org.junit.jupiter.api.Test;

import java.util.HashMap;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * {@link AdminHttpRequest} 单测。
 *
 * <p>覆盖：路径段逐段解码（{@code %2F} 不拆段、路径中 {@code +} 不当空格）、查询参数表单解码、
 * 重复参数保留、请求头大小写不敏感、请求标识校验与生成、非法 URL 编码拒绝。</p>
 */
class AdminHttpRequestTest {

    @Test
    void pathSegmentsAreDecodedIndividuallyWithoutSplittingEncodedSlash() {
        AdminHttpRequest request = new AdminHttpRequest(
                "get",
                "/weaver/admin/v1/services/ns/svc%2Fweird/a+b/default",
                null,
                null,
                null,
                "req-1",
                10L);
        assertThat(request.method()).isEqualTo("GET");
        assertThat(request.segments()).containsExactly(
                "weaver", "admin", "v1", "services", "ns", "svc/weird", "a+b", "default");
        assertThat(request.path()).isEqualTo("/weaver/admin/v1/services/ns/svc%2Fweird/a+b/default");
        assertThat(request.startedAtMs()).isEqualTo(10L);
    }

    @Test
    void queryParamsUseFormDecodingAndKeepAllValues() {
        AdminHttpRequest request = new AdminHttpRequest(
                "GET", "/x", "namespace=ns&q=a+b%2Fc&q=second&flag", null, null, "req-1", 0L);
        assertThat(request.query("namespace")).isEqualTo("ns");
        assertThat(request.query("q")).isEqualTo("a b/c");
        assertThat(request.queryValues("q")).containsExactly("a b/c", "second");
        assertThat(request.query("flag")).isEmpty();
        assertThat(request.query("missing")).isNull();
        assertThat(request.queryValues("missing")).isEmpty();
        assertThat(request.query(null)).isNull();
    }

    @Test
    void headersAreLookedUpCaseInsensitivelyAndBodyIsDefensivelyCopied() {
        Map<String, String> headers = new HashMap<String, String>();
        headers.put("authorization", "Bearer token");
        byte[] body = new byte[] {1, 2, 3};
        AdminHttpRequest request = new AdminHttpRequest("POST", "/x", null, headers, body, "req-1", 0L);

        assertThat(request.authorization()).isEqualTo("Bearer token");
        assertThat(request.header("AUTHORIZATION")).isEqualTo("Bearer token");
        assertThat(request.header("missing")).isNull();
        assertThat(request.header(null)).isNull();
        assertThat(request.bodyLength()).isEqualTo(3);

        // 防御性拷贝：外部修改原字节数组不影响请求视图。
        body[0] = 9;
        assertThat(request.body()).containsExactly(1, 2, 3);
        byte[] copy = request.body();
        copy[1] = 9;
        assertThat(request.body()).containsExactly(1, 2, 3);
    }

    @Test
    void resolveRequestIdAcceptsValidHeaderAndGeneratesUuidOtherwise() {
        assertThat(AdminHttpRequest.resolveRequestId("trace-abc_1.2")).isEqualTo("trace-abc_1.2");
        assertThat(AdminHttpRequest.resolveRequestId("  trace-abc  ")).isEqualTo("trace-abc");

        String generated = AdminHttpRequest.resolveRequestId(null);
        assertThat(generated).matches("[0-9a-f-]{36}");

        String tooLong = "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa";
        for (String invalid : new String[] {"", "bad$id", "has space", tooLong, "中文"}) {
            String resolved = AdminHttpRequest.resolveRequestId(invalid);
            assertThat(resolved).matches("[A-Za-z0-9._-]{1,64}");
            assertThat(resolved).isNotEqualTo(invalid);
        }
    }

    @Test
    void invalidInputsAreRejectedAtConstruction() {
        assertThatThrownBy(() -> new AdminHttpRequest("", "/x", null, null, null, "r", 0L))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("method");
        assertThatThrownBy(() -> new AdminHttpRequest("GET", "/x", null, null, null, "  ", 0L))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("requestId");
        assertThatThrownBy(() -> new AdminHttpRequest("GET", "/x", "a=%ZZ", null, null, "r", 0L))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> new AdminHttpRequest("GET", "/x%ZZ", null, null, null, "r", 0L))
                .isInstanceOf(IllegalArgumentException.class);
    }
}
