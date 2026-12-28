package com.meepio.middleware.weaver.server.admin.http;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;
import com.meepio.middleware.weaver.common.error.ErrorCode;
import com.meepio.middleware.weaver.server.admin.cp.CpAdminReadResult;
import com.meepio.middleware.weaver.server.admin.cp.CpAdminWriteResult;
import com.meepio.middleware.weaver.server.admin.http.AdminTestFixtures.FakeBackend;
import com.meepio.middleware.weaver.server.admin.instance.InstanceView;
import com.meepio.middleware.weaver.server.admin.instance.InstanceViewMode;
import com.meepio.middleware.weaver.server.admin.metrics.MetricView;
import com.meepio.middleware.weaver.server.admin.query.PageResult;
import com.meepio.middleware.weaver.server.admin.service.ServiceId;
import com.meepio.middleware.weaver.server.admin.service.ServiceSummary;
import org.junit.jupiter.api.Test;

import java.nio.charset.StandardCharsets;
import java.util.Arrays;
import java.util.Base64;
import java.util.Collections;
import java.util.List;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * {@link AdminJsonViews} 单测。
 *
 * <p>覆盖：请求体严格解析（空体/非对象/尾随内容/非法 JSON）、字段读取校验、响应信封字段顺序与可选字段、
 * 以及客户端合并视图与内部调试视图的白名单脱敏差异。</p>
 */
class AdminJsonViewsTest {
    /** 测试用 JSON 编解码器，仅用于解析断言。 */
    private static final ObjectMapper MAPPER = new ObjectMapper();
    /** 测试用服务标识。 */
    private static final ServiceId SERVICE = ServiceId.of("ns", "default", "svc");
    /** 被测投影器。 */
    private final AdminJsonViews views = new AdminJsonViews();

    // ------------------------------------------------------------------
    // 请求体解析与字段读取
    // ------------------------------------------------------------------

    @Test
    void parseObjectAcceptsSingleJsonObject() {
        ObjectNode parsed = views.parseObject("{\"a\":1,\"b\":\"x\"}".getBytes(StandardCharsets.UTF_8));
        assertThat(parsed.get("a").asInt()).isEqualTo(1);
        assertThat(parsed.get("b").asText()).isEqualTo("x");
    }

    @Test
    void parseObjectRejectsNullEmptyNonObjectAndTrailingTokens() {
        assertThatThrownBy(() -> views.parseObject(null))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("empty");
        assertThatThrownBy(() -> views.parseObject(new byte[0]))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("empty");
        assertThatThrownBy(() -> views.parseObject("[1,2]".getBytes(StandardCharsets.UTF_8)))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("JSON object");
        assertThatThrownBy(() -> views.parseObject("\"text\"".getBytes(StandardCharsets.UTF_8)))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("JSON object");
        assertThatThrownBy(() -> views.parseObject("{\"a\":1}{\"b\":2}".getBytes(StandardCharsets.UTF_8)))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> views.parseObject("{not-json}".getBytes(StandardCharsets.UTF_8)))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("invalid JSON");
    }

    @Test
    void requiredAndOptionalFieldReadersValidateStrictly() {
        ObjectNode root = AdminTestFixtures.objectNode();
        root.put("text", "  hello  ");
        root.put("bool", true);
        root.put("number", 12);
        root.put("longText", "123456");
        root.putObject("obj").put("k", "v");

        assertThat(views.requiredText(root, "text", 10)).isEqualTo("hello");
        assertThat(views.optionalText(root, "missing", 10)).isEmpty();
        assertThat(views.optionalBoolean(root, "bool", false)).isTrue();
        assertThat(views.optionalBoolean(root, "missing", true)).isTrue();
        Map<String, Object> map = views.optionalObjectMap(root, "obj");
        assertThat(map).containsEntry("k", "v");
        assertThat(views.optionalObjectMap(root, "missing")).isEmpty();
        assertThat(views.requiredObject(root, "obj").get("k").asText()).isEqualTo("v");

        assertThatThrownBy(() -> views.requiredText(root, "missing", 10))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("required");
        assertThatThrownBy(() -> views.requiredText(root, "number", 10))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("string");
        assertThatThrownBy(() -> views.requiredText(root, "longText", 3))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("max length");
        assertThatThrownBy(() -> views.optionalText(root, "number", 10))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("string");
        assertThatThrownBy(() -> views.optionalBoolean(root, "text", true))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("boolean");
        assertThatThrownBy(() -> views.optionalObjectMap(root, "text"))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("JSON object");
        assertThatThrownBy(() -> views.requiredObject(root, "missing"))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("required");
    }

    // ------------------------------------------------------------------
    // 响应信封
    // ------------------------------------------------------------------

    @Test
    void envelopeHasStableFieldOrderAndOmitsOptionalFields() throws Exception {
        ObjectNode data = AdminTestFixtures.objectNode();
        data.put("k", "v");
        AdminHttpResponse response = AdminHttpResponse.success("req-1", "done", data);

        String json = new String(views.envelope(response), StandardCharsets.UTF_8);
        assertThat(json).startsWith("{\"code\":\"OK\",\"message\":\"done\",\"requestId\":\"req-1\",\"retryable\":false,\"data\":");
        JsonNode parsed = MAPPER.readTree(json);
        assertThat(parsed.has("retryAfterMs")).isFalse();
        assertThat(parsed.get("data").get("k").asText()).isEqualTo("v");
    }

    @Test
    void envelopeIncludesRetryAfterWhenPositive() throws Exception {
        AdminHttpResponse response = AdminHttpResponse.error("req-2", ErrorCode.RATE_LIMITED, "slow", 1500L);
        JsonNode parsed = MAPPER.readTree(views.envelope(response));
        assertThat(parsed.get("code").asText()).isEqualTo("RATE_LIMITED");
        assertThat(parsed.get("retryable").asBoolean()).isTrue();
        assertThat(parsed.get("retryAfterMs").asLong()).isEqualTo(1500L);
        assertThat(parsed.has("data")).isFalse();
    }

    // ------------------------------------------------------------------
    // 领域视图投影
    // ------------------------------------------------------------------

    @Test
    void serviceSummaryAndPageProjections() {
        ServiceSummary summary = ServiceSummary.builder()
                .service(SERVICE)
                .apRev(5L)
                .cpRev(7L)
                .instanceCount(4L)
                .healthyCount(3L)
                .unhealthyCount(1L)
                .unknownCount(0L)
                .tombstoneCount(2L)
                .sourceCount(2)
                .build();
        ObjectNode page = views.pageNode(PageResult.of(Collections.singletonList(summary), 1, 10, 25L),
                views::serviceSummaryNode);
        assertThat(page.get("page").asInt()).isEqualTo(1);
        assertThat(page.get("pageSize").asInt()).isEqualTo(10);
        assertThat(page.get("total").asLong()).isEqualTo(25L);
        assertThat(page.get("hasMore").asBoolean()).isTrue();
        JsonNode item = page.get("items").get(0);
        assertThat(item.get("service").get("path").asText()).isEqualTo("ns/default/svc");
        assertThat(item.get("apRev").asLong()).isEqualTo(5L);
        assertThat(item.get("cpRev").asLong()).isEqualTo(7L);
        assertThat(item.get("tombstoneCount").asLong()).isEqualTo(2L);
    }

    @Test
    void mergedInstanceViewStripsInternalFields() {
        InstanceView view = FakeBackend.sampleInstance(SERVICE);
        JsonNode merged = views.instanceNode(view, InstanceViewMode.CLIENT_MERGED);

        assertThat(merged.get("host").asText()).isEqualTo("10.0.0.1");
        assertThat(merged.get("port").asInt()).isEqualTo(8080);
        assertThat(merged.get("viewMode").asText()).isEqualTo("CLIENT_MERGED");
        assertThat(merged.get("metadata").get("env").asText()).isEqualTo("prod");
        // 白名单：内部账本、健康 overlay 明细、墓碑字段一律不得出现在客户端合并视图。
        assertThat(merged.has("sourceNodeId")).isFalse();
        assertThat(merged.has("epoch")).isFalse();
        assertThat(merged.has("seq")).isFalse();
        assertThat(merged.has("sessionId")).isFalse();
        assertThat(merged.has("healthSourceNodeId")).isFalse();
        assertThat(merged.has("healthProbeEpoch")).isFalse();
        assertThat(merged.has("healthProbeSeq")).isFalse();
        assertThat(merged.has("deleted")).isFalse();
        assertThat(merged.has("deleteReason")).isFalse();
        assertThat(merged.has("debugView")).isFalse();
    }

    @Test
    void internalDebugInstanceViewIncludesInternalFieldsAndMarker() {
        InstanceView view = FakeBackend.sampleInstance(SERVICE);
        JsonNode debug = views.instanceNode(view, InstanceViewMode.INTERNAL_DEBUG);

        assertThat(debug.get("viewMode").asText()).isEqualTo("INTERNAL_DEBUG");
        assertThat(debug.get("debugView").asBoolean()).isTrue();
        assertThat(debug.get("sourceNodeId").asText()).isEqualTo("node-a");
        assertThat(debug.get("epoch").asLong()).isEqualTo(3L);
        assertThat(debug.get("seq").asLong()).isEqualTo(9L);
        assertThat(debug.get("sessionId").asText()).isEqualTo("sess-1");
        assertThat(debug.get("healthSourceNodeId").asText()).isEqualTo("node-a");
        assertThat(debug.get("healthProbeEpoch").asLong()).isEqualTo(2L);
        assertThat(debug.get("healthProbeSeq").asLong()).isEqualTo(11L);
        assertThat(debug.get("deleted").asBoolean()).isTrue();
        assertThat(debug.get("deleteReason").asText()).isEqualTo("SESSION_EXPIRED");
    }

    @Test
    void metricListAndCpPayloadProjections() {
        ObjectNode metrics = views.metricListNode(Arrays.asList(new MetricView("m1", 3L), new MetricView("m2", 4L)), 999L);
        assertThat(metrics.get("total").asInt()).isEqualTo(2);
        assertThat(metrics.get("capturedAtMs").asLong()).isEqualTo(999L);
        assertThat(metrics.get("items").get(0).get("name").asText()).isEqualTo("m1");

        CpAdminWriteResult write = new CpAdminWriteResult(ErrorCode.OK, "ok",
                "{\"id\":7}".getBytes(StandardCharsets.UTF_8), 11L, "rv-1", true);
        JsonNode writeNode = views.cpWriteResultNode("PUT_NAMESPACE", write);
        assertThat(writeNode.get("operation").asText()).isEqualTo("PUT_NAMESPACE");
        assertThat(writeNode.get("cpRev").asLong()).isEqualTo(11L);
        assertThat(writeNode.get("replayed").asBoolean()).isTrue();
        // CP 载荷是确定性二进制编码，HTTP 统一以标准 Base64 文本投影，不尝试 JSON 解析。
        assertThat(writeNode.get("payload").asText()).isEqualTo(
                Base64.getEncoder().encodeToString("{\"id\":7}".getBytes(StandardCharsets.UTF_8)));

        // 任意字节载荷同样走 Base64，保证非 UTF-8 字节不被破坏。
        CpAdminReadResult read = new CpAdminReadResult(
                "plain-text".getBytes(StandardCharsets.UTF_8), 12L, "READ_INDEX");
        JsonNode readNode = views.cpReadResultNode(read);
        assertThat(readNode.get("servedConsistency").asText()).isEqualTo("READ_INDEX");
        assertThat(readNode.get("payload").asText()).isEqualTo(
                Base64.getEncoder().encodeToString("plain-text".getBytes(StandardCharsets.UTF_8)));

        // 空载荷时省略 payload 字段。
        CpAdminReadResult empty = new CpAdminReadResult(new byte[0], 0L, "READ_INDEX");
        assertThat(views.cpReadResultNode(empty).has("payload")).isFalse();
    }

    @Test
    void listProjectionHandlesNullAndCountsItems() {
        ObjectNode node = views.listNode(null, views::serviceIdNode);
        assertThat(node.get("items").size()).isZero();
        assertThat(node.get("total").asInt()).isZero();

        ObjectNode nonEmpty = views.listNode(Collections.singletonList(SERVICE), views::serviceIdNode);
        assertThat(nonEmpty.get("total").asInt()).isEqualTo(1);
    }
}
