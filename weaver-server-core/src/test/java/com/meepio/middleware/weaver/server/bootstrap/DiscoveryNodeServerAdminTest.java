package com.meepio.middleware.weaver.server.bootstrap;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.meepio.middleware.weaver.ap.model.instance.InstanceRegistration;
import com.meepio.middleware.weaver.ap.model.instance.ServiceKey;
import com.meepio.middleware.weaver.ap.model.session.SessionInfo;
import com.meepio.middleware.weaver.common.config.RegistryConfig;
import com.meepio.middleware.weaver.observability.metric.MetricNames;
import com.meepio.middleware.weaver.testing.clock.ManualClock;
import org.junit.jupiter.api.Test;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.net.HttpURLConnection;
import java.net.URL;
import java.nio.charset.StandardCharsets;
import java.util.Collections;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * {@link DiscoveryNodeServer} 管理 HTTP 端到端集成测试。
 *
 * <p>验证内容：管理面默认关闭边界、显式开启后端口 0 动态绑定、Bearer Token 鉴权与角色校验、
 * 服务目录/实例/会话/集群/指标/审计只读查询、单节点未启用能力返回 501（UNSUPPORTED）、
 * 合并视图不泄漏内部字段、会话视图不泄漏 resumeToken、以及管理面启停随组合根生命周期收口。</p>
 */
class DiscoveryNodeServerAdminTest {
    /** 管理 API 固定前缀。 */
    private static final String BASE = "/weaver/admin/v1";
    /** 只读令牌。 */
    private static final String VIEWER_TOKEN = "viewer-token";
    /** 运维令牌（可执行受控动作与 CP 写）。 */
    private static final String OPERATOR_TOKEN = "operator-token";
    /** Jackson 解析器：用于校验响应信封与字段白名单。 */
    private static final ObjectMapper MAPPER = new ObjectMapper();

    /**
     * 场景：默认未开启管理 HTTP 时不创建管理服务器实例，不占用管理端口。
     */
    @Test
    void adminHttpIsDisabledByDefault() {
        ServerOptions options = ServerOptions.builder()
                .nodeId("node-no-admin")
                .epoch(1L)
                .host("127.0.0.1")
                .port(0)
                .config(RegistryConfig.defaults())
                .build();
        DiscoveryNodeServer server = new DiscoveryNodeServer(options, new ManualClock(1_000_000L));

        assertThat(options.adminEnabled()).isFalse();
        assertThat(server.adminHttpServer()).isNull();
        assertThat(server.adminPort()).isEqualTo(ServerOptions.DEFAULT_ADMIN_PORT);
    }

    /**
     * 场景：开启管理 HTTP 后的完整端到端链路（鉴权、只读视图、501 能力边界、生命周期）。
     */
    @Test
    void adminHttpServesAuthenticatedReadOnlyViewsAndStopsWithServer() throws Exception {
        ManualClock clock = new ManualClock(1_000_000L);
        ServerOptions options = ServerOptions.builder()
                .nodeId("node-admin")
                .epoch(11L)
                .host("127.0.0.1")
                .port(0)
                .config(RegistryConfig.defaults())
                .adminEnabled(true)
                .adminHost("127.0.0.1")
                .adminPort(0)
                .addAdminToken("viewer:VIEWER:" + VIEWER_TOKEN)
                .addAdminToken("ops:OPERATOR:" + OPERATOR_TOKEN)
                .build();
        DiscoveryNodeServer server = new DiscoveryNodeServer(options, clock);
        SessionInfo session = server.engine().openSession();
        ServiceKey service = ServiceKey.of("default", "default", "orders");
        server.engine().register(session.sessionId(), InstanceRegistration.of(service, "10.0.0.1", 8080,
                Collections.singletonMap("env", "prod"), "http", "zone-a", "region-a", "1.0.0", "default"));
        try {
            server.start();
            int adminPort = server.adminPort();
            assertThat(adminPort).isGreaterThan(0);
            assertThat(server.adminHttpServer()).isNotNull();
            assertThat(server.adminHttpServer().isRunning()).isTrue();
            assertThat(server.port()).isGreaterThan(0);

            // 1) 鉴权：无令牌 401，只读令牌可访问只读路由。
            HttpResult anonymous = get(adminPort, BASE + "/services", null);
            assertThat(anonymous.status).isEqualTo(401);
            assertThat(anonymous.json().path("code").asText()).isEqualTo("UNAUTHENTICATED");

            HttpResult services = get(adminPort, BASE + "/services?page=1&pageSize=10", VIEWER_TOKEN);
            assertThat(services.status).isEqualTo(200);
            assertThat(services.body).doesNotContain("resumeToken");
            JsonNode servicesData = services.envelopeData();
            assertThat(servicesData.path("total").asLong()).isEqualTo(1L);
            JsonNode serviceItem = servicesData.path("items").get(0);
            assertThat(serviceItem.path("service").path("serviceName").asText()).isEqualTo("orders");
            assertThat(serviceItem.path("instanceCount").asLong()).isEqualTo(1L);
            assertThat(serviceItem.path("sourceCount").asInt()).isEqualTo(1);

            // 2) 实例视图：合并视图不输出内部字段；内部调试视图明确标注 debugView 并带来源节点。
            HttpResult merged = get(adminPort,
                    BASE + "/services/default/orders/instances?view=merged&group=default", VIEWER_TOKEN);
            assertThat(merged.status).isEqualTo(200);
            JsonNode mergedItem = merged.envelopeData().path("items").get(0);
            assertThat(mergedItem.has("sourceNodeId")).isFalse();
            assertThat(mergedItem.has("debugView")).isFalse();
            assertThat(mergedItem.path("viewMode").asText()).isEqualTo("CLIENT_MERGED");
            assertThat(mergedItem.path("health").asText()).isEqualTo("HEALTHY");

            HttpResult internal = get(adminPort,
                    BASE + "/services/default/orders/instances?view=internal&group=default", VIEWER_TOKEN);
            assertThat(internal.status).isEqualTo(200);
            JsonNode internalItem = internal.envelopeData().path("items").get(0);
            assertThat(internalItem.path("debugView").asBoolean()).isTrue();
            assertThat(internalItem.path("viewMode").asText()).isEqualTo("INTERNAL_DEBUG");
            assertThat(internalItem.path("sourceNodeId").asText()).isEqualTo("node-admin");
            assertThat(internalItem.path("epoch").asLong()).isEqualTo(11L);
            assertThat(internalItem.path("sessionId").asText()).isEqualTo(session.sessionId());

            // 合并视图禁止 includeTombstones=true，必须返回参数非法。
            HttpResult invalidTombstones = get(adminPort,
                    BASE + "/services/default/orders/instances?includeTombstones=true&group=default", VIEWER_TOKEN);
            assertThat(invalidTombstones.status).isEqualTo(400);
            assertThat(invalidTombstones.json().path("code").asText()).isEqualTo("INVALID_ARGUMENT");

            // 3) 会话视图：排序投影且响应中绝不出现 resumeToken 键或其原始值。
            HttpResult sessions = get(adminPort, BASE + "/sessions", VIEWER_TOKEN);
            assertThat(sessions.status).isEqualTo(200);
            assertThat(sessions.body).doesNotContain("resumeToken");
            assertThat(sessions.body).doesNotContain(session.resumeToken());
            JsonNode sessionItem = sessions.envelopeData().path("items").get(0);
            assertThat(sessionItem.path("sessionId").asText()).isEqualTo(session.sessionId());
            assertThat(sessionItem.path("state").asText()).isEqualTo("ACTIVE");

            // 4) 集群概览：单节点一条 ALIVE 成员，raft 为 null；成员端口回填真实 gRPC 端口。
            HttpResult overview = get(adminPort, BASE + "/cluster/overview", VIEWER_TOKEN);
            assertThat(overview.status).isEqualTo(200);
            JsonNode overviewData = overview.envelopeData();
            assertThat(overviewData.path("localNodeId").asText()).isEqualTo("node-admin");
            assertThat(overviewData.path("clusterMode").asBoolean()).isFalse();
            assertThat(overviewData.path("memberCount").asInt()).isEqualTo(1);
            assertThat(overviewData.path("aliveCount").asInt()).isEqualTo(1);
            assertThat(overviewData.path("localApEpoch").asLong()).isEqualTo(11L);
            assertThat(overviewData.path("raft").isNull()).isTrue();
            assertThat(overviewData.path("serviceCount").asInt()).isEqualTo(1);
            assertThat(overviewData.path("sessionCount").asInt()).isEqualTo(1);

            HttpResult members = get(adminPort, BASE + "/cluster/members", VIEWER_TOKEN);
            assertThat(members.status).isEqualTo(200);
            JsonNode localMember = members.envelopeData().path("items").get(0);
            assertThat(localMember.path("nodeId").asText()).isEqualTo("node-admin");
            assertThat(localMember.path("host").asText()).isEqualTo("127.0.0.1");
            assertThat(localMember.path("port").asInt()).isEqualTo(server.port());
            assertThat(localMember.path("status").asText()).isEqualTo("ALIVE");

            // 5) 单节点未启用集群/CP：同步与 CP 路由返回 501 UNSUPPORTED；
            //    指标端口输出节点级 Gauge 采样（服务/会话/订阅/成员等），不伪造 CP/同步指标。
            HttpResult syncStatus = get(adminPort, BASE + "/sync/status", VIEWER_TOKEN);
            assertThat(syncStatus.status).isEqualTo(501);
            assertThat(syncStatus.json().path("code").asText()).isEqualTo("UNSUPPORTED");

            HttpResult cpRead = get(adminPort, BASE + "/cp/read?query=namespace:default", VIEWER_TOKEN);
            assertThat(cpRead.status).isEqualTo(501);
            assertThat(cpRead.json().path("code").asText()).isEqualTo("UNSUPPORTED");

            HttpResult metrics = get(adminPort, BASE + "/metrics", VIEWER_TOKEN);
            assertThat(metrics.status).isEqualTo(200);
            JsonNode beforeItems = metrics.envelopeData().path("items");
            JsonNode apServices = findMetric(beforeItems, com.meepio.middleware.weaver.observability.metric.MetricNames.AP_SERVICES);
            assertThat(apServices).isNotNull();
            assertThat(apServices.path("value").asLong()).isEqualTo(1L);
            assertThat(apServices.path("type").asText()).isEqualTo("gauge");
            assertThat(beforeItems.size()).isGreaterThan(0);

            // 管理 /metrics 读取节点级共享注册表：运行时新增的节点指标（例如探测指标）可立即被观测。
            server.metrics().increment(MetricNames.PROBE_SUCCESS_TOTAL);
            HttpResult metricsAfter = get(adminPort, BASE + "/metrics", VIEWER_TOKEN);
            assertThat(metricsAfter.status).isEqualTo(200);
            JsonNode metricItems = metricsAfter.envelopeData().path("items");
            JsonNode probeSuccess = findMetric(metricItems, MetricNames.PROBE_SUCCESS_TOTAL);
            assertThat(probeSuccess).isNotNull();
            assertThat(probeSuccess.path("value").asLong()).isEqualTo(1L);
            assertThat(probeSuccess.path("type").asText()).isEqualTo("counter");

            // 6) 角色边界：VIEWER 不能调用受控 POST；OPERATOR 通过鉴权后因能力未启用返回 501。
            String syncBody = "{\"service\":{\"namespace\":\"default\",\"group\":\"default\","
                    + "\"serviceName\":\"orders\",\"cluster\":\"default\"},"
                    + "\"reason\":\"integration-test\",\"confirm\":true}";
            HttpResult viewerPost = post(adminPort, BASE + "/sync/digest-check", VIEWER_TOKEN, syncBody);
            assertThat(viewerPost.status).isEqualTo(403);
            HttpResult operatorPost = post(adminPort, BASE + "/sync/digest-check", OPERATOR_TOKEN, syncBody);
            assertThat(operatorPost.status).isEqualTo(501);
            assertThat(operatorPost.json().path("code").asText()).isEqualTo("UNSUPPORTED");

            // 7) 审计检索（写请求未命中端口但已认证请求仍会落审计记录，按时间倒序返回）。
            HttpResult audit = get(adminPort, BASE + "/audit?limit=20", VIEWER_TOKEN);
            assertThat(audit.status).isEqualTo(200);
            assertThat(audit.envelopeData().path("items").size()).isGreaterThanOrEqualTo(1);
        } finally {
            server.stop();
        }
        // 停机后管理 HTTP 与数据面一并关闭。
        assertThat(server.adminHttpServer().isRunning()).isFalse();
    }

    // ------------------------------------------------------------------
    // HTTP 客户端辅助
    // ------------------------------------------------------------------

    /** 发送 GET 请求。 */
    private static HttpResult get(int port, String path, String token) throws IOException {
        return request(port, "GET", path, token, null);
    }

    /** 发送 JSON POST 请求。 */
    private static HttpResult post(int port, String path, String token, String jsonBody) throws IOException {
        return request(port, "POST", path, token, jsonBody);
    }

    /** 发送一次真实 HTTP 请求并读取状态码与响应体。 */
    private static HttpResult request(int port, String method, String path, String token, String jsonBody)
            throws IOException {
        URL url = new URL("http://127.0.0.1:" + port + path);
        HttpURLConnection connection = (HttpURLConnection) url.openConnection();
        connection.setRequestMethod(method);
        connection.setConnectTimeout(5_000);
        connection.setReadTimeout(5_000);
        connection.setRequestProperty("Accept", "application/json");
        if (token != null) {
            connection.setRequestProperty("Authorization", "Bearer " + token);
        }
        if (jsonBody != null) {
            byte[] body = jsonBody.getBytes(StandardCharsets.UTF_8);
            connection.setDoOutput(true);
            connection.setRequestProperty("Content-Type", "application/json; charset=utf-8");
            connection.setFixedLengthStreamingMode(body.length);
            OutputStream output = connection.getOutputStream();
            try {
                output.write(body);
                output.flush();
            } finally {
                output.close();
            }
        }
        int status = connection.getResponseCode();
        InputStream input = status >= 400 ? connection.getErrorStream() : connection.getInputStream();
        String body = input == null ? "" : readAll(input);
        connection.disconnect();
        return new HttpResult(status, body);
    }

    /** 在指标列表 JSON 中按名称查找条目；不存在返回 null。 */
    private static JsonNode findMetric(JsonNode items, String name) {
        for (int i = 0; i < items.size(); i++) {
            JsonNode item = items.get(i);
            if (name.equals(item.path("name").asText())) {
                return item;
            }
        }
        return null;
    }

    /** 读取输入流全部 UTF-8 文本并关闭流。 */
    private static String readAll(InputStream input) throws IOException {
        try {
            ByteArrayOutputStream buffer = new ByteArrayOutputStream();
            byte[] chunk = new byte[1024];
            int read;
            while ((read = input.read(chunk)) != -1) {
                buffer.write(chunk, 0, read);
            }
            return new String(buffer.toByteArray(), StandardCharsets.UTF_8);
        } finally {
            input.close();
        }
    }

    /** HTTP 响应快照（状态码 + 原始响应体）。 */
    private static final class HttpResult {
        /** HTTP 状态码。 */
        private final int status;
        /** 响应体原文（UTF-8）。 */
        private final String body;

        private HttpResult(int status, String body) {
            this.status = status;
            this.body = body;
        }

        /** 解析整个响应信封 JSON。 */
        private JsonNode json() throws IOException {
            return MAPPER.readTree(body);
        }

        /** 取成功信封中的 data 节点。 */
        private JsonNode envelopeData() throws IOException {
            JsonNode root = json();
            assertThat(root.path("code").asText()).isEqualTo("OK");
            return root.path("data");
        }
    }
}
