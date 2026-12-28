package com.meepio.middleware.weaver.server.admin.http;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.meepio.middleware.weaver.server.admin.AdminPorts;
import com.meepio.middleware.weaver.server.admin.config.AdminServerConfig;
import com.meepio.middleware.weaver.server.admin.health.HealthPort;
import com.meepio.middleware.weaver.server.admin.health.HealthView;
import com.meepio.middleware.weaver.server.admin.metrics.MetricView;
import com.meepio.middleware.weaver.server.admin.metrics.MetricsPort;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.net.HttpURLConnection;
import java.net.URL;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;
import java.util.concurrent.atomic.AtomicBoolean;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * 管理 HTTP 运维闭环端到端测试：{@code /healthz}、{@code /readyz}、Prometheus 文本指标与文件审计持久化。
 *
 * <p>使用真实 JDK HTTP 时服务器（端口 0 由内核分配）与 {@link HttpURLConnection} 验证状态码、
 * Content-Type、鉴权边界及停机刷盘行为；时间由可控 {@link AdminTestFixtures.TestClock} 驱动。</p>
 */
class AdminHealthPrometheusAuditTest {
    /** 管理 API 固定前缀。 */
    private static final String BASE = "/weaver/admin/v1";
    /** 只读令牌。 */
    private static final String VIEWER_TOKEN = "viewer-token";
    /** 运维令牌。 */
    private static final String OPERATOR_TOKEN = "operator-token";
    /** Jackson 解析器。 */
    private static final ObjectMapper MAPPER = new ObjectMapper();

    /**
     * 探针免鉴权：healthz 始终 200；readyz 随健康端口 ready 状态返回 200/503，并携带检查明细。
     */
    @Test
    void healthAndReadinessProbesWorkWithoutAuthentication() throws Exception {
        final AtomicBoolean ready = new AtomicBoolean(true);
        final AdminTestFixtures.TestClock clock = new AdminTestFixtures.TestClock(5_000_000L);
        HealthPort healthPort = new HealthPort() {
            @Override
            public HealthView snapshot() {
                Map<String, String> checks = new TreeMap<String, String>();
                checks.put("grpc", HealthView.STATUS_UP);
                checks.put("cp", ready.get() ? HealthView.STATUS_UP : HealthView.STATUS_DOWN);
                return new HealthView("node-h", true, ready.get(),
                        ready.get() ? HealthView.STATUS_UP : HealthView.STATUS_DOWN,
                        checks, clock.currentTimeMillis());
            }
        };
        AdminServerConfig config = AdminServerConfig.builder()
                .host("127.0.0.1").port(0)
                .addTokenSpec("viewer:VIEWER:" + VIEWER_TOKEN)
                .requestRatePerSecond(1_000L).writeRatePerSecond(1_000L)
                .build();
        AdminHttpServer server = new AdminHttpServer(config,
                AdminPorts.builder().health(healthPort).build(), clock, clock);
        server.start();
        try {
            HttpResult health = send(server.port(), "GET", BASE + "/healthz", null, null);
            assertThat(health.status).isEqualTo(200);
            assertThat(health.json.path("code").asText()).isEqualTo("OK");
            JsonNode healthData = health.json.path("data");
            assertThat(healthData.path("nodeId").asText()).isEqualTo("node-h");
            assertThat(healthData.path("alive").asBoolean()).isTrue();
            assertThat(healthData.path("ready").asBoolean()).isTrue();
            assertThat(healthData.path("checks").path("cp").asText()).isEqualTo("UP");
            assertThat(healthData.path("capturedAtMs").asLong()).isEqualTo(5_000_000L);

            HttpResult readyOk = send(server.port(), "GET", BASE + "/readyz", null, null);
            assertThat(readyOk.status).isEqualTo(200);
            assertThat(readyOk.json.path("data").path("ready").asBoolean()).isTrue();

            ready.set(false);
            HttpResult readyDown = send(server.port(), "GET", BASE + "/readyz", null, null);
            assertThat(readyDown.status).isEqualTo(503);
            assertThat(readyDown.json.path("code").asText()).isEqualTo("UNAVAILABLE");
            assertThat(readyDown.json.path("data").path("ready").asBoolean()).isFalse();
            assertThat(readyDown.json.path("data").path("checks").path("cp").asText()).isEqualTo("DOWN");

            // 就绪失败不影响 liveness：healthz 仍返回 200。
            HttpResult liveWhileNotReady = send(server.port(), "GET", BASE + "/healthz", null, null);
            assertThat(liveWhileNotReady.status).isEqualTo(200);
        } finally {
            server.stop();
        }
    }

    /**
     * Prometheus 文本端点：要求 VIEWER 鉴权、返回 text/plain 0.0.4、非法指标名清洗、不套 JSON 信封。
     */
    @Test
    void prometheusMetricsEndpointReturnsTextAndRequiresViewerToken() throws Exception {
        final AdminTestFixtures.TestClock clock = new AdminTestFixtures.TestClock(6_000_000L);
        final List<MetricView> metrics = Arrays.asList(
                new MetricView("cp_write_apply_total", 5L),
                new MetricView("ap_services", 3L, MetricView.TYPE_GAUGE),
                new MetricView("weird-name", 2L),
                new MetricView("9starts_with_digit", 1L));
        MetricsPort metricsPort = new MetricsPort() {
            @Override
            public List<MetricView> snapshot() {
                return metrics;
            }
        };
        AdminServerConfig config = AdminServerConfig.builder()
                .host("127.0.0.1").port(0)
                .addTokenSpec("viewer:VIEWER:" + VIEWER_TOKEN)
                .requestRatePerSecond(1_000L).writeRatePerSecond(1_000L)
                .build();
        AdminHttpServer server = new AdminHttpServer(config,
                AdminPorts.builder().metrics(metricsPort).build(), clock, clock);
        server.start();
        try {
            HttpResult anonymous = send(server.port(), "GET", BASE + "/metrics/prometheus", null, null);
            assertThat(anonymous.status).isEqualTo(401);

            HttpResult result = send(server.port(), "GET", BASE + "/metrics/prometheus", VIEWER_TOKEN, null);
            assertThat(result.status).isEqualTo(200);
            assertThat(result.contentType).startsWith("text/plain");
            assertThat(result.contentType).contains("version=0.0.4");
            assertThat(result.body).contains("# TYPE cp_write_apply_total counter");
            assertThat(result.body).contains("cp_write_apply_total 5");
            assertThat(result.body).contains("# TYPE ap_services gauge");
            assertThat(result.body).contains("ap_services 3");
            assertThat(result.body).contains("weird_name 2");
            assertThat(result.body).contains("_starts_with_digit 1");
            assertThat(result.body).doesNotContain("\"code\"");
            assertThat(result.body).doesNotContain("weird-name");
        } finally {
            server.stop();
        }
    }

    /**
     * 文件审计持久化：鉴权失败与受控写请求均落盘为 JSON Lines；停机前刷盘，文件不含明文令牌。
     */
    @Test
    void fileAuditLogPersistsDeniedAndWriteRecordsOnShutdown(@TempDir Path tempDir) throws Exception {
        Path auditFile = tempDir.resolve("audit/admin-audit.jsonl");
        AdminTestFixtures.TestClock clock = new AdminTestFixtures.TestClock(7_000_000L);
        AdminServerConfig config = AdminServerConfig.builder()
                .host("127.0.0.1").port(0)
                .addTokenSpec("viewer:VIEWER:" + VIEWER_TOKEN)
                .addTokenSpec("ops:OPERATOR:" + OPERATOR_TOKEN)
                .auditLogFile(auditFile.toString())
                .requestRatePerSecond(1_000L).writeRatePerSecond(1_000L)
                .build();
        AdminHttpServer server = new AdminHttpServer(config, AdminPorts.builder().build(), clock, clock);
        server.start();
        // 触发一条未认证 DENIED 审计。
        send(server.port(), "GET", BASE + "/services", null, null);
        // 触发一条已认证但能力未启用的写请求 FAILURE 审计（syncActions 端口为 null → 501）。
        String body = "{\"service\":{\"namespace\":\"default\",\"group\":\"default\","
                + "\"serviceName\":\"orders\",\"cluster\":\"default\"},"
                + "\"reason\":\"audit-test\",\"confirm\":true}";
        HttpResult write = send(server.port(), "POST", BASE + "/sync/digest-check", OPERATOR_TOKEN, body);
        assertThat(write.status).isEqualTo(501);
        server.stop();

        assertThat(Files.exists(auditFile)).isTrue();
        List<String> lines = Files.readAllLines(auditFile, StandardCharsets.UTF_8);
        assertThat(lines.size()).isEqualTo(2);
        JsonNode denied = MAPPER.readTree(lines.get(0));
        assertThat(denied.path("outcome").asText()).isEqualTo("DENIED");
        assertThat(denied.path("errorCode").asText()).isEqualTo("UNAUTHENTICATED");
        assertThat(denied.path("path").asText()).isEqualTo(BASE + "/services");
        JsonNode failure = MAPPER.readTree(lines.get(1));
        assertThat(failure.path("action").asText()).isEqualTo("sync.digest-check");
        assertThat(failure.path("principalId").asText()).isEqualTo("ops");
        assertThat(failure.path("role").asText()).isEqualTo("OPERATOR");
        assertThat(failure.path("target").asText()).isEqualTo("default/default/orders");
        assertThat(failure.path("reason").asText()).isEqualTo("audit-test");
        assertThat(failure.path("confirm").asBoolean()).isTrue();
        assertThat(failure.path("outcome").asText()).isEqualTo("FAILURE");
        assertThat(failure.path("errorCode").asText()).isEqualTo("UNSUPPORTED");
        assertThat(failure.path("timestampMs").asLong()).isEqualTo(7_000_000L);
        String raw = lines.get(0) + lines.get(1);
        assertThat(raw).doesNotContain(VIEWER_TOKEN).doesNotContain(OPERATOR_TOKEN).doesNotContain("Authorization");
        assertThat(raw).doesNotContain("\"token\"");
    }

    // ------------------------------------------------------------------
    // HTTP 客户端辅助
    // ------------------------------------------------------------------

    /** 发送一次真实 HTTP 请求并读取状态码、Content-Type 与响应体。 */
    private static HttpResult send(int port, String method, String path, String token, String jsonBody)
            throws IOException {
        URL url = new URL("http://127.0.0.1:" + port + path);
        HttpURLConnection connection = (HttpURLConnection) url.openConnection();
        connection.setRequestMethod(method);
        connection.setConnectTimeout(5_000);
        connection.setReadTimeout(5_000);
        if (token != null) {
            connection.setRequestProperty("Authorization", "Bearer " + token);
        }
        if (jsonBody != null) {
            byte[] bytes = jsonBody.getBytes(StandardCharsets.UTF_8);
            connection.setDoOutput(true);
            connection.setRequestProperty("Content-Type", "application/json; charset=utf-8");
            connection.setFixedLengthStreamingMode(bytes.length);
            OutputStream output = connection.getOutputStream();
            try {
                output.write(bytes);
                output.flush();
            } finally {
                output.close();
            }
        }
        int status = connection.getResponseCode();
        String contentType = connection.getContentType() == null ? "" : connection.getContentType();
        InputStream input = status >= 400 ? connection.getErrorStream() : connection.getInputStream();
        String body = input == null ? "" : readAll(input);
        connection.disconnect();
        return new HttpResult(status, contentType, body);
    }

    /** 读取流全部 UTF-8 文本。 */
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

    /** HTTP 响应结果。 */
    private static final class HttpResult {
        /** HTTP 状态码。 */
        private final int status;
        /** 响应 Content-Type。 */
        private final String contentType;
        /** 响应体文本。 */
        private final String body;
        /** 延迟解析的 JSON 根节点。 */
        private final JsonNode json;

        private HttpResult(int status, String contentType, String body) throws IOException {
            this.status = status;
            this.contentType = contentType;
            this.body = body;
            this.json = body.startsWith("{") ? MAPPER.readTree(body) : MAPPER.createObjectNode();
        }
    }
}
