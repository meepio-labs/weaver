package com.meepio.middleware.weaver.server.admin.http;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import com.meepio.middleware.weaver.common.error.ErrorCode;
import com.meepio.middleware.weaver.server.admin.AdminPorts;
import com.meepio.middleware.weaver.server.admin.config.AdminServerConfig;
import com.meepio.middleware.weaver.server.admin.cp.CpAdminWriteResult;
import com.meepio.middleware.weaver.server.admin.http.AdminTestFixtures.FakeBackend;
import com.meepio.middleware.weaver.server.admin.http.AdminTestFixtures.TestClock;
import com.meepio.middleware.weaver.server.admin.query.PageResult;
import com.meepio.middleware.weaver.server.admin.service.ServiceId;
import com.meepio.middleware.weaver.server.admin.service.ServiceSummary;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.net.HttpURLConnection;
import java.net.URL;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Base64;
import java.util.Collections;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * {@link AdminHttpServer} 端到端单测：启动真实 JDK HTTP 服务器（端口 0 由内核分配），
 * 通过 {@link HttpURLConnection} 验证传输层转换、响应信封、状态码映射、请求体限制、URL 解码与限流响应头。
 */
class AdminHttpServerTest {
    /** 测试用只读令牌。 */
    private static final String VIEWER_TOKEN = "viewer-token";
    /** 测试用运维令牌。 */
    private static final String OPERATOR_TOKEN = "operator-token";
    /** 管理 API 固定前缀。 */
    private static final String BASE = "/weaver/admin/v1";
    /** 测试用服务标识。 */
    private static final ServiceId SERVICE = ServiceId.of("ns", "default", "svc");

    /** Fake 领域端口。 */
    private final FakeBackend backend = new FakeBackend();
    /** 可控时钟。 */
    private final TestClock clock = new TestClock(1_000L);
    /** 本用例启动的服务器列表，统一在测试结束后关闭。 */
    private final List<AdminHttpServer> servers = new ArrayList<AdminHttpServer>();

    @AfterEach
    void stopServers() {
        for (AdminHttpServer server : servers) {
            server.stop();
        }
        servers.clear();
    }

    // ------------------------------------------------------------------
    // 夹具
    // ------------------------------------------------------------------

    /** 装配全部 Fake 端口。 */
    private AdminPorts allPorts() {
        return AdminPorts.builder()
                .serviceCatalog(backend)
                .instanceQueries(backend)
                .sessions(backend)
                .pushStatus(backend)
                .cluster(backend)
                .syncStatus(backend.syncStatusPort())
                .syncActions(backend)
                .cp(backend)
                .metrics(backend)
                .build();
    }

    /** 启动一个测试服务器（127.0.0.1、临时端口、viewer/operator/admin 三档令牌）。 */
    private AdminHttpServer startServer(AdminPorts ports, long requestRate, long writeRate, int maxBodyBytes)
            throws IOException {
        AdminServerConfig config = AdminServerConfig.builder()
                .host("127.0.0.1")
                .port(0)
                .tokenSpecs(Arrays.asList(
                        "viewer:VIEWER:" + VIEWER_TOKEN,
                        "operator:OPERATOR:" + OPERATOR_TOKEN))
                .workerThreads(2)
                .requestRatePerSecond(requestRate)
                .writeRatePerSecond(writeRate)
                .maxBodyBytes(maxBodyBytes)
                .build();
        AdminHttpServer server = new AdminHttpServer(config, ports, clock, clock);
        server.start();
        servers.add(server);
        return server;
    }

    /** 启动默认限流与服务端口的测试服务器。 */
    private AdminHttpServer startDefaultServer() throws IOException {
        return startServer(allPorts(), 1000L, 1000L, AdminServerConfig.DEFAULT_MAX_BODY_BYTES);
    }

    /** 构造一个服务摘要用于断言投影。 */
    private static ServiceSummary summary() {
        return ServiceSummary.builder()
                .service(SERVICE)
                .apRev(5L)
                .cpRev(7L)
                .instanceCount(2L)
                .healthyCount(2L)
                .sourceCount(1)
                .build();
    }

    /** 发送一次真实 HTTP 请求并收集状态、关键响应头与响应体。 */
    private static HttpResult send(int port, String method, String path, String token, String requestId,
                                   byte[] body) throws IOException {
        URL url = new URL("http://127.0.0.1:" + port + path);
        HttpURLConnection connection = (HttpURLConnection) url.openConnection();
        connection.setRequestMethod(method);
        connection.setConnectTimeout(5000);
        connection.setReadTimeout(5000);
        connection.setInstanceFollowRedirects(false);
        if (token != null) {
            connection.setRequestProperty("Authorization", "Bearer " + token);
        }
        if (requestId != null) {
            connection.setRequestProperty("X-Request-Id", requestId);
        }
        if (body != null) {
            connection.setDoOutput(true);
            connection.setRequestProperty("Content-Type", "application/json");
            connection.setFixedLengthStreamingMode(body.length);
            OutputStream output = connection.getOutputStream();
            output.write(body);
            output.close();
        }
        int status = connection.getResponseCode();
        InputStream input = status >= 400 ? connection.getErrorStream() : connection.getInputStream();
        byte[] responseBody = readAll(input);
        HttpResult result = new HttpResult();
        result.status = status;
        result.requestId = connection.getHeaderField("X-Request-Id");
        result.contentType = connection.getHeaderField("Content-Type");
        result.cacheControl = connection.getHeaderField("Cache-Control");
        result.retryAfter = connection.getHeaderField("Retry-After");
        result.rawBody = new String(responseBody, StandardCharsets.UTF_8);
        // 控制台页面等非 JSON 响应不解析 JSON，测试只需校验文本内容与 Content-Type。
        if (result.contentType != null && result.contentType.startsWith("application/json")) {
            result.json = AdminTestFixtures.MAPPER.readTree(responseBody);
        }
        connection.disconnect();
        return result;
    }

    /** 读完输入流；流为 null 时返回空数组。 */
    private static byte[] readAll(InputStream input) throws IOException {
        if (input == null) {
            return new byte[0];
        }
        ByteArrayOutputStream buffer = new ByteArrayOutputStream();
        byte[] chunk = new byte[1024];
        int read;
        while ((read = input.read(chunk)) != -1) {
            buffer.write(chunk, 0, read);
        }
        input.close();
        return buffer.toByteArray();
    }

    /** HTTP 响应结果快照。 */
    private static final class HttpResult {
        /** HTTP 状态码。 */
        int status;
        /** 响应头 X-Request-Id。 */
        String requestId;
        /** 响应头 Content-Type。 */
        String contentType;
        /** 响应头 Cache-Control。 */
        String cacheControl;
        /** 响应头 Retry-After（可为 null）。 */
        String retryAfter;
        /** 响应体原文。 */
        String rawBody;
        /** 响应体解析后的 JSON 信封。 */
        JsonNode json;
    }

    // ------------------------------------------------------------------
    // 生命周期与传输层基础
    // ------------------------------------------------------------------

    @Test
    void startAndStopAreIdempotent() throws Exception {
        AdminHttpServer server = startDefaultServer();
        int port = server.port();
        assertThat(port).isPositive();
        assertThat(server.isRunning()).isTrue();

        server.start();
        assertThat(server.port()).isEqualTo(port);

        server.stop();
        assertThat(server.isRunning()).isFalse();
        assertThat(server.port()).isZero();
        server.stop();
    }

    /** 内置管理控制台页面：GET / 与 /weaver/admin/console 免鉴权返回 HTML，API 仍要求认证。 */
    @Test
    void servesBuiltInConsolePageWithoutAuth() throws Exception {
        AdminHttpServer server = startDefaultServer();

        HttpResult console = send(server.port(), "GET", "/weaver/admin/console", null, null, null);
        assertThat(console.status).isEqualTo(200);
        assertThat(console.contentType).contains("text/html");
        assertThat(console.rawBody).contains("Weaver").contains("管理控制台");
        assertThat(console.requestId).isNotBlank();

        HttpResult root = send(server.port(), "GET", "/", null, null, null);
        assertThat(root.status).isEqualTo(200);
        assertThat(root.contentType).contains("text/html");

        HttpResult api = send(server.port(), "GET", BASE + "/services", null, null, null);
        assertThat(api.status).isEqualTo(401);
    }

    @Test
    void unauthenticatedRequestReturns401EnvelopeAndGeneratedRequestId() throws Exception {
        AdminHttpServer server = startDefaultServer();
        HttpResult result = send(server.port(), "GET", BASE + "/services", null, null, null);

        assertThat(result.status).isEqualTo(401);
        assertThat(result.contentType).isEqualTo("application/json; charset=utf-8");
        assertThat(result.cacheControl).isEqualTo("no-store");
        assertThat(result.json.get("code").asText()).isEqualTo("UNAUTHENTICATED");
        assertThat(result.json.get("retryable").asBoolean()).isFalse();
        assertThat(result.json.get("message").asText()).isEqualTo("authentication required");
        assertThat(result.requestId).matches("[A-Za-z0-9._-]{1,64}");
        assertThat(result.json.get("requestId").asText()).isEqualTo(result.requestId);
    }

    @Test
    void validRequestIdIsEchoedAndInvalidRequestIdIsReplaced() throws Exception {
        AdminHttpServer server = startDefaultServer();
        backend.servicesResult = PageResult.of(Collections.<ServiceSummary>emptyList(), 1, 50, 0L);

        HttpResult valid = send(server.port(), "GET", BASE + "/services", VIEWER_TOKEN, "trace-abc_1.2", null);
        assertThat(valid.status).isEqualTo(200);
        assertThat(valid.requestId).isEqualTo("trace-abc_1.2");
        assertThat(valid.json.get("requestId").asText()).isEqualTo("trace-abc_1.2");

        HttpResult invalid = send(server.port(), "GET", BASE + "/services", VIEWER_TOKEN, "bad$id", null);
        assertThat(invalid.status).isEqualTo(200);
        assertThat(invalid.requestId).matches("[A-Za-z0-9._-]{1,64}");
        assertThat(invalid.requestId).isNotEqualTo("bad$id");
        assertThat(invalid.json.get("requestId").asText()).isEqualTo(invalid.requestId);
    }

    // ------------------------------------------------------------------
    // 业务读写与路径/查询解析
    // ------------------------------------------------------------------

    @Test
    void servicesListReturnsPaginatedJsonAndPassesQuery() throws Exception {
        AdminHttpServer server = startDefaultServer();
        backend.servicesResult = PageResult.of(Collections.singletonList(summary()), 2, 10, 25L);

        HttpResult result = send(server.port(), "GET",
                BASE + "/services?namespace=ns&prefix=sv&page=2&pageSize=10", VIEWER_TOKEN, "trace-list", null);

        assertThat(result.status).isEqualTo(200);
        assertThat(result.json.get("code").asText()).isEqualTo("OK");
        JsonNode data = result.json.get("data");
        assertThat(data.get("page").asInt()).isEqualTo(2);
        assertThat(data.get("pageSize").asInt()).isEqualTo(10);
        assertThat(data.get("total").asLong()).isEqualTo(25L);
        assertThat(data.get("hasMore").asBoolean()).isTrue();
        assertThat(data.get("items").get(0).get("service").get("path").asText()).isEqualTo("ns/default/svc");

        assertThat(backend.lastServiceQuery.namespace()).isEqualTo("ns");
        assertThat(backend.lastServiceQuery.prefix()).isEqualTo("sv");
        assertThat(backend.lastServiceQuery.page().page()).isEqualTo(2);
        assertThat(backend.lastServiceQuery.page().pageSize()).isEqualTo(10);
    }

    @Test
    void encodedSlashInServiceNameIsDecodedWithoutSplittingSegments() throws Exception {
        AdminHttpServer server = startDefaultServer();
        backend.serviceSummary = summary();

        HttpResult result = send(server.port(), "GET",
                BASE + "/services/ns/svc%2Fweird?group=default", VIEWER_TOKEN, "trace-encoded", null);

        assertThat(result.status).isEqualTo(200);
        // 关键断言：编码的 %2F 只解码为路径段内容，不会被切成两段，服务标识完整还原为 svc/weird。
        assertThat(backend.lastDescribedService).isEqualTo(ServiceId.of("ns", "default", "svc/weird"));
    }

    @Test
    void cpWriteRoundTripsJsonBodyAndAuditsPrincipalFromToken() throws Exception {
        AdminHttpServer server = startDefaultServer();
        backend.writeResult = new CpAdminWriteResult(ErrorCode.OK, "created",
                "{\"resource\":\"ns/svc/default\"}".getBytes(StandardCharsets.UTF_8), 7L, "rv-7", false);

        ObjectNode body = AdminTestFixtures.objectNode();
        body.put("operation", "PUT_PERSISTENT_INSTANCE");
        body.put("reason", "manual operation");
        body.put("idempotencyKey", "k-1");
        ObjectNode payload = body.putObject("payload");
        payload.put("namespace", "ns");
        payload.put("serviceName", "svc");
        payload.put("cluster", "default");
        payload.put("host", "10.0.0.1");
        payload.put("port", 8080);

        HttpResult result = send(server.port(), "POST", BASE + "/cp/write", OPERATOR_TOKEN, "trace-write",
                AdminTestFixtures.jsonBytes(body));

        assertThat(result.status).isEqualTo(200);
        JsonNode data = result.json.get("data");
        assertThat(data.get("operation").asText()).isEqualTo("PUT_PERSISTENT_INSTANCE");
        assertThat(data.get("cpRev").asLong()).isEqualTo(7L);
        // CP 载荷是确定性二进制编码，管理 HTTP 统一以 Base64 文本投影，不暴露内部结构。
        assertThat(data.get("payload").asText()).isEqualTo(Base64.getEncoder().encodeToString(
                "{\"resource\":\"ns/svc/default\"}".getBytes(StandardCharsets.UTF_8)));
        assertThat(backend.lastWriteRequest.principal()).isEqualTo("operator");
        assertThat(backend.lastWriteRequest.operation()).isEqualTo("PUT_PERSISTENT_INSTANCE");
    }

    // ------------------------------------------------------------------
    // 能力未启用、错误输入与限流
    // ------------------------------------------------------------------

    @Test
    void unsupportedCapabilityReturns501() throws Exception {
        AdminHttpServer server = startServer(AdminPorts.builder().build(), 1000L, 1000L,
                AdminServerConfig.DEFAULT_MAX_BODY_BYTES);

        HttpResult result = send(server.port(), "GET", BASE + "/services", VIEWER_TOKEN, "trace-unsupported", null);

        assertThat(result.status).isEqualTo(501);
        assertThat(result.json.get("code").asText()).isEqualTo("UNSUPPORTED");
    }

    @Test
    void oversizedBodyIsRejectedWith400() throws Exception {
        AdminHttpServer server = startServer(allPorts(), 1000L, 1000L, 32);
        byte[] body = new byte[100];
        Arrays.fill(body, (byte) 'a');

        HttpResult result = send(server.port(), "POST", BASE + "/cp/write", OPERATOR_TOKEN, "trace-big", body);

        assertThat(result.status).isEqualTo(400);
        assertThat(result.json.get("code").asText()).isEqualTo("INVALID_ARGUMENT");
        assertThat(result.json.get("message").asText()).contains("max size");
        assertThat(backend.writeCalls).isZero();
    }

    @Test
    void invalidJsonBodyReturns400() throws Exception {
        AdminHttpServer server = startDefaultServer();

        HttpResult result = send(server.port(), "POST", BASE + "/cp/write", OPERATOR_TOKEN, "trace-bad-json",
                "{not-json}".getBytes(StandardCharsets.UTF_8));

        assertThat(result.status).isEqualTo(400);
        assertThat(result.json.get("code").asText()).isEqualTo("INVALID_ARGUMENT");
        assertThat(backend.writeCalls).isZero();
    }

    @Test
    void unknownEndpointReturns404Json() throws Exception {
        AdminHttpServer server = startDefaultServer();

        HttpResult result = send(server.port(), "GET", BASE + "/does-not-exist", VIEWER_TOKEN, "trace-404", null);

        assertThat(result.status).isEqualTo(404);
        assertThat(result.json.get("code").asText()).isEqualTo("NOT_FOUND");
        assertThat(result.contentType).isEqualTo("application/json; charset=utf-8");
    }

    @Test
    void rateLimitedRequestReturns429WithRetryAfterHeader() throws Exception {
        AdminHttpServer server = startServer(allPorts(), 1L, 1000L, AdminServerConfig.DEFAULT_MAX_BODY_BYTES);
        backend.servicesResult = PageResult.of(Collections.<ServiceSummary>emptyList(), 1, 50, 0L);

        HttpResult first = send(server.port(), "GET", BASE + "/services", VIEWER_TOKEN, "trace-rl-1", null);
        assertThat(first.status).isEqualTo(200);

        HttpResult second = send(server.port(), "GET", BASE + "/services", VIEWER_TOKEN, "trace-rl-2", null);
        assertThat(second.status).isEqualTo(429);
        assertThat(second.retryAfter).isEqualTo("1");
        assertThat(second.json.get("code").asText()).isEqualTo("RATE_LIMITED");
        assertThat(second.json.get("retryable").asBoolean()).isTrue();
        assertThat(second.json.get("retryAfterMs").asLong()).isEqualTo(1000L);
    }
}
