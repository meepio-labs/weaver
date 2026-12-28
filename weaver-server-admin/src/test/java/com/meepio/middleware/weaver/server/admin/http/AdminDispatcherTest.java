package com.meepio.middleware.weaver.server.admin.http;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import com.meepio.middleware.weaver.common.error.ErrorCode;
import com.meepio.middleware.weaver.common.error.ErrorInfo;
import com.meepio.middleware.weaver.common.error.RegistryException;
import com.meepio.middleware.weaver.server.admin.AdminPorts;
import com.meepio.middleware.weaver.server.admin.audit.AdminAuditRecord;
import com.meepio.middleware.weaver.server.admin.audit.AdminAuditRecorder;
import com.meepio.middleware.weaver.server.admin.audit.InMemoryAdminAuditLog;
import com.meepio.middleware.weaver.server.admin.auth.StaticBearerTokenAuthenticator;
import com.meepio.middleware.weaver.server.admin.cluster.ClusterOverview;
import com.meepio.middleware.weaver.server.admin.cluster.MemberView;
import com.meepio.middleware.weaver.server.admin.cluster.RaftOverview;
import com.meepio.middleware.weaver.server.admin.config.AdminServerConfig;
import com.meepio.middleware.weaver.server.admin.cp.CpAdminReadResult;
import com.meepio.middleware.weaver.server.admin.cp.CpAdminWriteResult;
import com.meepio.middleware.weaver.server.admin.instance.InstanceView;
import com.meepio.middleware.weaver.server.admin.instance.InstanceViewMode;
import com.meepio.middleware.weaver.server.admin.metrics.MetricView;
import com.meepio.middleware.weaver.server.admin.push.PushStatusView;
import com.meepio.middleware.weaver.server.admin.query.PageResult;
import com.meepio.middleware.weaver.server.admin.service.ServiceId;
import com.meepio.middleware.weaver.server.admin.service.ServiceSummary;
import com.meepio.middleware.weaver.server.admin.session.SessionView;
import com.meepio.middleware.weaver.server.admin.sync.SyncActionResult;
import com.meepio.middleware.weaver.server.admin.sync.SyncStatusView;
import com.meepio.middleware.weaver.server.admin.http.AdminTestFixtures.FakeBackend;
import com.meepio.middleware.weaver.server.admin.http.AdminTestFixtures.TestClock;
import org.junit.jupiter.api.Test;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.util.Arrays;
import java.util.Base64;
import java.util.Collections;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * {@link AdminDispatcher} 单测：覆盖路由匹配、认证鉴权、能力未启用、参数校验、CP 写高危规则、
 * 审计记录与两级限流等管理面核心语义。
 */
class AdminDispatcherTest {
    /** 测试用只读令牌。 */
    private static final String VIEWER_TOKEN = "viewer-token";
    /** 测试用运维令牌。 */
    private static final String OPERATOR_TOKEN = "operator-token";
    /** 测试用管理员令牌。 */
    private static final String ADMIN_TOKEN = "admin-token";
    /** 管理 API 固定前缀。 */
    private static final String BASE = "/weaver/admin/v1";
    /** 测试用服务标识。 */
    private static final ServiceId SERVICE = ServiceId.of("ns", "default", "svc");

    /** Fake 领域端口。 */
    private final FakeBackend backend = new FakeBackend();
    /** 可控时钟。 */
    private final TestClock clock = new TestClock(1_000L);
    /** 内存审计日志。 */
    private final InMemoryAdminAuditLog auditLog = new InMemoryAdminAuditLog(100);

    // ------------------------------------------------------------------
    // 夹具方法
    // ------------------------------------------------------------------

    /**
     * 按给定配置构造分发器（令牌规格固定为 viewer/operator/admin 三档）。
     *
     * @param configBuilder 配置构造器
     * @param ports         端口集合
     * @return 分发器
     */
    private AdminDispatcher dispatcher(AdminServerConfig.Builder configBuilder, AdminPorts ports) {
        AdminServerConfig config = configBuilder
                .host("127.0.0.1")
                .port(0)
                .tokenSpecs(Arrays.asList(
                        "viewer:VIEWER:" + VIEWER_TOKEN,
                        "operator:OPERATOR:" + OPERATOR_TOKEN,
                        "admin:ADMIN:" + ADMIN_TOKEN))
                .build();
        AdminAuditRecorder recorder = new AdminAuditRecorder(auditLog, clock);
        return new AdminDispatcher(config, ports, new StaticBearerTokenAuthenticator(config.tokenSpecs()),
                recorder, auditLog, new AdminJsonViews(), clock, clock);
    }

    /**
     * 构造默认分发器：高限流阈值（避免非限流用例误触发）+ 全部 Fake 端口装配。
     *
     * @return 分发器
     */
    private AdminDispatcher defaultDispatcher() {
        return dispatcher(AdminServerConfig.builder()
                .requestRatePerSecond(1000L)
                .writeRatePerSecond(1000L), allPorts());
    }

    /** @return 装配全部 Fake 端口的端口集合 */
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

    /** 把响应信封解析为 JSON 节点，便于断言 data 字段与状态。 */
    private static JsonNode envelope(AdminHttpResponse response) {
        try {
            return AdminTestFixtures.MAPPER.readTree(new AdminJsonViews().envelope(response));
        } catch (IOException e) {
            throw new IllegalStateException("failed to parse envelope", e);
        }
    }

    /** 构造一个 CP 写请求体（低危操作，带服务键载荷）。 */
    private static ObjectNode cpWriteBody(String operation) {
        ObjectNode body = AdminTestFixtures.objectNode();
        body.put("operation", operation);
        ObjectNode payload = body.putObject("payload");
        payload.put("namespace", "ns");
        payload.put("serviceName", "svc");
        payload.put("group", "default");
        payload.put("cluster", "default");
        payload.put("host", "10.0.0.1");
        payload.put("port", 8080);
        body.put("reason", "manual operation");
        return body;
    }

    /** 构造同步动作请求体。 */
    private static ObjectNode syncBody() {
        ObjectNode body = AdminTestFixtures.objectNode();
        ObjectNode service = body.putObject("service");
        service.put("namespace", "ns");
        service.put("serviceName", "svc");
        service.put("group", "default");
        service.put("cluster", "default");
        body.put("reason", "manual check");
        return body;
    }

    // ------------------------------------------------------------------
    // 认证、鉴权与能力未启用
    // ------------------------------------------------------------------

    /** 未携带认证头的请求返回 401，并落一条 DENIED 审计记录（操作人为占位符）。 */
    @Test
    void unauthenticatedRequestReturns401AndAudits() {
        AdminDispatcher dispatcher = defaultDispatcher();
        AdminHttpResponse response = dispatcher.handle(AdminTestFixtures.request(
                "GET", BASE + "/services", null, null, null, "req-unauth", 1_000L));

        assertThat(response.code()).isEqualTo(ErrorCode.UNAUTHENTICATED);
        assertThat(response.status()).isEqualTo(401);
        assertThat(response.requestId()).isEqualTo("req-unauth");

        List<AdminAuditRecord> records = auditLog.latest(10);
        assertThat(records).hasSize(1);
        AdminAuditRecord record = records.get(0);
        assertThat(record.outcome()).isEqualTo(AdminAuditRecord.Outcome.DENIED);
        assertThat(record.principalId()).isEqualTo("-");
        assertThat(record.role()).isEqualTo("-");
        assertThat(record.errorCode()).isEqualTo(ErrorCode.UNAUTHENTICATED.name());
        assertThat(record.action()).isEqualTo("authenticate");
    }

    /** VIEWER 调用受控同步动作返回 403，并落 DENIED 审计；处理器不被调用。 */
    @Test
    void viewerCannotTriggerSyncAction() {
        backend.syncActionResult = new SyncActionResult("digest-check", SERVICE, true, 1, "ok");
        AdminDispatcher dispatcher = defaultDispatcher();
        AdminHttpResponse response = dispatcher.handle(AdminTestFixtures.request(
                "POST", BASE + "/sync/digest-check", null, VIEWER_TOKEN,
                AdminTestFixtures.jsonBytes(syncBody()), "req-forbidden", 1_000L));

        assertThat(response.code()).isEqualTo(ErrorCode.PERMISSION_DENIED);
        assertThat(response.status()).isEqualTo(403);
        assertThat(backend.syncActionCalls).isZero();
        AdminAuditRecord record = auditLog.latest(1).get(0);
        assertThat(record.outcome()).isEqualTo(AdminAuditRecord.Outcome.DENIED);
        assertThat(record.principalId()).isEqualTo("viewer");
        assertThat(record.action()).isEqualTo("sync.digest-check");
    }

    /** VIEWER 调用 CP 写路由同样被角色校验拦截。 */
    @Test
    void viewerCannotCallCpWrite() {
        AdminDispatcher dispatcher = defaultDispatcher();
        AdminHttpResponse response = dispatcher.handle(AdminTestFixtures.request(
                "POST", BASE + "/cp/write", null, VIEWER_TOKEN,
                AdminTestFixtures.jsonBytes(cpWriteBody("PUT_PERSISTENT_INSTANCE")), "req-v-write", 1_000L));

        assertThat(response.code()).isEqualTo(ErrorCode.PERMISSION_DENIED);
        assertThat(backend.writeCalls).isZero();
    }

    /** 端口未启用（null）时，读与写路由均返回 501 UNSUPPORTED，不伪造空数据。 */
    @Test
    void nullCapabilityPortReturnsUnsupported() {
        AdminDispatcher dispatcher = dispatcher(AdminServerConfig.builder()
                .requestRatePerSecond(1000L)
                .writeRatePerSecond(1000L), AdminPorts.builder().build());

        AdminHttpResponse readResponse = dispatcher.handle(AdminTestFixtures.request(
                "GET", BASE + "/services", null, VIEWER_TOKEN, null, "req-null-read", 1_000L));
        assertThat(readResponse.code()).isEqualTo(ErrorCode.UNSUPPORTED);
        assertThat(readResponse.status()).isEqualTo(501);

        AdminHttpResponse writeResponse = dispatcher.handle(AdminTestFixtures.request(
                "POST", BASE + "/cp/write", null, OPERATOR_TOKEN,
                AdminTestFixtures.jsonBytes(cpWriteBody("PUT_PERSISTENT_INSTANCE")), "req-null-write", 1_000L));
        assertThat(writeResponse.code()).isEqualTo(ErrorCode.UNSUPPORTED);
        assertThat(writeResponse.status()).isEqualTo(501);
        AdminAuditRecord record = auditLog.latest(1).get(0);
        assertThat(record.outcome()).isEqualTo(AdminAuditRecord.Outcome.FAILURE);
        assertThat(record.errorCode()).isEqualTo(ErrorCode.UNSUPPORTED.name());
    }

    /** 未知路径与错误前缀返回 404。 */
    @Test
    void unknownEndpointReturns404() {
        AdminDispatcher dispatcher = defaultDispatcher();
        assertThat(dispatcher.handle(AdminTestFixtures.request(
                "GET", BASE + "/unknown", null, VIEWER_TOKEN, null, "req-404-a", 1_000L)).code())
                .isEqualTo(ErrorCode.NOT_FOUND);
        assertThat(dispatcher.handle(AdminTestFixtures.request(
                "GET", "/other/path", null, VIEWER_TOKEN, null, "req-404-b", 1_000L)).code())
                .isEqualTo(ErrorCode.NOT_FOUND);
    }

    // ------------------------------------------------------------------
    // 服务目录与实例视图
    // ------------------------------------------------------------------

    /** 服务目录分页查询：透传查询参数并输出分页信封。 */
    @Test
    void listServicesPassesQueryAndProjectsPage() {
        ServiceSummary summary = ServiceSummary.builder()
                .service(SERVICE).apRev(5L).cpRev(7L).instanceCount(1L)
                .healthyCount(1L).unhealthyCount(0L).unknownCount(0L)
                .tombstoneCount(0L).sourceCount(1).build();
        backend.servicesResult = PageResult.of(Collections.singletonList(summary), 2, 10, 25L);
        AdminDispatcher dispatcher = defaultDispatcher();

        AdminHttpResponse response = dispatcher.handle(AdminTestFixtures.request(
                "GET", BASE + "/services", "namespace=ns&prefix=sv&page=2&pageSize=10",
                VIEWER_TOKEN, null, "req-list", 1_000L));

        assertThat(response.code()).isEqualTo(ErrorCode.OK);
        assertThat(response.status()).isEqualTo(200);
        JsonNode data = envelope(response).get("data");
        assertThat(data.get("page").asInt()).isEqualTo(2);
        assertThat(data.get("pageSize").asInt()).isEqualTo(10);
        assertThat(data.get("total").asLong()).isEqualTo(25L);
        assertThat(data.get("items").get(0).get("service").get("serviceName").asText()).isEqualTo("svc");
        assertThat(data.get("items").get(0).get("apRev").asLong()).isEqualTo(5L);

        assertThat(backend.lastServiceQuery.namespace()).isEqualTo("ns");
        assertThat(backend.lastServiceQuery.prefix()).isEqualTo("sv");
        assertThat(backend.lastServiceQuery.page().page()).isEqualTo(2);
        assertThat(backend.lastServiceQuery.page().pageSize()).isEqualTo(10);
    }

    /** 服务详情不存在返回 404。 */
    @Test
    void describeServiceNotFoundReturns404() {
        backend.serviceSummary = null;
        AdminDispatcher dispatcher = defaultDispatcher();
        AdminHttpResponse response = dispatcher.handle(AdminTestFixtures.request(
                "GET", BASE + "/services/ns/svc", null, VIEWER_TOKEN, null, "req-desc", 1_000L));

        assertThat(response.code()).isEqualTo(ErrorCode.NOT_FOUND);
        assertThat(response.status()).isEqualTo(404);
        assertThat(backend.lastDescribedService).isEqualTo(SERVICE);
    }

    /** 服务标识接口必须显式携带 group 查询参数，缺失返回 400 INVALID_ARGUMENT。 */
    @Test
    void serviceEndpointsRequireExplicitGroupQueryParameter() {
        AdminDispatcher dispatcher = defaultDispatcher();
        AdminHttpResponse response = dispatcher.handle(AdminTestFixtures.requestWithoutGroup(
                "GET", BASE + "/services/ns/svc", null, VIEWER_TOKEN, null, "req-no-group", 1_000L));
        assertThat(response.code()).isEqualTo(ErrorCode.INVALID_ARGUMENT);
        assertThat(response.status()).isEqualTo(400);
    }

    /** 业务合并视图必须隐藏内部账本字段与墓碑字段。 */
    @Test
    void mergedInstanceViewHidesInternalFields() {
        backend.instancesResult = PageResult.of(
                Collections.singletonList(FakeBackend.sampleInstance(SERVICE)), 1, 50, 1L);
        AdminDispatcher dispatcher = defaultDispatcher();

        AdminHttpResponse response = dispatcher.handle(AdminTestFixtures.request(
                "GET", BASE + "/services/ns/svc/instances", "view=merged",
                VIEWER_TOKEN, null, "req-inst-merged", 1_000L));

        assertThat(response.code()).isEqualTo(ErrorCode.OK);
        JsonNode item = envelope(response).get("data").get("items").get(0);
        assertThat(item.get("host").asText()).isEqualTo("10.0.0.1");
        assertThat(item.get("health").asText()).isEqualTo("HEALTHY");
        assertThat(item.has("sourceNodeId")).isFalse();
        assertThat(item.has("sessionId")).isFalse();
        assertThat(item.has("epoch")).isFalse();
        assertThat(item.has("deleted")).isFalse();
        assertThat(item.has("debugView")).isFalse();
        assertThat(backend.lastInstanceMode).isEqualTo(InstanceViewMode.CLIENT_MERGED);
        assertThat(backend.lastInstanceQuery.includeTombstones()).isFalse();
    }

    /** 内部调试视图展示内部字段与墓碑，并标注 debugView=true。 */
    @Test
    void debugInstanceViewShowsInternalFieldsAndTombstones() {
        backend.instancesResult = PageResult.of(
                Collections.singletonList(FakeBackend.sampleInstance(SERVICE)), 1, 50, 1L);
        AdminDispatcher dispatcher = defaultDispatcher();

        AdminHttpResponse response = dispatcher.handle(AdminTestFixtures.request(
                "GET", BASE + "/services/ns/svc/instances",
                "view=internal&includeTombstones=true", VIEWER_TOKEN, null, "req-inst-debug", 1_000L));

        assertThat(response.code()).isEqualTo(ErrorCode.OK);
        JsonNode item = envelope(response).get("data").get("items").get(0);
        assertThat(item.get("sourceNodeId").asText()).isEqualTo("node-a");
        assertThat(item.get("sessionId").asText()).isEqualTo("sess-1");
        assertThat(item.get("epoch").asLong()).isEqualTo(3L);
        assertThat(item.get("deleted").asBoolean()).isTrue();
        assertThat(item.get("debugView").asBoolean()).isTrue();
        assertThat(backend.lastInstanceMode).isEqualTo(InstanceViewMode.INTERNAL_DEBUG);
        assertThat(backend.lastInstanceQuery.includeTombstones()).isTrue();
    }

    /** 业务合并视图下请求 includeTombstones=true 属于非法参数，且不触达端口。 */
    @Test
    void includeTombstonesRejectedForMergedView() {
        AdminDispatcher dispatcher = defaultDispatcher();
        AdminHttpResponse response = dispatcher.handle(AdminTestFixtures.request(
                "GET", BASE + "/services/ns/svc/instances", "includeTombstones=true",
                VIEWER_TOKEN, null, "req-inst-bad", 1_000L));

        assertThat(response.code()).isEqualTo(ErrorCode.INVALID_ARGUMENT);
        assertThat(response.status()).isEqualTo(400);
        assertThat(backend.lastInstanceQuery).isNull();
    }

    /** 实例详情：非法端口/视图模式返回 400，合法请求透传 host/port/view。 */
    @Test
    void describeInstanceValidatesPortAndMode() {
        AdminDispatcher dispatcher = defaultDispatcher();
        AdminHttpResponse badPort = dispatcher.handle(AdminTestFixtures.request(
                "GET", BASE + "/services/ns/svc/instances/10.0.0.1/notaport", "view=merged",
                VIEWER_TOKEN, null, "req-inst-port", 1_000L));
        assertThat(badPort.code()).isEqualTo(ErrorCode.INVALID_ARGUMENT);

        AdminHttpResponse badView = dispatcher.handle(AdminTestFixtures.request(
                "GET", BASE + "/services/ns/svc/instances/10.0.0.1/8080", "view=weird",
                VIEWER_TOKEN, null, "req-inst-view", 1_000L));
        assertThat(badView.code()).isEqualTo(ErrorCode.INVALID_ARGUMENT);

        backend.instanceView = FakeBackend.sampleInstance(SERVICE);
        AdminHttpResponse ok = dispatcher.handle(AdminTestFixtures.request(
                "GET", BASE + "/services/ns/svc/instances/10.0.0.1/8080", "view=debug",
                VIEWER_TOKEN, null, "req-inst-ok", 1_000L));
        assertThat(ok.code()).isEqualTo(ErrorCode.OK);
        assertThat(backend.lastInstanceDescribeHost).isEqualTo("10.0.0.1");
        assertThat(backend.lastInstanceDescribePort).isEqualTo(8080);
        assertThat(backend.lastInstanceMode).isEqualTo(InstanceViewMode.INTERNAL_DEBUG);
    }

    /** 非法分页参数返回 400，而不是静默归一化。 */
    @Test
    void invalidPageParameterReturns400() {
        AdminDispatcher dispatcher = defaultDispatcher();
        AdminHttpResponse response = dispatcher.handle(AdminTestFixtures.request(
                "GET", BASE + "/services", "page=abc", VIEWER_TOKEN, null, "req-bad-page", 1_000L));
        assertThat(response.code()).isEqualTo(ErrorCode.INVALID_ARGUMENT);
        assertThat(response.status()).isEqualTo(400);
    }

    // ------------------------------------------------------------------
    // CP 读写
    // ------------------------------------------------------------------

    /** CP 写成功：返回 CP 投影数据，审计记录操作人来自认证主体而非请求体。 */
    @Test
    void cpWriteSuccessReturnsDataAndAudits() {
        backend.writeResult = new CpAdminWriteResult(ErrorCode.OK, "created",
                "{\"id\":1}".getBytes(StandardCharsets.UTF_8), 42L, "rv-1", false);
        AdminDispatcher dispatcher = defaultDispatcher();
        ObjectNode body = cpWriteBody("PUT_PERSISTENT_INSTANCE");
        body.put("reason", "add node");
        body.put("idempotencyKey", "k-1");
        body.put("requestHash", "hash-1");

        AdminHttpResponse response = dispatcher.handle(AdminTestFixtures.request(
                "POST", BASE + "/cp/write", null, OPERATOR_TOKEN,
                AdminTestFixtures.jsonBytes(body), "req-cp-ok", 1_000L));

        assertThat(response.code()).isEqualTo(ErrorCode.OK);
        assertThat(response.status()).isEqualTo(200);
        JsonNode data = envelope(response).get("data");
        assertThat(data.get("operation").asText()).isEqualTo("PUT_PERSISTENT_INSTANCE");
        assertThat(data.get("cpRev").asLong()).isEqualTo(42L);
        assertThat(data.get("resourceVersion").asText()).isEqualTo("rv-1");
        assertThat(data.get("replayed").asBoolean()).isFalse();
        assertThat(data.get("payload").asText()).isEqualTo(
                Base64.getEncoder().encodeToString("{\"id\":1}".getBytes(StandardCharsets.UTF_8)));

        assertThat(backend.lastWriteRequest.principal()).isEqualTo("operator");
        assertThat(backend.lastWriteRequest.operation()).isEqualTo("PUT_PERSISTENT_INSTANCE");
        assertThat(backend.lastWriteRequest.idempotencyKey()).isEqualTo("k-1");
        assertThat(backend.lastWriteRequest.requestHash()).isEqualTo("hash-1");

        AdminAuditRecord record = auditLog.latest(1).get(0);
        assertThat(record.outcome()).isEqualTo(AdminAuditRecord.Outcome.SUCCESS);
        assertThat(record.principalId()).isEqualTo("operator");
        assertThat(record.role()).isEqualTo("OPERATOR");
        assertThat(record.action()).isEqualTo("cp.write");
        assertThat(record.target()).isEqualTo("ns/default/svc");
        assertThat(record.reason()).isEqualTo("add node");
        assertThat(record.confirm()).isFalse();
        assertThat(record.errorCode()).isEqualTo("OK");
    }

    /** CP 写业务失败：HTTP 状态由错误码派生，保留 cp 数据用于幂等重放判断，并落 FAILURE 审计。 */
    @Test
    void cpWriteBusinessFailureKeepsDataAndMapsStatus() {
        backend.writeResult = new CpAdminWriteResult(ErrorCode.IDEMPOTENCY_CONFLICT,
                "same key different payload", "{}".getBytes(StandardCharsets.UTF_8), 7L, "", true);
        AdminDispatcher dispatcher = defaultDispatcher();

        AdminHttpResponse response = dispatcher.handle(AdminTestFixtures.request(
                "POST", BASE + "/cp/write", null, OPERATOR_TOKEN,
                AdminTestFixtures.jsonBytes(cpWriteBody("PUT_PERSISTENT_INSTANCE")),
                "req-cp-conflict", 1_000L));

        assertThat(response.code()).isEqualTo(ErrorCode.IDEMPOTENCY_CONFLICT);
        assertThat(response.status()).isEqualTo(409);
        JsonNode data = envelope(response).get("data");
        assertThat(data.get("cpRev").asLong()).isEqualTo(7L);
        assertThat(data.get("replayed").asBoolean()).isTrue();

        AdminAuditRecord record = auditLog.latest(1).get(0);
        assertThat(record.outcome()).isEqualTo(AdminAuditRecord.Outcome.FAILURE);
        assertThat(record.errorCode()).isEqualTo(ErrorCode.IDEMPOTENCY_CONFLICT.name());
    }

    /** 请求体携带 principal 字段必须被拒绝（防止身份伪造）。 */
    @Test
    void cpWriteRejectsPrincipalInBody() {
        AdminDispatcher dispatcher = defaultDispatcher();
        ObjectNode body = cpWriteBody("PUT_PERSISTENT_INSTANCE");
        body.put("principal", "evil-admin");

        AdminHttpResponse response = dispatcher.handle(AdminTestFixtures.request(
                "POST", BASE + "/cp/write", null, OPERATOR_TOKEN,
                AdminTestFixtures.jsonBytes(body), "req-cp-principal", 1_000L));

        assertThat(response.code()).isEqualTo(ErrorCode.INVALID_ARGUMENT);
        assertThat(response.status()).isEqualTo(400);
        assertThat(backend.writeCalls).isZero();
        assertThat(auditLog.latest(1).get(0).outcome()).isEqualTo(AdminAuditRecord.Outcome.FAILURE);
    }

    /** 高危操作（ACL）：OPERATOR 被拒；ADMIN 未确认被拒；ADMIN 确认后成功。 */
    @Test
    void cpWriteHighRiskOperationRules() {
        backend.writeResult = new CpAdminWriteResult(ErrorCode.OK, "updated",
                new byte[0], 11L, "rv-11", false);
        AdminDispatcher dispatcher = defaultDispatcher();

        // 1) OPERATOR 即使 confirm=true 也不能执行高危操作。
        ObjectNode operatorBody = cpWriteBody("PUT_ACL_ENTRY");
        operatorBody.put("confirm", true);
        AdminHttpResponse denied = dispatcher.handle(AdminTestFixtures.request(
                "POST", BASE + "/cp/write", null, OPERATOR_TOKEN,
                AdminTestFixtures.jsonBytes(operatorBody), "req-acl-op", 1_000L));
        assertThat(denied.code()).isEqualTo(ErrorCode.PERMISSION_DENIED);
        assertThat(denied.status()).isEqualTo(403);
        assertThat(backend.writeCalls).isZero();
        assertThat(auditLog.latest(1).get(0).outcome()).isEqualTo(AdminAuditRecord.Outcome.DENIED);

        // 2) ADMIN 未显式确认视为参数非法。
        ObjectNode adminNoConfirm = cpWriteBody("PUT_ACL_ENTRY");
        AdminHttpResponse notConfirmed = dispatcher.handle(AdminTestFixtures.request(
                "POST", BASE + "/cp/write", null, ADMIN_TOKEN,
                AdminTestFixtures.jsonBytes(adminNoConfirm), "req-acl-nc", 1_000L));
        assertThat(notConfirmed.code()).isEqualTo(ErrorCode.INVALID_ARGUMENT);
        assertThat(notConfirmed.status()).isEqualTo(400);
        assertThat(backend.writeCalls).isZero();
        assertThat(auditLog.latest(1).get(0).outcome()).isEqualTo(AdminAuditRecord.Outcome.FAILURE);

        // 3) ADMIN + confirm=true 才能进入 CP 写端口。
        ObjectNode adminConfirmed = cpWriteBody("PUT_ACL_ENTRY");
        adminConfirmed.put("confirm", true);
        AdminHttpResponse ok = dispatcher.handle(AdminTestFixtures.request(
                "POST", BASE + "/cp/write", null, ADMIN_TOKEN,
                AdminTestFixtures.jsonBytes(adminConfirmed), "req-acl-ok", 1_000L));
        assertThat(ok.code()).isEqualTo(ErrorCode.OK);
        assertThat(backend.writeCalls).isEqualTo(1);
        AdminAuditRecord record = auditLog.latest(1).get(0);
        assertThat(record.outcome()).isEqualTo(AdminAuditRecord.Outcome.SUCCESS);
        assertThat(record.confirm()).isTrue();
        assertThat(record.principalId()).isEqualTo("admin");
    }

    /** 服务级探测策略属于普通运维操作：OPERATOR 无需二次确认即可执行。 */
    @Test
    void cpWriteProbePolicyAllowedForOperatorWithoutConfirm() {
        backend.writeResult = new CpAdminWriteResult(ErrorCode.OK, "updated",
                new byte[0], 12L, "rv-12", false);
        AdminDispatcher dispatcher = defaultDispatcher();

        AdminHttpResponse response = dispatcher.handle(AdminTestFixtures.request(
                "POST", BASE + "/cp/write", null, OPERATOR_TOKEN,
                AdminTestFixtures.jsonBytes(cpWriteBody("PUT_PROBE_POLICY")), "req-probe-policy", 1_000L));

        assertThat(response.code()).isEqualTo(ErrorCode.OK);
        assertThat(backend.writeCalls).isEqualTo(1);
        assertThat(backend.lastWriteRequest.operation()).isEqualTo("PUT_PROBE_POLICY");
        AdminAuditRecord record = auditLog.latest(1).get(0);
        assertThat(record.outcome()).isEqualTo(AdminAuditRecord.Outcome.SUCCESS);
        assertThat(record.confirm()).isFalse();
    }

    /** 未知 CP 操作名被拒绝并审计失败。 */
    @Test
    void cpWriteUnknownOperationRejected() {
        AdminDispatcher dispatcher = defaultDispatcher();
        AdminHttpResponse response = dispatcher.handle(AdminTestFixtures.request(
                "POST", BASE + "/cp/write", null, OPERATOR_TOKEN,
                AdminTestFixtures.jsonBytes(cpWriteBody("DROP_DATABASE")), "req-cp-unknown", 1_000L));

        assertThat(response.code()).isEqualTo(ErrorCode.INVALID_ARGUMENT);
        assertThat(backend.writeCalls).isZero();
        assertThat(auditLog.latest(1).get(0).outcome()).isEqualTo(AdminAuditRecord.Outcome.FAILURE);
    }

    /** 非法 JSON 与缺少必填 reason 的 CP 写请求返回 400 并审计失败。 */
    @Test
    void cpWriteRejectsInvalidJsonAndMissingReason() {
        AdminDispatcher dispatcher = defaultDispatcher();
        AdminHttpResponse badJson = dispatcher.handle(AdminTestFixtures.request(
                "POST", BASE + "/cp/write", null, OPERATOR_TOKEN,
                "{".getBytes(StandardCharsets.UTF_8), "req-cp-badjson", 1_000L));
        assertThat(badJson.code()).isEqualTo(ErrorCode.INVALID_ARGUMENT);

        ObjectNode noReason = AdminTestFixtures.objectNode();
        noReason.put("operation", "PUT_PERSISTENT_INSTANCE");
        AdminHttpResponse missingReason = dispatcher.handle(AdminTestFixtures.request(
                "POST", BASE + "/cp/write", null, OPERATOR_TOKEN,
                AdminTestFixtures.jsonBytes(noReason), "req-cp-noreason", 1_000L));
        assertThat(missingReason.code()).isEqualTo(ErrorCode.INVALID_ARGUMENT);
        assertThat(backend.writeCalls).isZero();
        assertThat(auditLog.latest(2)).hasSize(2);
    }

    /** CP 读：透传 query/consistency 并输出结果；缺少 query 返回 400。 */
    @Test
    void cpReadReturnsResultAndValidatesQuery() {
        backend.readResult = new CpAdminReadResult(
                "{\"x\":1}".getBytes(StandardCharsets.UTF_8), 99L, "READ_INDEX");
        AdminDispatcher dispatcher = defaultDispatcher();

        AdminHttpResponse ok = dispatcher.handle(AdminTestFixtures.request(
                "GET", BASE + "/cp/read", "query=namespace/ns%2Fsvc&consistency=READ_INDEX",
                VIEWER_TOKEN, null, "req-cp-read", 1_000L));
        assertThat(ok.code()).isEqualTo(ErrorCode.OK);
        JsonNode data = envelope(ok).get("data");
        assertThat(data.get("cpRev").asLong()).isEqualTo(99L);
        assertThat(data.get("servedConsistency").asText()).isEqualTo("READ_INDEX");
        assertThat(data.get("payload").asText()).isEqualTo(
                Base64.getEncoder().encodeToString("{\"x\":1}".getBytes(StandardCharsets.UTF_8)));
        assertThat(backend.lastReadRequest.query()).isEqualTo("namespace/ns/svc");
        assertThat(backend.lastReadRequest.consistency()).isEqualTo("READ_INDEX");

        AdminHttpResponse missing = dispatcher.handle(AdminTestFixtures.request(
                "GET", BASE + "/cp/read", null, VIEWER_TOKEN, null, "req-cp-read-bad", 1_000L));
        assertThat(missing.code()).isEqualTo(ErrorCode.INVALID_ARGUMENT);
    }

    /** CP 写抛出的领域异常保留权威错误码、消息与重试建议，不降级为 500 INTERNAL。 */
    @Test
    void cpWriteRegistryExceptionPreservesCodeMessageAndRetryAfter() {
        backend.writeFailure = new RegistryException(
                ErrorInfo.of(ErrorCode.NOT_LEADER, "not raft leader", 1_500L));
        AdminDispatcher dispatcher = defaultDispatcher();

        AdminHttpResponse response = dispatcher.handle(AdminTestFixtures.request(
                "POST", BASE + "/cp/write", null, OPERATOR_TOKEN,
                AdminTestFixtures.jsonBytes(cpWriteBody("PUT_PERSISTENT_INSTANCE")),
                "req-cp-not-leader", 1_000L));

        assertThat(response.code()).isEqualTo(ErrorCode.NOT_LEADER);
        assertThat(response.status()).isEqualTo(409);
        assertThat(response.message()).isEqualTo("not raft leader");
        assertThat(response.retryAfterMs()).isEqualTo(1_500L);
        assertThat(response.retryable()).isTrue();
        AdminAuditRecord record = auditLog.latest(1).get(0);
        assertThat(record.outcome()).isEqualTo(AdminAuditRecord.Outcome.FAILURE);
        assertThat(record.errorCode()).isEqualTo("NOT_LEADER");
        assertThat(record.message()).isEqualTo("not raft leader");
    }

    /** CP 读抛出的领域异常保留权威错误码与重试建议（如 TIMEOUT → 504）。 */
    @Test
    void cpReadRegistryExceptionPreservesCodeAndRetryAfter() {
        backend.readFailure = new RegistryException(
                ErrorInfo.of(ErrorCode.TIMEOUT, "read barrier timeout", 250L));
        AdminDispatcher dispatcher = defaultDispatcher();

        AdminHttpResponse response = dispatcher.handle(AdminTestFixtures.request(
                "GET", BASE + "/cp/read", "query=namespace/ns", VIEWER_TOKEN, null,
                "req-cp-read-timeout", 1_000L));

        assertThat(response.code()).isEqualTo(ErrorCode.TIMEOUT);
        assertThat(response.status()).isEqualTo(504);
        assertThat(response.message()).isEqualTo("read barrier timeout");
        assertThat(response.retryAfterMs()).isEqualTo(250L);
        assertThat(response.retryable()).isTrue();
    }

    // ------------------------------------------------------------------
    // 同步动作
    // ------------------------------------------------------------------

    /** 同步动作：accepted=true 返回 200 并审计成功；accepted=false 映射 429 并审计失败。 */
    @Test
    void syncActionAcceptedAndRejected() {
        backend.syncActionResult = new SyncActionResult("digest-check", SERVICE, true, 2, "accepted");
        AdminDispatcher dispatcher = defaultDispatcher();

        AdminHttpResponse accepted = dispatcher.handle(AdminTestFixtures.request(
                "POST", BASE + "/sync/digest-check", null, OPERATOR_TOKEN,
                AdminTestFixtures.jsonBytes(syncBody()), "req-sync-ok", 1_000L));
        assertThat(accepted.code()).isEqualTo(ErrorCode.OK);
        JsonNode data = envelope(accepted).get("data");
        assertThat(data.get("accepted").asBoolean()).isTrue();
        assertThat(data.get("affectedPeers").asInt()).isEqualTo(2);
        assertThat(backend.lastSyncActionService).isEqualTo(SERVICE);
        AdminAuditRecord successRecord = auditLog.latest(1).get(0);
        assertThat(successRecord.outcome()).isEqualTo(AdminAuditRecord.Outcome.SUCCESS);
        assertThat(successRecord.action()).isEqualTo("sync.digest-check");
        assertThat(successRecord.target()).isEqualTo("ns/default/svc");

        backend.syncActionResult = new SyncActionResult("snapshot-sync", SERVICE, false, 0, "busy");
        AdminHttpResponse rejected = dispatcher.handle(AdminTestFixtures.request(
                "POST", BASE + "/sync/snapshot-sync", null, OPERATOR_TOKEN,
                AdminTestFixtures.jsonBytes(syncBody()), "req-sync-rejected", 1_000L));
        assertThat(rejected.code()).isEqualTo(ErrorCode.OVERLOADED);
        assertThat(rejected.status()).isEqualTo(429);
        assertThat(envelope(rejected).get("data").get("accepted").asBoolean()).isFalse();
        AdminAuditRecord failedRecord = auditLog.latest(1).get(0);
        assertThat(failedRecord.outcome()).isEqualTo(AdminAuditRecord.Outcome.FAILURE);
        assertThat(failedRecord.errorCode()).isEqualTo(ErrorCode.OVERLOADED.name());
    }

    /** 同步动作缺少 service 对象返回 400。 */
    @Test
    void syncActionRejectsMissingService() {
        AdminDispatcher dispatcher = defaultDispatcher();
        ObjectNode body = AdminTestFixtures.objectNode();
        body.put("reason", "manual");
        AdminHttpResponse response = dispatcher.handle(AdminTestFixtures.request(
                "POST", BASE + "/sync/digest-check", null, OPERATOR_TOKEN,
                AdminTestFixtures.jsonBytes(body), "req-sync-bad", 1_000L));
        assertThat(response.code()).isEqualTo(ErrorCode.INVALID_ARGUMENT);
        assertThat(backend.syncActionCalls).isZero();
    }

    // ------------------------------------------------------------------
    // 其他只读接口
    // ------------------------------------------------------------------

    /** 会话、推送、集群、同步、指标等只读接口的投影与 404 语义。 */
    @Test
    void readEndpointsProjectDomainViews() {
        ServiceId service = SERVICE;
        backend.sessionsResult = PageResult.of(Collections.singletonList(
                new SessionView("sess-1", "node-a", 3L, "ACTIVE", 1_000L, 2_000L, 0L, 0L)), 1, 50, 1L);
        backend.sessionView = new SessionView("sess-1", "node-a", 3L, "ACTIVE",
                1_000L, 2_000L, 0L, 0L);
        backend.pushStatus = new PushStatusView(1, 1, 0, 1, 1_000L);
        backend.overview = ClusterOverview.builder()
                .localNodeId("node-a").localApEpoch(3L).localUpEpoch(1L).localIncarnation(2L)
                .clusterMode(true).memberCount(2).aliveCount(2).suspectCount(0).deadCount(0)
                .raft(new RaftOverview(true, true, false, "node-b", 55L))
                .serviceCount(1).sessionCount(1).subscriptionCount(1).pendingPushServices(0)
                .capturedAtMs(1_000L).build();
        backend.members = Collections.singletonList(
                new MemberView("node-a", "127.0.0.1", 7001, "ALIVE", 1L, 2L, 3L, 1_000L));
        backend.syncStatuses = PageResult.of(Collections.singletonList(SyncStatusView.builder()
                .sourceNodeId("node-a").service(service).epoch(3L).appliedSeq(9L)
                .prunedThroughSeq(4L).syncState("LIVE").bufferedEvents(1).retries(0)
                .lastError("").capturedAtMs(1_000L).build()), 1, 50, 1L);
        backend.syncStatus = SyncStatusView.builder()
                .sourceNodeId("node-a").service(service).epoch(3L).appliedSeq(9L)
                .prunedThroughSeq(4L).syncState("LIVE").bufferedEvents(1).retries(0)
                .lastError("").capturedAtMs(1_000L).build();
        backend.metrics = Collections.singletonList(new MetricView("weaver.ap.services", 3L));
        AdminDispatcher dispatcher = defaultDispatcher();

        assertThat(dispatcher.handle(AdminTestFixtures.request(
                "GET", BASE + "/sessions", null, VIEWER_TOKEN, null, "r1", 1_000L)).code())
                .isEqualTo(ErrorCode.OK);
        JsonNode sessions = envelope(dispatcher.handle(AdminTestFixtures.request(
                "GET", BASE + "/sessions", null, VIEWER_TOKEN, null, "r2", 1_000L))).get("data");
        assertThat(sessions.get("items").get(0).get("sessionId").asText()).isEqualTo("sess-1");

        AdminHttpResponse session = dispatcher.handle(AdminTestFixtures.request(
                "GET", BASE + "/sessions/sess-1", null, VIEWER_TOKEN, null, "r3", 1_000L));
        assertThat(session.code()).isEqualTo(ErrorCode.OK);
        assertThat(envelope(session).get("data").get("state").asText()).isEqualTo("ACTIVE");

        backend.sessionView = null;
        assertThat(dispatcher.handle(AdminTestFixtures.request(
                "GET", BASE + "/sessions/missing", null, VIEWER_TOKEN, null, "r4", 1_000L)).code())
                .isEqualTo(ErrorCode.NOT_FOUND);
        backend.sessionView = new SessionView("sess-1", "node-a", 3L, "ACTIVE", 1_000L, 2_000L, 0L, 0L);

        AdminHttpResponse push = dispatcher.handle(AdminTestFixtures.request(
                "GET", BASE + "/push/status", null, VIEWER_TOKEN, null, "r5", 1_000L));
        assertThat(envelope(push).get("data").get("sessionCount").asInt()).isEqualTo(1);

        AdminHttpResponse overview = dispatcher.handle(AdminTestFixtures.request(
                "GET", BASE + "/cluster/overview", null, VIEWER_TOKEN, null, "r6", 1_000L));
        assertThat(envelope(overview).get("data").get("raft").get("appliedIndex").asLong())
                .isEqualTo(55L);

        AdminHttpResponse members = dispatcher.handle(AdminTestFixtures.request(
                "GET", BASE + "/cluster/members", null, VIEWER_TOKEN, null, "r7", 1_000L));
        assertThat(envelope(members).get("data").get("items").get(0).get("nodeId").asText())
                .isEqualTo("node-a");

        AdminHttpResponse syncList = dispatcher.handle(AdminTestFixtures.request(
                "GET", BASE + "/sync/status", null, VIEWER_TOKEN, null, "r8", 1_000L));
        assertThat(envelope(syncList).get("data").get("items").get(0).get("syncState").asText())
                .isEqualTo("LIVE");

        AdminHttpResponse syncDetail = dispatcher.handle(AdminTestFixtures.request(
                "GET", BASE + "/sync/status/node-a/ns/svc", null,
                VIEWER_TOKEN, null, "r9", 1_000L));
        assertThat(envelope(syncDetail).get("data").get("sourceNodeId").asText()).isEqualTo("node-a");

        AdminHttpResponse metrics = dispatcher.handle(AdminTestFixtures.request(
                "GET", BASE + "/metrics", null, VIEWER_TOKEN, null, "r10", 1_000L));
        JsonNode metricData = envelope(metrics).get("data");
        assertThat(metricData.get("total").asInt()).isEqualTo(1);
        assertThat(metricData.get("capturedAtMs").asLong()).isEqualTo(1_000L);
        assertThat(metricData.get("items").get(0).get("name").asText()).isEqualTo("weaver.ap.services");
    }

    /** /audit 返回已记录审计记录（最新在前）。 */
    @Test
    void auditEndpointReturnsRecordedEntries() {
        backend.writeResult = new CpAdminWriteResult(ErrorCode.OK, "ok", new byte[0], 1L, "rv", false);
        AdminDispatcher dispatcher = defaultDispatcher();
        dispatcher.handle(AdminTestFixtures.request(
                "POST", BASE + "/cp/write", null, OPERATOR_TOKEN,
                AdminTestFixtures.jsonBytes(cpWriteBody("PUT_PERSISTENT_INSTANCE")),
                "req-audit-write", 1_000L));

        AdminHttpResponse response = dispatcher.handle(AdminTestFixtures.request(
                "GET", BASE + "/audit", "limit=5", VIEWER_TOKEN, null, "req-audit-list", 1_000L));
        assertThat(response.code()).isEqualTo(ErrorCode.OK);
        JsonNode data = envelope(response).get("data");
        assertThat(data.get("total").asInt()).isEqualTo(1);
        assertThat(data.get("items").get(0).get("action").asText()).isEqualTo("cp.write");
        assertThat(data.get("items").get(0).get("outcome").asText()).isEqualTo("SUCCESS");
    }

    // ------------------------------------------------------------------
    // 限流
    // ------------------------------------------------------------------

    /** 通用限流：超过速率的请求返回 429，并携带 retryAfterMs；推进时钟后恢复。 */
    @Test
    void generalRateLimitReturns429WithRetryAfter() {
        AdminDispatcher dispatcher = dispatcher(AdminServerConfig.builder()
                .requestRatePerSecond(1L)
                .writeRatePerSecond(10L), allPorts());

        // 第一次请求消耗唯一令牌（未认证 → 401 + 一条审计）。
        AdminHttpResponse first = dispatcher.handle(AdminTestFixtures.request(
                "GET", BASE + "/services", null, null, null, "rl-1", 1_000L));
        assertThat(first.code()).isEqualTo(ErrorCode.UNAUTHENTICATED);

        // 第二次请求在令牌未补充前被限流，且不写审计。
        AdminHttpResponse second = dispatcher.handle(AdminTestFixtures.request(
                "GET", BASE + "/services", null, null, null, "rl-2", 1_000L));
        assertThat(second.code()).isEqualTo(ErrorCode.RATE_LIMITED);
        assertThat(second.status()).isEqualTo(429);
        assertThat(second.retryAfterMs()).isEqualTo(1_000L);
        assertThat(auditLog.latest(10)).hasSize(1);

        clock.advance(1_000L);
        AdminHttpResponse third = dispatcher.handle(AdminTestFixtures.request(
                "GET", BASE + "/services", null, null, null, "rl-3", 2_000L));
        assertThat(third.code()).isEqualTo(ErrorCode.UNAUTHENTICATED);
        assertThat(auditLog.latest(10)).hasSize(2);
    }

    /** 写限流：写路由额外消耗写令牌桶，超限返回 429 并落 FAILURE 审计。 */
    @Test
    void writeRateLimitReturns429AndAuditsFailure() {
        backend.writeResult = new CpAdminWriteResult(ErrorCode.OK, "ok", new byte[0], 1L, "rv", false);
        AdminDispatcher dispatcher = dispatcher(AdminServerConfig.builder()
                .requestRatePerSecond(100L)
                .writeRatePerSecond(1L), allPorts());
        byte[] body = AdminTestFixtures.jsonBytes(cpWriteBody("PUT_PERSISTENT_INSTANCE"));

        AdminHttpResponse first = dispatcher.handle(AdminTestFixtures.request(
                "POST", BASE + "/cp/write", null, OPERATOR_TOKEN, body, "wr-1", 1_000L));
        assertThat(first.code()).isEqualTo(ErrorCode.OK);

        AdminHttpResponse second = dispatcher.handle(AdminTestFixtures.request(
                "POST", BASE + "/cp/write", null, OPERATOR_TOKEN, body, "wr-2", 1_000L));
        assertThat(second.code()).isEqualTo(ErrorCode.RATE_LIMITED);
        assertThat(second.status()).isEqualTo(429);
        assertThat(second.retryAfterMs()).isEqualTo(1_000L);
        AdminAuditRecord record = auditLog.latest(1).get(0);
        assertThat(record.outcome()).isEqualTo(AdminAuditRecord.Outcome.FAILURE);
        assertThat(record.errorCode()).isEqualTo(ErrorCode.RATE_LIMITED.name());
    }
}
