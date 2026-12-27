package com.meepio.middleware.weaver.server.admin.http;

import com.fasterxml.jackson.databind.JsonNode;
import com.meepio.middleware.weaver.common.error.ErrorCode;
import com.meepio.middleware.weaver.common.error.RegistryException;
import com.meepio.middleware.weaver.foundation.time.Clock;
import com.meepio.middleware.weaver.foundation.time.TickSource;
import com.meepio.middleware.weaver.runtime.ratelimit.TokenBucket;
import com.meepio.middleware.weaver.server.admin.AdminPorts;
import com.meepio.middleware.weaver.server.admin.audit.AdminAuditLog;
import com.meepio.middleware.weaver.server.admin.audit.AdminAuditRecord;
import com.meepio.middleware.weaver.server.admin.audit.AdminAuditRecorder;
import com.meepio.middleware.weaver.server.admin.auth.AdminAuthenticator;
import com.meepio.middleware.weaver.server.admin.auth.AdminPrincipal;
import com.meepio.middleware.weaver.server.admin.auth.AdminRole;
import com.meepio.middleware.weaver.server.admin.config.AdminServerConfig;
import com.meepio.middleware.weaver.server.admin.health.HealthPort;
import com.meepio.middleware.weaver.server.admin.health.HealthView;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.List;
import java.util.Map;
import java.util.Objects;

/**
 * 管理 HTTP 分发器：把已解析的 {@link AdminHttpRequest} 路由到领域处理器，并统一完成限流、认证、鉴权、
 * 错误码映射与写操作审计。
 *
 * <p>设计定位（设计 §12.4 管理后台薄适配层）：本类绝不持有任何 AP/CP 状态，也不直接修改状态机；
 * 具体领域路由处理已按职责拆分到同包的 {@link AdminQueryHandlers}（只读查询）、
 * {@link AdminCpHandlers}（CP 读写）与 {@link AdminSyncHandlers}（受控同步动作），本类只保留
 * 「请求 → 路由解析 → 鉴权/限流 → 调用处理器 → 统一异常映射与审计」编排逻辑。</p>
 *
 * <p>统一处理顺序（每个请求严格按此顺序执行）：</p>
 * <ol>
 *   <li><b>公共探针</b>：GET /healthz、/readyz 免鉴权、不占读限流额度、不落审计；</li>
 *   <li><b>通用限流</b>：消耗通用令牌桶；不足直接返回 {@code RATE_LIMITED}（429），不进入鉴权与审计；</li>
 *   <li><b>认证</b>：调用 {@link AdminAuthenticator} 解析操作主体；失败返回 {@code UNAUTHENTICATED}（401）
 *       并落 {@code DENIED} 审计记录（操作人占位符为 {@code "-"}）；</li>
 *   <li><b>路由匹配</b>：仅接受 {@code /weaver/admin/v1} 前缀；未命中返回 {@code NOT_FOUND}（404）；</li>
 *   <li><b>角色校验</b>：按路由最低角色校验（GET 需要 {@code VIEWER}，受控写/同步动作需要 {@code OPERATOR}）；</li>
 *   <li><b>写限流与执行</b>：写路由额外消耗写令牌桶，执行后统一按响应错误码落一条审计记录；
 *       领域/共识层 {@link RegistryException} 保留权威错误码与 {@code retryAfterMs}，参数非法映射为
 *       {@code INVALID_ARGUMENT}（400），未预期异常映射为 {@code INTERNAL}（500）。</li>
 * </ol>
 *
 * <p>线程安全：分发器无可变业务状态；令牌桶与各处理器依赖均要求线程安全。</p>
 *
 * @since 0.1.0
 */
public final class AdminDispatcher {
    /** 日志记录器：用于记录认证器/处理器异常与健康端口异常。 */
    private static final Logger LOG = LoggerFactory.getLogger(AdminDispatcher.class);
    /** 管理路由固定前缀段 1。 */
    private static final String PREFIX_WEAVER = "weaver";
    /** 管理路由固定前缀段 2。 */
    private static final String PREFIX_ADMIN = "admin";
    /** 管理路由固定前缀段 3。 */
    private static final String PREFIX_V1 = "v1";

    /** 管理面配置（限流速率与分页上限）。 */
    private final AdminServerConfig config;
    /** 领域端口集合（内部端口可能为 null，代表能力未启用）。 */
    private final AdminPorts ports;
    /** 认证器。 */
    private final AdminAuthenticator authenticator;
    /** 审计记录器（写路由结束后统一落审计）。 */
    private final AdminAuditRecorder auditRecorder;
    /** JSON 视图投影器（健康探针响应使用）。 */
    private final AdminJsonViews views;
    /** 注入时钟（健康探针快照时间）。 */
    private final Clock clock;
    /** 通用请求令牌桶：限制所有管理请求的接入速率。 */
    private final TokenBucket generalBucket;
    /** 写请求令牌桶：限制 CP 写与受控同步动作的速率，避免管理动作打爆 CP/Raft。 */
    private final TokenBucket writeBucket;
    /** 只读查询处理器组。 */
    private final AdminQueryHandlers queryHandlers;
    /** CP 读写处理器组。 */
    private final AdminCpHandlers cpHandlers;
    /** 受控同步动作处理器组。 */
    private final AdminSyncHandlers syncHandlers;

    /**
     * 构造管理 HTTP 分发器。
     *
     * @param config        管理面配置，不能为空
     * @param ports         领域端口集合，不能为空（端口内部字段可为 null）
     * @param authenticator 认证器，不能为空
     * @param auditRecorder 审计记录器，不能为空
     * @param auditLog      审计日志查询端口，不能为空
     * @param views         JSON 视图投影器，不能为空
     * @param clock         注入时钟，不能为空
     * @param tickSource    单调 tick 源（驱动限流桶），不能为空
     */
    public AdminDispatcher(AdminServerConfig config, AdminPorts ports, AdminAuthenticator authenticator,
                           AdminAuditRecorder auditRecorder, AdminAuditLog auditLog, AdminJsonViews views,
                           Clock clock, TickSource tickSource) {
        this.config = Objects.requireNonNull(config, "config");
        this.ports = Objects.requireNonNull(ports, "ports");
        this.authenticator = Objects.requireNonNull(authenticator, "authenticator");
        this.auditRecorder = Objects.requireNonNull(auditRecorder, "auditRecorder");
        Objects.requireNonNull(auditLog, "auditLog");
        this.views = Objects.requireNonNull(views, "views");
        this.clock = Objects.requireNonNull(clock, "clock");
        Objects.requireNonNull(tickSource, "tickSource");
        // 按领域职责初始化路由处理器组；各处理器只持有端口与视图依赖，不持有可变状态。
        this.queryHandlers = new AdminQueryHandlers(config, ports, views, auditLog, clock);
        this.cpHandlers = new AdminCpHandlers(ports, views);
        this.syncHandlers = new AdminSyncHandlers(ports, views);
        // 令牌桶容量取每秒速率：允许短暂突发到 1 秒额度，同时长期速率受控。
        this.generalBucket = new TokenBucket(
                config.requestRatePerSecond(), config.requestRatePerSecond(), tickSource);
        this.writeBucket = new TokenBucket(
                config.writeRatePerSecond(), config.writeRatePerSecond(), tickSource);
    }

    /**
     * 处理一个管理 HTTP 请求并返回统一响应模型（不负责写回 HTTP 连接）。
     *
     * <p>处理顺序：公共健康探针（healthz/readyz，免鉴权与读限流）→ 通用限流 → 认证 → 路由匹配 →
     * 角色校验 → 读/写处理器（写路径含独立写限流与审计）。本方法不抛出业务异常，所有错误都转换为
     * 携带权威 {@link ErrorCode} 的响应。</p>
     *
     * @param request 已解析的不可变请求视图，不能为空
     * @return 统一响应模型（业务错误码决定 HTTP 状态码）
     */
    public AdminHttpResponse handle(AdminHttpRequest request) {
        Objects.requireNonNull(request, "request");
        String requestId = request.requestId();
        // 第 0 步：健康/就绪探针（无鉴权、不占管理读限流额度、不落审计）。
        AdminHttpResponse healthResponse = handleHealthProbe(request);
        if (healthResponse != null) {
            return healthResponse;
        }
        // 第 1 步：通用限流。被限流的请求不进入认证与审计，防止洪泛请求放大审计写入。
        if (!generalBucket.tryAcquire(1L)) {
            return AdminHttpResponse.error(requestId, ErrorCode.RATE_LIMITED,
                    "admin request rate limit exceeded",
                    AdminHttpSupport.retryAfterMs(config.requestRatePerSecond()));
        }
        // 第 2 步：认证。认证器约定失败返回 null；防御性捕获运行时异常统一按未认证处理。
        AdminPrincipal principal;
        try {
            principal = authenticator.authenticate(request.authorization());
        } catch (RuntimeException e) {
            LOG.warn("admin authenticator threw exception, treat as unauthenticated, requestId={}",
                    requestId, e);
            principal = null;
        }
        if (principal == null) {
            String message = "authentication required";
            auditRecorder.record(requestId, null, "authenticate", request.method(), request.path(),
                    "", "", false, AdminAuditRecord.Outcome.DENIED, ErrorCode.UNAUTHENTICATED,
                    message, request.startedAtMs());
            return AdminHttpResponse.error(requestId, ErrorCode.UNAUTHENTICATED, message);
        }
        // 第 3 步：路由匹配。前缀之外的路径与未知端点统一按 NOT_FOUND 返回。
        Route route = resolve(request);
        if (route == null) {
            return AdminHttpResponse.error(requestId, ErrorCode.NOT_FOUND, "unknown admin endpoint");
        }
        // 第 4 步：角色校验。权限不足不进入处理器，并落 DENIED 审计。
        if (!principal.role().atLeast(route.minRole)) {
            String message = "role " + principal.role().name() + " is not allowed to perform " + route.action;
            auditRecorder.record(requestId, principal, route.action, request.method(), request.path(),
                    "", "", false, AdminAuditRecord.Outcome.DENIED, ErrorCode.PERMISSION_DENIED,
                    message, request.startedAtMs());
            return AdminHttpResponse.error(requestId, ErrorCode.PERMISSION_DENIED, message);
        }
        // 路径前缀三段固定为 /weaver/admin/v1，剩余段交给路由处理器解析参数。
        List<String> rest = request.segments().subList(3, request.segments().size());
        if (route.write) {
            return executeWriteRoute(request, principal, route, rest);
        }
        return executeReadRoute(request, route, rest);
    }

    // ------------------------------------------------------------------
    // 公共探针与路由执行
    // ------------------------------------------------------------------

    /**
     * 处理 /weaver/admin/v1/healthz 与 /readyz 公共探针路由。
     *
     * <p>返回 null 表示不是探针请求，继续走常规限流/鉴权/路由流程。<br>
     * healthz 仅在进程存活时返回 200；readyz 在 {@link HealthView#ready()} 为 true 时返回 200，
     * 否则返回 {@code UNAVAILABLE}（HTTP 503）并附带检查明细，便于探针与排障。</p>
     *
     * @param request 请求视图
     * @return 探针响应；非探针请求返回 null
     */
    private AdminHttpResponse handleHealthProbe(AdminHttpRequest request) {
        if (!"GET".equals(request.method())) {
            return null;
        }
        List<String> segments = request.segments();
        if (segments.size() != 4
                || !PREFIX_WEAVER.equals(segments.get(0))
                || !PREFIX_ADMIN.equals(segments.get(1))
                || !PREFIX_V1.equals(segments.get(2))) {
            return null;
        }
        String probe = segments.get(3);
        boolean liveness = "healthz".equals(probe);
        boolean readiness = "readyz".equals(probe);
        if (!liveness && !readiness) {
            return null;
        }
        HealthView view = collectHealthView();
        JsonNode data = views.healthNode(view);
        boolean ok = liveness ? view.alive() : view.ready();
        if (ok) {
            return AdminHttpResponse.success(request.requestId(), view.status(), data);
        }
        return AdminHttpResponse.error(request.requestId(), ErrorCode.UNAVAILABLE, view.status(), data);
    }

    /**
     * 采集健康视图；健康端口未装配时返回无检查的 UP 兜底，端口异常时返回 DOWN 而不抛出。
     *
     * @return 健康视图，永不为 null
     */
    private HealthView collectHealthView() {
        long nowMs = clock.currentTimeMillis();
        HealthPort port = ports.health();
        if (port == null) {
            return new HealthView("-", true, true, HealthView.STATUS_UP,
                    java.util.Collections.<String, String>emptyMap(), nowMs);
        }
        try {
            HealthView view = port.snapshot();
            if (view != null) {
                return view;
            }
        } catch (RuntimeException e) {
            LOG.warn("admin health port threw exception, treat as DOWN", e);
        }
        Map<String, String> down = new java.util.TreeMap<String, String>();
        down.put("healthPort", "DOWN");
        return new HealthView("-", true, false, HealthView.STATUS_DOWN, down, nowMs);
    }

    /**
     * 执行只读路由：读请求不落审计，参数非法返回 INVALID_ARGUMENT，未预期异常返回 INTERNAL。
     *
     * @param request 请求视图
     * @param route   已匹配路由
     * @param rest    前缀之后的路径段
     * @return 响应
     */
    private AdminHttpResponse executeReadRoute(AdminHttpRequest request, Route route, List<String> rest) {
        try {
            return route.handler.handle(request, null, new AdminAuditContext(), rest);
        } catch (RegistryException e) {
            // 领域/共识层已给出权威错误码与重试建议：原样映射，不能降级为 INTERNAL 丢掉 NOT_LEADER/TIMEOUT 等语义。
            return AdminHttpResponse.error(request.requestId(), e.code(), AdminHttpSupport.messageOf(e),
                    e.error().retryAfterMs());
        } catch (IllegalArgumentException e) {
            // 参数解析/领域标识构造失败属于调用方输入问题，直接回传可读说明。
            return AdminHttpResponse.error(request.requestId(), ErrorCode.INVALID_ARGUMENT,
                    AdminHttpSupport.messageOf(e));
        } catch (RuntimeException e) {
            // 读链路异常不暴露内部细节，避免泄漏服务端实现信息。
            LOG.error("unexpected admin read failure, action={}, requestId={}",
                    route.action, request.requestId(), e);
            return AdminHttpResponse.error(request.requestId(), ErrorCode.INTERNAL, "internal server error");
        }
    }

    /**
     * 执行写路由：先消耗写限流令牌，再调用处理器，最后统一按响应错误码落一条审计记录。
     *
     * @param request   请求视图
     * @param principal 已认证主体
     * @param route     已匹配路由
     * @param rest      前缀之后的路径段
     * @return 响应
     */
    private AdminHttpResponse executeWriteRoute(AdminHttpRequest request, AdminPrincipal principal,
                                                Route route, List<String> rest) {
        String requestId = request.requestId();
        // 写限流与通用限流独立：读请求洪峰不能挤占运维写操作额度，反之亦然。
        if (!writeBucket.tryAcquire(1L)) {
            String message = "admin write rate limit exceeded";
            auditRecorder.record(requestId, principal, route.action, request.method(), request.path(),
                    "", "", false, AdminAuditRecord.Outcome.FAILURE, ErrorCode.RATE_LIMITED,
                    message, request.startedAtMs());
            return AdminHttpResponse.error(requestId, ErrorCode.RATE_LIMITED, message,
                    AdminHttpSupport.retryAfterMs(config.writeRatePerSecond()));
        }
        AdminAuditContext audit = new AdminAuditContext();
        AdminHttpResponse response;
        try {
            response = route.handler.handle(request, principal, audit, rest);
        } catch (RegistryException e) {
            // 领域/共识层已给出权威错误码与重试建议：原样映射并保留 retryAfterMs，审计结果由响应码统一派生。
            response = AdminHttpResponse.error(requestId, e.code(), AdminHttpSupport.messageOf(e),
                    e.error().retryAfterMs());
        } catch (IllegalArgumentException e) {
            response = AdminHttpResponse.error(requestId, ErrorCode.INVALID_ARGUMENT,
                    AdminHttpSupport.messageOf(e));
        } catch (RuntimeException e) {
            LOG.error("unexpected admin write failure, action={}, requestId={}",
                    route.action, requestId, e);
            response = AdminHttpResponse.error(requestId, ErrorCode.INTERNAL, "internal server error");
        }
        // 审计结果由响应码唯一派生，避免处理器与分发器结论不一致。
        AdminAuditRecord.Outcome outcome;
        if (response.code() == ErrorCode.OK) {
            outcome = AdminAuditRecord.Outcome.SUCCESS;
        } else if (response.code() == ErrorCode.PERMISSION_DENIED
                || response.code() == ErrorCode.UNAUTHENTICATED) {
            outcome = AdminAuditRecord.Outcome.DENIED;
        } else {
            outcome = AdminAuditRecord.Outcome.FAILURE;
        }
        auditRecorder.record(requestId, principal, route.action, request.method(), request.path(),
                audit.target, audit.reason, audit.confirm, outcome, response.code(),
                response.message(), request.startedAtMs());
        return response;
    }

    // ------------------------------------------------------------------
    // 路由解析
    // ------------------------------------------------------------------

    /**
     * 按方法与路径段解析路由。
     *
     * <p>路径前缀固定为 {@code /weaver/admin/v1}；其余段按接口契约精确匹配。未匹配返回 null，
     * 由调用方统一转换为 {@code NOT_FOUND}。</p>
     *
     * @param request 请求视图
     * @return 路由描述；未命中返回 null
     */
    private Route resolve(AdminHttpRequest request) {
        List<String> segments = request.segments();
        if (segments.size() < 3
                || !PREFIX_WEAVER.equals(segments.get(0))
                || !PREFIX_ADMIN.equals(segments.get(1))
                || !PREFIX_V1.equals(segments.get(2))) {
            return null;
        }
        List<String> rest = segments.subList(3, segments.size());
        String method = request.method();
        if ("GET".equals(method)) {
            return resolveGet(rest);
        }
        if ("POST".equals(method)) {
            return resolvePost(rest);
        }
        return null;
    }

    /**
     * 解析全部只读 GET 路由。
     *
     * @param rest 前缀之后的路径段
     * @return 路由描述；未命中返回 null
     */
    private Route resolveGet(List<String> rest) {
        int n = rest.size();
        String first = n > 0 ? rest.get(0) : null;
        if (n == 1 && "services".equals(first)) {
            return new Route("services.list", AdminRole.VIEWER, false, queryHandlers::listServices);
        }
        if (n == 4 && "services".equals(first)) {
            return new Route("services.describe", AdminRole.VIEWER, false, queryHandlers::describeService);
        }
        if (n == 5 && "services".equals(first) && "instances".equals(rest.get(4))) {
            return new Route("instances.list", AdminRole.VIEWER, false, queryHandlers::listInstances);
        }
        if (n == 7 && "services".equals(first) && "instances".equals(rest.get(4))) {
            return new Route("instances.describe", AdminRole.VIEWER, false, queryHandlers::describeInstance);
        }
        if (n == 1 && "sessions".equals(first)) {
            return new Route("sessions.list", AdminRole.VIEWER, false, queryHandlers::listSessions);
        }
        if (n == 2 && "sessions".equals(first)) {
            return new Route("sessions.describe", AdminRole.VIEWER, false, queryHandlers::describeSession);
        }
        if (n == 2 && "push".equals(first) && "status".equals(rest.get(1))) {
            return new Route("push.status", AdminRole.VIEWER, false, queryHandlers::pushStatus);
        }
        if (n == 2 && "cluster".equals(first) && "overview".equals(rest.get(1))) {
            return new Route("cluster.overview", AdminRole.VIEWER, false, queryHandlers::clusterOverview);
        }
        if (n == 2 && "cluster".equals(first) && "members".equals(rest.get(1))) {
            return new Route("cluster.members", AdminRole.VIEWER, false, queryHandlers::clusterMembers);
        }
        if (n == 2 && "sync".equals(first) && "status".equals(rest.get(1))) {
            return new Route("sync.status.list", AdminRole.VIEWER, false, queryHandlers::listSyncStatus);
        }
        if (n == 6 && "sync".equals(first) && "status".equals(rest.get(1))) {
            return new Route("sync.status.describe", AdminRole.VIEWER, false, queryHandlers::describeSyncStatus);
        }
        if (n == 1 && "metrics".equals(first)) {
            return new Route("metrics.snapshot", AdminRole.VIEWER, false, queryHandlers::metrics);
        }
        if (n == 2 && "metrics".equals(first) && "prometheus".equals(rest.get(1))) {
            return new Route("metrics.prometheus", AdminRole.VIEWER, false, queryHandlers::metricsPrometheus);
        }
        if (n == 1 && "audit".equals(first)) {
            return new Route("audit.list", AdminRole.VIEWER, false, queryHandlers::auditList);
        }
        if (n == 2 && "cp".equals(first) && "read".equals(rest.get(1))) {
            return new Route("cp.read", AdminRole.VIEWER, false, cpHandlers::cpRead);
        }
        return null;
    }

    /**
     * 解析全部受控 POST 路由。
     *
     * @param rest 前缀之后的路径段
     * @return 路由描述；未命中返回 null
     */
    private Route resolvePost(List<String> rest) {
        if (rest.size() != 2) {
            return null;
        }
        String first = rest.get(0);
        String second = rest.get(1);
        if ("cp".equals(first) && "write".equals(second)) {
            return new Route("cp.write", AdminRole.OPERATOR, true, cpHandlers::cpWrite);
        }
        if ("sync".equals(first) && "digest-check".equals(second)) {
            return new Route("sync.digest-check", AdminRole.OPERATOR, true, syncHandlers::syncDigestCheck);
        }
        if ("sync".equals(first) && "snapshot-sync".equals(second)) {
            return new Route("sync.snapshot-sync", AdminRole.OPERATOR, true, syncHandlers::syncSnapshotSync);
        }
        return null;
    }

    // ------------------------------------------------------------------
    // 路由处理器函数式接口与描述
    // ------------------------------------------------------------------

    /** 路由处理器函数式接口：统一签名便于路由表以方法引用装配。 */
    private interface RouteHandler {
        /**
         * 执行路由处理。
         *
         * @param request   请求
         * @param principal 已认证主体（读路由传入 null）
         * @param audit     审计上下文（读路由传入空上下文）
         * @param rest      前缀之后的路径段
         * @return 响应
         */
        AdminHttpResponse handle(AdminHttpRequest request, AdminPrincipal principal,
                                 AdminAuditContext audit, List<String> rest);
    }

    /** 路由描述：动作名、最低角色、是否写路由与处理器。 */
    private static final class Route {
        /** 稳定动作名（写入审计与日志）。 */
        private final String action;
        /** 最低角色要求。 */
        private final AdminRole minRole;
        /** 是否写路由（需要写限流与审计）。 */
        private final boolean write;
        /** 处理器。 */
        private final RouteHandler handler;

        /**
         * @param action  稳定动作名
         * @param minRole 最低角色要求
         * @param write   是否写路由
         * @param handler 处理器
         */
        private Route(String action, AdminRole minRole, boolean write, RouteHandler handler) {
            this.action = action;
            this.minRole = minRole;
            this.write = write;
            this.handler = handler;
        }
    }
}
