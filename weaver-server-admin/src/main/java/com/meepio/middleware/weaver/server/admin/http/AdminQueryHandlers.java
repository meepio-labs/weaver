package com.meepio.middleware.weaver.server.admin.http;

import com.meepio.middleware.weaver.common.error.ErrorCode;
import com.meepio.middleware.weaver.foundation.time.Clock;
import com.meepio.middleware.weaver.server.admin.AdminPorts;
import com.meepio.middleware.weaver.server.admin.audit.AdminAuditLog;
import com.meepio.middleware.weaver.server.admin.auth.AdminPrincipal;
import com.meepio.middleware.weaver.server.admin.cluster.ClusterOverview;
import com.meepio.middleware.weaver.server.admin.cluster.ClusterPort;
import com.meepio.middleware.weaver.server.admin.cluster.MemberView;
import com.meepio.middleware.weaver.server.admin.config.AdminServerConfig;
import com.meepio.middleware.weaver.server.admin.instance.InstanceQueryPort;
import com.meepio.middleware.weaver.server.admin.instance.InstanceView;
import com.meepio.middleware.weaver.server.admin.instance.InstanceViewMode;
import com.meepio.middleware.weaver.server.admin.metrics.MetricView;
import com.meepio.middleware.weaver.server.admin.metrics.MetricsPort;
import com.meepio.middleware.weaver.server.admin.push.PushStatusPort;
import com.meepio.middleware.weaver.server.admin.push.PushStatusView;
import com.meepio.middleware.weaver.server.admin.query.InstanceQuery;
import com.meepio.middleware.weaver.server.admin.query.PageRequest;
import com.meepio.middleware.weaver.server.admin.query.PageResult;
import com.meepio.middleware.weaver.server.admin.query.ServiceQuery;
import com.meepio.middleware.weaver.server.admin.service.ServiceCatalogPort;
import com.meepio.middleware.weaver.server.admin.service.ServiceId;
import com.meepio.middleware.weaver.server.admin.service.ServiceSummary;
import com.meepio.middleware.weaver.server.admin.session.SessionQueryPort;
import com.meepio.middleware.weaver.server.admin.session.SessionView;
import com.meepio.middleware.weaver.server.admin.sync.SyncStatusPort;
import com.meepio.middleware.weaver.server.admin.sync.SyncStatusView;

import java.nio.charset.StandardCharsets;
import java.util.List;
import java.util.Objects;

/**
 * 管理 HTTP 只读路由处理器：承载服务目录、实例、会话、推送、集群、同步、指标与审计查询的路由逻辑。
 *
 * <p>拆分目标：将路由分发（{@link AdminDispatcher}）与各领域只读投影处理分离，按领域端口组织
 * 查询、分页、视图模式校验与响应组装；所有查询只读无副作用，不创建 AP 状态、不触发推送 flush。</p>
 *
 * <p>线程安全：无可变状态；依赖的端口与视图器要求线程安全。</p>
 *
 * @since 0.1.0
 */
final class AdminQueryHandlers {
    /** 管理面配置（分页默认值与单页上限）。 */
    private final AdminServerConfig config;
    /** 领域端口集合（内部端口可能为 null，代表能力未启用）。 */
    private final AdminPorts ports;
    /** JSON 视图投影器。 */
    private final AdminJsonViews views;
    /** 审计日志查询端口。 */
    private final AdminAuditLog auditLog;
    /** 注入时钟（指标快照采集时间）。 */
    private final Clock clock;

    /**
     * 构造只读路由处理器。
     *
     * @param config   管理面配置，不能为空
     * @param ports    领域端口集合，不能为空
     * @param views    JSON 视图投影器，不能为空
     * @param auditLog 审计日志查询端口，不能为空
     * @param clock    注入时钟，不能为空
     */
    AdminQueryHandlers(AdminServerConfig config, AdminPorts ports, AdminJsonViews views,
                       AdminAuditLog auditLog, Clock clock) {
        this.config = Objects.requireNonNull(config, "config");
        this.ports = Objects.requireNonNull(ports, "ports");
        this.views = Objects.requireNonNull(views, "views");
        this.auditLog = Objects.requireNonNull(auditLog, "auditLog");
        this.clock = Objects.requireNonNull(clock, "clock");
    }

    // ------------------------------------------------------------------
    // 服务目录
    // ------------------------------------------------------------------

    /**
     * GET /services：按命名空间与名称前缀分页查询服务目录。
     *
     * @param request   请求
     * @param principal 未使用的读请求主体
     * @param audit     未使用的读请求审计上下文
     * @param rest      路径段（仅用于校验，不使用）
     * @return 响应
     */
    AdminHttpResponse listServices(AdminHttpRequest request, AdminPrincipal principal,
                                   AdminAuditContext audit, List<String> rest) {
        ServiceCatalogPort port = ports.serviceCatalog();
        if (port == null) {
            return AdminHttpSupport.unsupported(request, "service-catalog");
        }
        PageRequest page = AdminHttpSupport.parsePage(request, config);
        // group 查询参数：服务目录为可选过滤；详情/实例接口必填（缺失返回 400）。
        ServiceQuery query = new ServiceQuery(request.query("namespace"), request.query("group"),
                request.query("prefix"), page);
        PageResult<ServiceSummary> result = port.list(query);
        if (result == null) {
            return AdminHttpResponse.error(request.requestId(), ErrorCode.NOT_FOUND, "services not found");
        }
        return AdminHttpResponse.success(request.requestId(), "ok",
                views.pageNode(result, views::serviceSummaryNode));
    }

    /**
     * GET /services/{namespace}/{serviceName}：查看单个服务摘要（group 必填查询参数）。
     *
     * @param request   请求
     * @param principal 未使用的读请求主体
     * @param audit     未使用的读请求审计上下文
     * @param rest      路径段：services / namespace / serviceName
     * @return 响应
     */
    AdminHttpResponse describeService(AdminHttpRequest request, AdminPrincipal principal,
                                      AdminAuditContext audit, List<String> rest) {
        ServiceCatalogPort port = ports.serviceCatalog();
        if (port == null) {
            return AdminHttpSupport.unsupported(request, "service-catalog");
        }
        ServiceId service = ServiceId.of(rest.get(1), requireGroup(request), rest.get(2));
        ServiceSummary summary = port.describe(service);
        if (summary == null) {
            return AdminHttpResponse.error(request.requestId(), ErrorCode.NOT_FOUND, "service not found");
        }
        return AdminHttpResponse.success(request.requestId(), "ok", views.serviceSummaryNode(summary));
    }

    // ------------------------------------------------------------------
    // 实例视图
    // ------------------------------------------------------------------

    /**
     * GET /services/{namespace}/{serviceName}/instances：分页查询服务实例（可选 {@code ?cluster=} 过滤）。
     *
     * <p>业务合并视图（默认）会过滤墓碑并隐藏内部字段；只有显式请求内部调试视图才允许
     * {@code includeTombstones=true}，否则返回参数非法，防止内部墓碑信息被业务视图误用。</p>
     *
     * @param request   请求
     * @param principal 未使用的读请求主体
     * @param audit     未使用的读请求审计上下文
     * @param rest      路径段：services / namespace / serviceName / instances
     * @return 响应
     */
    AdminHttpResponse listInstances(AdminHttpRequest request, AdminPrincipal principal,
                                    AdminAuditContext audit, List<String> rest) {
        InstanceQueryPort port = ports.instanceQueries();
        if (port == null) {
            return AdminHttpSupport.unsupported(request, "instance-queries");
        }
        ServiceId service = ServiceId.of(rest.get(1), requireGroup(request), rest.get(2));
        InstanceViewMode mode = InstanceViewMode.parse(request.query("view"));
        boolean includeTombstones = AdminHttpSupport.parseOptionalBoolean(request.query("includeTombstones"),
                "includeTombstones");
        if (includeTombstones && mode != InstanceViewMode.INTERNAL_DEBUG) {
            throw new IllegalArgumentException("includeTombstones requires view=internal");
        }
        PageRequest page = AdminHttpSupport.parsePage(request, config);
        InstanceQuery query = new InstanceQuery(service.namespace(), service.group(), service.serviceName(),
                request.query("cluster"), includeTombstones, page);
        PageResult<InstanceView> result = port.list(query, mode);
        if (result == null) {
            return AdminHttpResponse.error(request.requestId(), ErrorCode.NOT_FOUND, "instances not found");
        }
        return AdminHttpResponse.success(request.requestId(), "ok",
                views.pageNode(result, item -> views.instanceNode(item, mode)));
    }

    /**
     * GET /services/{namespace}/{serviceName}/instances/{host}/{port}：查看单个实例。
     *
     * @param request   请求
     * @param principal 未使用的读请求主体
     * @param audit     未使用的读请求审计上下文
     * @param rest      路径段：services / namespace / serviceName / instances / host / port
     * @return 响应
     */
    AdminHttpResponse describeInstance(AdminHttpRequest request, AdminPrincipal principal,
                                       AdminAuditContext audit, List<String> rest) {
        InstanceQueryPort port = ports.instanceQueries();
        if (port == null) {
            return AdminHttpSupport.unsupported(request, "instance-queries");
        }
        ServiceId service = ServiceId.of(rest.get(1), requireGroup(request), rest.get(2));
        String host = rest.get(4);
        int endpointPort = AdminHttpSupport.parsePort(rest.get(5));
        InstanceViewMode mode = InstanceViewMode.parse(request.query("view"));
        InstanceView view = port.describe(service, host, endpointPort, mode);
        if (view == null) {
            return AdminHttpResponse.error(request.requestId(), ErrorCode.NOT_FOUND, "instance not found");
        }
        return AdminHttpResponse.success(request.requestId(), "ok", views.instanceNode(view, mode));
    }

    // ------------------------------------------------------------------
    // 会话、推送、集群、同步、指标、审计
    // ------------------------------------------------------------------

    /**
     * GET /sessions：分页查询会话清单（端口不暴露 resumeToken）。
     *
     * @param request   请求
     * @param principal 未使用的读请求主体
     * @param audit     未使用的读请求审计上下文
     * @param rest      路径段
     * @return 响应
     */
    AdminHttpResponse listSessions(AdminHttpRequest request, AdminPrincipal principal,
                                   AdminAuditContext audit, List<String> rest) {
        SessionQueryPort port = ports.sessions();
        if (port == null) {
            return AdminHttpSupport.unsupported(request, "sessions");
        }
        PageResult<SessionView> result = port.list(AdminHttpSupport.parsePage(request, config));
        if (result == null) {
            return AdminHttpResponse.error(request.requestId(), ErrorCode.NOT_FOUND, "sessions not found");
        }
        return AdminHttpResponse.success(request.requestId(), "ok",
                views.pageNode(result, views::sessionNode));
    }

    /**
     * GET /sessions/{sessionId}：查看单个会话详情。
     *
     * @param request   请求
     * @param principal 未使用的读请求主体
     * @param audit     未使用的读请求审计上下文
     * @param rest      路径段：sessions / sessionId
     * @return 响应
     */
    AdminHttpResponse describeSession(AdminHttpRequest request, AdminPrincipal principal,
                                      AdminAuditContext audit, List<String> rest) {
        SessionQueryPort port = ports.sessions();
        if (port == null) {
            return AdminHttpSupport.unsupported(request, "sessions");
        }
        SessionView view = port.describe(rest.get(1));
        if (view == null) {
            return AdminHttpResponse.error(request.requestId(), ErrorCode.NOT_FOUND, "session not found");
        }
        return AdminHttpResponse.success(request.requestId(), "ok", views.sessionNode(view));
    }

    /**
     * GET /push/status：查看推送链路运行状态。
     *
     * @param request   请求
     * @param principal 未使用的读请求主体
     * @param audit     未使用的读请求审计上下文
     * @param rest      路径段
     * @return 响应
     */
    AdminHttpResponse pushStatus(AdminHttpRequest request, AdminPrincipal principal,
                                 AdminAuditContext audit, List<String> rest) {
        PushStatusPort port = ports.pushStatus();
        if (port == null) {
            return AdminHttpSupport.unsupported(request, "push-status");
        }
        PushStatusView view = port.status();
        if (view == null) {
            return AdminHttpResponse.error(request.requestId(), ErrorCode.NOT_FOUND, "push status not available");
        }
        return AdminHttpResponse.success(request.requestId(), "ok", views.pushStatusNode(view));
    }

    /**
     * GET /cluster/overview：查看集群与 Raft 总览。
     *
     * @param request   请求
     * @param principal 未使用的读请求主体
     * @param audit     未使用的读请求审计上下文
     * @param rest      路径段
     * @return 响应
     */
    AdminHttpResponse clusterOverview(AdminHttpRequest request, AdminPrincipal principal,
                                      AdminAuditContext audit, List<String> rest) {
        ClusterPort port = ports.cluster();
        if (port == null) {
            return AdminHttpSupport.unsupported(request, "cluster");
        }
        ClusterOverview overview = port.overview();
        if (overview == null) {
            return AdminHttpResponse.error(request.requestId(), ErrorCode.NOT_FOUND,
                    "cluster overview not available");
        }
        return AdminHttpResponse.success(request.requestId(), "ok", views.clusterOverviewNode(overview));
    }

    /**
     * GET /cluster/members：查看成员清单（含 SWIM 状态、upEpoch、incarnation、AP epoch）。
     *
     * @param request   请求
     * @param principal 未使用的读请求主体
     * @param audit     未使用的读请求审计上下文
     * @param rest      路径段
     * @return 响应
     */
    AdminHttpResponse clusterMembers(AdminHttpRequest request, AdminPrincipal principal,
                                     AdminAuditContext audit, List<String> rest) {
        ClusterPort port = ports.cluster();
        if (port == null) {
            return AdminHttpSupport.unsupported(request, "cluster");
        }
        List<MemberView> members = port.members();
        if (members == null) {
            return AdminHttpResponse.error(request.requestId(), ErrorCode.NOT_FOUND,
                    "cluster members not available");
        }
        return AdminHttpResponse.success(request.requestId(), "ok",
                views.listNode(members, views::memberNode));
    }

    /**
     * GET /sync/status：分页查看跨节点 AP 同步状态。
     *
     * @param request   请求
     * @param principal 未使用的读请求主体
     * @param audit     未使用的读请求审计上下文
     * @param rest      路径段
     * @return 响应
     */
    AdminHttpResponse listSyncStatus(AdminHttpRequest request, AdminPrincipal principal,
                                     AdminAuditContext audit, List<String> rest) {
        SyncStatusPort port = ports.syncStatus();
        if (port == null) {
            return AdminHttpSupport.unsupported(request, "sync-status");
        }
        PageResult<SyncStatusView> result = port.list(AdminHttpSupport.parsePage(request, config));
        if (result == null) {
            return AdminHttpResponse.error(request.requestId(), ErrorCode.NOT_FOUND, "sync status not found");
        }
        return AdminHttpResponse.success(request.requestId(), "ok",
                views.pageNode(result, views::syncStatusNode));
    }

    /**
     * GET /sync/status/{sourceNodeId}/{namespace}/{serviceName}：查看指定来源与服务的同步状态（group 必填）。
     *
     * @param request   请求
     * @param principal 未使用的读请求主体
     * @param audit     未使用的读请求审计上下文
     * @param rest      路径段：sync / status / sourceNodeId / namespace / serviceName
     * @return 响应
     */
    AdminHttpResponse describeSyncStatus(AdminHttpRequest request, AdminPrincipal principal,
                                         AdminAuditContext audit, List<String> rest) {
        SyncStatusPort port = ports.syncStatus();
        if (port == null) {
            return AdminHttpSupport.unsupported(request, "sync-status");
        }
        String sourceNodeId = rest.get(2);
        ServiceId service = ServiceId.of(rest.get(3), requireGroup(request), rest.get(4));
        SyncStatusView view = port.status(sourceNodeId, service);
        if (view == null) {
            return AdminHttpResponse.error(request.requestId(), ErrorCode.NOT_FOUND, "sync status not found");
        }
        return AdminHttpResponse.success(request.requestId(), "ok", views.syncStatusNode(view));
    }

    /**
     * GET /metrics：返回当前管理节点可观测指标快照。
     *
     * @param request   请求
     * @param principal 未使用的读请求主体
     * @param audit     未使用的读请求审计上下文
     * @param rest      路径段
     * @return 响应
     */
    AdminHttpResponse metrics(AdminHttpRequest request, AdminPrincipal principal,
                              AdminAuditContext audit, List<String> rest) {
        MetricsPort port = ports.metrics();
        if (port == null) {
            return AdminHttpSupport.unsupported(request, "metrics");
        }
        List<MetricView> snapshot = port.snapshot();
        if (snapshot == null) {
            return AdminHttpResponse.error(request.requestId(), ErrorCode.NOT_FOUND, "metrics not available");
        }
        return AdminHttpResponse.success(request.requestId(), "ok",
                views.metricListNode(snapshot, clock.currentTimeMillis()));
    }

    /**
     * GET /metrics/prometheus：以 Prometheus 文本格式输出当前节点指标快照（需要 VIEWER 令牌）。
     *
     * <p>每个指标输出 {@code HELP/TYPE/value} 三行，TYPE 取指标注册表中的实际类型（counter/gauge）；
     * 指标名非法字符按 Prometheus 规则清洗。响应类型为
     * {@code text/plain; version=0.0.4; charset=utf-8}，不套 JSON 信封。</p>
     *
     * @param request   请求
     * @param principal 未使用的读请求主体
     * @param audit     未使用的读请求审计上下文
     * @param rest      路径段
     * @return 原始文本响应或错误响应
     */
    AdminHttpResponse metricsPrometheus(AdminHttpRequest request, AdminPrincipal principal,
                                        AdminAuditContext audit, List<String> rest) {
        MetricsPort port = ports.metrics();
        if (port == null) {
            return AdminHttpSupport.unsupported(request, "metrics");
        }
        List<MetricView> snapshot = port.snapshot();
        if (snapshot == null) {
            return AdminHttpResponse.error(request.requestId(), ErrorCode.NOT_FOUND, "metrics not available");
        }
        byte[] body = AdminHttpSupport.prometheusText(snapshot).getBytes(StandardCharsets.UTF_8);
        return AdminHttpResponse.raw(request.requestId(), ErrorCode.OK,
                "text/plain; version=0.0.4; charset=utf-8", body);
    }

    /**
     * GET /audit：按时间倒序查询最近审计记录。
     *
     * @param request   请求
     * @param principal 未使用的读请求主体
     * @param audit     未使用的读请求审计上下文
     * @param rest      路径段
     * @return 响应
     */
    AdminHttpResponse auditList(AdminHttpRequest request, AdminPrincipal principal,
                                AdminAuditContext audit, List<String> rest) {
        Integer limitParam = AdminHttpSupport.parseOptionalInt(request.query("limit"), "limit");
        int limit = limitParam == null ? config.defaultPageSize() : limitParam.intValue();
        if (limit <= 0) {
            throw new IllegalArgumentException("limit must be positive");
        }
        // 强制受单页上限约束，避免一次拉取全量审计记录。
        limit = Math.min(limit, config.maxPageSize());
        return AdminHttpResponse.success(request.requestId(), "ok",
                views.listNode(auditLog.latest(limit), views::auditRecordNode));
    }

    /**
     * 读取列表查询之外的管理接口必填的 group 查询参数：缺失或空白直接拒绝（必须显式携带 group）。
     *
     * @param request 请求
     * @return 规范化后的逻辑分组
     */
    private static String requireGroup(AdminHttpRequest request) {
        String group = request.query("group");
        if (group == null || group.trim().isEmpty()) {
            throw new IllegalArgumentException("group query parameter is required");
        }
        return group.trim();
    }
}
