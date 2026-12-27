package com.meepio.middleware.weaver.server.admin.http;

import com.fasterxml.jackson.databind.node.ObjectNode;
import com.meepio.middleware.weaver.common.error.ErrorCode;
import com.meepio.middleware.weaver.server.admin.AdminPorts;
import com.meepio.middleware.weaver.server.admin.auth.AdminPrincipal;
import com.meepio.middleware.weaver.server.admin.auth.AdminRole;
import com.meepio.middleware.weaver.server.admin.cp.CpAdminPort;
import com.meepio.middleware.weaver.server.admin.cp.CpAdminReadRequest;
import com.meepio.middleware.weaver.server.admin.cp.CpAdminReadResult;
import com.meepio.middleware.weaver.server.admin.cp.CpAdminWriteRequest;
import com.meepio.middleware.weaver.server.admin.cp.CpAdminWriteResult;

import java.util.List;
import java.util.Map;
import java.util.Objects;

/**
 * 管理 HTTP CP 读写路由处理器：承载 {@code GET /cp/read} 与 {@code POST /cp/write} 的请求解析、
 * 高危操作校验、审计上下文回填与响应投影。
 *
 * <p>本类不实现任何 CP 业务规则，只把请求转发到 {@link CpAdminPort}；身份只能来自已认证主体，
 * 请求体禁止携带 {@code principal} 字段。</p>
 *
 * <p>线程安全：无可变状态。</p>
 *
 * @since 0.1.0
 */
final class AdminCpHandlers {
    /** 领域端口集合（CP 端口可能为 null，代表未启用 CP）。 */
    private final AdminPorts ports;
    /** JSON 视图投影器。 */
    private final AdminJsonViews views;

    /**
     * 构造 CP 读写处理器。
     *
     * @param ports 领域端口集合，不能为空
     * @param views JSON 视图投影器，不能为空
     */
    AdminCpHandlers(AdminPorts ports, AdminJsonViews views) {
        this.ports = Objects.requireNonNull(ports, "ports");
        this.views = Objects.requireNonNull(views, "views");
    }

    /**
     * GET /cp/read：通过 CP 端口执行强一致/缓存一致性查询。
     *
     * @param request   请求
     * @param principal 未使用的读请求主体
     * @param audit     未使用的读请求审计上下文
     * @param rest      路径段
     * @return 响应
     */
    AdminHttpResponse cpRead(AdminHttpRequest request, AdminPrincipal principal,
                             AdminAuditContext audit, List<String> rest) {
        CpAdminPort port = ports.cp();
        if (port == null) {
            return AdminHttpSupport.unsupported(request, "cp");
        }
        String query = request.query("query");
        if (query == null || query.trim().isEmpty()) {
            throw new IllegalArgumentException("query is required");
        }
        if (query.trim().length() > AdminHttpSupport.MAX_CP_QUERY_LENGTH) {
            throw new IllegalArgumentException("query exceeds max length " + AdminHttpSupport.MAX_CP_QUERY_LENGTH);
        }
        String consistency = request.query("consistency");
        CpAdminReadRequest readRequest = new CpAdminReadRequest(query, consistency);
        CpAdminReadResult result = port.read(readRequest);
        if (result == null) {
            return AdminHttpResponse.error(request.requestId(), ErrorCode.INTERNAL, "cp read returned no result");
        }
        return AdminHttpResponse.success(request.requestId(), "ok", views.cpReadResultNode(result));
    }

    /**
     * POST /cp/write：执行 CP 受控写操作（持久实例、策略、ACL、配额、命名空间、探测策略）。
     *
     * <p>关键约束：</p>
     * <ul>
     *   <li>请求体禁止携带 {@code principal} 字段，操作人只能来自已认证主体；</li>
     *   <li>高危操作（命名空间、ACL、配额）要求 {@code ADMIN} 角色且显式 {@code confirm=true}；</li>
     *   <li>业务失败（如幂等冲突、校验失败）保留 CP 端口返回的数据与错误码，由映射表派生 HTTP 状态码；</li>
     *   <li>审计原因与目标在整个处理过程中解析并传递给统一审计包装。</li>
     * </ul>
     *
     * @param request   请求
     * @param principal 已认证主体
     * @param audit     审计上下文（写入目标、原因、确认标记）
     * @param rest      路径段
     * @return 响应
     */
    AdminHttpResponse cpWrite(AdminHttpRequest request, AdminPrincipal principal,
                              AdminAuditContext audit, List<String> rest) {
        ObjectNode body = views.parseObject(request.body());
        // 身份只能来自认证结果：请求体一旦携带 principal 字段直接拒绝，杜绝调用方伪造操作人。
        if (body.has("principal")) {
            throw new IllegalArgumentException("principal must not be supplied in request body");
        }
        String operation = views.requiredText(body, "operation", AdminHttpSupport.MAX_OPERATION_LENGTH);
        Map<String, Object> payload = views.optionalObjectMap(body, "payload");
        String idempotencyKey = views.optionalText(body, "idempotencyKey",
                AdminHttpSupport.MAX_IDEMPOTENCY_KEY_LENGTH);
        String requestHash = views.optionalText(body, "requestHash", AdminHttpSupport.MAX_REQUEST_HASH_LENGTH);
        String reason = views.requiredText(body, "reason", AdminHttpSupport.MAX_REASON_LENGTH);
        boolean confirm = views.optionalBoolean(body, "confirm", false);
        // 先填充审计上下文：即使后续操作校验失败，审计也能记录操作原因与目标。
        audit.reason = reason;
        audit.confirm = confirm;
        audit.target = AdminHttpSupport.extractTarget(payload);

        CpOperation cpOperation = CpOperation.parse(operation);
        if (cpOperation.requiresAdmin() && !principal.role().atLeast(AdminRole.ADMIN)) {
            return AdminHttpResponse.error(request.requestId(), ErrorCode.PERMISSION_DENIED,
                    "operation " + operation + " requires ADMIN role");
        }
        if (cpOperation.requiresAdmin() && !confirm) {
            return AdminHttpResponse.error(request.requestId(), ErrorCode.INVALID_ARGUMENT,
                    "high-risk operation " + operation + " requires confirm=true");
        }
        CpAdminPort port = ports.cp();
        if (port == null) {
            return AdminHttpSupport.unsupported(request, "cp");
        }
        CpAdminWriteRequest writeRequest = new CpAdminWriteRequest(operation, payload,
                idempotencyKey, requestHash, principal.principalId());
        CpAdminWriteResult result = port.write(writeRequest);
        if (result == null) {
            return AdminHttpResponse.error(request.requestId(), ErrorCode.INTERNAL,
                    "cp write returned no result");
        }
        ObjectNode data = views.cpWriteResultNode(operation, result);
        String message = result.message();
        if (message == null || message.isEmpty()) {
            message = result.success() ? "ok" : result.code().name();
        }
        if (result.success()) {
            return AdminHttpResponse.success(request.requestId(), message, data);
        }
        // 业务失败保留 data（cpRev / resourceVersion / replayed），便于调用方判断幂等重放与当前版本。
        return AdminHttpResponse.error(request.requestId(), result.code(), message, 0L, data);
    }

    /**
     * CP 受控操作白名单：把「操作是否高危」的判定收敛到枚举，避免路由层散落字符串比较。
     *
     * <p>高危操作（命名空间、ACL、配额）要求 {@code ADMIN} 角色并显式 {@code confirm=true}；
     * 其余操作最低 {@code OPERATOR}。未列出的操作一律视为非法参数。</p>
     */
    private enum CpOperation {
        /** 创建/更新命名空间（高危）。 */
        PUT_NAMESPACE(true),
        /** 注册/更新持久实例。 */
        PUT_PERSISTENT_INSTANCE(false),
        /** 删除持久实例。 */
        DELETE_PERSISTENT_INSTANCE(false),
        /** 更新服务策略。 */
        PUT_SERVICE_POLICY(false),
        /** 更新 ACL 规则（高危）。 */
        PUT_ACL_ENTRY(true),
        /** 更新配额策略（高危）。 */
        PUT_QUOTA_POLICY(true),
        /** 更新服务级主动健康探测策略（普通运维操作，OPERATOR 可执行）。 */
        PUT_PROBE_POLICY(false);

        /** 是否属于高危操作（需 ADMIN 且显式确认）。 */
        private final boolean requiresAdmin;

        CpOperation(boolean requiresAdmin) {
            this.requiresAdmin = requiresAdmin;
        }

        /** @return 是否需要 ADMIN 角色与二次确认 */
        private boolean requiresAdmin() {
            return requiresAdmin;
        }

        /**
         * 解析操作名（区分大小写，与 CP 协议操作名保持一致）。
         *
         * @param raw 操作名
         * @return 枚举值
         * @throws IllegalArgumentException 不在白名单时
         */
        private static CpOperation parse(String raw) {
            for (CpOperation op : values()) {
                if (op.name().equals(raw)) {
                    return op;
                }
            }
            throw new IllegalArgumentException("unknown cp operation: " + raw);
        }
    }
}
