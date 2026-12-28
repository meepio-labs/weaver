package com.meepio.middleware.weaver.server.admin.http;

import com.fasterxml.jackson.databind.node.ObjectNode;
import com.meepio.middleware.weaver.common.error.ErrorCode;
import com.meepio.middleware.weaver.server.admin.AdminPorts;
import com.meepio.middleware.weaver.server.admin.auth.AdminPrincipal;
import com.meepio.middleware.weaver.server.admin.service.ServiceId;
import com.meepio.middleware.weaver.server.admin.sync.SyncActionPort;
import com.meepio.middleware.weaver.server.admin.sync.SyncActionResult;

import java.util.List;
import java.util.Objects;

/**
 * 管理 HTTP 受控同步动作处理器：承载摘要校验与整源快照对齐两个异步动作的路由逻辑。
 *
 * <p>只做请求体解析、审计上下文回填与端口调用结果映射；真正的异步调度由
 * {@link SyncActionPort} 实现异步投递，不阻塞管理请求线程。</p>
 *
 * <p>线程安全：无可变状态。</p>
 *
 * @since 0.1.0
 */
final class AdminSyncHandlers {
    /** 领域端口集合（同步动作端口可能为 null，代表单节点/未启用集群）。 */
    private final AdminPorts ports;
    /** JSON 视图投影器。 */
    private final AdminJsonViews views;

    /**
     * 构造受控同步动作处理器。
     *
     * @param ports 领域端口集合，不能为空
     * @param views JSON 视图投影器，不能为空
     */
    AdminSyncHandlers(AdminPorts ports, AdminJsonViews views) {
        this.ports = Objects.requireNonNull(ports, "ports");
        this.views = Objects.requireNonNull(views, "views");
    }

    /**
     * POST /sync/digest-check：触发指定服务的摘要校验动作。
     *
     * @param request   请求
     * @param principal 已认证主体
     * @param audit     审计上下文
     * @param rest      路径段
     * @return 响应
     */
    AdminHttpResponse syncDigestCheck(AdminHttpRequest request, AdminPrincipal principal,
                                      AdminAuditContext audit, List<String> rest) {
        return triggerSyncAction(request, audit, true);
    }

    /**
     * POST /sync/snapshot-sync：触发指定服务的快照对齐动作。
     *
     * @param request   请求
     * @param principal 已认证主体
     * @param audit     审计上下文
     * @param rest      路径段
     * @return 响应
     */
    AdminHttpResponse syncSnapshotSync(AdminHttpRequest request, AdminPrincipal principal,
                                       AdminAuditContext audit, List<String> rest) {
        return triggerSyncAction(request, audit, false);
    }

    /**
     * 同步动作公共处理：解析服务键与原因，调用 {@link SyncActionPort}，按 accepted 标记映射结果。
     *
     * @param request 请求
     * @param audit   审计上下文
     * @param digest  true 触发摘要校验，false 触发快照对齐
     * @return 响应
     */
    private AdminHttpResponse triggerSyncAction(AdminHttpRequest request, AdminAuditContext audit,
                                                boolean digest) {
        ObjectNode body = views.parseObject(request.body());
        ObjectNode serviceNode = views.requiredObject(body, "service");
        String namespace = views.requiredText(serviceNode, "namespace", AdminHttpSupport.MAX_NAME_LENGTH);
        String serviceName = views.requiredText(serviceNode, "serviceName", AdminHttpSupport.MAX_NAME_LENGTH);
        // group 必填：必须显式指定逻辑分组（默认分组也需传 default）。
        String group = views.requiredText(serviceNode, "group", AdminHttpSupport.MAX_NAME_LENGTH);
        String reason = views.requiredText(body, "reason", AdminHttpSupport.MAX_REASON_LENGTH);
        boolean confirm = views.optionalBoolean(body, "confirm", false);
        ServiceId service = ServiceId.of(namespace, group, serviceName);
        audit.reason = reason;
        audit.confirm = confirm;
        audit.target = service.path();
        SyncActionPort port = ports.syncActions();
        if (port == null) {
            return AdminHttpSupport.unsupported(request, "sync-actions");
        }
        SyncActionResult result = digest
                ? port.triggerDigestCheck(service)
                : port.triggerSnapshotSync(service);
        if (result == null) {
            return AdminHttpResponse.error(request.requestId(), ErrorCode.INTERNAL,
                    "sync action returned no result");
        }
        ObjectNode data = views.syncActionResultNode(result);
        String message = result.message();
        if (message == null || message.trim().isEmpty()) {
            message = result.accepted() ? "accepted" : "rejected";
        }
        if (result.accepted()) {
            return AdminHttpResponse.success(request.requestId(), message, data);
        }
        // 端口拒绝受理（例如并发限流/任务已在执行）按过载返回并可重试。
        return AdminHttpResponse.error(request.requestId(), ErrorCode.OVERLOADED, message, 0L, data);
    }
}
