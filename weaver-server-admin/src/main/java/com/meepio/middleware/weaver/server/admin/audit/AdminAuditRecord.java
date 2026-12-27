package com.meepio.middleware.weaver.server.admin.audit;

/**
 * 管理面审计记录（设计 §12.4 审计与告警、写请求审计要求）。
 *
 * <p>记录字段覆盖：操作人、角色、时间、动作、HTTP 方法/路径、操作目标、操作原因、结果、
 * 错误码、耗时与 {@code requestId}。约束：</p>
 * <ul>
 *   <li>不记录明文令牌、Authorization 头与完整请求体（防止敏感信息落入审计日志）；</li>
 *   <li>写操作成功、业务失败、鉴权/权限拒绝都要落审计；</li>
 *   <li>不可变值对象，可安全跨线程发布到审计日志。</li>
 * </ul>
 */
public final class AdminAuditRecord {
    /** 审计结果枚举：成功、业务失败、权限拒绝。 */
    public enum Outcome {
        /** 请求成功处理（HTTP 2xx）。 */
        SUCCESS,
        /** 请求到达业务层但失败（业务错误/系统错误）。 */
        FAILURE,
        /** 鉴权或权限校验未通过，请求未进入业务处理。 */
        DENIED
    }

    /** 自增序号（管理节点本地单调，用于审计检索排序）。 */
    private final long sequence;
    /** 事件时间（注入时钟毫秒）。 */
    private final long timestampMs;
    /** 请求关联 ID（同时回写到响应信封）。 */
    private final String requestId;
    /** 操作人标识；未认证时为 {@code "-"}。 */
    private final String principalId;
    /** 操作人角色；未认证时为 {@code "-"}。 */
    private final String role;
    /** 动作名称（路由定义里的稳定动作名，例如 {@code cp.write}）。 */
    private final String action;
    /** HTTP 方法。 */
    private final String httpMethod;
    /** 请求路径（已去除查询串）。 */
    private final String path;
    /** 操作目标（例如服务键、source 节点）；无目标时为空串。 */
    private final String target;
    /** 操作原因（写请求必填）。 */
    private final String reason;
    /** 是否显式确认高危操作。 */
    private final boolean confirm;
    /** 处理结果。 */
    private final Outcome outcome;
    /** 错误码名称（成功时为 {@code OK}）。 */
    private final String errorCode;
    /** 结果/错误消息。 */
    private final String message;
    /** 请求处理耗时（毫秒）。 */
    private final long durationMs;

    /**
     * 构造审计记录。
     *
     * @param sequence    自增序号
     * @param timestampMs 事件时间（毫秒）
     * @param requestId   请求 ID
     * @param principalId 操作人标识
     * @param role        操作人角色名
     * @param action      动作名
     * @param httpMethod  HTTP 方法
     * @param path        请求路径
     * @param target      操作目标
     * @param reason      操作原因
     * @param confirm     是否显式确认高危操作
     * @param outcome     处理结果
     * @param errorCode   错误码名
     * @param message     结果/错误消息
     * @param durationMs  耗时（毫秒）
     */
    public AdminAuditRecord(long sequence, long timestampMs, String requestId, String principalId, String role,
                            String action, String httpMethod, String path, String target, String reason,
                            boolean confirm, Outcome outcome, String errorCode, String message, long durationMs) {
        this.sequence = sequence;
        this.timestampMs = timestampMs;
        this.requestId = requestId;
        this.principalId = principalId;
        this.role = role;
        this.action = action;
        this.httpMethod = httpMethod;
        this.path = path;
        this.target = target;
        this.reason = reason;
        this.confirm = confirm;
        this.outcome = outcome;
        this.errorCode = errorCode;
        this.message = message;
        this.durationMs = durationMs;
    }

    /** @return 自增序号 */
    public long sequence() {
        return sequence;
    }

    /** @return 事件时间（毫秒） */
    public long timestampMs() {
        return timestampMs;
    }

    /** @return 请求 ID */
    public String requestId() {
        return requestId;
    }

    /** @return 操作人标识 */
    public String principalId() {
        return principalId;
    }

    /** @return 操作人角色名 */
    public String role() {
        return role;
    }

    /** @return 动作名 */
    public String action() {
        return action;
    }

    /** @return HTTP 方法 */
    public String httpMethod() {
        return httpMethod;
    }

    /** @return 请求路径 */
    public String path() {
        return path;
    }

    /** @return 操作目标 */
    public String target() {
        return target;
    }

    /** @return 操作原因 */
    public String reason() {
        return reason;
    }

    /** @return 是否显式确认高危操作 */
    public boolean confirm() {
        return confirm;
    }

    /** @return 处理结果 */
    public Outcome outcome() {
        return outcome;
    }

    /** @return 错误码名称 */
    public String errorCode() {
        return errorCode;
    }

    /** @return 结果/错误消息 */
    public String message() {
        return message;
    }

    /** @return 耗时（毫秒） */
    public long durationMs() {
        return durationMs;
    }
}

