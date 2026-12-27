package com.meepio.middleware.weaver.server.admin.session;

/**
 * 管理面会话视图（设计 §12.4 会话与推送页面）。
 *
 * <p>安全红线：本视图<strong>永不包含</strong> {@code resumeToken} 等凭据字段。会话 ID 仅作为
 * 可读标识输出，不能用于恢复会话；会话恢复由 SDK 持有原始 sessionId + resumeToken 完成。</p>
 *
 * <p>线程安全：不可变值对象。</p>
 *
 * @since 0.1.0
 */
public final class SessionView {
    /** 会话 ID（仅标识）。 */
    private final String sessionId;
    /** 会话所属接入节点 ID。 */
    private final String sourceNodeId;
    /** 会话所属接入节点 AP epoch。 */
    private final long epoch;
    /** 会话状态名（ACTIVE / DISCONNECTED / CLOSED）。 */
    private final String state;
    /** 创建时间（毫秒）。 */
    private final long createdAtMs;
    /** 最近心跳时间（毫秒）。 */
    private final long lastHeartbeatMs;
    /** 断开时间（毫秒；在线会话为 0）。 */
    private final long disconnectedAtMs;
    /** 宽限期截止时间（毫秒；无宽限期为 0）。 */
    private final long graceDeadlineMs;

    /**
     * 构造不可变会话视图。
     *
     * @param sessionId      会话 ID，不能为空
     * @param sourceNodeId   接入节点 ID，不能为空
     * @param epoch          接入节点 AP epoch
     * @param state          会话状态名，不能为空
     * @param createdAtMs    创建时间
     * @param lastHeartbeatMs 最近心跳时间
     * @param disconnectedAtMs 断开时间
     * @param graceDeadlineMs 宽限期截止时间
     */
    public SessionView(String sessionId, String sourceNodeId, long epoch, String state, long createdAtMs,
                       long lastHeartbeatMs, long disconnectedAtMs, long graceDeadlineMs) {
        this.sessionId = requireText(sessionId, "sessionId");
        this.sourceNodeId = requireText(sourceNodeId, "sourceNodeId");
        this.epoch = epoch;
        this.state = requireText(state, "state");
        this.createdAtMs = createdAtMs;
        this.lastHeartbeatMs = lastHeartbeatMs;
        this.disconnectedAtMs = disconnectedAtMs;
        this.graceDeadlineMs = graceDeadlineMs;
    }

    /** 校验必填文本。 */
    private static String requireText(String value, String field) {
        if (value == null || value.trim().isEmpty()) {
            throw new IllegalArgumentException(field + " must not be empty");
        }
        return value;
    }

    /** @return 会话 ID */
    public String sessionId() { return sessionId; }
    /** @return 接入节点 ID */
    public String sourceNodeId() { return sourceNodeId; }
    /** @return 接入节点 AP epoch */
    public long epoch() { return epoch; }
    /** @return 会话状态名 */
    public String state() { return state; }
    /** @return 创建时间 */
    public long createdAtMs() { return createdAtMs; }
    /** @return 最近心跳时间 */
    public long lastHeartbeatMs() { return lastHeartbeatMs; }
    /** @return 断开时间 */
    public long disconnectedAtMs() { return disconnectedAtMs; }
    /** @return 宽限期截止时间 */
    public long graceDeadlineMs() { return graceDeadlineMs; }
}
