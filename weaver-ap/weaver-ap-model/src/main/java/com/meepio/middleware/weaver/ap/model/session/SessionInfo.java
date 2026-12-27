package com.meepio.middleware.weaver.ap.model.session;

import java.util.Objects;

/**
 * 对外暴露的不可变会话视图（用于 API 返回与测试断言）。
 * <p>
 * 可变运行时状态（如临时实例集合、重连计时器）留在 ap-core 内部，
 * 这里只做稳定快照投影，避免上层拿到可变对象误改会话状态。
 */
public final class SessionInfo {
    /** 会话全局唯一 ID，由接入节点生成。 */
    private final String sessionId;
    /** 会话所属的源 Discovery 节点（协议里通过流隐式绑定，不要求实例注册携带）。 */
    private final String sourceNodeId;
    /** 会话创建时源节点的 epoch，用于跨重启隔离旧会话。 */
    private final long epoch;
    /** 断线重连凭据；每次 resume 成功后服务端都会轮换，旧 token 立即失效。 */
    private final String resumeToken;
    /** 会话当前状态（ACTIVE / DISCONNECTED / CLOSED）。 */
    private final SessionState state;
    /** 会话创建时间（毫秒）。 */
    private final long createdAtMs;
    /** 最近一次心跳续租时间（毫秒），TTL 兜底扫描依据。 */
    private final long lastHeartbeatMs;
    /** 连接断开时刻（毫秒）；ACTIVE 状态下无意义。 */
    private final long disconnectedAtMs;
    /** 宽限期截止时间（毫秒）；超时后由会话清理流程执行条件删除。 */
    private final long graceDeadlineMs;

    /** 纯数据构造，不做状态推断。 */
    public SessionInfo(String sessionId, String sourceNodeId, long epoch, String resumeToken,
                       SessionState state, long createdAtMs, long lastHeartbeatMs,
                       long disconnectedAtMs, long graceDeadlineMs) {
        this.sessionId = Objects.requireNonNull(sessionId, "sessionId");
        this.sourceNodeId = Objects.requireNonNull(sourceNodeId, "sourceNodeId");
        this.epoch = epoch;
        this.resumeToken = resumeToken;
        this.state = Objects.requireNonNull(state, "state");
        this.createdAtMs = createdAtMs;
        this.lastHeartbeatMs = lastHeartbeatMs;
        this.disconnectedAtMs = disconnectedAtMs;
        this.graceDeadlineMs = graceDeadlineMs;
    }

    /** 返回会话 ID。 */
    public String sessionId() {
        return sessionId;
    }

    /** 返回会话所属源节点 ID。 */
    public String sourceNodeId() {
        return sourceNodeId;
    }

    /** 返回会话 epoch。 */
    public long epoch() {
        return epoch;
    }

    /** 返回当前 resumeToken。 */
    public String resumeToken() {
        return resumeToken;
    }

    /** 返回会话状态。 */
    public SessionState state() {
        return state;
    }

    /** 返回会话创建时间。 */
    public long createdAtMs() {
        return createdAtMs;
    }

    /** 返回最近心跳时间。 */
    public long lastHeartbeatMs() {
        return lastHeartbeatMs;
    }

    /** 返回断开时间。 */
    public long disconnectedAtMs() {
        return disconnectedAtMs;
    }

    /** 返回宽限期截止时间。 */
    public long graceDeadlineMs() {
        return graceDeadlineMs;
    }
}
