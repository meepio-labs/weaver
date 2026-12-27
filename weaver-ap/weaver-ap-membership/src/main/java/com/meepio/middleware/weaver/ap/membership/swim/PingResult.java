package com.meepio.middleware.weaver.ap.membership.swim;

/**
 * SWIM Ping 响应（领域模型）：携带响应节点的 SWIM 代次与接收时刻。
 * <p>
 * {@code success=false} 表示探测超时或对端返回错误，调用方据此进入间接探测/怀疑流程；
 * 响应中的 {@code (upEpoch, incarnation)} 是 ALIVE 证据代次，必须发起方自己做合并裁决。
 */
public final class PingResult {
    /** 响应节点 ID；失败时可能为空。 */
    private final String nodeId;
    /** 响应节点 upEpoch。 */
    private final long upEpoch;
    /** 响应节点 incarnation。 */
    private final long incarnation;
    /** 对端接收时刻（毫秒）。 */
    private final long receivedTimeMs;
    /** 是否成功收到响应。 */
    private final boolean success;
    /** 失败说明。 */
    private final String message;

    /** 构造不可变 Ping 结果。 */
    public PingResult(String nodeId, long upEpoch, long incarnation, long receivedTimeMs,
                      boolean success, String message) {
        this.nodeId = nodeId == null ? "" : nodeId;
        this.upEpoch = upEpoch;
        this.incarnation = incarnation;
        this.receivedTimeMs = receivedTimeMs;
        this.success = success;
        this.message = message == null ? "" : message;
    }

    /** 构造成功响应。 */
    public static PingResult success(String nodeId, long upEpoch, long incarnation, long receivedTimeMs) {
        return new PingResult(nodeId, upEpoch, incarnation, receivedTimeMs, true, "");
    }

    /** 构造失败结果。 */
    public static PingResult failure(String message) {
        return new PingResult("", 0L, 0L, 0L, false, message);
    }

    /** @return 响应节点 ID */
    public String nodeId() {
        return nodeId;
    }

    /** @return upEpoch */
    public long upEpoch() {
        return upEpoch;
    }

    /** @return incarnation */
    public long incarnation() {
        return incarnation;
    }

    /** @return 对端接收时刻 */
    public long receivedTimeMs() {
        return receivedTimeMs;
    }

    /** @return 是否成功 */
    public boolean success() {
        return success;
    }

    /** @return 失败说明 */
    public String message() {
        return message;
    }
}

