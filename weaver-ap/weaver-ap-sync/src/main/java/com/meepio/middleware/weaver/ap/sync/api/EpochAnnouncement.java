package com.meepio.middleware.weaver.ap.sync.api;

/**
 * 节点启动 epoch 通告内容（领域模型）。
 * <p>
 * 节点启动后立即向所有已知对等节点发送，使对端无需等待新注册事件即可感知新 epoch，
 * 执行旧 source 清理并按 source scope 拉取内部快照。
 */
public final class EpochAnnouncement {
    /** 通告节点 ID。 */
    private final String nodeId;
    /** AP 变更流 epoch。 */
    private final long apEpoch;
    /** SWIM 成员 upEpoch（用于加入/重启代次）。 */
    private final long upEpoch;
    /** 节点启动时刻毫秒时间戳。 */
    private final long startedAtMs;

    /** 构造不可变通告对象。 */
    public EpochAnnouncement(String nodeId, long apEpoch, long upEpoch, long startedAtMs) {
        if (nodeId == null || nodeId.isEmpty()) {
            throw new IllegalArgumentException("nodeId must not be empty");
        }
        this.nodeId = nodeId;
        this.apEpoch = apEpoch;
        this.upEpoch = upEpoch;
        this.startedAtMs = startedAtMs;
    }

    /** @return 节点 ID */
    public String nodeId() {
        return nodeId;
    }

    /** @return AP epoch */
    public long apEpoch() {
        return apEpoch;
    }

    /** @return SWIM upEpoch */
    public long upEpoch() {
        return upEpoch;
    }

    /** @return 启动时刻时间戳 */
    public long startedAtMs() {
        return startedAtMs;
    }
}
