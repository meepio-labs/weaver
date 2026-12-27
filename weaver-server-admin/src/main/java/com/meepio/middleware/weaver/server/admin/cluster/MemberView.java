package com.meepio.middleware.weaver.server.admin.cluster;

/**
 * 成员视图（设计 §12.4 集群总览）：SWIM 成员状态 + AP epoch 快照。
 *
 * <p>字段语义与数据面 {@code MemberState} 一一对应，只做只读投影；管理面不提供修改入口，
 * 因此这里也不包含“强制置 DEAD”“强制恢复 ALIVE”之类的字段。</p>
 *
 * <p>线程安全：不可变值对象。</p>
 *
 * @since 0.1.0
 */
public final class MemberView {
    /** 节点 ID。 */
    private final String nodeId;
    /** 成员主机地址。 */
    private final String host;
    /** 成员 gRPC 端口。 */
    private final int port;
    /** SWIM 状态名（ALIVE / SUSPECT / DEAD）。 */
    private final String status;
    /** SWIM upEpoch（成员代次）。 */
    private final long upEpoch;
    /** SWIM incarnation（反驳代次）。 */
    private final long incarnation;
    /** 该成员最近已知的 AP 变更流 epoch。 */
    private final long apEpoch;
    /** 最近一次状态更新时间（毫秒）。 */
    private final long lastUpdateMs;

    /**
     * 构造成员视图。
     *
     * @param nodeId       节点 ID，不能为空白
     * @param host         主机地址，可为 null（输出时归一为空串）
     * @param port         端口
     * @param status       状态名，不能为空白
     * @param upEpoch      SWIM upEpoch
     * @param incarnation  SWIM incarnation
     * @param apEpoch      AP epoch
     * @param lastUpdateMs 最近状态更新时间
     */
    public MemberView(String nodeId, String host, int port, String status, long upEpoch, long incarnation,
                      long apEpoch, long lastUpdateMs) {
        if (nodeId == null || nodeId.trim().isEmpty()) {
            throw new IllegalArgumentException("nodeId must not be empty");
        }
        if (status == null || status.trim().isEmpty()) {
            throw new IllegalArgumentException("status must not be empty");
        }
        this.nodeId = nodeId;
        this.host = host == null ? "" : host;
        this.port = port;
        this.status = status;
        this.upEpoch = upEpoch;
        this.incarnation = incarnation;
        this.apEpoch = apEpoch;
        this.lastUpdateMs = lastUpdateMs;
    }

    /** @return 节点 ID */
    public String nodeId() {
        return nodeId;
    }

    /** @return 主机地址 */
    public String host() {
        return host;
    }

    /** @return 端口 */
    public int port() {
        return port;
    }

    /** @return SWIM 状态名 */
    public String status() {
        return status;
    }

    /** @return SWIM upEpoch */
    public long upEpoch() {
        return upEpoch;
    }

    /** @return SWIM incarnation */
    public long incarnation() {
        return incarnation;
    }

    /** @return AP epoch */
    public long apEpoch() {
        return apEpoch;
    }

    /** @return 最近状态更新时间（毫秒） */
    public long lastUpdateMs() {
        return lastUpdateMs;
    }
}
