package com.meepio.middleware.weaver.server.admin.cluster;

/**
 * 集群总览视图（设计 §12.4 集群总览）：单节点视图与多节点视图共用同一结构。
 *
 * <p>字段口径：</p>
 * <ul>
 *   <li>{@code local*} 描述当前接入节点自身身份与代次；</li>
 *   <li>{@code member*} 描述成员聚合计数（单节点模式下成员数 = 1 且节点自身为 ALIVE）；</li>
 *   <li>{@code raft} 在未启用 CP 时为 {@code null}；</li>
 *   <li>{@code serviceCount}/{@code sessionCount}/{@code subscriptionCount}/{@code pendingPushServices}
 *       是当前节点数据面的只读容量摘要，不参与任何一致性判定。</li>
 * </ul>
 *
 * <p>线程安全：不可变值对象。</p>
 *
 * @since 0.1.0
 */
public final class ClusterOverview {
    /** 本节点 ID。 */
    private final String localNodeId;
    /** 本节点 AP epoch。 */
    private final long localApEpoch;
    /** 本节点 SWIM upEpoch。 */
    private final long localUpEpoch;
    /** 本节点 SWIM incarnation。 */
    private final long localIncarnation;
    /** 是否处于多节点集群模式（配置了种子节点）。 */
    private final boolean clusterMode;
    /** 成员总数（含本节点）。 */
    private final int memberCount;
    /** ALIVE 成员数。 */
    private final int aliveCount;
    /** SUSPECT 成员数（只标记，不触发驱逐）。 */
    private final int suspectCount;
    /** DEAD 成员数。 */
    private final int deadCount;
    /** CP Raft 概览；未启用 CP 时为 null。 */
    private final RaftOverview raft;
    /** 当前节点持有 AP 状态的服务数量。 */
    private final int serviceCount;
    /** 当前活动会话数量（含 DISCONNECTED）。 */
    private final int sessionCount;
    /** 当前订阅连接数量。 */
    private final int subscriptionCount;
    /** 当前推送合并队列中待推送服务数量。 */
    private final int pendingPushServices;
    /** 视图采集时间（注入时钟毫秒）。 */
    private final long capturedAtMs;

    private ClusterOverview(Builder builder) {
        this.localNodeId = requireText(builder.localNodeId, "localNodeId");
        this.localApEpoch = builder.localApEpoch;
        this.localUpEpoch = builder.localUpEpoch;
        this.localIncarnation = builder.localIncarnation;
        this.clusterMode = builder.clusterMode;
        this.memberCount = nonNegative(builder.memberCount, "memberCount");
        this.aliveCount = nonNegative(builder.aliveCount, "aliveCount");
        this.suspectCount = nonNegative(builder.suspectCount, "suspectCount");
        this.deadCount = nonNegative(builder.deadCount, "deadCount");
        this.raft = builder.raft;
        this.serviceCount = nonNegative(builder.serviceCount, "serviceCount");
        this.sessionCount = nonNegative(builder.sessionCount, "sessionCount");
        this.subscriptionCount = nonNegative(builder.subscriptionCount, "subscriptionCount");
        this.pendingPushServices = nonNegative(builder.pendingPushServices, "pendingPushServices");
        this.capturedAtMs = builder.capturedAtMs;
    }

    /** 校验必填文本。 */
    private static String requireText(String value, String field) {
        if (value == null || value.trim().isEmpty()) {
            throw new IllegalArgumentException(field + " must not be empty");
        }
        return value;
    }

    /** 校验非负计数，负数属于端口实现缺陷，立即失败而不是输出脏视图。 */
    private static int nonNegative(int value, String field) {
        if (value < 0) {
            throw new IllegalArgumentException(field + " must not be negative: " + value);
        }
        return value;
    }

    /** @return 集群概览构造器 */
    public static Builder builder() {
        return new Builder();
    }

    /** @return 本节点 ID */
    public String localNodeId() {
        return localNodeId;
    }

    /** @return 本节点 AP epoch */
    public long localApEpoch() {
        return localApEpoch;
    }

    /** @return 本节点 SWIM upEpoch */
    public long localUpEpoch() {
        return localUpEpoch;
    }

    /** @return 本节点 SWIM incarnation */
    public long localIncarnation() {
        return localIncarnation;
    }

    /** @return 是否多节点集群模式 */
    public boolean clusterMode() {
        return clusterMode;
    }

    /** @return 成员总数 */
    public int memberCount() {
        return memberCount;
    }

    /** @return ALIVE 成员数 */
    public int aliveCount() {
        return aliveCount;
    }

    /** @return SUSPECT 成员数 */
    public int suspectCount() {
        return suspectCount;
    }

    /** @return DEAD 成员数 */
    public int deadCount() {
        return deadCount;
    }

    /** @return CP Raft 概览，未启用 CP 时为 null */
    public RaftOverview raft() {
        return raft;
    }

    /** @return 服务数量 */
    public int serviceCount() {
        return serviceCount;
    }

    /** @return 活动会话数量 */
    public int sessionCount() {
        return sessionCount;
    }

    /** @return 订阅连接数量 */
    public int subscriptionCount() {
        return subscriptionCount;
    }

    /** @return 待推送服务数量 */
    public int pendingPushServices() {
        return pendingPushServices;
    }

    /** @return 采集时间（毫秒） */
    public long capturedAtMs() {
        return capturedAtMs;
    }

    /** 集群总览构造器。 */
    public static final class Builder {
        /** 本节点 ID。 */
        private String localNodeId;
        /** 本节点 AP epoch。 */
        private long localApEpoch;
        /** 本节点 SWIM upEpoch。 */
        private long localUpEpoch;
        /** 本节点 SWIM incarnation。 */
        private long localIncarnation;
        /** 是否集群模式。 */
        private boolean clusterMode;
        /** 成员总数。 */
        private int memberCount;
        /** ALIVE 成员数。 */
        private int aliveCount;
        /** SUSPECT 成员数。 */
        private int suspectCount;
        /** DEAD 成员数。 */
        private int deadCount;
        /** Raft 概览。 */
        private RaftOverview raft;
        /** 服务数量。 */
        private int serviceCount;
        /** 会话数量。 */
        private int sessionCount;
        /** 订阅数量。 */
        private int subscriptionCount;
        /** 待推送服务数量。 */
        private int pendingPushServices;
        /** 采集时间。 */
        private long capturedAtMs;

        private Builder() {
        }

        /** 设置本节点 ID。 */
        public Builder localNodeId(String localNodeId) {
            this.localNodeId = localNodeId;
            return this;
        }

        /** 设置本节点 AP epoch。 */
        public Builder localApEpoch(long localApEpoch) {
            this.localApEpoch = localApEpoch;
            return this;
        }

        /** 设置本节点 SWIM upEpoch。 */
        public Builder localUpEpoch(long localUpEpoch) {
            this.localUpEpoch = localUpEpoch;
            return this;
        }

        /** 设置本节点 SWIM incarnation。 */
        public Builder localIncarnation(long localIncarnation) {
            this.localIncarnation = localIncarnation;
            return this;
        }

        /** 设置是否集群模式。 */
        public Builder clusterMode(boolean clusterMode) {
            this.clusterMode = clusterMode;
            return this;
        }

        /** 设置成员总数。 */
        public Builder memberCount(int memberCount) {
            this.memberCount = memberCount;
            return this;
        }

        /** 设置 ALIVE 成员数。 */
        public Builder aliveCount(int aliveCount) {
            this.aliveCount = aliveCount;
            return this;
        }

        /** 设置 SUSPECT 成员数。 */
        public Builder suspectCount(int suspectCount) {
            this.suspectCount = suspectCount;
            return this;
        }

        /** 设置 DEAD 成员数。 */
        public Builder deadCount(int deadCount) {
            this.deadCount = deadCount;
            return this;
        }

        /** 设置 Raft 概览（可为 null）。 */
        public Builder raft(RaftOverview raft) {
            this.raft = raft;
            return this;
        }

        /** 设置服务数量。 */
        public Builder serviceCount(int serviceCount) {
            this.serviceCount = serviceCount;
            return this;
        }

        /** 设置会话数量。 */
        public Builder sessionCount(int sessionCount) {
            this.sessionCount = sessionCount;
            return this;
        }

        /** 设置订阅数量。 */
        public Builder subscriptionCount(int subscriptionCount) {
            this.subscriptionCount = subscriptionCount;
            return this;
        }

        /** 设置待推送服务数量。 */
        public Builder pendingPushServices(int pendingPushServices) {
            this.pendingPushServices = pendingPushServices;
            return this;
        }

        /** 设置采集时间（毫秒）。 */
        public Builder capturedAtMs(long capturedAtMs) {
            this.capturedAtMs = capturedAtMs;
            return this;
        }

        /** @return 构建后的不可变概览 */
        public ClusterOverview build() {
            return new ClusterOverview(this);
        }
    }
}
