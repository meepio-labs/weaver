package com.meepio.middleware.weaver.server.admin.cluster;

/**
 * CP Raft 概览视图（只读）。
 *
 * <p>字段只包含当前 CP Raft 节点可观测的确定性状态：是否已启动、是否 Leader、当前 Leader 标识与
 * 已 apply 的 Raft 索引。未启用 CP 时整个对象为 {@code null}（见 {@link ClusterOverview#raft()}），
 * 不输出“伪造的全零 Raft 状态”。</p>
 *
 * <p>线程安全：不可变值对象。</p>
 *
 * @since 0.1.0
 */
public final class RaftOverview {
    /** CP 是否已启用（端口被提供即 true，保留字段便于前端统一判断）。 */
    private final boolean enabled;
    /** Raft 节点是否已启动完成。 */
    private final boolean started;
    /** 当前节点是否 Leader。 */
    private final boolean leader;
    /** 当前已知 Leader 节点标识；选举中可能为 null 或空串。 */
    private final String leaderId;
    /** 已 apply 的 Raft 索引（全局 appliedIndex）。 */
    private final long appliedIndex;

    /**
     * 构造 Raft 概览。
     *
     * @param enabled      是否启用 CP
     * @param started      Raft 是否已启动
     * @param leader       本节点是否 Leader
     * @param leaderId     当前 Leader 标识，可为 null
     * @param appliedIndex 已 apply 索引，不能为负
     */
    public RaftOverview(boolean enabled, boolean started, boolean leader, String leaderId, long appliedIndex) {
        if (appliedIndex < 0L) {
            throw new IllegalArgumentException("appliedIndex must not be negative");
        }
        this.enabled = enabled;
        this.started = started;
        this.leader = leader;
        this.leaderId = leaderId == null ? "" : leaderId;
        this.appliedIndex = appliedIndex;
    }

    /** @return 是否启用 CP */
    public boolean enabled() {
        return enabled;
    }

    /** @return Raft 是否已启动 */
    public boolean started() {
        return started;
    }

    /** @return 本节点是否 Leader */
    public boolean leader() {
        return leader;
    }

    /** @return 当前 Leader 标识（可能为空串） */
    public String leaderId() {
        return leaderId;
    }

    /** @return 已 apply 的 Raft 索引 */
    public long appliedIndex() {
        return appliedIndex;
    }
}
