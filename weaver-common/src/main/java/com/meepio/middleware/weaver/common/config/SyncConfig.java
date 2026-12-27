package com.meepio.middleware.weaver.common.config;

/**
 * AP 集群同步配置分段（不可变值对象）：Gap 缓冲/重试、集群同步批次与队列容量、摘要校验周期。
 *
 * <p>该分段覆盖同步链路内部参数；SWIM 成员参数位于 {@link MembershipConfig}，环节点日志预算位于
 * {@link LogConfig}，三者职责分离、互不混杂。</p>
 *
 * <p>线程安全：不可变值对象。</p>
 *
 * @since 0.1.0
 */
public final class SyncConfig {
    /** Gap 缓冲最大条数。 */
    private final int gapBufferMaxEvents;
    /** 摘要校验周期（毫秒）。 */
    private final long digestIntervalMs;
    /** 集群同步单批最大事件条数。 */
    private final int clusterSyncBatchMaxEvents;
    /** 单 peer 单服务待发送同步批次队列容量。 */
    private final int clusterSyncPeerQueueCapacity;
    /** Gap 拉取最大重试次数。 */
    private final int gapPullMaxRetries;
    /** Gap 拉取重试间隔（毫秒）。 */
    private final long gapPullRetryIntervalMs;
    /** Gap 回放最大轮次。 */
    private final int gapReplayMaxRounds;

    private SyncConfig(Builder b) {
        this.gapBufferMaxEvents = b.gapBufferMaxEvents;
        this.digestIntervalMs = b.digestIntervalMs;
        this.clusterSyncBatchMaxEvents = b.clusterSyncBatchMaxEvents;
        this.clusterSyncPeerQueueCapacity = b.clusterSyncPeerQueueCapacity;
        this.gapPullMaxRetries = b.gapPullMaxRetries;
        this.gapPullRetryIntervalMs = b.gapPullRetryIntervalMs;
        this.gapReplayMaxRounds = b.gapReplayMaxRounds;
    }

    /** @return 新的构造器（默认值取中心冻结基线） */
    public static Builder builder() {
        return new Builder();
    }

    /** @return Gap 缓冲最大条数 */
    public int gapBufferMaxEvents() {
        return gapBufferMaxEvents;
    }

    /** @return 摘要校验周期（毫秒） */
    public long digestIntervalMs() {
        return digestIntervalMs;
    }

    /** @return 集群同步单批最大事件条数 */
    public int clusterSyncBatchMaxEvents() {
        return clusterSyncBatchMaxEvents;
    }

    /** @return 单 peer 单服务同步批次队列容量 */
    public int clusterSyncPeerQueueCapacity() {
        return clusterSyncPeerQueueCapacity;
    }

    /** @return Gap 拉取最大重试次数 */
    public int gapPullMaxRetries() {
        return gapPullMaxRetries;
    }

    /** @return Gap 拉取重试间隔（毫秒） */
    public long gapPullRetryIntervalMs() {
        return gapPullRetryIntervalMs;
    }

    /** @return Gap 回放最大轮次 */
    public int gapReplayMaxRounds() {
        return gapReplayMaxRounds;
    }

    /** {@link SyncConfig} 的可变构造器；所有时间/容量/次数参数必须为正数。 */
    public static final class Builder {
        /** 默认 Gap 缓冲 1000 条。 */
        private int gapBufferMaxEvents = RegistryConfig.DEFAULT_GAP_BUFFER_MAX_EVENTS;
        /** 默认摘要周期 30s。 */
        private long digestIntervalMs = RegistryConfig.DEFAULT_DIGEST_INTERVAL_MS;
        /** 默认集群同步单批 1000 条。 */
        private int clusterSyncBatchMaxEvents = RegistryConfig.DEFAULT_CLUSTER_SYNC_BATCH_MAX_EVENTS;
        /** 默认单 peer 单服务发送队列容量 64。 */
        private int clusterSyncPeerQueueCapacity = RegistryConfig.DEFAULT_CLUSTER_SYNC_PEER_QUEUE_CAPACITY;
        /** 默认 Gap 拉取重试 3 次。 */
        private int gapPullMaxRetries = RegistryConfig.DEFAULT_GAP_PULL_MAX_RETRIES;
        /** 默认 Gap 拉取重试间隔 500ms。 */
        private long gapPullRetryIntervalMs = RegistryConfig.DEFAULT_GAP_PULL_RETRY_INTERVAL_MS;
        /** 默认 Gap 回放最大轮次 8。 */
        private int gapReplayMaxRounds = RegistryConfig.DEFAULT_GAP_REPLAY_MAX_ROUNDS;

        private Builder() {
        }

        /** 设置 Gap 缓冲最大条数，必须为正数。 */
        public Builder gapBufferMaxEvents(int v) {
            this.gapBufferMaxEvents = ConfigValidation.positive(v, "gapBufferMaxEvents");
            return this;
        }

        /** 设置摘要校验周期（毫秒），必须为正数。 */
        public Builder digestIntervalMs(long v) {
            this.digestIntervalMs = ConfigValidation.positive(v, "digestIntervalMs");
            return this;
        }

        /** 设置集群同步单批最大事件条数，必须为正数。 */
        public Builder clusterSyncBatchMaxEvents(int v) {
            this.clusterSyncBatchMaxEvents = ConfigValidation.positive(v, "clusterSyncBatchMaxEvents");
            return this;
        }

        /** 设置单 peer 单服务同步批次队列容量，必须为正数。 */
        public Builder clusterSyncPeerQueueCapacity(int v) {
            this.clusterSyncPeerQueueCapacity = ConfigValidation.positive(v, "clusterSyncPeerQueueCapacity");
            return this;
        }

        /** 设置 Gap 拉取最大重试次数，必须为正数。 */
        public Builder gapPullMaxRetries(int v) {
            this.gapPullMaxRetries = ConfigValidation.positive(v, "gapPullMaxRetries");
            return this;
        }

        /** 设置 Gap 拉取重试间隔（毫秒），必须为正数。 */
        public Builder gapPullRetryIntervalMs(long v) {
            this.gapPullRetryIntervalMs = ConfigValidation.positive(v, "gapPullRetryIntervalMs");
            return this;
        }

        /** 设置 Gap 回放最大轮次，必须为正数。 */
        public Builder gapReplayMaxRounds(int v) {
            this.gapReplayMaxRounds = ConfigValidation.positive(v, "gapReplayMaxRounds");
            return this;
        }

        /** 构建不可变同步配置。 */
        public SyncConfig build() {
            return new SyncConfig(this);
        }
    }
}
