package com.meepio.middleware.weaver.common.config;

/**
 * 注册中心集中配置入口（不可变组合根），所有可调参数必须在此声明，生产代码禁止散落魔法数字。
 *
 * <p>配置按职责拆分为独立不可变分段：{@link SessionConfig}、{@link LogConfig}、{@link SyncConfig}、
 * {@link PushConfig}、{@link ProtocolConfig}、{@link MembershipConfig}、{@link CpConfig}、{@link ProbeConfig}；
 * 本类保留原有扁平 Builder / getter 入口以保持兼容，内部委派给各分段对象完成字段存储与参数校验。</p>
 *
 * <p>默认值对齐设计基线 §18 附录默认参数表。<code>disableDeltaPush</code> 默认 {@code true}：
 * 完整快照是强制安全基线，DELTA 只是灰度优化。</p>
 *
 * <p>线程安全：纯不可变值对象，构造后所有字段只读，可跨线程共享。</p>
 */
public final class RegistryConfig {
    /** 客户端心跳周期默认值 5s（TTL/3）；心跳仅续租，不产生 seq 与推送。 */
    public static final long DEFAULT_HEARTBEAT_INTERVAL_MS = 5_000L;
    /** 会话 TTL 默认值 15s；由慢扫描兜底删除长时间无心跳的会话。 */
    public static final long DEFAULT_SESSION_TTL_MS = 15_000L;
    /** 断连宽限期默认值 3s（fast path）；流断开后等待重连恢复，超时才删除临时实例。 */
    public static final long DEFAULT_DISCONNECT_GRACE_MS = 3_000L;
    /** 宽限期扫描周期默认值 1s；服务端定时调用 expireDisconnectGrace，保证宽限期到期后较快清理。 */
    public static final long DEFAULT_GRACE_SWEEP_INTERVAL_MS = 1_000L;
    /** TTL 扫描周期默认值 15s（slow path）。 */
    public static final long DEFAULT_TTL_SCAN_INTERVAL_MS = 15_000L;
    /** 变更日志时间保留窗口默认值 5min；先到先截断。 */
    public static final long DEFAULT_LOG_RETENTION_MS = 300_000L;
    /** 单服务变更日志字节上限默认值 256MB（主阈值）。 */
    public static final long DEFAULT_LOG_MAX_BYTES_PER_SERVICE = 256L * 1024L * 1024L;
    /** 单服务变更日志条数上限默认值 50w 条（辅助阈值）。 */
    public static final long DEFAULT_LOG_MAX_ENTRIES_PER_SERVICE = 500_000L;
    /** 节点级变更日志总字节预算默认值 4GB（不超过节点 AP 内存预算 30%）。 */
    public static final long DEFAULT_LOG_NODE_BUDGET_BYTES = 4L * 1024L * 1024L * 1024L;
    /** Gap 补齐缓冲队列默认上限 1000 条；溢出则放弃增量直接拉取快照。 */
    public static final int DEFAULT_GAP_BUFFER_MAX_EVENTS = 1_000;
    /** 摘要校验周期默认值 30s（按服务粒度，兜底发现静默丢失）。 */
    public static final long DEFAULT_DIGEST_INTERVAL_MS = 30_000L;
    /** 推送合并窗口默认值 200ms；窗口内同服务多次变更合并为一次快照推送。 */
    public static final long DEFAULT_PUSH_COALESCE_WINDOW_MS = 200L;
    /** 推送合并窗口扫描周期默认值 50ms；到期条目从合并窗口取出并装配快照分发。 */
    public static final long DEFAULT_PUSH_FLUSH_INTERVAL_MS = 50L;
    /** 单连接推送队列最大帧数默认值 1024；溢出时标记 needSnapshot 并丢弃批次。 */
    public static final int DEFAULT_PUSH_QUEUE_MAX_FRAMES = 1_024;
    /** MASS_CHURN 判定阈值默认值 200（窗口内变更实例数超过该值进入大规模变更模式）。 */
    public static final long DEFAULT_CHURN_MASS_THRESHOLD = 200L;
    /** MASS_CHURN 滞回退出所需的稳定时长默认值 5s。 */
    public static final long DEFAULT_CHURN_EXIT_STABLE_MS = 5_000L;
    /** 协议版本默认值 1；随请求/握手帧携带，用于滚动升级版本协商。 */
    public static final int DEFAULT_PROTOCOL_VERSION = 1;
    /** 单帧注册批次上限默认值 1000；超过时服务端拒绝整帧，客户端需拆帧流水线发送。 */
    public static final int DEFAULT_MAX_REGISTER_BATCH = 1_000;
    /** 单会话可绑定实例数上限默认值 10000；为接入节点本地限流，不是全局精确配额。 */
    public static final int DEFAULT_MAX_INSTANCES_PER_SESSION = 10_000;
    /** 客户端快照分片大小默认值 256KB（设计建议 256KB~512KB），配合 checksum 流式发送。 */
    public static final int DEFAULT_SNAPSHOT_CHUNK_BYTES = 256 * 1024;
    /** 集群同步单批最大事件条数默认 1000；批量编码/批量应用以降低发版风暴压力。 */
    public static final int DEFAULT_CLUSTER_SYNC_BATCH_MAX_EVENTS = 1_000;
    /** 单 peer 单服务待发送同步批次队列容量默认 64；队列满丢弃当前批次并标记待补拉，绝不阻塞本地写。 */
    public static final int DEFAULT_CLUSTER_SYNC_PEER_QUEUE_CAPACITY = 64;
    /** Gap 拉取最大重试次数默认 3 次；无进度则升级内部快照。 */
    public static final int DEFAULT_GAP_PULL_MAX_RETRIES = 3;
    /** Gap 拉取重试间隔默认 500ms。 */
    public static final long DEFAULT_GAP_PULL_RETRY_INTERVAL_MS = 500L;
    /** Gap 缓冲回放最大轮次默认 8 轮。 */
    public static final int DEFAULT_GAP_REPLAY_MAX_ROUNDS = 8;
    /** SWIM Gossip 周期默认 1s。 */
    public static final long DEFAULT_SWIM_GOSSIP_INTERVAL_MS = 1_000L;
    /** SWIM 直接探测超时默认 500ms。 */
    public static final long DEFAULT_SWIM_PROBE_TIMEOUT_MS = 500L;
    /** SWIM 间接探测节点数 K 默认 2。 */
    public static final int DEFAULT_SWIM_INDIRECT_K = 2;
    /** SWIM SUSPECT 持续超时默认 3s（SUSPECT 不驱逐，超时后转 DEAD）。 */
    public static final long DEFAULT_SWIM_SUSPECT_TIMEOUT_MS = 3_000L;
    /** SWIM DEAD 谣言传播保留窗口默认 6s。 */
    public static final long DEFAULT_SWIM_DEAD_GOSSIP_WINDOW_MS = 6_000L;
    /** SWIM Gossip fanout 默认 3。 */
    public static final int DEFAULT_SWIM_FANOUT = 3;
    /** DEAD 源驱逐宽限期默认 3s；宽限期内收到更高 incarnation 反驳可取消驱逐。 */
    public static final long DEFAULT_SOURCE_EVICTION_GRACE_MS = 3_000L;
    /** CP 幂等表保留窗口默认 8min。 */
    public static final long DEFAULT_CP_IDEMPOTENCY_RETENTION_MS = 480_000L;
    /** CP 幂等表条目上限默认 10w。 */
    public static final int DEFAULT_CP_IDEMPOTENCY_MAX_ENTRIES = 100_000;
    /** 单条幂等响应体上限默认 64KB（防止 Raft 快照膨胀）。 */
    public static final int DEFAULT_CP_IDEMPOTENCY_MAX_RESPONSE_BYTES = 64 * 1024;
    /** LeaseRead 默认关闭，强一致读默认走 ReadIndex。 */
    public static final boolean DEFAULT_CP_LEASE_READ_ENABLED = false;
    /** CP ReadIndex 读超时默认 5s。 */
    public static final long DEFAULT_CP_READ_INDEX_TIMEOUT_MS = 5_000L;
    /** 主动健康探测默认关闭。 */
    public static final boolean DEFAULT_PROBE_ENABLED = false;
    /** 探测基础间隔默认 5s。 */
    public static final long DEFAULT_PROBE_INTERVAL_MS = 5_000L;
    /** 单次探测超时默认 1s。 */
    public static final long DEFAULT_PROBE_TIMEOUT_MS = 1_000L;
    /** 连续失败判定阈值默认 3 次。 */
    public static final int DEFAULT_PROBE_FAILURE_THRESHOLD = 3;
    /** 连续成功判定阈值默认 2 次。 */
    public static final int DEFAULT_PROBE_SUCCESS_THRESHOLD = 2;
    /** 单节点最大并发探测数默认 8。 */
    public static final int DEFAULT_PROBE_CONCURRENCY = 8;
    /** 探测调度扫描周期默认 1s。 */
    public static final long DEFAULT_PROBE_SCAN_INTERVAL_MS = 1_000L;
    /** 探测失败指数退避上限默认 30s。 */
    public static final long DEFAULT_PROBE_BACKOFF_MAX_MS = 30_000L;
    /** 探测间隔抖动百分比默认 10%；取值 0..100，0 表示关闭抖动。 */
    public static final int DEFAULT_PROBE_JITTER_PERCENT = 10;

    /** 会话与心跳配置分段。 */
    private final SessionConfig session;
    /** 变更日志预算与保留配置分段。 */
    private final LogConfig log;
    /** 集群同步配置分段。 */
    private final SyncConfig sync;
    /** 客户端推送配置分段。 */
    private final PushConfig push;
    /** 协议接入配置分段。 */
    private final ProtocolConfig protocol;
    /** SWIM 成员配置分段。 */
    private final MembershipConfig membership;
    /** CP 控制面配置分段。 */
    private final CpConfig cp;
    /** 主动健康探测全局配置分段。 */
    private final ProbeConfig probe;

    private RegistryConfig(Builder b) {
        // 各分段 Builder 在 build() 内完成参数与跨字段校验，构造阶段只聚合不可变分段对象。
        this.session = b.session.build();
        this.log = b.log.build();
        this.sync = b.sync.build();
        this.push = b.push.build();
        this.protocol = b.protocol.build();
        this.membership = b.membership.build();
        this.cp = b.cp.build();
        this.probe = b.probe.build();
    }

    /** @return 新的 Builder，默认值取自 §18 默认参数表 */
    public static Builder builder() {
        return new Builder();
    }

    /** @return 全部使用默认值的不可变配置 */
    public static RegistryConfig defaults() {
        return builder().build();
    }

    /**
     * 复制当前配置为构造器，供配置中心/配置文件覆盖部分字段时使用。
     *
     * @return 已复制全部字段的 Builder
     */
    public Builder toBuilder() {
        return builder()
                .heartbeatIntervalMs(session.heartbeatIntervalMs())
                .sessionTtlMs(session.sessionTtlMs())
                .disconnectGraceMs(session.disconnectGraceMs())
                .graceSweepIntervalMs(session.graceSweepIntervalMs())
                .ttlScanIntervalMs(session.ttlScanIntervalMs())
                .logRetentionMs(log.logRetentionMs())
                .logMaxBytesPerService(log.logMaxBytesPerService())
                .logMaxEntriesPerService(log.logMaxEntriesPerService())
                .logNodeBudgetBytes(log.logNodeBudgetBytes())
                .gapBufferMaxEvents(sync.gapBufferMaxEvents())
                .digestIntervalMs(sync.digestIntervalMs())
                .pushCoalesceWindowMs(push.pushCoalesceWindowMs())
                .pushFlushIntervalMs(push.pushFlushIntervalMs())
                .pushQueueMaxFrames(push.pushQueueMaxFrames())
                .churnMassThreshold(push.churnMassThreshold())
                .churnExitStableMs(push.churnExitStableMs())
                .disableDeltaPush(push.disableDeltaPush())
                .protocolVersion(protocol.protocolVersion())
                .maxRegisterBatch(protocol.maxRegisterBatch())
                .maxInstancesPerSession(protocol.maxInstancesPerSession())
                .snapshotChunkBytes(protocol.snapshotChunkBytes())
                .clusterSyncBatchMaxEvents(sync.clusterSyncBatchMaxEvents())
                .clusterSyncPeerQueueCapacity(sync.clusterSyncPeerQueueCapacity())
                .gapPullMaxRetries(sync.gapPullMaxRetries())
                .gapPullRetryIntervalMs(sync.gapPullRetryIntervalMs())
                .gapReplayMaxRounds(sync.gapReplayMaxRounds())
                .swimGossipIntervalMs(membership.swimGossipIntervalMs())
                .swimProbeTimeoutMs(membership.swimProbeTimeoutMs())
                .swimIndirectK(membership.swimIndirectK())
                .swimSuspectTimeoutMs(membership.swimSuspectTimeoutMs())
                .swimDeadGossipWindowMs(membership.swimDeadGossipWindowMs())
                .swimFanout(membership.swimFanout())
                .sourceEvictionGraceMs(membership.sourceEvictionGraceMs())
                .cpIdempotencyRetentionMs(cp.cpIdempotencyRetentionMs())
                .cpIdempotencyMaxEntries(cp.cpIdempotencyMaxEntries())
                .cpIdempotencyMaxResponseBytes(cp.cpIdempotencyMaxResponseBytes())
                .cpLeaseReadEnabled(cp.cpLeaseReadEnabled())
                .cpReadIndexTimeoutMs(cp.cpReadIndexTimeoutMs())
                .probeEnabled(probe.probeEnabled())
                .probeIntervalMs(probe.probeIntervalMs())
                .probeTimeoutMs(probe.probeTimeoutMs())
                .probeFailureThreshold(probe.probeFailureThreshold())
                .probeSuccessThreshold(probe.probeSuccessThreshold())
                .probeConcurrency(probe.probeConcurrency())
                .probeScanIntervalMs(probe.probeScanIntervalMs())
                .probeBackoffMaxMs(probe.probeBackoffMaxMs())
                .probeJitterPercent(probe.probeJitterPercent());
    }

    // ------------------------------------------------------------------
    // 分段对象访问器：新代码可直接按配置域读取不可变分段
    // ------------------------------------------------------------------

    /** @return 会话与心跳配置分段 */
    public SessionConfig sessionConfig() {
        return session;
    }

    /** @return 变更日志预算与保留配置分段 */
    public LogConfig logConfig() {
        return log;
    }

    /** @return 集群同步配置分段 */
    public SyncConfig syncConfig() {
        return sync;
    }

    /** @return 客户端推送配置分段 */
    public PushConfig pushConfig() {
        return push;
    }

    /** @return 协议接入配置分段 */
    public ProtocolConfig protocolConfig() {
        return protocol;
    }

    /** @return SWIM 成员配置分段 */
    public MembershipConfig membershipConfig() {
        return membership;
    }

    /** @return CP 控制面配置分段 */
    public CpConfig cpConfig() {
        return cp;
    }

    /** @return 主动健康探测全局配置分段 */
    public ProbeConfig probeConfig() {
        return probe;
    }

    // ------------------------------------------------------------------
    // 兼容扁平 getter：保持既有调用方 API 稳定，内部委派到分段对象
    // ------------------------------------------------------------------

    /** @return 心跳周期（毫秒） */
    public long heartbeatIntervalMs() {
        return session.heartbeatIntervalMs();
    }

    /** @return 会话 TTL（毫秒） */
    public long sessionTtlMs() {
        return session.sessionTtlMs();
    }

    /** @return 断连宽限期（毫秒） */
    public long disconnectGraceMs() {
        return session.disconnectGraceMs();
    }

    /** @return 宽限期扫描周期（毫秒） */
    public long graceSweepIntervalMs() {
        return session.graceSweepIntervalMs();
    }

    /** @return TTL 扫描周期（毫秒） */
    public long ttlScanIntervalMs() {
        return session.ttlScanIntervalMs();
    }

    /** @return 变更日志时间保留窗口（毫秒） */
    public long logRetentionMs() {
        return log.logRetentionMs();
    }

    /** @return 单服务变更日志字节上限 */
    public long logMaxBytesPerService() {
        return log.logMaxBytesPerService();
    }

    /** @return 单服务变更日志条数上限 */
    public long logMaxEntriesPerService() {
        return log.logMaxEntriesPerService();
    }

    /** @return 节点级日志总字节预算 */
    public long logNodeBudgetBytes() {
        return log.logNodeBudgetBytes();
    }

    /** @return Gap 缓冲最大条数 */
    public int gapBufferMaxEvents() {
        return sync.gapBufferMaxEvents();
    }

    /** @return 摘要校验周期（毫秒） */
    public long digestIntervalMs() {
        return sync.digestIntervalMs();
    }

    /** @return 推送合并窗口（毫秒） */
    public long pushCoalesceWindowMs() {
        return push.pushCoalesceWindowMs();
    }

    /** @return 推送合并窗口扫描周期（毫秒） */
    public long pushFlushIntervalMs() {
        return push.pushFlushIntervalMs();
    }

    /** @return 推送队列最大帧数 */
    public int pushQueueMaxFrames() {
        return push.pushQueueMaxFrames();
    }

    /** @return MASS_CHURN 判定阈值 */
    public long churnMassThreshold() {
        return push.churnMassThreshold();
    }

    /** @return MASS_CHURN 退出稳定时长（毫秒） */
    public long churnExitStableMs() {
        return push.churnExitStableMs();
    }

    /**
     * 是否禁用 DELTA 推送。
     *
     * <p>完整快照是强制安全基线，DELTA 仅作为可选带宽优化；默认禁用，
     * M2 起按服务/客户端灰度开启，线上异常可一键切回纯快照模式。</p>
     *
     * @return true 表示仅使用完整快照推送
     */
    public boolean disableDeltaPush() {
        return push.disableDeltaPush();
    }

    /** @return 协议版本号 */
    public int protocolVersion() {
        return protocol.protocolVersion();
    }

    /** @return 单帧注册批次上限 */
    public int maxRegisterBatch() {
        return protocol.maxRegisterBatch();
    }

    /** @return 单会话实例数上限（接入节点本地限流） */
    public int maxInstancesPerSession() {
        return protocol.maxInstancesPerSession();
    }

    /** @return 客户端快照分片大小（字节） */
    public int snapshotChunkBytes() {
        return protocol.snapshotChunkBytes();
    }

    /** @return 集群同步单批最大事件条数 */
    public int clusterSyncBatchMaxEvents() {
        return sync.clusterSyncBatchMaxEvents();
    }

    /** @return 单 peer 单服务待发送同步批次队列容量 */
    public int clusterSyncPeerQueueCapacity() {
        return sync.clusterSyncPeerQueueCapacity();
    }

    /** @return Gap 拉取最大重试次数 */
    public int gapPullMaxRetries() {
        return sync.gapPullMaxRetries();
    }

    /** @return Gap 拉取重试间隔（毫秒） */
    public long gapPullRetryIntervalMs() {
        return sync.gapPullRetryIntervalMs();
    }

    /** @return Gap 缓冲回放最大轮次 */
    public int gapReplayMaxRounds() {
        return sync.gapReplayMaxRounds();
    }

    /** @return SWIM Gossip 周期（毫秒） */
    public long swimGossipIntervalMs() {
        return membership.swimGossipIntervalMs();
    }

    /** @return SWIM 直接探测超时（毫秒） */
    public long swimProbeTimeoutMs() {
        return membership.swimProbeTimeoutMs();
    }

    /** @return SWIM 间接探测 K */
    public int swimIndirectK() {
        return membership.swimIndirectK();
    }

    /** @return SWIM SUSPECT 超时（毫秒） */
    public long swimSuspectTimeoutMs() {
        return membership.swimSuspectTimeoutMs();
    }

    /** @return SWIM DEAD 谣言传播保留窗口（毫秒） */
    public long swimDeadGossipWindowMs() {
        return membership.swimDeadGossipWindowMs();
    }

    /** @return SWIM 每周期 fanout */
    public int swimFanout() {
        return membership.swimFanout();
    }

    /** @return 源下线宽限期（毫秒） */
    public long sourceEvictionGraceMs() {
        return membership.sourceEvictionGraceMs();
    }

    /** @return CP 幂等表时间保留窗口（毫秒） */
    public long cpIdempotencyRetentionMs() {
        return cp.cpIdempotencyRetentionMs();
    }

    /** @return CP 幂等表条目数量上限 */
    public int cpIdempotencyMaxEntries() {
        return cp.cpIdempotencyMaxEntries();
    }

    /** @return 单条幂等响应体字节上限 */
    public int cpIdempotencyMaxResponseBytes() {
        return cp.cpIdempotencyMaxResponseBytes();
    }

    /** @return LeaseRead 可选开关是否开启 */
    public boolean cpLeaseReadEnabled() {
        return cp.cpLeaseReadEnabled();
    }

    /** @return CP ReadIndex 读超时（毫秒） */
    public long cpReadIndexTimeoutMs() {
        return cp.cpReadIndexTimeoutMs();
    }

    /** @return 是否启用主动健康探测调度 */
    public boolean probeEnabled() {
        return probe.probeEnabled();
    }

    /** @return 健康探测基础间隔（毫秒） */
    public long probeIntervalMs() {
        return probe.probeIntervalMs();
    }

    /** @return 单次健康探测超时（毫秒） */
    public long probeTimeoutMs() {
        return probe.probeTimeoutMs();
    }

    /** @return 连续失败判定阈值 */
    public int probeFailureThreshold() {
        return probe.probeFailureThreshold();
    }

    /** @return 连续成功判定阈值 */
    public int probeSuccessThreshold() {
        return probe.probeSuccessThreshold();
    }

    /** @return 单节点最大并发探测数 */
    public int probeConcurrency() {
        return probe.probeConcurrency();
    }

    /** @return 探测调度扫描周期（毫秒） */
    public long probeScanIntervalMs() {
        return probe.probeScanIntervalMs();
    }

    /** @return 探测失败指数退避上限（毫秒） */
    public long probeBackoffMaxMs() {
        return probe.probeBackoffMaxMs();
    }

    /** @return 探测间隔抖动百分比（0..100） */
    public int probeJitterPercent() {
        return probe.probeJitterPercent();
    }

    /**
     * {@link RegistryConfig} 的可变构造器（兼容扁平 API）：所有 setter 校验参数后返回自身，
     * 内部写入对应配置分段的 Builder；默认值和 {@link RegistryConfig} 常量保持一致。
     */
    public static final class Builder {
        /** 会话配置分段构造器。 */
        private final SessionConfig.Builder session = SessionConfig.builder();
        /** 日志配置分段构造器。 */
        private final LogConfig.Builder log = LogConfig.builder();
        /** 同步配置分段构造器。 */
        private final SyncConfig.Builder sync = SyncConfig.builder();
        /** 推送配置分段构造器。 */
        private final PushConfig.Builder push = PushConfig.builder();
        /** 协议接入配置分段构造器。 */
        private final ProtocolConfig.Builder protocol = ProtocolConfig.builder();
        /** 成员配置分段构造器。 */
        private final MembershipConfig.Builder membership = MembershipConfig.builder();
        /** CP 配置分段构造器。 */
        private final CpConfig.Builder cp = CpConfig.builder();
        /** 探测配置分段构造器。 */
        private final ProbeConfig.Builder probe = ProbeConfig.builder();

        private Builder() {
        }

        /** 设置心跳周期（毫秒），必须为正数。 */
        public Builder heartbeatIntervalMs(long v) {
            session.heartbeatIntervalMs(v);
            return this;
        }

        /** 设置会话 TTL（毫秒），必须为正数且不小于断连宽限期。 */
        public Builder sessionTtlMs(long v) {
            session.sessionTtlMs(v);
            return this;
        }

        /** 设置断连宽限期（毫秒），必须为正数且不大于会话 TTL。 */
        public Builder disconnectGraceMs(long v) {
            session.disconnectGraceMs(v);
            return this;
        }

        /** 设置宽限期扫描周期（毫秒），必须为正数。 */
        public Builder graceSweepIntervalMs(long v) {
            session.graceSweepIntervalMs(v);
            return this;
        }

        /** 设置 TTL 扫描周期（毫秒），必须为正数。 */
        public Builder ttlScanIntervalMs(long v) {
            session.ttlScanIntervalMs(v);
            return this;
        }

        /** 设置变更日志时间保留窗口（毫秒），必须为正数。 */
        public Builder logRetentionMs(long v) {
            log.logRetentionMs(v);
            return this;
        }

        /** 设置单服务变更日志字节上限，必须为正数。 */
        public Builder logMaxBytesPerService(long v) {
            log.logMaxBytesPerService(v);
            return this;
        }

        /** 设置单服务变更日志条数上限，必须为正数。 */
        public Builder logMaxEntriesPerService(long v) {
            log.logMaxEntriesPerService(v);
            return this;
        }

        /** 设置节点级日志总字节预算，必须为正数。 */
        public Builder logNodeBudgetBytes(long v) {
            log.logNodeBudgetBytes(v);
            return this;
        }

        /** 设置 Gap 缓冲最大条数，必须为正数。 */
        public Builder gapBufferMaxEvents(int v) {
            sync.gapBufferMaxEvents(v);
            return this;
        }

        /** 设置摘要校验周期（毫秒），必须为正数。 */
        public Builder digestIntervalMs(long v) {
            sync.digestIntervalMs(v);
            return this;
        }

        /** 设置推送合并窗口（毫秒），必须为正数。 */
        public Builder pushCoalesceWindowMs(long v) {
            push.pushCoalesceWindowMs(v);
            return this;
        }

        /** 设置推送合并窗口扫描周期（毫秒），必须为正数。 */
        public Builder pushFlushIntervalMs(long v) {
            push.pushFlushIntervalMs(v);
            return this;
        }

        /** 设置单连接推送队列最大帧数，必须为正数。 */
        public Builder pushQueueMaxFrames(int v) {
            push.pushQueueMaxFrames(v);
            return this;
        }

        /** 设置 MASS_CHURN 判定阈值，必须为正数。 */
        public Builder churnMassThreshold(long v) {
            push.churnMassThreshold(v);
            return this;
        }

        /** 设置 MASS_CHURN 退出稳定时长（毫秒），必须为正数。 */
        public Builder churnExitStableMs(long v) {
            push.churnExitStableMs(v);
            return this;
        }

        /** 设置是否禁用 DELTA 推送（默认 true，线上异常可一键回到纯快照模式）。 */
        public Builder disableDeltaPush(boolean v) {
            push.disableDeltaPush(v);
            return this;
        }

        /** 设置协议版本号，必须为正数。 */
        public Builder protocolVersion(int v) {
            protocol.protocolVersion(v);
            return this;
        }

        /** 设置单帧注册批次上限，必须为正数。 */
        public Builder maxRegisterBatch(int v) {
            protocol.maxRegisterBatch(v);
            return this;
        }

        /** 设置单会话实例数上限，必须为正数。 */
        public Builder maxInstancesPerSession(int v) {
            protocol.maxInstancesPerSession(v);
            return this;
        }

        /** 设置客户端快照分片大小（字节），必须为正数。 */
        public Builder snapshotChunkBytes(int v) {
            protocol.snapshotChunkBytes(v);
            return this;
        }

        /** 设置集群同步单批最大事件条数，必须为正数。 */
        public Builder clusterSyncBatchMaxEvents(int v) {
            sync.clusterSyncBatchMaxEvents(v);
            return this;
        }

        /** 设置单 peer 单服务同步批次队列容量，必须为正数。 */
        public Builder clusterSyncPeerQueueCapacity(int v) {
            sync.clusterSyncPeerQueueCapacity(v);
            return this;
        }

        /** 设置 Gap 拉取最大重试次数，必须为正数。 */
        public Builder gapPullMaxRetries(int v) {
            sync.gapPullMaxRetries(v);
            return this;
        }

        /** 设置 Gap 拉取重试间隔（毫秒），必须为正数。 */
        public Builder gapPullRetryIntervalMs(long v) {
            sync.gapPullRetryIntervalMs(v);
            return this;
        }

        /** 设置 Gap 回放最大轮次，必须为正数。 */
        public Builder gapReplayMaxRounds(int v) {
            sync.gapReplayMaxRounds(v);
            return this;
        }

        /** 设置 SWIM Gossip 周期（毫秒），必须为正数。 */
        public Builder swimGossipIntervalMs(long v) {
            membership.swimGossipIntervalMs(v);
            return this;
        }

        /** 设置 SWIM 直接探测超时（毫秒），必须为正数。 */
        public Builder swimProbeTimeoutMs(long v) {
            membership.swimProbeTimeoutMs(v);
            return this;
        }

        /** 设置 SWIM 间接探测节点数 K，必须为正数。 */
        public Builder swimIndirectK(int v) {
            membership.swimIndirectK(v);
            return this;
        }

        /** 设置 SWIM SUSPECT 超时（毫秒），必须为正数。 */
        public Builder swimSuspectTimeoutMs(long v) {
            membership.swimSuspectTimeoutMs(v);
            return this;
        }

        /** 设置 SWIM DEAD 谣言传播保留窗口（毫秒），必须为正数。 */
        public Builder swimDeadGossipWindowMs(long v) {
            membership.swimDeadGossipWindowMs(v);
            return this;
        }

        /** 设置 SWIM 每周期 fanout，必须为正数。 */
        public Builder swimFanout(int v) {
            membership.swimFanout(v);
            return this;
        }

        /** 设置源下线宽限期（毫秒），必须为正数。 */
        public Builder sourceEvictionGraceMs(long v) {
            membership.sourceEvictionGraceMs(v);
            return this;
        }

        /** 设置 CP 幂等表时间保留窗口（毫秒），必须为正数。 */
        public Builder cpIdempotencyRetentionMs(long v) {
            cp.cpIdempotencyRetentionMs(v);
            return this;
        }

        /** 设置 CP 幂等表条目数量上限，必须为正数。 */
        public Builder cpIdempotencyMaxEntries(int v) {
            cp.cpIdempotencyMaxEntries(v);
            return this;
        }

        /** 设置单条幂等响应体字节上限，必须为正数。 */
        public Builder cpIdempotencyMaxResponseBytes(int v) {
            cp.cpIdempotencyMaxResponseBytes(v);
            return this;
        }

        /** 设置 LeaseRead 可选开关（默认 false，强一致读默认走 ReadIndex）。 */
        public Builder cpLeaseReadEnabled(boolean v) {
            cp.cpLeaseReadEnabled(v);
            return this;
        }

        /** 设置 CP ReadIndex 读超时（毫秒），必须为正数。 */
        public Builder cpReadIndexTimeoutMs(long v) {
            cp.cpReadIndexTimeoutMs(v);
            return this;
        }

        /** 设置是否启用主动健康探测调度（默认 false）。 */
        public Builder probeEnabled(boolean v) {
            probe.probeEnabled(v);
            return this;
        }

        /** 设置探测基础间隔（毫秒），必须为正数。 */
        public Builder probeIntervalMs(long v) {
            probe.probeIntervalMs(v);
            return this;
        }

        /** 设置单次探测超时（毫秒），必须为正数。 */
        public Builder probeTimeoutMs(long v) {
            probe.probeTimeoutMs(v);
            return this;
        }

        /** 设置连续失败判定阈值，必须为正数。 */
        public Builder probeFailureThreshold(int v) {
            probe.probeFailureThreshold(v);
            return this;
        }

        /** 设置连续成功判定阈值，必须为正数。 */
        public Builder probeSuccessThreshold(int v) {
            probe.probeSuccessThreshold(v);
            return this;
        }

        /** 设置单节点最大并发探测数，必须为正数。 */
        public Builder probeConcurrency(int v) {
            probe.probeConcurrency(v);
            return this;
        }

        /** 设置探测调度扫描周期（毫秒），必须为正数。 */
        public Builder probeScanIntervalMs(long v) {
            probe.probeScanIntervalMs(v);
            return this;
        }

        /** 设置探测失败指数退避上限（毫秒），必须为正数。 */
        public Builder probeBackoffMaxMs(long v) {
            probe.probeBackoffMaxMs(v);
            return this;
        }

        /** 设置探测间隔抖动百分比（0..100）。 */
        public Builder probeJitterPercent(int v) {
            probe.probeJitterPercent(v);
            return this;
        }

        /**
         * 构建不可变配置。
         *
         * <p>跨字段校验（TTL ≥ 宽限期、退避上限 ≥ 探测间隔）由各分段 {@code build()} 执行，
         * 任一分段非法都会直接抛出 {@link IllegalArgumentException}。</p>
         *
         * @return 不可变配置
         * @throws IllegalArgumentException 任一分段校验失败时
         */
        public RegistryConfig build() {
            return new RegistryConfig(this);
        }
    }
}
