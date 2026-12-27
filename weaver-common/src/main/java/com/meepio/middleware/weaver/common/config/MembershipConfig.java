package com.meepio.middleware.weaver.common.config;

/**
 * SWIM 成员管理配置分段（不可变值对象）：Gossip 周期、直接/间接探测超时、SUSPECT/DEAD 时间窗与源驱逐宽限。
 *
 * <p>SWIM 参数严格遵循设计基线：直接探测超时 500ms、间接探测 K=2、SUSPECT 3s 不驱逐、DEAD 谣言保留 6s。</p>
 *
 * <p>线程安全：不可变值对象。</p>
 *
 * @since 0.1.0
 */
public final class MembershipConfig {
    /** Gossip 周期（毫秒）。 */
    private final long swimGossipIntervalMs;
    /** 直接探测超时（毫秒）。 */
    private final long swimProbeTimeoutMs;
    /** 间接探测节点数 K。 */
    private final int swimIndirectK;
    /** SUSPECT 超时转 DEAD 时长（毫秒）。 */
    private final long swimSuspectTimeoutMs;
    /** DEAD 谣言传播保留窗口（毫秒）。 */
    private final long swimDeadGossipWindowMs;
    /** Gossip fanout。 */
    private final int swimFanout;
    /** DEAD 源驱逐宽限期（毫秒）。 */
    private final long sourceEvictionGraceMs;

    private MembershipConfig(Builder b) {
        this.swimGossipIntervalMs = b.swimGossipIntervalMs;
        this.swimProbeTimeoutMs = b.swimProbeTimeoutMs;
        this.swimIndirectK = b.swimIndirectK;
        this.swimSuspectTimeoutMs = b.swimSuspectTimeoutMs;
        this.swimDeadGossipWindowMs = b.swimDeadGossipWindowMs;
        this.swimFanout = b.swimFanout;
        this.sourceEvictionGraceMs = b.sourceEvictionGraceMs;
    }

    /** @return 新的构造器（默认值取中心冻结基线） */
    public static Builder builder() {
        return new Builder();
    }

    /** @return Gossip 周期（毫秒） */
    public long swimGossipIntervalMs() {
        return swimGossipIntervalMs;
    }

    /** @return 直接探测超时（毫秒） */
    public long swimProbeTimeoutMs() {
        return swimProbeTimeoutMs;
    }

    /** @return 间接探测节点数 K */
    public int swimIndirectK() {
        return swimIndirectK;
    }

    /** @return SUSPECT 转 DEAD 超时（毫秒） */
    public long swimSuspectTimeoutMs() {
        return swimSuspectTimeoutMs;
    }

    /** @return DEAD 谣言传播保留窗口（毫秒） */
    public long swimDeadGossipWindowMs() {
        return swimDeadGossipWindowMs;
    }

    /** @return Gossip fanout */
    public int swimFanout() {
        return swimFanout;
    }

    /** @return DEAD 源驱逐宽限期（毫秒） */
    public long sourceEvictionGraceMs() {
        return sourceEvictionGraceMs;
    }

    /** {@link MembershipConfig} 的可变构造器；所有时间/数量参数必须为正数。 */
    public static final class Builder {
        /** 默认 SWIM Gossip 周期 1s。 */
        private long swimGossipIntervalMs = RegistryConfig.DEFAULT_SWIM_GOSSIP_INTERVAL_MS;
        /** 默认 SWIM 探测超时 500ms。 */
        private long swimProbeTimeoutMs = RegistryConfig.DEFAULT_SWIM_PROBE_TIMEOUT_MS;
        /** 默认 SWIM 间接探测 K=2。 */
        private int swimIndirectK = RegistryConfig.DEFAULT_SWIM_INDIRECT_K;
        /** 默认 SWIM SUSPECT 超时 3s。 */
        private long swimSuspectTimeoutMs = RegistryConfig.DEFAULT_SWIM_SUSPECT_TIMEOUT_MS;
        /** 默认 SWIM DEAD 谣言窗口 6s。 */
        private long swimDeadGossipWindowMs = RegistryConfig.DEFAULT_SWIM_DEAD_GOSSIP_WINDOW_MS;
        /** 默认 SWIM fanout 3。 */
        private int swimFanout = RegistryConfig.DEFAULT_SWIM_FANOUT;
        /** 默认源下线宽限期 3s。 */
        private long sourceEvictionGraceMs = RegistryConfig.DEFAULT_SOURCE_EVICTION_GRACE_MS;

        private Builder() {
        }

        /** 设置 Gossip 周期（毫秒），必须为正数。 */
        public Builder swimGossipIntervalMs(long v) {
            this.swimGossipIntervalMs = ConfigValidation.positive(v, "swimGossipIntervalMs");
            return this;
        }

        /** 设置直接探测超时（毫秒），必须为正数。 */
        public Builder swimProbeTimeoutMs(long v) {
            this.swimProbeTimeoutMs = ConfigValidation.positive(v, "swimProbeTimeoutMs");
            return this;
        }

        /** 设置间接探测节点数 K，必须为正数。 */
        public Builder swimIndirectK(int v) {
            this.swimIndirectK = ConfigValidation.positive(v, "swimIndirectK");
            return this;
        }

        /** 设置 SUSPECT 转 DEAD 超时（毫秒），必须为正数。 */
        public Builder swimSuspectTimeoutMs(long v) {
            this.swimSuspectTimeoutMs = ConfigValidation.positive(v, "swimSuspectTimeoutMs");
            return this;
        }

        /** 设置 DEAD 谣言传播保留窗口（毫秒），必须为正数。 */
        public Builder swimDeadGossipWindowMs(long v) {
            this.swimDeadGossipWindowMs = ConfigValidation.positive(v, "swimDeadGossipWindowMs");
            return this;
        }

        /** 设置 Gossip fanout，必须为正数。 */
        public Builder swimFanout(int v) {
            this.swimFanout = ConfigValidation.positive(v, "swimFanout");
            return this;
        }

        /** 设置 DEAD 源驱逐宽限期（毫秒），必须为正数。 */
        public Builder sourceEvictionGraceMs(long v) {
            this.sourceEvictionGraceMs = ConfigValidation.positive(v, "sourceEvictionGraceMs");
            return this;
        }

        /** 构建不可变成员配置。 */
        public MembershipConfig build() {
            return new MembershipConfig(this);
        }
    }
}
