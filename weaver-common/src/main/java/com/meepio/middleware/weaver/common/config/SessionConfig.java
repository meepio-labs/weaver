package com.meepio.middleware.weaver.common.config;

/**
 * 会话与心跳配置分段（不可变值对象）：心跳周期、会话 TTL、断连宽限期与两类清理扫描周期。
 *
 * <p>跨字段约束在 {@link Builder#build()} 中统一校验：{@code sessionTtlMs >= disconnectGraceMs}，
 * 防止实例在断连宽限期结束前被 TTL 慢扫描提前删除，破坏 fast path / slow path 分工。</p>
 *
 * <p>线程安全：不可变值对象。</p>
 *
 * @since 0.1.0
 */
public final class SessionConfig {
    /** 心跳周期（毫秒），仅续租不产生变更。 */
    private final long heartbeatIntervalMs;
    /** 会话 TTL（毫秒），慢扫描兜底删除长时间无心跳会话。 */
    private final long sessionTtlMs;
    /** 断连宽限期（毫秒），宽限期内允许断线重连恢复临时实例。 */
    private final long disconnectGraceMs;
    /** 宽限期扫描周期（毫秒）。 */
    private final long graceSweepIntervalMs;
    /** TTL 扫描周期（毫秒）。 */
    private final long ttlScanIntervalMs;

    private SessionConfig(Builder b) {
        this.heartbeatIntervalMs = b.heartbeatIntervalMs;
        this.sessionTtlMs = b.sessionTtlMs;
        this.disconnectGraceMs = b.disconnectGraceMs;
        this.graceSweepIntervalMs = b.graceSweepIntervalMs;
        this.ttlScanIntervalMs = b.ttlScanIntervalMs;
    }

    /** @return 新的构造器（默认值取中心冻结基线） */
    public static Builder builder() {
        return new Builder();
    }

    /** @return 心跳周期（毫秒） */
    public long heartbeatIntervalMs() {
        return heartbeatIntervalMs;
    }

    /** @return 会话 TTL（毫秒） */
    public long sessionTtlMs() {
        return sessionTtlMs;
    }

    /** @return 断连宽限期（毫秒） */
    public long disconnectGraceMs() {
        return disconnectGraceMs;
    }

    /** @return 宽限期扫描周期（毫秒） */
    public long graceSweepIntervalMs() {
        return graceSweepIntervalMs;
    }

    /** @return TTL 扫描周期（毫秒） */
    public long ttlScanIntervalMs() {
        return ttlScanIntervalMs;
    }

    /** {@link SessionConfig} 的可变构造器；所有时间参数必须为正数。 */
    public static final class Builder {
        /** 默认心跳周期 5s。 */
        private long heartbeatIntervalMs = RegistryConfig.DEFAULT_HEARTBEAT_INTERVAL_MS;
        /** 默认会话 TTL 15s。 */
        private long sessionTtlMs = RegistryConfig.DEFAULT_SESSION_TTL_MS;
        /** 默认断连宽限期 3s。 */
        private long disconnectGraceMs = RegistryConfig.DEFAULT_DISCONNECT_GRACE_MS;
        /** 默认宽限期扫描周期 1s。 */
        private long graceSweepIntervalMs = RegistryConfig.DEFAULT_GRACE_SWEEP_INTERVAL_MS;
        /** 默认 TTL 扫描周期 15s。 */
        private long ttlScanIntervalMs = RegistryConfig.DEFAULT_TTL_SCAN_INTERVAL_MS;

        private Builder() {
        }

        /** 设置心跳周期（毫秒），必须为正数。 */
        public Builder heartbeatIntervalMs(long v) {
            this.heartbeatIntervalMs = ConfigValidation.positive(v, "heartbeatIntervalMs");
            return this;
        }

        /** 设置会话 TTL（毫秒），必须为正数且不小于断连宽限期。 */
        public Builder sessionTtlMs(long v) {
            this.sessionTtlMs = ConfigValidation.positive(v, "sessionTtlMs");
            return this;
        }

        /** 设置断连宽限期（毫秒），必须为正数且不大于会话 TTL。 */
        public Builder disconnectGraceMs(long v) {
            this.disconnectGraceMs = ConfigValidation.positive(v, "disconnectGraceMs");
            return this;
        }

        /** 设置宽限期扫描周期（毫秒），必须为正数。 */
        public Builder graceSweepIntervalMs(long v) {
            this.graceSweepIntervalMs = ConfigValidation.positive(v, "graceSweepIntervalMs");
            return this;
        }

        /** 设置 TTL 扫描周期（毫秒），必须为正数。 */
        public Builder ttlScanIntervalMs(long v) {
            this.ttlScanIntervalMs = ConfigValidation.positive(v, "ttlScanIntervalMs");
            return this;
        }

        /**
         * 构建不可变会话配置并校验跨字段约束。
         *
         * @return 会话配置
         * @throws IllegalArgumentException TTL 小于断连宽限期时
         */
        public SessionConfig build() {
            if (sessionTtlMs < disconnectGraceMs) {
                throw new IllegalArgumentException("sessionTtlMs must be >= disconnectGraceMs");
            }
            return new SessionConfig(this);
        }
    }
}
