package com.meepio.middleware.weaver.common.config;

/**
 * 主动健康探测全局配置分段（不可变值对象）：总开关与默认间隔/超时/阈值/并发/退避/抖动。
 *
 * <p>本分段只承载节点级全局默认值；CP 服务级探测策略由 CP 状态机中的 {@code ServiceProbePolicy} 表达，
 * 运行时按服务覆盖本分段参数。</p>
 *
 * <p>跨字段约束在 {@link Builder#build()} 中校验：退避上限必须不小于基础探测间隔。</p>
 *
 * <p>线程安全：不可变值对象。</p>
 *
 * @since 0.1.0
 */
public final class ProbeConfig {
    /** 是否启用主动健康探测调度。 */
    private final boolean probeEnabled;
    /** 探测基础间隔（毫秒）。 */
    private final long probeIntervalMs;
    /** 单次探测超时（毫秒）。 */
    private final long probeTimeoutMs;
    /** 连续失败判定阈值。 */
    private final int probeFailureThreshold;
    /** 连续成功判定阈值。 */
    private final int probeSuccessThreshold;
    /** 单节点最大并发探测数。 */
    private final int probeConcurrency;
    /** 探测调度扫描周期（毫秒）。 */
    private final long probeScanIntervalMs;
    /** 探测失败指数退避上限（毫秒）。 */
    private final long probeBackoffMaxMs;
    /** 探测间隔抖动百分比（0..100）。 */
    private final int probeJitterPercent;

    private ProbeConfig(Builder b) {
        this.probeEnabled = b.probeEnabled;
        this.probeIntervalMs = b.probeIntervalMs;
        this.probeTimeoutMs = b.probeTimeoutMs;
        this.probeFailureThreshold = b.probeFailureThreshold;
        this.probeSuccessThreshold = b.probeSuccessThreshold;
        this.probeConcurrency = b.probeConcurrency;
        this.probeScanIntervalMs = b.probeScanIntervalMs;
        this.probeBackoffMaxMs = b.probeBackoffMaxMs;
        this.probeJitterPercent = b.probeJitterPercent;
    }

    /** @return 新的构造器（默认值取中心冻结基线） */
    public static Builder builder() {
        return new Builder();
    }

    /** @return 是否启用主动健康探测调度 */
    public boolean probeEnabled() {
        return probeEnabled;
    }

    /** @return 探测基础间隔（毫秒） */
    public long probeIntervalMs() {
        return probeIntervalMs;
    }

    /** @return 单次探测超时（毫秒） */
    public long probeTimeoutMs() {
        return probeTimeoutMs;
    }

    /** @return 连续失败判定阈值 */
    public int probeFailureThreshold() {
        return probeFailureThreshold;
    }

    /** @return 连续成功判定阈值 */
    public int probeSuccessThreshold() {
        return probeSuccessThreshold;
    }

    /** @return 单节点最大并发探测数 */
    public int probeConcurrency() {
        return probeConcurrency;
    }

    /** @return 探测调度扫描周期（毫秒） */
    public long probeScanIntervalMs() {
        return probeScanIntervalMs;
    }

    /** @return 探测失败指数退避上限（毫秒） */
    public long probeBackoffMaxMs() {
        return probeBackoffMaxMs;
    }

    /** @return 探测间隔抖动百分比（0..100） */
    public int probeJitterPercent() {
        return probeJitterPercent;
    }

    /** {@link ProbeConfig} 的可变构造器；时间/阈值/并发必须为正数，抖动取值 0..100。 */
    public static final class Builder {
        /** 默认主动健康探测关闭。 */
        private boolean probeEnabled = RegistryConfig.DEFAULT_PROBE_ENABLED;
        /** 默认探测基础间隔 5s。 */
        private long probeIntervalMs = RegistryConfig.DEFAULT_PROBE_INTERVAL_MS;
        /** 默认探测超时 1s。 */
        private long probeTimeoutMs = RegistryConfig.DEFAULT_PROBE_TIMEOUT_MS;
        /** 默认失败阈值 3 次。 */
        private int probeFailureThreshold = RegistryConfig.DEFAULT_PROBE_FAILURE_THRESHOLD;
        /** 默认成功阈值 2 次。 */
        private int probeSuccessThreshold = RegistryConfig.DEFAULT_PROBE_SUCCESS_THRESHOLD;
        /** 默认并发探测数 8。 */
        private int probeConcurrency = RegistryConfig.DEFAULT_PROBE_CONCURRENCY;
        /** 默认探测扫描周期 1s。 */
        private long probeScanIntervalMs = RegistryConfig.DEFAULT_PROBE_SCAN_INTERVAL_MS;
        /** 默认退避上限 30s。 */
        private long probeBackoffMaxMs = RegistryConfig.DEFAULT_PROBE_BACKOFF_MAX_MS;
        /** 默认抖动百分比 10。 */
        private int probeJitterPercent = RegistryConfig.DEFAULT_PROBE_JITTER_PERCENT;

        private Builder() {
        }

        /** 设置是否启用主动健康探测调度（默认 false）。 */
        public Builder probeEnabled(boolean v) {
            this.probeEnabled = v;
            return this;
        }

        /** 设置探测基础间隔（毫秒），必须为正数。 */
        public Builder probeIntervalMs(long v) {
            this.probeIntervalMs = ConfigValidation.positive(v, "probeIntervalMs");
            return this;
        }

        /** 设置单次探测超时（毫秒），必须为正数。 */
        public Builder probeTimeoutMs(long v) {
            this.probeTimeoutMs = ConfigValidation.positive(v, "probeTimeoutMs");
            return this;
        }

        /** 设置连续失败阈值，必须为正数。 */
        public Builder probeFailureThreshold(int v) {
            this.probeFailureThreshold = ConfigValidation.positive(v, "probeFailureThreshold");
            return this;
        }

        /** 设置连续成功阈值，必须为正数。 */
        public Builder probeSuccessThreshold(int v) {
            this.probeSuccessThreshold = ConfigValidation.positive(v, "probeSuccessThreshold");
            return this;
        }

        /** 设置单节点最大并发探测数，必须为正数。 */
        public Builder probeConcurrency(int v) {
            this.probeConcurrency = ConfigValidation.positive(v, "probeConcurrency");
            return this;
        }

        /** 设置探测调度扫描周期（毫秒），必须为正数。 */
        public Builder probeScanIntervalMs(long v) {
            this.probeScanIntervalMs = ConfigValidation.positive(v, "probeScanIntervalMs");
            return this;
        }

        /** 设置探测失败指数退避上限（毫秒），必须为正数。 */
        public Builder probeBackoffMaxMs(long v) {
            this.probeBackoffMaxMs = ConfigValidation.positive(v, "probeBackoffMaxMs");
            return this;
        }

        /** 设置探测间隔抖动百分比（0..100）。 */
        public Builder probeJitterPercent(int v) {
            if (v < 0 || v > 100) {
                throw new IllegalArgumentException("probeJitterPercent must be between 0 and 100: " + v);
            }
            this.probeJitterPercent = v;
            return this;
        }

        /**
         * 构建不可变探测配置并校验跨字段约束。
         *
         * @return 探测配置
         * @throws IllegalArgumentException 退避上限小于基础间隔时
         */
        public ProbeConfig build() {
            if (probeBackoffMaxMs < probeIntervalMs) {
                throw new IllegalArgumentException("probeBackoffMaxMs must be >= probeIntervalMs");
            }
            return new ProbeConfig(this);
        }
    }
}
