package com.meepio.middleware.weaver.common.config;

/**
 * 客户端推送配置分段（不可变值对象）：合并窗口、分发周期、单连接队列上限与 MASS_CHURN 滞回参数。
 *
 * <p>{@code disableDeltaPush} 默认 {@code true}：完整快照是强制安全基线，DELTA 只是可灰度的带宽优化。</p>
 *
 * <p>线程安全：不可变值对象。</p>
 *
 * @since 0.1.0
 */
public final class PushConfig {
    /** 推送合并窗口（毫秒）。 */
    private final long pushCoalesceWindowMs;
    /** 推送合并窗口扫描周期（毫秒）。 */
    private final long pushFlushIntervalMs;
    /** 单连接推送队列最大帧数。 */
    private final int pushQueueMaxFrames;
    /** MASS_CHURN 判定阈值（窗口内变更实例数）。 */
    private final long churnMassThreshold;
    /** MASS_CHURN 滞回退出所需稳定时长（毫秒）。 */
    private final long churnExitStableMs;
    /** 是否禁用 DELTA 增量推送（默认 true，强制完整快照基线）。 */
    private final boolean disableDeltaPush;

    private PushConfig(Builder b) {
        this.pushCoalesceWindowMs = b.pushCoalesceWindowMs;
        this.pushFlushIntervalMs = b.pushFlushIntervalMs;
        this.pushQueueMaxFrames = b.pushQueueMaxFrames;
        this.churnMassThreshold = b.churnMassThreshold;
        this.churnExitStableMs = b.churnExitStableMs;
        this.disableDeltaPush = b.disableDeltaPush;
    }

    /** @return 新的构造器（默认值取中心冻结基线） */
    public static Builder builder() {
        return new Builder();
    }

    /** @return 推送合并窗口（毫秒） */
    public long pushCoalesceWindowMs() {
        return pushCoalesceWindowMs;
    }

    /** @return 推送合并窗口扫描周期（毫秒） */
    public long pushFlushIntervalMs() {
        return pushFlushIntervalMs;
    }

    /** @return 单连接推送队列最大帧数 */
    public int pushQueueMaxFrames() {
        return pushQueueMaxFrames;
    }

    /** @return MASS_CHURN 判定阈值 */
    public long churnMassThreshold() {
        return churnMassThreshold;
    }

    /** @return MASS_CHURN 滞回退出稳定时长（毫秒） */
    public long churnExitStableMs() {
        return churnExitStableMs;
    }

    /** @return 是否禁用 DELTA 增量推送 */
    public boolean disableDeltaPush() {
        return disableDeltaPush;
    }

    /** {@link PushConfig} 的可变构造器；时间与队列容量参数必须为正数。 */
    public static final class Builder {
        /** 默认推送合并窗口 200ms。 */
        private long pushCoalesceWindowMs = RegistryConfig.DEFAULT_PUSH_COALESCE_WINDOW_MS;
        /** 默认推送合并扫描周期 50ms。 */
        private long pushFlushIntervalMs = RegistryConfig.DEFAULT_PUSH_FLUSH_INTERVAL_MS;
        /** 默认推送队列 1024 帧。 */
        private int pushQueueMaxFrames = RegistryConfig.DEFAULT_PUSH_QUEUE_MAX_FRAMES;
        /** 默认 churn 阈值 200。 */
        private long churnMassThreshold = RegistryConfig.DEFAULT_CHURN_MASS_THRESHOLD;
        /** 默认 churn 退出稳定时长 5s。 */
        private long churnExitStableMs = RegistryConfig.DEFAULT_CHURN_EXIT_STABLE_MS;
        /** 默认禁用 DELTA，强制完整快照基线。 */
        private boolean disableDeltaPush = true;

        private Builder() {
        }

        /** 设置推送合并窗口（毫秒），必须为正数。 */
        public Builder pushCoalesceWindowMs(long v) {
            this.pushCoalesceWindowMs = ConfigValidation.positive(v, "pushCoalesceWindowMs");
            return this;
        }

        /** 设置推送合并窗口扫描周期（毫秒），必须为正数。 */
        public Builder pushFlushIntervalMs(long v) {
            this.pushFlushIntervalMs = ConfigValidation.positive(v, "pushFlushIntervalMs");
            return this;
        }

        /** 设置单连接推送队列最大帧数，必须为正数。 */
        public Builder pushQueueMaxFrames(int v) {
            this.pushQueueMaxFrames = ConfigValidation.positive(v, "pushQueueMaxFrames");
            return this;
        }

        /** 设置 MASS_CHURN 判定阈值，必须为正数。 */
        public Builder churnMassThreshold(long v) {
            this.churnMassThreshold = ConfigValidation.positive(v, "churnMassThreshold");
            return this;
        }

        /** 设置 MASS_CHURN 滞回退出稳定时长（毫秒），必须为正数。 */
        public Builder churnExitStableMs(long v) {
            this.churnExitStableMs = ConfigValidation.positive(v, "churnExitStableMs");
            return this;
        }

        /** 设置是否禁用 DELTA 增量推送（默认 true）。 */
        public Builder disableDeltaPush(boolean v) {
            this.disableDeltaPush = v;
            return this;
        }

        /** 构建不可变推送配置。 */
        public PushConfig build() {
            return new PushConfig(this);
        }
    }
}
