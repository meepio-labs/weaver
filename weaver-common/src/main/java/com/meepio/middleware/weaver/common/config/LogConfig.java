package com.meepio.middleware.weaver.common.config;

/**
 * 变更日志预算与保留配置分段（不可变值对象）：时间窗口、单服务字节/条数上限与节点级总预算。
 *
 * <p>日志截断按时间窗口与单服务双阈值触发；节点级预算用于约束整节点 AP 日志内存占用。</p>
 *
 * <p>线程安全：不可变值对象。</p>
 *
 * @since 0.1.0
 */
public final class LogConfig {
    /** 变更日志时间保留窗口（毫秒）。 */
    private final long logRetentionMs;
    /** 单服务变更日志字节上限。 */
    private final long logMaxBytesPerService;
    /** 单服务变更日志条数上限。 */
    private final long logMaxEntriesPerService;
    /** 节点级变更日志总字节预算。 */
    private final long logNodeBudgetBytes;

    private LogConfig(Builder b) {
        this.logRetentionMs = b.logRetentionMs;
        this.logMaxBytesPerService = b.logMaxBytesPerService;
        this.logMaxEntriesPerService = b.logMaxEntriesPerService;
        this.logNodeBudgetBytes = b.logNodeBudgetBytes;
    }

    /** @return 新的构造器（默认值取中心冻结基线） */
    public static Builder builder() {
        return new Builder();
    }

    /** @return 日志时间保留窗口（毫秒） */
    public long logRetentionMs() {
        return logRetentionMs;
    }

    /** @return 单服务日志字节上限 */
    public long logMaxBytesPerService() {
        return logMaxBytesPerService;
    }

    /** @return 单服务日志条数上限 */
    public long logMaxEntriesPerService() {
        return logMaxEntriesPerService;
    }

    /** @return 节点级日志总字节预算 */
    public long logNodeBudgetBytes() {
        return logNodeBudgetBytes;
    }

    /** {@link LogConfig} 的可变构造器；所有预算与窗口必须为正数。 */
    public static final class Builder {
        /** 默认日志时间窗口 5min。 */
        private long logRetentionMs = RegistryConfig.DEFAULT_LOG_RETENTION_MS;
        /** 默认单服务日志字节上限 256MB。 */
        private long logMaxBytesPerService = RegistryConfig.DEFAULT_LOG_MAX_BYTES_PER_SERVICE;
        /** 默认单服务日志条数上限 50w。 */
        private long logMaxEntriesPerService = RegistryConfig.DEFAULT_LOG_MAX_ENTRIES_PER_SERVICE;
        /** 默认节点日志总预算 4GB。 */
        private long logNodeBudgetBytes = RegistryConfig.DEFAULT_LOG_NODE_BUDGET_BYTES;

        private Builder() {
        }

        /** 设置日志时间保留窗口（毫秒），必须为正数。 */
        public Builder logRetentionMs(long v) {
            this.logRetentionMs = ConfigValidation.positive(v, "logRetentionMs");
            return this;
        }

        /** 设置单服务日志字节上限，必须为正数。 */
        public Builder logMaxBytesPerService(long v) {
            this.logMaxBytesPerService = ConfigValidation.positive(v, "logMaxBytesPerService");
            return this;
        }

        /** 设置单服务日志条数上限，必须为正数。 */
        public Builder logMaxEntriesPerService(long v) {
            this.logMaxEntriesPerService = ConfigValidation.positive(v, "logMaxEntriesPerService");
            return this;
        }

        /** 设置节点级日志总字节预算，必须为正数。 */
        public Builder logNodeBudgetBytes(long v) {
            this.logNodeBudgetBytes = ConfigValidation.positive(v, "logNodeBudgetBytes");
            return this;
        }

        /** 构建不可变日志配置。 */
        public LogConfig build() {
            return new LogConfig(this);
        }
    }
}
