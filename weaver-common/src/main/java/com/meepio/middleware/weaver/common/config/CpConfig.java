package com.meepio.middleware.weaver.common.config;

/**
 * CP 控制面配置分段（不可变值对象）：幂等表窗口/条目上限/响应体上限与读一致性策略配置。
 *
 * <p>幂等表保留窗口与上限共同约束 Raft 状态机与快照体积；{@code cpLeaseReadEnabled} 控制
 * LeaseRead 开关，关闭时强一致读回退 ReadIndex。</p>
 *
 * <p>线程安全：不可变值对象。</p>
 *
 * @since 0.1.0
 */
public final class CpConfig {
    /** 幂等表保留窗口（毫秒）。 */
    private final long cpIdempotencyRetentionMs;
    /** 幂等表条目上限。 */
    private final int cpIdempotencyMaxEntries;
    /** 单条幂等响应体上限（字节）。 */
    private final int cpIdempotencyMaxResponseBytes;
    /** 是否启用 LeaseRead。 */
    private final boolean cpLeaseReadEnabled;
    /** CP ReadIndex 读超时（毫秒）。 */
    private final long cpReadIndexTimeoutMs;

    private CpConfig(Builder b) {
        this.cpIdempotencyRetentionMs = b.cpIdempotencyRetentionMs;
        this.cpIdempotencyMaxEntries = b.cpIdempotencyMaxEntries;
        this.cpIdempotencyMaxResponseBytes = b.cpIdempotencyMaxResponseBytes;
        this.cpLeaseReadEnabled = b.cpLeaseReadEnabled;
        this.cpReadIndexTimeoutMs = b.cpReadIndexTimeoutMs;
    }

    /** @return 新的构造器（默认值取中心冻结基线） */
    public static Builder builder() {
        return new Builder();
    }

    /** @return 幂等表保留窗口（毫秒） */
    public long cpIdempotencyRetentionMs() {
        return cpIdempotencyRetentionMs;
    }

    /** @return 幂等表条目上限 */
    public int cpIdempotencyMaxEntries() {
        return cpIdempotencyMaxEntries;
    }

    /** @return 单条幂等响应体上限（字节） */
    public int cpIdempotencyMaxResponseBytes() {
        return cpIdempotencyMaxResponseBytes;
    }

    /** @return 是否启用 LeaseRead */
    public boolean cpLeaseReadEnabled() {
        return cpLeaseReadEnabled;
    }

    /** @return CP ReadIndex 读超时（毫秒） */
    public long cpReadIndexTimeoutMs() {
        return cpReadIndexTimeoutMs;
    }

    /** {@link CpConfig} 的可变构造器；时间与容量参数必须为正数。 */
    public static final class Builder {
        /** 默认 CP 幂等表保留窗口 8min。 */
        private long cpIdempotencyRetentionMs = RegistryConfig.DEFAULT_CP_IDEMPOTENCY_RETENTION_MS;
        /** 默认 CP 幂等表条目上限 10w。 */
        private int cpIdempotencyMaxEntries = RegistryConfig.DEFAULT_CP_IDEMPOTENCY_MAX_ENTRIES;
        /** 默认单条幂等响应体上限 64KB。 */
        private int cpIdempotencyMaxResponseBytes = RegistryConfig.DEFAULT_CP_IDEMPOTENCY_MAX_RESPONSE_BYTES;
        /** 默认关闭 LeaseRead，强一致读走 ReadIndex。 */
        private boolean cpLeaseReadEnabled = RegistryConfig.DEFAULT_CP_LEASE_READ_ENABLED;
        /** 默认 CP ReadIndex 读超时 5s。 */
        private long cpReadIndexTimeoutMs = RegistryConfig.DEFAULT_CP_READ_INDEX_TIMEOUT_MS;

        private Builder() {
        }

        /** 设置幂等表保留窗口（毫秒），必须为正数。 */
        public Builder cpIdempotencyRetentionMs(long v) {
            this.cpIdempotencyRetentionMs = ConfigValidation.positive(v, "cpIdempotencyRetentionMs");
            return this;
        }

        /** 设置幂等表条目上限，必须为正数。 */
        public Builder cpIdempotencyMaxEntries(int v) {
            this.cpIdempotencyMaxEntries = ConfigValidation.positive(v, "cpIdempotencyMaxEntries");
            return this;
        }

        /** 设置单条幂等响应体上限（字节），必须为正数。 */
        public Builder cpIdempotencyMaxResponseBytes(int v) {
            this.cpIdempotencyMaxResponseBytes = ConfigValidation.positive(v, "cpIdempotencyMaxResponseBytes");
            return this;
        }

        /** 设置是否启用 LeaseRead（默认 false）。 */
        public Builder cpLeaseReadEnabled(boolean v) {
            this.cpLeaseReadEnabled = v;
            return this;
        }

        /** 设置 CP ReadIndex 读超时（毫秒），必须为正数。 */
        public Builder cpReadIndexTimeoutMs(long v) {
            this.cpReadIndexTimeoutMs = ConfigValidation.positive(v, "cpReadIndexTimeoutMs");
            return this;
        }

        /** 构建不可变 CP 配置。 */
        public CpConfig build() {
            return new CpConfig(this);
        }
    }
}
