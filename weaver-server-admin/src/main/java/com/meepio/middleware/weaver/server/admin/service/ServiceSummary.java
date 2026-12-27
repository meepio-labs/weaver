package com.meepio.middleware.weaver.server.admin.service;

import java.util.Objects;

/**
 * 服务目录单条摘要视图（设计 §12.4 服务目录与实例页面）。
 *
 * <p>字段口径：</p>
 * <ul>
 *   <li>{@code apRev} / {@code cpRev}：二元组版本，仅在当前接入节点当前连接内具备去重意义；</li>
 *   <li>{@code instanceCount}：合并视图存活实例数（不含墓碑）；{@code healthyCount}/{@code unhealthyCount}
 *       按健康 overlay 折算，{@code unknownCount} 表示尚无探测结论；</li>
 *   <li>{@code tombstoneCount}：AP 内部账本墓碑数量（内部诊断字段，不代表业务可见实例）；</li>
 *   <li>{@code sourceCount}：该服务在当前节点 AP 账本中出现过的来源节点数量。</li>
 * </ul>
 *
 * <p>线程安全：不可变值对象。</p>
 *
 * @since 0.1.0
 */
public final class ServiceSummary {
    /** 服务标识。 */
    private final ServiceId service;
    /** AP 服务级版本。 */
    private final long apRev;
    /** CP 服务级投影版本。 */
    private final long cpRev;
    /** 存活实例总数。 */
    private final long instanceCount;
    /** 健康实例数。 */
    private final long healthyCount;
    /** 不健康实例数。 */
    private final long unhealthyCount;
    /** 健康状态未知的实例数。 */
    private final long unknownCount;
    /** 墓碑数量（内部诊断）。 */
    private final long tombstoneCount;
    /** 出现过的来源节点数量。 */
    private final int sourceCount;

    private ServiceSummary(Builder builder) {
        this.service = Objects.requireNonNull(builder.service, "service");
        this.apRev = requireNonNegative(builder.apRev, "apRev");
        this.cpRev = requireNonNegative(builder.cpRev, "cpRev");
        this.instanceCount = requireNonNegative(builder.instanceCount, "instanceCount");
        this.healthyCount = requireNonNegative(builder.healthyCount, "healthyCount");
        this.unhealthyCount = requireNonNegative(builder.unhealthyCount, "unhealthyCount");
        this.unknownCount = requireNonNegative(builder.unknownCount, "unknownCount");
        this.tombstoneCount = requireNonNegative(builder.tombstoneCount, "tombstoneCount");
        if (builder.sourceCount < 0) {
            throw new IllegalArgumentException("sourceCount must not be negative");
        }
        this.sourceCount = builder.sourceCount;
    }

    /** 校验非负数值，负数属于端口实现 bug，启动/请求期立即失败而不是输出脏视图。 */
    private static long requireNonNegative(long value, String field) {
        if (value < 0L) {
            throw new IllegalArgumentException(field + " must not be negative: " + value);
        }
        return value;
    }

    /** @return 摘要视图构造器 */
    public static Builder builder() {
        return new Builder();
    }

    /** @return 服务标识 */
    public ServiceId service() {
        return service;
    }

    /** @return AP 版本 */
    public long apRev() {
        return apRev;
    }

    /** @return CP 版本 */
    public long cpRev() {
        return cpRev;
    }

    /** @return 存活实例总数 */
    public long instanceCount() {
        return instanceCount;
    }

    /** @return 健康实例数 */
    public long healthyCount() {
        return healthyCount;
    }

    /** @return 不健康实例数 */
    public long unhealthyCount() {
        return unhealthyCount;
    }

    /** @return 健康未知实例数 */
    public long unknownCount() {
        return unknownCount;
    }

    /** @return 墓碑数量 */
    public long tombstoneCount() {
        return tombstoneCount;
    }

    /** @return 来源节点数量 */
    public int sourceCount() {
        return sourceCount;
    }

    /** 服务摘要构造器：所有字段显式设置，默认 0。 */
    public static final class Builder {
        /** 服务标识。 */
        private ServiceId service;
        /** AP 版本。 */
        private long apRev;
        /** CP 版本。 */
        private long cpRev;
        /** 存活实例数。 */
        private long instanceCount;
        /** 健康实例数。 */
        private long healthyCount;
        /** 不健康实例数。 */
        private long unhealthyCount;
        /** 未知实例数。 */
        private long unknownCount;
        /** 墓碑数。 */
        private long tombstoneCount;
        /** 来源节点数。 */
        private int sourceCount;

        private Builder() {
        }

        /** 设置服务标识。 */
        public Builder service(ServiceId service) {
            this.service = service;
            return this;
        }

        /** 设置 AP 版本。 */
        public Builder apRev(long apRev) {
            this.apRev = apRev;
            return this;
        }

        /** 设置 CP 版本。 */
        public Builder cpRev(long cpRev) {
            this.cpRev = cpRev;
            return this;
        }

        /** 设置存活实例总数。 */
        public Builder instanceCount(long instanceCount) {
            this.instanceCount = instanceCount;
            return this;
        }

        /** 设置健康实例数。 */
        public Builder healthyCount(long healthyCount) {
            this.healthyCount = healthyCount;
            return this;
        }

        /** 设置不健康实例数。 */
        public Builder unhealthyCount(long unhealthyCount) {
            this.unhealthyCount = unhealthyCount;
            return this;
        }

        /** 设置健康未知实例数。 */
        public Builder unknownCount(long unknownCount) {
            this.unknownCount = unknownCount;
            return this;
        }

        /** 设置墓碑数量。 */
        public Builder tombstoneCount(long tombstoneCount) {
            this.tombstoneCount = tombstoneCount;
            return this;
        }

        /** 设置来源节点数量。 */
        public Builder sourceCount(int sourceCount) {
            this.sourceCount = sourceCount;
            return this;
        }

        /** @return 构建后的不可变摘要 */
        public ServiceSummary build() {
            return new ServiceSummary(this);
        }
    }
}
