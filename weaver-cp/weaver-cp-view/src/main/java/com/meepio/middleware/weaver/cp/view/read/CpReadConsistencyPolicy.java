package com.meepio.middleware.weaver.cp.view.read;

import java.util.Objects;

/**
 * CP 读模式选择与降级策略：把“默认 ReadIndex、LeaseRead 可选且失效自动降级”固化为纯函数。
 *
 * <p>线程安全：无状态工具类。</p>
 */
public final class CpReadConsistencyPolicy {
    private CpReadConsistencyPolicy() {
    }

    /**
     * 解析请求的读一致性等级；未指定（null 或 UNSPECIFIED）一律视为 {@link ConsistencyLevel#READ_INDEX}。
     *
     * @param requested 请求声明的等级，可为 null
     * @return 解析后的等级（不为 null）
     */
    public static ConsistencyLevel requestedOrDefault(ConsistencyLevel requested) {
        return requested == null ? ConsistencyLevel.READ_INDEX : requested;
    }

    /**
     * 计算本次读实际生效的等级。
     *
     * <p>规则：</p>
     * <ul>
     *   <li>{@code LOCAL_CACHE_READ}：始终按本地缓存读生效；</li>
     *   <li>{@code LEASE_READ}：仅当全局开关开启且当前租约有效（时钟漂移有界）时生效，
     *       否则自动降级为 {@code READ_INDEX}，不静默失败；</li>
     *   <li>{@code READ_INDEX} 或 null：始终为 {@code READ_INDEX}。</li>
     * </ul>
     *
     * @param requested       请求声明的等级，可为 null（默认 ReadIndex）
     * @param leaseReadEnabled 是否开启 LeaseRead 可选开关
     * @param leaseValid      当前租约是否有效（时钟偏移有界且未过期）
     * @return 实际生效的等级（不为 null）
     */
    public static ConsistencyLevel effective(ConsistencyLevel requested, boolean leaseReadEnabled,
                                             boolean leaseValid) {
        ConsistencyLevel level = requestedOrDefault(requested);
        if (level == ConsistencyLevel.LOCAL_CACHE_READ) {
            return ConsistencyLevel.LOCAL_CACHE_READ;
        }
        if (level == ConsistencyLevel.LEASE_READ) {
            Objects.requireNonNull(level);
            return leaseReadEnabled && leaseValid ? ConsistencyLevel.LEASE_READ : ConsistencyLevel.READ_INDEX;
        }
        return ConsistencyLevel.READ_INDEX;
    }
}
