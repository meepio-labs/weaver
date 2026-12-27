package com.meepio.middleware.weaver.cp.model.policy;

import com.meepio.middleware.weaver.cp.model.persistent.CpServiceKey;

import java.util.Collections;
import java.util.Map;
import java.util.Objects;
import java.util.TreeMap;

/**
 * CP 服务级策略：默认权重与扩展属性（灰度、熔断等）。
 *
 * <p>属性以有序不可变 Map 存放，新增灰度/熔断开关时无需改动 proto/状态机结构；
 * 健康状态不属于策略，也不允许写进本对象（健康永远走 AP overlay）。</p>
 *
 * <p>线程安全：不可变值对象。</p>
 */
public final class ServicePolicy {
    /** 所属服务键，不能为空。 */
    private final CpServiceKey serviceKey;
    /** 默认权重（未单独配置实例权重时使用），非负。 */
    private final int defaultWeight;
    /** 扩展策略属性（按 key 排序的不可变映射）。 */
    private final Map<String, String> attributes;
    /** 最后更新时间（毫秒），来自命令 proposedAtMs。 */
    private final long updatedAtMs;

    private ServicePolicy(CpServiceKey serviceKey, int defaultWeight, Map<String, String> attributes,
                          long updatedAtMs) {
        this.serviceKey = Objects.requireNonNull(serviceKey, "serviceKey");
        if (defaultWeight < 0) {
            throw new IllegalArgumentException("defaultWeight must be non-negative: " + defaultWeight);
        }
        this.defaultWeight = defaultWeight;
        TreeMap<String, String> copy = new TreeMap<String, String>();
        if (attributes != null) {
            for (Map.Entry<String, String> entry : attributes.entrySet()) {
                copy.put(String.valueOf(entry.getKey()), entry.getValue() == null ? "" : entry.getValue());
            }
        }
        this.attributes = Collections.unmodifiableMap(copy);
        this.updatedAtMs = updatedAtMs;
    }

    /**
     * 构造服务策略。
     *
     * @param serviceKey    服务键，不能为空
     * @param defaultWeight 默认权重，非负
     * @param attributes    扩展属性，可为 null
     * @param updatedAtMs   更新时间（命令 proposedAtMs）
     * @return 不可变策略对象
     */
    public static ServicePolicy of(CpServiceKey serviceKey, int defaultWeight, Map<String, String> attributes,
                                   long updatedAtMs) {
        return new ServicePolicy(serviceKey, defaultWeight, attributes, updatedAtMs);
    }

    /** @return 服务键 */
    public CpServiceKey serviceKey() {
        return serviceKey;
    }

    /** @return 默认权重 */
    public int defaultWeight() {
        return defaultWeight;
    }

    /** @return 扩展属性（不可变、按 key 排序） */
    public Map<String, String> attributes() {
        return attributes;
    }

    /** @return 更新时间（毫秒） */
    public long updatedAtMs() {
        return updatedAtMs;
    }

    /** 基于全部字段判断相等。 */
    @Override
    public boolean equals(Object o) {
        if (this == o) {
            return true;
        }
        if (!(o instanceof ServicePolicy)) {
            return false;
        }
        ServicePolicy that = (ServicePolicy) o;
        return defaultWeight == that.defaultWeight && updatedAtMs == that.updatedAtMs
                && serviceKey.equals(that.serviceKey) && attributes.equals(that.attributes);
    }

    /** 与 {@link #equals(Object)} 一致的哈希码。 */
    @Override
    public int hashCode() {
        return Objects.hash(serviceKey, defaultWeight, attributes, updatedAtMs);
    }
}
