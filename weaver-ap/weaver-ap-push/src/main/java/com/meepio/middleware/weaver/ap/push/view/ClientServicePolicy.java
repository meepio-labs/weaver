package com.meepio.middleware.weaver.ap.push.view;

import java.util.Collections;
import java.util.Map;
import java.util.Objects;
import java.util.TreeMap;

/**
 * 客户端可见的服务级策略投影（{@code ClientServiceSnapshot} 的策略部分）。
 *
 * <p>业务边界：本类只携带路由需要的服务级策略（启用位、默认权重、扩展标签），
 * 绝不包含 CP 内部元数据（appliedIndex、资源版本、更新墙钟时间等）。</p>
 *
 * <p>数据来源与合并规则（设计 §9.1 第 2/3/5 条）：</p>
 * <ul>
 *   <li>权重以 CP 服务策略 {@code defaultWeight} 为准；</li>
 *   <li>扩展标签来自 CP 服务策略 {@code attributes}（灰度、熔断、路由等），按 key 排序保证摘要稳定；</li>
 *   <li>服务启用位当前 CP 模型未提供独立字段，默认 {@code true}（预留字段与 proto 对齐）。</li>
 * </ul>
 *
 * <p>线程安全：不可变值对象；labels 构造时按 key 排序并包装为不可变。</p>
 */
public final class ClientServicePolicy {
    /** 服务是否启用：禁用后 SDK 可按策略拒绝路由到该服务。 */
    private final boolean enabled;
    /** 服务默认权重（实例未显式配置权重时使用），非负。 */
    private final int defaultWeight;
    /** 扩展策略标签（按 key 排序的不可变映射）。 */
    private final Map<String, String> labels;

    private ClientServicePolicy(boolean enabled, int defaultWeight, Map<String, String> labels) {
        if (defaultWeight < 0) {
            throw new IllegalArgumentException("defaultWeight must not be negative: " + defaultWeight);
        }
        this.enabled = enabled;
        this.defaultWeight = defaultWeight;
        TreeMap<String, String> copy = new TreeMap<String, String>();
        if (labels != null) {
            for (Map.Entry<String, String> entry : labels.entrySet()) {
                // key/value 都由上游可能为 null，这里统一归一化，保证序列化与摘要阶段不出现 NPE。
                copy.put(String.valueOf(entry.getKey()), entry.getValue() == null ? "" : entry.getValue());
            }
        }
        this.labels = Collections.unmodifiableMap(copy);
    }

    /**
     * 构造服务策略投影。
     *
     * @param enabled       是否启用
     * @param defaultWeight 默认权重，非负
     * @param labels        扩展标签，可为 null
     * @return 不可变策略投影
     */
    public static ClientServicePolicy of(boolean enabled, int defaultWeight, Map<String, String> labels) {
        return new ClientServicePolicy(enabled, defaultWeight, labels);
    }

    /**
     * 默认策略投影：服务启用、默认权重 0、无标签（CP 尚未配置任何策略时使用）。
     *
     * @return 默认策略投影
     */
    public static ClientServicePolicy defaultPolicy() {
        return new ClientServicePolicy(true, 0, null);
    }

    /** @return 服务是否启用 */
    public boolean enabled() {
        return enabled;
    }

    /** @return 服务默认权重（非负） */
    public int defaultWeight() {
        return defaultWeight;
    }

    /** @return 扩展策略标签（按 key 排序的不可变映射，非 null） */
    public Map<String, String> labels() {
        return labels;
    }

    /** 基于启用位、默认权重与标签内容判断相等。 */
    @Override
    public boolean equals(Object o) {
        if (this == o) {
            return true;
        }
        if (!(o instanceof ClientServicePolicy)) {
            return false;
        }
        ClientServicePolicy that = (ClientServicePolicy) o;
        return enabled == that.enabled && defaultWeight == that.defaultWeight && labels.equals(that.labels);
    }

    /** 与 {@link #equals(Object)} 一致的哈希码。 */
    @Override
    public int hashCode() {
        return Objects.hash(enabled, defaultWeight, labels);
    }
}
